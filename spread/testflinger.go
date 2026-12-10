package spread

import (
	"bytes"
	crand "crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/joho/godotenv"
	"golang.org/x/net/context"
)

func TestFlinger(p *Project, b *Backend, o *Options) Provider {
	tp := &TestFlingerProvider{
		project: p,
		backend: b,
		options: o,
		client:  &http.Client{Timeout: testFlingerRequestTimeout},
	}
	// Initialize credentials once so requests only use cached values.
	if err := tp.checkAuth(); err != nil {
		tp.authErr = err
	}
	if b.HaltTimeout.Duration == 0 {
		printf("WARNING: %s has no halt-timeout; Testflinger will end reservations after its own default, possibly while tasks still run.", b)
	}
	return tp
}

type TestFlingerProvider struct {
	project *Project
	backend *Backend
	options *Options

	client *http.Client

	mu          sync.Mutex
	authChecked bool
	authErr     error
	clientID    string
	secretKey   string

	// tokenMu serializes token requests, so concurrent workers share one.
	tokenMu     sync.Mutex
	token       string
	tokenExpiry time.Time

	// noStatusEndpoint is set once the server is found not to provide
	// /result/<job_id>/status, so polling falls back to /result/<job_id>.
	noStatusEndpoint bool
}

type testFlingerTokenResponse struct {
	AccessToken string `json:"access_token"`
	TokenType   string `json:"token_type"`
	ExpiresIn   int    `json:"expires_in"`
}

type TestFlingerJob struct {
	p *TestFlingerProvider
	d TestFlingerJobData

	system  *System
	address string
}

type TestFlingerJobData struct {
	Name      string
	JobId     string    `json:"job_id"`
	CreatedAt CreatedAt `json:"created_at"`
	JobState  string    `json:"job_state"`
	// Request is the spread-request tag of a submission whose response was
	// lost. The lost request may create its job after spread looked for it
	// and submitted again; other jobs with this tag are such duplicates.
	Request string `json:"-" yaml:",omitempty"`
}

type CreatedAt struct {
	Date time.Time `json:"$date"`
}

// UnmarshalJSON accepts both the extended JSON form {"$date": ...} of older
// servers and the plain timestamp current servers return from job searches.
func (c *CreatedAt) UnmarshalJSON(data []byte) error {
	if string(data) == "null" {
		return nil
	}
	if len(data) > 0 && data[0] == '{' {
		var v struct {
			Date time.Time `json:"$date"`
		}
		if err := json.Unmarshal(data, &v); err != nil {
			return err
		}
		c.Date = v.Date
		return nil
	}
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05.999999"} {
		if t, err := time.Parse(layout, s); err == nil {
			c.Date = t.UTC()
			return nil
		}
	}
	return fmt.Errorf("cannot parse TestFlinger timestamp %q", s)
}

type TestFlingerRequestData struct {
	Queue         string                 `json:"job_queue"`
	GlobalTimeout int                    `json:"global_timeout,omitempty"`
	ProvisionData map[string]interface{} `json:"provision_data,omitempty"`
	ReserveData   TestFlingerReserveData `json:"reserve_data"`
	Tags          []string               `json:"tags"`
}

type TestFlingerReserveData struct {
	Keys    []string `json:"ssh_keys,omitempty"`
	Timeout int      `json:"timeout,omitempty"`
}

type TestFlingerJobResponse struct {
	JobId string `json:"job_id"`
}

type TestFlingerJobInfoResponse struct {
	JobId string   `json:"job_id"`
	Tags  []string `json:"tags"`
}

type TestFlingerDeviceInfo struct {
	DeviceIP string `json:"device_ip"`
}

type TestFlingerResultResponse struct {
	JobState        string                `json:"job_state"`
	DeviceInfo      TestFlingerDeviceInfo `json:"device_info"`
	ReserveOutput   string                `json:"reserve_output"`
	AllocateOutput  string                `json:"allocate_output"`
	SetupOutput     string                `json:"setup_output"`
	ProvisionOutput string                `json:"provision_output"`

	// Phase exit codes, present once a phase has run.
	SetupStatus          *int `json:"setup_status"`
	ProvisionStatus      *int `json:"provision_status"`
	FirmwareUpdateStatus *int `json:"firmware_update_status"`
	TestStatus           *int `json:"test_status"`
	AllocateStatus       *int `json:"allocate_status"`
	ReserveStatus        *int `json:"reserve_status"`
	CleanupStatus        *int `json:"cleanup_status"`
}

// failedPhase names the first phase that exited with a non-zero status.
func (r *TestFlingerResultResponse) failedPhase() string {
	phases := []struct {
		name   string
		status *int
	}{
		{"setup", r.SetupStatus},
		{"provision", r.ProvisionStatus},
		{"firmware_update", r.FirmwareUpdateStatus},
		{"test", r.TestStatus},
		{"allocate", r.AllocateStatus},
		{"reserve", r.ReserveStatus},
		{"cleanup", r.CleanupStatus},
	}
	for _, phase := range phases {
		if phase.status != nil && *phase.status != 0 {
			return fmt.Sprintf("%s phase exited with status %d", phase.name, *phase.status)
		}
	}
	return ""
}

type TestFlingerActionData struct {
	Action string `json:"action"`
}

const (
	ALLOCATED = "allocated"
	CANCELLED = "cancelled"
	COMPLETE  = "complete"
	COMPLETED = "completed"
	RESERVE   = "reserve"
)

func testFlingerJobEnded(state string) bool {
	return state == CANCELLED || state == COMPLETE || state == COMPLETED
}

// String identifies the job, e.g. "testflinger:my-system (<job_id>)".
func (s *TestFlingerJob) String() string {
	if s.system == nil {
		return s.Label()
	}
	return fmt.Sprintf("%s (%s)", s.system, s.Label())
}

// Label is the Testflinger job ID, which is what identifies one allocation of
// a system, as an instance name does for cloud backends.
func (s *TestFlingerJob) Label() string {
	if s.d.JobId == "" {
		return s.d.Name
	}
	return s.d.JobId
}

func (s *TestFlingerJob) Provider() Provider {
	return s.p
}

func (s *TestFlingerJob) Address() string {
	return s.address
}

func (s *TestFlingerJob) System() *System {
	return s.system
}

func (s *TestFlingerJob) ReuseData() interface{} {
	return &s.d
}

func (s *TestFlingerJob) SerialOutput() (string, error) {
	return "", nil
}

// Discard cancels the job and any duplicate of it (see Request). A job that
// already ended needs no cancelling. Transient failures are retried for
// testFlingerCancelBudget, since a job left running keeps its device
// reserved until halt-timeout.
func (s *TestFlingerJob) Discard(ctx context.Context) error {
	if err := s.p.cancel(ctx, testFlingerCancelBudget, s.d.JobId); err != nil {
		return err
	}
	return s.p.cancelDuplicates(ctx, s, testFlingerCancelBudget)
}

func (p *TestFlingerProvider) cancel(ctx context.Context, budget time.Duration, jobId string) error {
	data := &TestFlingerActionData{
		Action: "cancel",
	}
	_, err := p.do(ctx, budget, "POST", "/job/"+jobId+"/action", data, nil)
	var serr *testFlingerStatusError
	if errors.As(err, &serr) && serr.Status == http.StatusBadRequest && strings.Contains(serr.Body, "already completed or cancelled") {
		debugf("TestFlinger job %s had already ended.", jobId)
		return nil
	}
	if err != nil {
		return fmt.Errorf("cannot cancel TestFlinger job %s: %v", jobId, err)
	}
	return nil
}

// cancelDuplicates cancels the other active jobs tagged with s.d.Request.
// If the server does not allow searching, there is nothing more to do.
func (p *TestFlingerProvider) cancelDuplicates(ctx context.Context, s *TestFlingerJob, budget time.Duration) error {
	if s.d.Request == "" {
		return nil
	}
	jobs, err := p.searchJobs(ctx, budget, url.Values{"tags": {"spread", s.d.Request}, "match": {"all"}, "state": {"active"}})
	var serr *testFlingerStatusError
	if errors.As(err, &serr) && !isTestFlingerTransient(err) {
		printf("WARNING: Cannot look up duplicates of TestFlinger job %s tagged %s: %v", s.d.JobId, s.d.Request, err)
		return nil
	}
	if err != nil {
		return fmt.Errorf("cannot look up duplicates of TestFlinger job %s: %v", s.d.JobId, err)
	}
	for _, d := range jobs {
		if d.JobId == s.d.JobId || testFlingerJobEnded(d.JobState) || !p.validJobId(d.JobId) {
			continue
		}
		printf("Cancelling TestFlinger job %s, a duplicate of %s created by a request whose response was lost.", d.JobId, s.d.JobId)
		if err := p.cancel(ctx, budget, d.JobId); err != nil {
			return err
		}
	}
	return nil
}

var testFlingerJobIdExp = regexp.MustCompile("^[a-fA-F0-9]{8}-[a-fA-F0-9]{4}-[a-fA-F0-9]{4}-[a-fA-F0-9]{4}-[a-fA-F0-9]{12}$")

func (p *TestFlingerProvider) validJobId(jobId string) bool {
	return testFlingerJobIdExp.MatchString(jobId)
}

func (p *TestFlingerProvider) Backend() *Backend {
	return p.backend
}

func (p *TestFlingerProvider) GarbageCollect() error {
	jobs, err := p.list()
	if err != nil {
		return err
	}

	now := time.Now().UTC()
	haltTimeout := p.backend.HaltTimeout.Duration

	// Iterate over all the running instances
	for _, s := range jobs {
		printf("Checking %s...", s.d.JobId)

		jobTimeout := haltTimeout
		if testFlingerJobEnded(s.d.JobState) {
			continue
		}

		var result TestFlingerJobInfoResponse
		_, err := p.do(context.Background(), testFlingerRetryBudget, "GET", "/job/"+s.d.JobId, nil, &result)
		if err != nil {
			return fmt.Errorf("cannot get instance info: %v", err)
		}

		// Use specific job timeout if a tag is set with halt-timeout=TIMEOUT
		for _, tag := range result.Tags {
			if strings.HasPrefix(tag, "halt-timeout=") {
				value := strings.SplitAfter(tag, "=")[1]
				d, err := time.ParseDuration(strings.TrimSpace(value))
				if err != nil {
					printf("WARNING: Ignoring bad TestFlinger job %s halt-timeout tag: %q", s.d.JobId, value)
				} else {
					jobTimeout = d
				}
			}
		}
		if jobTimeout == 0 {
			continue
		}

		runningTime := now.Sub(s.d.CreatedAt.Date)
		if runningTime > jobTimeout {
			printf("Job %s exceeds halt-timeout. Shutting it down...", s.d.JobId)
			err := s.Discard(context.Background())
			if err != nil {
				printf("WARNING: Cannot garbage collect %s: %v", s, err)
			}
		}
	}
	return nil
}

func (p *TestFlingerProvider) list() ([]*TestFlingerJob, error) {
	debug("Listing available TestFlinger jobs...")

	result, err := p.searchJobs(context.Background(), testFlingerRetryBudget, url.Values{"tags": {"spread"}, "state": {"active"}})
	if err != nil {
		return nil, fmt.Errorf("cannot get instances list: %v", err)
	}

	jobs := make([]*TestFlingerJob, 0, len(result))
	for _, d := range result {
		jobs = append(jobs, &TestFlingerJob{p: p, d: d})
	}

	return jobs, nil
}

func (p *TestFlingerProvider) searchJobs(ctx context.Context, budget time.Duration, query url.Values) ([]TestFlingerJobData, error) {
	var result []TestFlingerJobData
	status, err := p.do(ctx, budget, "GET", "/job/search?"+query.Encode(), nil, &result)
	if err != nil {
		return nil, err
	}
	if status == http.StatusNoContent {
		return nil, nil
	}
	return result, nil
}

func (p *TestFlingerProvider) Reuse(ctx context.Context, rsystem *ReuseSystem, system *System) (Server, error) {
	s := &TestFlingerJob{
		p:       p,
		system:  system,
		address: rsystem.Address,
	}
	err := rsystem.UnmarshalData(&s.d)
	if err != nil {
		return nil, fmt.Errorf("cannot unmarshal TestFlinger reuse data: %v", err)
	}
	return s, nil
}

// Allocate submits a job and waits up to the system's wait-timeout for its
// device. A job that does not provide a device is always cancelled.
func (p *TestFlingerProvider) Allocate(ctx context.Context, system *System) (Server, error) {
	waitTimeout := system.WaitTimeout.Duration
	if waitTimeout == 0 {
		waitTimeout = testFlingerDefaultWaitTimeout
	}
	deadline := time.Now().Add(waitTimeout)

	s, err := p.requestDevice(ctx, system, deadline)
	if err != nil {
		return nil, err
	}
	err = p.waitDeviceBoot(ctx, s, deadline, waitTimeout)
	if err != nil {
		if p.options.Logs != "" {
			if saveErr := p.saveJobResultsOutput(s); saveErr != nil {
				printf("Cannot save output of %s: %v", s, saveErr)
			}
		}
		// The job may still be queued or running; cancel it so it does not
		// hold the device. Shutdown must not prevent this, so ctx is not used.
		if discardErr := s.Discard(context.Background()); discardErr != nil {
			printf("Cannot cancel TestFlinger job %s for %s: %v", s.d.JobId, s.d.Name, discardErr)
			return nil, &UndiscardedError{Server: s, Err: err}
		}
		return nil, err
	}
	return s, nil
}

// requestDevice submits the job. Every submission carries a unique
// spread-request tag; when the outcome of a submission is unknown (the
// request may have reached the server but the response was lost), the tag is
// looked up before submitting again, so a lost response never leaves a second
// job behind holding a device.
func (p *TestFlingerProvider) requestDevice(ctx context.Context, system *System, deadline time.Time) (*TestFlingerJob, error) {

	queue := TestFlingerQueue(system)

	requestTag, err := newTestFlingerRequestTag()
	if err != nil {
		return nil, err
	}
	data := &TestFlingerRequestData{
		Queue:         queue,
		GlobalTimeout: int(p.backend.HaltTimeout.Duration.Seconds()),
		// Tags used are:
		// 1. spread which is used to find the spread active jobs
		// 2. halt-timeout=DURATION which is used to determine when a running job has to be cancelled
		// 3. spread-request=ID which identifies this submission if its response is lost
		Tags: []string{"spread", "halt-timeout=" + p.backend.HaltTimeout.Duration.String(), requestTag},
	}

	pdata, err := buildProvisionData(system)
	if err != nil {
		return nil, err
	}
	if len(pdata) > 0 {
		data.ProvisionData = pdata
	}

	if system.ReserveKey != "" {
		rData := TestFlingerReserveData{
			Keys:    []string{system.ReserveKey},
			Timeout: int(p.backend.HaltTimeout.Duration.Seconds()),
		}
		data.ReserveData = rData
	}

	retry := newTestFlingerRetry(fmt.Sprintf("submit TestFlinger job for %s", system.Name))
	submit := true
	ambiguous := false
	// lostAt is when the latest submission's outcome became unknown.
	var lostAt time.Time
	for {
		jobId := ""
		if submit {
			var jobRes TestFlingerJobResponse
			_, err = p.do(ctx, 0, "POST", "/job", data, &jobRes)
			if err == nil && !p.validJobId(jobRes.JobId) {
				return nil, fmt.Errorf("TestFlinger returned an invalid job ID: %q", jobRes.JobId)
			}
			jobId = jobRes.JobId
			if err != nil && isTestFlingerTransient(err) {
				// The job may have been created anyway: find out before submitting again.
				submit, ambiguous, lostAt = false, true, time.Now()
			}
		} else {
			var found []TestFlingerJobData
			found, err = p.searchJobs(ctx, 0, url.Values{"tags": {"spread", requestTag}, "match": {"all"}})
			var serr *testFlingerStatusError
			switch {
			case err == nil && len(found) > 0 && p.validJobId(found[0].JobId):
				jobId = found[0].JobId
				printf("TestFlinger job %s was created for system %s by a request whose response was lost.", jobId, system.Name)
			case err == nil && time.Since(lostAt) < testFlingerSubmitSettle:
				// The server may still be processing the lost request: look
				// again rather than submit a job it would then duplicate.
				err = &testFlingerTransientError{fmt.Errorf("no job tagged %s yet; the request whose response was lost may still create it", requestTag)}
			case err == nil:
				submit = true
			case errors.As(err, &serr) && !isTestFlingerTransient(err):
				// Searching is not permitted or not supported: resubmit as
				// before, but a job the lost request created is not tracked.
				printf("WARNING: Cannot look up TestFlinger job tagged %s, submitting again; cancel any other active job with that tag by hand: %v", requestTag, err)
				submit, err = true, nil
			}
		}
		if jobId != "" {
			printf("TestFlinger job %s created for system %s", jobId, system.Name)
			job := &TestFlingerJob{
				p: p,
				d: TestFlingerJobData{
					Name:  system.Name,
					JobId: jobId,
				},
				system: system,
			}
			if ambiguous {
				job.d.Request = requestTag
			}
			return job, nil
		}
		if err != nil && !isTestFlingerTransient(err) {
			return nil, testFlingerSubmitError(err)
		}
		if err == nil {
			continue
		}
		if werr := retry.wait(ctx, deadline, err); werr != nil {
			if !submit {
				printf("WARNING: A TestFlinger job tagged %s may have been created for %s; cancel it if it is still active.", requestTag, system.Name)
			}
			return nil, werr
		}
	}
}

// testFlingerSubmitError reports a job submission the server refused. Bad
// credentials or a queue the client may not use cannot be fixed by
// resubmitting, so they are fatal and the runner stops allocating.
func testFlingerSubmitError(err error) error {
	if _, ok := err.(*FatalError); ok {
		return err
	}
	err = fmt.Errorf("cannot create TestFlinger job: %w", err)
	var serr *testFlingerStatusError
	if errors.As(err, &serr) && (serr.Status == http.StatusUnauthorized || serr.Status == http.StatusForbidden) {
		return &FatalError{err}
	}
	return err
}

func newTestFlingerRequestTag() (string, error) {
	var b [16]byte
	if _, err := crand.Read(b[:]); err != nil {
		return "", fmt.Errorf("cannot generate TestFlinger request ID: %v", err)
	}
	return fmt.Sprintf("spread-request=%x", b), nil
}

// jobStatus returns the job state and phase exit codes. It uses the
// lightweight /result/<job_id>/status endpoint when the server has it.
func (p *TestFlingerProvider) jobStatus(ctx context.Context, jobId string) (*TestFlingerResultResponse, error) {
	var result TestFlingerResultResponse
	p.mu.Lock()
	full := p.noStatusEndpoint
	p.mu.Unlock()
	if !full {
		status, err := p.do(ctx, 0, "GET", "/result/"+jobId+"/status", nil, &result)
		var serr *testFlingerStatusError
		if errors.As(err, &serr) && (serr.Status == http.StatusNotFound || serr.Status == http.StatusMethodNotAllowed) {
			p.mu.Lock()
			p.noStatusEndpoint = true
			p.mu.Unlock()
			return p.jobStatus(ctx, jobId)
		}
		if err != nil {
			return nil, err
		}
		if status == http.StatusNoContent {
			return nil, errTestFlingerNoResult
		}
		return &result, nil
	}
	status, err := p.do(ctx, 0, "GET", "/result/"+jobId, nil, &result)
	if err != nil {
		return nil, err
	}
	if status == http.StatusNoContent {
		return nil, errTestFlingerNoResult
	}
	return &result, nil
}

// waitDeviceBoot polls the job until its device has an address. Only the
// deadline, shutdown, a job that ended or a non-transient API error end the
// wait: a Testflinger outage shorter than the remaining wait-timeout does not.
func (p *TestFlingerProvider) waitDeviceBoot(ctx context.Context, s *TestFlingerJob, deadline time.Time, waitTimeout time.Duration) error {
	printf("Waiting for TestFlinger job %s for %s to have an address...", s.d.JobId, s.d.Name)

	retry := newTestFlingerRetry(fmt.Sprintf("get the state of TestFlinger job %s for %s", s.d.JobId, s.d.Name))
	lastWarn := time.Now()
	state := "unknown"
	for {
		result, err := p.jobStatus(ctx, s.d.JobId)
		if err == errTestFlingerNoResult {
			// No result recorded yet; keep waiting.
			err = nil
			result = &TestFlingerResultResponse{JobState: state}
		}
		if ctx.Err() != nil {
			return fmt.Errorf("stopped waiting for TestFlinger job %s: %v", s.d.JobId, ctx.Err())
		}
		if err != nil && !isTestFlingerTransient(err) {
			return fmt.Errorf("cannot get the state of TestFlinger job %s: %v", s.d.JobId, err)
		}
		if err == nil {
			if result.JobState != "" {
				state = result.JobState
			}
			if state == ALLOCATED || state == RESERVE {
				ip, ipErr := p.deviceIP(ctx, s.d.JobId, result)
				if ipErr != nil && !isTestFlingerTransient(ipErr) {
					return fmt.Errorf("cannot get the device address of TestFlinger job %s: %v", s.d.JobId, ipErr)
				}
				err = ipErr
				if ip != "" {
					if net.ParseIP(ip) == nil {
						return fmt.Errorf("TestFlinger job %s reported an invalid device address %q", s.d.JobId, ip)
					}
					s.address = ip
					printf("Reserved %s at %s", s, s.address)
					return nil
				}
			}
			if testFlingerJobEnded(state) {
				msg := fmt.Sprintf("TestFlinger job %s ended in state %q before its device could be used", s.d.JobId, state)
				if phase := result.failedPhase(); phase != "" {
					msg += ": " + phase
				}
				return errors.New(msg)
			}
		}
		if err != nil {
			retry.failed(err)
		} else {
			retry.ok()
		}

		now := time.Now()
		if !now.Before(deadline) {
			msg := fmt.Sprintf("TestFlinger job %s was still in state %q after wait-timeout of %s", s.d.JobId, state, waitTimeout)
			if err != nil {
				msg += fmt.Sprintf(" (last error: %v)", err)
			}
			return errors.New(msg)
		}
		if now.Sub(lastWarn) >= testFlingerWarnInterval {
			lastWarn = now
			printf("TestFlinger job %s for %s is in state %s", s.d.JobId, s.d.Name, state)
			// A duplicate may be queued ahead of this job for the same device.
			// Discard retries what fails here.
			p.cancelDuplicates(ctx, s, 0)
		}
		delay := testFlingerPollInterval
		if remaining := deadline.Sub(now); remaining < delay {
			delay = remaining
		}
		if err := sleepContext(ctx, delay); err != nil {
			return fmt.Errorf("stopped waiting for TestFlinger job %s: %v", s.d.JobId, err)
		}
	}
}

// deviceIP returns the device address of an allocated or reserved job, or ""
// if it is not known yet. The status endpoint does not include it.
func (p *TestFlingerProvider) deviceIP(ctx context.Context, jobId string, result *TestFlingerResultResponse) (string, error) {
	if result.DeviceInfo.DeviceIP != "" {
		return result.DeviceInfo.DeviceIP, nil
	}
	var full TestFlingerResultResponse
	_, err := p.do(ctx, 0, "GET", "/result/"+jobId, nil, &full)
	if err != nil {
		return "", err
	}
	return full.DeviceInfo.DeviceIP, nil
}

func (p *TestFlingerProvider) saveJobResultsOutput(s *TestFlingerJob) error {
	var resRes TestFlingerResultResponse
	_, err := p.do(context.Background(), testFlingerRetryBudget, "GET", "/result/"+s.d.JobId, nil, &resRes)
	if err != nil {
		return fmt.Errorf("error requesting result output for job: %v", err)
	}

	state := resRes.JobState
	// no output to save if the state is neither completed nor cancelled
	if !testFlingerJobEnded(state) {
		return nil
	}

	// Use the uuid to identify the file
	resultsFile := s.d.JobId + ".result.log"

	// Build the output to write to the log
	var buffer bytes.Buffer
	buffer.WriteString(resRes.ReserveOutput)
	buffer.WriteString(resRes.AllocateOutput)
	buffer.WriteString(resRes.SetupOutput)
	buffer.WriteString(resRes.ProvisionOutput)

	err = saveLog(p.options.Logs, resultsFile, buffer.Bytes())
	if err != nil {
		return err
	}

	printf("Allocation output for job %s saved to %s/%s", s.d.JobId, p.options.Logs, resultsFile)
	return nil
}

func TestFlingerQueue(system *System) string {
	if system.Queue != "" {
		return system.Queue
	}
	return system.Name
}

// buildProvisionData returns the provision_data block sent to Testflinger for
// the given system. When the system defines an explicit provision-data map it
// is used as-is, fully replacing the image shorthand. Setting both image and
// provision-data is ambiguous and is rejected with an error. Otherwise the
// image is mapped to a url (when it parses as a URL) or a distro.
func buildProvisionData(system *System) (map[string]interface{}, error) {
	if len(system.ProvisionData) > 0 {
		if system.Image != "" && system.Image != system.Name {
			return nil, fmt.Errorf("system %s sets both image and provision-data; set only one", system.Name)
		}
		return system.ProvisionData, nil
	}

	if system.Image == "" || system.Image == system.Name {
		return nil, nil
	}

	// In case the image is a url, then the provisioning data is used with
	// url, otherwise it is used with distro.
	if _, err := url.ParseRequestURI(system.Image); err == nil {
		return map[string]interface{}{"url": system.Image}, nil
	}
	return map[string]interface{}{"distro": system.Image}, nil
}

func getTestflingerUrl(subpath string) string {
	url := os.Getenv("TF_ENDPOINT")
	version := os.Getenv("TF_API_VERSION")
	if len(url) == 0 {
		url = "https://testflinger.canonical.com"
	}
	if len(version) == 0 {
		version = "v1"
	}
	url += "/" + version + subpath
	return url
}

func (p *TestFlingerProvider) checkAuth() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.authChecked {
		return p.authErr
	}

	if p.backend.Key != "" {
		godotenv.Overload(p.backend.Key)
	}

	p.clientID = os.Getenv("TESTFLINGER_CLIENT_ID")
	p.secretKey = os.Getenv("TESTFLINGER_SECRET_KEY")

	// Backward-compatible variable names.
	if p.clientID == "" {
		p.clientID = os.Getenv("TF_CLIENT_ID")
	}
	if p.secretKey == "" {
		p.secretKey = os.Getenv("TF_SECRET_KEY")
	}

	if (p.clientID == "") != (p.secretKey == "") {
		p.authErr = &FatalError{fmt.Errorf("both TESTFLINGER_CLIENT_ID and TESTFLINGER_SECRET_KEY must be set")}
	}

	p.authChecked = true
	return p.authErr
}

// Timing of TestFlinger requests. Variables so tests can shorten them.
var (
	// testFlingerRequestTimeout bounds a single request, including reading
	// the response, so a server that never answers cannot block a worker.
	testFlingerRequestTimeout = 1 * time.Minute

	// testFlingerRetryBudget bounds the retries of one-off requests.
	testFlingerRetryBudget = 3 * time.Minute

	// testFlingerCancelBudget bounds the retries of a job cancellation. A
	// job that is not cancelled keeps its device reserved for hours.
	testFlingerCancelBudget = 10 * time.Minute

	// testFlingerRetryDelays are the waits between attempts after a
	// transient failure; the last one repeats.
	testFlingerRetryDelays = []time.Duration{
		1 * time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 15 * time.Second, 30 * time.Second,
	}

	testFlingerPollInterval       = 15 * time.Second
	testFlingerWarnInterval       = 3 * time.Minute
	testFlingerDefaultWaitTimeout = 15 * time.Minute

	// testFlingerErrorRelog is how often an unchanged, ongoing failure is
	// reported again.
	testFlingerErrorRelog = 5 * time.Minute

	// testFlingerTokenMargin is how long before its expiry a token is renewed.
	testFlingerTokenMargin = 1 * time.Minute

	// testFlingerSubmitSettle is how long after a submission whose response
	// was lost spread keeps looking for its job before submitting again: the
	// server may still create the job after the client stopped waiting.
	testFlingerSubmitSettle = 3 * time.Minute
)

// testFlingerStatusError is a response with a non-2xx status.
type testFlingerStatusError struct {
	Method string
	Path   string
	Status int
	Body   string
}

func (e *testFlingerStatusError) Error() string {
	body := strings.TrimSpace(e.Body)
	if len(body) > 200 {
		body = body[:200] + "..."
	}
	if body == "" {
		body = "<empty>"
	}
	return fmt.Sprintf("%s %s returned HTTP %d: %s", e.Method, e.Path, e.Status, body)
}

// testFlingerTransientError is a failure worth retrying: a network error, a
// timeout, an overloaded server, or a response that is not from the API.
type testFlingerTransientError struct {
	err error
}

func (e *testFlingerTransientError) Error() string { return e.err.Error() }
func (e *testFlingerTransientError) Unwrap() error { return e.err }

func isTestFlingerTransient(err error) bool {
	var terr *testFlingerTransientError
	return errors.As(err, &terr)
}

var errTestFlingerNoResult = errors.New("TestFlinger has no result for the job yet")

// testFlingerRetry paces the retries of one operation and reports its
// failures without repeating the same message on every attempt.
type testFlingerRetry struct {
	what     string
	attempt  int
	lastMsg  string
	lastLog  time.Time
	failedAt time.Time
}

func newTestFlingerRetry(what string) *testFlingerRetry {
	return &testFlingerRetry{what: what}
}

func (r *testFlingerRetry) ok() {
	if !r.failedAt.IsZero() {
		printf("Could %s again after %s of failures.", r.what, time.Since(r.failedAt).Round(time.Second))
	}
	r.attempt = 0
	r.lastMsg = ""
	r.failedAt = time.Time{}
}

// failed records a transient failure, logging it when it is new, differs
// from the previous one, or has persisted for testFlingerErrorRelog.
func (r *testFlingerRetry) failed(err error) {
	now := time.Now()
	if r.failedAt.IsZero() {
		r.failedAt = now
	}
	msg := err.Error()
	if msg != r.lastMsg || now.Sub(r.lastLog) >= testFlingerErrorRelog {
		if r.lastMsg == "" {
			printf("Cannot %s, retrying: %v", r.what, err)
		} else {
			printf("Still cannot %s after %s, retrying: %v", r.what, now.Sub(r.failedAt).Round(time.Second), err)
		}
		r.lastMsg = msg
		r.lastLog = now
	}
	r.attempt++
}

// wait records err and sleeps before the next attempt, or returns an error
// if the deadline would pass first or ctx is done.
func (r *testFlingerRetry) wait(ctx context.Context, deadline time.Time, err error) error {
	r.failed(err)
	i := r.attempt - 1
	if i >= len(testFlingerRetryDelays) {
		i = len(testFlingerRetryDelays) - 1
	}
	delay := testFlingerRetryDelays[i]
	if time.Now().Add(delay).After(deadline) {
		elapsed := time.Since(r.failedAt).Round(time.Second)
		return &testFlingerTransientError{fmt.Errorf("gave up trying to %s after %d attempts in %s: %v", r.what, r.attempt, elapsed, err)}
	}
	if serr := sleepContext(ctx, delay); serr != nil {
		return fmt.Errorf("stopped trying to %s: %v", r.what, serr)
	}
	return nil
}

func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// accessToken returns a cached access token, requesting a new one when
// there is none or it is about to expire. Without credentials there is no
// token and requests are sent unauthenticated.
func (p *TestFlingerProvider) accessToken(ctx context.Context) (string, error) {
	if p.clientID == "" && p.secretKey == "" {
		return "", nil
	}
	p.tokenMu.Lock()
	defer p.tokenMu.Unlock()
	if p.token != "" && time.Now().Before(p.tokenExpiry) {
		return p.token, nil
	}

	req, err := http.NewRequest("POST", getTestflingerUrl("/oauth2/token"), nil)
	if err != nil {
		return "", &FatalError{fmt.Errorf("cannot create TestFlinger token request: %v", err)}
	}
	req = req.WithContext(ctx)
	req.Header.Set("Content-Type", "application/json")
	req.SetBasicAuth(p.clientID, p.secretKey)

	status, data, err := p.roundTrip(ctx, req)
	if err != nil {
		return "", fmt.Errorf("cannot obtain TestFlinger access token: %w", err)
	}
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		return "", &FatalError{fmt.Errorf("TestFlinger rejected the client credentials (HTTP %d): %s", status, strings.TrimSpace(string(data)))}
	}
	if status < 200 || status >= 300 {
		return "", fmt.Errorf("cannot obtain TestFlinger access token: %w", classifyStatus(&testFlingerStatusError{"POST", req.URL.Path, status, string(data)}))
	}
	var tokenResp testFlingerTokenResponse
	if err := json.Unmarshal(data, &tokenResp); err != nil || tokenResp.AccessToken == "" {
		return "", &testFlingerTransientError{fmt.Errorf("TestFlinger token response has no access_token (HTTP %d): %.200s", status, data)}
	}
	lifetime := time.Duration(tokenResp.ExpiresIn) * time.Second
	if lifetime <= 0 {
		lifetime = 5 * time.Minute
	}
	p.token = tokenResp.AccessToken
	// Renew ahead of expiry, but never so early that a short-lived token
	// is renewed on every request.
	p.tokenExpiry = time.Now().Add(lifetime - min(testFlingerTokenMargin, lifetime/2))
	return p.token, nil
}

func (p *TestFlingerProvider) dropToken(token string) {
	p.tokenMu.Lock()
	if p.token == token {
		p.token = ""
	}
	p.tokenMu.Unlock()
}

// roundTrip sends req and reads the whole response. Network errors and
// timeouts are transient unless ctx is done.
func (p *TestFlingerProvider) roundTrip(ctx context.Context, req *http.Request) (int, []byte, error) {
	resp, err := p.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return 0, nil, ctx.Err()
		}
		return 0, nil, &testFlingerTransientError{err}
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		if ctx.Err() != nil {
			return 0, nil, ctx.Err()
		}
		return 0, nil, &testFlingerTransientError{fmt.Errorf("cannot read TestFlinger response: %v", err)}
	}
	return resp.StatusCode, data, nil
}

func classifyStatus(err *testFlingerStatusError) error {
	switch {
	case err.Status >= 500, err.Status == http.StatusTooManyRequests, err.Status == http.StatusRequestTimeout:
		return &testFlingerTransientError{err}
	}
	return err
}

// do sends an API request and decodes a 2xx response into result, if given.
// Transient failures are retried for up to budget; with a zero budget the
// request is tried once. A rejected token is renewed and the request repeated
// once, without counting as a failure. Non-2xx responses are returned as
// *testFlingerStatusError, possibly wrapped as transient. The returned status
// is that of the successful response.
func (p *TestFlingerProvider) do(ctx context.Context, budget time.Duration, method, subpath string, params interface{}, result interface{}) (int, error) {
	if p.authErr != nil {
		return 0, p.authErr
	}

	var data []byte
	if params != nil {
		var err error
		data, err = json.Marshal(params)
		if err != nil {
			return 0, fmt.Errorf("cannot marshal TestFlinger request parameters: %s", err)
		}
	}

	path := strings.SplitN(subpath, "?", 2)[0]
	retry := newTestFlingerRetry(fmt.Sprintf("%s %s", method, path))
	deadline := time.Now().Add(budget)
	renewed := false
	for {
		status, err := p.attempt(ctx, method, subpath, data, result)
		var serr *testFlingerStatusError
		if errors.As(err, &serr) && serr.Status == http.StatusUnauthorized && !renewed {
			renewed = true
			continue
		}
		if err == nil || !isTestFlingerTransient(err) || budget == 0 {
			if err == nil {
				retry.ok()
			}
			return status, err
		}
		if werr := retry.wait(ctx, deadline, err); werr != nil {
			return 0, werr
		}
	}
}

func (p *TestFlingerProvider) attempt(ctx context.Context, method, subpath string, data []byte, result interface{}) (int, error) {
	token, err := p.accessToken(ctx)
	if err != nil {
		return 0, err
	}
	var body io.Reader
	if data != nil {
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequest(method, getTestflingerUrl(subpath), body)
	if err != nil {
		return 0, &FatalError{fmt.Errorf("cannot create HTTP request: %v", err)}
	}
	req = req.WithContext(ctx)
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	status, respData, err := p.roundTrip(ctx, req)
	if err != nil {
		return 0, err
	}
	if status < 200 || status >= 300 {
		if status == http.StatusUnauthorized {
			p.dropToken(token)
		}
		return status, classifyStatus(&testFlingerStatusError{method, req.URL.Path, status, string(respData)})
	}
	trimmed := bytes.TrimSpace(respData)
	if status == http.StatusNoContent {
		return status, nil
	}
	if result == nil {
		// Actions answer "OK". Anything else that is not JSON (e.g. a proxy
		// or login page answering 200) means the API was not reached.
		if len(trimmed) == 0 || string(trimmed) == "OK" || json.Valid(trimmed) {
			return status, nil
		}
		return status, testFlingerNonJSON(method, req.URL.Path, status, trimmed)
	}
	if len(trimmed) == 0 {
		// The API answers 204 when it has nothing; an empty 200 did not come from it.
		return status, &testFlingerTransientError{fmt.Errorf("%s %s returned an empty response (HTTP %d)", method, req.URL.Path, status)}
	}
	if err := json.Unmarshal(trimmed, result); err != nil {
		if !json.Valid(trimmed) {
			return status, testFlingerNonJSON(method, req.URL.Path, status, trimmed)
		}
		return status, fmt.Errorf("cannot decode TestFlinger response to %s %s: %v", method, req.URL.Path, err)
	}
	return status, nil
}

// testFlingerNonJSON reports a response that is typically an HTML error,
// login or proxy page: the API was not reached.
func testFlingerNonJSON(method, path string, status int, data []byte) error {
	snippet := string(data)
	if len(snippet) > 200 {
		snippet = snippet[:200] + "..."
	}
	return &testFlingerTransientError{fmt.Errorf("%s %s returned a non-JSON response (HTTP %d); check that TF_ENDPOINT is correct: %s", method, path, status, snippet)}
}
