package spread

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeTestFlinger models the parts of the Testflinger v1 API spread uses.
// Hooks may fail a request by writing a response and returning true.
type fakeTestFlinger struct {
	t      *testing.T
	server *httptest.Server

	mu       sync.Mutex
	jobs     map[string]*fakeTestFlingerJob
	order    []string
	requests map[string]int
	tokens   int
	// hook runs before the default handling of every API request; the key
	// is "METHOD /path" with the job ID replaced by "ID".
	hook func(w http.ResponseWriter, r *http.Request, key string, n int) bool
}

type fakeTestFlingerJob struct {
	id     string
	tags   []string
	result map[string]interface{}
}

func newFakeTestFlinger(t *testing.T) *fakeTestFlinger {
	f := &fakeTestFlinger{t: t, jobs: map[string]*fakeTestFlingerJob{}, requests: map[string]int{}}
	f.server = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.server.Close)
	t.Setenv("TF_ENDPOINT", f.server.URL)
	t.Setenv("TF_API_VERSION", "v1")
	return f
}

func (f *fakeTestFlinger) provider() *TestFlingerProvider {
	return &TestFlingerProvider{
		backend:     &Backend{Name: "testflinger", HaltTimeout: Timeout{time.Hour}},
		options:     &Options{},
		client:      &http.Client{Timeout: testFlingerRequestTimeout},
		authChecked: true,
		clientID:    "client",
		secretKey:   "secret",
	}
}

func (f *fakeTestFlinger) count(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requests[key]
}

func (f *fakeTestFlinger) tokenCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.tokens
}

func (f *fakeTestFlinger) jobCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.jobs)
}

func (f *fakeTestFlinger) setResult(id string, result map[string]interface{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.jobs[id].result = result
}

func (f *fakeTestFlinger) state(id string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, _ := f.jobs[id].result["job_state"].(string)
	return s
}

func (f *fakeTestFlinger) serve(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/v1")
	if path == "/oauth2/token" {
		f.mu.Lock()
		f.tokens++
		n := f.tokens
		f.mu.Unlock()
		if f.hook != nil && f.hook(w, r, "POST /oauth2/token", n) {
			return
		}
		user, pass, ok := r.BasicAuth()
		if !ok || user != "client" || pass != "secret" {
			http.Error(w, "bad credentials", http.StatusUnauthorized)
			return
		}
		fmt.Fprintf(w, `{"access_token":"token-%d","token_type":"Bearer","expires_in":600}`, n)
		return
	}
	if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer token-") {
		http.Error(w, "no token", http.StatusUnauthorized)
		return
	}

	parts := strings.Split(strings.Trim(path, "/"), "/")
	id := ""
	if len(parts) >= 2 && parts[1] != "search" {
		id = parts[1]
		parts[1] = "ID"
	}
	key := r.Method + " /" + strings.Join(parts, "/")
	f.mu.Lock()
	f.requests[key]++
	n := f.requests[key]
	f.mu.Unlock()
	if f.hook != nil && f.hook(w, r, key, n) {
		return
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	switch key {
	case "POST /job":
		var req TestFlingerRequestData
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		id := fmt.Sprintf("00000000-0000-4000-8000-%012d", len(f.jobs)+1)
		f.jobs[id] = &fakeTestFlingerJob{id: id, tags: req.Tags, result: map[string]interface{}{"job_state": "waiting"}}
		f.order = append(f.order, id)
		json.NewEncoder(w).Encode(map[string]string{"job_id": id})
	case "GET /job/search":
		q := r.URL.Query()
		var found []map[string]string
		for _, id := range f.order {
			job := f.jobs[id]
			if hasAllTags(job.tags, q["tags"]) {
				found = append(found, map[string]string{"job_id": id, "job_state": job.result["job_state"].(string)})
			}
		}
		if len(found) == 0 {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		json.NewEncoder(w).Encode(found)
	case "GET /result/ID/status", "GET /result/ID":
		job, ok := f.jobs[id]
		if !ok {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		result := map[string]interface{}{}
		for k, v := range job.result {
			if k == "device_info" && key == "GET /result/ID/status" {
				continue
			}
			result[k] = v
		}
		json.NewEncoder(w).Encode(result)
	case "POST /job/ID/action":
		job, ok := f.jobs[id]
		if !ok {
			http.Error(w, "Job not found", http.StatusNotFound)
			return
		}
		if testFlingerJobEnded(job.result["job_state"].(string)) {
			http.Error(w, "The job is already completed or cancelled", http.StatusBadRequest)
			return
		}
		job.result["job_state"] = CANCELLED
	default:
		f.t.Errorf("unexpected request %s", key)
		http.NotFound(w, r)
	}
}

func hasAllTags(have, want []string) bool {
	for _, w := range want {
		found := false
		for _, h := range have {
			found = found || h == w
		}
		if !found {
			return false
		}
	}
	return true
}

// dropConnection makes the client see a lost response.
func dropConnection(t *testing.T, w http.ResponseWriter) {
	conn, _, err := w.(http.Hijacker).Hijack()
	if err != nil {
		t.Fatalf("cannot hijack connection: %v", err)
	}
	conn.Close()
}

func fastTestFlingerTimings(t *testing.T) {
	oldDelays, oldPoll, oldRequest, oldSettle := testFlingerRetryDelays, testFlingerPollInterval, testFlingerRequestTimeout, testFlingerSubmitSettle
	testFlingerRetryDelays = []time.Duration{time.Millisecond}
	testFlingerPollInterval = time.Millisecond
	testFlingerRequestTimeout = 2 * time.Second
	testFlingerSubmitSettle = 20 * time.Millisecond
	t.Cleanup(func() {
		testFlingerRetryDelays, testFlingerPollInterval, testFlingerRequestTimeout, testFlingerSubmitSettle = oldDelays, oldPoll, oldRequest, oldSettle
	})
}

func testFlingerSystem(wait time.Duration) *System {
	return &System{Name: "dut", Backend: "testflinger", WaitTimeout: Timeout{wait}}
}

func TestTestFlingerTokenIsReused(t *testing.T) {
	fastTestFlingerTimings(t)
	f := newFakeTestFlinger(t)
	p := f.provider()
	for range 3 {
		if _, err := p.searchJobs(context.Background(), 0, nil); err != nil {
			t.Fatalf("search failed: %v", err)
		}
	}
	if got := f.tokenCount(); got != 1 {
		t.Fatalf("token requests = %d, want 1", got)
	}

	// An expired token is renewed.
	p.tokenExpiry = time.Now().Add(-time.Second)
	if _, err := p.searchJobs(context.Background(), 0, nil); err != nil {
		t.Fatalf("search failed: %v", err)
	}
	if got := f.tokenCount(); got != 2 {
		t.Fatalf("token requests after expiry = %d, want 2", got)
	}
}

func TestTestFlingerRejectedTokenIsRenewedOnce(t *testing.T) {
	fastTestFlingerTimings(t)
	f := newFakeTestFlinger(t)
	f.hook = func(w http.ResponseWriter, r *http.Request, key string, n int) bool {
		if key == "GET /job/search" && n == 1 {
			http.Error(w, "token revoked", http.StatusUnauthorized)
			return true
		}
		return false
	}
	p := f.provider()
	if _, err := p.searchJobs(context.Background(), 0, nil); err != nil {
		t.Fatalf("search failed: %v", err)
	}
	if got := f.tokenCount(); got != 2 {
		t.Fatalf("token requests = %d, want 2", got)
	}
}

func TestTestFlingerBadCredentialsAreFatal(t *testing.T) {
	fastTestFlingerTimings(t)
	f := newFakeTestFlinger(t)
	p := f.provider()
	p.secretKey = "wrong"
	_, err := p.Allocate(context.Background(), testFlingerSystem(time.Minute))
	if _, ok := err.(*FatalError); !ok {
		t.Fatalf("Allocate error = %#v, want *FatalError", err)
	}
	if f.tokenCount() != 1 || f.jobCount() != 0 {
		t.Fatalf("token requests = %d, jobs = %d, want 1 and 0", f.tokenCount(), f.jobCount())
	}
}

func TestTestFlingerClientErrorsAreNotRetried(t *testing.T) {
	fastTestFlingerTimings(t)
	f := newFakeTestFlinger(t)
	f.hook = func(w http.ResponseWriter, r *http.Request, key string, n int) bool {
		if key == "GET /job/search" {
			http.Error(w, `{"message":"Invalid tags"}`, http.StatusBadRequest)
			return true
		}
		return false
	}
	p := f.provider()
	_, err := p.searchJobs(context.Background(), time.Minute, nil)
	var serr *testFlingerStatusError
	if !errors.As(err, &serr) || serr.Status != http.StatusBadRequest || isTestFlingerTransient(err) {
		t.Fatalf("search error = %v, want non-transient HTTP 400", err)
	}
	if got := f.count("GET /job/search"); got != 1 {
		t.Fatalf("search requests = %d, want 1", got)
	}
}

func TestTestFlingerServerErrorsAreRetried(t *testing.T) {
	fastTestFlingerTimings(t)
	f := newFakeTestFlinger(t)
	f.hook = func(w http.ResponseWriter, r *http.Request, key string, n int) bool {
		if key == "GET /job/search" && n <= 3 {
			http.Error(w, "<html>502 Bad Gateway</html>", http.StatusBadGateway)
			return true
		}
		return false
	}
	p := f.provider()
	if _, err := p.searchJobs(context.Background(), time.Minute, nil); err != nil {
		t.Fatalf("search failed: %v", err)
	}
	if got := f.count("GET /job/search"); got != 4 {
		t.Fatalf("search requests = %d, want 4", got)
	}
}

func TestTestFlingerRequestTimeout(t *testing.T) {
	fastTestFlingerTimings(t)
	testFlingerRequestTimeout = 50 * time.Millisecond
	f := newFakeTestFlinger(t)
	release := make(chan struct{})
	defer close(release)
	f.hook = func(w http.ResponseWriter, r *http.Request, key string, n int) bool {
		if key == "GET /job/search" {
			<-release
			return true
		}
		return false
	}
	p := f.provider()
	start := time.Now()
	_, err := p.searchJobs(context.Background(), 0, nil)
	if !isTestFlingerTransient(err) {
		t.Fatalf("search error = %v, want a transient timeout", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("request took %s despite the request timeout", elapsed)
	}
}

func TestTestFlingerAllocateSurvivesOutage(t *testing.T) {
	fastTestFlingerTimings(t)
	f := newFakeTestFlinger(t)
	outage := 0
	f.hook = func(w http.ResponseWriter, r *http.Request, key string, n int) bool {
		// The token endpoint and the poll fail for a while, as in a TLS
		// handshake outage, far beyond what a one-off request retries.
		if (key == "GET /result/ID/status" || key == "POST /oauth2/token") && n > 1 && outage < 40 {
			outage++
			dropConnection(t, w)
			return true
		}
		if key == "GET /result/ID/status" && n > 1 && outage >= 40 {
			f.mu.Lock()
			for _, job := range f.jobs {
				job.result = map[string]interface{}{"job_state": "reserve", "device_info": map[string]string{"device_ip": "10.1.2.3"}}
			}
			f.mu.Unlock()
		}
		return false
	}
	p := f.provider()
	p.tokenExpiry = time.Now() // force token renewal during the outage
	server, err := p.Allocate(context.Background(), testFlingerSystem(time.Minute))
	if err != nil {
		t.Fatalf("Allocate failed: %v", err)
	}
	if server.Address() != "10.1.2.3" || f.jobCount() != 1 {
		t.Fatalf("address %q with %d jobs, want 10.1.2.3 and 1 job", server.Address(), f.jobCount())
	}
}

func TestTestFlingerLostSubmitResponseFindsJob(t *testing.T) {
	fastTestFlingerTimings(t)
	f := newFakeTestFlinger(t)
	f.hook = func(w http.ResponseWriter, r *http.Request, key string, n int) bool {
		if key == "POST /job" && n == 1 {
			// Create the job (the nested call is POST /job #2), then lose the response.
			rec := httptest.NewRecorder()
			f.serve(rec, r)
			dropConnection(t, w)
			return true
		}
		return false
	}
	p := f.provider()
	job, err := p.requestDevice(context.Background(), testFlingerSystem(time.Minute), time.Now().Add(time.Minute))
	if err != nil {
		t.Fatalf("requestDevice failed: %v", err)
	}
	if f.jobCount() != 1 || job.d.JobId != f.order[0] {
		t.Fatalf("got job %q with %d jobs created, want the first and only job", job.d.JobId, f.jobCount())
	}
}

func TestTestFlingerLostSubmitResponseWithoutJobResubmits(t *testing.T) {
	fastTestFlingerTimings(t)
	f := newFakeTestFlinger(t)
	f.hook = func(w http.ResponseWriter, r *http.Request, key string, n int) bool {
		if key == "POST /job" && n == 1 {
			dropConnection(t, w)
			return true
		}
		return false
	}
	p := f.provider()
	if _, err := p.requestDevice(context.Background(), testFlingerSystem(time.Minute), time.Now().Add(time.Minute)); err != nil {
		t.Fatalf("requestDevice failed: %v", err)
	}
	// It looks for the job until the settle window ends, then submits again.
	if f.jobCount() != 1 || f.count("GET /job/search") < 2 || f.count("POST /job") != 2 {
		t.Fatalf("jobs=%d searches=%d submissions=%d, want 1, several, 2", f.jobCount(), f.count("GET /job/search"), f.count("POST /job"))
	}
}

func TestTestFlingerLostSubmitJobCreatedLateIsFound(t *testing.T) {
	fastTestFlingerTimings(t)
	testFlingerSubmitSettle = time.Minute
	f := newFakeTestFlinger(t)
	const late = "00000000-0000-4000-8000-0000000000aa"
	var tags []string
	f.hook = func(w http.ResponseWriter, r *http.Request, key string, n int) bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		switch {
		case key == "POST /job" && n == 1:
			var req TestFlingerRequestData
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("cannot decode job request: %v", err)
			}
			tags = req.Tags
			dropConnection(t, w)
			return true
		case key == "GET /job/search" && n == 3:
			// The server creates the job of the lost request only now.
			f.jobs[late] = &fakeTestFlingerJob{id: late, tags: tags, result: map[string]interface{}{"job_state": "waiting"}}
			f.order = append(f.order, late)
		}
		return false
	}
	p := f.provider()
	job, err := p.requestDevice(context.Background(), testFlingerSystem(time.Minute), time.Now().Add(time.Minute))
	if err != nil {
		t.Fatalf("requestDevice failed: %v", err)
	}
	if job.d.JobId != late || f.jobCount() != 1 || f.count("POST /job") != 1 {
		t.Fatalf("got job %s with %d jobs after %d submissions, want the late job alone after 1", job.d.JobId, f.jobCount(), f.count("POST /job"))
	}
}

// Without search, spread cannot see the job a lost request created. This
// pins that known limitation: the job is left to the warning in the log.
func TestTestFlingerForbiddenSearchLeavesLostJobUntracked(t *testing.T) {
	fastTestFlingerTimings(t)
	f := newFakeTestFlinger(t)
	f.hook = func(w http.ResponseWriter, r *http.Request, key string, n int) bool {
		switch {
		case key == "POST /job" && n == 1:
			// Create the job (the nested call is POST /job #2), then lose the response.
			f.serve(httptest.NewRecorder(), r)
			dropConnection(t, w)
			return true
		case key == "GET /job/search":
			http.Error(w, "forbidden", http.StatusForbidden)
			return true
		}
		return false
	}
	p := f.provider()
	job, err := p.requestDevice(context.Background(), testFlingerSystem(time.Minute), time.Now().Add(time.Minute))
	if err != nil {
		t.Fatalf("requestDevice failed: %v", err)
	}
	if err := job.Discard(context.Background()); err != nil {
		t.Fatalf("Discard failed: %v", err)
	}
	lost := f.order[0]
	if f.jobCount() != 2 || job.d.JobId == lost || f.state(job.d.JobId) != CANCELLED || f.state(lost) != "waiting" {
		t.Fatalf("jobs=%d tracked=%s (%s) lost=%s (%s); want the tracked job cancelled and the lost one still waiting",
			f.jobCount(), job.d.JobId, f.state(job.d.JobId), lost, f.state(lost))
	}
}

func TestTestFlingerEndedJobReportsPhase(t *testing.T) {
	fastTestFlingerTimings(t)
	f := newFakeTestFlinger(t)
	f.hook = func(w http.ResponseWriter, r *http.Request, key string, n int) bool {
		if key == "GET /result/ID/status" {
			f.mu.Lock()
			for _, job := range f.jobs {
				job.result = map[string]interface{}{"job_state": "complete", "setup_status": 0, "provision_status": 1}
			}
			f.mu.Unlock()
		}
		return false
	}
	p := f.provider()
	_, err := p.Allocate(context.Background(), testFlingerSystem(time.Minute))
	want := `TestFlinger job 00000000-0000-4000-8000-000000000001 ended in state "complete" before its device could be used: provision phase exited with status 1`
	if err == nil || err.Error() != want {
		t.Fatalf("Allocate error = %v, want %q", err, want)
	}
	// The job had ended, so cancelling it was a no-op rather than a failure.
	if got := f.count("POST /job/ID/action"); got != 1 {
		t.Fatalf("cancel requests = %d, want 1", got)
	}
}

func TestTestFlingerWaitTimeoutCancelsJob(t *testing.T) {
	fastTestFlingerTimings(t)
	f := newFakeTestFlinger(t)
	p := f.provider()
	_, err := p.Allocate(context.Background(), testFlingerSystem(50*time.Millisecond))
	want := `TestFlinger job 00000000-0000-4000-8000-000000000001 was still in state "waiting" after wait-timeout of 50ms`
	if err == nil || err.Error() != want {
		t.Fatalf("Allocate error = %v, want %q", err, want)
	}
	if got := f.state(f.order[0]); got != CANCELLED {
		t.Fatalf("job state = %q, want cancelled", got)
	}
	// The submission was answered, so there are no duplicates to look for.
	if got := f.count("GET /job/search"); got != 0 {
		t.Fatalf("%d job searches, want none", got)
	}
}

func TestTestFlingerShutdownCancelsJob(t *testing.T) {
	fastTestFlingerTimings(t)
	f := newFakeTestFlinger(t)
	p := f.provider()
	ctx, cancel := context.WithCancel(context.Background())
	f.hook = func(w http.ResponseWriter, r *http.Request, key string, n int) bool {
		if key == "GET /result/ID/status" && n == 3 {
			cancel()
		}
		return false
	}
	_, err := p.Allocate(ctx, testFlingerSystem(time.Hour))
	if err == nil || !strings.Contains(err.Error(), "stopped") {
		t.Fatalf("Allocate error = %v, want it to stop", err)
	}
	if got := f.state(f.order[0]); got != CANCELLED {
		t.Fatalf("job state = %q, want cancelled", got)
	}
}

func TestTestFlingerFailedCancelIsKeptForDiscard(t *testing.T) {
	fastTestFlingerTimings(t)
	f := newFakeTestFlinger(t)
	var down atomic.Bool
	down.Store(true)
	f.hook = func(w http.ResponseWriter, r *http.Request, key string, n int) bool {
		if key == "POST /job/ID/action" && down.Load() {
			http.Error(w, "forbidden", http.StatusForbidden)
			return true
		}
		return false
	}
	p := f.provider()
	system := testFlingerSystem(50 * time.Millisecond)
	_, err := p.Allocate(context.Background(), system)
	var undiscarded *UndiscardedError
	if !errors.As(err, &undiscarded) || !strings.Contains(err.Error(), "after wait-timeout") {
		t.Fatalf("Allocate error = %v, want the wait timeout with the job left behind", err)
	}

	// The job goes through the reuse file to a later "spread -discard".
	filename := filepath.Join(t.TempDir(), "reuse.yaml")
	reuse, err := OpenReuse(filename)
	if err != nil {
		t.Fatal(err)
	}
	if err := reuse.Add(undiscarded.Server, ""); err != nil {
		t.Fatal(err)
	}
	reuse.Close()
	if reuse, err = OpenReuse(filename); err != nil {
		t.Fatal(err)
	}
	defer reuse.Close()
	rsystems := reuse.ReuseSystems(system)
	if len(rsystems) != 1 || rsystems[0].Address != "" {
		t.Fatalf("reuse file holds %+v, want the one job without an address", rsystems)
	}
	down.Store(false)
	server, err := p.Reuse(context.Background(), rsystems[0], system)
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Discard(context.Background()); err != nil {
		t.Fatalf("Discard failed: %v", err)
	}
	if got := f.state(f.order[0]); got != CANCELLED {
		t.Fatalf("job state = %q, want cancelled", got)
	}
	if err := reuse.Remove(server); err != nil || len(reuse.ReuseSystems(system)) != 0 {
		t.Fatalf("Remove = %v, %d left in reuse file", err, len(reuse.ReuseSystems(system)))
	}
}

func TestTestFlingerLateDuplicateIsCancelled(t *testing.T) {
	fastTestFlingerTimings(t)
	f := newFakeTestFlinger(t)
	const late = "00000000-0000-4000-8000-0000000000aa"
	var tags []string
	f.hook = func(w http.ResponseWriter, r *http.Request, key string, n int) bool {
		if key != "POST /job" {
			return false
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if n == 1 {
			// The first request reaches the server, which creates its job
			// only after spread has looked for it and submitted again.
			var req TestFlingerRequestData
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("cannot decode job request: %v", err)
			}
			tags = req.Tags
			dropConnection(t, w)
			return true
		}
		if n == 2 {
			f.jobs[late] = &fakeTestFlingerJob{id: late, tags: tags, result: map[string]interface{}{"job_state": "waiting"}}
			f.order = append(f.order, late)
		}
		return false
	}
	p := f.provider()
	_, err := p.Allocate(context.Background(), testFlingerSystem(50*time.Millisecond))
	if err == nil || !strings.Contains(err.Error(), "after wait-timeout") {
		t.Fatalf("Allocate error = %v, want a wait timeout", err)
	}
	if f.jobCount() != 2 {
		t.Fatalf("%d jobs, want the tracked one and the late duplicate", f.jobCount())
	}
	for _, id := range f.order {
		if got := f.state(id); got != CANCELLED {
			t.Fatalf("job %s is %q, want cancelled", id, got)
		}
	}
}

func TestTestFlingerShortLivedTokenIsReused(t *testing.T) {
	fastTestFlingerTimings(t)
	f := newFakeTestFlinger(t)
	f.hook = func(w http.ResponseWriter, r *http.Request, key string, n int) bool {
		if key == "POST /oauth2/token" {
			fmt.Fprintf(w, `{"access_token":"token-%d","token_type":"Bearer","expires_in":30}`, n)
			return true
		}
		return false
	}
	p := f.provider()
	for range 3 {
		if _, err := p.searchJobs(context.Background(), 0, url.Values{"tags": {"spread"}}); err != nil {
			t.Fatal(err)
		}
	}
	if got := f.tokenCount(); got != 1 {
		t.Fatalf("%d tokens for 3 requests within a 30s token lifetime, want 1", got)
	}
}

func TestTestFlingerUnexpectedSuccessBodiesAreRetried(t *testing.T) {
	fastTestFlingerTimings(t)
	f := newFakeTestFlinger(t)
	p := f.provider()
	job, err := p.requestDevice(context.Background(), testFlingerSystem(time.Minute), time.Now().Add(time.Minute))
	if err != nil {
		t.Fatalf("requestDevice failed: %v", err)
	}
	f.hook = func(w http.ResponseWriter, r *http.Request, key string, n int) bool {
		switch {
		case key == "POST /job/ID/action" && n == 1:
			// A login or proxy page answering 200 did not cancel anything.
			w.Header().Set("Content-Type", "text/html")
			fmt.Fprint(w, "<html>Sign in</html>")
			return true
		case key == "GET /job/search" && n == 1:
			// Searches answer a JSON list, or 204: an empty 200 is not "no jobs".
			return true
		}
		return false
	}
	if err := job.Discard(context.Background()); err != nil {
		t.Fatalf("Discard failed: %v", err)
	}
	if f.state(job.d.JobId) != CANCELLED || f.count("POST /job/ID/action") != 2 {
		t.Fatalf("state %q after %d cancels, want cancelled after 2", f.state(job.d.JobId), f.count("POST /job/ID/action"))
	}
	_, err = p.searchJobs(context.Background(), 0, url.Values{"tags": {"spread"}})
	if !isTestFlingerTransient(err) {
		t.Fatalf("empty search response: %v, want a transient error", err)
	}
}

func TestTestFlingerStatusEndpointFallback(t *testing.T) {
	fastTestFlingerTimings(t)
	f := newFakeTestFlinger(t)
	f.hook = func(w http.ResponseWriter, r *http.Request, key string, n int) bool {
		switch key {
		case "GET /result/ID/status":
			http.NotFound(w, r)
			return true
		case "GET /result/ID":
			f.mu.Lock()
			for _, job := range f.jobs {
				job.result = map[string]interface{}{"job_state": "allocated", "device_info": map[string]string{"device_ip": "10.1.2.3"}}
			}
			f.mu.Unlock()
		}
		return false
	}
	p := f.provider()
	server, err := p.Allocate(context.Background(), testFlingerSystem(time.Minute))
	if err != nil {
		t.Fatalf("Allocate failed: %v", err)
	}
	if server.Address() != "10.1.2.3" || f.count("GET /result/ID/status") != 1 {
		t.Fatalf("address %q after %d status requests, want 10.1.2.3 after 1", server.Address(), f.count("GET /result/ID/status"))
	}
}

func TestTestFlingerDiscard(t *testing.T) {
	fastTestFlingerTimings(t)
	f := newFakeTestFlinger(t)
	p := f.provider()
	job, err := p.requestDevice(context.Background(), testFlingerSystem(time.Minute), time.Now().Add(time.Minute))
	if err != nil {
		t.Fatalf("requestDevice failed: %v", err)
	}
	f.hook = func(w http.ResponseWriter, r *http.Request, key string, n int) bool {
		if key == "POST /job/ID/action" && n <= 2 {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return true
		}
		return false
	}
	if err := job.Discard(context.Background()); err != nil {
		t.Fatalf("Discard failed: %v", err)
	}
	if f.state(job.d.JobId) != CANCELLED || f.count("POST /job/ID/action") != 3 {
		t.Fatalf("state %q after %d cancels, want cancelled after 3", f.state(job.d.JobId), f.count("POST /job/ID/action"))
	}
	// Cancelling an ended job succeeds.
	if err := job.Discard(context.Background()); err != nil {
		t.Fatalf("second Discard failed: %v", err)
	}
	// An unknown job is an error naming it.
	missing := &TestFlingerJob{p: p, d: TestFlingerJobData{JobId: "00000000-0000-4000-8000-00000000ffff"}}
	err = missing.Discard(context.Background())
	if err == nil || !strings.Contains(err.Error(), "cannot cancel TestFlinger job 00000000-0000-4000-8000-00000000ffff") || !strings.Contains(err.Error(), "404") {
		t.Fatalf("Discard of unknown job = %v", err)
	}
}

func TestTestFlingerNonJSONResponseIsTransient(t *testing.T) {
	fastTestFlingerTimings(t)
	f := newFakeTestFlinger(t)
	f.hook = func(w http.ResponseWriter, r *http.Request, key string, n int) bool {
		if key == "GET /job/search" && n == 1 {
			w.Write([]byte("<html>login</html>"))
			return true
		}
		return false
	}
	p := f.provider()
	if _, err := p.searchJobs(context.Background(), time.Minute, nil); err != nil {
		t.Fatalf("search failed: %v", err)
	}
	if got := f.count("GET /job/search"); got != 2 {
		t.Fatalf("search requests = %d, want 2", got)
	}
}

func TestTestFlingerCreatedAtFormats(t *testing.T) {
	for _, in := range []string{`{"$date":"2026-12-09T10:00:00Z"}`, `"2026-12-09T10:00:00Z"`, `"2026-12-09T10:00:00.123456"`} {
		var c CreatedAt
		if err := json.Unmarshal([]byte(in), &c); err != nil {
			t.Fatalf("cannot parse %s: %v", in, err)
		}
		if c.Date.Truncate(time.Second) != time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC) {
			t.Fatalf("parsed %s as %s", in, c.Date)
		}
	}
	// A null timestamp, e.g. from a job search, leaves the time unset.
	var d TestFlingerJobData
	if err := json.Unmarshal([]byte(`{"job_id":"x","created_at":null}`), &d); err != nil || !d.CreatedAt.Date.IsZero() {
		t.Fatalf("null created_at: err = %v, date = %s", err, d.CreatedAt.Date)
	}
}
