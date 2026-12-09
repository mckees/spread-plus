package spread

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/net/context"
)

func TestStopCancelsContentPreparation(t *testing.T) {
	r := &Runner{}
	contentStarted := make(chan struct{})
	r.contentTomb.Go(func() error {
		close(contentStarted)
		<-r.contentTomb.Dying()
		return nil
	})
	<-contentStarted

	r.tomb.Go(func() error {
		return r.contentTomb.Wait()
	})
	stopped := make(chan error, 1)
	go func() {
		stopped <- r.Stop()
	}()

	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("runner stop failed: %v", err)
		}
	case <-time.After(time.Second):
		r.contentTomb.Kill(nil)
		t.Fatal("runner stop did not cancel content preparation")
	}
}

type fakeProvider struct {
	backend  *Backend
	allocate func() (Server, error)
	reuse    func(rsystem *ReuseSystem) (Server, error)

	mu    sync.Mutex
	calls int
}

func (p *fakeProvider) Backend() *Backend     { return p.backend }
func (p *fakeProvider) GarbageCollect() error { return nil }
func (p *fakeProvider) Reuse(ctx context.Context, rsystem *ReuseSystem, system *System) (Server, error) {
	if p.reuse == nil {
		return nil, errors.New("not supported")
	}
	return p.reuse(rsystem)
}
func (p *fakeProvider) Allocate(ctx context.Context, system *System) (Server, error) {
	p.mu.Lock()
	p.calls++
	p.mu.Unlock()
	return p.allocate()
}

type fakeServer struct {
	system     *System
	address    string
	data       interface{}
	discardErr error
}

func (s *fakeServer) Provider() Provider                { return nil }
func (s *fakeServer) Address() string                   { return s.address }
func (s *fakeServer) Discard(ctx context.Context) error { return s.discardErr }
func (s *fakeServer) ReuseData() interface{}            { return s.data }
func (s *fakeServer) SerialOutput() (string, error)     { return "", nil }
func (s *fakeServer) System() *System                   { return s.system }
func (s *fakeServer) Label() string                     { return s.address }
func (s *fakeServer) String() string                    { return s.system.Name + " (" + s.address + ")" }

func newTestRunner(t *testing.T, p Provider) *Runner {
	reuse, err := OpenReuse(filepath.Join(t.TempDir(), "reuse.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(reuse.Close)
	return &Runner{
		options:      &Options{},
		providers:    map[string]Provider{"fake": p},
		reserved:     map[string]bool{},
		reuse:        reuse,
		report:       NewReport(),
		systemErrors: map[*System]string{},
	}
}

func TestAllocateDoesNotResubmitAfterLongAllocation(t *testing.T) {
	old := allocateWindow
	allocateWindow = 10 * time.Millisecond
	defer func() { allocateWindow = old }()

	// Allocate outlasts the window, as a Testflinger wait-timeout does.
	p := &fakeProvider{backend: &Backend{Name: "fake"}, allocate: func() (Server, error) {
		time.Sleep(30 * time.Millisecond)
		return nil, errors.New("wait timeout reached")
	}}
	r := newTestRunner(t, p)
	system := &System{Name: "dut", Backend: "fake"}
	// Ready timers used to make the retry a coin toss; repeat to catch that.
	for range 10 {
		if client := r.allocateServer(p.backend, system); client != nil {
			t.Fatal("allocateServer returned a client")
		}
	}
	if p.calls != 10 {
		t.Fatalf("Allocate called %d times for 10 allocations, want 10", p.calls)
	}
	if want := "cannot allocate fake:dut: wait timeout reached"; r.systemErrors[system] != want {
		t.Fatalf("system error = %q, want %q", r.systemErrors[system], want)
	}
}

func TestAllocateStopsOnFatalError(t *testing.T) {
	p := &fakeProvider{backend: &Backend{Name: "fake"}, allocate: func() (Server, error) {
		return nil, &FatalError{errors.New("bad credentials")}
	}}
	r := newTestRunner(t, p)
	system := &System{Name: "dut", Backend: "fake"}
	if client := r.allocateServer(p.backend, system); client != nil {
		t.Fatal("allocateServer returned a client")
	}
	if p.calls != 1 || !strings.Contains(r.systemErrors[system], "bad credentials") {
		t.Fatalf("calls = %d, system error = %q", p.calls, r.systemErrors[system])
	}
}

func TestFailedDiscardStaysInReuseFile(t *testing.T) {
	r := newTestRunner(t, &fakeProvider{backend: &Backend{Name: "fake"}})
	system := &System{Name: "dut", Backend: "fake"}
	failing := &fakeServer{system: system, address: "10.0.0.1", discardErr: errors.New("cannot cancel job")}
	working := &fakeServer{system: system, address: "10.0.0.2"}
	for _, s := range []*fakeServer{failing, working} {
		r.reserve(s.address)
		if err := r.reuse.Add(s, ""); err != nil {
			t.Fatal(err)
		}
		r.discardServer(s)
	}
	data, err := os.ReadFile(r.reuse.filename)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "10.0.0.1") || strings.Contains(string(data), "10.0.0.2") {
		t.Fatalf("reuse file should keep only the server that was not discarded:\n%s", data)
	}
	if !r.discardFailed {
		t.Fatal("discardFailed not set")
	}
}

func TestUndiscardedAllocationsAreKeptForDiscard(t *testing.T) {
	old := allocateWindow
	allocateWindow = 10 * time.Millisecond
	defer func() { allocateWindow = old }()

	backend := &Backend{Name: "fake"}
	system := &System{Name: "dut", Backend: "fake"}
	// Each allocation times out waiting and then cannot cancel its job,
	// leaving a job that never got an address.
	jobs := 0
	p := &fakeProvider{backend: backend, allocate: func() (Server, error) {
		jobs++
		job := &fakeServer{system: system, data: map[string]string{"job_id": fmt.Sprintf("job-%d", jobs)}, discardErr: errors.New("TLS handshake timeout")}
		return nil, &UndiscardedError{Server: job, Err: errors.New("wait timeout reached")}
	}}
	r := newTestRunner(t, p)
	for range 2 {
		if client := r.allocateServer(backend, system); client != nil {
			t.Fatal("allocateServer returned a client")
		}
	}
	if got := len(r.reuse.ReuseSystems(system)); got != 2 {
		t.Fatalf("reuse file holds %d jobs, want both", got)
	}
	if r.reuse.Reusable(system) {
		t.Fatal("a job without an address is reusable")
	}
	// The retry when the run ends fails too: both stay for "spread -discard".
	r.discardUndiscarded()
	if got := len(r.reuse.ReuseSystems(system)); got != 2 || !r.discardFailed {
		t.Fatalf("after failed retry: %d jobs kept, discardFailed = %v; want 2, true", got, r.discardFailed)
	}

	// "spread -discard" reads the file back and cancels both with one worker.
	filename := r.reuse.filename
	r.reuse.Close()
	reuse, err := OpenReuse(filename)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(reuse.Close)
	var discarded []string
	p.reuse = func(rsystem *ReuseSystem) (Server, error) {
		var data map[string]string
		if err := rsystem.UnmarshalData(&data); err != nil {
			return nil, err
		}
		discarded = append(discarded, data["job_id"])
		return &fakeServer{system: system, data: data}, nil
	}
	d := newTestRunner(t, p)
	d.reuse, d.options.Discard = reuse, true
	if client := d.reuseServer(backend, system); client != nil {
		t.Fatal("reuseServer returned a client in discard mode")
	}
	slices.Sort(discarded)
	if !slices.Equal(discarded, []string{"job-1", "job-2"}) || len(reuse.ReuseSystems(system)) != 0 || d.discardFailed {
		t.Fatalf("discarded %v, %d left in reuse file, discardFailed = %v", discarded, len(reuse.ReuseSystems(system)), d.discardFailed)
	}
}

func TestRemoteArtifactFailureStopsOnlyTheWorker(t *testing.T) {
	r := newTestRunner(t, &fakeProvider{backend: &Backend{Name: "fake"}})
	system := &System{Name: "dut", Backend: "fake"}
	job := &Job{Name: "fake:dut:tests/x", System: system, Task: &Task{Name: "tests/x"}}

	var abend bool
	r.artifactsFailed(job, job.Name, &remoteArtifactsError{errors.New("use of closed network connection")}, &abend)
	if !abend || !r.tomb.Alive() {
		t.Fatalf("remote failure: abend = %v, run alive = %v; want the worker stopped and the run alive", abend, r.tomb.Alive())
	}
	if r.stats.errorCount() != 1 || !strings.Contains(r.systemErrors[system], "use of closed network connection") {
		t.Fatalf("errors = %d, system error = %q", r.stats.errorCount(), r.systemErrors[system])
	}

	abend = false
	r.artifactsFailed(job, job.Name, errors.New("tar: write error"), &abend)
	if r.tomb.Alive() {
		t.Fatal("local failure did not stop the run")
	}
}

func TestAbortReasonsInReport(t *testing.T) {
	r := newTestRunner(t, &fakeProvider{backend: &Backend{Name: "fake"}})
	r.options.Json = filepath.Join(t.TempDir(), "report.json")
	backend := &Backend{Name: "fake"}
	failed := &System{Name: "dut1", Backend: "fake"}
	other := &System{Name: "dut2", Backend: "fake"}
	job1 := &Job{Backend: backend, System: failed, Task: &Task{Name: "tests/a"}}
	job2 := &Job{Backend: backend, System: other, Task: &Task{Name: "tests/a"}}

	r.systemFailed(failed, "cannot allocate dut1: wait timeout reached")
	r.systemFailed(failed, "a later consequence")
	r.abort(job1, r.pendingReason(job1))
	r.abort(job2, r.pendingReason(job2))
	if err := r.completeReport(); err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(r.options.Json)
	if err != nil {
		t.Fatal(err)
	}
	var report Report
	if err := json.Unmarshal(data, &report); err != nil {
		t.Fatal(err)
	}
	reasons := map[string]string{}
	for _, item := range report.ExecutionItems {
		if item.Aborted {
			reasons[item.System] = item.Reason
		}
	}
	want := map[string]string{"dut1": "cannot allocate dut1: wait timeout reached", "dut2": "no worker could run it"}
	if len(reasons) != 2 || reasons["dut1"] != want["dut1"] || reasons["dut2"] != want["dut2"] {
		t.Fatalf("aborted reasons = %v, want %v", reasons, want)
	}
}
