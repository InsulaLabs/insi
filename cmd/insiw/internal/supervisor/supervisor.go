package supervisor

import (
	"fmt"
	"log/slog"
	"os"
	"sync"
	"syscall"
	"time"

	"github.com/InsulaLabs/insi/cmd/insiw/internal/metrics"
	cmd "github.com/ShinyTrinkets/overseer"
)

const (
	logRingSize     = 2000
	metricRingSize  = 180
	startTimeout    = 8 * time.Second
	stopTimeout     = 8 * time.Second
	metricsInterval = time.Second
)

type Spec struct {
	Name string
	Path string
	Args []string
	Dir  string
	Env  []string
}

type LogLine struct {
	Time   time.Time `json:"time"`
	Stream string    `json:"stream"`
	Text   string    `json:"text"`
}

type MetricPoint struct {
	Time       time.Time `json:"time"`
	RSSBytes   uint64    `json:"rssBytes"`
	CPUPercent float64   `json:"cpuPercent"`
}

type Snapshot struct {
	Name       string        `json:"name"`
	Path       string        `json:"path"`
	Args       []string      `json:"args"`
	PID        int           `json:"pid"`
	State      string        `json:"state"`
	Running    bool          `json:"running"`
	ExitCode   int           `json:"exitCode"`
	Error      string        `json:"error,omitempty"`
	StartedAt  time.Time     `json:"startedAt,omitempty"`
	RSSBytes   uint64        `json:"rssBytes"`
	CPUPercent float64       `json:"cpuPercent"`
	Logs       []LogLine     `json:"logs,omitempty"`
	Metrics    []MetricPoint `json:"metrics,omitempty"`
}

type Listener func(event string, payload any)

type Host struct {
	logger   *slog.Logger
	mu       sync.Mutex
	apps     map[string]*app
	listener Listener
	stopCh   chan struct{}
	stopped  chan struct{}
}

type app struct {
	spec          Spec
	overseer      *cmd.Overseer
	statusFeed    chan *cmd.ProcessJSON
	logFeed       chan *cmd.LogMsg
	watcherDone   chan struct{}
	superviseDone chan struct{}

	mu         sync.Mutex
	pid        int
	state      string
	running    bool
	exitCode   int
	errText    string
	startedAt  time.Time
	rssBytes   uint64
	cpuPercent float64
	logs       []LogLine
	metrics    []MetricPoint
}

func NewHost(logger *slog.Logger) *Host {
	h := &Host{
		logger:  logger,
		apps:    map[string]*app{},
		stopCh:  make(chan struct{}),
		stopped: make(chan struct{}),
	}
	go h.metricsLoop()
	return h
}

func (h *Host) SetListener(fn Listener) {
	h.mu.Lock()
	h.listener = fn
	h.mu.Unlock()
}

func (h *Host) emit(event string, payload any) {
	h.mu.Lock()
	fn := h.listener
	h.mu.Unlock()
	if fn != nil {
		fn(event, payload)
	}
}

func (h *Host) Start(spec Spec) error {
	if spec.Name == "" || spec.Path == "" {
		return fmt.Errorf("process name and path are required")
	}

	h.mu.Lock()
	if existing, ok := h.apps[spec.Name]; ok && existing.isRunning() {
		h.mu.Unlock()
		return fmt.Errorf("%s is already running", spec.Name)
	}
	if existing, ok := h.apps[spec.Name]; ok {
		h.mu.Unlock()
		_ = h.cleanup(existing)
		h.mu.Lock()
	}

	a := &app{
		spec:     spec,
		state:    "starting",
		logs:     make([]LogLine, 0, 64),
		metrics:  make([]MetricPoint, 0, 32),
		exitCode: -1,
	}
	h.apps[spec.Name] = a
	h.mu.Unlock()

	if err := h.launch(a); err != nil {
		h.mu.Lock()
		delete(h.apps, spec.Name)
		h.mu.Unlock()
		return err
	}

	deadline := time.Now().Add(startTimeout)
	for time.Now().Before(deadline) {
		h.refreshStatus(a)
		snap := a.snapshot(false)
		if snap.PID > 0 && (snap.Running || snap.State == "running" || snap.State == "starting") {
			h.emit("process", snap)
			return nil
		}
		if snap.State == "fatal" || snap.State == "finished" || snap.State == "interrupted" {
			if snap.PID > 0 || snap.ExitCode == 0 {
				// Short-lived commands can finish before the start poll observes them.
				h.emit("process", snap)
				return nil
			}
			return fmt.Errorf("%s failed to start: state=%s exit=%d %s", spec.Name, snap.State, snap.ExitCode, snap.Error)
		}
		time.Sleep(40 * time.Millisecond)
	}
	_ = h.Stop(spec.Name)
	return fmt.Errorf("timeout waiting for %s to start", spec.Name)
}

func (h *Host) launch(a *app) error {
	a.overseer = cmd.NewOverseer()
	a.statusFeed = make(chan *cmd.ProcessJSON, 64)
	a.logFeed = make(chan *cmd.LogMsg, 256)
	a.watcherDone = make(chan struct{})
	a.superviseDone = make(chan struct{})

	env := a.spec.Env
	if env == nil {
		env = os.Environ()
	}

	opts := cmd.Options{
		DelayStart: 1,
		RetryTimes: 0,
		Buffered:   true,
		Streaming:  true,
		Dir:        a.spec.Dir,
		Env:        env,
	}
	if added := a.overseer.Add(a.spec.Name, a.spec.Path, a.spec.Args, opts); added == nil {
		return fmt.Errorf("failed to register process %s", a.spec.Name)
	}

	a.overseer.WatchState(a.statusFeed)
	a.overseer.WatchLogs(a.logFeed)

	go h.watchState(a)
	go h.watchLogs(a)
	go func() {
		defer close(a.superviseDone)
		h.logger.Info("starting supervision", "app", a.spec.Name)
		a.overseer.Supervise(a.spec.Name)
		h.logger.Info("supervision ended", "app", a.spec.Name)
		a.mu.Lock()
		a.running = false
		if a.state == "running" || a.state == "starting" || a.state == "stopping" {
			a.state = "finished"
		}
		a.pid = 0
		snap := a.snapshotLocked(false)
		a.mu.Unlock()
		h.emit("process", snap)
	}()
	return nil
}

func (h *Host) refreshStatus(a *app) {
	if a == nil || a.overseer == nil {
		return
	}
	st := a.overseer.Status(a.spec.Name)
	if st == nil || st.ID == "" {
		return
	}
	a.mu.Lock()
	a.pid = st.PID
	if st.State != "" {
		a.state = st.State
	}
	a.exitCode = st.ExitCode
	if st.Error != nil {
		a.errText = st.Error.Error()
	}
	if !st.StartTime.IsZero() && st.StartTime.Year() > 1970 {
		a.startedAt = st.StartTime
	}
	switch a.state {
	case "starting", "running", "stopping":
		a.running = true
	case "interrupted", "finished", "fatal":
		a.running = false
	}
	a.mu.Unlock()
}

func (h *Host) watchState(a *app) {
	defer close(a.watcherDone)
	for state := range a.statusFeed {
		if state == nil || state.ID != a.spec.Name {
			continue
		}
		a.mu.Lock()
		a.pid = state.PID
		a.state = state.State
		a.exitCode = state.ExitCode
		if state.Error != nil {
			a.errText = state.Error.Error()
		}
		if !state.StartTime.IsZero() {
			a.startedAt = state.StartTime
		}
		switch state.State {
		case "starting", "running", "stopping":
			a.running = true
		case "interrupted", "finished", "fatal":
			a.running = false
			a.pid = 0
		}
		snap := a.snapshotLocked(false)
		a.mu.Unlock()
		h.emit("process", snap)
	}
}

func (h *Host) watchLogs(a *app) {
	for msg := range a.logFeed {
		if msg == nil {
			continue
		}
		stream := "stdout"
		if msg.Type == cmd.STDERR {
			stream = "stderr"
		}
		line := LogLine{Time: time.Now(), Stream: stream, Text: msg.Text}
		a.mu.Lock()
		a.logs = append(a.logs, line)
		if len(a.logs) > logRingSize {
			a.logs = a.logs[len(a.logs)-logRingSize:]
		}
		a.mu.Unlock()
		h.emit("log", map[string]any{
			"name":   a.spec.Name,
			"time":   line.Time,
			"stream": line.Stream,
			"text":   line.Text,
		})
	}
}

func (h *Host) Stop(name string) error {
	h.mu.Lock()
	a, ok := h.apps[name]
	h.mu.Unlock()
	if !ok {
		return fmt.Errorf("process %s not found", name)
	}
	if a.overseer == nil {
		return nil
	}

	h.logger.Info("stopping app", "app", name)
	if err := a.overseer.Signal(name, syscall.SIGTERM); err != nil {
		h.logger.Error("failed to send SIGTERM", "app", name, "error", err)
	}
	time.Sleep(100 * time.Millisecond)
	if err := a.overseer.Stop(name); err != nil {
		h.logger.Error("failed to stop overseer", "app", name, "error", err)
	}

	deadline := time.Now().Add(stopTimeout)
	for time.Now().Before(deadline) {
		if !a.isRunning() {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	return h.cleanup(a)
}

func (h *Host) cleanup(a *app) error {
	if a.overseer == nil {
		return nil
	}
	select {
	case <-a.superviseDone:
	case <-time.After(2 * time.Second):
		h.logger.Warn("timed out waiting for supervision end", "app", a.spec.Name)
	}
	if a.statusFeed != nil {
		a.overseer.UnWatchState(a.statusFeed)
		close(a.statusFeed)
		a.statusFeed = nil
	}
	if a.logFeed != nil {
		a.overseer.UnWatchLogs(a.logFeed)
		close(a.logFeed)
		a.logFeed = nil
	}
	if a.watcherDone != nil {
		select {
		case <-a.watcherDone:
		case <-time.After(time.Second):
		}
	}
	a.overseer.Remove(a.spec.Name)
	a.overseer = nil
	a.mu.Lock()
	a.running = false
	a.pid = 0
	if a.state == "" || a.state == "running" || a.state == "starting" || a.state == "stopping" {
		a.state = "finished"
	}
	snap := a.snapshotLocked(false)
	a.mu.Unlock()
	h.emit("process", snap)
	return nil
}

func (h *Host) StopAll() {
	h.mu.Lock()
	names := make([]string, 0, len(h.apps))
	for name, a := range h.apps {
		if a.isRunning() {
			names = append(names, name)
		}
	}
	h.mu.Unlock()
	for _, name := range names {
		if err := h.Stop(name); err != nil {
			h.logger.Error("failed to stop app", "app", name, "error", err)
		}
	}
}

func (h *Host) Snapshot(name string, withLogs bool) (Snapshot, error) {
	h.mu.Lock()
	a, ok := h.apps[name]
	h.mu.Unlock()
	if !ok {
		return Snapshot{}, fmt.Errorf("process %s not found", name)
	}
	return h.snapshotApp(a, withLogs), nil
}

func (h *Host) List() []Snapshot {
	h.mu.Lock()
	apps := make([]*app, 0, len(h.apps))
	for _, a := range h.apps {
		apps = append(apps, a)
	}
	h.mu.Unlock()
	out := make([]Snapshot, 0, len(apps))
	for _, a := range apps {
		out = append(out, h.snapshotApp(a, false))
	}
	return out
}

func (h *Host) Logs(name string) ([]LogLine, error) {
	h.mu.Lock()
	a, ok := h.apps[name]
	h.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("process %s not found", name)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]LogLine, len(a.logs))
	copy(out, a.logs)
	return out, nil
}

func (h *Host) Close() {
	close(h.stopCh)
	<-h.stopped
	h.StopAll()
}

func (h *Host) metricsLoop() {
	defer close(h.stopped)
	ticker := time.NewTicker(metricsInterval)
	defer ticker.Stop()
	for {
		select {
		case <-h.stopCh:
			return
		case now := <-ticker.C:
			h.mu.Lock()
			apps := make([]*app, 0, len(h.apps))
			for _, a := range h.apps {
				apps = append(apps, a)
			}
			h.mu.Unlock()
			for _, a := range apps {
				h.refreshStatus(a)
				a.mu.Lock()
				pid := a.pid
				running := a.running
				a.mu.Unlock()
				if !running || pid <= 0 {
					continue
				}
				sample, err := metrics.SamplePID(pid)
				if err != nil {
					continue
				}
				point := MetricPoint{Time: now, RSSBytes: sample.RSSBytes, CPUPercent: sample.CPUPercent}
				a.mu.Lock()
				a.rssBytes = sample.RSSBytes
				a.cpuPercent = sample.CPUPercent
				a.metrics = append(a.metrics, point)
				if len(a.metrics) > metricRingSize {
					a.metrics = a.metrics[len(a.metrics)-metricRingSize:]
				}
				a.mu.Unlock()
				h.emit("metrics", map[string]any{
					"name":       a.spec.Name,
					"time":       point.Time,
					"rssBytes":   point.RSSBytes,
					"cpuPercent": point.CPUPercent,
					"pid":        pid,
				})
			}
		}
	}
}

func (a *app) isRunning() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.running
}

func (a *app) snapshot(withLogs bool) Snapshot {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.snapshotLocked(withLogs)
}

func (h *Host) snapshotApp(a *app, withLogs bool) Snapshot {
	h.refreshStatus(a)
	return a.snapshot(withLogs)
}

func (a *app) snapshotLocked(withLogs bool) Snapshot {
	snap := Snapshot{
		Name:       a.spec.Name,
		Path:       a.spec.Path,
		Args:       append([]string{}, a.spec.Args...),
		PID:        a.pid,
		State:      a.state,
		Running:    a.running,
		ExitCode:   a.exitCode,
		Error:      a.errText,
		StartedAt:  a.startedAt,
		RSSBytes:   a.rssBytes,
		CPUPercent: a.cpuPercent,
	}
	if withLogs {
		snap.Logs = append([]LogLine{}, a.logs...)
		snap.Metrics = append([]MetricPoint{}, a.metrics...)
	} else {
		snap.Metrics = append([]MetricPoint{}, a.metrics...)
	}
	return snap
}
