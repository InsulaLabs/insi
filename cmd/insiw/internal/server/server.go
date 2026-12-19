package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/InsulaLabs/insi/cmd/insiw/internal/cluster"
	"github.com/InsulaLabs/insi/cmd/insiw/internal/envcfg"
	"github.com/InsulaLabs/insi/cmd/insiw/internal/insic"
	"github.com/InsulaLabs/insi/cmd/insiw/internal/keys"
	"github.com/InsulaLabs/insi/cmd/insiw/internal/supervisor"
	"github.com/InsulaLabs/insi/pkg/config"
)

const hostProcessName = "insid-host"

type Server struct {
	cfg     *envcfg.Config
	logger  *slog.Logger
	host    *supervisor.Host
	cluster *cluster.Store
	keys    *keys.Store
	web     fs.FS

	mu         sync.Mutex
	loaded     *config.Cluster
	configPath string
	hostMode   bool

	subsMu sync.Mutex
	subs   map[chan sseEvent]struct{}
}

type sseEvent struct {
	Event string
	Data  any
}

func New(cfg *envcfg.Config, logger *slog.Logger, web fs.FS) *Server {
	s := &Server{
		cfg:     cfg,
		logger:  logger,
		host:    supervisor.NewHost(logger.WithGroup("supervisor")),
		cluster: cluster.NewStore(cfg.DataDir),
		keys:    keys.NewStore(cfg.DataDir),
		web:     web,
		subs:    map[chan sseEvent]struct{}{},
	}
	s.host.SetListener(func(event string, payload any) {
		s.broadcast(event, payload)
	})
	if path, err := s.cluster.Restore(); err == nil && path != "" {
		if _, err := s.loadPath(path); err != nil {
			logger.Warn("failed to restore last cluster config", "path", path, "error", err)
		}
	}
	return s
}

func (s *Server) Close() {
	s.host.Close()
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/status", s.handleStatus)
	mux.HandleFunc("/api/cluster", s.handleCluster)
	mux.HandleFunc("/api/cluster/path", s.handleClusterPath)
	mux.HandleFunc("/api/cluster/upload", s.handleClusterUpload)
	mux.HandleFunc("/api/cluster/unload", s.handleClusterUnload)
	mux.HandleFunc("/api/nodes", s.handleNodes)
	mux.HandleFunc("/api/nodes/start-all", s.handleStartAll)
	mux.HandleFunc("/api/nodes/stop-all", s.handleStopAll)
	mux.HandleFunc("/api/nodes/host", s.handleHostAll)
	mux.HandleFunc("/api/nodes/", s.handleNode)
	mux.HandleFunc("/api/keys", s.handleKeys)
	mux.HandleFunc("/api/keys/", s.handleKey)
	mux.HandleFunc("/api/console/run", s.handleConsoleRun)
	mux.HandleFunc("/api/console/subscribe", s.handleSubscribe)
	mux.HandleFunc("/api/console/subscribe/", s.handleSubscribeStop)
	mux.HandleFunc("/api/processes", s.handleProcesses)
	mux.HandleFunc("/api/events", s.handleEvents)
	mux.Handle("/", s.spaHandler())
	return mux
}

func (s *Server) spaHandler() http.Handler {
	if s.web == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "UI is not built", http.StatusServiceUnavailable)
		})
	}
	fileServer := http.FileServer(http.FS(s.web))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/") {
			http.NotFound(w, r)
			return
		}
		path := strings.TrimPrefix(r.URL.Path, "/")
		if path == "" {
			path = "index.html"
		}
		if _, err := fs.Stat(s.web, path); err != nil {
			r = r.Clone(r.Context())
			r.URL.Path = "/"
			http.ServeFileFS(w, r, s.web, "index.html")
			return
		}
		fileServer.ServeHTTP(w, r)
	})
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w)
		return
	}
	s.mu.Lock()
	loaded := s.loaded != nil
	path := s.configPath
	hostMode := s.hostMode
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{
		"insidBin":   s.cfg.InsidBin,
		"insicBin":   s.cfg.InsicBin,
		"dataDir":    s.cfg.DataDir,
		"addr":       s.cfg.Addr,
		"clusterSet": loaded,
		"configPath": path,
		"hostMode":   hostMode,
	})
}

func (s *Server) handleCluster(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w)
		return
	}
	view, err := s.clusterView()
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, view)
}

func (s *Server) handleClusterPath(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w)
		return
	}
	var body struct {
		Path string `json:"path"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	view, err := s.loadPath(body.Path)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, view)
}

func (s *Server) handleClusterUpload(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w)
		return
	}
	if err := r.ParseMultipartForm(2 << 20); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	file, _, err := r.FormFile("file")
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("file is required"))
		return
	}
	defer file.Close()
	raw, err := io.ReadAll(file)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	path, err := s.cluster.SaveUpload(raw)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	view, err := s.loadPath(path)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, view)
}

func (s *Server) handleClusterUnload(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w)
		return
	}
	s.host.StopAll()
	s.mu.Lock()
	s.loaded = nil
	s.configPath = ""
	s.hostMode = false
	s.mu.Unlock()
	_ = s.cluster.Clear()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleNodes(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w)
		return
	}
	nodes, err := s.nodeStates()
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"nodes": nodes})
}

func (s *Server) handleStartAll(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w)
		return
	}
	if err := s.startAll(); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	nodes, _ := s.nodeStates()
	writeJSON(w, http.StatusOK, map[string]any{"nodes": nodes})
}

func (s *Server) handleStopAll(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w)
		return
	}
	s.stopClusterProcesses()
	nodes, _ := s.nodeStates()
	writeJSON(w, http.StatusOK, map[string]any{"nodes": nodes})
}

func (s *Server) handleHostAll(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w)
		return
	}
	if err := s.startHost(); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	nodes, _ := s.nodeStates()
	writeJSON(w, http.StatusOK, map[string]any{"nodes": nodes})
}

func (s *Server) handleNode(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/api/nodes/")
	parts := strings.Split(strings.Trim(rest, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		http.NotFound(w, r)
		return
	}
	id := parts[0]
	action := ""
	if len(parts) > 1 {
		action = parts[1]
	}

	switch {
	case action == "" && r.Method == http.MethodGet:
		state, err := s.nodeState(id)
		if err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, http.StatusOK, state)
	case action == "start" && r.Method == http.MethodPost:
		if err := s.startNode(id); err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		state, _ := s.nodeState(id)
		writeJSON(w, http.StatusOK, state)
	case action == "stop" && r.Method == http.MethodPost:
		if err := s.stopNode(id); err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		state, _ := s.nodeState(id)
		writeJSON(w, http.StatusOK, state)
	case action == "logs" && r.Method == http.MethodGet:
		name := s.processNameForNode(id)
		logs, err := s.host.Logs(name)
		if err != nil {
			writeJSON(w, http.StatusOK, map[string]any{"logs": []any{}})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"logs": logs})
	case action == "ping" && r.Method == http.MethodPost:
		result, err := s.runInsic(r.Context(), true, "", id, []string{"ping"})
		if err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, http.StatusOK, result)
	default:
		methodNotAllowed(w)
	}
}

func (s *Server) handleKeys(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		list, err := s.keys.ListPublic()
		if err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"keys": list})
	case http.MethodPost:
		var body struct {
			Name   string `json:"name"`
			Target string `json:"target"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		created, err := s.createKey(r.Context(), body.Name, body.Target)
		if err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, http.StatusOK, created)
	default:
		methodNotAllowed(w)
	}
}

func (s *Server) handleKey(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/api/keys/")
	parts := strings.Split(strings.Trim(rest, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		http.NotFound(w, r)
		return
	}
	name := parts[0]
	action := ""
	if len(parts) > 1 {
		action = parts[1]
	}

	switch {
	case action == "reveal" && r.Method == http.MethodGet:
		rec, err := s.keys.Get(name)
		if err != nil {
			writeError(w, http.StatusNotFound, err)
			return
		}
		writeJSON(w, http.StatusOK, rec)
	case action == "verify" && r.Method == http.MethodPost:
		rec, err := s.keys.Get(name)
		if err != nil {
			writeError(w, http.StatusNotFound, err)
			return
		}
		result, err := s.runInsic(r.Context(), false, rec.Key, "", []string{"api", "verify", rec.Key})
		if err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, http.StatusOK, result)
	case action == "limits" && r.Method == http.MethodGet:
		rec, err := s.keys.Get(name)
		if err != nil {
			writeError(w, http.StatusNotFound, err)
			return
		}
		result, err := s.runInsic(r.Context(), true, "", "", []string{"api", "limits", rec.Key})
		if err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, http.StatusOK, result)
	case action == "limits" && r.Method == http.MethodPost:
		rec, err := s.keys.Get(name)
		if err != nil {
			writeError(w, http.StatusNotFound, err)
			return
		}
		var body struct {
			Disk     *int64 `json:"disk"`
			Mem      *int64 `json:"mem"`
			Events   *int64 `json:"events"`
			Subs     *int64 `json:"subs"`
			RPSData  *int64 `json:"rpsData"`
			RPSEvent *int64 `json:"rpsEvent"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		args := []string{"api", "set-limits", rec.Key}
		if body.Disk != nil {
			args = append(args, "--disk", fmt.Sprintf("%d", *body.Disk))
		}
		if body.Mem != nil {
			args = append(args, "--mem", fmt.Sprintf("%d", *body.Mem))
		}
		if body.Events != nil {
			args = append(args, "--events", fmt.Sprintf("%d", *body.Events))
		}
		if body.Subs != nil {
			args = append(args, "--subs", fmt.Sprintf("%d", *body.Subs))
		}
		if body.RPSData != nil {
			args = append(args, "--rps-data", fmt.Sprintf("%d", *body.RPSData))
		}
		if body.RPSEvent != nil {
			args = append(args, "--rps-event", fmt.Sprintf("%d", *body.RPSEvent))
		}
		result, err := s.runInsic(r.Context(), true, "", "", args)
		if err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, http.StatusOK, result)
	case action == "" && r.Method == http.MethodDelete:
		if err := s.deleteKey(r.Context(), name); err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	default:
		methodNotAllowed(w)
	}
}

func (s *Server) handleConsoleRun(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w)
		return
	}
	var body struct {
		Identity string   `json:"identity"`
		Target   string   `json:"target"`
		Args     []string `json:"args"`
		Raw      string   `json:"raw"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	args := body.Args
	if strings.TrimSpace(body.Raw) != "" {
		args = splitArgs(body.Raw)
	}
	if len(args) == 0 {
		writeError(w, http.StatusBadRequest, fmt.Errorf("command is required"))
		return
	}
	if args[0] == "subscribe" {
		writeError(w, http.StatusBadRequest, fmt.Errorf("use subscribe endpoint for subscribe"))
		return
	}
	root := body.Identity == "" || body.Identity == "root"
	apiKey := ""
	if !root {
		rec, err := s.keys.Get(body.Identity)
		if err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		apiKey = rec.Key
	}
	result, err := s.runInsic(r.Context(), root, apiKey, body.Target, args)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) handleSubscribe(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w)
		return
	}
	var body struct {
		Identity string `json:"identity"`
		Target   string `json:"target"`
		Topic    string `json:"topic"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if strings.TrimSpace(body.Topic) == "" {
		writeError(w, http.StatusBadRequest, fmt.Errorf("topic is required"))
		return
	}
	name, err := s.startSubscribe(body.Identity, body.Target, body.Topic)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	snap, _ := s.host.Snapshot(name, false)
	writeJSON(w, http.StatusOK, snap)
}

func (s *Server) handleSubscribeStop(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w)
		return
	}
	name := strings.TrimPrefix(r.URL.Path, "/api/console/subscribe/")
	name = strings.Trim(name, "/")
	if name == "" {
		http.NotFound(w, r)
		return
	}
	if err := s.host.Stop(name); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleProcesses(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"processes": s.host.List()})
}

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ch := make(chan sseEvent, 32)
	s.subsMu.Lock()
	s.subs[ch] = struct{}{}
	s.subsMu.Unlock()
	defer func() {
		s.subsMu.Lock()
		delete(s.subs, ch)
		s.subsMu.Unlock()
		close(ch)
	}()

	fmt.Fprintf(w, "event: hello\ndata: {\"ok\":true}\n\n")
	flusher.Flush()

	notify := r.Context().Done()
	for {
		select {
		case <-notify:
			return
		case ev := <-ch:
			payload, _ := json.Marshal(ev.Data)
			fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Event, payload)
			flusher.Flush()
		}
	}
}

func (s *Server) broadcast(event string, payload any) {
	s.subsMu.Lock()
	defer s.subsMu.Unlock()
	ev := sseEvent{Event: event, Data: payload}
	for ch := range s.subs {
		select {
		case ch <- ev:
		default:
		}
	}
}

func (s *Server) loadPath(path string) (cluster.View, error) {
	cfg, abs, err := cluster.LoadFile(path)
	if err != nil {
		return cluster.View{}, err
	}
	s.host.StopAll()
	s.mu.Lock()
	s.loaded = cfg
	s.configPath = abs
	s.hostMode = false
	s.mu.Unlock()
	if err := s.cluster.Persist(abs); err != nil {
		s.logger.Warn("failed to persist session", "error", err)
	}
	return cluster.ToView(cfg, abs), nil
}

func (s *Server) clusterView() (cluster.View, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.loaded == nil {
		return cluster.View{}, fmt.Errorf("no cluster config loaded")
	}
	return cluster.ToView(s.loaded, s.configPath), nil
}

func (s *Server) requireCluster() (*config.Cluster, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.loaded == nil {
		return nil, "", fmt.Errorf("no cluster config loaded")
	}
	return s.loaded, s.configPath, nil
}

func nodeProcessName(id string) string {
	return "insid-" + id
}

func (s *Server) processNameForNode(id string) string {
	s.mu.Lock()
	hostMode := s.hostMode
	s.mu.Unlock()
	if hostMode {
		return hostProcessName
	}
	return nodeProcessName(id)
}

func (s *Server) startNode(id string) error {
	cfg, path, err := s.requireCluster()
	if err != nil {
		return err
	}
	if _, ok := cfg.Nodes[id]; !ok {
		return fmt.Errorf("unknown node %s", id)
	}
	s.mu.Lock()
	if s.hostMode {
		s.mu.Unlock()
		return fmt.Errorf("stop host mode before starting individual nodes")
	}
	s.mu.Unlock()
	return s.host.Start(supervisor.Spec{
		Name: nodeProcessName(id),
		Path: s.cfg.InsidBin,
		Args: []string{"--as", id, "--config", path},
		Dir:  filepath.Dir(path),
		Env:  append(os.Environ(), "NO_COLOR=1"),
	})
}

func (s *Server) stopNode(id string) error {
	s.mu.Lock()
	hostMode := s.hostMode
	s.mu.Unlock()
	if hostMode {
		return s.stopHost()
	}
	return s.host.Stop(nodeProcessName(id))
}

func (s *Server) startAll() error {
	cfg, _, err := s.requireCluster()
	if err != nil {
		return err
	}
	s.mu.Lock()
	if s.hostMode {
		s.mu.Unlock()
		return fmt.Errorf("stop host mode before starting individual nodes")
	}
	s.mu.Unlock()

	order := []string{}
	if cfg.DefaultLeader != "" {
		order = append(order, cfg.DefaultLeader)
	}
	for id := range cfg.Nodes {
		if id != cfg.DefaultLeader {
			order = append(order, id)
		}
	}
	for i, id := range order {
		snap, err := s.host.Snapshot(nodeProcessName(id), false)
		if err == nil && snap.Running {
			continue
		}
		if err := s.startNode(id); err != nil {
			return err
		}
		if i == 0 {
			if err := s.waitForPing(id, 20*time.Second); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Server) waitForPing(nodeID string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var last error
	for time.Now().Before(deadline) {
		result, err := s.runInsic(context.Background(), true, "", nodeID, []string{"ping"})
		if err == nil && result.ExitCode == 0 {
			return nil
		}
		if err != nil {
			last = err
		} else {
			last = fmt.Errorf("ping exit %d: %s%s", result.ExitCode, result.Stdout, result.Stderr)
		}
		time.Sleep(500 * time.Millisecond)
	}
	if last == nil {
		last = fmt.Errorf("timed out waiting for %s", nodeID)
	}
	return fmt.Errorf("node %s did not become ready: %w", nodeID, last)
}

func (s *Server) startHost() error {
	_, path, err := s.requireCluster()
	if err != nil {
		return err
	}
	s.stopClusterProcesses()
	if err := s.host.Start(supervisor.Spec{
		Name: hostProcessName,
		Path: s.cfg.InsidBin,
		Args: []string{"--host", "--config", path},
		Dir:  filepath.Dir(path),
		Env:  append(os.Environ(), "NO_COLOR=1"),
	}); err != nil {
		return err
	}
	s.mu.Lock()
	s.hostMode = true
	s.mu.Unlock()
	return nil
}

func (s *Server) stopHost() error {
	err := s.host.Stop(hostProcessName)
	s.mu.Lock()
	s.hostMode = false
	s.mu.Unlock()
	return err
}

func (s *Server) stopClusterProcesses() {
	s.mu.Lock()
	cfg := s.loaded
	hostMode := s.hostMode
	s.mu.Unlock()
	if hostMode {
		_ = s.stopHost()
		return
	}
	if cfg == nil {
		return
	}
	for id := range cfg.Nodes {
		_ = s.host.Stop(nodeProcessName(id))
	}
}

type nodeState struct {
	cluster.NodeView
	Process supervisor.Snapshot `json:"process"`
	Leader  bool                `json:"leader"`
}

func (s *Server) nodeStates() ([]nodeState, error) {
	view, err := s.clusterView()
	if err != nil {
		return nil, err
	}
	out := make([]nodeState, 0, len(view.Nodes))
	for _, n := range view.Nodes {
		st, _ := s.nodeState(n.ID)
		out = append(out, st)
	}
	return out, nil
}

func (s *Server) nodeState(id string) (nodeState, error) {
	view, err := s.clusterView()
	if err != nil {
		return nodeState{}, err
	}
	var found cluster.NodeView
	ok := false
	for _, n := range view.Nodes {
		if n.ID == id {
			found = n
			ok = true
			break
		}
	}
	if !ok {
		return nodeState{}, fmt.Errorf("unknown node %s", id)
	}
	name := s.processNameForNode(id)
	snap, err := s.host.Snapshot(name, false)
	if err != nil {
		snap = supervisor.Snapshot{Name: name, State: "stopped", ExitCode: -1}
	}
	return nodeState{
		NodeView: found,
		Process:  snap,
		Leader:   id == view.DefaultLeader,
	}, nil
}

func (s *Server) runInsic(ctx context.Context, root bool, apiKey, target string, args []string) (insic.Result, error) {
	_, path, err := s.requireCluster()
	if err != nil {
		return insic.Result{}, err
	}
	if target == "" {
		s.mu.Lock()
		if s.loaded != nil {
			target = s.loaded.DefaultLeader
		}
		s.mu.Unlock()
	}
	return insic.Run(ctx, insic.Request{
		Bin:        s.cfg.InsicBin,
		ConfigPath: path,
		ConfigDir:  filepath.Dir(path),
		Target:     target,
		Root:       root,
		APIKey:     apiKey,
		Args:       args,
	})
}

func (s *Server) createKey(ctx context.Context, name, target string) (map[string]any, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return nil, fmt.Errorf("name is required")
	}
	result, err := s.runInsic(ctx, true, "", target, []string{"api", "add", name})
	if err != nil {
		return nil, err
	}
	if result.ExitCode != 0 {
		return nil, fmt.Errorf("api add failed: %s%s", result.Stdout, result.Stderr)
	}
	parsedName, key, err := keys.ParseCreatedKey(result.Stdout)
	if err != nil {
		return nil, err
	}
	if parsedName == "" {
		parsedName = name
	}
	if err := s.keys.Add(parsedName, key); err != nil {
		return nil, err
	}
	return map[string]any{
		"name":   parsedName,
		"masked": keys.Mask(key),
		"key":    key,
		"result": result,
	}, nil
}

func (s *Server) deleteKey(ctx context.Context, name string) error {
	rec, err := s.keys.Get(name)
	if err != nil {
		return err
	}
	result, err := s.runInsic(ctx, true, "", "", []string{"api", "delete", rec.Key})
	if err != nil {
		return err
	}
	if result.ExitCode != 0 {
		return fmt.Errorf("api delete failed: %s%s", result.Stdout, result.Stderr)
	}
	_, err = s.keys.Delete(name)
	return err
}

func (s *Server) startSubscribe(identity, target, topic string) (string, error) {
	_, path, err := s.requireCluster()
	if err != nil {
		return "", err
	}
	if target == "" {
		s.mu.Lock()
		if s.loaded != nil {
			target = s.loaded.DefaultLeader
		}
		s.mu.Unlock()
	}
	root := identity == "" || identity == "root"
	env := append(os.Environ(), "NO_COLOR=1")
	if !root {
		rec, err := s.keys.Get(identity)
		if err != nil {
			return "", err
		}
		env = append(env, "INSI_API_KEY="+rec.Key)
	}
	args := []string{"--config", path, "--target", target}
	if root {
		args = append(args, "--root")
	}
	args = append(args, "subscribe", topic)
	name := fmt.Sprintf("insic-subscribe-%d", time.Now().UnixNano())
	err = s.host.Start(supervisor.Spec{
		Name: name,
		Path: s.cfg.InsicBin,
		Args: args,
		Dir:  filepath.Dir(path),
		Env:  env,
	})
	return name, err
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]any{"error": err.Error()})
}

func methodNotAllowed(w http.ResponseWriter) {
	writeError(w, http.StatusMethodNotAllowed, fmt.Errorf("method not allowed"))
}

func splitArgs(raw string) []string {
	var args []string
	var cur strings.Builder
	inQuote := rune(0)
	for _, r := range raw {
		switch {
		case inQuote != 0:
			if r == inQuote {
				inQuote = 0
			} else {
				cur.WriteRune(r)
			}
		case r == '"' || r == '\'':
			inQuote = r
		case r == ' ' || r == '\t':
			if cur.Len() > 0 {
				args = append(args, cur.String())
				cur.Reset()
			}
		default:
			cur.WriteRune(r)
		}
	}
	if cur.Len() > 0 {
		args = append(args, cur.String())
	}
	return args
}
