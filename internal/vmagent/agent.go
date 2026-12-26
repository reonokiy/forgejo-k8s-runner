package vmagent

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

// Agent serves bare-VM command execution, tar streaming, and lease renewals
// over the reverse mTLS+yamux connection to forgejo-aws-runner.
type Agent struct {
	watchdog *Watchdog
	logger   *slog.Logger
	mux      *http.ServeMux
}

// NewAgent constructs an Agent HTTP handler backed by watchdog.
func NewAgent(watchdog *Watchdog, logger *slog.Logger) *Agent {
	if logger == nil {
		logger = slog.Default()
	}
	a := &Agent{
		watchdog: watchdog,
		logger:   logger,
		mux:      http.NewServeMux(),
	}
	a.mux.HandleFunc(PathLeaseRenew, a.handleLeaseRenew)
	a.mux.HandleFunc(PathEnv, a.handleEnv)
	a.mux.HandleFunc(PathExec, a.handleExec)
	a.mux.HandleFunc(PathCopyIn, a.handleCopyIn)
	a.mux.HandleFunc(PathCopyOut, a.handleCopyOut)
	a.mux.HandleFunc(PathShutdown, a.handleShutdown)
	return a
}

// ServeHTTP dispatches incoming controller requests.
func (a *Agent) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.mux.ServeHTTP(w, r)
}

func (a *Agent) handleLeaseRenew(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req LeaseRenewRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 64*1024)).Decode(&req); err != nil {
		http.Error(w, fmt.Sprintf("decode request: %v", err), http.StatusBadRequest)
		return
	}
	ttl := time.Duration(req.TTLSeconds) * time.Second
	resp, err := a.watchdog.Renew(ttl)
	if err != nil {
		http.Error(w, err.Error(), http.StatusGone)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func (a *Agent) handleEnv(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	envMap := make(map[string]string)
	for _, kv := range os.Environ() {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || k == "" || k == "PWD" || k == "SHLVL" || k == "_" {
			continue
		}
		envMap[k] = v
	}
	resp := EnvResponse{
		OS:   runnerOS(),
		Arch: runnerArch(),
		Env:  envMap,
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func (a *Agent) handleExec(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req ExecRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 4*1024*1024)).Decode(&req); err != nil {
		http.Error(w, fmt.Sprintf("decode exec request: %v", err), http.StatusBadRequest)
		return
	}
	if len(req.Command) == 0 {
		http.Error(w, "command must not be empty", http.StatusBadRequest)
		return
	}

	workdir := resolveWorkdir(req.Workdir, req.Env)
	if workdir != "" {
		if err := os.MkdirAll(workdir, 0o755); err != nil {
			http.Error(w, fmt.Sprintf("mkdir workdir %q: %v", workdir, err), http.StatusInternalServerError)
			return
		}
	}

	cmd := exec.Command(req.Command[0], req.Command[1:]...)
	cmd.Dir = workdir
	cmd.Env = mergeEnv(os.Environ(), req.Env)
	if err := configureProc(cmd, req.User); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)

	var frameMu sync.Mutex
	sendFrame := func(frameType byte, data []byte) error {
		frameMu.Lock()
		defer frameMu.Unlock()
		if err := WriteFrame(w, frameType, data); err != nil {
			return err
		}
		if flusher != nil {
			flusher.Flush()
		}
		return nil
	}

	cmd.Stdout = &frameStreamWriter{frameType: FrameStdout, send: sendFrame}
	cmd.Stderr = &frameStreamWriter{frameType: FrameStderr, send: sendFrame}

	if err := cmd.Start(); err != nil {
		_ = sendFrame(FrameError, []byte(fmt.Sprintf("start command: %v", err)))
		return
	}

	done := make(chan struct{})
	go func() {
		select {
		case <-r.Context().Done():
			// Kill the entire process tree so background child processes do not survive cancellation.
			killProcessTree(cmd)
		case <-done:
		}
	}()

	waitErr := cmd.Wait()
	close(done)

	// Best-effort cleanup of any lingering children in the command's process tree.
	killProcessTree(cmd)

	if waitErr == nil {
		frameMu.Lock()
		_ = WriteExitFrame(w, 0)
		if flusher != nil {
			flusher.Flush()
		}
		frameMu.Unlock()
		return
	}

	var exitErr *exec.ExitError
	if errors.As(waitErr, &exitErr) {
		code := int32(exitErr.ExitCode())
		frameMu.Lock()
		_ = WriteExitFrame(w, code)
		if flusher != nil {
			flusher.Flush()
		}
		frameMu.Unlock()
		return
	}

	_ = sendFrame(FrameError, []byte(waitErr.Error()))
}

func (a *Agent) handleCopyIn(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPut {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	dest := r.URL.Query().Get("dest")
	if strings.TrimSpace(dest) == "" {
		http.Error(w, "dest query parameter is required", http.StatusBadRequest)
		return
	}
	if err := ExtractTar(dest, r.Body); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (a *Agent) handleCopyOut(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	src := r.URL.Query().Get("src")
	if strings.TrimSpace(src) == "" {
		http.Error(w, "src query parameter is required", http.StatusBadRequest)
		return
	}
	if _, err := os.Lstat(src); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/x-tar")
	w.WriteHeader(http.StatusOK)
	if err := ArchiveTar(src, w); err != nil {
		a.logger.Warn("copy-out stream failed", "src", src, "err", err)
	}
}

func (a *Agent) handleShutdown(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req ShutdownRequest
	_ = json.NewDecoder(io.LimitReader(r.Body, 16*1024)).Decode(&req)
	reason := req.Reason
	if reason == "" {
		reason = "controller requested shutdown"
	}
	w.WriteHeader(http.StatusOK)
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
	go func() {
		time.Sleep(150 * time.Millisecond)
		a.watchdog.TriggerShutdown(reason)
	}()
}

type frameStreamWriter struct {
	frameType byte
	send      func(byte, []byte) error
}

func (w *frameStreamWriter) Write(p []byte) (int, error) {
	total := len(p)
	for len(p) > 0 {
		n := min(len(p), 256*1024)
		if err := w.send(w.frameType, p[:n]); err != nil {
			return total - len(p), err
		}
		p = p[n:]
	}
	return total, nil
}

func resolveWorkdir(workdir string, env map[string]string) string {
	if workdir == "" || filepath.IsAbs(workdir) {
		return workdir
	}
	for _, target := range []string{"GITHUB_WORKSPACE", "FORGEJO_WORKSPACE"} {
		if base := strings.TrimSpace(lookupEnvCaseInsensitive(env, target)); base != "" {
			return filepath.Join(base, workdir)
		}
	}
	return workdir
}

func lookupEnvCaseInsensitive(env map[string]string, key string) string {
	if v, ok := env[key]; ok {
		return v
	}
	for k, v := range env {
		if strings.EqualFold(k, key) {
			return v
		}
	}
	return ""
}

func mergeEnv(base []string, overrides map[string]string) []string {
	merged := make(map[string]string, len(base)+len(overrides))
	for _, kv := range base {
		if k, v, ok := strings.Cut(kv, "="); ok && k != "" {
			merged[k] = v
		}
	}
	for k, v := range overrides {
		merged[k] = v
	}
	out := make([]string, 0, len(merged))
	for k, v := range merged {
		out = append(out, k+"="+v)
	}
	return out
}

func runnerOS() string {
	switch runtime.GOOS {
	case "linux":
		return "Linux"
	case "darwin":
		return "macOS"
	case "windows":
		return "Windows"
	default:
		return runtime.GOOS
	}
}

func runnerArch() string {
	switch runtime.GOARCH {
	case "amd64":
		return "x86_64"
	case "arm64":
		return "aarch64"
	default:
		return runtime.GOARCH
	}
}
