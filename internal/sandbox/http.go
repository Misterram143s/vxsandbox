package sandbox

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"
)

// Handler answers the service's HTTP API.
func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/tasks", s.handleTask)
	mux.HandleFunc("GET /v1/pool", s.handlePool)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	return mux
}

type taskRequest struct {
	Command        []string `json:"command"`
	TimeoutSeconds int      `json:"timeout_seconds,omitempty"`
}

func (s *Service) handleTask(w http.ResponseWriter, r *http.Request) {
	var req taskRequest
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "read the request: "+err.Error())
		return
	}
	if len(req.Command) == 0 {
		writeError(w, http.StatusBadRequest, `"command" is required, such as ["sh","-c","echo hi"]`)
		return
	}
	timeout := s.cfg.TaskTimeout
	if req.TimeoutSeconds > 0 {
		timeout = time.Duration(req.TimeoutSeconds) * time.Second
	}

	result, err := s.RunTask(r.Context(), req.Command, timeout)
	if err != nil {
		switch {
		case errors.Is(err, r.Context().Err()):
			writeError(w, http.StatusRequestTimeout, "the task ran out of time")
		default:
			s.log.Warn("a task failed", "why", err)
			writeError(w, http.StatusServiceUnavailable, err.Error())
		}
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Service) handlePool(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	template := s.template
	live := len(s.live)
	s.mu.Unlock()

	out := map[string]any{
		"pool_size":    s.cfg.PoolSize,
		"ready":        len(s.ready),
		"live":         live,
		"network":      s.cfg.Network,
		"image":        s.cfg.Image,
		"clones_made":  s.Stats.Clones.Load(),
		"tasks_run":    s.Stats.Tasks.Load(),
		"tasks_failed": s.Stats.Failed.Load(),
	}
	if template != nil {
		out["template"] = map[string]any{
			"point":  template.Point,
			"disk":   template.BootDisk,
			"cpus":   template.CPUs,
			"memory": template.Memory,
		}
	}
	writeJSON(w, http.StatusOK, out)
}

// handleMetrics writes the numbers in the format Prometheus reads.
func (s *Service) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	tasks := s.Stats.Tasks.Load()
	failed := s.Stats.Failed.Load()
	lines := []string{
		"# HELP vxsandbox_pool_size Clones the pool keeps warm.",
		"# TYPE vxsandbox_pool_size gauge",
		fmt.Sprintf("vxsandbox_pool_size %d", s.cfg.PoolSize),
		"# HELP vxsandbox_pool_ready Clones ready to be leased now.",
		"# TYPE vxsandbox_pool_ready gauge",
		fmt.Sprintf("vxsandbox_pool_ready %d", len(s.ready)),
		"# HELP vxsandbox_clones_started Clones started since the service began.",
		"# TYPE vxsandbox_clones_started counter",
		fmt.Sprintf("vxsandbox_clones_started %d", s.Stats.Clones.Load()),
		"# HELP vxsandbox_tasks_total Tasks run, by result.",
		"# TYPE vxsandbox_tasks_total counter",
		fmt.Sprintf("vxsandbox_tasks_total{result=\"ok\"} %d", tasks-failed),
		fmt.Sprintf("vxsandbox_tasks_total{result=\"failed\"} %d", failed),
		"# HELP vxsandbox_clone_start_seconds How long the last clone took to be usable.",
		"# TYPE vxsandbox_clone_start_seconds gauge",
		fmt.Sprintf("vxsandbox_clone_start_seconds %s", seconds(s.Stats.WarmStart.Load())),
		"# HELP vxsandbox_task_exec_seconds Sum of the time commands ran in machines.",
		"# TYPE vxsandbox_task_exec_seconds counter",
		fmt.Sprintf("vxsandbox_task_exec_seconds %s", seconds(s.Stats.ExecNanos.Load())),
		"# HELP vxsandbox_task_wait_seconds Sum of the time tasks waited for a clone.",
		"# TYPE vxsandbox_task_wait_seconds counter",
		fmt.Sprintf("vxsandbox_task_wait_seconds %s", seconds(s.Stats.WaitNanos.Load())),
	}
	for _, line := range lines {
		fmt.Fprintln(w, line)
	}
}

func seconds(nanos int64) string {
	return strconv.FormatFloat(float64(nanos)/float64(time.Second), 'f', 6, 64)
}

func writeJSON(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, code int, message string) {
	writeJSON(w, code, map[string]string{"error": message})
}

// LogRequests wraps a handler and logs each request at debug level.
func LogRequests(log *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		began := time.Now()
		next.ServeHTTP(w, r)
		log.Debug("request", "method", r.Method, "path", r.URL.Path, "took", time.Since(began))
	})
}
