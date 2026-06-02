package handlers

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/venkatayedupati/cicd-engine/internal/db"
	"github.com/venkatayedupati/cicd-engine/internal/logs"
	"github.com/venkatayedupati/cicd-engine/internal/pipeline"
	"github.com/venkatayedupati/cicd-engine/internal/runner"
)

type Handler struct {
	Store  db.Store
	Runner *runner.Runner
	Buffer logs.Buffer
	WS     logs.WebSocketHandler
}

type createPipelineRequest struct {
	YAML string `json:"yaml"`
}

type runPipelineRequest struct {
	Trigger string            `json:"trigger"`
	Env     map[string]string `json:"env"`
}

func (h *Handler) CreatePipeline(w http.ResponseWriter, r *http.Request) {
	source, err := readPipelineYAML(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}

	def, err := pipeline.ParseBytes([]byte(source))
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if _, err := def.FlattenSteps(); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}

	item, err := h.Store.CreatePipeline(r.Context(), *def, source)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusCreated, item)
}

func (h *Handler) ListPipelines(w http.ResponseWriter, r *http.Request) {
	items, err := h.Store.ListPipelines(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, items)
}

func (h *Handler) RunPipeline(w http.ResponseWriter, r *http.Request) {
	var req runPipelineRequest
	if r.Body != nil && r.ContentLength != 0 {
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
			writeError(w, http.StatusBadRequest, err)
			return
		}
	}
	if req.Trigger == "" {
		req.Trigger = "manual"
	}
	if req.Env == nil {
		req.Env = map[string]string{}
	}

	run, position, err := h.Runner.Enqueue(r.Context(), chi.URLParam(r, "pipelineID"), req.Trigger, req.Env)
	if errors.Is(err, runner.ErrQueueFull) {
		writeJSON(w, http.StatusTooManyRequests, map[string]any{
			"error":    err.Error(),
			"position": position,
		})
		return
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{
		"run":      run,
		"position": position,
	})
}

func (h *Handler) ListRuns(w http.ResponseWriter, r *http.Request) {
	items, err := h.Store.ListRuns(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, items)
}

func (h *Handler) GetRun(w http.ResponseWriter, r *http.Request) {
	item, err := h.Store.GetRun(r.Context(), chi.URLParam(r, "runID"))
	if err != nil {
		writeError(w, http.StatusNotFound, err)
		return
	}
	writeJSON(w, http.StatusOK, item)
}

func (h *Handler) CancelRun(w http.ResponseWriter, r *http.Request) {
	if err := h.Runner.Cancel(r.Context(), chi.URLParam(r, "runID")); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) StepLogs(w http.ResponseWriter, r *http.Request) {
	runID := chi.URLParam(r, "runID")
	stepID := chi.URLParam(r, "stepID")
	events, err := h.Store.StepLogs(r.Context(), runID, stepID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, events)
}

func (h *Handler) StreamRunLogs(w http.ResponseWriter, r *http.Request) {
	runID := chi.URLParam(r, "runID")
	replay, err := h.Buffer.ByRun(r.Context(), runID)
	if err != nil {
		replay = nil
	}
	h.WS.ServeHTTP(w, r, runID, replay)
}

func readPipelineYAML(r *http.Request) (string, error) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 2<<20))
	if err != nil {
		return "", err
	}

	if strings.Contains(r.Header.Get("Content-Type"), "application/json") {
		var req createPipelineRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return "", err
		}
		if strings.TrimSpace(req.YAML) == "" {
			return "", errors.New("yaml field is required")
		}
		return req.YAML, nil
	}

	source := string(body)
	if strings.TrimSpace(source) == "" {
		return "", errors.New("pipeline YAML body is required")
	}
	return source, nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}
