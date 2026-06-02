package api

import (
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/venkatayedupati/cicd-engine/internal/api/handlers"
)

func NewRouter(h *handlers.Handler) http.Handler {
	r := chi.NewRouter()
	r.Use(cors)

	r.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})

	r.Route("/api", func(r chi.Router) {
		r.Post("/pipelines", h.CreatePipeline)
		r.Get("/pipelines", h.ListPipelines)
		r.Post("/pipelines/{pipelineID}/run", h.RunPipeline)
		r.Get("/runs", h.ListRuns)
		r.Get("/runs/{runID}", h.GetRun)
		r.Delete("/runs/{runID}", h.CancelRun)
		r.Get("/runs/{runID}/steps/{stepID}/logs", h.StepLogs)
	})
	r.Get("/ws/runs/{runID}/logs", h.StreamRunLogs)

	return r
}

func cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}
