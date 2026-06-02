package db

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/venkatayedupati/cicd-engine/internal/logs"
	"github.com/venkatayedupati/cicd-engine/internal/pipeline"
)

type MemoryStore struct {
	mu        sync.RWMutex
	pipelines map[string]Pipeline
	runs      map[string]Run
	stepLogs  map[string][]logs.Event
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		pipelines: map[string]Pipeline{},
		runs:      map[string]Run{},
		stepLogs:  map[string][]logs.Event{},
	}
}

func (s *MemoryStore) CreatePipeline(_ context.Context, def pipeline.Definition, source string) (Pipeline, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	p := Pipeline{
		ID:         newID("pipe"),
		Name:       def.Name,
		SourceYAML: source,
		Definition: def,
		CreatedAt:  time.Now().UTC(),
	}
	s.pipelines[p.ID] = p
	return p, nil
}

func (s *MemoryStore) ListPipelines(_ context.Context) ([]Pipeline, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	items := make([]Pipeline, 0, len(s.pipelines))
	for _, pipeline := range s.pipelines {
		items = append(items, pipeline)
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i].CreatedAt.After(items[j].CreatedAt)
	})
	return items, nil
}

func (s *MemoryStore) GetPipeline(_ context.Context, id string) (Pipeline, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	p, exists := s.pipelines[id]
	if !exists {
		return Pipeline{}, fmt.Errorf("pipeline %q not found", id)
	}
	return p, nil
}

func (s *MemoryStore) CreateRun(_ context.Context, pipelineID string, steps []pipeline.StepNode, trigger string, env map[string]string) (Run, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now().UTC()
	run := Run{
		ID:         newID("run"),
		PipelineID: pipelineID,
		Status:     "queued",
		Trigger:    trigger,
		Env:        cloneMap(env),
		CreatedAt:  now,
		Steps:      make([]StepRun, 0, len(steps)),
	}
	for _, step := range steps {
		run.Steps = append(run.Steps, StepRun{
			RunID:     run.ID,
			StepID:    step.ID,
			LocalID:   step.LocalID,
			JobID:     step.JobID,
			Name:      step.Name,
			Image:     step.Image,
			Command:   step.Run,
			Env:       cloneMap(step.Env),
			DependsOn: cloneStringSlice(step.DependsOn),
			Status:    "pending",
			CreatedAt: now,
		})
	}
	s.runs[run.ID] = run
	return run, nil
}

func (s *MemoryStore) ListRuns(_ context.Context) ([]Run, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	items := make([]Run, 0, len(s.runs))
	for _, run := range s.runs {
		items = append(items, cloneRun(run))
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i].CreatedAt.After(items[j].CreatedAt)
	})
	return items, nil
}

func (s *MemoryStore) GetRun(_ context.Context, id string) (Run, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	run, exists := s.runs[id]
	if !exists {
		return Run{}, fmt.Errorf("run %q not found", id)
	}
	return cloneRun(run), nil
}

func (s *MemoryStore) UpdateRunStatus(_ context.Context, id string, update RunStatusUpdate) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	run, exists := s.runs[id]
	if !exists {
		return fmt.Errorf("run %q not found", id)
	}
	if update.Status != "" {
		run.Status = update.Status
	}
	if update.StartedAt != nil {
		run.StartedAt = update.StartedAt
	}
	if update.FinishedAt != nil {
		run.FinishedAt = update.FinishedAt
	}
	if update.Error != "" {
		run.Error = update.Error
	}
	s.runs[id] = run
	return nil
}

func (s *MemoryStore) UpdateStepStatus(_ context.Context, runID, stepID string, update StepStatusUpdate) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	run, exists := s.runs[runID]
	if !exists {
		return fmt.Errorf("run %q not found", runID)
	}
	for index := range run.Steps {
		if run.Steps[index].StepID != stepID {
			continue
		}
		if update.Status != "" {
			run.Steps[index].Status = update.Status
		}
		if update.StartedAt != nil {
			run.Steps[index].StartedAt = update.StartedAt
		}
		if update.FinishedAt != nil {
			run.Steps[index].FinishedAt = update.FinishedAt
		}
		if update.ExitCode != nil {
			run.Steps[index].ExitCode = update.ExitCode
		}
		if update.Error != "" {
			run.Steps[index].Error = update.Error
		}
		s.runs[runID] = run
		return nil
	}
	return fmt.Errorf("step %q not found for run %q", stepID, runID)
}

func (s *MemoryStore) AppendStepLog(_ context.Context, event logs.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := event.RunID + ":" + event.StepID
	s.stepLogs[key] = append(s.stepLogs[key], event)
	return nil
}

func (s *MemoryStore) StepLogs(_ context.Context, runID, stepID string) ([]logs.Event, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	key := runID + ":" + stepID
	return append([]logs.Event(nil), s.stepLogs[key]...), nil
}

func newID(prefix string) string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
	}
	return prefix + "-" + hex.EncodeToString(b[:])
}

func cloneRun(run Run) Run {
	run.Env = cloneMap(run.Env)
	run.Steps = append([]StepRun(nil), run.Steps...)
	for i := range run.Steps {
		run.Steps[i].Env = cloneMap(run.Steps[i].Env)
		run.Steps[i].DependsOn = append([]string(nil), run.Steps[i].DependsOn...)
	}
	return run
}

func cloneMap(values map[string]string) map[string]string {
	if values == nil {
		return map[string]string{}
	}
	cloned := make(map[string]string, len(values))
	for key, value := range values {
		cloned[key] = value
	}
	return cloned
}

func cloneStringSlice(values []string) []string {
	if values == nil {
		return []string{}
	}
	return append([]string(nil), values...)
}
