package runner

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/venkatayedupati/cicd-engine/internal/db"
	"github.com/venkatayedupati/cicd-engine/internal/logs"
)

const (
	RunQueued    = "queued"
	RunRunning   = "running"
	RunSuccess   = "success"
	RunFailed    = "failed"
	RunCancelled = "cancelled"

	StepPending   = "pending"
	StepRunning   = "running"
	StepSuccess   = "success"
	StepFailed    = "failed"
	StepCancelled = "cancelled"
)

var ErrQueueFull = errors.New("pipeline run queue is full")

type Config struct {
	MaxRuns       int
	MaxSteps      int
	QueueSize     int
	WorkspaceRoot string
}

type Runner struct {
	store    db.Store
	executor StepExecutor
	hub      *logs.Hub
	buffer   logs.Buffer
	config   Config

	queue    chan queuedRun
	runSlots chan struct{}

	mu      sync.Mutex
	cancels map[string]context.CancelFunc
}

type queuedRun struct {
	RunID string
	Env   map[string]string
}

type stepDone struct {
	ID     string
	Status string
}

func New(store db.Store, executor StepExecutor, hub *logs.Hub, buffer logs.Buffer, config Config) *Runner {
	if config.MaxRuns <= 0 {
		config.MaxRuns = 10
	}
	if config.MaxSteps <= 0 {
		config.MaxSteps = 5
	}
	if config.QueueSize <= 0 {
		config.QueueSize = 50
	}
	if config.WorkspaceRoot == "" {
		config.WorkspaceRoot = "/tmp/cicd-engine-workspaces"
	}

	return &Runner{
		store:    store,
		executor: executor,
		hub:      hub,
		buffer:   buffer,
		config:   config,
		queue:    make(chan queuedRun, config.QueueSize),
		runSlots: make(chan struct{}, config.MaxRuns),
		cancels:  map[string]context.CancelFunc{},
	}
}

func (r *Runner) Start(ctx context.Context) {
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case item := <-r.queue:
				r.runSlots <- struct{}{}
				go func(item queuedRun) {
					defer func() { <-r.runSlots }()
					r.executeRun(ctx, item.RunID, item.Env)
				}(item)
			}
		}
	}()
}

func (r *Runner) Enqueue(ctx context.Context, pipelineID, trigger string, env map[string]string) (db.Run, int, error) {
	p, err := r.store.GetPipeline(ctx, pipelineID)
	if err != nil {
		return db.Run{}, 0, err
	}
	steps, err := p.Definition.FlattenSteps()
	if err != nil {
		return db.Run{}, 0, err
	}

	run, err := r.store.CreateRun(ctx, pipelineID, steps, trigger, env)
	if err != nil {
		return db.Run{}, 0, err
	}

	position := len(r.queue) + 1
	select {
	case r.queue <- queuedRun{RunID: run.ID, Env: env}:
		return run, position, nil
	default:
		finished := time.Now().UTC()
		_ = r.store.UpdateRunStatus(ctx, run.ID, db.RunStatusUpdate{Status: RunFailed, FinishedAt: &finished})
		return db.Run{}, cap(r.queue), ErrQueueFull
	}
}

func (r *Runner) Cancel(ctx context.Context, runID string) error {
	r.mu.Lock()
	cancel := r.cancels[runID]
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	now := time.Now().UTC()
	return r.store.UpdateRunStatus(ctx, runID, db.RunStatusUpdate{Status: RunCancelled, FinishedAt: &now})
}

func (r *Runner) executeRun(parent context.Context, runID string, runEnv map[string]string) {
	run, err := r.store.GetRun(parent, runID)
	if err != nil {
		return
	}
	if run.Status == RunCancelled {
		return
	}

	started := time.Now().UTC()
	_ = r.store.UpdateRunStatus(parent, runID, db.RunStatusUpdate{Status: RunRunning, StartedAt: &started})

	ctx, cancel := context.WithCancel(parent)
	r.mu.Lock()
	r.cancels[runID] = cancel
	r.mu.Unlock()
	defer func() {
		cancel()
		r.mu.Lock()
		delete(r.cancels, runID)
		r.mu.Unlock()
	}()

	dag, err := BuildDAG(run.StepNodes())
	if err != nil {
		r.failRun(parent, runID, err)
		return
	}

	finalStatus := r.schedule(ctx, runID, dag, runEnv)
	finished := time.Now().UTC()
	_ = r.store.UpdateRunStatus(parent, runID, db.RunStatusUpdate{Status: finalStatus, FinishedAt: &finished})
}

func (r *Runner) failRun(ctx context.Context, runID string, err error) {
	finished := time.Now().UTC()
	_ = r.store.UpdateRunStatus(ctx, runID, db.RunStatusUpdate{Status: RunFailed, FinishedAt: &finished, Error: err.Error()})
}

func (r *Runner) schedule(ctx context.Context, runID string, dag *DAG, runEnv map[string]string) string {
	inDegree := make(map[string]int, len(dag.InDegree))
	status := make(map[string]string, len(dag.Nodes))
	ready := make([]string, 0)
	for id, degree := range dag.InDegree {
		inDegree[id] = degree
		status[id] = StepPending
		if degree == 0 {
			ready = append(ready, id)
		}
	}

	completed := 0
	running := 0
	failed := false
	done := make(chan stepDone, len(dag.Nodes))

	launch := func(stepID string) {
		step := dag.Nodes[stepID]
		status[stepID] = StepRunning
		running++
		now := time.Now().UTC()
		_ = r.store.UpdateStepStatus(ctx, runID, stepID, db.StepStatusUpdate{Status: StepRunning, StartedAt: &now})

		go func() {
			stepCtx := ctx
			if timeout, err := parseTimeout(step.Timeout); err == nil && timeout > 0 {
				var cancel context.CancelFunc
				stepCtx, cancel = context.WithTimeout(ctx, timeout)
				defer cancel()
			}

			workspace := WorkspacePath(r.config.WorkspaceRoot, runID, step.JobID)
			env := mergeEnv(step.Env, runEnv)
			result := r.executor.Execute(stepCtx, StepExecution{
				RunID:        runID,
				Step:         step,
				WorkspaceDir: workspace,
				Env:          env,
				Log:          r.publishLog,
			})

			finished := time.Now().UTC()
			exitCode := result.ExitCode
			stepStatus := StepSuccess
			errText := ""
			if result.Err != nil {
				stepStatus = StepFailed
				errText = result.Err.Error()
				if errors.Is(result.Err, context.Canceled) || errors.Is(result.Err, context.DeadlineExceeded) {
					stepStatus = StepCancelled
				}
			}
			_ = r.store.UpdateStepStatus(ctx, runID, stepID, db.StepStatusUpdate{
				Status:     stepStatus,
				FinishedAt: &finished,
				ExitCode:   &exitCode,
				Error:      errText,
			})
			done <- stepDone{ID: stepID, Status: stepStatus}
		}()
	}

	cancelSubtree := func(stepID string) {}
	cancelSubtree = func(stepID string) {
		if status[stepID] != StepPending {
			return
		}
		status[stepID] = StepCancelled
		completed++
		now := time.Now().UTC()
		_ = r.store.UpdateStepStatus(ctx, runID, stepID, db.StepStatusUpdate{Status: StepCancelled, FinishedAt: &now})
		for _, child := range dag.Children[stepID] {
			cancelSubtree(child)
		}
	}

	for completed < len(dag.Nodes) {
		for len(ready) > 0 && running < r.config.MaxSteps && ctx.Err() == nil {
			stepID := ready[0]
			ready = ready[1:]
			if status[stepID] == StepPending {
				launch(stepID)
			}
		}

		if ctx.Err() != nil {
			for id := range dag.Nodes {
				cancelSubtree(id)
			}
		}

		if running == 0 {
			if len(ready) == 0 {
				break
			}
			continue
		}

		result := <-done
		running--
		completed++
		status[result.ID] = result.Status
		if result.Status != StepSuccess {
			failed = true
			for _, child := range dag.Children[result.ID] {
				cancelSubtree(child)
			}
			continue
		}

		for _, child := range dag.Children[result.ID] {
			if status[child] != StepPending {
				continue
			}
			inDegree[child]--
			if inDegree[child] == 0 {
				ready = append(ready, child)
			}
		}
	}

	if ctx.Err() != nil {
		return RunCancelled
	}
	if failed {
		return RunFailed
	}
	return RunSuccess
}

func (r *Runner) publishLog(event logs.Event) {
	_ = r.buffer.Append(context.Background(), event)
	_ = r.store.AppendStepLog(context.Background(), event)
	r.hub.Publish(event)
}

func parseTimeout(value string) (time.Duration, error) {
	if value == "" {
		return 30 * time.Minute, nil
	}
	duration, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("invalid timeout %q: %w", value, err)
	}
	return duration, nil
}

func mergeEnv(base, override map[string]string) map[string]string {
	env := make(map[string]string, len(base)+len(override))
	for key, value := range base {
		env[key] = value
	}
	for key, value := range override {
		env[key] = value
	}
	return env
}
