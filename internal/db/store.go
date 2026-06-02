package db

import (
	"context"

	"github.com/venkatayedupati/cicd-engine/internal/logs"
	"github.com/venkatayedupati/cicd-engine/internal/pipeline"
)

type Store interface {
	CreatePipeline(context.Context, pipeline.Definition, string) (Pipeline, error)
	ListPipelines(context.Context) ([]Pipeline, error)
	GetPipeline(context.Context, string) (Pipeline, error)
	CreateRun(context.Context, string, []pipeline.StepNode, string, map[string]string) (Run, error)
	ListRuns(context.Context) ([]Run, error)
	GetRun(context.Context, string) (Run, error)
	UpdateRunStatus(context.Context, string, RunStatusUpdate) error
	UpdateStepStatus(context.Context, string, string, StepStatusUpdate) error
	AppendStepLog(context.Context, logs.Event) error
	StepLogs(context.Context, string, string) ([]logs.Event, error)
}
