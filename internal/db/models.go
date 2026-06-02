package db

import (
	"time"

	"github.com/venkatayedupati/cicd-engine/internal/pipeline"
)

type Pipeline struct {
	ID         string              `json:"id"`
	Name       string              `json:"name"`
	SourceYAML string              `json:"sourceYaml,omitempty"`
	Definition pipeline.Definition `json:"definition"`
	CreatedAt  time.Time           `json:"createdAt"`
}

type Run struct {
	ID         string            `json:"id"`
	PipelineID string            `json:"pipelineId"`
	Status     string            `json:"status"`
	Trigger    string            `json:"trigger"`
	Env        map[string]string `json:"env"`
	Error      string            `json:"error,omitempty"`
	CreatedAt  time.Time         `json:"createdAt"`
	StartedAt  *time.Time        `json:"startedAt,omitempty"`
	FinishedAt *time.Time        `json:"finishedAt,omitempty"`
	Steps      []StepRun         `json:"steps"`
}

type StepRun struct {
	RunID      string            `json:"runId"`
	StepID     string            `json:"stepId"`
	LocalID    string            `json:"localId"`
	JobID      string            `json:"jobId"`
	Name       string            `json:"name"`
	Image      string            `json:"image"`
	Command    string            `json:"command"`
	Env        map[string]string `json:"env"`
	DependsOn  []string          `json:"dependsOn"`
	Status     string            `json:"status"`
	Error      string            `json:"error,omitempty"`
	ExitCode   *int              `json:"exitCode,omitempty"`
	CreatedAt  time.Time         `json:"createdAt"`
	StartedAt  *time.Time        `json:"startedAt,omitempty"`
	FinishedAt *time.Time        `json:"finishedAt,omitempty"`
}

func (r Run) StepNodes() []pipeline.StepNode {
	nodes := make([]pipeline.StepNode, 0, len(r.Steps))
	for _, step := range r.Steps {
		nodes = append(nodes, pipeline.StepNode{
			ID:        step.StepID,
			LocalID:   step.LocalID,
			JobID:     step.JobID,
			Name:      step.Name,
			Image:     step.Image,
			Run:       step.Command,
			Env:       step.Env,
			DependsOn: cloneStringSlice(step.DependsOn),
		})
	}
	return nodes
}

type RunStatusUpdate struct {
	Status     string
	StartedAt  *time.Time
	FinishedAt *time.Time
	Error      string
}

type StepStatusUpdate struct {
	Status     string
	StartedAt  *time.Time
	FinishedAt *time.Time
	ExitCode   *int
	Error      string
}
