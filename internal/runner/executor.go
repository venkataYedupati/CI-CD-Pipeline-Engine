package runner

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/venkatayedupati/cicd-engine/internal/logs"
	"github.com/venkatayedupati/cicd-engine/internal/pipeline"
)

type StepExecution struct {
	RunID        string
	Step         pipeline.StepNode
	WorkspaceDir string
	Env          map[string]string
	Log          func(logs.Event)
}

type StepResult struct {
	ExitCode int
	Err      error
}

type StepExecutor interface {
	Execute(context.Context, StepExecution) StepResult
}

type ShellExecutor struct{}

func (ShellExecutor) Execute(ctx context.Context, req StepExecution) StepResult {
	if err := os.MkdirAll(req.WorkspaceDir, 0o755); err != nil {
		return StepResult{ExitCode: -1, Err: err}
	}

	cmd := exec.CommandContext(ctx, "/bin/sh", "-lc", req.Step.Run)
	cmd.Dir = req.WorkspaceDir
	cmd.Env = os.Environ()
	for key, value := range req.Env {
		cmd.Env = append(cmd.Env, fmt.Sprintf("%s=%s", key, value))
	}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return StepResult{ExitCode: -1, Err: err}
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return StepResult{ExitCode: -1, Err: err}
	}

	if err := cmd.Start(); err != nil {
		return StepResult{ExitCode: -1, Err: err}
	}

	done := make(chan struct{}, 2)
	stream := func(name string, scanner *bufio.Scanner) {
		defer func() { done <- struct{}{} }()
		for scanner.Scan() {
			req.Log(logs.Event{
				RunID:     req.RunID,
				StepID:    req.Step.ID,
				Stream:    name,
				Line:      scanner.Text(),
				Timestamp: time.Now().UTC(),
			})
		}
	}
	go stream("stdout", bufio.NewScanner(stdout))
	go stream("stderr", bufio.NewScanner(stderr))

	err = cmd.Wait()
	<-done
	<-done

	if ctx.Err() != nil {
		return StepResult{ExitCode: -1, Err: ctx.Err()}
	}
	if err == nil {
		return StepResult{ExitCode: 0}
	}

	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return StepResult{ExitCode: exitErr.ExitCode(), Err: err}
	}
	return StepResult{ExitCode: -1, Err: err}
}

func WorkspacePath(root, runID, jobID string) string {
	return filepath.Join(root, runID, jobID)
}
