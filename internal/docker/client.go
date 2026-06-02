package docker

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/image"
	"github.com/docker/docker/client"
	"github.com/docker/docker/pkg/stdcopy"
	"github.com/venkatayedupati/cicd-engine/internal/logs"
	"github.com/venkatayedupati/cicd-engine/internal/runner"
)

type Executor struct {
	client *client.Client
}

func NewExecutor() (*Executor, error) {
	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		return nil, err
	}
	return &Executor{client: cli}, nil
}

func (e *Executor) Execute(ctx context.Context, req runner.StepExecution) runner.StepResult {
	if err := os.MkdirAll(req.WorkspaceDir, 0o755); err != nil {
		return runner.StepResult{ExitCode: -1, Err: err}
	}

	if err := e.pullImage(ctx, req); err != nil {
		return runner.StepResult{ExitCode: -1, Err: err}
	}

	containerName := strings.NewReplacer(".", "-", "_", "-").Replace(fmt.Sprintf("cicd-%s-%s", req.RunID, req.Step.ID))
	resp, err := e.client.ContainerCreate(
		ctx,
		&container.Config{
			Image:        req.Step.Image,
			Cmd:          []string{"/bin/sh", "-lc", req.Step.Run},
			Env:          envList(req.Env),
			WorkingDir:   "/workspace",
			AttachStdout: true,
			AttachStderr: true,
		},
		&container.HostConfig{
			Binds: []string{req.WorkspaceDir + ":/workspace"},
			Resources: container.Resources{
				Memory:   512 * 1024 * 1024,
				NanoCPUs: 500_000_000,
			},
		},
		nil,
		nil,
		containerName,
	)
	if err != nil {
		return runner.StepResult{ExitCode: -1, Err: err}
	}
	defer e.client.ContainerRemove(context.Background(), resp.ID, container.RemoveOptions{Force: true})

	if err := e.client.ContainerStart(ctx, resp.ID, container.StartOptions{}); err != nil {
		return runner.StepResult{ExitCode: -1, Err: err}
	}

	logDone := make(chan struct{})
	go func() {
		defer close(logDone)
		e.streamLogs(ctx, resp.ID, req)
	}()

	statusCh, errCh := e.client.ContainerWait(ctx, resp.ID, container.WaitConditionNotRunning)
	select {
	case err := <-errCh:
		<-logDone
		return runner.StepResult{ExitCode: -1, Err: err}
	case status := <-statusCh:
		<-logDone
		exitCode := int(status.StatusCode)
		if status.StatusCode != 0 {
			return runner.StepResult{ExitCode: exitCode, Err: fmt.Errorf("container exited with code %d", status.StatusCode)}
		}
		return runner.StepResult{ExitCode: exitCode}
	case <-ctx.Done():
		_ = e.client.ContainerKill(context.Background(), resp.ID, "SIGKILL")
		<-logDone
		return runner.StepResult{ExitCode: -1, Err: ctx.Err()}
	}
}

func (e *Executor) pullImage(ctx context.Context, req runner.StepExecution) error {
	reader, err := e.client.ImagePull(ctx, req.Step.Image, image.PullOptions{})
	if err != nil {
		return err
	}
	defer reader.Close()

	scanner := bufio.NewScanner(reader)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		req.Log(logs.Event{
			RunID:     req.RunID,
			StepID:    req.Step.ID,
			Stream:    "pull",
			Line:      line,
			Timestamp: time.Now().UTC(),
		})
	}
	return scanner.Err()
}

func (e *Executor) streamLogs(ctx context.Context, containerID string, req runner.StepExecution) {
	reader, err := e.client.ContainerLogs(ctx, containerID, container.LogsOptions{
		ShowStdout: true,
		ShowStderr: true,
		Follow:     true,
		Timestamps: false,
	})
	if err != nil {
		req.Log(logs.Event{
			RunID:     req.RunID,
			StepID:    req.Step.ID,
			Stream:    "stderr",
			Line:      err.Error(),
			Timestamp: time.Now().UTC(),
		})
		return
	}
	defer reader.Close()

	stdout := &lineWriter{stream: "stdout", req: req}
	stderr := &lineWriter{stream: "stderr", req: req}
	_, _ = stdcopy.StdCopy(stdout, stderr, contextReader{ctx: ctx, reader: reader})
	stdout.Flush()
	stderr.Flush()
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	select {
	case <-r.ctx.Done():
		return 0, r.ctx.Err()
	default:
		return r.reader.Read(p)
	}
}

type lineWriter struct {
	stream string
	req    runner.StepExecution
	buffer bytes.Buffer
}

func (w *lineWriter) Write(p []byte) (int, error) {
	w.buffer.Write(p)
	for {
		line, err := w.buffer.ReadString('\n')
		if err != nil {
			w.buffer.WriteString(line)
			return len(p), nil
		}
		w.emit(line)
	}
}

func (w *lineWriter) Flush() {
	if w.buffer.Len() == 0 {
		return
	}
	w.emit(w.buffer.String())
	w.buffer.Reset()
}

func (w *lineWriter) emit(line string) {
	line = strings.TrimRight(line, "\r\n")
	if line == "" {
		return
	}
	w.req.Log(logs.Event{
		RunID:     w.req.RunID,
		StepID:    w.req.Step.ID,
		Stream:    w.stream,
		Line:      line,
		Timestamp: time.Now().UTC(),
	})
}

func envList(env map[string]string) []string {
	values := make([]string, 0, len(env))
	for key, value := range env {
		values = append(values, key+"="+value)
	}
	return values
}
