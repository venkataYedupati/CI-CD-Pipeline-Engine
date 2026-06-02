package db

import (
	"context"
	"database/sql"
	"embed"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/venkatayedupati/cicd-engine/internal/logs"
	"github.com/venkatayedupati/cicd-engine/internal/pipeline"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

type PostgresStore struct {
	db *sql.DB
}

func OpenPostgres(ctx context.Context, dsn string) (*PostgresStore, error) {
	conn, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	if err := conn.PingContext(ctx); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return &PostgresStore{db: conn}, nil
}

func (s *PostgresStore) Close() error {
	return s.db.Close()
}

func (s *PostgresStore) EnsureSchema(ctx context.Context) error {
	entries, err := migrationFiles.ReadDir("migrations")
	if err != nil {
		return err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() {
			names = append(names, "migrations/"+entry.Name())
		}
	}
	sort.Strings(names)

	for _, name := range names {
		body, err := migrationFiles.ReadFile(name)
		if err != nil {
			return err
		}
		if _, err := s.db.ExecContext(ctx, string(body)); err != nil {
			return fmt.Errorf("apply %s: %w", name, err)
		}
	}
	return nil
}

func (s *PostgresStore) CreatePipeline(ctx context.Context, def pipeline.Definition, source string) (Pipeline, error) {
	body, err := json.Marshal(def)
	if err != nil {
		return Pipeline{}, err
	}

	item := Pipeline{
		ID:         newID("pipe"),
		Name:       def.Name,
		SourceYAML: source,
		Definition: def,
		CreatedAt:  time.Now().UTC(),
	}
	_, err = s.db.ExecContext(
		ctx,
		`insert into pipelines (id, name, source_yaml, definition_json, created_at) values ($1, $2, $3, $4, $5)`,
		item.ID,
		item.Name,
		item.SourceYAML,
		body,
		item.CreatedAt,
	)
	return item, err
}

func (s *PostgresStore) ListPipelines(ctx context.Context) ([]Pipeline, error) {
	rows, err := s.db.QueryContext(ctx, `select id, name, source_yaml, definition_json, created_at from pipelines order by created_at desc`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	items := make([]Pipeline, 0)
	for rows.Next() {
		item, err := scanPipeline(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

func (s *PostgresStore) GetPipeline(ctx context.Context, id string) (Pipeline, error) {
	row := s.db.QueryRowContext(ctx, `select id, name, source_yaml, definition_json, created_at from pipelines where id = $1`, id)
	return scanPipeline(row)
}

func (s *PostgresStore) CreateRun(ctx context.Context, pipelineID string, steps []pipeline.StepNode, trigger string, env map[string]string) (Run, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Run{}, err
	}
	defer tx.Rollback()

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

	envBody, err := json.Marshal(run.Env)
	if err != nil {
		return Run{}, err
	}
	if _, err := tx.ExecContext(
		ctx,
		`insert into runs (id, pipeline_id, status, trigger, env_json, created_at) values ($1, $2, $3, $4, $5, $6)`,
		run.ID,
		run.PipelineID,
		run.Status,
		run.Trigger,
		envBody,
		now,
	); err != nil {
		return Run{}, err
	}

	for _, step := range steps {
		stepEnv, err := json.Marshal(step.Env)
		if err != nil {
			return Run{}, err
		}
		deps, err := json.Marshal(cloneStringSlice(step.DependsOn))
		if err != nil {
			return Run{}, err
		}
		item := StepRun{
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
		}
		run.Steps = append(run.Steps, item)
		if _, err := tx.ExecContext(
			ctx,
			`insert into step_runs
			  (run_id, step_id, local_id, job_id, name, image, command, env_json, depends_on_json, status, created_at)
			  values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`,
			item.RunID,
			item.StepID,
			item.LocalID,
			item.JobID,
			item.Name,
			item.Image,
			item.Command,
			stepEnv,
			deps,
			item.Status,
			item.CreatedAt,
		); err != nil {
			return Run{}, err
		}
	}

	if err := tx.Commit(); err != nil {
		return Run{}, err
	}
	return run, nil
}

func (s *PostgresStore) ListRuns(ctx context.Context) ([]Run, error) {
	rows, err := s.db.QueryContext(ctx, `select id, pipeline_id, status, trigger, env_json, error_message, created_at, started_at, finished_at from runs order by created_at desc`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	items := make([]Run, 0)
	for rows.Next() {
		run, err := scanRun(rows)
		if err != nil {
			return nil, err
		}
		run.Steps, err = s.loadSteps(ctx, run.ID)
		if err != nil {
			return nil, err
		}
		items = append(items, run)
	}
	return items, rows.Err()
}

func (s *PostgresStore) GetRun(ctx context.Context, id string) (Run, error) {
	row := s.db.QueryRowContext(ctx, `select id, pipeline_id, status, trigger, env_json, error_message, created_at, started_at, finished_at from runs where id = $1`, id)
	run, err := scanRun(row)
	if err != nil {
		return Run{}, err
	}
	run.Steps, err = s.loadSteps(ctx, run.ID)
	return run, err
}

func (s *PostgresStore) UpdateRunStatus(ctx context.Context, id string, update RunStatusUpdate) error {
	_, err := s.db.ExecContext(
		ctx,
		`update runs
		   set status = coalesce(nullif($2, ''), status),
		       started_at = coalesce($3::timestamptz, started_at),
		       finished_at = coalesce($4::timestamptz, finished_at),
		       error_message = case when $5 <> '' then $5 else error_message end
		 where id = $1`,
		id,
		update.Status,
		update.StartedAt,
		update.FinishedAt,
		update.Error,
	)
	return err
}

func (s *PostgresStore) UpdateStepStatus(ctx context.Context, runID, stepID string, update StepStatusUpdate) error {
	_, err := s.db.ExecContext(
		ctx,
		`update step_runs
		   set status = coalesce(nullif($3, ''), status),
		       started_at = coalesce($4::timestamptz, started_at),
		       finished_at = coalesce($5::timestamptz, finished_at),
		       exit_code = coalesce($6::integer, exit_code),
		       error_message = case when $7 <> '' then $7 else error_message end
		 where run_id = $1 and step_id = $2`,
		runID,
		stepID,
		update.Status,
		update.StartedAt,
		update.FinishedAt,
		update.ExitCode,
		update.Error,
	)
	return err
}

func (s *PostgresStore) AppendStepLog(ctx context.Context, event logs.Event) error {
	_, err := s.db.ExecContext(
		ctx,
		`insert into step_logs (run_id, step_id, stream, line, created_at) values ($1, $2, $3, $4, $5)`,
		event.RunID,
		event.StepID,
		event.Stream,
		event.Line,
		event.Timestamp,
	)
	return err
}

func (s *PostgresStore) StepLogs(ctx context.Context, runID, stepID string) ([]logs.Event, error) {
	rows, err := s.db.QueryContext(ctx, `select run_id, step_id, stream, line, created_at from step_logs where run_id = $1 and step_id = $2 order by id asc`, runID, stepID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	events := make([]logs.Event, 0)
	for rows.Next() {
		var event logs.Event
		if err := rows.Scan(&event.RunID, &event.StepID, &event.Stream, &event.Line, &event.Timestamp); err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	return events, rows.Err()
}

func (s *PostgresStore) loadSteps(ctx context.Context, runID string) ([]StepRun, error) {
	rows, err := s.db.QueryContext(
		ctx,
		`select run_id, step_id, local_id, job_id, name, image, command, env_json, depends_on_json, status,
		        error_message, exit_code, created_at, started_at, finished_at
		   from step_runs
		  where run_id = $1
		  order by job_id asc, created_at asc, step_id asc`,
		runID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	steps := make([]StepRun, 0)
	for rows.Next() {
		step, err := scanStep(rows)
		if err != nil {
			return nil, err
		}
		steps = append(steps, step)
	}
	return steps, rows.Err()
}

type scanner interface {
	Scan(dest ...any) error
}

func scanPipeline(row scanner) (Pipeline, error) {
	var item Pipeline
	var definitionJSON []byte
	if err := row.Scan(&item.ID, &item.Name, &item.SourceYAML, &definitionJSON, &item.CreatedAt); err != nil {
		return Pipeline{}, err
	}
	if err := json.Unmarshal(definitionJSON, &item.Definition); err != nil {
		return Pipeline{}, err
	}
	return item, nil
}

func scanRun(row scanner) (Run, error) {
	var item Run
	var envJSON []byte
	var errorMessage sql.NullString
	var startedAt sql.NullTime
	var finishedAt sql.NullTime
	if err := row.Scan(&item.ID, &item.PipelineID, &item.Status, &item.Trigger, &envJSON, &errorMessage, &item.CreatedAt, &startedAt, &finishedAt); err != nil {
		return Run{}, err
	}
	if err := json.Unmarshal(envJSON, &item.Env); err != nil {
		return Run{}, err
	}
	if errorMessage.Valid {
		item.Error = errorMessage.String
	}
	if startedAt.Valid {
		item.StartedAt = &startedAt.Time
	}
	if finishedAt.Valid {
		item.FinishedAt = &finishedAt.Time
	}
	return item, nil
}

func scanStep(row scanner) (StepRun, error) {
	var item StepRun
	var envJSON []byte
	var depsJSON []byte
	var errorMessage sql.NullString
	var exitCode sql.NullInt64
	var startedAt sql.NullTime
	var finishedAt sql.NullTime
	if err := row.Scan(
		&item.RunID,
		&item.StepID,
		&item.LocalID,
		&item.JobID,
		&item.Name,
		&item.Image,
		&item.Command,
		&envJSON,
		&depsJSON,
		&item.Status,
		&errorMessage,
		&exitCode,
		&item.CreatedAt,
		&startedAt,
		&finishedAt,
	); err != nil {
		return StepRun{}, err
	}
	if err := json.Unmarshal(envJSON, &item.Env); err != nil {
		return StepRun{}, err
	}
	if err := json.Unmarshal(depsJSON, &item.DependsOn); err != nil {
		return StepRun{}, err
	}
	if errorMessage.Valid {
		item.Error = errorMessage.String
	}
	if exitCode.Valid {
		value := int(exitCode.Int64)
		item.ExitCode = &value
	}
	if startedAt.Valid {
		item.StartedAt = &startedAt.Time
	}
	if finishedAt.Valid {
		item.FinishedAt = &finishedAt.Time
	}
	return item, nil
}
