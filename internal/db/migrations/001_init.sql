create table if not exists pipelines (
  id text primary key,
  name text not null,
  source_yaml text not null,
  definition_json jsonb not null,
  created_at timestamptz not null default now()
);

create table if not exists runs (
  id text primary key,
  pipeline_id text not null references pipelines(id) on delete cascade,
  status text not null,
  trigger text not null,
  env_json jsonb not null default '{}',
  error_message text,
  created_at timestamptz not null default now(),
  started_at timestamptz,
  finished_at timestamptz
);

create table if not exists step_runs (
  run_id text not null references runs(id) on delete cascade,
  step_id text not null,
  local_id text not null,
  job_id text not null,
  name text not null,
  image text not null,
  command text not null,
  env_json jsonb not null default '{}',
  depends_on_json jsonb not null default '[]',
  status text not null,
  error_message text,
  exit_code integer,
  created_at timestamptz not null default now(),
  started_at timestamptz,
  finished_at timestamptz,
  primary key (run_id, step_id)
);

create table if not exists step_logs (
  id bigserial primary key,
  run_id text not null references runs(id) on delete cascade,
  step_id text not null,
  stream text not null,
  line text not null,
  created_at timestamptz not null default now()
);

create index if not exists runs_pipeline_id_idx on runs(pipeline_id);
create index if not exists runs_status_idx on runs(status);
create index if not exists step_runs_status_idx on step_runs(status);
create index if not exists step_logs_run_step_idx on step_logs(run_id, step_id, id);
