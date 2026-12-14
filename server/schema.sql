-- Local CI Studio schema. Safe to run on every start.
create table if not exists repos (
  id serial primary key,
  full_name text not null unique,
  path text not null,
  gh_user text not null,
  context text not null default 'local-ci',
  a2a_context text not null default 'a2a-review',
  check_script text not null default 'scripts\check.ps1',
  before_check text not null default '',
  poll_min int not null default 10,
  timeout_min int not null default 30,
  enabled boolean not null default false,
  a2a_auto boolean not null default true,
  a2a_post boolean not null default false,
  autofix boolean not null default false,
  autofix_push boolean not null default false,
  reviewer_model text not null default 'sonnet',
  fixer_model text not null default 'opus',
  last_poll_at timestamptz,
  created_at timestamptz not null default now()
);

create table if not exists pull_requests (
  id serial primary key,
  repo_id int not null references repos(id) on delete cascade,
  number int not null,
  title text not null default '',
  author text not null default '',
  head_sha text not null default '',
  head_ref text not null default '',
  base_ref text not null default '',
  is_draft boolean not null default false,
  is_fork boolean not null default false,
  state text not null default 'open',
  updated_at timestamptz not null default now(),
  unique (repo_id, number)
);

create table if not exists runs (
  id bigserial primary key,
  repo_id int not null references repos(id) on delete cascade,
  pr_number int not null,
  head_sha text not null,
  head_ref text not null default '',
  base_ref text not null default '',
  trigger text not null default 'poll',
  status text not null default 'queued',
  parent_run_id bigint references runs(id) on delete set null,
  cache text,
  tests_passed int,
  tests_failed int,
  tests_skipped int,
  first_failure text,
  a2a_verdict text,
  worktree text,
  note text,
  error text,
  started_at timestamptz,
  finished_at timestamptz,
  duration_ms int,
  created_at timestamptz not null default now()
);
create index if not exists runs_repo_sha on runs(repo_id, head_sha);
create index if not exists runs_status on runs(status);

create table if not exists run_steps (
  id bigserial primary key,
  run_id bigint not null references runs(id) on delete cascade,
  key text not null,
  status text not null,
  started_at timestamptz,
  finished_at timestamptz,
  exit_code int,
  note text
);
create index if not exists run_steps_run on run_steps(run_id);

create table if not exists log_lines (
  id bigserial primary key,
  run_id bigint not null references runs(id) on delete cascade,
  step_key text not null,
  ts timestamptz not null default now(),
  stream text not null default 'out',
  line text not null
);
create index if not exists log_lines_run on log_lines(run_id, id);

create table if not exists a2a_reviews (
  id bigserial primary key,
  run_id bigint not null references runs(id) on delete cascade,
  model text not null,
  builder_model text,
  verdict text not null,
  summary text not null default '',
  signature text,
  raw jsonb,
  duration_ms int,
  created_at timestamptz not null default now()
);

create table if not exists a2a_findings (
  id bigserial primary key,
  review_id bigint not null references a2a_reviews(id) on delete cascade,
  severity text not null default 'low',
  file text,
  line int,
  title text not null
);

create table if not exists fix_attempts (
  id bigserial primary key,
  run_id bigint not null references runs(id) on delete cascade,
  attempt int not null,
  failure_kind text not null,
  model text,
  fix_sha text,
  files text,
  diff text,
  result text not null,
  created_at timestamptz not null default now()
);

create table if not exists status_posts (
  id bigserial primary key,
  run_id bigint references runs(id) on delete cascade,
  context text not null,
  state text not null,
  description text,
  ok boolean not null default true,
  error text,
  posted_at timestamptz not null default now()
);

create table if not exists events (
  id bigserial primary key,
  ts timestamptz not null default now(),
  level text not null default 'info',
  type text not null,
  run_id bigint,
  repo_id int,
  message text not null,
  data jsonb
);
create index if not exists events_ts on events(ts desc);

create table if not exists machine_samples (
  ts timestamptz not null default now(),
  cpu real,
  mem_used_gb real,
  mem_total_gb real,
  disk_free_gb real,
  active_runs int
);
create index if not exists machine_samples_ts on machine_samples(ts desc);

create table if not exists mind_notes (
  id bigserial primary key,
  view text not null,
  branch text not null,
  text text not null,
  created_at timestamptz not null default now()
);

create table if not exists settings (
  key text primary key,
  value jsonb not null,
  updated_at timestamptz not null default now()
);
