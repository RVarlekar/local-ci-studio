import fs from 'node:fs';
import path from 'node:path';
import express from 'express';
import { q, one, all, event } from './db.js';
import { bus } from './bus.js';
import { poll, queueForPr, cancelRun, loadSettings, getSettings, activeRuns } from './engine.js';
import { machineInfo } from './machine.js';

export const api = express.Router();
api.use(express.json({ limit: '1mb' }));
const h = (fn) => (req, res) => fn(req, res).catch((e) => res.status(e.status || 500).json({ error: e.message }));
const bad = (msg) => Object.assign(new Error(msg), { status: 400 });

/* ---------- live feed ---------- */
api.get('/stream', (req, res) => {
  res.set({ 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive' });
  res.flushHeaders();
  res.write('retry: 3000\n\n');
  const send = (msg) => res.write(`data: ${JSON.stringify(msg)}\n\n`);
  bus.on('push', send);
  const ping = setInterval(() => res.write(': ping\n\n'), 20000);
  req.on('close', () => { bus.off('push', send); clearInterval(ping); });
});

/* ---------- overview ---------- */
api.get('/overview', h(async (req, res) => {
  const days = Number(req.query.days) || 14;
  const k = await one(`select count(*)::int runs,
      count(*) filter (where status='success')::int passed,
      count(*) filter (where status='failure')::int failed,
      count(*) filter (where status='error')::int errored,
      coalesce(sum(ceil(duration_ms/60000.0)),0)::int minutes,
      coalesce(avg(duration_ms) filter (where status in ('success','failure')),0)::int avg_ms
    from runs where created_at > now() - make_interval(days => $1)`, [days]);
  const prev = await one(`select count(*)::int runs, count(*) filter (where status='success')::int passed from runs
    where created_at between now() - make_interval(days => $1*2) and now() - make_interval(days => $1)`, [days]);
  const rev = await one(`select count(*)::int n, count(*) filter (where verdict='FAIL')::int fail, count(*) filter (where verdict='NEEDS-HUMAN')::int human
    from a2a_reviews where created_at > now() - make_interval(days => $1)`, [days]);
  const queue = await one("select count(*) filter (where status='queued')::int queued, count(*) filter (where status='running')::int running from runs");
  const perDay = await all(`select to_char(d::date,'YYYY-MM-DD') as day,
      count(r.id) filter (where r.status='success')::int passed,
      count(r.id) filter (where r.status='failure')::int failed,
      count(r.id) filter (where r.status in ('error','cancelled'))::int errored
    from generate_series(current_date - ($1::int - 1), current_date, interval '1 day') d
    left join runs r on r.created_at::date = d::date group by d order by d`, [days]);
  const durations = await all(`select id, duration_ms, cache from runs where duration_ms is not null and status in ('success','failure') order by id desc limit 20`);
  const recent = await all(`select r.*, p.title from runs r left join pull_requests p on p.repo_id=r.repo_id and p.number=r.pr_number order by r.id desc limit 8`);
  const running = await all(`select r.*, p.title, rp.full_name from runs r join repos rp on rp.id=r.repo_id left join pull_requests p on p.repo_id=r.repo_id and p.number=r.pr_number where r.status='running' order by r.id`);
  for (const r of running) r.steps = await all('select * from run_steps where run_id=$1 order by id', [r.id]);
  res.json({ days, kpi: { ...k, prev, reviews: rev, ...queue, dollars: Math.round(k.minutes * 0.006 * 100) / 100 }, perDay, durations: durations.reverse(), recent, running });
}));

/* ---------- repos ---------- */
const REPO_FIELDS = ['full_name', 'path', 'gh_user', 'context', 'a2a_context', 'check_script', 'before_check', 'poll_min', 'timeout_min', 'enabled', 'a2a_auto', 'a2a_post', 'autofix', 'autofix_push', 'reviewer_model', 'fixer_model'];
api.get('/repos', h(async (req, res) => res.json(await all('select * from repos order by id'))));
api.post('/repos', h(async (req, res) => {
  const b = req.body || {};
  if (!/^[\w.-]+\/[\w.-]+$/.test(b.full_name || '')) throw bad('Repository must look like owner/name');
  if (!b.path || !fs.existsSync(path.join(b.path, '.git'))) throw bad('Main checkout path must be a git repository on this machine');
  if (!b.gh_user) throw bad('GitHub account is required');
  const keys = REPO_FIELDS.filter((k) => b[k] !== undefined);
  const row = await one(`insert into repos(${keys.join(',')}) values (${keys.map((_, i) => `$${i + 1}`).join(',')}) returning *`, keys.map((k) => b[k]));
  await event('info', 'settings.changed', `Repository ${row.full_name} added`, { repo_id: row.id });
  bus.emit('push', { kind: 'repos' });
  res.json(row);
}));
api.put('/repos/:id', h(async (req, res) => {
  const before = await one('select * from repos where id=$1', [req.params.id]);
  if (!before) throw bad('No such repository');
  const b = req.body || {};
  if (b.path && !fs.existsSync(path.join(b.path, '.git'))) throw bad('Main checkout path must be a git repository on this machine');
  const keys = REPO_FIELDS.filter((k) => b[k] !== undefined && String(b[k]) !== String(before[k]));
  if (!keys.length) return res.json(before);
  const row = await one(`update repos set ${keys.map((k, i) => `${k}=$${i + 2}`).join(',')} where id=$1 returning *`, [req.params.id, ...keys.map((k) => b[k])]);
  await event('info', 'settings.changed', `${row.full_name}: ${keys.map((k) => `${k} ${before[k]} → ${row[k]}`).join(', ')}`, { repo_id: row.id, data: { keys } });
  bus.emit('push', { kind: 'repos' });
  res.json(row);
}));
api.delete('/repos/:id', h(async (req, res) => {
  const row = await one('delete from repos where id=$1 returning full_name', [req.params.id]);
  if (row) await event('warn', 'settings.changed', `Repository ${row.full_name} removed with its history`);
  bus.emit('push', { kind: 'repos' });
  res.json({ ok: true });
}));
api.post('/repos/:id/poll', h(async (req, res) => {
  const repo = await one('select * from repos where id=$1', [req.params.id]);
  if (!repo) throw bad('No such repository');
  res.json(await poll(repo, { manual: true }));
}));

/* ---------- PRs ---------- */
api.get('/prs', h(async (req, res) => res.json(await all(`select p.*, rp.full_name,
   (select row_to_json(x) from (select id, status, a2a_verdict, head_sha from runs r where r.repo_id=p.repo_id and r.pr_number=p.number order by id desc limit 1) x) last_run
   from pull_requests p join repos rp on rp.id=p.repo_id where p.state='open' order by p.updated_at desc`))));

/* ---------- runs ---------- */
api.get('/runs', h(async (req, res) => {
  const where = []; const params = [];
  if (req.query.status && req.query.status !== 'all') { params.push(req.query.status); where.push(`r.status=$${params.length}`); }
  if (req.query.q) { params.push(`%${req.query.q}%`); where.push(`(r.head_sha ilike $${params.length} or r.pr_number::text ilike $${params.length} or r.id::text ilike $${params.length} or rp.full_name ilike $${params.length} or p.title ilike $${params.length})`); }
  params.push(Math.min(Number(req.query.limit) || 100, 500));
  res.json(await all(`select r.*, rp.full_name, p.title from runs r join repos rp on rp.id=r.repo_id
    left join pull_requests p on p.repo_id=r.repo_id and p.number=r.pr_number
    ${where.length ? `where ${where.join(' and ')}` : ''} order by r.id desc limit $${params.length}`, params));
}));
api.get('/runs/:id', h(async (req, res) => {
  const run = await one(`select r.*, rp.full_name, rp.context, rp.a2a_context, p.title from runs r join repos rp on rp.id=r.repo_id
    left join pull_requests p on p.repo_id=r.repo_id and p.number=r.pr_number where r.id=$1`, [req.params.id]);
  if (!run) return res.status(404).json({ error: 'not found' });
  const steps = await all('select * from run_steps where run_id=$1 order by id', [run.id]);
  const review = await one('select * from a2a_reviews where run_id=$1 order by id desc limit 1', [run.id]);
  const findings = review ? await all('select * from a2a_findings where review_id=$1 order by id', [review.id]) : [];
  const statuses = await all('select * from status_posts where run_id=$1 order by id', [run.id]);
  const fixes = await all('select id, attempt, failure_kind, model, fix_sha, files, result, created_at from fix_attempts where run_id=$1 order by id', [run.id]);
  const chain = await all(`with recursive up as (select id, parent_run_id from runs where id=$1 union all select r.id, r.parent_run_id from runs r join up on r.id=up.parent_run_id)
    select r.id, r.status, r.head_sha, r.trigger from runs r where r.id in (select id from up) or r.parent_run_id=$1 order by r.id`, [run.id]);
  const counts = await all('select step_key, count(*)::int n from log_lines where run_id=$1 group by step_key', [run.id]);
  res.json({ run, steps, review, findings, statuses, fixes, chain, logCounts: Object.fromEntries(counts.map((c) => [c.step_key, c.n])) });
}));
api.get('/runs/:id/logs', h(async (req, res) => {
  const params = [req.params.id]; let where = 'run_id=$1';
  if (req.query.step) { params.push(req.query.step); where += ` and step_key=$${params.length}`; }
  if (req.query.after) { params.push(Number(req.query.after)); where += ` and id>$${params.length}`; }
  const limit = Math.min(Number(req.query.limit) || 2000, 20000);
  const rows = await all(`select * from (select id, step_key, ts, stream, line from log_lines where ${where} order by id desc limit ${limit}) x order by id`, params);
  res.json(rows);
}));
api.post('/runs', h(async (req, res) => {
  const { repo_id, pr_number } = req.body || {};
  if (!repo_id || !pr_number) throw bad('repo_id and pr_number are required');
  res.json(await queueForPr(Number(repo_id), Number(pr_number), 'manual'));
}));
api.post('/runs/:id/cancel', h(async (req, res) => res.json({ ok: await cancelRun(Number(req.params.id)) })));
api.post('/runs/:id/rerun', h(async (req, res) => {
  const r = await one('select * from runs where id=$1', [req.params.id]);
  if (!r) throw bad('No such run');
  res.json(await queueForPr(r.repo_id, r.pr_number, 'rerun'));
}));

/* ---------- reviews ---------- */
api.get('/reviews', h(async (req, res) => {
  const rows = await all(`select v.*, r.pr_number, r.head_sha, r.repo_id, rp.full_name,
    (select coalesce(json_agg(f order by f.id),'[]') from a2a_findings f where f.review_id=v.id) findings
    from a2a_reviews v join runs r on r.id=v.run_id join repos rp on rp.id=r.repo_id order by v.id desc limit 100`);
  const totals = await all('select verdict, count(*)::int n from a2a_reviews group by verdict');
  res.json({ rows, totals: Object.fromEntries(totals.map((t) => [t.verdict, t.n])) });
}));

/* ---------- tree ---------- */
api.get('/tree', h(async (req, res) => {
  const repos = await all('select id, full_name, path, context from repos order by id');
  const runs = await all(`select r.id, r.repo_id, r.pr_number, r.head_sha, r.status, r.tests_passed, r.tests_failed, r.tests_skipped, r.a2a_verdict, r.duration_ms, r.cache, r.trigger
    from runs r order by r.id desc limit 400`);
  const steps = await all('select run_id, key, status, note, started_at, finished_at from run_steps where run_id = any($1) order by id', [runs.map((r) => r.id)]);
  const prs = await all('select repo_id, number, title, author, base_ref, head_sha, state, updated_at from pull_requests');
  res.json({ repos, runs, steps, prs });
}));

/* ---------- worktrees ---------- */
api.get('/worktrees', h(async (req, res) => {
  const root = path.join(getSettings().work_root, 'wt');
  const list = [];
  if (fs.existsSync(root)) {
    for (const d of fs.readdirSync(root, { withFileTypes: true })) {
      if (!d.isDirectory()) continue;
      const full = path.join(root, d.name);
      const entries = fs.readdirSync(full, { withFileTypes: true }).slice(0, 60).map((e) => {
        let link = null;
        try { const st = fs.lstatSync(path.join(full, e.name)); if (st.isSymbolicLink()) link = fs.readlinkSync(path.join(full, e.name)); } catch { /* skip */ }
        return { name: e.name, dir: e.isDirectory() || !!link, link };
      });
      for (const sub of ['frontend', 'web', 'client']) {
        const nm = path.join(full, sub, 'node_modules');
        try { if (fs.lstatSync(nm).isSymbolicLink()) entries.push({ name: `${sub}\\node_modules`, dir: true, link: fs.readlinkSync(nm) }); } catch { /* none */ }
      }
      const run = await one('select id, status, pr_number, head_sha from runs where worktree=$1 order by id desc limit 1', [full]);
      list.push({ name: d.name, path: full, entries, run, mtime: fs.statSync(full).mtime });
    }
  }
  const lockFile = path.join(getSettings().work_root, 'run.lock');
  const lock = fs.existsSync(lockFile) ? { text: fs.readFileSync(lockFile, 'utf8').slice(0, 200), mtime: fs.statSync(lockFile).mtime } : null;
  const recent = await all(`select r.id, r.pr_number, r.status, r.duration_ms, (select json_agg(json_build_object('key',s.key,'status',s.status,'started_at',s.started_at,'finished_at',s.finished_at) order by s.id) from run_steps s where s.run_id=r.id) steps
    from runs r where r.status in ('success','failure') order by r.id desc limit 1`);
  res.json({ root, list, lock, recent: recent[0] || null });
}));

/* ---------- machine ---------- */
api.get('/machine', h(async (req, res) => {
  const samples = await all("select * from machine_samples where ts > now() - interval '60 minutes' order by ts");
  res.json({ info: machineInfo(), samples, slots: Number(getSettings().slots) || 1, active: activeRuns() });
}));

/* ---------- database ---------- */
const TABLES = ['repos', 'pull_requests', 'runs', 'run_steps', 'log_lines', 'a2a_reviews', 'a2a_findings', 'fix_attempts', 'status_posts', 'events', 'machine_samples', 'mind_notes', 'settings'];
api.get('/db', h(async (req, res) => {
  const cols = await all(`select table_name, column_name, data_type from information_schema.columns
    where table_schema='public' and table_name = any($1) order by table_name, ordinal_position`, [TABLES]);
  const fks = await all(`select kcu.table_name, kcu.column_name, ccu.table_name ref from information_schema.table_constraints tc
    join information_schema.key_column_usage kcu on tc.constraint_name=kcu.constraint_name
    join information_schema.constraint_column_usage ccu on ccu.constraint_name=tc.constraint_name where tc.constraint_type='FOREIGN KEY'`);
  const out = [];
  for (const t of TABLES) {
    const n = (await one(`select count(*)::int n from ${t}`)).n;
    out.push({ name: t, rows: n, columns: cols.filter((c) => c.table_name === t).map((c) => ({ name: c.column_name, type: c.data_type, fk: fks.find((f) => f.table_name === t && f.column_name === c.column_name)?.ref || null })) });
  }
  const size = await one('select pg_size_pretty(pg_database_size(current_database())) size, version() version');
  res.json({ tables: out, ...size });
}));
api.get('/db/:table', h(async (req, res) => {
  const t = req.params.table;
  if (!TABLES.includes(t)) throw bad('Unknown table');
  const order = ['settings'].includes(t) ? 'key' : t === 'machine_samples' ? 'ts desc' : 'id desc';
  res.json(await all(`select * from ${t} order by ${order} limit 12`));
}));

/* ---------- events ---------- */
api.get('/events', h(async (req, res) => {
  const params = []; let where = '';
  if (req.query.level && req.query.level !== 'all') { params.push(req.query.level); where = 'where level=$1'; }
  res.json(await all(`select * from events ${where} order by id desc limit 200`, params));
}));

/* ---------- settings ---------- */
api.get('/settings', h(async (req, res) => res.json(getSettings())));
api.put('/settings', h(async (req, res) => {
  const b = req.body || {};
  const before = getSettings();
  const changed = [];
  for (const [k, v] of Object.entries(b)) {
    if (!(k in before)) continue;
    if (JSON.stringify(before[k]) === JSON.stringify(v)) continue;
    await q('update settings set value=$2, updated_at=now() where key=$1', [k, JSON.stringify(v)]);
    changed.push(`${k} ${JSON.stringify(before[k])} → ${JSON.stringify(v)}`);
  }
  await loadSettings();
  if (changed.length) await event('info', 'settings.changed', changed.join('; '));
  res.json(getSettings());
}));

/* ---------- mind map notes ---------- */
api.get('/notes', h(async (req, res) => res.json(await all('select * from mind_notes order by id'))));
api.post('/notes', h(async (req, res) => {
  const { view, branch, text } = req.body || {};
  if (!view || !branch || !String(text || '').trim()) throw bad('view, branch and text are required');
  const row = await one('insert into mind_notes(view, branch, text) values ($1,$2,$3) returning *', [view, branch, String(text).slice(0, 200)]);
  await event('info', 'note.added', `Note on ${view}/${branch}: ${row.text}`);
  res.json(row);
}));
api.delete('/notes/:id', h(async (req, res) => { await q('delete from mind_notes where id=$1', [req.params.id]); res.json({ ok: true }); }));
