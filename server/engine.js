import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { q, one, all, event } from './db.js';
import { bus } from './bus.js';
import { run, cmdLine, killTree } from './proc.js';
import * as GH from './github.js';
import * as AI from './agents.js';

const active = new Map(); // run id -> context
let settings = {};
let lockWarned = false;

export const activeRuns = () => [...active.keys()];

export async function loadSettings() {
  const rows = await all('select key, value from settings');
  settings = Object.fromEntries(rows.map((r) => [r.key, r.value]));
  return settings;
}
export const getSettings = () => settings;

const push = (msg) => bus.emit('push', msg);
const lockPath = () => path.join(settings.work_root, 'run.lock');

/* ---------------- logs (buffered inserts) ---------------- */
const logBuf = [];
setInterval(flushLogs, 400);
async function flushLogs() {
  if (!logBuf.length) return;
  const batch = logBuf.splice(0, 800);
  const vals = [];
  const params = [];
  batch.forEach((l, i) => {
    vals.push(`($${i * 4 + 1},$${i * 4 + 2},$${i * 4 + 3},$${i * 4 + 4})`);
    params.push(l.run_id, l.step_key, l.stream, l.line);
  });
  try {
    await q(`insert into log_lines(run_id, step_key, stream, line) values ${vals.join(',')}`, params);
  } catch (e) { console.error('log insert failed', e.message); }
  push({ kind: 'logs', lines: batch });
}
function log(runId, step, line, stream = 'out') {
  const clean = String(line).replace(/\x1b\[[0-9;]*m/g, '').slice(0, 4000);
  logBuf.push({ run_id: runId, step_key: step, stream, line: clean });
}

/* ---------------- helpers ---------------- */
async function setRun(id, fields) {
  const keys = Object.keys(fields);
  const sets = keys.map((k, i) => `${k}=$${i + 2}`).join(',');
  const row = await one(`update runs set ${sets} where id=$1 returning *`, [id, ...keys.map((k) => fields[k])]);
  push({ kind: 'run', row });
  return row;
}

async function step(ctx, key, fn) {
  if (ctx.cancel) throw new Error('cancelled');
  const s = await one("insert into run_steps(run_id, key, status, started_at) values ($1,$2,'running',now()) returning *", [ctx.run.id, key]);
  push({ kind: 'step', row: s });
  try {
    const res = (await fn()) || {};
    const row = await one('update run_steps set status=$1, finished_at=now(), exit_code=$2, note=$3 where id=$4 returning *',
      [res.status || 'success', res.code ?? null, res.note ?? null, s.id]);
    push({ kind: 'step', row });
    return res;
  } catch (e) {
    const row = await one("update run_steps set status=$1, finished_at=now(), note=$2 where id=$3 returning *",
      [ctx.cancel ? 'cancelled' : 'failure', String(e.message || e).slice(0, 500), s.id]);
    push({ kind: 'step', row });
    throw e;
  }
}

async function skip(ctx, key, note) {
  const row = await one("insert into run_steps(run_id, key, status, started_at, finished_at, note) values ($1,$2,'skipped',now(),now(),$3) returning *", [ctx.run.id, key, note]);
  push({ kind: 'step', row });
}

/** Run a command for a step, logging every line. Throws on a non-zero exit unless allowFail. */
async function sh(ctx, key, cmd, args, opts = {}) {
  log(ctx.run.id, key, `$ ${cmd} ${args.join(' ')}`, 'cmd');
  const r = await run(cmd, args, {
    ...opts,
    onLine: (l, s) => log(ctx.run.id, key, l, s),
    track: (c) => ctx.pids.add(c.pid),
  });
  if (ctx.cancel) throw new Error('cancelled');
  if (r.timedOut) throw new Error(`timed out after ${Math.round(opts.timeoutMs / 60000)} min`);
  if (r.code !== 0 && !opts.allowFail) throw new Error(`${cmd} exited with code ${r.code}`);
  return r;
}
async function shLine(ctx, key, line, opts = {}) {
  log(ctx.run.id, key, `> ${line}`, 'cmd');
  const r = await cmdLine(line, { ...opts, onLine: (l, s) => log(ctx.run.id, key, l, s), track: (c) => ctx.pids.add(c.pid) });
  if (ctx.cancel) throw new Error('cancelled');
  if (r.timedOut) throw new Error(`timed out after ${Math.round(opts.timeoutMs / 60000)} min`);
  if (r.code !== 0 && !opts.allowFail) throw new Error(`command exited with code ${r.code}`);
  return r;
}

const hashFile = (f) => (fs.existsSync(f) ? crypto.createHash('sha1').update(fs.readFileSync(f)).digest('hex') : null);
const fmtMin = (ms) => `${(ms / 60000).toFixed(1)} min`;

function parseTests(out) {
  const last = (re) => { let m, v = null; const g = new RegExp(re, 'gi'); while ((m = g.exec(out))) v = Number(m[1]); return v; };
  const first = (out.match(/^FAILED\s+(\S+)/m) || out.match(/●\s+(.+)$/m) || [])[1] || null;
  return { passed: last('(\\d+) passed'), failed: last('(\\d+) failed') ?? 0, skipped: last('(\\d+) skipped') ?? 0, first };
}

/* ---------------- lock shared with the PowerShell runner ---------------- */
function lockBusy() {
  if (!settings.legacy_lock) return false;
  const f = lockPath();
  if (!fs.existsSync(f)) return false;
  const ageMin = (Date.now() - fs.statSync(f).mtimeMs) / 60000;
  const mine = fs.readFileSync(f, 'utf8').startsWith('studio');
  return !mine && ageMin < 120;
}
function takeLock(id) { fs.mkdirSync(settings.work_root, { recursive: true }); fs.writeFileSync(lockPath(), `studio run ${id} pid ${process.pid}`); }
function dropLock() { try { if (fs.readFileSync(lockPath(), 'utf8').startsWith('studio') && active.size === 0) fs.unlinkSync(lockPath()); } catch { /* none */ } }

/* ---------------- polling ---------------- */
export async function poll(repo, { manual = false } = {}) {
  const prs = await GH.listOpenPrs(repo.gh_user, repo.full_name);
  const open = new Set();
  let queued = 0;
  for (const p of prs) {
    open.add(p.number);
    const isFork = p.head?.repo?.full_name !== repo.full_name;
    await q(`insert into pull_requests(repo_id, number, title, author, head_sha, head_ref, base_ref, is_draft, is_fork, state, updated_at)
      values ($1,$2,$3,$4,$5,$6,$7,$8,$9,'open',$10)
      on conflict (repo_id, number) do update set title=$3, author=$4, head_sha=$5, head_ref=$6, base_ref=$7, is_draft=$8, is_fork=$9, state='open', updated_at=$10`,
    [repo.id, p.number, p.title, p.user?.login || '', p.head.sha, p.head.ref, p.base.ref, !!p.draft, isFork, p.updated_at]);
    if (p.draft || isFork) continue;
    const known = await one("select id from runs where repo_id=$1 and head_sha=$2 and status not in ('cancelled') limit 1", [repo.id, p.head.sha]);
    if (known) continue;
    let state = null;
    try { state = await GH.latestStatus(repo.gh_user, repo.full_name, p.head.sha, repo.context); } catch { /* treat as unknown */ }
    if (['success', 'failure', 'error'].includes(state)) continue; // already checked (for example by the PowerShell runner)
    await queueRun({ repo, pr: p.number, sha: p.head.sha, head_ref: p.head.ref, base_ref: p.base.ref, trigger: manual ? 'manual-poll' : 'poll' });
    queued++;
  }
  const gone = await all("update pull_requests set state='closed' where repo_id=$1 and state='open' and not (number = any($2)) returning number", [repo.id, [...open]]);
  await q('update repos set last_poll_at=now() where id=$1', [repo.id]);
  await event('info', 'github.poll', `${repo.full_name}: ${prs.length} open PRs, ${queued} new head${queued === 1 ? '' : 's'} queued`, { repo_id: repo.id, data: { open: prs.length, queued, closed: gone.length } });
  push({ kind: 'prs' });
  return { open: prs.length, queued };
}

export async function queueRun({ repo, pr, sha, head_ref = '', base_ref = '', trigger = 'manual', parent = null }) {
  const row = await one(`insert into runs(repo_id, pr_number, head_sha, head_ref, base_ref, trigger, parent_run_id)
    values ($1,$2,$3,$4,$5,$6,$7) returning *`, [repo.id, pr, sha, head_ref, base_ref, trigger, parent]);
  await event('info', 'run.queued', `Run #${row.id} queued for PR #${pr} (${sha.slice(0, 7)}, ${trigger})`, { run_id: row.id, repo_id: repo.id });
  push({ kind: 'run', row });
  return row;
}

export async function queueForPr(repoId, prNumber, trigger = 'manual') {
  const repo = await one('select * from repos where id=$1', [repoId]);
  if (!repo) throw new Error('repository not found');
  let pr = await one('select * from pull_requests where repo_id=$1 and number=$2', [repoId, prNumber]);
  if (!pr) { await poll(repo, { manual: true }); pr = await one('select * from pull_requests where repo_id=$1 and number=$2', [repoId, prNumber]); }
  if (!pr) throw new Error(`PR #${prNumber} is not open on ${repo.full_name}`);
  if (pr.is_fork) throw new Error('PRs from forks never run on this machine');
  return queueRun({ repo, pr: pr.number, sha: pr.head_sha, head_ref: pr.head_ref, base_ref: pr.base_ref, trigger });
}

export async function cancelRun(id) {
  const ctx = active.get(Number(id));
  if (ctx) { ctx.cancel = true; for (const pid of ctx.pids) killTree(pid); return true; }
  const r = await one("update runs set status='cancelled', finished_at=now() where id=$1 and status='queued' returning *", [id]);
  if (r) { push({ kind: 'run', row: r }); await event('info', 'run.cancelled', `Run #${id} cancelled before it started`, { run_id: Number(id) }); }
  return !!r;
}

/* ---------------- the pipeline ---------------- */
async function postStatus(ctx, context, state, description) {
  const { repo, run: r } = ctx;
  try {
    await GH.postStatus(repo.gh_user, repo.full_name, r.head_sha, state, context, description);
    await q('insert into status_posts(run_id, context, state, description) values ($1,$2,$3,$4)', [r.id, context, state, description]);
    log(r.id, 'status', `posted ${context}=${state}: ${description}`);
  } catch (e) {
    await q('insert into status_posts(run_id, context, state, description, ok, error) values ($1,$2,$3,$4,false,$5)', [r.id, context, state, description, e.message]);
    log(r.id, 'status', `could not post ${context}: ${e.message}`, 'err');
  }
}

async function runTests(ctx, key) {
  const { repo, wt } = ctx;
  const script = repo.check_script.trim();
  const timeoutMs = repo.timeout_min * 60000;
  const r = script.toLowerCase().endsWith('.ps1')
    ? await sh(ctx, key, 'powershell.exe', ['-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', path.join(wt, script)], { cwd: wt, timeoutMs, allowFail: true })
    : await shLine(ctx, key, script, { cwd: wt, timeoutMs, allowFail: true });
  const t = parseTests(r.out);
  return { ok: r.code === 0, ...t, out: r.out, code: r.code };
}

function tailOf(out, n = 120) { return out.split(/\r?\n/).filter((l) => l.trim()).slice(-n).join('\n'); }

async function linkCaches(ctx) {
  const { repo, wt } = ctx;
  const notes = [];
  ctx.junctions = [];
  ctx.needInstall = [];
  for (const venv of ['.venv', 'venv']) {
    const src = path.join(repo.path, venv);
    if (fs.existsSync(src) && !fs.existsSync(path.join(wt, venv))) {
      await shLine(ctx, 'cache', `mklink /J "${path.join(wt, venv)}" "${src}"`);
      ctx.junctions.push(path.join(wt, venv)); notes.push(venv);
    }
  }
  const dirs = ['.', ...fs.readdirSync(wt, { withFileTypes: true }).filter((d) => d.isDirectory() && !d.name.startsWith('.')).map((d) => d.name)];
  for (const d of dirs) {
    const lock = path.join(wt, d, 'package-lock.json');
    if (!fs.existsSync(lock)) continue;
    const src = path.join(repo.path, d, 'node_modules');
    if (fs.existsSync(src) && hashFile(lock) === hashFile(path.join(repo.path, d, 'package-lock.json'))) {
      const dst = path.join(wt, d, 'node_modules');
      await shLine(ctx, 'cache', `mklink /J "${dst}" "${src}"`);
      ctx.junctions.push(dst); notes.push(`${d}/node_modules`);
    } else ctx.needInstall.push(d);
  }
  return { note: notes.length ? `linked ${notes.join(', ')}` : 'nothing to link' };
}

async function attemptsUsed(ctx) {
  const r = await one(`select count(*)::int n from fix_attempts f join runs r on r.id=f.run_id
    where r.repo_id=$1 and r.pr_number=$2 and f.failure_kind='bug'`, [ctx.repo.id, ctx.run.pr_number]);
  return r.n;
}

async function autofix(ctx, test) {
  const { repo, run: r, wt } = ctx;
  let current = test;
  let pushed = null;
  let guard = 0;
  while (!current.ok && guard++ < 5) {
    if (ctx.cancel) throw new Error('cancelled');
    const tail = tailOf(current.out);
    const cls = await step(ctx, 'classify', async () => {
      const c = await AI.classify({ cwd: wt, tail, onLine: (l) => log(r.id, 'classify', l), track: (c2) => ctx.pids.add(c2.pid) });
      log(r.id, 'classify', `kind=${c.kind} confidence=${c.confidence} ${c.reason}`);
      return { note: `${c.kind} (${c.confidence}) ${c.reason}`.slice(0, 300), ...c };
    });
    if (cls.kind === 'flaky' && !ctx.didRerun) {
      ctx.didRerun = true;
      current = await step(ctx, 'rerun', async () => {
        const t = await runTests(ctx, 'rerun');
        await q('insert into fix_attempts(run_id, attempt, failure_kind, result) values ($1,0,$2,$3)', [r.id, 'flaky', t.ok ? 'passed on rerun' : 'failed again']);
        return { ...t, status: t.ok ? 'success' : 'failure', note: t.ok ? 'passed on rerun: flaky' : 'failed again' };
      });
      if (current.ok) ctx.flaky = true;
      continue;
    }
    if (cls.kind === 'env' && !ctx.didReinstall) {
      ctx.didReinstall = true;
      current = await step(ctx, 'reinstall', async () => {
        for (const j of ctx.junctions) await shLine(ctx, 'reinstall', `rmdir "${j}"`, { allowFail: true });
        ctx.junctions = [];
        for (const d of fs.readdirSync(wt).concat('.')) {
          if (fs.existsSync(path.join(wt, d, 'package-lock.json'))) await shLine(ctx, 'reinstall', 'npm ci --no-audit --no-fund', { cwd: path.join(wt, d), timeoutMs: 15 * 60000 });
        }
        if (repo.before_check.trim()) await shLine(ctx, 'reinstall', repo.before_check, { cwd: wt, timeoutMs: repo.timeout_min * 60000 });
        const t = await runTests(ctx, 'reinstall');
        await q('insert into fix_attempts(run_id, attempt, failure_kind, result) values ($1,0,$2,$3)', [r.id, 'env', t.ok ? 'passed after fresh install' : 'still failing']);
        return { ...t, status: t.ok ? 'success' : 'failure', note: t.ok ? 'passed after fresh install' : 'still failing' };
      });
      ctx.cache = 'fresh';
      continue;
    }
    const used = await attemptsUsed(ctx);
    if (used >= 3) { ctx.needsHuman = '3 fix attempts used on this PR'; break; }
    const attempt = used + 1;
    const res = await step(ctx, 'fix', async () => {
      await AI.fix({ cwd: wt, model: repo.fixer_model, tail, protectedPaths: settings.protected_paths || [], onLine: (l) => log(r.id, 'fix', l), track: (c) => ctx.pids.add(c.pid) });
      const files = (await run('git', ['-C', wt, 'status', '--porcelain'])).out.split(/\r?\n/).filter(Boolean).map((l) => l.slice(3).trim())
        .filter((f) => !ctx.junctions.some((j) => j.endsWith(f.replace(/\/$/, '').replace(/\//g, path.sep))));
      const diff = (await run('git', ['-C', wt, 'diff'])).out.slice(0, 200_000);
      const prot = files.filter((f) => (settings.protected_paths || []).some((p) => f.toLowerCase().includes(String(p).toLowerCase())));
      const cheat = /^\+.*(pytest\.mark\.skip|pytest\.mark\.xfail|@unittest\.skip|\.skip\(|xit\(|it\.skip)/m.test(diff);
      if (!files.length) return { status: 'failure', note: 'fixer changed nothing', files, diff, result: 'no change' };
      if (cheat) return { status: 'failure', note: 'fixer tried to skip a test: rejected', files, diff, result: 'rejected: skipped test' };
      const t = await runTests(ctx, 'fix');
      return { status: t.ok ? 'success' : 'failure', note: `${files.length} file(s), tests ${t.ok ? 'pass' : 'still fail'}`, files, diff, prot, t };
    });
    let result = res.result || (res.t?.ok ? 'tests pass' : 'still failing');
    let fixSha = null;
    if (res.t?.ok) {
      if (res.prot?.length) { result = `suggestion only: protected ${res.prot.join(', ')}`; ctx.needsHuman = result; }
      else if (!repo.autofix_push) { result = 'suggestion only: push is off'; ctx.needsHuman = 'fix ready, push is off'; }
      else {
        await step(ctx, 'push', async () => {
          await sh(ctx, 'push', 'git', ['-C', wt, 'add', '-A', '--', ...res.files]);
          await sh(ctx, 'push', 'git', ['-C', wt, 'commit', '-m', `fix: auto-fix attempt ${attempt} for failing tests (local-ci)`]);
          fixSha = (await run('git', ['-C', wt, 'rev-parse', 'HEAD'])).out.trim();
          await sh(ctx, 'push', 'git', ['-C', wt, 'push', 'origin', `HEAD:refs/heads/${r.head_ref}`]);
          return { note: `pushed ${fixSha.slice(0, 7)} to ${r.head_ref} (no force)` };
        });
        pushed = fixSha;
        result = `pushed ${fixSha.slice(0, 7)}`;
      }
    }
    await q('insert into fix_attempts(run_id, attempt, failure_kind, model, fix_sha, files, diff, result) values ($1,$2,$3,$4,$5,$6,$7,$8)',
      [r.id, attempt, 'bug', repo.fixer_model, fixSha, (res.files || []).join(', '), res.diff || null, result]);
    await event(res.t?.ok ? 'info' : 'warn', 'fix.attempt', `Run #${r.id} attempt ${attempt}: ${result}`, { run_id: r.id, repo_id: repo.id });
    if (res.t?.ok) break;
    await run('git', ['-C', wt, 'checkout', '--', '.']);
  }
  if (pushed) {
    await queueRun({ repo, pr: r.pr_number, sha: pushed, head_ref: r.head_ref, base_ref: r.base_ref, trigger: 'autofix', parent: r.id });
    ctx.fixedTo = pushed;
  }
  return current;
}

async function execute(runRow) {
  const repo = await one('select * from repos where id=$1', [runRow.repo_id]);
  const ctx = { run: runRow, repo, cancel: false, pids: new Set(), junctions: [], cache: 'warm' };
  active.set(runRow.id, ctx);
  takeLock(runRow.id);
  const t0 = Date.now();
  let finalStatus = 'error';
  let test = null;
  let verdict = null;
  const r = await setRun(runRow.id, { status: 'running', started_at: new Date() });
  ctx.run = r;
  await event('info', 'run.started', `Run #${r.id} started: ${repo.full_name} PR #${r.pr_number} ${r.head_sha.slice(0, 7)}`, { run_id: r.id, repo_id: repo.id });
  const wt = path.join(settings.work_root, 'wt', `${repo.full_name.split('/')[1]}-pr${r.pr_number}-${r.head_sha.slice(0, 7)}`);
  ctx.wt = wt;
  try {
    await step(ctx, 'detect', async () => ({ note: `PR #${r.pr_number} head ${r.head_sha.slice(0, 7)} (${r.trigger})` }));
    await postStatus(ctx, repo.context, 'pending', 'running on the local machine');
    await step(ctx, 'fetch', async () => {
      await sh(ctx, 'fetch', 'git', ['-C', repo.path, 'fetch', '--no-tags', 'origin', `pull/${r.pr_number}/head`]);
      if (r.base_ref) await sh(ctx, 'fetch', 'git', ['-C', repo.path, 'fetch', '--no-tags', 'origin', r.base_ref], { allowFail: true });
      return { note: `pull/${r.pr_number}/head` };
    });
    await step(ctx, 'worktree', async () => {
      if (fs.existsSync(wt)) await sh(ctx, 'worktree', 'git', ['-C', repo.path, 'worktree', 'remove', '--force', wt], { allowFail: true });
      await sh(ctx, 'worktree', 'git', ['-C', repo.path, 'worktree', 'add', '--detach', wt, r.head_sha]);
      await setRun(r.id, { worktree: wt });
      return { note: wt };
    });
    await step(ctx, 'cache', () => linkCaches(ctx));
    if (ctx.needInstall.length) {
      ctx.cache = 'fresh';
      await step(ctx, 'install', async () => {
        for (const d of ctx.needInstall) await shLine(ctx, 'install', 'npm ci --no-audit --no-fund', { cwd: path.join(wt, d), timeoutMs: 15 * 60000 });
        return { note: `npm ci in ${ctx.needInstall.join(', ')}` };
      });
    } else await skip(ctx, 'install', 'warm cache');
    if (repo.before_check.trim()) {
      await step(ctx, 'build', async () => { await shLine(ctx, 'build', repo.before_check, { cwd: wt, timeoutMs: repo.timeout_min * 60000 }); return { note: repo.before_check }; });
    } else await skip(ctx, 'build', 'no build command');
    test = await step(ctx, 'test', async () => {
      const t = await runTests(ctx, 'test');
      return { ...t, status: t.ok ? 'success' : 'failure', code: t.code, note: t.ok ? `${t.passed ?? '?'} passed` : `${t.failed || '?'} failed${t.first ? `: ${t.first}` : ''}` };
    });
    if (!test.ok && repo.autofix) test = await autofix(ctx, test);
    await setRun(r.id, { tests_passed: test.passed, tests_failed: test.failed, tests_skipped: test.skipped, first_failure: test.first, cache: ctx.cache });

    if (test.ok && repo.a2a_auto) {
      const rv = await step(ctx, 'a2a', async () => {
        const base = r.base_ref ? `origin/${r.base_ref}` : 'HEAD~1';
        const mb = (await run('git', ['-C', wt, 'merge-base', base, 'HEAD'])).out.trim() || base;
        let diff = (await run('git', ['-C', wt, 'diff', '--stat', mb, 'HEAD'])).out + '\n' + (await run('git', ['-C', wt, 'diff', mb, 'HEAD'])).out;
        if (diff.length > 120_000) diff = diff.slice(0, 120_000) + '\n[diff cut at 120k characters]';
        const res = await AI.review({ cwd: wt, model: repo.reviewer_model, diff, testsSummary: `${test.passed ?? '?'} passed, ${test.failed} failed, ${test.skipped} skipped`, onLine: (l) => log(r.id, 'a2a', l), track: (c) => ctx.pids.add(c.pid) });
        const row = await one('insert into a2a_reviews(run_id, model, builder_model, verdict, summary, signature, raw, duration_ms) values ($1,$2,$3,$4,$5,$6,$7,$8) returning id',
          [r.id, repo.reviewer_model, repo.fixer_model === repo.reviewer_model ? null : 'builder', res.verdict, res.summary, res.signature, JSON.stringify(res.raw), res.duration_ms]);
        for (const f of res.findings) await q('insert into a2a_findings(review_id, severity, file, line, title) values ($1,$2,$3,$4,$5)', [row.id, ['high', 'med', 'low'].includes(f.severity) ? f.severity : 'low', f.file || null, Number(f.line) || null, String(f.title || '').slice(0, 300)]);
        await event(res.verdict.startsWith('PASS') ? 'info' : 'warn', 'a2a.verdict', `Run #${r.id}: ${res.verdict}, ${res.findings.length} finding(s)`, { run_id: r.id, repo_id: repo.id });
        return { ...res, status: res.verdict.startsWith('PASS') ? 'success' : 'failure', note: `${res.verdict} · ${res.findings.length} finding(s)` };
      });
      verdict = rv.verdict;
    } else await skip(ctx, 'a2a', test.ok ? 'A2A is off for this repository' : 'tests failed');
    if (ctx.needsHuman) verdict = 'NEEDS-HUMAN';
    await setRun(r.id, { a2a_verdict: verdict });

    finalStatus = test.ok ? 'success' : 'failure';
    await step(ctx, 'status', async () => {
      const ms = Date.now() - t0;
      const desc = test.ok
        ? `${ctx.flaky ? 'passed on rerun (flaky)' : 'passed'} in ${fmtMin(ms)} (${ctx.cache} cache)`
        : ctx.fixedTo ? `${test.failed || '?'} failed; fix pushed as ${ctx.fixedTo.slice(0, 7)}` : `${test.failed || '?'} failed${test.first ? `: ${test.first}` : ''}`;
      await postStatus(ctx, repo.context, finalStatus, desc);
      if (repo.a2a_post && verdict) await postStatus(ctx, repo.a2a_context, verdict.startsWith('PASS') ? 'success' : 'failure', `${verdict}${ctx.needsHuman ? `: ${ctx.needsHuman}` : ''}`);
      return { note: desc };
    });
    if (ctx.needsHuman) await event('warn', 'run.needs_human', `Run #${r.id}: ${ctx.needsHuman}`, { run_id: r.id, repo_id: repo.id });
  } catch (e) {
    finalStatus = ctx.cancel ? 'cancelled' : 'error';
    log(r.id, 'error', String(e.message || e), 'err');
    await setRun(r.id, { error: String(e.message || e).slice(0, 1000) });
    await postStatus(ctx, repo.context, 'error', ctx.cancel ? 'cancelled on the local machine' : `local run error: ${String(e.message || e).slice(0, 100)}`);
    await event(ctx.cancel ? 'info' : 'error', ctx.cancel ? 'run.cancelled' : 'run.error', `Run #${r.id}: ${e.message || e}`, { run_id: r.id, repo_id: repo.id });
  } finally {
    ctx.cancel = false;
    try {
      await step(ctx, 'cleanup', async () => {
        for (const j of ctx.junctions) await shLine(ctx, 'cleanup', `rmdir "${j}"`, { allowFail: true });
        if (fs.existsSync(wt)) await sh(ctx, 'cleanup', 'git', ['-C', repo.path, 'worktree', 'remove', '--force', wt], { allowFail: true });
        await sh(ctx, 'cleanup', 'git', ['-C', repo.path, 'worktree', 'prune'], { allowFail: true });
        return { note: 'links removed, worktree removed' };
      });
    } catch (e) { log(r.id, 'cleanup', `cleanup failed: ${e.message}`, 'err'); }
    await flushLogs();
    const ms = Date.now() - t0;
    await setRun(r.id, { status: finalStatus, finished_at: new Date(), duration_ms: ms, note: ctx.fixedTo ? `fixed in ${ctx.fixedTo.slice(0, 7)}` : ctx.needsHuman || (ctx.flaky ? 'flaky' : null) });
    await event(finalStatus === 'success' ? 'info' : finalStatus === 'failure' ? 'error' : 'warn', `run.${finalStatus}`, `Run #${r.id} finished: ${finalStatus} in ${fmtMin(ms)}`, { run_id: r.id, repo_id: repo.id });
    active.delete(r.id);
    dropLock();
  }
}

/* ---------------- scheduler ---------------- */
let ticking = false;
async function tick() {
  if (ticking) return;
  ticking = true;
  try {
    const repos = await all('select * from repos where enabled');
    for (const repo of repos) {
      const due = !repo.last_poll_at || Date.now() - new Date(repo.last_poll_at).getTime() >= repo.poll_min * 60000;
      if (due) await poll(repo).catch((e) => event('error', 'github.poll', `${repo.full_name}: ${e.message}`, { repo_id: repo.id }));
    }
    while (active.size < (Number(settings.slots) || 1)) {
      if (lockBusy()) {
        if (!lockWarned) { lockWarned = true; await event('warn', 'lock.legacy', 'Another runner holds run.lock; waiting'); }
        break;
      }
      lockWarned = false;
      const next = await one("select * from runs where status='queued' order by id limit 1");
      if (!next) break;
      execute(next).catch((e) => console.error('run crashed', e));
      await new Promise((res) => setTimeout(res, 300));
    }
  } catch (e) { console.error('tick', e.message); } finally { ticking = false; }
}

export async function startEngine() {
  await loadSettings();
  const stale = await all("update runs set status='error', error='server restarted during the run', finished_at=now() where status='running' returning id");
  if (stale.length) await event('warn', 'engine.recover', `Marked ${stale.length} unfinished run(s) as error after a restart`);
  await event('info', 'engine.start', `Engine started, work root ${settings.work_root}`);
  setInterval(tick, 5000);
  setInterval(async () => {
    await q('delete from log_lines where ts < now() - make_interval(days => $1)', [Number(settings.keep_days) || 90]).catch(() => {});
    await q("delete from machine_samples where ts < now() - interval '7 days'").catch(() => {});
  }, 6 * 3600_000);
  tick();
}
