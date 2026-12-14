import crypto from 'node:crypto';
import { run } from './proc.js';

// Claude CLI agents. The prompt goes in on stdin, so long diffs never hit the command-line limit.
const CLAUDE = process.env.CLAUDE_BIN || 'claude';

async function claude({ cwd, model, prompt, tools, extra = [], timeoutMs = 15 * 60_000, onLine, track }) {
  const args = ['-p', '--model', model, '--output-format', 'json', '--allowedTools', tools, ...extra];
  const r = await run(CLAUDE, args, { cwd, input: prompt, timeoutMs, track });
  let text = r.out;
  try { const j = JSON.parse(r.out.trim().split(/\r?\n/).pop()); text = j.result ?? text; } catch { /* plain text */ }
  for (const l of String(text).split(/\r?\n/)) if (l.trim()) onLine?.(l);
  return { code: r.code, timedOut: r.timedOut, text: String(text) };
}

function pickJson(text) {
  const m = String(text).match(/\{[\s\S]*\}/);
  if (!m) return null;
  try { return JSON.parse(m[0]); } catch { return null; }
}

const VERDICTS = ['PASS', 'PASS-with-minors', 'FAIL', 'NEEDS-HUMAN'];

export async function review({ cwd, model, diff, testsSummary, onLine, track }) {
  const prompt = `You are the A2A reviewer. A different agent (the builder) wrote the change below.
Review only. Never edit files, never run git, never push. You may read files in this folder to understand the change.
Test result on this commit: ${testsSummary}
Use NEEDS-HUMAN when the change alters money, payments, live trading, security or deletion rules, even if it looks right.
Reply with ONLY this JSON, nothing else:
{"verdict":"PASS|PASS-with-minors|FAIL|NEEDS-HUMAN","summary":"one or two sentences","findings":[{"severity":"high|med|low","file":"path","line":0,"title":"short"}]}

DIFF:
${diff}`;
  const t0 = Date.now();
  const r = await claude({ cwd, model, prompt, tools: 'Read,Grep,Glob', extra: ['--disallowedTools', 'Edit,Write,Bash,NotebookEdit'], onLine, track });
  const j = pickJson(r.text) || {};
  const verdict = VERDICTS.includes(j.verdict) ? j.verdict : 'NEEDS-HUMAN';
  const summary = j.summary || (r.code ? `Reviewer exited with code ${r.code}.` : 'Reviewer gave no readable verdict.');
  const findings = Array.isArray(j.findings) ? j.findings.slice(0, 30) : [];
  const signature = crypto.createHash('sha256').update(`${verdict}|${summary}|${model}|${diff.length}`).digest('hex').slice(0, 16);
  return { verdict, summary, findings, raw: j, signature, duration_ms: Date.now() - t0 };
}

const ENV_PATTERNS = /(ModuleNotFoundError|Cannot find module|No module named|ENOENT|EPERM|ECONNRESET|npm ERR!|pip install|DLL load failed)/i;

export async function classify({ cwd, model = 'haiku', tail, onLine, track }) {
  if (ENV_PATTERNS.test(tail)) return { kind: 'env', confidence: 0.9, reason: 'install or environment error in the log' };
  const prompt = `Classify this failing test output. Reply with ONLY JSON:
{"kind":"flaky|env|bug","confidence":0.0,"reason":"short"}
flaky = timing, network or order dependent; env = missing package, stale cache, path or permission; bug = the code is wrong.

${tail}`;
  const r = await claude({ cwd, model, prompt, tools: 'Read,Grep,Glob', extra: ['--disallowedTools', 'Edit,Write,Bash'], timeoutMs: 5 * 60_000, onLine, track });
  const j = pickJson(r.text) || {};
  return { kind: ['flaky', 'env', 'bug'].includes(j.kind) ? j.kind : 'bug', confidence: Number(j.confidence) || 0.5, reason: j.reason || '' };
}

export async function fix({ cwd, model, tail, protectedPaths, onLine, track }) {
  const prompt = `Tests fail on this pull request. Fix the code so the failing tests pass and all other tests stay green.
Rules you must follow:
- Never delete, skip, xfail or loosen a test. Never change what a test asserts.
- Make the smallest change that fixes the cause.
- Do not touch these paths: ${protectedPaths.join(', ') || 'none'}.
- Do not run git, do not commit, do not push. Only edit files.
Failing output:
${tail}`;
  return claude({ cwd, model, prompt, tools: 'Read,Edit,Write,Grep,Glob', extra: ['--permission-mode', 'acceptEdits', '--disallowedTools', 'Bash'], timeoutMs: 20 * 60_000, onLine, track });
}
