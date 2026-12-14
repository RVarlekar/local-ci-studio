import { createContext, useContext, useEffect, useRef, useState, useCallback } from 'react';
import { T, STAGES } from './data.js';
import { EXTRA } from './i18n-extra.js';

/* ---------- app context: language, theme, live feed ---------- */
export const Ctx = createContext(null);
export const useApp = () => useContext(Ctx);

export function useAppState() {
  const [lang, setLang] = useState(() => localStorage.getItem('lang') || 'en');
  const [dark, setDark] = useState(() => (localStorage.getItem('theme') ? localStorage.getItem('theme') === 'dark' : matchMedia('(prefers-color-scheme: dark)').matches));
  const [tick, setTick] = useState(0);
  const [toastMsg, setToast] = useState(null);
  const [live, setLive] = useState(false);
  const listeners = useRef(new Set());
  useEffect(() => { localStorage.setItem('lang', lang); document.documentElement.lang = lang; }, [lang]);
  useEffect(() => { localStorage.setItem('theme', dark ? 'dark' : 'light'); document.documentElement.dataset.theme = dark ? 'dark' : 'light'; }, [dark]);
  useEffect(() => {
    const es = new EventSource('/api/stream');
    let pending = false;
    es.onopen = () => setLive(true);
    es.onerror = () => setLive(false);
    es.onmessage = (m) => {
      let msg; try { msg = JSON.parse(m.data); } catch { return; }
      listeners.current.forEach((fn) => fn(msg));
      if (msg.kind === 'logs' || msg.kind === 'machine') return; // too chatty for a full refresh
      if (!pending) { pending = true; setTimeout(() => { pending = false; setTick((x) => x + 1); }, 700); }
    };
    return () => es.close();
  }, []);
  const t = useCallback((k) => EXTRA[lang]?.[k] ?? T[lang]?.[k] ?? EXTRA.en[k] ?? T.en[k] ?? k, [lang]);
  const L = useCallback((o) => (o ? o[lang] ?? o.en : ''), [lang]);
  const toast = useCallback((k, extra = '') => { setToast((EXTRA[lang]?.[k] ?? T[lang]?.[k] ?? k) + extra); setTimeout(() => setToast(null), 3600); }, [lang]);
  const subscribe = useCallback((fn) => { listeners.current.add(fn); return () => listeners.current.delete(fn); }, []);
  return { lang, setLang, dark, setDark, tick, t, L, toast, toastMsg, subscribe, live };
}

/* ---------- data ---------- */
export async function api(url, opts = {}) {
  const r = await fetch(`/api${url}`, { headers: { 'Content-Type': 'application/json' }, ...opts, body: opts.body ? JSON.stringify(opts.body) : undefined });
  const j = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(j.error || `HTTP ${r.status}`);
  return j;
}

/** Fetch on mount, on dependency change and whenever the live feed reports a change. */
export function useApi(url, deps = [], { live = true } = {}) {
  const { tick } = useApp();
  const [data, setData] = useState(null);
  const [error, setError] = useState(null);
  useEffect(() => {
    if (!url) return undefined;
    let ok = true;
    api(url).then((d) => { if (ok) { setData(d); setError(null); } }).catch((e) => ok && setError(e.message));
    return () => { ok = false; };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [url, live ? tick : 0, ...deps]);
  return [data, error, setData];
}

export function useSubscribe(fn, deps = []) {
  const { subscribe } = useApp();
  // eslint-disable-next-line react-hooks/exhaustive-deps
  useEffect(() => subscribe(fn), deps);
}

/* ---------- formatting ---------- */
export const fmtDur = (ms) => { if (ms == null) return '—'; const s = Math.round(ms / 1000); return `${Math.floor(s / 60)}:${String(s % 60).padStart(2, '0')}`; };
export const stepMs = (s) => (s.started_at ? (s.finished_at ? new Date(s.finished_at) : new Date()) - new Date(s.started_at) : 0);
export function ago(ts, lang) {
  if (!ts) return '—';
  const s = Math.max(0, (Date.now() - new Date(ts).getTime()) / 1000);
  const hi = lang === 'hi';
  if (s < 60) return hi ? 'अभी' : 'now';
  if (s < 3600) return `${Math.floor(s / 60)} min`;
  if (s < 86400) return `${Math.floor(s / 3600)} h`;
  return `${Math.floor(s / 86400)} ${hi ? 'दिन' : 'd'}`;
}
export const short = (sha) => (sha || '').slice(0, 7);

export const VNAME = { PASS: 'PASS', 'PASS-with-minors': 'PASS-with-minors', FAIL: 'FAIL', 'NEEDS-HUMAN': 'NEEDS-HUMAN' };
const VCLS = { PASS: 'PASS', 'PASS-with-minors': 'MINORS', FAIL: 'FAIL', 'NEEDS-HUMAN': 'HUMAN' };
export const Badge = ({ s }) => <span className={`badge s-${s || 'pending'}`}>{s || 'pending'}</span>;
export const VBadge = ({ v }) => (v ? <span className={`badge v-${VCLS[v] || 'HUMAN'}`}>{v}</span> : <span className="badge s-pending">—</span>);

/* ---------- step names ---------- */
const MORE = {
  classify: { en: 'Classify failure', hi: 'गलती पहचानें', cmd: 'claude -p (haiku)' },
  rerun: { en: 'Re-run failed', hi: 'Fail tests फिर', cmd: 'check script again' },
  reinstall: { en: 'Fresh install', hi: 'नया install', cmd: 'npm ci + build + tests' },
  fix: { en: 'Fix agent', hi: 'Fix agent', cmd: 'claude -p (fixer) + tests' },
  push: { en: 'Push fix', hi: 'Fix push', cmd: 'git push origin HEAD:<branch>' },
  error: { en: 'Error', hi: 'Error', cmd: '' },
};
export const stageOf = (key) => STAGES.find((s) => s.k === key) || MORE[key] || { en: key, hi: key, cmd: '' };

export const Icon = ({ id, className = 'ico' }) => <svg className={className}><use href={`#${id}`} /></svg>;

export function Empty({ children }) { return <p className="muted small" style={{ margin: 0 }}>{children}</p>; }

/** Logs view that appends live lines for one run. */
export function useRunLogs(runId, step) {
  const [lines, setLines] = useState([]);
  useEffect(() => {
    setLines([]);
    if (!runId) return;
    let ok = true;
    api(`/runs/${runId}/logs?limit=3000${step ? `&step=${step}` : ''}`).then((r) => ok && setLines(r));
    return () => { ok = false; };
  }, [runId, step]);
  useSubscribe((msg) => {
    if (msg.kind !== 'logs' || !runId) return;
    const add = msg.lines.filter((l) => l.run_id === Number(runId) && (!step || l.step_key === step));
    if (add.length) setLines((x) => [...x, ...add.map((l, i) => ({ ...l, id: `n${Date.now()}${i}`, ts: new Date().toISOString() }))].slice(-5000));
  }, [runId, step]);
  return lines;
}

export function LogView({ lines, height = 300 }) {
  const ref = useRef(null);
  useEffect(() => { if (ref.current) ref.current.scrollTop = ref.current.scrollHeight; }, [lines]);
  return (
    <div className="log" ref={ref} style={{ height }}>
      {lines.length === 0 && <div className="ts">no log lines yet</div>}
      {lines.map((l) => {
        const cls = l.stream === 'err' ? 'er' : l.stream === 'cmd' ? 'st' : /passed|✓|success/i.test(l.line) ? 'ok' : /fail|error/i.test(l.line) ? 'er' : l.step_key === 'a2a' || l.step_key === 'fix' || l.step_key === 'classify' ? 'ai' : '';
        return <div key={l.id}><span className="ts">{new Date(l.ts).toTimeString().slice(0, 8)}</span> <span className="ts">[{l.step_key}]</span> <span className={cls}>{l.line}</span></div>;
      })}
    </div>
  );
}
