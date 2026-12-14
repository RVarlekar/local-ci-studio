import { spawn } from 'node:child_process';

export function killTree(pid) {
  if (!pid) return;
  try { spawn('taskkill', ['/pid', String(pid), '/T', '/F'], { windowsHide: true }); } catch { /* already gone */ }
}

/**
 * Run a program, stream its lines, and resolve with {code, timedOut, out}.
 * Never rejects: callers decide what a non-zero exit means.
 */
export function run(cmd, args = [], opts = {}) {
  const { cwd, env, timeoutMs, onLine, input, verbatim, track, maxOut = 4_000_000 } = opts;
  return new Promise((resolve) => {
    let child;
    try {
      child = spawn(cmd, args, {
        cwd,
        env: { ...process.env, ...(env || {}) },
        windowsHide: true,
        windowsVerbatimArguments: !!verbatim,
      });
    } catch (e) {
      resolve({ code: -1, timedOut: false, out: String(e.message || e) });
      return;
    }
    track?.(child);
    let out = '';
    let timedOut = false;
    const bufs = { out: '', err: '' };
    const feed = (stream, chunk) => {
      const text = chunk.toString('utf8');
      if (out.length < maxOut) out += text;
      bufs[stream] += text;
      const parts = bufs[stream].split(/\r?\n/);
      bufs[stream] = parts.pop();
      for (const line of parts) onLine?.(line, stream);
    };
    child.stdout?.on('data', (c) => feed('out', c));
    child.stderr?.on('data', (c) => feed('err', c));
    const timer = timeoutMs ? setTimeout(() => { timedOut = true; killTree(child.pid); }, timeoutMs) : null;
    child.on('error', (e) => { out += `\n${e.message}`; });
    child.on('close', (code) => {
      if (timer) clearTimeout(timer);
      for (const s of ['out', 'err']) if (bufs[s]) onLine?.(bufs[s], s);
      resolve({ code: code ?? -1, timedOut, out });
    });
    if (input != null) { child.stdin.write(input); }
    child.stdin?.end();
  });
}

/** cmd.exe /c with the command line passed as is. */
export const cmdLine = (line, opts = {}) => run('cmd.exe', ['/d', '/s', '/c', `"${line}"`], { ...opts, verbatim: true });
