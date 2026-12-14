import os from 'node:os';
import fs from 'node:fs';
import { q } from './db.js';
import { bus } from './bus.js';
import { activeRuns, getSettings } from './engine.js';

let prev = os.cpus().map((c) => c.times);
let latest = null;

function cpuPercent() {
  const now = os.cpus().map((c) => c.times);
  let idle = 0, total = 0;
  now.forEach((t, i) => {
    const p = prev[i] || t;
    const d = (k) => t[k] - p[k];
    const tot = d('user') + d('nice') + d('sys') + d('idle') + d('irq');
    idle += d('idle'); total += tot;
  });
  prev = now;
  return total ? Math.round((1 - idle / total) * 1000) / 10 : 0;
}

function diskFreeGb(root) {
  try {
    const s = fs.statfsSync(root.slice(0, 3));
    return Math.round((s.bavail * s.bsize) / 1e9);
  } catch { return null; }
}

export function machineInfo() {
  const c = os.cpus();
  return { cpu_model: c[0]?.model?.trim(), threads: c.length, mem_total_gb: Math.round(os.totalmem() / 1e9), host: os.hostname(), latest };
}

export function startSampler() {
  const sample = async () => {
    const s = getSettings();
    latest = {
      ts: new Date(),
      cpu: cpuPercent(),
      mem_used_gb: Math.round((os.totalmem() - os.freemem()) / 1e8) / 10,
      mem_total_gb: Math.round(os.totalmem() / 1e8) / 10,
      disk_free_gb: diskFreeGb(s.work_root || 'D:\\'),
      active_runs: activeRuns().length,
    };
    await q('insert into machine_samples(ts, cpu, mem_used_gb, mem_total_gb, disk_free_gb, active_runs) values ($1,$2,$3,$4,$5,$6)',
      [latest.ts, latest.cpu, latest.mem_used_gb, latest.mem_total_gb, latest.disk_free_gb, latest.active_runs]).catch(() => {});
    bus.emit('push', { kind: 'machine', row: latest });
  };
  setTimeout(sample, 1000);
  setInterval(sample, 15000);
}
