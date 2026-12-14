import fs from 'node:fs';
import pg from 'pg';
import { bus } from './bus.js';

pg.types.setTypeParser(20, (v) => Number(v)); // bigint ids -> number

export const pool = new pg.Pool({
  host: process.env.PGHOST || '127.0.0.1',
  port: Number(process.env.PGPORT || 5455),
  user: process.env.PGUSER || 'cistudio',
  password: process.env.PGPASSWORD,
  database: process.env.PGDATABASE || 'cistudio',
  max: 10,
});

export const q = (text, params) => pool.query(text, params);
export const one = async (text, params) => (await pool.query(text, params)).rows[0] || null;
export const all = async (text, params) => (await pool.query(text, params)).rows;

export const DEFAULT_SETTINGS = {
  work_root: process.env.WORK_ROOT || 'D:\\local-ci',
  slots: 1,
  keep_days: 90,
  legacy_lock: true,
  protected_paths: ['live/', 'payment', 'broker', 'secrets', '.github/workflows/'],
  notify_on_failure: true,
};

export async function migrate() {
  await q(fs.readFileSync(new URL('./schema.sql', import.meta.url), 'utf8'));
  for (const [key, value] of Object.entries(DEFAULT_SETTINGS)) {
    await q('insert into settings(key, value) values ($1, $2) on conflict (key) do nothing', [key, JSON.stringify(value)]);
  }
}

export async function event(level, type, message, { run_id = null, repo_id = null, data = null } = {}) {
  const row = await one(
    'insert into events(level, type, message, run_id, repo_id, data) values ($1,$2,$3,$4,$5,$6) returning *',
    [level, type, message, run_id, repo_id, data ? JSON.stringify(data) : null],
  );
  bus.emit('push', { kind: 'event', row });
  return row;
}
