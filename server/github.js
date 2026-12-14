import { run } from './proc.js';

// Uses the gh CLI. The token comes from `gh auth token --user <account>`, so every
// repository can use its own GitHub account without changing the active gh login.
const tokens = new Map();

async function token(user) {
  if (tokens.has(user)) return tokens.get(user);
  const r = await run('gh', ['auth', 'token', '--user', user]);
  if (r.code !== 0 || !r.out.trim()) throw new Error(`gh has no token for account "${user}"`);
  tokens.set(user, r.out.trim());
  return r.out.trim();
}

export async function api(user, args) {
  const r = await run('gh', ['api', ...args], { env: { GH_TOKEN: await token(user) } });
  if (r.code !== 0) throw new Error(`gh api ${args.join(' ')} failed: ${r.out.trim().slice(-300)}`);
  const text = r.out.trim();
  return text ? JSON.parse(text) : null;
}

export const listOpenPrs = (user, repo) => api(user, [`repos/${repo}/pulls?state=open&per_page=100`]);

export async function latestStatus(user, repo, sha, context) {
  const list = await api(user, [`repos/${repo}/commits/${sha}/statuses?per_page=100`]);
  return (list || []).find((s) => s.context === context)?.state || null;
}

export const postStatus = (user, repo, sha, state, context, description) =>
  api(user, ['-X', 'POST', `repos/${repo}/statuses/${sha}`,
    '-f', `state=${state}`, '-f', `context=${context}`, '-f', `description=${String(description || '').slice(0, 138)}`]);
