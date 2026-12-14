import 'dotenv/config';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import express from 'express';
import { migrate } from './db.js';
import { api } from './api.js';
import { startEngine } from './engine.js';
import { startSampler } from './machine.js';

const here = path.dirname(fileURLToPath(import.meta.url));
const dist = path.join(here, '..', 'web', 'dist');
const port = Number(process.env.PORT || 8787);

await migrate();
await startEngine();
startSampler();

const app = express();
app.disable('x-powered-by');
app.use('/api', api);
if (fs.existsSync(dist)) {
  app.use(express.static(dist));
  app.get(/^(?!\/api).*/, (req, res) => res.sendFile(path.join(dist, 'index.html')));
}
// Only this machine can reach the dashboard.
app.listen(port, '127.0.0.1', () => console.log(`Local CI Studio on http://127.0.0.1:${port}`));
