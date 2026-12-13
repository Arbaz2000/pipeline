import { spawn, spawnSync } from 'node:child_process';
import { existsSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const rootDir = path.resolve(__dirname, '..');

function runSync(cmd, args, opts = {}) {
  const res = spawnSync(cmd, args, {
    cwd: rootDir,
    stdio: 'inherit',
    ...opts,
  });
  return res.status ?? 0;
}

console.log('[docker] Stopping containerized backend/frontend if running...');
runSync('docker', ['compose', 'stop', 'backend', 'frontend']);

console.log('[docker] Starting Redis and Kafka...');
const dockerStatus = runSync('docker', ['compose', 'up', '-d', 'redis', 'kafka']);
if (dockerStatus !== 0) {
  console.error('[docker] Failed to start Redis/Kafka. Is Docker Desktop running?');
  process.exit(dockerStatus);
}

for (const dir of ['backend', 'frontend']) {
  const fullDir = path.join(rootDir, dir);
  if (!existsSync(path.join(fullDir, 'node_modules'))) {
    console.log(`[${dir}] Installing dependencies...`);
    const status = runSync('npm', ['install'], { cwd: fullDir });
    if (status !== 0) {
      process.exit(status);
    }
  }
}

const children = [];

function startService(name, cwd) {
  const child = spawn('npm', ['run', 'dev'], {
    cwd: path.join(rootDir, cwd),
    stdio: ['ignore', 'pipe', 'pipe'],
    env: process.env,
  });

  const prefix = `[${name}] `;
  child.stdout.on('data', (chunk) => {
    for (const line of chunk.toString().split(/\r?\n/)) {
      if (line) process.stdout.write(`${prefix}${line}\n`);
    }
  });
  child.stderr.on('data', (chunk) => {
    for (const line of chunk.toString().split(/\r?\n/)) {
      if (line) process.stderr.write(`${prefix}${line}\n`);
    }
  });
  child.on('exit', (code) => {
    if (code !== null && code !== 0) {
      console.error(`${prefix}exited with code ${code}`);
    }
  });

  children.push(child);
  return child;
}

console.log('[dev] Starting backend (:4000) and frontend (:3000)...');
startService('backend', 'backend');
startService('frontend', 'frontend');

function shutdown() {
  for (const child of children) {
    if (!child.killed) {
      child.kill('SIGTERM');
    }
  }
  process.exit(0);
}

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
