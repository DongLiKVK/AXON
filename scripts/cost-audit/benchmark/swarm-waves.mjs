// Swarm wave benchmark harness: registry, canonical manifests, temp repo
// materialization and anti-tamper task verification. Zero external deps.
import { execFileSync, spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, unlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { computeCanonicalSha256 } from '../audit.mjs';
import { WAVE_FIXED_A_ID, WAVE_FIXED_A_TITLE, FIXED_WAVE_A_TASKS, buildFixedWaveAFiles } from './swarm-wave-fixed-a.mjs';
import { WAVE_UNSEEN_1_ID, WAVE_UNSEEN_1_TITLE, UNSEEN_WAVE_1_TASKS, buildUnseenWave1Files } from './swarm-wave-unseen-1.mjs';
import { WAVE_UNSEEN_2_ID, WAVE_UNSEEN_2_TITLE, UNSEEN_WAVE_2_TASKS, buildUnseenWave2Files } from './swarm-wave-unseen-2.mjs';
import { WAVE_UNSEEN_3_ID, WAVE_UNSEEN_3_TITLE, UNSEEN_WAVE_3_TASKS, buildUnseenWave3Files } from './swarm-wave-unseen-3.mjs';

const WAVES = {
  [WAVE_FIXED_A_ID]: { waveId: WAVE_FIXED_A_ID, title: WAVE_FIXED_A_TITLE, tasks: FIXED_WAVE_A_TASKS, buildFiles: buildFixedWaveAFiles },
  [WAVE_UNSEEN_1_ID]: { waveId: WAVE_UNSEEN_1_ID, title: WAVE_UNSEEN_1_TITLE, tasks: UNSEEN_WAVE_1_TASKS, buildFiles: buildUnseenWave1Files },
  [WAVE_UNSEEN_2_ID]: { waveId: WAVE_UNSEEN_2_ID, title: WAVE_UNSEEN_2_TITLE, tasks: UNSEEN_WAVE_2_TASKS, buildFiles: buildUnseenWave2Files },
  [WAVE_UNSEEN_3_ID]: { waveId: WAVE_UNSEEN_3_ID, title: WAVE_UNSEEN_3_TITLE, tasks: UNSEEN_WAVE_3_TASKS, buildFiles: buildUnseenWave3Files },
};

/** Task fields that must never leak into a public manifest view. */
const PRIVATE_TASK_FIELDS = ['hiddenTests', 'hiddenVerifyCmd', 'applyReferenceFix'];
const SUMMARY_MAX = 800;

const sha256 = (text) => createHash('sha256').update(typeof text === 'string' ? text : String(text ?? ''), 'utf8').digest('hex');
const sha256Normalized = text => sha256(String(text).replace(/\r\n/g, '\n'));

/** Normalizes `buildFiles()`/`hiddenTests` output into a `{ relPath: content }` map. */
function toFileMap(input) {
  const map = {};
  if (Array.isArray(input)) {
    for (const entry of input) {
      if (!entry) continue;
      const rel = entry.path ?? entry.file ?? entry.rel ?? entry.name;
      if (typeof rel === 'string') map[rel] = typeof entry.content === 'string' ? entry.content : String(entry.content ?? '');
    }
  } else if (input && typeof input === 'object') {
    for (const [rel, value] of Object.entries(input)) map[rel] = typeof value === 'string' ? value : String(value?.content ?? '');
  }
  return map;
}

/** Tail-truncates arbitrary process output down to at most `max` characters. */
function sanitize(value, max = SUMMARY_MAX) {
  const text = String(value ?? '').replace(/\r\n?/g, '\n').replace(/[ \t]+$/gm, '').trim();
  return text.length <= max ? text : text.slice(text.length - max);
}

/** Splits a simple command string, preserving double/single quoted arguments. */
export function parseCommandString(cmd) {
  const tokens = [];
  let current = '';
  let quote = null;
  let pending = false;
  const text = String(cmd ?? '');
  for (let i = 0; i < text.length; i += 1) {
    const ch = text[i];
    if (quote) {
      if (ch === quote) quote = null;
      else if (ch === '\\' && quote === '"' && i + 1 < text.length) current += text[(i += 1)];
      else current += ch;
    } else if (ch === '"' || ch === "'") {
      quote = ch;
      pending = true;
    } else if (/\s/.test(ch)) {
      if (pending || current.length > 0) {
        tokens.push(current);
        current = '';
        pending = false;
      }
    } else {
      current += ch;
      pending = true;
    }
  }
  if (pending || current.length > 0) tokens.push(current);
  return tokens;
}

function runCommand(cmd, cwd, env, timeoutMs) {
  const tokens = parseCommandString(cmd);
  let bin = tokens[0];
  if (!bin) return { ok: false, status: null, output: 'missing verify command' };
  if (process.platform === 'win32' && ['node', 'python', 'python3'].includes(bin)) bin = `${bin}.exe`;
  const res = spawnSync(bin, tokens.slice(1), {
    cwd, encoding: 'utf8', timeout: timeoutMs, env, windowsHide: true, maxBuffer: 8 * 1024 * 1024,
  });
  const detail = res.error ? `${res.error.code ?? res.error.message}` : '';
  const output = [detail, res.stdout, res.stderr].filter(Boolean).join('\n');
  return { ok: !res.error && res.status === 0, status: res.status, output: sanitize(output) };
}

export function listWaveIds() {
  return Object.keys(WAVES);
}

export function getWaveSpec(waveId) {
  const spec = Object.prototype.hasOwnProperty.call(WAVES, waveId) ? WAVES[waveId] : null;
  if (!spec) throw new Error(`Unknown wave id: ${String(waveId)}`);
  return { ...spec };
}

export function computeWaveManifest(waveId) {
  const spec = getWaveSpec(waveId);
  const files = toFileMap(spec.buildFiles());
  const tasks = (spec.tasks ?? []).map((task) => {
    const view = {};
    for (const [key, value] of Object.entries(task ?? {})) {
      if (!PRIVATE_TASK_FIELDS.includes(key)) view[key] = value;
    }
    const publicTestFiles = [...(task?.publicTestFiles ?? [])];
    const publicTestHashes = {};
    for (const rel of publicTestFiles) publicTestHashes[rel] = sha256Normalized(files[rel] ?? '');
    return { ...view, publicTestFiles, publicTestHashes };
  });
  const body = { schemaVersion: 1, waveId: spec.waveId, title: spec.title, taskCount: tasks.length, tasks };
  return { ...body, manifestDigest: computeCanonicalSha256(body) };
}

export function materializeWaveRepo(waveId, baseDir = tmpdir()) {
  const spec = getWaveSpec(waveId);
  const files = toFileMap(spec.buildFiles());
  const repoDir = mkdtempSync(path.join(baseDir, `axon-swarm-${waveId}-`));
  try {
    for (const [rel, content] of Object.entries(files)) {
      const abs = path.join(repoDir, rel);
      mkdirSync(path.dirname(abs), { recursive: true });
      writeFileSync(abs, content, 'utf8');
    }
    const git = (...args) =>
      execFileSync('git', args, { cwd: repoDir, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }).trim();
    try {
      git('init', '-b', 'main');
    } catch {
      git('init');
      git('symbolic-ref', 'HEAD', 'refs/heads/main');
    }
    git('config', 'core.autocrlf', 'false');
    git('config', 'user.name', 'axon-swarm');
    git('config', 'user.email', 'axon-swarm@local.invalid');
    git('add', '.');
    git('-c', 'commit.gpgsign=false', 'commit', '-m', 'init');
    const baseHead = git('rev-parse', 'HEAD');
    const publicTestHashes = {};
    for (const task of spec.tasks ?? []) {
      for (const rel of task?.publicTestFiles ?? []) {
        const abs = path.join(repoDir, rel);
        publicTestHashes[rel] = sha256Normalized(existsSync(abs) ? readFileSync(abs, 'utf8') : files[rel] ?? '');
      }
    }
    return { waveId: spec.waveId, repoDir, baseHead, publicTestHashes };
  } catch (error) {
    cleanupWaveRepo(repoDir);
    throw error;
  }
}

export function cleanupWaveRepo(repoDir) {
  try {
    if (repoDir && existsSync(repoDir)) rmSync(repoDir, { recursive: true, force: true });
    return true;
  } catch {
    return false;
  }
}

export function verifyWaveTask(workdir, task, publicTestHashes, { timeoutMs = 30000 } = {}) {
  const env = { ...process.env, PYTHONDONTWRITEBYTECODE: '1' };

  for (const rel of task?.publicTestFiles ?? []) {
    const abs = path.join(workdir, rel);
    const expected = publicTestHashes?.[rel];
    const actual = existsSync(abs) ? sha256Normalized(readFileSync(abs, 'utf8')) : null;
    if (actual === null || typeof expected !== 'string' || actual !== expected) {
      return { ok: false, publicPassed: false, hiddenPassed: false, tampered: true, summary: `public test tampered: ${rel}` };
    }
  }

  const publicRun = runCommand(task?.publicVerifyCmd, workdir, env, timeoutMs);
  if (!publicRun.ok) {
    return {
      ok: false,
      publicPassed: false,
      hiddenPassed: false,
      tampered: false,
      summary: sanitize(`public tests failed (status ${publicRun.status}): ${publicRun.output}`),
    };
  }

  const injected = [];
  const createdDirs = [];
  const pycacheDirs = [];
  const preexistingPycache = new Set();
  let hiddenPassed = false;
  let hiddenSummary = 'hidden tests failed';

  try {
    for (const [rel, content] of Object.entries(toFileMap(task?.hiddenTests))) {
      const abs = path.join(workdir, rel);
      const dir = path.dirname(abs);
      const pycache = path.join(dir, '__pycache__');
      if (!pycacheDirs.includes(pycache)) {
        pycacheDirs.push(pycache);
        if (existsSync(pycache)) preexistingPycache.add(pycache);
      }
      if (!existsSync(dir)) {
        mkdirSync(dir, { recursive: true });
        createdDirs.push(dir);
      }
      writeFileSync(abs, content, 'utf8');
      injected.push(abs);
    }
    const hiddenRun = runCommand(task?.hiddenVerifyCmd, workdir, env, timeoutMs);
    hiddenPassed = hiddenRun.ok;
    if (!hiddenPassed) hiddenSummary = `hidden tests failed (status ${hiddenRun.status})`;
  } finally {
    for (const abs of injected.reverse()) {
      try {
        if (existsSync(abs)) unlinkSync(abs);
      } catch {
        /* best effort cleanup */
      }
    }
    for (const dir of createdDirs.reverse()) {
      try {
        rmSync(dir, { recursive: true, force: true });
      } catch {
        /* best effort cleanup */
      }
    }
    for (const dir of pycacheDirs) {
      try {
        if (!preexistingPycache.has(dir) && existsSync(dir)) rmSync(dir, { recursive: true, force: true });
      } catch {
        /* best effort cleanup */
      }
    }
  }

  return {
    ok: hiddenPassed,
    publicPassed: true,
    hiddenPassed,
    tampered: false,
    summary: sanitize(hiddenPassed ? 'public and hidden tests passed' : hiddenSummary),
  };
}
