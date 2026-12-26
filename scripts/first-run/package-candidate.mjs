#!/usr/bin/env node
import { spawnSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import {
  copyFileSync, cpSync, existsSync, lstatSync, mkdirSync, mkdtempSync, readdirSync, readFileSync,
  renameSync, rmSync, writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, dirname, extname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';

const self = fileURLToPath(import.meta.url);
const kind = 'local-release-candidate';
const manifestName = 'manifest.json';
const sumsName = 'SHA256SUMS.txt';
const hex = /^[a-f0-9]{64}$/i;
const text = value => typeof value === 'string' && value.trim().length > 0;
const object = value => value !== null && typeof value === 'object' && !Array.isArray(value);
const digest = data => createHash('sha256').update(data).digest('hex');
const json = data => JSON.stringify(data, null, 2) + '\n';
const compare = (a, b) => a.path < b.path ? -1 : a.path > b.path ? 1 : 0;
const sums = files => files.map(f => `${f.sha256}  ${f.path}\n`).join('');

function check(condition, message) {
  if (!condition) throw new Error(message);
}

function stat(path) {
  const info = lstatSync(path);
  check(!info.isSymbolicLink(), `Symbolic link not allowed: ${path}`);
  return info;
}

function regular(path) {
  const info = stat(path);
  check(info.isFile(), `Not a regular file: ${path}`);
  return info;
}

function readJson(path) {
  regular(path);
  return JSON.parse(readFileSync(path, 'utf8'));
}

function emptyDir(path) {
  mkdirSync(path, { recursive: true });
  check(stat(path).isDirectory() && !readdirSync(path).length, `Directory must be empty: ${path}`);
}

function tarArchiveExt(archive) {
  const lower = basename(archive).toLowerCase();
  if (lower.endsWith('.tar.gz')) return '.tar.gz';
  return extname(archive) || '.tar';
}

function withAsciiDir(fn) {
  const dir = mkdtempSync(join(tmpdir(), 'axon-tar-'));
  try {
    return fn(dir);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

function isAscii(value) {
  return /^[\x00-\x7f]*$/.test(value);
}

function run(command, args) {
  const result = spawnSync(command, args, { shell: false, encoding: 'utf8', maxBuffer: 32 * 1024 * 1024 });
  if (result.error) throw result.error;
  check(result.status === 0, `${command} failed (${result.status}): ${result.stderr.trim()}`);
  return result.stdout;
}

function safePath(path) {
  check(text(path) && !/[\\:\x00-\x1f]/.test(path) &&
    path.split('/').every(part => part && part !== '.' && part !== '..'), `Unsafe path: ${path}`);
}

function record(dir, path) {
  const full = join(dir, path);
  const sizeBytes = regular(full).size;
  return { path, sha256: digest(readFileSync(full)), sizeBytes };
}

function inventory(dir) {
  const files = [];
  function walk(prefix) {
    const root = join(dir, prefix);
    check(stat(root).isDirectory(), `Not a directory: ${root}`);
    for (const name of readdirSync(root)) {
      const path = prefix + name;
      safePath(path);
      if (stat(join(dir, path)).isDirectory()) walk(path + '/');
      else files.push(record(dir, path));
    }
  }
  walk('');
  return files.sort(compare);
}

function validateBuild(build) {
  check(object(build) && ['version', 'gitCommit', 'gitStatus'].every(key => text(build[key])) &&
    hex.test(build.cargoLockSha256) && typeof build.cargoLockSha256 === 'string' &&
    (build.gitShortCommit == null || text(build.gitShortCommit)), 'Invalid build metadata');
}

function versionOf(bin) {
  const size = regular(bin).size;
  const info = JSON.parse(run(bin, ['version', '--json']));
  validateBuild(info);
  check(info.schemaVersion === 1, 'Invalid version schemaVersion');
  check(info.binarySizeBytes === size, 'version binarySizeBytes mismatch');
  check(info.binarySha256 === digest(readFileSync(bin)), 'version binarySha256 mismatch');
  return info;
}

function summary(manifest) {
  const { version, gitCommit, gitShortCommit, gitStatus, cargoLockSha256 } = manifest.build;
  return { version, gitCommit, gitShortCommit: gitShortCommit ?? gitCommit.slice(0, 7), gitStatus,
    binarySha256: manifest.binary.sha256, cargoLockSha256, bundleDigestSha256: manifest.bundleDigestSha256 };
}

function validateManifest(m) {
  check(object(m) && m.schemaVersion === 1 && m.packageKind === kind && text(m.createdAt) &&
    Number.isFinite(Date.parse(m.createdAt)) && Array.isArray(m.limitations) && m.limitations.every(text) &&
    Array.isArray(m.files) && object(m.binary), 'Invalid manifest schema');
  validateBuild(m.build);
  check(m.build.schemaVersion === 1 && !['binaryPath', 'binarySha256', 'binarySizeBytes'].some(k => k in m.build),
    'Invalid manifest build');
  if (m.previousCandidate !== null) {
    const prev = m.previousCandidate;
    validateBuild(prev);
    check(text(prev.gitShortCommit) && hex.test(prev.binarySha256) && hex.test(prev.bundleDigestSha256),
      'Invalid previousCandidate');
  }
  const bin = m.binary;
  safePath(bin.relativePath);
  check(['bin/axon', 'bin/axon.exe'].includes(bin.relativePath), 'Invalid binary.relativePath');
  let last = '';
  for (const f of m.files) {
    check(object(f), 'Invalid manifest file');
    safePath(f.path);
    check(f.path > last && ![manifestName, sumsName].includes(f.path) && typeof f.sha256 === 'string' &&
      hex.test(f.sha256) && Number.isSafeInteger(f.sizeBytes) && f.sizeBytes >= 0, `Invalid file record: ${f.path}`);
    last = f.path;
  }
  check(m.files.some(f => f.path === bin.relativePath && f.sha256 === bin.sha256 && f.sizeBytes === bin.sizeBytes),
    'Manifest binary hash or size mismatch');
  check(digest(sums(m.files)) === m.bundleDigestSha256, 'bundleDigestSha256 mismatch');
}

export function packCandidate({ bin, out, archive, previousManifest }) {
  bin = resolve(bin);
  const outDir = resolve(out);
  const { binaryPath, binarySha256, binarySizeBytes, ...build } = versionOf(bin);
  let previousCandidate = null;
  if (previousManifest) {
    const prev = readJson(previousManifest);
    validateManifest(prev);
    previousCandidate = summary(prev);
  }
  emptyDir(outDir);
  mkdirSync(join(outDir, 'bin'));
  mkdirSync(join(outDir, 'scripts'));
  const relativePath = /\.exe$/i.test(bin) ? 'bin/axon.exe' : 'bin/axon';
  copyFileSync(bin, join(outDir, relativePath));
  copyFileSync(join(dirname(self), 'start.mjs'), join(outDir, 'scripts/start.mjs'));
  copyFileSync(self, join(outDir, 'scripts/package-candidate.mjs'));
  const warning = '切勿修改系统 PATH 或覆盖、修改已安装的二进制文件。\n';
  writeFileSync(
    join(outDir, 'QUICKSTART.zh-CN.md'),
    `# 快速开始\n\n仅使用可信来源的候选包。在包目录内按顺序执行以下 PowerShell 命令：\n\n\`\`\`powershell\nnode scripts/package-candidate.mjs verify --dir . --json\n.\\bin\\axon.exe version --json\nnode scripts/start.mjs --bin .\\bin\\axon.exe --manifest .\\manifest.json --work-dir "<临时用户目录>" --demo --json\n.\\bin\\axon.exe replay --db "<输出里的 db>" --run-id "<输出里的 runId>" --json\n\`\`\`\n\n${warning}`,
  );
  writeFileSync(join(outDir, 'ROLLBACK.zh-CN.md'), `# 回滚\n\n保留上一候选包。停止当前程序，切换指针后从旧包目录启动：\n\n\`node scripts/package-candidate.mjs switch --to "旧包目录" --pointer "指针文件路径"\`\n\n${warning}`);
  const files = inventory(outDir);
  const bundleDigestSha256 = digest(sums(files));
  const manifest = { schemaVersion: 1, packageKind: kind, createdAt: new Date().toISOString(), build,
    binary: { relativePath, sha256: binarySha256, sizeBytes: binarySizeBytes }, files,
    bundleDigestSha256, previousCandidate,
    limitations: ['Unsigned local candidate; hashes alone do not establish trust.', 'No installation or system PATH changes.'] };
  validateManifest(manifest);
  const manifestPath = join(outDir, manifestName);
  const sha256SumsPath = join(outDir, sumsName);
  writeFileSync(manifestPath, json(manifest));
  writeFileSync(sha256SumsPath, sums([...files, record(outDir, manifestName)].sort(compare)));
  let archiveSha256 = null;
  let archiveSha256File = null;
  archive = archive ? resolve(archive) : null;
  if (archive) {
    check(!archive.startsWith(join(outDir, '/')), 'Archive must be outside the bundle');
    mkdirSync(dirname(archive), { recursive: true });
    if (process.platform === 'win32' && (!isAscii(archive) || !isAscii(outDir))) {
      withAsciiDir(stage => {
        const srcStage = join(stage, 'src');
        const arcStage = join(stage, `bundle${tarArchiveExt(archive)}`);
        cpSync(outDir, srcStage, { recursive: true });
        run('tar', ['-a', '-cf', arcStage, '-C', srcStage, '.']);
        copyFileSync(arcStage, archive);
      });
    } else {
      run('tar', ['-a', '-cf', archive, '-C', outDir, '.']);
    }
    archiveSha256 = digest(readFileSync(archive));
    archiveSha256File = archive + '.sha256';
    writeFileSync(archiveSha256File, `${archiveSha256}  ${basename(archive)}\n`);
  }
  const { version, gitCommit, gitStatus } = build;
  return { ok: true, action: 'pack', outDir, archive, archiveSha256, archiveSha256File,
    manifestPath, sha256SumsPath, binarySha256, bundleDigestSha256, version, gitCommit, gitStatus, fileCount: files.length };
}

function verifyArchive(archive, expected) {
  regular(archive);
  const hashes = expected == null ? [] : [expected];
  const sidecar = archive + '.sha256';
  if (existsSync(sidecar)) {
    regular(sidecar);
    hashes.push(readFileSync(sidecar, 'utf8').trim().split(/\s+/)[0]);
  }
  check(hashes.length, 'Missing archive SHA-256: supply --expected-archive-sha256 or a .sha256 file');
  const actual = digest(readFileSync(archive));
  for (const hash of hashes) {
    check(typeof hash === 'string' && hex.test(hash) && hash.toLowerCase() === actual, 'Archive SHA-256 mismatch');
  }
}

export function verifyCandidate({ dir, archive, expectedArchiveSha256 }) {
  dir = resolve(dir);
  if (archive) verifyArchive(resolve(archive), expectedArchiveSha256);
  else check(expectedArchiveSha256 == null, '--expected-archive-sha256 requires --archive');
  const disk = inventory(dir);
  const m = readJson(join(dir, manifestName));
  validateManifest(m);
  const payload = disk.filter(f => f.path !== manifestName && f.path !== sumsName);
  check(payload.length === m.files.length, 'Missing or extra bundle files');
  for (const [i, actual] of payload.entries()) {
    const f = m.files[i];
    check(actual.path === f.path && actual.sizeBytes === f.sizeBytes && actual.sha256 === f.sha256,
      `File path, size or SHA-256 mismatch: ${f.path} / ${actual.path}`);
  }
  check(readFileSync(join(dir, sumsName), 'utf8') === sums(disk.filter(f => f.path !== sumsName)),
    'SHA256SUMS.txt incomplete or hash mismatch');
  const info = versionOf(join(dir, m.binary.relativePath));
  const expected = { ...summary(m), binarySizeBytes: m.binary.sizeBytes };
  const differences = ['version', 'gitCommit', 'gitStatus', 'cargoLockSha256', 'binarySha256', 'binarySizeBytes']
    .filter(k => info[k] !== expected[k]);
  const ambiguous = info.version === expected.version && differences.some(k => ['gitCommit', 'cargoLockSha256', 'binarySha256'].includes(k));
  check(!differences.length, `${ambiguous ? '同版本程序歧义: ' : ''}Version mismatch: ${differences.join(', ')}`);
  return { ok: true, action: 'verify', dir, ...summary(m), fileCount: payload.length, archiveVerified: Boolean(archive) };
}

export function unpackCandidate({ archive, dest, expectedArchiveSha256 }) {
  archive = resolve(archive);
  dest = resolve(dest);
  verifyArchive(archive, expectedArchiveSha256);
  const validateEntries = arcPath => {
    const entries = run('tar', ['-tf', arcPath]).replace(/\r?\n$/, '').split(/\r?\n/);
    for (const entry of entries) {
      if (entry === './' || entry === '.') continue;
      const path = entry.replace(/^(?:\.\/)+/, '');
      safePath(path.replace(/\/$/, ''));
    }
  };
  emptyDir(dest);
  if (process.platform === 'win32' && (!isAscii(archive) || !isAscii(dest))) {
    withAsciiDir(stage => {
      const arcStage = join(stage, `bundle${tarArchiveExt(archive)}`);
      const outStage = join(stage, 'out');
      copyFileSync(archive, arcStage);
      validateEntries(arcStage);
      mkdirSync(outStage, { recursive: true });
      run('tar', ['-xf', arcStage, '-C', outStage]);
      cpSync(outStage, dest, { recursive: true });
    });
  } else {
    validateEntries(archive);
    run('tar', ['-xf', archive, '-C', dest]);
  }
  const verified = verifyCandidate({ dir: dest });
  return { ...verified, action: 'unpack', archive, dest, archiveVerified: true };
}

function pointerEntry(dir) {
  const { ok, action, archiveVerified, fileCount, ...entry } = verifyCandidate({ dir });
  return entry;
}

export function switchCandidate({ to, pointer, from }) {
  const active = pointerEntry(to);
  pointer = resolve(pointer);
  const current = existsSync(pointer) ? readJson(pointer) : null;
  let previous = current?.active ?? null;
  if (from) {
    try {
      previous = pointerEntry(from);
    } catch (err) {
      previous = { dir: resolve(from), verified: false, error: err.message };
    }
  }
  mkdirSync(dirname(pointer), { recursive: true });
  const temp = `${pointer}.${randomUUID()}.tmp`;
  try {
    writeFileSync(temp, json({ schemaVersion: 1, active, previous }), { flag: 'wx' });
    renameSync(temp, pointer);
  } finally {
    rmSync(temp, { force: true });
  }
  return { ok: true, action: 'switch', pointer, active, previous };
}

export function renderResult(result, options = {}) {
  if (options === true || options.json) return JSON.stringify(result);
  if (!result.ok) return `${result.action}: ${result.error}`;
  return `${result.action} OK: ${result.outDir ?? result.dest ?? result.dir ?? result.pointer}\n${result.bundleDigestSha256 ?? result.active?.bundleDigestSha256 ?? result.version ?? ''}`;
}

const commands = {
  pack: [packCandidate, ['bin', 'out'], ['archive', 'previous-manifest']],
  verify: [verifyCandidate, ['dir'], ['archive', 'expected-archive-sha256']],
  unpack: [unpackCandidate, ['archive', 'dest'], ['expected-archive-sha256']],
  switch: [switchCandidate, ['to', 'pointer'], ['from']],
};

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const [action, ...args] = process.argv.slice(2);
  const asJson = process.argv.slice(2).includes('--json');
  let usage = true;
  try {
    check(Object.hasOwn(commands, action), 'Usage: package-candidate.mjs <pack|verify|unpack|switch> [options] [--json]');
    const [execute, required, optional] = commands[action];
    const options = { json: { type: 'boolean' } };
    for (const name of [...required, ...optional]) options[name] = { type: 'string' };
    const { values } = parseArgs({ args, options });
    for (const name of required) check(text(values[name]), `Missing --${name}`);
    check(action !== 'verify' || values['expected-archive-sha256'] == null || values.archive, '--expected-archive-sha256 requires --archive');
    const input = Object.fromEntries(Object.entries(values).map(([key, value]) =>
      [key.replace(/-([a-z])/g, (_, letter) => letter.toUpperCase()), value]));
    usage = false;
    console.log(renderResult(execute(input), asJson));
  } catch (error) {
    process.exitCode = usage ? 2 : 1;
    const result = { ok: false, action: action ?? 'usage', error: error.message };
    if (asJson) console.log(renderResult(result, true));
    else console.error(renderResult(result));
  }
}
