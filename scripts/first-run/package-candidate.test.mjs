import test from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import {
  packCandidate, verifyCandidate, unpackCandidate, switchCandidate, renderResult,
} from './package-candidate.mjs';

const executable = process.platform === 'win32' ? 'axon.exe' : 'axon';

function resolveAxonBin() {
  const repo = fileURLToPath(new URL('../../', import.meta.url));
  for (const candidate of [
    process.env.AXON_TEST_BIN,
    process.env.CARGO_TARGET_DIR && path.join(process.env.CARGO_TARGET_DIR, 'debug', executable),
    process.env.CARGO_TARGET_DIR && path.join(process.env.CARGO_TARGET_DIR, 'release', executable),
    path.join(repo, 'target', 'release', executable),
    path.join(repo, 'target', 'debug', executable),
  ]) {
    if (candidate && fs.statSync(candidate, { throwIfNoEntry: false })?.isFile()) {
      return path.resolve(candidate);
    }
  }
  return null;
}

function withTempDir(run) {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'axon-candidate-'));
  try {
    run(root);
  } finally {
    fs.rmSync(root, { recursive: true, force: true });
  }
}

function sha256(file) {
  return createHash('sha256').update(fs.readFileSync(file)).digest('hex');
}

function tarEntry(name) {
  const header = Buffer.alloc(512);
  const octal = (offset, width, value) => {
    header.write(value.toString(8).padStart(width - 1, '0') + '\0', offset, 'ascii');
  };
  header.write(name, 0, 'ascii');
  octal(100, 8, 0o644);
  octal(108, 8, 0);
  octal(116, 8, 0);
  octal(124, 12, 1);
  octal(136, 12, 0);
  header.fill(0x20, 148, 156);
  header.write('0', 156, 'ascii');
  header.write('ustar\x0000', 257, 'ascii');
  octal(329, 8, 0);
  octal(337, 8, 0);
  octal(148, 7, header.reduce((sum, byte) => sum + byte, 0));
  const payload = Buffer.alloc(512);
  payload[0] = 0x41;
  return Buffer.concat([header, payload]);
}

function writeTar(root, names, sidecar = true) {
  const archive = path.join(root, 'candidate.tar');
  fs.writeFileSync(archive, Buffer.concat([...names.map(tarEntry), Buffer.alloc(1024)]));
  if (sidecar) {
    fs.writeFileSync(`${archive}.sha256`, `${sha256(archive)}  candidate.tar\n`);
  }
  return archive;
}

function assertRejectedBeforeExtraction(root, archive) {
  const dest = path.join(root, 'dest');
  fs.mkdirSync(dest);
  assert.throws(() => unpackCandidate({ archive, dest }), Error);
  assert.deepEqual(fs.readdirSync(dest), []);
  assert.equal(fs.existsSync(path.join(root, 'escape.txt')), false);
}

test('unpackCandidate rejects traversal before extracting even the first safe entry', () => {
  withTempDir((root) => {
    const names = ['marker.txt', '../escape.txt'];
    const archive = writeTar(root, names);
    const listing = execFileSync('tar', ['-tf', archive], { encoding: 'utf8' });
    assert.deepEqual(listing.trim().split(/\r?\n/), names);
    assertRejectedBeforeExtraction(root, archive);
  });
});

function flipByte(file, offset = 0) {
  const fd = fs.openSync(file, 'r+');
  try {
    const byte = Buffer.alloc(1);
    assert.equal(fs.readSync(fd, byte, 0, 1, offset), 1);
    byte[0] ^= 1;
    assert.equal(fs.writeSync(fd, byte, 0, 1, offset), 1);
  } finally {
    fs.closeSync(fd);
  }
}

test('unpackCandidate rejects a one-byte archive change before extraction', () => {
  withTempDir((root) => {
    const archive = writeTar(root, ['marker.txt']);
    flipByte(archive, 512); // Change only the payload, keeping the tar header valid.
    assertRejectedBeforeExtraction(root, archive);
  });
});

test('unpackCandidate requires a sidecar when no expected hash is given', () => {
  withTempDir((root) => {
    assertRejectedBeforeExtraction(root, writeTar(root, ['marker.txt'], false));
  });
});

test('verifyCandidate rejects a missing or malformed manifest and missing SHA256SUMS.txt', () => {
  withTempDir((dir) => {
    const manifest = path.join(dir, 'manifest.json');
    const sums = path.join(dir, 'SHA256SUMS.txt');
    fs.writeFileSync(sums, '');
    assert.throws(() => verifyCandidate({ dir }), Error);
    fs.writeFileSync(manifest, '{');
    fs.writeFileSync(sums, `${sha256(manifest)}  manifest.json\n`);
    assert.throws(() => verifyCandidate({ dir }), Error);
    fs.writeFileSync(manifest, JSON.stringify({ schemaVersion: 1 }));
    fs.unlinkSync(sums);
    assert.throws(() => verifyCandidate({ dir }), Error);
  });
});

function assertSwitchRefused(to, pointer) {
  const before = fs.readFileSync(pointer);
  assert.throws(() => switchCandidate({ to, pointer }), Error);
  assert.deepEqual(fs.readFileSync(pointer), before);
}

test('switchCandidate leaves existing pointer bytes intact on a corrupt target', () => {
  withTempDir((root) => {
    const pointer = path.join(root, 'pointer.json');
    const to = path.join(root, 'broken');
    fs.mkdirSync(to);
    fs.writeFileSync(path.join(to, 'manifest.json'), '{');
    fs.writeFileSync(pointer, '{ "schemaVersion": 1, "active": "old", "previous": null }\r\n');
    assertSwitchRefused(to, pointer);
  });
});

test('real axon: pack, unpack, verify and switch under Unicode paths with spaces', (t) => {
  const bin = resolveAxonBin();
  if (bin === null) return t.skip('axon binary not built');
  withTempDir((root) => {
    const base = path.join(root, '中文 打包 测试');
    fs.mkdirSync(base);
    const out = path.join(base, '候选 包');
    const archive = path.join(base, '候选 包.zip');
    const packed = packCandidate({ bin, out, archive });
    assert.equal(packed.ok, true);
    assert.equal(packed.action, 'pack');
    const expectedArchiveSha256 = sha256(archive);
    assert.equal(packed.archiveSha256, expectedArchiveSha256);
    assert.equal(fs.readFileSync(`${archive}.sha256`, 'utf8').trim().split(/\s+/)[0], expectedArchiveSha256);
    const manifestText = fs.readFileSync(path.join(out, 'manifest.json'), 'utf8');
    assert.doesNotMatch(manifestText, /binaryPath|\b[a-z]:[\\/]/i);
    const { build } = JSON.parse(manifestText);
    for (const key of ['binaryPath', 'binarySha256', 'binarySizeBytes']) {
      assert.equal(Object.hasOwn(build, key), false);
    }
    const binary = path.join('bin', executable);
    for (const file of [binary, 'QUICKSTART.zh-CN.md', 'ROLLBACK.zh-CN.md',
      'scripts/start.mjs', 'scripts/package-candidate.mjs', 'SHA256SUMS.txt']) {
      assert.ok(fs.statSync(path.join(out, file)).isFile(), file);
    }
    const dir = path.join(base, '解压 一');
    const second = path.join(base, '解压 二');
    unpackCandidate({ archive, dest: dir, expectedArchiveSha256 });
    unpackCandidate({ archive, dest: second });
    verifyCandidate({ dir });
    verifyCandidate({ dir, archive, expectedArchiveSha256 });
    const sums = path.join(dir, 'SHA256SUMS.txt');
    const originalSums = fs.readFileSync(sums);
    assert.match(originalSums.toString(), /manifest\.json/);
    fs.unlinkSync(sums);
    assert.throws(() => verifyCandidate({ dir }), Error);
    fs.writeFileSync(sums, originalSums);
    for (const file of ['QUICKSTART.zh-CN.md', binary]) {
      const target = path.join(dir, file);
      flipByte(target);
      assert.throws(() => verifyCandidate({ dir }), Error, file);
      flipByte(target);
      verifyCandidate({ dir });
    }
    const extra = path.join(dir, 'unexpected.txt');
    fs.writeFileSync(extra, 'unexpected');
    assert.throws(() => verifyCandidate({ dir }), Error);
    fs.unlinkSync(extra);

    const pointer = path.join(base, '当前 版本.json');
    switchCandidate({ to: dir, pointer });
    const firstBytes = fs.readFileSync(pointer);
    const first = JSON.parse(firstBytes.toString());
    assert.equal(first.schemaVersion, 1);
    assert.ok(JSON.stringify(first.active).includes(path.basename(dir)));
    // A hard link retains the old bytes only if the pointer is replaced, not overwritten.
    const snapshot = path.join(base, 'snapshot.json');
    fs.linkSync(pointer, snapshot);
    switchCandidate({ to: second, pointer, from: dir });
    assert.deepEqual(fs.readFileSync(snapshot), firstBytes);
    const next = JSON.parse(fs.readFileSync(pointer, 'utf8'));
    assert.equal(next.schemaVersion, 1);
    assert.ok(JSON.stringify(next.active).includes(path.basename(second)));
    assert.deepEqual(next.previous, first.active);
    flipByte(path.join(dir, 'QUICKSTART.zh-CN.md'));
    assertSwitchRefused(dir, pointer);
  });
});

test('renderResult emits JSON only when requested', () => {
  const result = { ok: true, action: 'pack', outDir: 'bundle', archive: 'bundle.zip', version: '1.0.0' };
  for (const options of [true, { json: true }]) {
    assert.deepEqual(JSON.parse(renderResult(result, options)), result);
  }
  for (const options of [false, { json: false }, {}]) {
    const text = renderResult(result, options);
    assert.equal(typeof text, 'string');
    assert.ok(text.trim());
    assert.throws(() => JSON.parse(text), SyntaxError);
  }
});
