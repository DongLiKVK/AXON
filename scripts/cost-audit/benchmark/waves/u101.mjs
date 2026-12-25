import fs from 'node:fs';
import path from 'node:path';

const CLI = `type Ev = { key: string; nowSec: number; cost?: number };
if ((process.argv[1] ?? '').endsWith('token_bucket.ts')) {
  const inp = JSON.parse(readFileSync(0, 'utf8')) as { capacity: number; tokensPerSec: number; events: Ev[] };
  const buckets = new Map<string, TokenBucket>();
  const decisions = inp.events.map((e) => {
    const b = buckets.get(e.key) ?? new TokenBucket(inp.capacity, inp.tokensPerSec);
    buckets.set(e.key, b);
    return { key: e.key, nowSec: e.nowSec, allowed: b.allow(e.nowSec, e.cost ?? 1) };
  });
  console.log(JSON.stringify({ decisions }));
}`;

const buggyTs = `import { readFileSync } from 'node:fs';

export class TokenBucket {
  capacity: number; tokensPerSec: number; tokens: number; lastRefillSec: number;
  constructor(capacity: number, tokensPerSec: number, startSec = 0) {
    this.capacity = capacity; this.tokensPerSec = tokensPerSec;
    this.tokens = capacity; this.lastRefillSec = startSec;
  }
  allow(nowSec: number, cost = 1): boolean {
    this.tokens += (nowSec - this.lastRefillSec) * this.tokensPerSec;
    this.lastRefillSec = nowSec;
    if (this.tokens >= cost) { this.tokens -= cost; return true; }
    return false;
  }
  available(): number { return this.tokens; }
}

${CLI}
`;

const fixedTs = `import { readFileSync } from 'node:fs';

export class TokenBucket {
  capacity: number; tokensPerSec: number; millitokens: number; lastRefillSec: number;
  constructor(capacity: number, tokensPerSec: number, startSec = 0) {
    this.capacity = capacity; this.tokensPerSec = tokensPerSec;
    this.millitokens = Math.round(capacity * 1000); this.lastRefillSec = startSec;
  }
  allow(nowSec: number, cost = 1): boolean {
    if (nowSec >= this.lastRefillSec) {
      const added = Math.round((nowSec - this.lastRefillSec) * this.tokensPerSec * 1000);
      this.millitokens = Math.min(this.capacity * 1000, this.millitokens + added);
      this.lastRefillSec = nowSec;
    }
    if (this.millitokens >= cost * 1000) { this.millitokens -= cost * 1000; return true; }
    return false;
  }
  available(): number { return this.millitokens / 1000; }
}

${CLI}
`;

const publicTestTs = `import { test } from 'node:test';
import assert from 'node:assert/strict';
import { TokenBucket } from '../ts/token_bucket.ts';

test('starts full and consumes cost', () => {
  const b = new TokenBucket(2, 1, 0);
  assert.equal(b.available(), 2);
  assert.deepEqual([b.allow(0, 2), b.allow(0, 1)], [true, false]);
});
test('many small refills still add up to a whole token', () => {
  const b = new TokenBucket(1, 0.1, 0);
  b.allow(0, 1);
  let ok = false;
  for (let i = 1; i <= 10; i += 1) ok = b.allow(i, 1);
  assert.equal(ok, true);
});
test('burst after a long idle period is capped at capacity', () => {
  const b = new TokenBucket(3, 10, 0);
  b.allow(0, 3);
  assert.deepEqual([b.allow(100, 1), b.available()], [true, 2]);
});
test('a backwards clock jump does not lose tokens', () => {
  const b = new TokenBucket(2, 1, 100);
  b.allow(100, 2);
  assert.deepEqual([b.allow(90, 1), b.available(), b.allow(100, 2)], [false, 0, false]);
});
`;

const hiddenTestTs = `import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { TokenBucket } from '../ts/token_bucket.ts';

test('fractional refills accumulate exactly', () => {
  const b = new TokenBucket(1, 0.1, 0);
  b.allow(0, 1);
  for (let i = 1; i <= 9; i += 1) assert.equal(b.allow(i, 1), false);
  assert.equal(b.available(), 0.9);
  assert.equal(b.allow(10, 1), true);
  assert.equal(b.available(), 0);
});
test('clock rollback keeps tokens and the later timestamp', () => {
  const b = new TokenBucket(2, 1, 50);
  assert.equal(b.allow(50, 2), true);
  assert.equal(b.allow(10, 1), false);
  assert.equal(b.available(), 0);
  assert.equal(b.allow(51, 1), true);
  assert.equal(b.allow(50, 1), false);
  assert.equal(b.allow(52, 1), true);
});
test('idle refill clamps to capacity', () => {
  const b = new TokenBucket(3, 10, 0);
  b.allow(0, 3);
  assert.deepEqual([b.allow(100, 1), b.available()], [true, 2]);
  assert.deepEqual([b.allow(100, 1), b.allow(100, 1), b.allow(100, 1)], [true, true, false]);
});
test('cli keeps one bucket per key', () => {
  const script = fileURLToPath(new URL('../ts/token_bucket.ts', import.meta.url));
  const events = [
    { key: 'a', nowSec: 0, cost: 2 }, { key: 'b', nowSec: 0, cost: 2 },
    { key: 'a', nowSec: 1 }, { key: 'a', nowSec: 1 }, { key: 'b', nowSec: 5 },
  ];
  const res = spawnSync(process.execPath, [script], {
    input: JSON.stringify({ capacity: 2, tokensPerSec: 1, events }), encoding: 'utf8',
  });
  assert.equal(res.status, 0, res.stderr);
  const allowed = JSON.parse(res.stdout).decisions.map((d: { allowed: boolean }) => d.allowed);
  assert.deepEqual(allowed, [true, true, true, false, true]);
});
`;

const LOW_HINT_PROMPT = `The token bucket rate limiter in ts/token_bucket.ts misbehaves under realistic traffic.
Symptoms: after many tiny refill steps (for example 0.1s apart) it denies a request even though a whole token should have accrued; a backwards clock jump makes it lose tokens or refill from the older timestamp so requests that should be denied get through; after a long idle period it can spend more tokens than its capacity.
Layout: ts/token_bucket.ts is the implementation and the only file you may edit; tests/test_token_bucket.test.ts holds the public tests.
Contract: export class TokenBucket. new TokenBucket(capacity, tokensPerSec, startSec = 0) starts full at capacity and only trusts caller-supplied seconds. allow(nowSec, cost = 1) refills for the seconds elapsed since the last accepted timestamp, never exceeding capacity, treats a nowSec earlier than that timestamp as no time passing (no token loss, timestamp unchanged), then consumes cost and returns true only if enough tokens were available. available() returns the current token count. Running node ts/token_bucket.ts reads { capacity, tokensPerSec, events: [{ key, nowSec, cost? }] } from stdin, keeps one bucket per key, and prints { decisions: [{ key, nowSec, allowed }] } as JSON.
Verify with: node --test tests/test_token_bucket.test.ts`;

export const U101_FILES = {
  'ts/token_bucket.ts': buggyTs,
  'tests/test_token_bucket.test.ts': publicTestTs,
};

function applyReferenceFix(workdir) {
  const target = path.join(workdir, 'ts', 'token_bucket.ts');
  fs.mkdirSync(path.dirname(target), { recursive: true });
  fs.writeFileSync(target, fixedTs, 'utf8');
}

export const U101_TASK = {
  taskId: 'u1-01',
  stage: 1,
  dependsOn: [],
  language: 'typescript',
  ownedFiles: ['ts/token_bucket.ts'],
  publicTestFiles: ['tests/test_token_bucket.test.ts'],
  publicVerifyCmd: 'node --test tests/test_token_bucket.test.ts',
  hiddenTests: { 'tests/hidden_token_bucket.test.ts': hiddenTestTs },
  hiddenVerifyCmd: 'node --test tests/hidden_token_bucket.test.ts',
  summary: 'Fix token bucket millitoken drift and clock rollback safety',
  prompt: LOW_HINT_PROMPT,
  applyReferenceFix,
};
