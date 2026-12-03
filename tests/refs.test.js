// Every `ref: ID` in src/ must exist in src/refs.js and docs/semantics.md,
// so no behaviour ships without a documented source or a declared assumption.

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync, readdirSync, statSync } from 'node:fs';
import { join } from 'node:path';
import { REFS } from '../src/refs.js';

const root = new URL('..', import.meta.url).pathname;

function files(dir) {
  return readdirSync(dir).flatMap((f) => {
    const p = join(dir, f);
    return statSync(p).isDirectory() ? files(p) : p.endsWith('.js') ? [p] : [];
  });
}

const register = readFileSync(join(root, 'docs/semantics.md'), 'utf8');

test('every ref in code is registered', () => {
  const used = new Set();
  for (const f of files(join(root, 'src'))) {
    const src = readFileSync(f, 'utf8');
    for (const m of src.matchAll(/ref: ([A-Z0-9-]+(?:, [A-Z0-9-]+)*)/g)) m[1].split(', ').forEach((id) => used.add(id));
    for (const m of src.matchAll(/refs: \[([^\]]*)\]/g)) m[1].match(/'[^']+'/g)?.forEach((s) => used.add(s.slice(1, -1)));
    for (const m of src.matchAll(/ref: '([A-Z0-9-]+)'/g)) used.add(m[1]);
  }
  assert.ok(used.size > 10);
  for (const id of used) {
    assert.ok(REFS[id], `${id} missing from src/refs.js`);
    assert.ok(register.includes(`| ${id} |`), `${id} missing from docs/semantics.md`);
  }
});

test('every registered ref has a URL or is a declared assumption', () => {
  for (const [id, r] of Object.entries(REFS)) {
    assert.ok(r.url || r.assumption, id);
    assert.ok(register.includes(`| ${id} |`), `${id} missing from docs/semantics.md`);
  }
});
