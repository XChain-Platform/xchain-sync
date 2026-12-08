// Copyright © 2025-2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC - https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

describe('bin test CI wiring', () => {
  const repoRoot = path.join(__dirname, '../../..');
  const pkg = JSON.parse(fs.readFileSync(path.join(repoRoot, 'package.json'), 'utf8'));
  const ciFull = fs.readFileSync(path.join(repoRoot, 'bin', 'ci-full.sh'), 'utf8');
  const workflow = fs.readFileSync(path.join(repoRoot, '.github', 'workflows', 'ci.yml'), 'utf8');
  const binTests = fs.readdirSync(path.join(repoRoot, 'bin', 'test'))
    .filter((name) => name.endsWith('.test.js'));

  it('collects every bin test through one script', () => {
    assert.ok(binTests.length > 0, 'bin/test must contain at least one test');
    assert.equal(
      pkg.scripts['ci:bin'],
      "mocha --no-config --timeout 20000 --exit 'bin/test/**/*.test.js'",
    );
  });

  it('runs ci:bin at the tail of the aggregate CI script', () => {
    assert.match(pkg.scripts.ci, /&& npm run ci:bin$/);
  });

  it('runs ci:bin in the local drift guards', () => {
    assert.match(ciFull, /run_tier "bin test suites" npm run ci:bin/);
  });

  it('runs ci:bin in the hosted drift guards', () => {
    const e2eJob = workflow.split(/\n  e2e:\n/)[1].split(/\n  drift-guards:\n/)[0];
    assert.match(e2eJob, /- name: Bin test suites\n        run: npm run ci:bin/);
  });
});
