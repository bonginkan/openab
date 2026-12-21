import assert from 'node:assert/strict';
import { mkdtempSync, lstatSync, rmdirSync, writeFileSync, readFileSync, unlinkSync } from 'node:fs';
import { request } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { listenWorker } from './worker.mjs';

function socket(t) {
  const directory = mkdtempSync(join(tmpdir(), 'openab-worker-'));
  const path = join(directory, 'worker.sock');
  t.after(() => rmdirSync(directory));
  return path;
}

function send(socketPath, path, body, method = 'POST') {
  return new Promise((resolve, reject) => {
    const outgoing = request({ socketPath, path, method, headers: { 'Content-Length': Buffer.byteLength(body) } }, incoming => {
      incoming.setEncoding('utf8');
      let text = '';
      incoming.on('data', chunk => { text += chunk; });
      incoming.on('end', () => resolve({ status: incoming.statusCode, text, type: incoming.headers['content-type'] }));
      incoming.on('error', reject);
    });
    outgoing.on('error', reject);
    outgoing.end(body);
  });
}

async function withServer(path, options, callback) {
  const server = await listenWorker(path, options);
  try { await callback(); }
  finally { await new Promise((resolve, reject) => server.close(error => error ? reject(error) : resolve())); }
}

test('listens at 0660, restores umask and routes UTF-8 text to the specified local model', async t => {
  const path = socket(t);
  const mask = process.umask();
  const inputs = [];
  await withServer(path, { consult: async (...values) => { inputs.push(values); return '回答'; } }, async () => {
    assert.equal(lstatSync(path).mode & 0o777, 0o660);
    assert.equal(process.umask(), mask);
    for (const model of ['qwen', 'deepseek']) {
      assert.deepEqual(await send(path, '/' + model, '相談'), { status: 200, text: '回答', type: 'text/plain; charset=utf-8' });
    }
    assert.deepEqual(inputs, [['相談', 'qwen'], ['相談', 'deepseek']]);
    assert.equal((await send(path, '/qwen', '例', 'GET')).status, 405);
    assert.equal((await send(path, '/astra', '例')).status, 404);
    assert.equal((await send(path, '/qwen', 'あ'.repeat(2001))).status, 413);
    assert.equal((await send(path, '/qwen', '😀'.repeat(2001))).status, 413);
    assert.equal((await send(path, '/qwen', Buffer.from([0xff]))).status, 400);
    assert.equal((await send(path, '/qwen', '')).status, 400);
    assert.equal(inputs.length, 2);
  });
});

test('existing paths are left intact', async t => {
  const path = socket(t);
  writeFileSync(path, '既存');
  try {
    await assert.rejects(listenWorker(path));
    assert.equal(readFileSync(path, 'utf8'), '既存');
  } finally { unlinkSync(path); }
});

test('one model can use the entire two-job queue', async t => {
  const path = socket(t);
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  const inputs = [];
  await withServer(path, {
    consult: async question => {
      inputs.push(question);
      if (question === '一件目') { started.resolve(); await release.promise; }
      return question;
    },
  }, async () => {
    const first = send(path, '/qwen', '一件目');
    await started.promise;
    const requests = [send(path, '/qwen', '二件目'), send(path, '/qwen', '三件目'), send(path, '/qwen', '四件目')];
    try {
      const full = await Promise.race(requests);
      assert.equal(full.status, 429);
      assert.deepEqual(inputs, ['一件目']);
    } finally { release.resolve(); }
    const results = await Promise.all([first, ...requests]);
    assert.deepEqual(results.map(result => result.status).sort(), [200, 200, 200, 429]);
    assert.equal(inputs.length, 3);
  });
});

test('a waiting request expires without reaching the model', async t => {
  const path = socket(t);
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  const inputs = [];
  await withServer(path, {
    waitTimeoutMs: 20,
    consult: async question => { inputs.push(question); started.resolve(); await release.promise; return '完了'; },
  }, async () => {
    const first = send(path, '/qwen', '先行');
    await started.promise;
    try {
      assert.equal((await send(path, '/qwen', '待機')).status, 504);
      assert.deepEqual(inputs, ['先行']);
    } finally { release.resolve(); }
    await first;
  });
});

test('one running request per model and two shared waiting slots', async t => {
  const path = socket(t);
  const release = Promise.withResolvers();
  const active = new Set();
  await withServer(path, {
    waitTimeoutMs: 1000,
    consult: async (question, model) => {
      if (active.has(model)) throw new Error('same-model overlap');
      active.add(model);
      await release.promise;
      active.delete(model);
      return model + ':' + question;
    },
  }, async () => {
    const pending = [['qwen','A'], ['deepseek','B'], ['qwen','C'], ['deepseek','D'], ['qwen','E']];
    const requests = pending.map(([model, question]) => send(path, '/' + model, question));
    try {
      assert.equal((await Promise.race(requests)).status, 429);
      assert.deepEqual(active, new Set(['qwen', 'deepseek']));
    } finally { release.resolve(); }
    const results = await Promise.all(requests);
    assert.deepEqual(results.map(r => r.status).sort(), [200, 200, 200, 200, 429]);
    results.forEach((r, i) => {
      if (r.status === 200) assert.equal(r.text, pending[i].join(':'));
    });
  });
});
