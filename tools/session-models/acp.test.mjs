import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createInterface } from 'node:readline';
import { PassThrough } from 'node:stream';
import { test } from 'node:test';
import { serve } from './acp.mjs';

test('OpenABのJSON-RPCでセッション設定、テキスト応答、添付拒否、取消が動く', async (t) => {
  const input = new PassThrough();
  const output = new PassThrough();
  const calls = [];
  let resolveAdvice;
  const adapter = serve(input, output, {
    async setModel(session, model) {
      calls.push({ session, model });
      return model;
    },
    async advice(question, { session }) {
      calls.push({ session, question });
      if (question === '待機') return new Promise((resolve) => { resolveAdvice = resolve; });
      return '回答';
    },
  });
  const reader = createInterface({ input: output });
  const events = [];
  reader.on('line', (line) => events.push(JSON.parse(line)));
  t.after(() => { adapter.close(); reader.close(); input.destroy(); output.destroy(); });
  const send = async (method, params, id) => {
    const response = once(reader, 'line');
    input.write(JSON.stringify({ jsonrpc: '2.0', method, params, id }) + '\n');
    return JSON.parse((await response)[0]);
  };
  const init = await send('initialize', { protocolVersion: 1, clientCapabilities: {} }, 1);
  assert.equal(init.result.protocolVersion, 1);
  assert.equal(init.result.agentCapabilities.promptCapabilities.image, false);
  const { result: first } = await send('session/new', { cwd: '/', mcpServers: [] }, 2);
  const { result: second } = await send('session/new', { cwd: '/', mcpServers: [] }, 3);
  assert.match(first.sessionId, /^acp:[0-9a-f-]{36}$/);
  assert.notEqual(first.sessionId, second.sessionId);
  const modelOption = first.configOptions[0];
  assert.equal(modelOption.category, 'model');
  assert.equal(modelOption.currentValue, '');
  assert.deepEqual(modelOption.options.map(({ value }) => value), ['astra', 'qwen', 'deepseek']);
  assert.deepEqual(calls, []);

  const { result: updated } = await send('session/set_config_option',
    { sessionId: first.sessionId, configId: 'model', value: 'qwen' }, 4);
  assert.equal(updated.configOptions[0].currentValue, 'qwen');
  assert.deepEqual(calls, [{ session: first.sessionId, model: 'qwen' }]);
  const unsupported = await send('session/set_config_option',
    { sessionId: first.sessionId, configId: 'model', value: 'unknown' }, 5);
  assert.equal(unsupported.error.code, -32602);
  const attachment = await send('session/prompt',
    { sessionId: first.sessionId, prompt: [{ type: 'image', data: 'x' }] }, 6);
  assert.equal(attachment.error.code, -32602);
  assert.equal(calls.length, 1);

  const hint = await send('session/prompt',
    { sessionId: second.sessionId, prompt: [{ type: 'text', text: '未選択' }] }, 10);
  assert.match(hint.params.update.content.text, /\/models/);
  assert.equal(events.find((event) => event.id === 10).result.stopReason, 'end_turn');
  await send('session/set_config_option',
    { sessionId: second.sessionId, configId: 'model', value: 'deepseek' }, 11);
  const update = await send('session/prompt', {
    sessionId: second.sessionId,
    prompt: [{ type: 'text', text: '質問' }, { type: 'text', text: '続き' }],
  }, 7);
  assert.equal(update.method, 'session/update');
  assert.equal(update.params.update.content.text, '回答');
  assert.equal(events.find((event) => event.id === 7).result.stopReason, 'end_turn');
  assert.deepEqual(calls.at(-1), { session: second.sessionId, question: '質問\n続き' });

  input.write(JSON.stringify({
    jsonrpc: '2.0', method: 'session/prompt', id: 8,
    params: { sessionId: first.sessionId, prompt: [{ type: 'text', text: '待機' }] },
  }) + '\n');
  const cancelled = await send('session/cancel', { sessionId: first.sessionId });
  assert.equal(cancelled.id, 8);
  assert.equal(cancelled.result.stopReason, 'cancelled');
  resolveAdvice('取消後の回答');
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(events.filter((event) => event.id === 8).length, 1);
  assert.equal(events.filter((event) => event.method === 'session/update').length, 2);
});
