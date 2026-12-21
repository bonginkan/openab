import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { advice } from './local.mjs';

const variants = [
  ['qwen', 'qwen3.6:35b-a3b-ud-q4kxl'],
  ['deepseek', 'deepseek-r1:8b'],
];

async function fixture(t, actual = false) {
  const home = await mkdtemp('/tmp/openab-test-');
  const original = process.env.OPENAB_CODEX;
  t.after(async () => {
    if (original === undefined) delete process.env.OPENAB_CODEX;
    else process.env.OPENAB_CODEX = original;
    await rm(home, { recursive: true });
  });
  const cli = home + '/cli.mjs';
  await writeFile(cli, '#!' + process.execPath + '\n' + `
    import { readFileSync } from 'node:fs';
    const args = process.argv.slice(2);
    const env = process.env;
    const text = readFileSync(0,'utf8');
    if (env.OPENAB_CODEX || env.DISCORD_BOT_TOKEN || env.CODEX_HOME !== env.HOME ||
        !env.HOME.startsWith('/tmp/openab-local-') || args.includes(text.split('\\n')[1]) ||
        !args.includes('--oss') || args[args.indexOf('--local-provider')+1] !== 'ollama' ||
        args[args.indexOf('--sandbox')+1] !== 'read-only') process.exit(1);
    const model = args[args.indexOf('-m')+1];
    const response = await fetch(env.CODEX_OSS_BASE_URL+'/responses', {method:'POST',
      body: JSON.stringify({model, input:[{role:'user', content:[{text}]}], tools:[{name:'ignored'}]})});
    if(!response.ok) process.exit(1);
    const events = (await response.text()).trim().split('\\n\\n').map(line=>JSON.parse(line.slice(6)));
    const answer = events.at(-1).response.output[0].content[0].text;
    if (text.endsWith('tool')) console.log(JSON.stringify({type:'item.started',item:{type:'command_execution'}}));
    console.log(JSON.stringify({type:'item.completed',item:{type:'agent_message',text:answer}}));
    console.log(JSON.stringify({type:'turn.completed'}));
  `, {mode:0o700});
  process.env.OPENAB_CODEX = actual ? process.env.OPENAB_TEST_CODEX : cli;
  t.mock.method(globalThis, 'fetch', async (url, options) => {
    assert.equal(url, 'http://127.0.0.1:11434/api/chat');
    assert.equal(options.redirect, 'error');
    const request = JSON.parse(options.body);
    const deepseek = request.model === variants[1][1];
    const prefix = '日本語で、指定の形式を守り、結論だけを簡潔に返してください。\n';
    const question = deepseek ? request.messages[0].content.slice(prefix.length) : request.messages[1].content;
    if (deepseek) {
      assert.equal(request.messages[0].content, prefix + question);
      assert.equal(request.options.temperature, 0);
      assert.equal(request.options.seed, 42);
    }
    assert.equal(request.options.num_gpu, 0);
    assert.equal(request.keep_alive, 0);
    assert.equal(request.tools, undefined);
    assert.deepEqual(request.messages.map(m => m.role), deepseek ? ['user'] : ['system','user']);
    if (question === 'fail' && request.model === variants[1][1]) throw new Error('非公開');
    return Response.json({ model: question === 'wrong' ? 'other' : request.model, done: true,
      done_reason: question === 'partial' ? 'length' : 'stop',
      message: { content: request.model + ' ' + question, tool_calls: question === 'call' ? [{}] : [] } });
  });
}

test('両モデルを明示選択し、CLI 経由の質問のみを CPU に渡す', async t => {
  await fixture(t);
  for (const [name,id] of variants) assert.equal(await advice('質問です', name), id + ' 質問です');
});

test('同じモデルの同時実行と未指定モデルを拒否し、失敗しても他モデルへ切り替えない', async t => {
  await fixture(t);
  const pending = advice('最初', 'qwen');
  const other = advice('並行', 'deepseek');
  await assert.rejects(advice('次', 'qwen'));
  await assert.rejects(advice('次', 'deepseek'));
  assert.deepEqual(await Promise.all([pending, other]), variants.map(([,id], i) => id + (i ? ' 並行' : ' 最初')));
  await assert.rejects(advice('質問'));
  await assert.rejects(advice('質問','other'));
  for (const q of ['fail','wrong','call','tool','partial']) {
    await assert.rejects(advice(q,'deepseek'), { message: '指定されたローカルモデルの回答を確認できません' });
  }
  process.env.OPENAB_CODEX = '/nonexistent/codex';
  await assert.rejects(advice('質問','qwen'));
});

test('実 Codex と架空 Ollama を組み合わせ、両モデルで回答を照合する',
  {skip: !process.env.OPENAB_TEST_CODEX}, async t => {
    await fixture(t, true);
    const answers = await Promise.all(variants.map(([name]) => advice('一文で回答', name)));
    assert.deepEqual(answers, variants.map(([,id]) => id + ' 一文で回答'));
  });
