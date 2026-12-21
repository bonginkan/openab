import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:http';
import { isAbsolute } from 'node:path';
import { once } from 'node:events';

const models = new Map([
  ['qwen', 'qwen3.6:35b-a3b-ud-q4kxl'],
  ['deepseek', 'deepseek-r1:8b'],
]);
const guide = '質問の主題と指定の形式を守り、日本語で一般的な相談、文案の下書き、短いコード例に対応してください。' +
  'ツールは使えません。照会や変更を実行したと主張せず、例は架空と示してください。秘密、個人情報、メンションは含めず、1200文字以内で完結してください。';

async function chat(model, question, signal) {
  const deepseek = model === models.get('deepseek');
  const response = await fetch('http://127.0.0.1:11434/api/chat', {
    method: 'POST', redirect: 'error', signal,
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      model, stream: false, think: false, keep_alive: 0,
      options: { num_gpu: 0, num_thread: 4, num_ctx: 4096, num_predict: 800,
        ...(deepseek ? { temperature: 0, seed: 42 } : { temperature: 0.2 }) },
      messages: deepseek
        ? [{ role: 'user', content: '日本語で、指定の形式を守り、結論だけを簡潔に返してください。\n' + question }]
        : [{ role: 'system', content: guide }, { role: 'user', content: question }],
    }),
  });
  if (!response.ok) throw new Error();
  const result = await response.json();
  const content = result.message?.content;
  if (result.model !== model || result.done !== true || result.done_reason !== 'stop' || result.message?.tool_calls?.length ||
      typeof content !== 'string' || !content.trim() || content.length > 1600) throw new Error();
  return content.trim();
}

// Codex のツール定義・環境情報は転送せず、Ollama からは本文だけを Responses 形式で返す。
async function viaCodex(binary, model, question, signal) {
  const home = await mkdtemp('/tmp/openab-local-');
  try {
    return await runIsolated(binary, model, question, signal, home);
  } finally {
    await rm(home, { recursive: true, maxRetries: 3 });
  }
}

async function runIsolated(binary, model, question, signal, home) {
  const nonce = randomUUID();
  let used = false;
  let answer;
  const server = createServer(async (req, res) => {
    try {
      if (req.method === 'GET' && ['/api/tags', '/v1/models', '/models'].includes(req.url)) {
        res.setHeader('content-type', 'application/json');
        return res.end(JSON.stringify({ models: [{ name: model, model }], data: [{ id: model }] }));
      }
      if (req.method !== 'POST' || !['/v1/responses', '/responses'].includes(req.url) || used) throw new Error();
      let body = '';
      req.setEncoding('utf8');
      for await (const chunk of req) {
        body += chunk;
        if (body.length > 512000) throw new Error();
      }
      const request = JSON.parse(body);
      const text = request.input.filter(m => m.role === 'user').at(-1)?.content?.at(-1)?.text;
      if (used || request.model !== model || text !== nonce + '\n' + question) throw new Error();
      used = true;
      answer = await chat(model, text.slice(nonce.length + 1), signal);
      const item = { type: 'message', id: 'msg_1', role: 'assistant', status: 'completed',
        content: [{ type: 'output_text', text: answer, annotations: [] }] };
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      const event = data => res.write('data: ' + JSON.stringify(data) + '\n\n');
      event({ type: 'response.created', response: { id: 'resp_1' } });
      event({ type: 'response.output_item.added', output_index: 0, item: { ...item, status: 'in_progress', content: [] } });
      event({ type: 'response.output_text.delta', item_id: item.id, output_index: 0, content_index: 0, delta: answer });
      event({ type: 'response.output_item.done', output_index: 0, item });
      event({ type: 'response.completed', response: { id: 'resp_1', status: 'completed', output: [item] } });
      res.end();
    } catch { res.writeHead(400).end(); }
  });
  let child;
  const kill = () => { if (child?.pid && child.exitCode === null && child.signalCode === null) child.kill('SIGKILL'); };
  try {
    server.listen(0, '127.0.0.1');
    await once(server, 'listening', { signal });
    const url = 'http://127.0.0.1:' + server.address().port;
    const args = ['exec', '--oss', '--local-provider', 'ollama', '-m', model,
      '--sandbox', 'read-only', '--ignore-user-config', '--ignore-rules', '--no-subagents',
      '--skip-git-repo-check', '--ephemeral', '--json', '--cd', home,
      '-c', 'approval_policy="never"', '-c', 'web_search="disabled"', '-c', 'analytics.enabled=false',
      '-c', 'check_for_update_on_startup=false', '-c', 'project_doc_max_bytes=0',
      ...['computer_use','shell_tool','unified_exec','shell_snapshot','apps','in_app_browser','sleep_tool',
          'multi_agent_v2','code_mode','config_tools','request_permissions_tool','skill_mcp_dependency_install']
        .flatMap(f => ['--disable', f]), '-'];
    signal.throwIfAborted();
    child = spawn(binary, args, { cwd: home, stdio: ['pipe','pipe','ignore'],
      env: { HOME: home, CODEX_HOME: home, PATH: '/usr/bin:/bin', CODEX_OSS_BASE_URL: url + '/v1',
        OLLAMA_HOST: url, NO_PROXY: '127.0.0.1', RUST_LOG: 'off' } });
    signal.addEventListener('abort', kill, { once: true });
    const closed = once(child, 'close');
    let output = '';
    child.stdout.setEncoding('utf8').on('data', chunk => {
      if (output.length < 65536) output += chunk;
      if (output.length >= 65536) kill();
    });
    child.stdin.on('error', kill);
    child.stdin.end(nonce + '\n' + question);
    const [status] = await closed;
    if (status !== 0 || !answer || signal.aborted) throw new Error();
    const events = output.trim().split('\n').map(line => JSON.parse(line));
    for (const e of events) {
      if (['thread.started', 'turn.started', 'turn.completed'].includes(e.type)) continue;
      if (e.type !== 'item.completed' || !(e.item?.type === 'agent_message' ||
          (e.item?.type === 'error' && e.item.severity === 'warning'))) throw new Error();
    }
    const messages = events.filter(e => e.type === 'item.completed' && e.item?.type === 'agent_message');
    if (events.at(-1)?.type !== 'turn.completed' || messages.length !== 1 ||
        messages[0].item.text.trim() !== answer) throw new Error();
    return answer;
  } finally {
    signal.removeEventListener('abort', kill);
    kill();
    server.close();
    server.closeAllConnections();
  }
}

const busy = new Set();
export async function advice(question, model) {
  const selected = models.get(model);
  const binary = process.env.OPENAB_CODEX;
  if (!selected || !binary || !isAbsolute(binary)) throw new Error('ローカルモデルの設定を確認してください');
  if (busy.has(model) || typeof question !== 'string' || !question.trim() || [...question].length > 2000) {
    throw new Error('相談を受け付けられません');
  }
  busy.add(model);
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 150000);
  try {
    return await viaCodex(binary, selected, question.trim(), controller.signal);
  } catch {
    throw new Error('指定されたローカルモデルの回答を確認できません');
  } finally {
    clearTimeout(timer);
    controller.abort();
    busy.delete(model);
  }
}
