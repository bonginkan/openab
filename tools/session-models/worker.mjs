import { once } from 'node:events';
import { lstatSync } from 'node:fs';
import { createServer } from 'node:http';
import { isAbsolute } from 'node:path';
import { pathToFileURL } from 'node:url';
import { advice } from './local.mjs';

const models = new Map([['/qwen', 'qwen'], ['/deepseek', 'deepseek']]);
const maxCharacters = 2000;
const maxBytes = maxCharacters * 4;

function reply(response, status, text) {
  if (response.destroyed || response.writableEnded) return;
  response.writeHead(status, { 'Content-Type': 'text/plain; charset=utf-8', 'Cache-Control': 'no-store' });
  response.end(text);
}

export function createWorker({ consult = advice, waitTimeoutMs = 25000 } = {}) {
  const queues = new Map([...models.values()].map(model => [model, []]));
  const running = new Set();

  async function run(job) {
    running.add(job.model);
    clearTimeout(job.timer);
    try {
      if (job.response.destroyed) return;
      const result = await consult(job.question, job.model);
      if (typeof result !== 'string' || !result.trim()) throw new Error();
      reply(job.response, 200, result);
    } catch {
      reply(job.response, 502, '指定されたモデルの回答を確認できません。');
    } finally {
      running.delete(job.model);
      const next = queues.get(job.model).shift();
      if (next) void run(next);
    }
  }

  function enqueue(job) {
    if (!running.has(job.model)) {
      void run(job);
      return;
    }
    const queue = queues.get(job.model);
    const waiting = [...queues.values()].reduce((count, jobs) => count + jobs.length, 0);
    if (waiting >= 2) {
      reply(job.response, 429, '現在混み合っています。');
      return;
    }
    const remove = () => {
      const index = queue.indexOf(job);
      if (index === -1) return false;
      queue.splice(index, 1);
      clearTimeout(job.timer);
      return true;
    };
    queue.push(job);
    job.timer = setTimeout(() => {
      if (remove()) reply(job.response, 504, '順番待ちの上限に達しました。');
    }, waitTimeoutMs);
    job.response.once('close', remove);
  }

  return createServer({ requestTimeout: 5000, headersTimeout: 5000, connectionsCheckingInterval: 1000 }, async (request, response) => {
    const model = models.get(request.url);
    if (!model || request.method !== 'POST') {
      request.resume();
      reply(response, model ? 405 : 404, 'この操作は利用できません。');
      return;
    }

    let size = 0;
    const chunks = [];
    request.on('error', () => reply(response, 400, '質問を受信できませんでした。'));
    request.on('data', chunk => {
      size += chunk.length;
      if (size > maxBytes) {
        chunks.length = 0;
        reply(response, 413, '質問は2000文字以内で入力してください。');
      } else chunks.push(chunk);
    });
    request.on('end', () => {
      if (size > maxBytes || response.destroyed || response.writableEnded) return;
      let question;
      try { question = new TextDecoder('utf-8', { fatal: true }).decode(Buffer.concat(chunks)); }
      catch { reply(response, 400, '質問はUTF-8で入力してください。'); return; }
      if ([...question].length > maxCharacters) {
        reply(response, 413, '質問は2000文字以内で入力してください。');
        return;
      }
      if (!question.trim()) {
        reply(response, 400, '質問を入力してください。');
        return;
      }
      enqueue({ question, model, response });
    });
  });
}

export async function listenWorker(socketPath, options) {
  if (!socketPath || !isAbsolute(socketPath) || socketPath.includes('\0')) throw new Error();
  if (lstatSync(socketPath, { throwIfNoEntry: false })) throw new Error();
  const server = createWorker(options);
  const listening = once(server, 'listening');
  // Unix-domain socket の bind は同期的に行われる。既存のプロセス設定は直ちに戻す。
  const originalMask = process.umask(0o117);
  try { server.listen(socketPath); }
  finally { process.umask(originalMask); }
  await listening;
  return server;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  listenWorker(process.env.OPENAB_SESSION_SOCKET).then(server => {
    for (const signal of ['SIGINT', 'SIGTERM']) process.once(signal, () => server.close());
  }).catch(() => {
    console.error('ローカル相談ワーカーのソケットを起動できません。');
    process.exitCode = 1;
  });
}
