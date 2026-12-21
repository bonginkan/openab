import { randomUUID } from 'node:crypto';
import { createInterface } from 'node:readline';
import { pathToFileURL } from 'node:url';

const models = ['astra', 'qwen', 'deepseek'];
const configOptions = (currentValue) => [{
  id: 'model',
  name: 'モデル',
  category: 'model',
  type: 'select',
  currentValue,
  options: models.map((value) => ({ value, name: value })),
}];

export function serve(input, output, { advice, setModel }) {
  const sessions = new Map();
  const lines = createInterface({ input, crlfDelay: Infinity });
  const send = (message) => output.write(JSON.stringify({ jsonrpc: '2.0', ...message }) + '\n');
  const fail = (id, code, message) => send({ id, error: { code, message } });

  async function handle(line) {
    let request;
    try {
      request = JSON.parse(line);
    } catch {
      fail(null, -32700, 'JSONを読み取れませんでした。');
      return;
    }
    const { id, method, params } = request ?? {};
    if (request?.jsonrpc !== '2.0' || typeof method !== 'string') {
      fail(id ?? null, -32600, '要求の形式が正しくありません。');
      return;
    }
    const reply = (result) => send({ id, result });
    const session = sessions.get(params?.sessionId);
    if (method === 'session/cancel') {
      session?.turn?.cancel();
      if (id !== undefined) reply({});
      return;
    }
    if (id === undefined) return;

    switch (method) {
      case 'initialize':
        reply({
          protocolVersion: 1,
          agentInfo: { name: 'openab-session-models', version: '1.0.0' },
          agentCapabilities: {
            loadSession: false,
            promptCapabilities: { image: false, audio: false, embeddedContext: false },
          },
        });
        return;
      case 'session/new': {
        const sessionId = 'acp:' + randomUUID();
        sessions.set(sessionId, { model: '', turn: null, configuring: false });
        reply({ sessionId, configOptions: configOptions('') });
        return;
      }
      case 'session/set_config_option': {
        if (!session || params.configId !== 'model' || !models.includes(params.value)) {
          fail(id, -32602, '選択できるモデルを指定してください。');
          return;
        }
        if (session.turn || session.configuring) {
          fail(id, -32000, '処理が終わってからモデルを選択してください。');
          return;
        }
        session.configuring = true;
        try {
          const selected = await setModel(params.sessionId, params.value);
          if (selected !== params.value) throw new Error('Selection unavailable');
          session.model = selected;
          reply({ configOptions: configOptions(session.model) });
        } catch {
          fail(id, -32000, 'モデルを設定できませんでした。');
        } finally {
          session.configuring = false;
        }
        return;
      }
      case 'session/prompt': {
        const prompt = params?.prompt;
        if (!session || !Array.isArray(prompt) || !prompt.length ||
            !prompt.every((part) => part?.type === 'text' && typeof part.text === 'string')) {
          fail(id, -32602, '相談はテキストで入力してください。添付には対応していません。');
          return;
        }
        const question = prompt.map((part) => part.text).join('\n').trim();
        if (!question || [...question].length > 2000) {
          fail(id, -32602, '相談は2000文字以内にまとめてください。');
          return;
        }
        if (session.turn || session.configuring) {
          fail(id, -32000, '同じセッションの処理が終わるまでお待ちください。');
          return;
        }
        if (!session.model) {
          send({
            method: 'session/update',
            params: {
              sessionId: params.sessionId,
              update: { sessionUpdate: 'agent_message_chunk', content: {
                type: 'text', text: '最初に /models でモデルを選び、質問をもう一度送ってください。今回の質問はモデルに送っていません。',
              } },
            },
          });
          reply({ stopReason: 'end_turn' });
          return;
        }
        let cancelled = false;
        session.turn = {
          cancel() {
            if (cancelled) return;
            cancelled = true;
            reply({ stopReason: 'cancelled' });
          },
        };
        try {
          const answer = await advice(question, { session: params.sessionId });
          if (cancelled) return;
          if (typeof answer !== 'string' || !answer.trim()) throw new Error('Answer unavailable');
          send({
            method: 'session/update',
            params: {
              sessionId: params.sessionId,
              update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: answer } },
            },
          });
          reply({ stopReason: 'end_turn' });
        } catch {
          if (!cancelled) fail(id, -32000, '相談への回答を取得できませんでした。');
        } finally {
          session.turn = null;
        }
        return;
      }
      default:
        fail(id, -32601, 'この操作には対応していません。');
    }
  }

  lines.on('line', (line) => {
    if (line.trim()) void handle(line);
  });
  return lines;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const client = await import('./client.mjs');
  serve(process.stdin, process.stdout, client);
}
