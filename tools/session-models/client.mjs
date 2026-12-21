import { request } from 'node:http';
import { createHash, randomUUID } from 'node:crypto';
import { readFile, writeFile, rename } from 'node:fs/promises';
import { isAbsolute, join } from 'node:path';

const labels = {astra:'Astra 6.3 low', qwen:'Qwen 3.6', deepseek:'DeepSeek R1 8B'};
const choices = new Set(['astra', 'qwen', 'deepseek']);
function send(model, prompt) {
  const cloud = model === 'astra';
  const socketPath = cloud ? process.env.OPENAB_ASTRA_SOCKET : process.env.OPENAB_SESSION_SOCKET;
  if (!socketPath || !isAbsolute(socketPath)) throw Error('Model service is not configured');
  return new Promise((resolve, reject) => {
    const req = request({socketPath, method:'POST', path: cloud ? '/advice' : '/' + model,
      signal: AbortSignal.timeout(180000), headers:{'Content-Type':'text/plain; charset=utf-8'}}, res => {
      let answer = '';
      res.setEncoding('utf8');
      res.on('error', reject);
      res.on('data', part => { answer += part; if (answer.length > 8192) res.destroy(Error('Response too large')); });
      res.on('end', () => res.statusCode === 200 && answer.trim()
        ? resolve(answer.trim()) : reject(Error('Model unavailable')));
    });
    req.on('error', reject);
    req.end(prompt);
  });
}

// Only a model id is persisted. Never carry local context into a cloud request.
export function router(run = send, dir = process.env.OPENAB_MODEL_STATE) {
  const sessions = new Map();
  const locks = new Set();
  const keyFor = id => {
    if (!id || typeof id !== 'string' || id.length > 160) throw Error('Invalid session');
    return createHash('sha256').update(id).digest('hex');
  };
  async function exclusive(id, task) {
    const key = keyFor(id);
    if (locks.has(key)) throw Error('Session busy');
    locks.add(key);
    try { return await task(key); } finally { locks.delete(key); }
  }
  async function setModel(id, model) {
    if (!choices.has(model)) throw Error('Invalid model');
    return exclusive(id, async key => {
      if (dir && !id.startsWith('acp:')) {
        const tmp = join(dir, randomUUID());
        await writeFile(tmp, model, {mode:0o600, flag:'wx'});
        await rename(tmp, join(dir, key));
      }
      sessions.set(key, {model, expires:0});
      return model;
    });
  }
  async function advice(question, {session,model,visibility="private"} = {}) {
    if (typeof question !== 'string' || !question.trim() || [...question].length > 2000)
      throw Error('Invalid question');
    if (!session) {
      if (session !== undefined || model !== undefined) throw Error('Invalid session');
      return run('astra', question); // Gateway health check only.
    }
    if (visibility !== 'public' && visibility !== 'private') throw Error('Invalid visibility');
    return exclusive(session, async key => {
      let state = sessions.get(key);
      if (!state && dir && !session.startsWith('acp:')) {
        try { state = {model:await readFile(join(dir,key),'utf8')}; }
        catch (e) { if (e.code !== 'ENOENT') throw e; }
      }
      const selected = model ?? state?.model ?? (session.startsWith('acp:') ? undefined : 'astra');
      if (!choices.has(selected)) throw Error('Select a model first');
      let prompt = question;
      const previous = state?.turns?.[visibility];
      if (!model && previous?.expires > Date.now()) {
        const combined = JSON.stringify({priorTurnForReferenceOnly:previous.text, currentQuestion:question});
        if (combined.length <= 2000) prompt = combined;
      }
      const answer = await run(selected, prompt);
      if (!model) {
        const turn = {text:[question, answer], expires:Date.now()+1800000};
        const entry = {model:selected, turns:{...state?.turns, [visibility]:turn}};
        sessions.set(key, entry);
        const timer = setTimeout(() => {
          const current = sessions.get(key);
          if (current?.turns?.[visibility] === turn) delete current.turns[visibility];
        }, 1800000);
        timer.unref();
      }
      return '［' + labels[selected] + '］\n' + answer;
    });
  }
  return {advice,setModel};
}
export const { advice, setModel } = router();
