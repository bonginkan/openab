import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm, readdir, readFile } from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {router} from './client.mjs';

test('private, public, override and model switches do not carry context across boundaries', async () => {
  const {advice,setModel}=router(async (m,q)=>q, '');
  const session='group:one:a';
  await setModel(session,'qwen');
  await advice('SECRET',{session});
  assert.doesNotMatch(await advice('public',{session,visibility:'public'}),/SECRET/);
  assert.doesNotMatch(await advice('override',{session,model:'astra'}),/SECRET/);
  const next=await advice('next',{session});
  assert.match(next,/SECRET/);
  assert.doesNotMatch(next,/public|override/);
  await setModel(session,'deepseek');
  assert.doesNotMatch(await advice('next',{session}),/SECRET/);
});

test('independent sessions overlap, same-session model change while busy is rejected', async () => {
  let finish;
  const {advice,setModel}=router((m,q)=>q==='slow'?new Promise(resolve=>{finish=resolve}):m, '');
  const session='group:one:a';
  await setModel(session,'qwen');
  const first=advice('slow',{session});
  await assert.rejects(setModel(session,'deepseek'));
  assert.match(await advice('fast',{session:'group:two:a'}),/astra/);
  assert.match(await advice('fast',{session:'group:one:b'}),/astra/);
  finish('ok');
  assert.match(await first,/Qwen/);
});

test('restore model only, no transcript on disk, no implicit ACP/cloud fallback', async t=>{
  const dir=await mkdtemp(join(tmpdir(),'openab-test-'));
  t.after(()=>rm(dir,{recursive:true,force:true}));
  const session='group:thread:person';
  const r=router(async(_,q)=>q,dir);
  await r.setModel(session,'deepseek');
  await r.advice('SECRET',{session});
  const entries=await readdir(dir);
  assert.equal(entries.length,1);
  assert.equal(await readFile(join(dir,entries[0]),'utf8'),'deepseek');
  const fresh=router(async(m,q)=>m+q,dir);
  assert.equal(await fresh.advice('next',{session}),'［DeepSeek R1 8B］\ndeepseeknext');
  await assert.rejects(fresh.advice('no',{session:'acp:test'}));
  await assert.rejects(fresh.setModel(session,'other'));
});
