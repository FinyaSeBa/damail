/** 批量入库和逐封入库结果一致：会话归并、thread_aliases、草稿归属、去重、返回值和排队的任务 */
import assert from 'node:assert/strict';
import { after, before, test } from 'node:test';
import { asc, eq, sql } from 'drizzle-orm';
import { setup, type Env } from './helpers.js';
import type { Ingested, IncomingMessage } from '../src/services/ingest.js';

let env: Env;
let ingest: typeof import('../src/services/ingest.js');
before(async () => {
  env = await setup();
  ingest = await import('../src/services/ingest.js');
});
after(() => env?.close());

function random(seed: number) {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
const times = <T>(n: number, fn: (i: number) => T) => Array.from({ length: n }, (_, i) => fn(i));

/** 乱序的混合邮件：共同引用、缺失的原信、占位符、无 Message-ID、重复 Message-ID、跨话题引用、Gmail 会话、重复 UID */
function corpus(seed: number, count: number): IncomingMessage[] {
  const r = random(seed);
  const pick = (n: number) => Math.floor(r() * n);
  const { accountId, folderId } = env.messages.work;
  const out = times(count, (i) => {
    const topic = pick(count / 6);
    const id = () => `<${r() < 0.04 ? pick(count / 6) : topic}-${pick(7)}@x.test>`;
    const headers = [`From: ${r() < 0.5 ? 'Sam ' : ''}<sam${pick(3)}@x.test>`, `Subject: topic ${topic}`];
    if (r() < 0.9) headers.push(`Message-ID: ${id()}`);
    if (r() < 0.35) headers.push(`In-Reply-To: ${id()}`);
    if (r() < 0.4) headers.push(`References: ${times(1 + pick(3), id).join(' ')}${r() < 0.2 ? ' <unknown>' : ''}`);
    headers.push(`Date: ${new Date(Date.now() - pick(8) * 86400_000).toUTCString()}`);
    return {
      accountId,
      folderId,
      uid: 1000 + i,
      source: Buffer.from([...headers, '', `body ${i}`].join('\r\n')),
      flags: r() < 0.3 ? ['\\Seen'] : [],
      gmThreadId: r() < 0.05 ? String(pick(3)) : undefined,
    } satisfies IncomingMessage;
  });
  // 同一批内重复的 UID，和后面批次里再次出现的 UID（只更新标记，但仍会触发会话归并）
  out.splice(9, 0, { ...out[8]!, flags: ['\\Flagged'] });
  out.push({ ...out[3]!, flags: ['\\Seen'] }, { ...out[20]!, source: out[50]!.source });
  return out;
}

async function run(input: IncomingMessage[], seed: number, mode: 'row' | 'batch') {
  const { messages, threadAliases, drafts, jobs } = env.schema;
  const { accountId, folderId } = env.messages.work;
  await env.db.delete(jobs);
  await env.db.delete(drafts);
  await env.db.delete(threadAliases);
  await env.db.delete(messages);
  // 库里已有的邮件和指向它们会话的草稿
  const seeded = await env.db.insert(messages).values(times(12, (i) => ({
    accountId, folderId, uid: i + 1, threadId: `n${i % 10}-seed`, messageId: `<${i}-${i % 7}@x.test>`,
    references: i % 2 ? [`<${i}-1@x.test>`] : [], date: new Date(), subject: 'seed',
  }))).returning();
  await env.db.insert(drafts).values(seeded.map((m) => ({ accountId, threadId: m.threadId, sourceMessageId: m.id, subject: `d${m.uid}` })));

  const ids = random(seed * 7 + 1);
  const newThreadId = () => `n${ids().toString(36).slice(2)}`;
  const enqueueIf = (date: Date) => Date.now() - date.getTime() < 3 * 86400_000;
  const returned: Array<Ingested | null> = [];
  if (mode === 'row') {
    const { enqueueMany } = await import('../src/services/jobs.js');
    for (const m of input) {
      const row = await ingest.ingestMessage(m, newThreadId);
      if (row.inserted && enqueueIf(row.date)) await enqueueMany(env.db, 'process_message', [{ messageId: row.id }]);
      returned.push(row);
    }
  } else {
    const size = random(seed + 99);
    for (let i = 0; i < input.length; ) {
      const n = 1 + Math.floor(size() * 25);
      returned.push(...(await ingest.ingestBatch(input.slice(i, i + n), { enqueueIf, newThreadId, onSkip: (_, err) => assert.fail(String(err)) })));
      i += n;
    }
  }

  const rows = await env.db.select().from(messages).orderBy(asc(messages.uid));
  const uidOf = new Map(rows.map((m) => [m.id, m.uid]));
  return {
    messages: rows.map(({ id: _, createdAt: __, date: ___, ...m }) => m),
    aliases: (await env.db.select().from(threadAliases).orderBy(asc(threadAliases.oldId))).map((a) => [a.oldId, a.threadId]),
    drafts: (await env.db.select().from(drafts)).map((d) => `${d.subject}:${d.threadId}`).sort(),
    jobs: (await env.db.select().from(jobs).orderBy(asc(jobs.id))).map((j) => uidOf.get(Number(j.payload.messageId))),
    returned: returned.map((r) => r && { uid: uidOf.get(r.id), inserted: r.inserted, seen: r.seen, threadId: r.threadId, sender: r.sender, subject: r.subject }),
  };
}

test('批量入库和逐封入库结果完全一致（乱序混合邮件，多个随机种子）', async () => {
  let merges = 0;
  for (const seed of [1, 2, 3, 4, 5, 6]) {
    const input = corpus(seed, 180);
    const byRow = await run(input, seed, 'row');
    const byBatch = await run(input, seed, 'batch');
    assert.deepEqual(byBatch, byRow, `seed ${seed}`);
    merges += byRow.aliases.length;
  }
  assert.ok(merges > 50, `样本里要有足够多的会话合并，实际 ${merges}`);
});

test('整批里有一封数据无法入库时只跳过它，其余照常入库并排任务', async () => {
  await env.db.execute(sql`CREATE OR REPLACE FUNCTION reject_boom() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.subject = 'boom' THEN RAISE EXCEPTION 'bad' USING ERRCODE = '22021'; END IF; RETURN NEW; END $$`);
  await env.db.execute(sql`CREATE TRIGGER reject_boom BEFORE INSERT ON messages FOR EACH ROW EXECUTE FUNCTION reject_boom()`);
  try {
    const { accountId, folderId } = env.messages.work;
    await env.db.delete(env.schema.jobs);
    await env.db.delete(env.schema.messages).where(eq(env.schema.messages.folderId, folderId));
    const inputs = ['a', 'boom', 'c'].map((subject, i) => ({ accountId, folderId, uid: 5000 + i, source: Buffer.from(`Subject: ${subject}\r\n\r\nx`), flags: [] }));
    const skipped: number[] = [];
    const rows = await ingest.ingestBatch(inputs, { enqueueIf: () => true, onSkip: (m) => skipped.push(m.uid) });
    assert.deepEqual(rows.map((r) => r?.subject ?? null), ['a', null, 'c']);
    assert.deepEqual(skipped, [5001]);
    assert.equal((await env.db.query.jobs.findMany()).length, 2);
  } finally {
    await env.db.execute(sql`DROP TRIGGER reject_boom ON messages`);
  }
});

test('任务和邮件在同一个事务：排任务失败时邮件也不入库，下次重试', async () => {
  await env.db.execute(sql`CREATE OR REPLACE FUNCTION reject_job() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'down'; END $$`);
  await env.db.execute(sql`CREATE TRIGGER reject_job BEFORE INSERT ON jobs FOR EACH ROW EXECUTE FUNCTION reject_job()`);
  try {
    const { accountId, folderId } = env.messages.work;
    const before = await env.db.$count(env.schema.messages);
    const input = { accountId, folderId, uid: 6000, source: Buffer.from('Subject: j\r\n\r\nx'), flags: [] };
    await assert.rejects(ingest.ingestBatch([input], { enqueueIf: () => true, onSkip: () => {} }));
    assert.equal(await env.db.$count(env.schema.messages), before);
  } finally {
    await env.db.execute(sql`DROP TRIGGER reject_job ON jobs`);
  }
});
