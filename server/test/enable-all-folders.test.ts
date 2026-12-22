import assert from 'node:assert/strict';
import { after, before, test } from 'node:test';
import { eq } from 'drizzle-orm';
import { Browser, PASSWORD, setup, type Env } from './helpers.js';

let env: Env;
let web: Browser;
const headers = { 'content-type': 'application/json', 'x-damail': '1' };

before(async () => {
  env = await setup();
  web = new Browser(env.base);
  const res = await web.request('/api/auth/login', { method: 'POST', headers, body: JSON.stringify({ username: 'alice', password: PASSWORD }) });
  assert.equal(res.status, 200);
});
after(() => env?.close());

const enableAll = (id: number, init: RequestInit = {}) =>
  web.request(`/api/admin/accounts/${id}/folders/enable-all`, { method: 'POST', headers, ...init });

test('全部开启只影响该邮箱，并跳过汇总文件夹', async () => {
  const { folders } = env.schema;
  const { work, home } = env.accounts;
  const add = (accountId: number, path: string, specialUse: string | null = null) => ({
    accountId, path, name: path.split('/').at(-1)!, delimiter: '/', specialUse, syncEnabled: false,
  });
  await env.db.insert(folders).values([
    add(work.id, 'A'), add(work.id, 'A/a'), add(work.id, '[Archive]', '\\Archive'),
    add(work.id, '[Gmail]/All Mail', '\\All'), add(work.id, '[Gmail]/Starred', '\\Flagged'), add(work.id, '[Gmail]/Important'),
    add(home.id, 'B'),
  ]);
  const off = async () =>
    (await env.db.select({ path: folders.path }).from(folders).where(eq(folders.syncEnabled, false))).map((f) => f.path).sort();
  const others = (await off()).filter((p) => !['A', 'A/a', '[Archive]'].includes(p));

  const res = await enableAll(work.id);
  assert.equal(res.status, 200);
  // A、A/a、[Archive]，加上 Gmail 已归档的邮件
  assert.deepEqual(await res.json(), { enabled: 4 });
  const gmail = await env.db.query.folders.findFirst({ where: eq(folders.path, '[Gmail]/All Mail') });
  assert.deepEqual([gmail!.syncEnabled, gmail!.syncArchived], [false, true]);
  assert.deepEqual(await off(), others);
  for (const p of ['B', '[Gmail]/All Mail', '[Gmail]/Starred', '[Gmail]/Important']) assert.ok(others.includes(p), p);
  assert.deepEqual(await (await enableAll(work.id)).json(), { enabled: 0 });

  const list = (await (await web.request('/api/v1/folders')).json()) as { path: string; delimiter: string | null }[];
  assert.equal(list.find((f) => f.path === 'A/a')?.delimiter, '/');
});

test('邮箱不存在返回 404，API Key 不能调用', async () => {
  assert.equal((await enableAll(999_999)).status, 404);
  const res = await new Browser(env.base).request(`/api/admin/accounts/${env.accounts.work.id}/folders/enable-all`, {
    method: 'POST', headers: { ...headers, authorization: `Bearer ${env.apiKey.value}` },
  });
  assert.equal(res.status, 401);
});
