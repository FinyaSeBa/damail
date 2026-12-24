import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { ContactIndex, type ContactEntry } from '../src/lib/contact-index.js';
import { cached, noteStatement } from '../src/lib/data-cache.js';
import { SuffixRadixTree } from '../src/lib/radix-tree.js';

// 固定种子，失败能复现
let seed = 1;
const random = (n: number) => (seed = (seed * 48271) % 2147483647) % n;
const word = (max: number) => Array.from({ length: 1 + random(max) }, () => 'abc.@张 '[random(7)]).join('');

describe('压缩前缀树', () => {
  test('结果和逐个子串匹配一致', () => {
    for (let round = 0; round < 30; round++) {
      const rows = Array.from({ length: 1 + random(80) }, () => [word(12), word(12)]);
      const tree = new SuffixRadixTree(6, 5);
      rows.forEach((keys, id) => keys.forEach((k) => tree.add(id, k)));
      for (let i = 0; i < 100; i++) {
        const q = word(6);
        const expected = rows.flatMap((keys, id) => (keys.some((k) => k.includes(q)) ? [id] : [])).slice(0, 5);
        assert.deepEqual(tree.search(q, 5), expected, `query ${JSON.stringify(q)}`);
      }
    }
  });

  test('超出深度或条数时交给调用方', () => {
    const tree = new SuffixRadixTree(3, 2);
    tree.add(0, 'abcdef');
    assert.equal(tree.search('abcd', 1), null);
    assert.equal(tree.search('a', 3), null);
    assert.throws(() => (tree.add(1, 'x'), tree.add(0, 'y')));
  });

  test('联系人：长关键词、旧名字、备注名都能匹配', () => {
    const entries: ContactEntry[] = [
      { address: 'alice@example.test', names: ['Alice', 'Ally Former'], alias: null, n: 9 },
      { address: 'bob@example.test', names: [], alias: '老王', n: 3 },
    ];
    const index = new ContactIndex(entries);
    assert.deepEqual(index.search('EXAMPLE.TEST', 10).map((r) => r.address), ['alice@example.test', 'bob@example.test']);
    assert.equal(index.search('former', 10)[0]!.name, 'Ally Former');
    assert.deepEqual(index.search('老王', 10), [{ name: undefined, address: 'bob@example.test', alias: '老王' }]);
    assert.deepEqual(index.search('nobody', 10), []);
  });
});

describe('读缓存', () => {
  test('相同版本只算一次，相关表写入和事务提交后失效', async () => {
    let calls = 0;
    const get = () => cached('k', 60_000, async () => ++calls);
    assert.deepEqual(await Promise.all([get(), get()]), [1, 1]);
    const client = {};
    noteStatement(client, 'select * from messages for update');
    noteStatement(client, 'insert into "audit_logs" values ($1)');
    assert.equal(await get(), 1);
    noteStatement(client, 'update "messages" set "seen" = $1');
    assert.equal(await get(), 2);
    // 提交前算出的结果，提交后作废
    noteStatement(client, 'commit');
    assert.equal(await get(), 3);
    noteStatement(client, 'commit');
    assert.equal(await get(), 3);
  });

  test('失败的结果不缓存', async () => {
    await assert.rejects(cached('bad', 60_000, () => Promise.reject(new Error('x'))));
    assert.equal(await cached('bad', 60_000, async () => 1), 1);
  });
});
