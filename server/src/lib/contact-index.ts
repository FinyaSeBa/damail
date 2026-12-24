import { onDataWrite } from './data-cache.js';
import { SuffixRadixTree } from './radix-tree.js';

export type ContactEntry = {
  address: string;
  /** 这个地址用过的名字，常用的在前 */
  names: string[];
  alias: string | null;
  n: number;
};

/** 按往来次数排好序的联系人；地址、名字、备注名里包含关键词（不分大小写）就算匹配 */
export class ContactIndex {
  private readonly keys: string[][];
  private readonly tree = new SuffixRadixTree(6, 20);

  constructor(private readonly entries: ContactEntry[]) {
    this.keys = entries.map((e) => [e.address, ...e.names, ...(e.alias ? [e.alias] : [])].map((k) => k.toLowerCase()));
    this.keys.forEach((keys, id) => keys.forEach((k) => this.tree.add(id, k)));
  }

  search(q: string, limit: number) {
    const needle = q.toLowerCase();
    // 短关键词直接查树；更长的或要的更多时按排名顺序扫一遍，够数就停
    let ids = this.tree.search(needle, limit);
    if (!ids) {
      ids = [];
      for (let id = 0; id < this.keys.length && ids.length < limit; id++) if (this.keys[id]!.some((k) => k.includes(needle))) ids.push(id);
    }
    return ids.map((id) => {
      const { address, names, alias } = this.entries[id]!;
      // 关键词匹配到某个旧名字时显示那个名字，否则显示最常用的
      const name = names.find((x) => x.toLowerCase().includes(needle)) ?? names[0];
      // alias 是用户的备注名，只用于显示；收件人地址仍用 name（对方看到的名字）
      return { name, address, ...(alias ? { alias } : {}) };
    });
  }
}

type Cached = { index: Promise<ContactIndex>; builtAt: number; stale: boolean };
const cache = new Map<string, Cached>();
const REFRESH_MIN_MS = 30_000;
const MAX_AGE_MS = 600_000;

// 删邮件、删邮箱、改备注名：下次联想必须看到结果。新来信、改已发送：先用旧的，后台重建
const DROP = /\b(?:delete\s+from|truncate(?:\s+table)?|insert\s+into|update)\s+"?contact_aliases\b|\b(?:delete\s+from|truncate(?:\s+table)?)\s+"?(?:messages|accounts|folders)\b/i;
const REFRESH = /\binsert\s+into\s+"?messages\b/i;
onDataWrite((statement) => {
  if (DROP.test(statement)) cache.clear();
  else if (REFRESH.test(statement)) for (const entry of cache.values()) entry.stale = true;
});

/**
 * 每次按键都汇总全部邮件太慢，联系人索引缓存在内存里。
 * 新邮件带来的变化晚几十秒出现在联想里没有影响，所以先返回旧索引、后台重建，输入时不用等
 */
export function contactIndex(key: string, load: () => Promise<ContactEntry[]>): Promise<ContactIndex> {
  const hit = cache.get(key);
  const age = hit ? Date.now() - hit.builtAt : Infinity;
  if (hit && !(age > MAX_AGE_MS || (hit.stale && age > REFRESH_MIN_MS))) return hit.index;
  const next: Cached = { index: load().then((rows) => new ContactIndex(rows)), builtAt: Date.now(), stale: false };
  if (hit) {
    // 重建期间继续用旧的
    hit.builtAt = Date.now();
    hit.stale = false;
    next.index.then(
      () => cache.get(key) === hit && cache.set(key, next),
      () => (hit.stale = true),
    );
    return hit.index;
  }
  cache.set(key, next);
  if (cache.size > 20) cache.delete(cache.keys().next().value!);
  next.index.catch(() => cache.get(key) === next && cache.delete(key));
  return next.index;
}
