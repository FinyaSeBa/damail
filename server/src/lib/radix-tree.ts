/**
 * 压缩前缀树（radix tree），用来做「子串匹配 + 按排名取前 K 个」。
 *
 * 每个字符串的所有后缀（截到 maxDepth 个字符）都插进树里，子串匹配就变成了前缀匹配。
 * 条目必须按排名从高到低依次 add，每个节点只记经过它的前 topK 个条目，
 * 查询只沿树走一遍，耗时只和关键词长度有关，和条目数无关。
 */
type Node = {
  /** 从父节点到这里的整段字符（压缩后的边） */
  edge: string;
  top: number[];
  children: Map<string, Node> | null;
};

export class SuffixRadixTree {
  private readonly root: Node = { edge: '', top: [], children: null };
  private last = -1;

  constructor(
    readonly maxDepth = 8,
    readonly topK = 20,
  ) {}

  /** id 按排名递增（0 排第一）；同一个 id 的多个字符串要连续添加 */
  add(id: number, text: string) {
    if (id < this.last) throw new Error('SuffixRadixTree: ids must be added in rank order');
    this.last = id;
    for (let start = 0; start < text.length; start++) this.insert(text.slice(start, start + this.maxDepth), id);
  }

  /**
   * 包含 query 的条目里排名最靠前的 limit 个。
   * query 超过 maxDepth 或 limit 超过 topK 时树回答不了，返回 null，调用方改用顺序查找。
   */
  search(query: string, limit: number): number[] | null {
    if (!query || query.length > this.maxDepth || limit > this.topK) return null;
    let node = this.root;
    let at = 0;
    while (at < query.length) {
      const next = node.children?.get(query[at]!);
      if (!next) return [];
      const n = Math.min(next.edge.length, query.length - at);
      if (!query.startsWith(next.edge.slice(0, n), at)) return [];
      at += n;
      node = next;
    }
    return node.top.slice(0, limit);
  }

  private remember(node: Node, id: number) {
    if (node.top.length < this.topK && node.top[node.top.length - 1] !== id) node.top.push(id);
  }

  private insert(key: string, id: number) {
    let node = this.root;
    let at = 0;
    while (at < key.length) {
      const first = key[at]!;
      const child: Node | undefined = node.children?.get(first);
      if (!child) {
        (node.children ??= new Map()).set(first, { edge: key.slice(at), top: [id], children: null });
        return;
      }
      let common = 1;
      while (common < child.edge.length && at + common < key.length && child.edge[common] === key[at + common]) common++;
      let next = child;
      if (common < child.edge.length) {
        // 在分叉处拆开这条边
        next = { edge: child.edge.slice(0, common), top: child.top.slice(), children: new Map([[child.edge[common]!, child]]) };
        child.edge = child.edge.slice(common);
        node.children!.set(first, next);
      }
      this.remember(next, id);
      node = next;
      at += common;
    }
  }
}
