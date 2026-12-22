export type ThreadOrder = 'asc' | 'desc';

const KEY = 'damail.threadOrder';

/** 会话内邮件的展示顺序偏好；接口始终按时间正序返回，倒序只在展示层反转。 */
export function readThreadOrder(): ThreadOrder {
  try {
    return localStorage.getItem(KEY) === 'asc' ? 'asc' : 'desc';
  } catch {
    return 'desc';
  }
}

export function writeThreadOrder(order: ThreadOrder) {
  try {
    if (order === 'desc') localStorage.removeItem(KEY);
    else localStorage.setItem(KEY, order);
  } catch {
    // 无痕模式存不了，只在本次打开期间生效
  }
}

/** 反转副本，不改接口缓存里的原数组；同一时刻的邮件按入库 id 保持相对顺序稳定。 */
export function orderMessages<T>(messages: readonly T[], order: ThreadOrder): T[] {
  return order === 'desc' ? [...messages].reverse() : [...messages];
}
