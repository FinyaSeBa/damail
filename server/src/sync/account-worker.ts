import { and, eq, gte, inArray, notInArray, sql } from 'drizzle-orm';
import type { FetchMessageObject, ImapFlow, MailboxObject } from 'imapflow';
import { config, pollIntervalMsOf } from '../config.js';
import { db } from '../db/index.js';
import { accounts, folders, messages, removedMessages, type Folder, type RemovedMessage } from '../db/schema.js';
import { accountCredentials, isReauthRequired } from '../services/oauth.js';
import { proxyUrlById } from '../services/proxy.js';
import { bus, newMessagesEvent } from '../lib/events.js';
import { ingestMessage } from '../services/ingest.js';
import { removedIn, removeMissing } from '../services/removed-messages.js';
import { isRecentMessage, onNewMessage } from '../services/pipeline.js';
import { movedSince, moveMark } from '../lib/moving.js';
import { createImapClient, describeImapError, fillSpecialUse } from './imap.js';
import { arrivalPolicy, autoSyncFolders, type SyncPhase, isGmailAllMail, newFolderSync, refreshUnread, StatusReporter } from './status.js';
import { L } from '../i18n/index.js';
import { errorMessage, isMessageDataError } from '../lib/db-errors.js';

const BATCH = 25;
const TRUNCATED_BYTES = 2 * 1024 * 1024;
const FLAG_WINDOW = 500;
/** Gmail 的归档搜索会带上自己发出的邮件，这里去掉 */
const ARCHIVED_QUERY = 'in:archive -in:sent';
/** 查询服务器之后移动过的邮件，查询结果对它们已经不准 */
const notMovedSince = (mark: number) => sql`${messages.id} <> ALL(${sql.param(movedSince(mark))}::int[])`;
// 垃圾邮件没有 IDLE 推送，每分钟用 STATUS 看一眼（验证码常被误判进垃圾邮件，不能等 pollInterval）
const JUNK_POLL_MS = 60_000;

type SyncKind = 'none' | 'inbox' | 'all';
const rank: Record<SyncKind, number> = { none: 0, inbox: 1, all: 2 };

/**
 * 每个邮箱账户一个常驻 worker：
 * - 维持一条 IMAP 连接，选中 INBOX 后由 imapflow 自动 IDLE，收到 EXISTS 立即增量同步
 * - 垃圾邮件每分钟用 STATUS 检查一次，有新邮件和收件箱一样进入自动化流程
 * - 其他文件夹按 pollInterval 轮询；断线指数退避重连
 * - 同步连接全程以 EXAMINE（只读）打开文件夹；标记、移动、APPEND 等写操作走 imap-writer 的独立连接
 */
export class AccountWorker {
  private client: ImapFlow | null = null;
  private abort = new AbortController();
  private loopPromise: Promise<void> | null = null;
  private pending: SyncKind = 'none';
  private draining: Promise<void> | null = null;
  private pollTimer: NodeJS.Timeout | null = null;
  private junkTimer: NodeJS.Timeout | null = null;
  private wakeBackoff: (() => void) | null = null;
  private retryNow = false;
  private inboxPath = 'INBOX';
  /** 最近一次同步成功时用的连接 */
  private syncedClient: ImapFlow | null = null;
  /** 上次同步垃圾邮件时的 UIDNEXT，STATUS 返回的值变了才去同步 */
  private junkUidNext: number | undefined;
  /** 服务器有、本地没有，但不用补的 UID（早于同步范围，或数据有问题无法入库），按文件夹记录，免得每轮重查 */
  private skippedUids = new Map<number, Set<number>>();

  constructor(readonly accountId: number) {
    this.status = new StatusReporter(accountId);
  }

  start() {
    this.loopPromise = this.loop();
  }

  async stop() {
    this.abort.abort();
    this.clearTimers();
    const client = this.client;
    this.client = null;
    if (client) await client.logout().catch(() => client.close());
    await this.draining;
    await this.loopPromise?.catch(() => {});
  }

  private status: StatusReporter;

  requestSync(kind: Exclude<SyncKind, 'none'>) {
    if (rank[kind] > rank[this.pending]) this.pending = kind;
    if (this.wakeBackoff) {
      // 断线或出错后正在退避等待时，手动同步直接唤醒重连
      this.wakeBackoff();
      return;
    }
    if (!this.draining && this.client?.usable) {
      this.draining = this.drain().finally(() => (this.draining = null));
    } else if (!this.client?.usable) {
      // 刚出错准备进入退避时记下唤醒标记，避免错过 sleepBackoff
      this.retryNow = true;
    }
  }

  /** 退避等待；stop() 或手动点击「立即同步」时会提前唤醒 */
  private sleepBackoff(ms: number) {
    if (this.abort.signal.aborted) return Promise.resolve();
    return new Promise<void>((resolve) => {
      const done = () => {
        if (this.wakeBackoff === done) this.wakeBackoff = null;
        clearTimeout(t);
        this.abort.signal.removeEventListener('abort', done);
        resolve();
      };
      const t = setTimeout(done, ms);
      this.abort.signal.addEventListener('abort', done, { once: true });
      this.wakeBackoff = done;
    });
  }

  private clearTimers() {
    if (this.pollTimer) clearInterval(this.pollTimer);
    if (this.junkTimer) clearInterval(this.junkTimer);
    this.pollTimer = this.junkTimer = null;
  }

  private setStatus(status: string, error: string | null = null) {
    return this.status.set(status, error);
  }

  private async loop() {
    let backoff = 0;
    while (!this.abort.signal.aborted) {
      const account = await db.query.accounts.findFirst({ where: eq(accounts.id, this.accountId) });
      if (!account || !account.enabled) {
        if (account) await this.setStatus('disabled');
        return;
      }
      this.syncDays = account.syncSinceDays;
      this.retryNow = false;
      try {
        await this.setStatus('connecting');
        const client = createImapClient({
          host: account.imapHost,
          port: account.imapPort,
          secure: account.imapSecure,
          username: account.username,
          ...(await accountCredentials(account)),
          proxy: await proxyUrlById(account.proxyId),
        });
        this.client = client;
        // 取凭证、查代理期间可能已被 stop()：那时 this.client 还是空的，stop() 关不到这个连接，这里自己关掉退出，免得 stop() 一直等 close
        if (this.abort.signal.aborted) {
          client.close();
          this.client = null;
          return;
        }
        const closed = new Promise<void>((resolve) => client.once('close', () => resolve()));
        client.on('error', (err) => console.warn(`[sync:${this.accountId}] ${describeImapError(err)}`));
        client.on('exists', (ev) => {
          if (ev.path !== this.inboxPath) return;
          console.log(`[sync:${this.accountId}] 收到推送：${ev.path} ${ev.prevCount} -> ${ev.count}`);
          this.requestSync('inbox');
        });
        client.on('expunge', (ev) => {
          if (ev.path === this.inboxPath) this.requestSync('inbox');
        });
        client.on('flags', (ev) => void this.onFlags(ev.path, ev.uid, ev.flags));

        await client.connect();
        backoff = 0;
        this.retryNow = false;
        this.requestSync('all');
        this.pollTimer = setInterval(() => this.requestSync('all'), pollIntervalMsOf(account));
        this.junkTimer = setInterval(() => void this.pollJunk(), JUNK_POLL_MS);
        await closed;
        this.clearTimers();
        if (!this.abort.signal.aborted) await this.setStatus('connecting', L('连接已断开，正在重连', 'Connection lost; reconnecting'));
      } catch (err) {
        const message = describeImapError(err);
        console.warn(`[sync:${this.accountId}] ${message}`);
        this.clearTimers();
        this.client?.close();
        if (!this.abort.signal.aborted) await this.setStatus('error', message);
        if (isReauthRequired(err)) {
          // 授权已彻底失效，退出重连循环等待重新授权
          this.client = null;
          return;
        }
      }
      this.client = null;
      if (this.abort.signal.aborted) return;
      if (this.retryNow) {
        this.retryNow = false;
        continue;
      }
      backoff = Math.min(backoff ? backoff * 2 : 5_000, 5 * 60_000);
      await this.sleepBackoff(backoff);
    }
  }

  private async drain() {
    while (this.pending !== 'none' && this.client?.usable) {
      const client = this.client;
      const kind = this.pending;
      this.pending = 'none';
      try {
        await this.setStatus('syncing');
        if (kind === 'all') await this.syncAll();
        else await this.syncInbox();
        this.syncedClient = client;
        await this.setStatus('idle');
      } catch (err) {
        const message = describeImapError(err);
        console.warn(`[sync:${this.accountId}] 同步失败: ${message}`);
        // 有些服务端（如 QQ 邮箱）会定期断开长连接：同步成功过的连接断了直接重连，不算异常；
        // 还没同步成功就断开、或者重连失败，照常报错
        const dropped = this.syncedClient === client && ['NoConnection', 'EConnectionClosed'].includes((err as { code?: string }).code ?? '');
        if (!dropped) await this.setStatus('error', message);
        // 关闭连接交给 loop 重连，避免连接处于未知状态
        client.close();
        return;
      }
    }
  }

  private async syncAll() {
    const client = this.client!;
    const list = await this.refreshFolders(client);
    for (const folder of list.filter((f) => f.syncEnabled)) {
      await this.syncFolder(client, folder, true);
    }
    await this.syncArchived(client);
    await this.selectInbox(client);
  }

  private async syncInbox() {
    const client = this.client!;
    const inbox = await db.query.folders.findFirst({
      where: and(eq(folders.accountId, this.accountId), eq(folders.path, this.inboxPath)),
    });
    const removed = inbox?.syncEnabled ? await this.syncFolder(client, inbox, true) : 0;
    // 收件箱里少了邮件，可能是在别处归档了，不用等下一轮全量同步
    if (removed) await this.syncArchived(client);
    const junk = await this.junkWithNewMail(client);
    if (junk) await this.syncFolder(client, junk, false);
    await this.selectInbox(client);
  }

  /** 垃圾邮件有新邮件时才排一次收件箱同步（会顺带同步垃圾邮件），没变化不切换「同步中」 */
  private async pollJunk() {
    const client = this.client;
    if (!client?.usable || this.draining) return;
    try {
      if (await this.junkWithNewMail(client)) this.requestSync('inbox');
    } catch (err) {
      console.warn(`[sync:${this.accountId}] 检查垃圾邮件失败: ${describeImapError(err)}`);
    }
  }

  /** 用 STATUS 检查垃圾邮件文件夹的 UIDNEXT，变了就返回这个文件夹；首次回溯交给全量同步 */
  private async junkWithNewMail(client: ImapFlow): Promise<Folder | null> {
    const junk = await db.query.folders.findFirst({
      where: and(eq(folders.accountId, this.accountId), eq(folders.specialUse, '\\Junk')),
    });
    if (!junk?.syncEnabled || junk.lastUid === 0) return null;
    const st = await client.status(junk.path, { uidNext: true });
    return st && st.uidNext !== undefined && st.uidNext !== this.junkUidNext ? junk : null;
  }

  /** 让连接停在 INBOX 上，imapflow 空闲时会自动发 IDLE */
  private async selectInbox(client: ImapFlow) {
    const lock = await client.getMailboxLock(this.inboxPath, { readOnly: true });
    const exists = (client.mailbox as MailboxObject).exists;
    lock.release();
    // 选中其他文件夹期间收不到收件箱的推送，数量变了就再同步一次，不用等下一轮
    const inbox = await db.query.folders.findFirst({
      where: and(eq(folders.accountId, this.accountId), eq(folders.path, this.inboxPath)),
    });
    if (inbox?.syncEnabled && inbox.totalCount !== exists) this.requestSync('inbox');
  }

  private async refreshFolders(client: ImapFlow): Promise<Folder[]> {
    const listed = fillSpecialUse((await client.list()).filter((f) => !f.flags.has('\\Noselect') && !f.flags.has('\\NonExistent')));
    const inbox = listed.find((f) => f.specialUse === '\\Inbox' || f.path.toUpperCase() === 'INBOX');
    if (inbox) this.inboxPath = inbox.path;

    const auto = await autoSyncFolders(this.accountId);
    for (const f of listed) {
      await db
        .insert(folders)
        .values({
          accountId: this.accountId,
          path: f.path,
          name: f.name,
          delimiter: f.delimiter,
          specialUse: f.specialUse ?? null,
          ...newFolderSync('imap', f, auto),
        })
        .onConflictDoUpdate({
          target: [folders.accountId, folders.path],
          set: { name: f.name, delimiter: f.delimiter, specialUse: f.specialUse ?? null },
        });
    }
    const paths = listed.map((f) => f.path);
    if (paths.length) {
      await db.delete(folders).where(and(eq(folders.accountId, this.accountId), notInArray(folders.path, paths)));
    }
    return db.query.folders.findMany({ where: eq(folders.accountId, this.accountId) });
  }

  /** 返回这次删掉的本地邮件数（服务器上已删除或移走的） */
  private async syncFolder(client: ImapFlow, folder: Folder, reconcile: boolean): Promise<number> {
    let removed = 0;
    const lock = await client.getMailboxLock(folder.path, { readOnly: true });
    try {
      const mb = client.mailbox as MailboxObject;
      let lastUid = folder.lastUid;
      let modseq = folder.highestModseq;

      // 空邮箱完成首次同步时没有 UID。非空邮箱的零游标可能是中断或扩大同步范围后的回溯。
      let phase: SyncPhase = 'initial';
      if (folder.uidValidity === mb.uidValidity) {
        if (lastUid !== 0 || folder.totalCount === 0) phase = 'incremental';
      } else if (folder.uidValidity !== null) {
        phase = 'reset';
        // UIDVALIDITY 变化：服务器重建了文件夹，本地缓存全部作废
        await db.delete(messages).where(eq(messages.folderId, folder.id));
        await db.delete(removedMessages).where(eq(removedMessages.folderId, folder.id));
        this.skippedUids.delete(folder.id);
        lastUid = 0;
        modseq = null;
      }

      let maxUid = lastUid;
      if (mb.exists > 0) {
        // 搜索前记下边界，避免下载期间新到的邮件被跳过。
        const uidNext = mb.uidNext;
        let uids: number[] = [];
        if (lastUid === 0) {
          const query = this.syncDays === 0 ? { all: true } : { since: new Date(Date.now() - this.syncDays * 86400_000) };
          const result = await client.search(query, { uid: true });
          if (!result) throw new Error(L('首次同步搜索失败', 'Initial sync search failed'));
          uids = result;
        } else {
          // 不能用 mb.uidNext 判断：邮箱保持选中时它不会随 EXISTS 更新
          uids = ((await client.search({ uid: `${lastUid + 1}:*` }, { uid: true })) as number[] | false) || [];
          uids = uids.filter((u) => u > lastUid);
        }
        const started = Date.now();
        const done = await this.downloadNew(client, folder, uids, phase);
        // 中途被停止时不推进 lastUid，下次从头补齐（已入库的会跳过）
        if (done) {
          for (const u of uids) if (u > maxUid) maxUid = u;
          // 即使所有邮件都早于同步窗口，下次也应从本轮回溯的边界开始增量同步。
          if (lastUid === 0 && uidNext) maxUid = Math.max(maxUid, uidNext - 1);
        }
        if (uids.length) {
          const secs = ((Date.now() - started) / 1000).toFixed(1);
          console.log(`[sync:${this.accountId}] ${folder.path}: ${uids.length} 封待同步，${done ? '完成' : '已中断'}，用时 ${secs}s`);
        }
      }

      const hasLocal = await db.$count(messages, eq(messages.folderId, folder.id));
      if (hasLocal) await this.syncFlags(client, folder, mb, modseq);
      // 本地已经空了也要核对：可能是服务器漏报了整个文件夹
      if (reconcile) removed = await this.reconcile(client, folder, maxUid);
      if (hasLocal && isGmailAllMail(folder)) await this.markArchived(client, folder);

      const unread = await db.$count(messages, and(eq(messages.folderId, folder.id), eq(messages.seen, false)));
      await db
        .update(folders)
        .set({
          uidValidity: mb.uidValidity,
          lastUid: maxUid,
          highestModseq: mb.highestModseq ?? null,
          totalCount: mb.exists,
          unreadCount: unread,
          lastSyncAt: new Date(),
        })
        .where(eq(folders.id, folder.id));
      // 刚选中的文件夹 uidNext 是准的
      if (folder.specialUse === '\\Junk') this.junkUidNext = mb.uidNext;
      return removed;
    } finally {
      lock.release();
    }
  }

  /**
   * Gmail 只同步已归档的邮件，不下载整个「所有邮件」。邮件归档时在「所有邮件」里 UID 不变，按 UID 增量发现不了，
   * 所以每次都向服务器搜索。不改 lastUid，以后开启整个文件夹的同步时照常从头补齐
   */
  private async syncArchived(client: ImapFlow) {
    const list = await db.query.folders.findMany({ where: and(eq(folders.accountId, this.accountId), eq(folders.syncArchived, true)) });
    // 整个文件夹已经在同步时，由 syncFolder 标记
    const folder = list.find((f) => !f.syncEnabled && isGmailAllMail(f));
    if (!folder || !client.capabilities.has('X-GM-EXT-1')) return;
    const lock = await client.getMailboxLock(folder.path, { readOnly: true });
    try {
      const mb = client.mailbox as MailboxObject;
      const rebuilt = folder.uidValidity !== null && folder.uidValidity !== mb.uidValidity;
      if (rebuilt) await db.delete(messages).where(eq(messages.folderId, folder.id));

      const since = this.syncDays === 0 ? {} : { since: new Date(Date.now() - this.syncDays * 86400_000) };
      const uids = await client.search({ gmraw: ARCHIVED_QUERY, ...since }, { uid: true });
      if (!uids) {
        console.warn(`[sync:${this.accountId}] ${folder.path}: 服务器拒绝搜索，跳过本次归档邮件同步`);
        return;
      }
      const local = await db.select({ uid: messages.uid }).from(messages).where(eq(messages.folderId, folder.id));
      const have = new Set(local.map((r) => r.uid));
      if (!(await this.downloadNew(client, folder, uids.filter((u) => !have.has(u)), 'incremental'))) return;

      if (have.size && !rebuilt) await this.syncFlags(client, folder, mb, folder.highestModseq);
      await this.markArchived(client, folder);
      await db
        .update(folders)
        .set({
          uidValidity: mb.uidValidity,
          ...(rebuilt ? { lastUid: 0 } : {}),
          highestModseq: mb.highestModseq ?? null,
          totalCount: mb.exists,
          lastSyncAt: new Date(),
        })
        .where(eq(folders.id, folder.id));
      await refreshUnread([folder.id]);
    } finally {
      lock.release();
    }
  }

  /** 按服务器的搜索结果更新归档标记。只同步已归档的邮件时，移回收件箱或删除的直接去掉本地这份 */
  private async markArchived(client: ImapFlow, folder: Folder) {
    const [{ min } = { min: null }] = await db
      .select({ min: sql<number | null>`min(${messages.uid})` })
      .from(messages)
      .where(eq(messages.folderId, folder.id));
    if (min === null || !client.capabilities.has('X-GM-EXT-1')) return;
    // 不限时间范围：同步过的邮件变旧以后仍然是已归档
    const mark = moveMark();
    const uids = await client.search({ uid: `${min}:*`, gmraw: ARCHIVED_QUERY }, { uid: true });
    // 服务器拒绝搜索不代表没有已归档的邮件，保持现状
    if (!uids) return;
    const inFolder = eq(messages.folderId, folder.id);
    const isArchived = sql`${messages.uid} = ANY(${sql.param(uids)}::bigint[])`;
    const added = await db.update(messages).set({ archived: true }).where(and(inFolder, eq(messages.archived, false), isArchived));
    const gone = and(inFolder, eq(messages.archived, true), sql`NOT ${isArchived}`);
    const dropped = folder.syncEnabled ? await db.update(messages).set({ archived: false }).where(gone) : await db.delete(messages).where(and(gone, notMovedSince(mark)));
    if (added.rowCount || dropped.rowCount) bus.publish({ type: 'messages.updated', accountId: this.accountId, folderId: folder.id });
  }

  private syncDays = 90;

  /** 新邮件从新到旧分批下载，首次回溯时最新邮件最先可见；已入库的 UID 会跳过，中断后可续传 */
  private async downloadNew(client: ImapFlow, folder: Folder, uids: number[], phase: SyncPhase, removed?: Map<number, RemovedMessage>): Promise<boolean> {
    if (!uids.length) return true;
    const { notify, automate } = arrivalPolicy('imap', folder, phase);
    const sorted = [...uids].sort((a, b) => b - a);
    for (let i = 0; i < sorted.length; i += BATCH) {
      if (this.abort.signal.aborted) return false;
      let batch = sorted.slice(i, i + BATCH);
      const existing = await db
        .select({ uid: messages.uid })
        .from(messages)
        .where(and(eq(messages.folderId, folder.id), inArray(messages.uid, batch)));
      const have = new Set(existing.map((r) => r.uid));
      batch = batch.filter((u) => !have.has(u));
      if (!batch.length) continue;

      const meta = await client.fetchAll(batch, { uid: true, size: true }, { uid: true });
      const small = meta.filter((m) => (m.size ?? 0) <= config.maxMessageBytes).map((m) => m.uid);
      const large = meta.filter((m) => (m.size ?? 0) > config.maxMessageBytes).map((m) => m.uid);

      // 注意：不能在 fetch 迭代过程中发其他 IMAP 命令，所以先收集再入库
      const fetched: Array<{ msg: FetchMessageObject; truncated: boolean }> = [];
      const query = { uid: true, flags: true, internalDate: true, size: true, threadId: true };
      if (small.length) {
        for (const msg of await client.fetchAll(small, { ...query, source: true }, { uid: true }))
          fetched.push({ msg, truncated: false });
      }
      if (large.length) {
        for (const msg of await client.fetchAll(large, { ...query, source: { maxLength: TRUNCATED_BYTES } }, { uid: true }))
          fetched.push({ msg, truncated: true });
      }

      const incoming = [];
      for (const { msg, truncated } of fetched) {
        if (!msg.source) continue;
        // 邮件数据本身有问题（重试也会失败）时只跳过这一封，否则后面的新邮件永远进不来；
        // 其他错误（数据库断开、磁盘写满等）照常抛出，中断本次同步、不推进 lastUid，下次重试
        const before = removed?.get(msg.uid);
        let row: Awaited<ReturnType<typeof ingestMessage>>;
        try {
          row = await ingestMessage({
            accountId: this.accountId,
            folderId: folder.id,
            uid: msg.uid,
            source: msg.source,
            flags: msg.flags ?? new Set(),
            internalDate: msg.internalDate,
            size: msg.size,
            truncated,
            gmThreadId: client.capabilities.has('X-GM-EXT-1') ? msg.threadId : undefined,
            removed: before,
          });
        } catch (err) {
          if (!isMessageDataError(err)) throw err;
          console.warn(`[sync:${this.accountId}] ${folder.path} uid=${msg.uid} 邮件数据无法入库，已跳过：`, errorMessage(err));
          this.skip(folder.id, [msg.uid]);
          continue;
        }
        // 重新出现的邮件之前已经处理过，不再提醒和执行规则
        if (before) continue;
        if (notify && row.inserted && !row.seen && isRecentMessage(row.date)) incoming.push(row);
        if (automate && row.inserted) await onNewMessage(row.id, row.date);
      }
      bus.publish(newMessagesEvent('imap', folder, fetched.length, incoming));
    }
    return true;
  }

  private async syncFlags(client: ImapFlow, folder: Folder, mb: MailboxObject, modseq: bigint | null) {
    let changed: FetchMessageObject[] = [];
    if (mb.highestModseq && modseq) {
      if (mb.highestModseq === modseq) return;
      changed = await client.fetchAll('1:*', { uid: true, flags: true }, { uid: true, changedSince: modseq });
    } else if (mb.exists > 0) {
      // 不支持 CONDSTORE：只刷新最近 N 封的标记
      changed = await client.fetchAll(`${Math.max(1, mb.exists - FLAG_WINDOW + 1)}:*`, { uid: true, flags: true });
    }
    let updated = 0;
    for (const m of changed) {
      if (m.flags) updated += await this.applyFlags(folder.id, m.uid, m.flags);
    }
    if (updated) {
      await refreshUnread([folder.id]);
      bus.publish({ type: 'messages.updated', accountId: this.accountId, folderId: folder.id });
    }
  }

  private async applyFlags(folderId: number, uid: number, flagSet: Set<string>): Promise<number> {
    const flags = [...flagSet];
    const seen = flags.includes('\\Seen');
    const flagged = flags.includes('\\Flagged');
    const answered = flags.includes('\\Answered');
    const res = await db
      .update(messages)
      .set({ flags, seen, flagged, answered })
      .where(
        and(
          eq(messages.folderId, folderId),
          eq(messages.uid, uid),
          sql`(${messages.seen} <> ${seen} OR ${messages.flagged} <> ${flagged} OR ${messages.answered} <> ${answered})`,
        ),
      );
    return res.rowCount ?? 0;
  }

  private async onFlags(path: string, uid: number | undefined, flags: Set<string>) {
    if (!uid) return;
    const folder = await db.query.folders.findFirst({
      where: and(eq(folders.accountId, this.accountId), eq(folders.path, path)),
    });
    // 在别的客户端读了邮件，服务器实时推送过来：未读数要跟着变
    if (folder && (await this.applyFlags(folder.id, uid, flags))) {
      await refreshUnread([folder.id]);
      bus.publish({ type: 'messages.updated', accountId: this.accountId, folderId: folder.id });
    }
  }

  private skip(folderId: number, uids: number[]) {
    const set = this.skippedUids.get(folderId) ?? new Set();
    for (const u of uids) set.add(u);
    this.skippedUids.set(folderId, set);
  }

  /**
   * 和服务器核对 lastUid 以内的邮件，返回移除的数量：
   * - 本地有、服务器没有的，视为已删除或移走
   * - 服务器有、本地没有的，补下载。服务器会暂时漏报邮件，增量同步只看新的 UID，不补就再也不会回来
   */
  private async reconcile(client: ImapFlow, folder: Folder, lastUid: number): Promise<number> {
    const [{ min } = { min: null }] = await db
      .select({ min: sql<number | null>`min(${messages.uid})` })
      .from(messages)
      .where(eq(messages.folderId, folder.id));
    const before = await removedIn(folder.id);
    if (min === null && !before.size) return 0;
    const from = [...before.keys()].reduce((a, b) => Math.min(a, b), min === null ? Infinity : Number(min));
    const mark = moveMark();
    const serverUids = await client.search({ uid: `${from}:*` }, { uid: true });
    // 服务器拒绝搜索（NO / BAD）时 imapflow 返回 false，不代表文件夹是空的
    if (!serverUids) {
      console.warn(`[sync:${this.accountId}] ${folder.path}: 服务器拒绝搜索，跳过本次核对`);
      return 0;
    }
    const removed = await removeMissing(
      and(
        eq(messages.folderId, folder.id),
        gte(messages.uid, from),
        // 以单个数组参数传入，避免 UID 很多时超出 PG 参数上限
        sql`${messages.uid} <> ALL(${sql.param(serverUids)}::bigint[])`,
        notMovedSince(mark),
      )!,
    );
    if (removed) {
      console.log(`[sync:${this.accountId}] ${folder.path}: 服务器上少了 ${removed} 封，已从本地移除`);
      bus.publish({ type: 'messages.updated', accountId: this.accountId, folderId: folder.id });
    }
    await this.refill(client, folder, serverUids.filter((u) => u >= from && u <= lastUid), before);
    return removed;
  }

  /** 补下载服务器有、本地没有的邮件。之前移除过的直接补，其余的只补同步范围内的 */
  private async refill(client: ImapFlow, folder: Folder, serverUids: number[], before: Map<number, RemovedMessage>) {
    const local = await db.select({ uid: messages.uid }).from(messages).where(eq(messages.folderId, folder.id));
    const have = new Set(local.map((r) => r.uid));
    const skipped = this.skippedUids.get(folder.id);
    const missing = serverUids.filter((u) => !have.has(u) && !skipped?.has(u));
    if (!missing.length) return;
    let uids = missing;
    const unknown = missing.filter((u) => !before.has(u));
    if (unknown.length && this.syncDays !== 0) {
      const range = `${unknown.reduce((a, b) => Math.min(a, b))}:${unknown.reduce((a, b) => Math.max(a, b))}`;
      const recent = await client.search({ uid: range, since: new Date(Date.now() - this.syncDays * 86400_000) }, { uid: true });
      const inRange = new Set(recent || []);
      // 搜索被拒绝时留到下一轮
      if (recent) this.skip(folder.id, unknown.filter((u) => !inRange.has(u)));
      uids = missing.filter((u) => before.has(u) || inRange.has(u));
    }
    if (!uids.length) return;
    console.log(`[sync:${this.accountId}] ${folder.path}: 补下载 ${uids.length} 封本地缺少的邮件`);
    await this.downloadNew(client, folder, uids, 'incremental', before);
  }
}
