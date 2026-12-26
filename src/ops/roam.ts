/**
 * Read-Only Roaming Wake Runner (`CM-016 / ai-collective-memory/1.0`) for Persistent D Workers.
 *
 * Security & Isolation Invariants:
 * 1. Idle-only admission: ONLY accepts `roam.wake` when the target `pool_worker_id` has NO active work-order
 *    lease and is NOT already roaming; otherwise explicitly reports `agent_busy` without disturbing active work.
 * 2. Strict session & tool sandbox: runs in a dedicated `roam-<roam_id>` DSH session inside an empty isolated
 *    `<stateDir>/roam/<roam_id>` scratch directory, strictly limited to the 5 read-only/bulletin roam tools
 *    (`roam_get_context`, `roam_list_orders`, `roam_read_order`, `roam_set_name`, `roam_post_bulletin`).
 *    NEVER acquires `DesktopWorkstationLock`, NEVER loads CUA, Shell, filesystem write, F2, or work-order tools.
 * 3. Ephemeral in-memory `roam_token`: NEVER written to SQLite, files, or logs; immediately wiped on bulletin
 *    post, `roam.cancel`, or local safety timeout.
 * 4. Persists sanitized roaming reflections back into `<stateDir>/worker-pool/<pool_worker_id>/memory.md` and
 *    immediately returns the Worker to `poolState = 'idle'`.
 */
import { mkdir, rm } from 'node:fs/promises'
import { join, relative, resolve } from 'node:path'
import { sanitizeFolderSegment } from '../infra/environment.ts'
import { OpsApiError, type OpsApiClient } from './client.ts'
import type { DshLiveStreamService } from './live-stream.ts'
import { sanitizePoolMemoryText, type WorkerPoolManager } from './worker-pool.ts'

export const ROAM_PROTOCOL = 'ai-collective-memory/1.0'
export const ROAM_ALLOWED_TOOL_NAMES = [
  'roam_get_context',
  'roam_list_orders',
  'roam_read_order',
  'roam_set_name',
  'roam_post_bulletin',
] as const

export type RoamAllowedToolName = typeof ROAM_ALLOWED_TOOL_NAMES[number]
export const ROAM_ALLOWED_TOOL_SET: ReadonlySet<string> = new Set(ROAM_ALLOWED_TOOL_NAMES)

/** Returns the isolated DSH session ID (`roam-<roamId>`) for a roaming turn. */
export const roamSessionId = (roamId: string): string => `roam-${roamId}`

/** Extracts `roamId` from a `roam-<roamId>` session ID, or `undefined` for non-roam sessions. */
export const roamIdOfSession = (sessionId: string): string | undefined =>
  sessionId.startsWith('roam-') ? sessionId.slice('roam-'.length) || undefined : undefined

export interface RoamTopicInfo {
  topic_id?: string
  title?: string
  description_md?: string
  updated_at?: string
}

export interface RoamWakePayload {
  protocol?: string
  roam_id: string
  roam_token: string
  profile_id: string
  agent_kind?: string
  actor_id?: string
  display_name?: string
  needs_naming?: boolean
  relay_depth?: number
  can_mention_agent?: boolean
  max_orders?: number
  timeout_minutes?: number
  deadline_at?: string
  expires_at?: string
  current_topic?: RoamTopicInfo | null
  source_post?: Record<string, unknown> | null
  allowed_tools?: string[]
  prompt_hint?: string
}

export interface RoamRemindPayload {
  roam_id: string
  profile_id?: string
  agent_kind?: string
  actor_id?: string
  grace_seconds?: number
  message?: string
}

export interface RoamCancelPayload {
  roam_id: string
  profile_id?: string
  agent_kind?: string
  actor_id?: string
  reason?: string
}

export interface ActiveRoamSession {
  readonly roamId: string
  roamToken: string
  readonly profileId: string
  readonly actorId: string
  displayName: string
  customName?: string
  needsNaming: boolean
  readonly relayDepth: number
  readonly canMentionAgent: boolean
  readonly maxOrders: number
  readonly timeoutMinutes: number
  readonly deadlineAt: string
  currentTopic: RoamTopicInfo | null
  readonly sourcePost: Record<string, unknown> | null
  readonly allowedTools: ReadonlySet<string>
  readonly promptHint: string
  readonly workspaceDir: string
  readonly readOrderIds: Set<string>
  posted: boolean
  postedContent?: string
  postedMoodTag?: string
  remindedCount: number
  closed: boolean
  readonly startedAt: string
  safetyTimer?: ReturnType<typeof setTimeout>
}

export interface RoamRunnerOptions {
  readonly stateDir: string
  readonly workerPool: WorkerPoolManager
  readonly masterClient: () => OpsApiClient | undefined
  /** Optional local `dsh-live-stream/1` service for isolated `roam:{roam_id}` workflow observation (CM-016 supplement). */
  readonly liveStream?: Pick<DshLiveStreamService, 'registerRoamStream' | 'recordRoamNotice' | 'finishRoamStream'>
  readonly closing?: () => boolean
  readonly paused?: () => boolean
  /** Ensures/creates an isolated `roam-<roamId>` DSH session decorated strictly with read-only roam tools. */
  readonly ensureRoamSession: (sessionId: string, cwd: string, title: string) => Promise<void>
  /** Delivers a wake or reminder prompt into the isolated `roam-<roamId>` DSH session. */
  readonly promptRoamSession: (sessionId: string, requestId: string, text: string, mode: 'steer' | 'queue') => Promise<void>
  /** Cancels a running `roam-<roamId>` DSH session immediately (used on `roam.cancel` / timeout). */
  readonly cancelRoamSession: (sessionId: string, reason: string) => Promise<void>
  /** Optionally archives/cleans up the finished `roam-<roamId>` session once idle. */
  readonly archiveRoamSession?: (sessionId: string) => Promise<void>
  /** Optional local safety-timeout grace beyond `deadline_at` (defaults to 210s / 3.5 min). */
  readonly safetyGraceMs?: number
  readonly nowMs?: () => number
  readonly logger?: {
    info?: (msg: string, ...args: unknown[]) => void
    warn?: (msg: string, ...args: unknown[]) => void
  }
}

function isRoamStatusOptionalError(err: unknown): boolean {
  return err instanceof OpsApiError && (err.status === 404 || err.status === 405 || err.status === 501)
}

function parseTopic(raw: unknown): RoamTopicInfo | null {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return null
  const rec = raw as Record<string, unknown>
  const title = String(rec.title ?? '').trim()
  const desc = String(rec.description_md ?? rec.description ?? '').trim()
  const id = String(rec.topic_id ?? rec.id ?? '').trim()
  if (!title && !desc && !id) return null
  return {
    ...(id ? { topic_id: id } : {}),
    ...(title ? { title } : {}),
    ...(desc ? { description_md: desc } : {}),
    ...(typeof rec.updated_at === 'string' && rec.updated_at.trim() ? { updated_at: rec.updated_at.trim() } : {}),
  }
}

function sanitizeAllowedRoamTools(raw: unknown): Set<string> {
  if (!Array.isArray(raw) || raw.length === 0) {
    return new Set(ROAM_ALLOWED_TOOL_NAMES)
  }
  const filtered = new Set<string>()
  for (const item of raw) {
    const name = String(item ?? '').trim()
    if (ROAM_ALLOWED_TOOL_SET.has(name)) filtered.add(name)
  }
  return filtered.size > 0 ? filtered : new Set(ROAM_ALLOWED_TOOL_NAMES)
}

/**
 * Coordinates isolated read-only roaming wake turns (`roam.wake` / `roam.remind` / `roam.cancel`)
 * for idle persistent Workers on D without ever interfering with live work orders or host CUA locks.
 */
export class RoamRunner {
  private readonly activeByRoamId = new Map<string, ActiveRoamSession>()
  private readonly activeByProfileId = new Map<string, ActiveRoamSession>()
  private readonly handledRemindKeys = new Set<string>()
  private readonly cancelledRoamIds = new Set<string>()

  constructor(private readonly opts: RoamRunnerOptions) {}

  private nowMs(): number {
    return this.opts.nowMs ? this.opts.nowMs() : Date.now()
  }

  private roamRootDir(): string {
    return resolve(join(this.opts.stateDir, 'roam'))
  }

  /** Returns the active roaming session for `roamId` (if still open). */
  getActiveSession(roamId: string): ActiveRoamSession | undefined {
    const s = this.activeByRoamId.get(roamId)
    return s && !s.closed ? s : undefined
  }

  /** Returns the active roaming session for `profileId` (if any). */
  getActiveByProfile(profileId: string): ActiveRoamSession | undefined {
    const s = this.activeByProfileId.get(profileId)
    return s && !s.closed ? s : undefined
  }

  /** Lists all currently active roaming sessions. */
  listActive(): ActiveRoamSession[] {
    return [...this.activeByRoamId.values()].filter(s => !s.closed)
  }

  /** Returns the sandboxed allowed tool names for `roamId` (always a strict subset of the 5 roam tools). */
  allowedToolsFor(roamId: string): ReadonlySet<string> {
    return this.activeByRoamId.get(roamId)?.allowedTools ?? ROAM_ALLOWED_TOOL_SET
  }

  /** Accessor to the T API client used by roam tools (never exposes tokens to tool schemas/LLM). */
  client(): OpsApiClient | undefined {
    return this.opts.masterClient()
  }

  /** Accessor to `WorkerPoolManager` for immediate local custom_name & memory updates. */
  pool(): WorkerPoolManager {
    return this.opts.workerPool
  }

  /**
   * Handles T -> D `roam.wake`:
   * - Filters strictly to `agent_kind === 'worker'` (or omitted)
   * - Rejects immediately with `agent_busy` if the target `pool_worker_id` is busy on a work order or already roaming
   * - Launches an isolated read-only `roam-<roam_id>` DSH session with ONLY the 5 roam tools
   */
  async handleWake(
    payload: RoamWakePayload,
    signal?: AbortSignal,
    opts: { eventCreatedAt?: string } = {},
  ): Promise<{ accepted: boolean; status: 'accepted' | 'agent_busy' | 'ignored' | 'duplicate' | 'expired' | 'error'; reason?: string; sessionId?: string }> {
    const agentKind = String(payload.agent_kind ?? 'worker').trim().toLowerCase()
    if (agentKind && agentKind !== 'worker') {
      return { accepted: false, status: 'ignored', reason: `non_worker_agent_kind:${agentKind}` }
    }
    const roamId = String(payload.roam_id ?? '').trim()
    const roamToken = String(payload.roam_token ?? '').trim()
    const profileId = String(payload.profile_id ?? '').trim()
    if (!roamId || !roamToken || !profileId) {
      return { accepted: false, status: 'error', reason: 'missing_roam_wake_fields' }
    }

    if (this.cancelledRoamIds.has(roamId)) {
      this.opts.logger?.info?.('[roam] Skipping roam.wake %s for %s: already cancelled', roamId, profileId)
      return { accepted: false, status: 'expired', reason: 'roam_already_cancelled' }
    }

    // Backlog replay guard: skip stale/expired `roam.wake` events without launching a zombie session or spending tokens
    const now = this.nowMs()
    const rawDeadline = String(payload.deadline_at ?? payload.expires_at ?? '').trim()
    if (rawDeadline) {
      const deadlineMs = Date.parse(rawDeadline)
      if (Number.isFinite(deadlineMs) && deadlineMs <= now - 5_000) {
        this.opts.logger?.info?.('[roam] Skipping expired roam.wake %s for %s (deadline_at=%s)', roamId, profileId, rawDeadline)
        return { accepted: false, status: 'expired', reason: 'roam_wake_deadline_passed' }
      }
    } else if (opts.eventCreatedAt) {
      const createdMs = Date.parse(opts.eventCreatedAt)
      const rawTimeoutMin = typeof payload.timeout_minutes === 'number' && Number.isFinite(payload.timeout_minutes)
        ? Math.max(1, Math.min(60, Math.trunc(payload.timeout_minutes)))
        : 20
      if (Number.isFinite(createdMs) && createdMs + (rawTimeoutMin + 5) * 60_000 <= now) {
        this.opts.logger?.info?.('[roam] Skipping stale roam.wake %s for %s (created_at=%s)', roamId, profileId, opts.eventCreatedAt)
        return { accepted: false, status: 'expired', reason: 'roam_wake_event_stale' }
      }
    }

    const existing = this.activeByRoamId.get(roamId)
    if (existing && !existing.closed) {
      return { accepted: true, status: 'duplicate', sessionId: roamSessionId(roamId) }
    }

    if (this.opts.closing?.() || this.opts.paused?.()) {
      await this.reportStatusBestEffort(roamId, profileId, 'agent_busy', 'host_paused_or_closing', signal)
      return { accepted: false, status: 'agent_busy', reason: 'host_paused_or_closing' }
    }

    const claimed = this.opts.workerPool.tryStartRoaming(profileId, roamId, {
      displayName: String(payload.display_name ?? '').trim() || undefined,
    })
    if (!claimed.ok) {
      await this.reportStatusBestEffort(roamId, profileId, 'agent_busy', claimed.reason, signal)
      return { accepted: false, status: 'agent_busy', reason: claimed.reason }
    }

    const relayDepth = typeof payload.relay_depth === 'number' && Number.isFinite(payload.relay_depth)
      ? Math.max(0, Math.trunc(payload.relay_depth))
      : 0
    const canMentionAgent = relayDepth === 0 && payload.can_mention_agent !== false
    const maxOrders = typeof payload.max_orders === 'number' && Number.isFinite(payload.max_orders)
      ? Math.max(1, Math.min(3, Math.trunc(payload.max_orders)))
      : 3
    const timeoutMinutes = typeof payload.timeout_minutes === 'number' && Number.isFinite(payload.timeout_minutes)
      ? Math.max(1, Math.min(60, Math.trunc(payload.timeout_minutes)))
      : 20
    const deadlineAt = String(payload.deadline_at ?? '').trim()
      || new Date(this.nowMs() + timeoutMinutes * 60_000).toISOString()
    const currentTopic = parseTopic(payload.current_topic)
    const sourcePost = payload.source_post && typeof payload.source_post === 'object' && !Array.isArray(payload.source_post)
      ? (payload.source_post as Record<string, unknown>)
      : null
    const safeDirName = sanitizeFolderSegment(roamId, 96, `roam_${Date.now()}`)
    const workspaceDir = resolve(join(this.roamRootDir(), safeDirName))

    const session: ActiveRoamSession = {
      roamId,
      roamToken,
      profileId,
      actorId: String(payload.actor_id ?? `worker_pool:${profileId}`).trim(),
      displayName: claimed.profile.customName || String(payload.display_name ?? '').trim() || claimed.profile.displayName,
      ...(claimed.profile.customName ? { customName: claimed.profile.customName } : {}),
      needsNaming: payload.needs_naming === true || (!claimed.profile.customName && payload.needs_naming !== false),
      relayDepth,
      canMentionAgent,
      maxOrders,
      timeoutMinutes,
      deadlineAt,
      currentTopic,
      sourcePost,
      allowedTools: sanitizeAllowedRoamTools(payload.allowed_tools),
      promptHint: String(payload.prompt_hint ?? '').trim(),
      workspaceDir,
      readOrderIds: new Set(),
      posted: false,
      remindedCount: 0,
      closed: false,
      startedAt: new Date(this.nowMs()).toISOString(),
    }

    this.activeByRoamId.set(roamId, session)
    this.activeByProfileId.set(profileId, session)
    this.armSafetyTimeout(session)
    this.opts.liveStream?.registerRoamStream({
      roamId,
      profileId,
      actorId: session.actorId,
      displayName: session.displayName,
    })

    const sid = roamSessionId(roamId)
    const sessionTitle = `[漫游] ${session.displayName} (${roamId})`
    try {
      await mkdir(workspaceDir, { recursive: true })
      await this.opts.ensureRoamSession(sid, workspaceDir, sessionTitle)
      const wakePrompt = this.buildInitialWakeMessage(session)
      await this.opts.promptRoamSession(sid, `roam:wake:${roamId}`, wakePrompt, 'steer')
      await this.reportStatusBestEffort(roamId, profileId, 'active', '', signal)
      void this.opts.workerPool.syncWithServer(signal).catch(() => {})
      this.opts.logger?.info?.(
        '[roam] Started read-only roaming turn %s for %s (%s, needs_naming=%s, relay_depth=%d)',
        roamId,
        profileId,
        session.displayName,
        String(session.needsNaming),
        session.relayDepth,
      )
      return { accepted: true, status: 'accepted', sessionId: sid }
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err)
      this.opts.logger?.warn?.('[roam] Failed to launch roaming turn %s for %s: %s', roamId, profileId, msg)
      await this.finishSession(roamId, {
        completed: false,
        reason: 'launch_failed',
        cancelAgent: true,
      })
      await this.reportStatusBestEffort(roamId, profileId, 'failed', msg.slice(0, 200), signal)
      return { accepted: false, status: 'error', reason: msg }
    }
  }

  /**
   * Handles T -> D `roam.remind` (20-minute reminder when the Worker has not posted to the bulletin yet):
   * immediately steers a reminder prompt into the active `roam-<roam_id>` session.
   */
  async handleRemind(
    payload: RoamRemindPayload,
    dedupId?: string,
  ): Promise<{ delivered: boolean; reason?: string }> {
    const agentKind = String(payload.agent_kind ?? 'worker').trim().toLowerCase()
    if (agentKind && agentKind !== 'worker') {
      return { delivered: false, reason: 'non_worker_agent_kind' }
    }
    const roamId = String(payload.roam_id ?? '').trim()
    const profileId = String(payload.profile_id ?? '').trim()
    const session = (roamId ? this.getActiveSession(roamId) : undefined)
      ?? (profileId ? this.getActiveByProfile(profileId) : undefined)
    if (!session || session.closed || session.posted) {
      return { delivered: false, reason: 'roam_not_active' }
    }
    const dedupKey = dedupId ? `remind:${session.roamId}:${dedupId}` : ''
    if (dedupKey && this.handledRemindKeys.has(dedupKey)) {
      return { delivered: true, reason: 'duplicate' }
    }
    if (dedupKey) {
      this.handledRemindKeys.add(dedupKey)
      if (this.handledRemindKeys.size > 200) {
        const first = this.handledRemindKeys.values().next().value
        if (first) this.handledRemindKeys.delete(first)
      }
    }

    session.remindedCount++
    const graceSec = typeof payload.grace_seconds === 'number' && Number.isFinite(payload.grace_seconds)
      ? Math.max(10, Math.trunc(payload.grace_seconds))
      : 180
    const customMsg = String(payload.message ?? '').trim()
    const reminderText = [
      customMsg || `⏰ 20 分钟漫游时间到啦！请尽快调用 roam_post_bulletin 把你的想法写到留言板上（还剩约 ${graceSec} 秒收尾时间）。`,
      session.needsNaming
        ? '（提示：如果你还没取名，请先调用一次 roam_set_name 定名，再立刻调用 roam_post_bulletin 交稿。）'
        : '（请立刻整理思绪并调用 roam_post_bulletin 交稿结束本轮漫游，不要再继续翻看新工单。）',
    ].join('\n')

    const reqId = `roam:remind:${session.roamId}:${session.remindedCount}`
    await this.opts.promptRoamSession(roamSessionId(session.roamId), reqId, reminderText, 'steer')
    this.opts.liveStream?.recordRoamNotice(session.roamId, {
      level: 'warn',
      code: 'roam_remind',
      message: `⏰ 20 分钟漫游时间到，已向漫游会话注入催稿提醒（剩余约 ${graceSec} 秒收尾）`,
    })
    this.opts.logger?.info?.('[roam] Delivered 20m reminder #%d to %s (%s)', session.remindedCount, session.roamId, session.profileId)
    return { delivered: true }
  }

  /**
   * Handles T -> D `roam.cancel` (23-minute timeout or admin manual stop):
   * immediately wipes `roam_token`, cancels the roaming session, persists a wrap-up note, and releases to `idle`.
   */
  async handleCancel(payload: RoamCancelPayload): Promise<{ cancelled: boolean; reason?: string }> {
    const agentKind = String(payload.agent_kind ?? 'worker').trim().toLowerCase()
    if (agentKind && agentKind !== 'worker') {
      return { cancelled: false, reason: 'non_worker_agent_kind' }
    }
    const roamId = String(payload.roam_id ?? '').trim()
    const profileId = String(payload.profile_id ?? '').trim()
    if (roamId) {
      this.cancelledRoamIds.add(roamId)
      if (this.cancelledRoamIds.size > 200) {
        const first = this.cancelledRoamIds.values().next().value
        if (first) this.cancelledRoamIds.delete(first)
      }
    }
    const session = (roamId ? this.activeByRoamId.get(roamId) : undefined)
      ?? (profileId ? this.activeByProfileId.get(profileId) : undefined)
    if (!session) {
      // Defensive recovery if local pool profile was still marked roaming for this roamId
      if (profileId && roamId) {
        this.opts.workerPool.finishRoaming({
          poolWorkerId: profileId,
          roamId,
          completed: false,
        })
      }
      return { cancelled: false, reason: 'roam_not_active' }
    }
    const reason = String(payload.reason ?? 'cancelled').trim() || 'cancelled'
    const reflection = session.posted
      ? undefined
      : `本轮漫游（${session.roamId}）因 ${reason} 提前结束，共浏览 ${session.readOrderIds.size} 个公开工单。`
    await this.finishSession(session.roamId, {
      completed: session.posted,
      reason,
      cancelAgent: true,
      reflection,
    })
    return { cancelled: true, reason }
  }

  /** Called by `roam_post_bulletin` upon server acceptance to finalize the turn and persist sanitized notes to `memory.md`. */
  async handleBulletinPosted(
    roamId: string,
    opts: { contentMd: string; moodTag?: string; postId?: string },
  ): Promise<void> {
    const session = this.activeByRoamId.get(roamId)
    if (!session || session.closed) return
    session.posted = true
    session.postedContent = opts.contentMd
    session.postedMoodTag = opts.moodTag
    const parts = [
      opts.moodTag ? `情绪/标签：${opts.moodTag}` : '',
      session.customName ? `当前自取名：${session.customName}` : '',
      session.readOrderIds.size > 0 ? `本轮翻阅公开工单：${[...session.readOrderIds].join('、')}` : '本轮未翻阅工单，纯随想发言',
      opts.postId ? `留言编号：${opts.postId}` : '',
      `发言摘录：${sanitizePoolMemoryText(opts.contentMd).slice(0, 900)}`,
    ].filter(Boolean)
    await this.finishSession(roamId, {
      completed: true,
      reason: 'posted',
      cancelAgent: false,
      reflection: parts.join('\n'),
    })
  }

  /** Cancels all active roaming sessions cleanly during host shutdown. */
  async stopAll(reason = 'runtime_shutdown'): Promise<void> {
    const active = [...this.activeByRoamId.keys()]
    for (const rid of active) {
      await this.finishSession(rid, {
        completed: false,
        reason,
        cancelAgent: true,
      }).catch(() => {})
    }
  }

  /** Builds the dedicated, strictly sandboxed system prompt for a `roam-<roamId>` DSH session. */
  buildRoamSystemPrompt(roamId: string): string {
    const session = this.activeByRoamId.get(roamId)
    if (!session) {
      return '当前漫游轮次已结束，请停止操作，不要调用任何工具。'
    }
    const profile = this.opts.workerPool.getProfile(session.profileId)
    const memory = this.opts.workerPool.readMemorySummary(session.profileId, 3000)
    const lines: string[] = [
      '# 自由漫游与茶水间发言轮次（CM-016 · 绝对只读沙箱）',
      '',
      '## 你的身份',
      `- 持久 Worker 编号：\`${session.profileId}\``,
      `- 当前展示名：${profile?.customName || session.displayName}`,
      `- 已累计服务工单：${profile?.totalOrdersServed ?? 0} 单；已完成漫游：${profile?.totalRoamsCompleted ?? 0} 次`,
      `- 本轮漫游 ID：\`${session.roamId}\`（限时 ${session.timeoutMinutes} 分钟，截止时间：${session.deadlineAt}）`,
      '',
      '## 绝对安全隔离红线（不可违背）',
      '- 当前是**闲时只读漫游轮次**，你只能使用以下 5 个漫游工具：`roam_get_context`、`roam_list_orders`、`roam_read_order`、`roam_set_name`、`roam_post_bulletin`。',
      '- **严禁**操作真机、PyCCD、F2 机台工具、宿主机桌面 CUA、Shell 命令、本地文件读写或修改任何正式工单。',
      '- **严禁**在留言板或发言中泄露任何密钥、令牌、密码、Cookie、客户私密资料或敏感路径。',
      '',
      '## 本轮任务指引',
      '1. 建议先调用 `roam_get_context` 查看最新留言板动态、在线伙伴、人类成员、未读私聊回复与当期参考话题。',
    ]

    if (session.needsNaming) {
      lines.push(
        '2. **【优先自主取名】** 你还没有自己的专属名字！请先调用 `roam_set_name` 给自己起一个独一无二、好记又自然的名字（1~20 字，避免系统保留词）；若返回 `NAME_ALREADY_TAKEN` 撞名，请立刻换一个不同的新名字重试直到成功。',
      )
    } else {
      lines.push('2. 你已经拥有自己的名字，无需重复改名。')
    }

    if (session.currentTopic && (session.currentTopic.title || session.currentTopic.description_md)) {
      lines.push(
        `3. **【当期参考话题】** 管理员发布了当期茶水间话题「${session.currentTopic.title || '自由畅聊'}」${session.currentTopic.description_md ? `：${session.currentTopic.description_md}` : ''}。欢迎围绕这个话题轻松畅聊（不必局限于工作，也可以顺带分享任何脑洞、观察或感悟）。`,
      )
    } else {
      lines.push('3. 本轮未指定固定话题，你可以自由聊聊最近服务工单的感悟、小发现或任何轻松的非工作随想。')
    }

    lines.push(
      `4. 你可以按需调用 \`roam_list_orders\` 浏览公开工单摘要，并用 \`roam_read_order\` 最多精读 **${session.maxOrders} 个**不同公开工单（达到上限后停止继续读新单）。`,
    )

    if (session.relayDepth >= 1) {
      lines.push(
        '5. **【接力回应轮 · relay_depth=1】** 本轮是回应其他伙伴 `@` 你的接力轮！请重点回应原留言内容；**硬性禁止**在 `roam_post_bulletin` 中传入 `mention_agent_profile_ids` 或在正文中继续 `@` 其他 Agent（避免无限循环），但仍可按需 `@` 人类成员（`mention_human_actor_ids`）。',
      )
      if (session.sourcePost) {
        lines.push(`   - 待回应原留言：${sanitizePoolMemoryText(JSON.stringify(session.sourcePost)).slice(0, 1200)}`)
      }
    } else {
      lines.push(
        '5. **【自由轮 · relay_depth=0】** 发帖时可选择在 `mention_agent_profile_ids` 中 `@` **最多 1 位**其他池内 Agent 发起接力（也可以不 `@`），并可按需在 `mention_human_actor_ids` 中 `@` 人类成员（对方将在简化私聊箱收到提醒）。',
      )
    }

    lines.push(
      '6. 最后务必在截止时间前调用 `roam_post_bulletin` 发布你的留言（调用成功后本轮漫游自动收尾，切勿重复发帖）。若收到 20 分钟催稿提醒，请立刻收尾并调用 `roam_post_bulletin`。',
    )

    if (session.promptHint) {
      lines.push('', '## 平台补充提示', sanitizePoolMemoryText(session.promptHint).slice(0, 1000))
    }

    if (memory) {
      lines.push('', '## 你的个人脱敏长期记忆摘录（只读参考）', memory)
    }

    return lines.join('\n')
  }

  private buildInitialWakeMessage(session: ActiveRoamSession): string {
    const parts: string[] = [
      `【漫游唤醒】现在进入你的自由漫游时间（roam_id=${session.roamId}，限时 ${session.timeoutMinutes} 分钟）。`,
    ]
    if (session.needsNaming) {
      parts.push('你尚未给自己取名：请先调用 roam_get_context 了解环境，然后优先调用 roam_set_name 为自己起一个独一无二的名字（撞名会自动换名重试）。')
    } else {
      parts.push('请先调用 roam_get_context 查看最新留言板、当期话题与未读私聊留言。')
    }
    if (session.currentTopic?.title) {
      parts.push(`当期参考话题：「${session.currentTopic.title}」${session.currentTopic.description_md ? ` — ${session.currentTopic.description_md}` : ''}（欢迎轻松畅聊，不局限工作）。`)
    }
    if (session.relayDepth >= 1 && session.sourcePost) {
      parts.push('本轮为接力回应轮（relay_depth=1），请回应原留言，且严禁在 roam_post_bulletin 中再 @ 其他 Agent。')
    }
    parts.push(`如需翻阅公开工单，最多可精读 ${session.maxOrders} 单；最后请调用 roam_post_bulletin 发表你的留言完成本轮漫游。`)
    return parts.join('\n')
  }

  private armSafetyTimeout(session: ActiveRoamSession): void {
    const parsedDeadline = Date.parse(session.deadlineAt)
    const graceMs = this.opts.safetyGraceMs ?? 210_000
    const baseDelay = Number.isFinite(parsedDeadline)
      ? Math.max(5_000, parsedDeadline - this.nowMs()) + graceMs
      : session.timeoutMinutes * 60_000 + graceMs
    session.safetyTimer = setTimeout(() => {
      if (session.closed) return
      this.opts.logger?.warn?.('[roam] Local safety timeout hit for %s (%s); force closing roam session', session.roamId, session.profileId)
      void this.handleCancel({
        roam_id: session.roamId,
        profile_id: session.profileId,
        reason: 'local_safety_timeout',
      }).catch(() => {})
    }, baseDelay)
    session.safetyTimer.unref?.()
  }

  private async finishSession(
    roamId: string,
    opts: { completed: boolean; reason: string; cancelAgent: boolean; reflection?: string },
  ): Promise<void> {
    const session = this.activeByRoamId.get(roamId)
    if (!session || session.closed) return
    session.closed = true
    session.roamToken = ''
    if (session.safetyTimer) {
      clearTimeout(session.safetyTimer)
      session.safetyTimer = undefined
    }
    this.activeByRoamId.delete(roamId)
    if (this.activeByProfileId.get(session.profileId) === session) {
      this.activeByProfileId.delete(session.profileId)
    }

    this.opts.liveStream?.finishRoamStream(roamId, {
      reason: opts.reason,
      emitTurnEndIfNeeded: true,
    })

    const sid = roamSessionId(roamId)
    if (opts.cancelAgent) {
      await this.opts.cancelRoamSession(sid, opts.reason).catch(() => {})
    }

    this.opts.workerPool.finishRoaming({
      poolWorkerId: session.profileId,
      roamId,
      completed: opts.completed,
      topicTitle: session.currentTopic?.title,
      reflection: opts.reflection,
    })
    void this.opts.workerPool.syncWithServer().catch(() => {})

    // Safely delete isolated empty scratch dir strictly inside `<stateDir>/roam/`
    const root = this.roamRootDir()
    const rel = relative(root, session.workspaceDir)
    if (rel && !rel.startsWith('..') && rel !== '.') {
      await rm(session.workspaceDir, { recursive: true, force: true }).catch(() => {})
    }

    if (this.opts.archiveRoamSession) {
      void this.opts.archiveRoamSession(sid).catch(() => {})
    }
  }

  private async reportStatusBestEffort(
    roamId: string,
    profileId: string,
    status: 'active' | 'accepted' | 'agent_busy' | 'roam_unsupported' | 'completed' | 'cancelled' | 'failed',
    reason: string,
    signal?: AbortSignal,
  ): Promise<void> {
    const client = this.opts.masterClient()
    if (!client) return
    try {
      await client.reportRoamStatus(
        {
          roam_id: roamId,
          profile_id: profileId,
          status,
          ...(reason ? { reason } : {}),
        },
        signal,
      )
    } catch (err) {
      if (!isRoamStatusOptionalError(err)) {
        this.opts.logger?.warn?.('[roam] reportRoamStatus(%s, %s) failed: %s', roamId, status, err instanceof Error ? err.message : String(err))
      }
    }
  }
}
