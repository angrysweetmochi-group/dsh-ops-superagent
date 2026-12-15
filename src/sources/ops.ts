/**
 * First-class `ops` Source for ops-platform-v3 (`ops-api` v3.1.0+):
 * - Maintains 1 master `/bots/ws` WebSocket (green online presence + durable `bot_event_outbox` replay)
 * - Maintains 1 master `/v3/agent/stream` SSE stream (real-time invites, restarts, and closure summaries)
 * - Runs host-side incremental message sync & active-lease control polling (ZERO background `ctx.jobs` in Workers)
 * - Enforces single-order `opsworker_...` lease isolation, negotiated `hold` idle checkpointing,
 *   hard `agent.pause`/`agent.stop` turn cancellation, and mandatory `kb_summary` dual archiving.
 */
import type { Context } from '@deepseek-ai/cordis'
import { setTimeout as delay } from 'node:timers/promises'
import { z } from 'zod'
import {
  key,
  latestReport,
  liveTicket,
  type EngineForSources,
  type EngineForPeople,
  type OutboundMessage,
  type Ticket,
  type Trigger,
} from '../core/index.ts'
import type { Store } from '../app/store.ts'
import { workerSessionId } from '../executor/dsh.ts'
import { resolveWorkOrderFolderName } from '../infra/environment.ts'
import { KV, type PersistedWorkerLease } from '../kv.ts'
import { OpsApiError, type BotWsEvent, type ControlEventEnvelope, type OpsApiClient, type WorkerActivityState } from '../ops/client.ts'
import type { ContextArchiver } from '../ops/context-archive.ts'
import type { WorkerLeaseManager } from '../ops/leases.ts'
import { health, sourceContext, type SourceContext } from './host.ts'
import type { SourceKind } from './kind.ts'

export const OpsSourceConfigSchema = z.object({
  baseUrl: z.string().trim().default('https://110.42.211.132:8080/machine-hub/v2'),
  botToken: z.string().trim().default(''),
  envScope: z.enum(['prod', 'demo']).default('prod'),
  analysisHost: z.string().trim().default(''),
  autoClaimPool: z.boolean().default(true),
  pollSeconds: z.number().int().min(5).max(300).default(15),
  controlPollSeconds: z.number().int().min(2).max(60).default(5),
  cleanupWorkspaceOnClose: z.boolean().default(true),
}).strict()

export type OpsSourceConfig = z.infer<typeof OpsSourceConfigSchema>

const HEARTBEAT_INTERVAL_MS = 45_000

/** Client-side defense matching `ops-api/v3_db.py:is_platform_bug_order_row`. */
export function isPlatformBugOrder(row: Record<string, unknown>): boolean {
  const app = String(row.source_app ?? '').trim()
  const extRef = String(row.external_ref ?? '').trim()
  return app === '平台BUG反馈箱' || extRef.startsWith('bug_dispatch:')
}

/** Lightweight ask-first initial trigger prompt (dialogue-driven, strict @mention mode). */
function buildInitialIntakePrompt(woId: string, title: string): string {
  return `已接入工单 ${woId}（${title}）。请先轻量调用 ops_get_work_order(after_seq=0) 阅读标题、描述、已有对话与共享区文件清单（默认不要下载大文件、不要主动调用 F2 工具、不要做长篇全量分析）。若工单未给出明确可执行指令或缺少现场关键信息，请用 ops_post_message 发一条简短回复，向发起人/工程师提出 1~3 个澄清问题并提示「需要我协助请在回复中 @我」，然后立刻调用 orchestrator_report(state="waiting") 进入待命休眠。`
}

function buildMentionTriggerPrompt(senderName: string, senderType: string, seq: number, text: string): string {
  return [
    `[收到 @ 触发 | 发送人：${senderName}(${senderType || 'human'}) | seq=${seq}]`,
    text,
    '（提示：休眠期间工单内可能已有新的普通对话或共享区文件，请先调用 ops_get_work_order(after_seq=0) 查看最新完整对话历史与共享区文件清单，按需用 ops_download_file 取件后再答复。）',
  ].join('\n')
}

/** Extracts normalized mention objects from `msg.mentions` (array or JSON string fallback). */
export function parseMessageMentions(msg: Record<string, unknown>): Array<Record<string, unknown>> {
  const raw = msg.mentions ?? msg.mentions_json
  if (Array.isArray(raw)) {
    return raw.filter((item): item is Record<string, unknown> => Boolean(item && typeof item === 'object'))
  }
  if (typeof raw === 'string' && raw.trim().startsWith('[')) {
    try {
      const parsed = JSON.parse(raw)
      if (Array.isArray(parsed)) {
        return parsed.filter((item): item is Record<string, unknown> => Boolean(item && typeof item === 'object'))
      }
    } catch { /* ignore malformed mentions_json */ }
  }
  return []
}

/**
 * Checks whether any structured mention targets this active Worker lease (including `kind === "worker"` entries,
 * canonical `worker:{woId}:{suffix}` / `sim:worker:...` IDs, `actor_id` aliases, display_name match, or `bot:resolver`),
 * while strictly isolating sibling Workers (e.g. `#W1` vs `#W2`) on the same work order.
 */
export function isMentionTargetingLease(
  mentions: ReadonlyArray<Record<string, unknown>>,
  woId: string,
  lease: Pick<PersistedWorkerLease, 'workerActorId' | 'workerSuffix' | 'workerDisplayName'>,
): boolean {
  const suffix = String(lease.workerSuffix || 'W1').trim()
  const canonicalId = `worker:${woId}:${suffix}`
  const simCanonicalId = `sim:${canonicalId}`
  const storedId = String(lease.workerActorId || '').trim()
  const expectedIds = new Set(
    [storedId, canonicalId, simCanonicalId, 'bot:resolver']
      .filter(Boolean)
      .map(id => id.toLowerCase()),
  )
  const storedDisplay = String(lease.workerDisplayName || '').trim().toLowerCase()

  return mentions.some(m => {
    const kind = String(m.kind ?? '').trim().toLowerCase()
    const mid = String(m.id ?? m.actor_id ?? m.worker_actor_id ?? '').trim().toLowerCase()
    if (mid && expectedIds.has(mid)) return true
    if (kind === 'worker') {
      if (mid && mid.includes(`:${woId.toLowerCase()}:`) && suffix && mid.endsWith(`:${suffix.toLowerCase()}`)) {
        return true
      }
      const dname = String(m.display_name ?? '').trim().toLowerCase()
      if (dname && storedDisplay && dname === storedDisplay) return true
    }
    return false
  })
}

function resolveIdleHeartbeatActivity(ticket?: Ticket): {
  activityState: WorkerActivityState
  waitingFor: string
  actionText: string
} {
  const report = ticket ? latestReport(ticket) : undefined
  if (report?.state === 'waiting') {
    const summary = String(report.summary ?? '')
    const waitingFor = /发起人|机台/.test(summary)
      ? '发起人'
      : /工程师/.test(summary)
        ? '工程师'
        : '发起人'
    return {
      activityState: 'waiting_reply',
      waitingFor,
      actionText: `已回复工单并等待${waitingFor}反馈（回复时 @我 即可继续）`,
    }
  }
  return {
    activityState: 'standby',
    waitingFor: '',
    actionText: 'DSH Worker 在线待命（聊天中 @我 即可触发响应）',
  }
}

export interface OpsControllerHost {
  readonly store: Pick<Store, 'get' | 'set' | 'delete' | 'keys' | 'tickets' | 'atomic'>
  readonly engine: Pick<EngineForSources, 'dispatchDirect' | 'deliverDirect' | 'wakeForSummary'> & Pick<EngineForPeople, 'stopTicket'>
  readonly leases: WorkerLeaseManager
  readonly archiver: ContextArchiver
  readonly stateDir?: string
  masterClient(): OpsApiClient | undefined
  config(): OpsSourceConfig | undefined
  isTurnRunning(ticketId: string): boolean
  haltWorkerTurn(ticketId: string, reason: string): Promise<void>
  killResidualJobs(ticketId: string): Promise<void>
  logger?: { info(msg: string, ...args: unknown[]): void; warn(msg: string, ...args: unknown[]): void }
}

/**
 * Pure, unit-testable orchestrator controller for the `ops` work-order Source.
 */
export class OpsWorkOrderController {
  /** Tracks work orders currently in negotiated `active_hold` (`status === 'active'`), mapped to hold reason/token. */
  private readonly activeHolds = new Map<string, string>()
  private readonly ackedCommands = new Set<string>()
  private readonly inFlightCommands = new Set<string>()
  private readonly deliveredMentionSeqs = new Set<string>()
  private readonly inflightWo = new Set<string>()
  private readonly woLocks = new Map<string, Promise<unknown>>()

  constructor(private readonly host: OpsControllerHost) {}

  /** Serializes concurrent control/hold/archive transitions for the same `woId` so SSE, polling, and idle hooks never interleave. */
  private async withWoLock<T>(woId: string, fn: () => Promise<T>): Promise<T> {
    const prev = this.woLocks.get(woId) ?? Promise.resolve()
    let release!: () => void
    const gate = new Promise<void>(resolve => { release = resolve })
    const chain = prev.then(() => gate, () => gate)
    this.woLocks.set(woId, chain)
    await prev.catch(() => {})
    try {
      return await fn()
    } finally {
      release()
      if (this.woLocks.get(woId) === chain) this.woLocks.delete(woId)
    }
  }

  private buildTrigger(
    id: string,
    woId: string,
    actorId: string,
    human: boolean,
    text: string,
    at: string,
    extraMeta: Record<string, unknown> = {},
  ): Trigger {
    const baseUrl = this.host.config()?.baseUrl ?? ''
    return {
      id,
      source: 'ops',
      threads: [{ source: 'ops', id: woId }],
      actor: { source: 'ops', id: actorId || 'ops-platform' },
      human,
      addressed: 'direct',
      at: at || new Date().toISOString(),
      text,
      channel: {
        source: 'ops',
        thread: `ops:${woId}`,
        address: { workOrderId: woId, ...(baseUrl ? { url: `${baseUrl}/workbench?wo=${encodeURIComponent(woId)}` } : {}) },
      },
      ...(baseUrl ? { url: `${baseUrl}/workbench?wo=${encodeURIComponent(woId)}` } : {}),
      meta: { workOrderId: woId, ...extraMeta },
    }
  }

  /**
   * Deterministically ensures a work order has both a dedicated Ticket (`worker-<ticketId>`)
   * and an active scoped `opsworker_...` lease. Never calls `/claim` or `/join` as master bot.
   */
  async ensureDispatchedWorkOrder(
    woId: string,
    title: string,
    initialText: string,
    opts: {
      actorId?: string
      human?: boolean
      note?: string
      triggerKey?: string
      folderKey?: string
      reinvite?: boolean
      workerSuffix?: string
      targetRunId?: string
      reuseExisting?: boolean
      roundNo?: number
      taskScope?: string
      signal?: AbortSignal
    } = {},
  ): Promise<{ woId: string; ticketId: string; leaseId: string; workerSuffix: string; created: boolean }> {
    const existingTicketId = this.host.leases.ticketIdFor(woId)
    if (existingTicketId) {
      const priorLease = this.host.leases.get(woId)
      if (
        priorLease
        && (priorLease.status === 'stopped' || priorLease.status === 'completed' || priorLease.status === 'revoked')
        && (opts.reinvite || !priorLease.removedFromOrder)
      ) {
        if (opts.reinvite && priorLease.removedFromOrder) {
          this.host.leases.updateControlState(woId, { removedFromOrder: false })
        }
        const renewed = await this.host.leases.renewForRestart(
          woId,
          existingTicketId,
          priorLease.workerSuffix || 'W1',
          '',
          { taskScope: title, signal: opts.signal },
        )
        await this.sendHeartbeat(woId, 'DSH Worker 受邀重新上线', 'DSH-Worker', woId, opts.signal)
        const wakeTrig = this.buildTrigger(
          opts.triggerKey || key('ops', 'reinvite', woId, renewed.runId || String(Date.now())),
          woId,
          opts.actorId || 'ops-platform',
          opts.human ?? true,
          initialText || `工单 ${woId}（${title}）已重新受邀拉起，请调用 ops_get_work_order 查看最新上下文继续处理。`,
          new Date().toISOString(),
          { reinvited: true, runId: renewed.runId },
        )
        this.host.engine.wakeForSummary(existingTicketId, wakeTrig, 'engineer_reinvite')
        return {
          woId,
          ticketId: existingTicketId,
          leaseId: renewed.leaseId,
          workerSuffix: renewed.workerSuffix,
          created: false,
        }
      }
      const existingLease = await this.host.leases.ensureWorkLease(woId, existingTicketId, { taskScope: title }, opts.signal)
      return {
        woId,
        ticketId: existingTicketId,
        leaseId: existingLease.leaseId,
        workerSuffix: existingLease.workerSuffix,
        created: false,
      }
    }
    if (this.inflightWo.has(woId)) {
      const lease = this.host.leases.get(woId)
      return {
        woId,
        ticketId: lease?.ticketId ?? '',
        leaseId: lease?.leaseId ?? '',
        workerSuffix: lease?.workerSuffix ?? 'W1',
        created: false,
      }
    }
    this.inflightWo.add(woId)
    try {
      const trigger = this.buildTrigger(
        opts.triggerKey || key('ops', 'dispatch', woId),
        woId,
        opts.actorId || 'ops-platform',
        opts.human ?? true,
        initialText || buildInitialIntakePrompt(woId, title),
        new Date().toISOString(),
        { dispatch: true },
      )
      // Mint lease BEFORE starting the Worker turn so native ops/F2 tools are immediately authorized on first step!
      const tempTicketId = key('ticket', key('decision', 'direct', trigger.id))
      const lease = await this.host.leases.ensureWorkLease(
        woId,
        tempTicketId,
        {
          taskScope: opts.taskScope ?? title,
          ...(opts.workerSuffix ? { workerSuffix: opts.workerSuffix } : {}),
          ...(opts.targetRunId ? { targetRunId: opts.targetRunId } : {}),
          ...(opts.reuseExisting !== undefined ? { reuseExisting: opts.reuseExisting } : {}),
          ...(opts.roundNo !== undefined ? { roundNo: opts.roundNo } : {}),
        },
        opts.signal,
      )
      // Seed initial message cursor and resolve exact server `folder_key` so DSH session folder matches vault/<folder_key>/ 1:1.
      let resolvedFolderKey = String(opts.folderKey ?? '').trim()
      try {
        const initDetail = await this.host.leases.clientFor(woId).getWorkOrder(woId, 0, opts.signal)
        const initWo = (initDetail.work_order && typeof initDetail.work_order === 'object' ? initDetail.work_order : initDetail) as Record<string, unknown>
        const serverFolderKey = String(initWo.folder_key ?? initDetail.folder_key ?? '').trim()
        if (serverFolderKey) resolvedFolderKey = serverFolderKey
        const initMsgs = Array.isArray(initWo.messages)
          ? (initWo.messages as Array<Record<string, unknown>>)
          : Array.isArray(initDetail.messages)
            ? (initDetail.messages as Array<Record<string, unknown>>)
            : []
        const initMaxSeq = initMsgs.reduce((acc, m) => Math.max(acc, Number(m.seq ?? 0) || 0), 0)
        if (initMaxSeq > 0) this.host.store.set(KV.ops.lastSeqByWo(woId), initMaxSeq)
      } catch { /* Initial cursor defaults to 0 and folder falls back to opts.folderKey / woId if detail fetch fails transiently. */ }
      const folderName = resolveWorkOrderFolderName(resolvedFolderKey, woId)
      const ticket = this.host.engine.dispatchDirect(trigger, {
        title: `${woId} ${title}`.trim().slice(0, 200),
        scope: woId,
        worktreeName: folderName,
        exactDirectory: true,
        ...(opts.note ? { note: opts.note } : {}),
      })
      if (ticket.id !== tempTicketId) {
        this.host.leases.save({ ...lease, ticketId: ticket.id, updatedAt: new Date().toISOString() })
      } else {
        this.host.leases.bindTicket(woId, ticket.id, 'work')
      }
      // Immediately send initial liveness heartbeat (`working` while lightweight intake runs; `handleWorkerIdle` flips to `standby`/`waiting_reply` as soon as the turn ends).
      await this.sendHeartbeat(woId, 'DSH Worker 已接入工单，正在轻量读取上下文', 'DSH-Worker', woId, opts.signal, {
        activityState: 'working',
        waitingFor: '',
      })
      return {
        woId,
        ticketId: ticket.id,
        leaseId: lease.leaseId,
        workerSuffix: lease.workerSuffix,
        created: true,
      }
    } finally {
      this.inflightWo.delete(woId)
    }
  }

  /**
   * Periodic sync pass:
   * 1) If `autoClaimPool` is enabled, discovers open work orders in `/v3/work-orders/pool` matching `envScope`
   *    and deterministically dispatches a dedicated `#W1` Worker for each.
   * 2) For every active leased work order, pulls incremental messages (`after_seq`) and `active_hold` status.
   */
  async syncOnce(signal?: AbortSignal): Promise<{ dispatched: number; messages: number }> {
    const client = this.host.masterClient()
    const cfg = this.host.config()
    if (!client || !cfg) return { dispatched: 0, messages: 0 }

    let dispatched = 0
    let messages = 0

    if (cfg.autoClaimPool) {
      const pool = await client.listPool({ stage: 'all' }, signal)
      const wantDemo = cfg.envScope === 'demo'
      const poolRows = Array.isArray(pool.work_orders) ? pool.work_orders : (pool.items ?? [])
      for (const item of poolRows) {
        const woId = String(item.work_order_id ?? '').trim()
        if (!woId) continue
        const itemScope = String(item.env_scope ?? '').trim().toLowerCase()
        if (itemScope ? itemScope !== cfg.envScope : Boolean(item.is_demo) !== wantDemo) continue
        if (isPlatformBugOrder(item)) continue
        const status = String(item.status ?? '').trim().toLowerCase()
        const stage = String(item.stage ?? '').trim().toLowerCase()
        if (status === 'closed' || status === 'merged' || status === 'cancelled' || stage === 'closed' || stage === 'merged') continue
        if (this.host.leases.ticketIdFor(woId)) continue
        const title = String(item.issue_title ?? woId).trim()
        try {
          const res = await this.ensureDispatchedWorkOrder(
            woId,
            title,
            buildInitialIntakePrompt(woId, title),
            { folderKey: String(item.folder_key ?? '').trim() || undefined, signal },
          )
          if (res.created) dispatched++
        } catch (error) {
          if (error instanceof OpsApiError && (error.status === 403 || error.code === 'platform_bug_bot_forbidden')) {
            this.host.logger?.warn('Skipped forbidden open-pool work order %s (%s)', woId, error.code)
            continue
          }
          throw error
        }
      }
    }

    for (const lease of this.host.leases.listActive()) {
      if (lease.workerRole === 'kb_summary') continue
      messages += await this.syncWorkOrderMessagesAndHold(lease.woId, lease.ticketId, lease.workerActorId, signal)
    }

    // Reconcile stopped / completed / revoked local leases against remote work-order runs (fallback for missed SSE restart events)
    for (const stoppedLease of this.host.leases.listRestartEligible()) {
      await this.reconcileStoppedLeaseRestart(stoppedLease, signal)
    }
    return { dispatched, messages }
  }

  /**
   * Sends a single liveness heartbeat (`POST /v3/agent/runs/{run_id}/heartbeat`) for an active Worker lease.
   * Handles `409 control_halted`, `401` revoked lease, and `403 agent_membership_revoked` deterministically.
   */
  async sendHeartbeat(
    woId: string,
    actionText = '',
    toolName = 'DSH-Worker',
    targetName = '',
    signal?: AbortSignal,
    activity?: { activityState?: WorkerActivityState; waitingFor?: string },
  ): Promise<boolean> {
    const lease = this.host.leases.get(woId)
    if (!lease || lease.workerRole !== 'worker' || lease.status !== 'active' || !lease.runId || !lease.workerToken) {
      return false
    }
    try {
      await this.host.leases.clientFor(woId).reportHeartbeat(
        lease.runId,
        {
          action_text: actionText,
          tool_name: toolName,
          target_name: targetName || woId,
          ...(activity?.activityState ? { activity_state: activity.activityState } : {}),
          ...(activity?.waitingFor !== undefined ? { waiting_for: activity.waitingFor } : {}),
        },
        signal,
      )
      return true
    } catch (error) {
      if (error instanceof OpsApiError) {
        if (error.status === 401) {
          this.host.leases.updateControlState(woId, { status: 'revoked', workerToken: '' })
          if (lease.ticketId) await this.host.haltWorkerTurn(lease.ticketId, 'lease_revoked').catch(() => {})
          return false
        }
        if (error.status === 403 && (error.code === 'agent_membership_revoked' || error.code === 'agent_must_reinvite')) {
          this.host.leases.updateControlState(woId, { status: 'revoked', removedFromOrder: true, workerToken: '' })
          if (lease.ticketId) {
            await this.host.haltWorkerTurn(lease.ticketId, 'member_removed_from_order').catch(() => {})
            const ticket = this.host.store.tickets.get(lease.ticketId)
            if (ticket && liveTicket(ticket)) this.host.engine.stopTicket(lease.ticketId, 'member_removed_from_order')
          }
          return false
        }
        if (error.status === 409 && (error.code === 'control_halted' || error.code === 'admin_override_stop')) {
          // Immediately reconcile authoritative control state so pause/stop/admin-override takes effect without waiting for next poll.
          await this.pollSingleLeaseControl(lease, signal).catch(() => {})
          return false
        }
      }
      return false
    }
  }

  /** Sends periodic liveness heartbeats (45s cadence < 120s server threshold) with accurate `working` / `standby` / `waiting_reply` activity state. */
  async sendActiveHeartbeats(signal?: AbortSignal): Promise<number> {
    let sent = 0
    for (const lease of this.host.leases.listActive()) {
      if (lease.workerRole !== 'worker' || lease.status !== 'active' || !lease.runId || !lease.workerToken) continue
      const running = this.host.isTurnRunning(lease.ticketId)
      const idleActivity = running
        ? { activityState: 'working' as const, waitingFor: '', actionText: 'DSH Worker 正在响应 @ 指令' }
        : resolveIdleHeartbeatActivity(this.host.store.tickets.get(lease.ticketId))
      const ok = await this.sendHeartbeat(
        lease.woId,
        idleActivity.actionText,
        'DSH-Worker',
        lease.woId,
        signal,
        { activityState: idleActivity.activityState, waitingFor: idleActivity.waitingFor },
      )
      if (ok) sent++
    }
    return sent
  }

  private async reconcileStoppedLeaseRestart(
    lease: ReturnType<WorkerLeaseManager['listRestartEligible']>[number],
    signal?: AbortSignal,
  ): Promise<void> {
    const { woId, runId: stoppedRunId, workerActorId, workerSuffix, roundNo: lastRoundNo } = lease
    const client = this.host.masterClient()
    if (!client) return
    let detail: Record<string, unknown>
    try {
      detail = await client.getWorkOrder(woId, 0, signal)
    } catch (error) {
      if (error instanceof OpsApiError && error.status === 403 && error.code === 'agent_must_reinvite') {
        this.host.leases.updateControlState(woId, { status: 'revoked', removedFromOrder: true, workerToken: '' })
      }
      return
    }
    const wo = (detail.work_order && typeof detail.work_order === 'object' ? detail.work_order : detail) as Record<string, unknown>
    const status = String(wo.status ?? '').trim().toLowerCase()
    if (status === 'closed' || status === 'merged' || status === 'cancelled') return
    const platformBug = isPlatformBugOrder(wo)

    const candidates: Array<Record<string, unknown>> = []
    if (wo.latest_run && typeof wo.latest_run === 'object') candidates.push(wo.latest_run as Record<string, unknown>)
    if (wo.active_run && typeof wo.active_run === 'object') candidates.push(wo.active_run as Record<string, unknown>)
    for (const keyName of ['agent_runs', 'runs']) {
      const list = wo[keyName]
      if (Array.isArray(list)) {
        for (const r of list) if (r && typeof r === 'object') candidates.push(r as Record<string, unknown>)
      }
    }
    const eligible = candidates.filter(r => {
      const runId = String(r.run_id ?? '').trim()
      const runStatus = String(r.status ?? '').trim().toLowerCase()
      const actor = String(r.agent_actor_id ?? r.actor_id ?? '').trim()
      if (!runId || runId === stoppedRunId || runStatus !== 'running') return false
      if (Number(r.admin_override_stop ?? 0) === 1) return false
      const matchesActor = !actor
        || actor === workerActorId
        || actor === `worker:${woId}:${workerSuffix}`
        || actor.startsWith(`worker:${woId}:`)
        || actor.startsWith(`sim:worker:${woId}:`)
      if (!matchesActor) return false
      const remoteRound = typeof r.round_no === 'number' && Number.isFinite(r.round_no) ? Math.trunc(r.round_no) : undefined
      if (lastRoundNo !== undefined && remoteRound !== undefined && remoteRound <= lastRoundNo) return false
      // Section 7 rule: on historical platform-BUG orders with an existing Worker, only renew when an engineer explicitly restarted (`started_by LIKE 'human:%'`).
      if (platformBug && !String(r.started_by ?? '').trim().startsWith('human:')) return false
      return true
    })
    if (!eligible.length) return
    eligible.sort((a, b) => {
      const ra = typeof a.round_no === 'number' ? a.round_no : 0
      const rb = typeof b.round_no === 'number' ? b.round_no : 0
      if (rb !== ra) return rb - ra
      const aUnacked = a.executor_acked_at == null ? 1 : 0
      const bUnacked = b.executor_acked_at == null ? 1 : 0
      return bUnacked - aUnacked
    })
    const restartedRun = eligible[0]!
    const newRunId = String(restartedRun.run_id ?? '').trim()
    await this.handleControlEvent({
      seqId: 0,
      event: 'agent.worker_restart_requested',
      hubInstanceId: '',
      envScope: this.host.config()?.envScope ?? 'prod',
      runId: newRunId,
      workOrderId: woId,
      commandId: '',
      action: 'restart',
      divisionVersion: typeof restartedRun.division_version === 'number' ? restartedRun.division_version : undefined,
      data: {
        ...restartedRun,
        prev_run_id: stoppedRunId,
        worker_suffix: workerSuffix,
        run_id: newRunId,
        restarted_by: String(restartedRun.started_by ?? restartedRun.restarted_by ?? 'engineer'),
        issue_title: String(wo.issue_title ?? woId),
        ...(wo.folder_key ? { folder_key: wo.folder_key } : {}),
      },
    }, signal)
  }

  private async syncWorkOrderMessagesAndHold(
    woId: string,
    ticketId: string,
    workerActorId: string,
    signal?: AbortSignal,
  ): Promise<number> {
    let detail: Record<string, unknown>
    try {
      const lastSeq = this.host.store.get(KV.ops.lastSeqByWo(woId)) ?? 0
      detail = await this.host.leases.clientFor(woId).getWorkOrder(woId, lastSeq, signal)
    } catch (error) {
      if (error instanceof OpsApiError && (error.status === 401 || error.status === 403 || error.status === 404)) {
        return 0
      }
      throw error
    }

    const wo = (detail.work_order && typeof detail.work_order === 'object' ? detail.work_order : detail) as Record<string, unknown>
    const hold = wo.active_hold && typeof wo.active_hold === 'object' ? (wo.active_hold as Record<string, unknown>) : null
    if (hold && String(hold.status ?? '').toLowerCase() === 'active') {
      const holdSig = String(hold.hold_id ?? hold.updated_at ?? hold.reason ?? 'active')
      this.activeHolds.set(woId, holdSig)
      // Negotiated hold does NOT interrupt an in-flight turn (Review Focus #3).
      // Only checkpoint immediately if the Worker is already idle right now.
      if (!this.host.isTurnRunning(ticketId)) {
        await this.checkpointNegotiatedHoldIfIdle(woId, ticketId, holdSig, signal)
      }
    } else {
      this.activeHolds.delete(woId)
    }

    const rawMessages = Array.isArray(wo.messages)
      ? (wo.messages as Array<Record<string, unknown>>)
      : Array.isArray(detail.messages)
        ? (detail.messages as Array<Record<string, unknown>>)
        : []
    return this.withWoLock(woId, async () => {
      const freshLease = this.host.leases.get(woId)
      const effectiveWorkerId = freshLease?.workerActorId || workerActorId
      const canTrigger = Boolean(
        freshLease
        && freshLease.status === 'active'
        && freshLease.workerRole === 'worker'
        && !freshLease.adminOverrideStopped
        && !freshLease.removedFromOrder,
      )
      let maxSeq = this.host.store.get(KV.ops.lastSeqByWo(woId)) ?? 0
      let deliveredCount = 0
      for (const msg of rawMessages) {
        const seq = Number(msg.seq ?? 0)
        if (!Number.isFinite(seq) || seq <= maxSeq) continue
        const senderId = String(msg.sender_actor_id ?? msg.sender_id ?? '').trim()
        const senderType = String(msg.sender_type ?? '').trim().toLowerCase()
        const rawText = String(msg.text ?? msg.content ?? '').trim()
        const hasAttachments = Array.isArray(msg.attachments) && msg.attachments.length > 0
        const text = rawText || (hasAttachments ? '[附图消息，请查看共享区最新附件]' : '')
        if (!text || senderType === 'bot' || senderType === 'system' || senderId === effectiveWorkerId || senderId === 'bot:resolver' || senderId.startsWith(`worker:${woId}:`)) {
          maxSeq = seq
          continue
        }
        // Strict @mention-only trigger: ordinary chat messages advance cursor and NEVER wake the Worker
        const mentions = parseMessageMentions(msg)
        const isMentionedMe = freshLease ? isMentionTargetingLease(mentions, woId, freshLease) : false
        if (!isMentionedMe) {
          maxSeq = seq
          continue
        }
        if (!canTrigger) {
          // Mentions received while paused/stopped/removed must NOT replay retroactively after resume
          maxSeq = seq
          continue
        }
        const dedupKey = `${woId}:${seq}`
        if (this.deliveredMentionSeqs.has(dedupKey)) {
          maxSeq = seq
          continue
        }
        const senderName = String(msg.sender_name ?? senderId ?? '用户').trim()
        const trig = this.buildTrigger(
          key('ops', 'mention', woId, String(seq)),
          woId,
          senderId || senderName,
          true,
          buildMentionTriggerPrompt(senderName, senderType, seq, text),
          String(msg.created_at ?? new Date().toISOString()),
          { seq, senderType, senderName, mentioned: true },
        )
        const ticket = this.host.store.tickets.get(ticketId)
        // Allow waking live tickets AND tickets that ended naturally via worker `ready` report (never human-stopped tickets)
        if (ticket && (liveTicket(ticket) || ticket.ended?.by !== 'human')) {
          this.deliveredMentionSeqs.add(dedupKey)
          this.host.engine.deliverDirect(ticketId, trig, 'mention_only')
          deliveredCount++
          maxSeq = seq
          this.host.logger?.info('[ops-poll] Woke %s (%s) on @mention seq=%d from %s', woId, effectiveWorkerId, seq, senderName)
        } else {
          this.host.logger?.warn('[ops-poll] Could not wake %s on @mention seq=%d (ticket=%s endedBy=%s)', woId, seq, ticket ? ticket.id : 'missing', ticket?.ended?.by ?? 'none')
        }
      }
      if (maxSeq > (this.host.store.get(KV.ops.lastSeqByWo(woId)) ?? 0)) {
        this.host.store.set(KV.ops.lastSeqByWo(woId), maxSeq)
      }
      if (deliveredCount > 0) {
        await this.sendHeartbeat(woId, '收到 @ 指令，正在读取最新上下文并响应', 'DSH-Worker', woId, signal, {
          activityState: 'working',
          waitingFor: '',
        })
      }
      return deliveredCount
    })
  }

  /**
   * Invoked by `DshExecutor` whenever a Worker session naturally transitions to `idle`.
   * 1) Runs any deferred post-archive workspace cleanup.
   * 2) If the order is in negotiated `hold`, kills any lingering `ctx.jobs` and uploads a real
   *    `snapshotEvents()` checkpoint (`checkpoint_reason='hold'`) once per hold cycle.
   * 3) Immediately sends a `standby` / `waiting_reply` heartbeat so the workbench switches from green
   *    `响应中` back to blue `待命中 · @触发` within 1 second (no waiting for the 45s timer).
   */
  async handleWorkerIdle(ticketId: string, signal?: AbortSignal): Promise<void> {
    const woId = this.host.leases.woIdFor(ticketId)
    if (!woId) return
    await this.withWoLock(woId, async () => {
      const pendingDir = this.host.store.get(KV.ops.pendingWorkspaceCleanupByWo(woId))
      if (pendingDir && this.host.stateDir && !this.host.isTurnRunning(ticketId)) {
        await this.host.archiver.cleanupWorkspace(pendingDir, this.host.stateDir).catch(() => false)
        this.host.store.delete(KV.ops.pendingWorkspaceCleanupByWo(woId))
      }
      const holdSig = this.activeHolds.get(woId)
      if (holdSig) {
        await this.checkpointNegotiatedHoldInner(woId, ticketId, holdSig, signal)
      }
      const lease = this.host.leases.get(woId)
      if (lease && lease.workerRole === 'worker' && lease.status === 'active' && !this.host.isTurnRunning(ticketId)) {
        const idle = resolveIdleHeartbeatActivity(this.host.store.tickets.get(ticketId))
        await this.sendHeartbeat(woId, idle.actionText, 'DSH-Worker', woId, signal, {
          activityState: idle.activityState,
          waitingFor: idle.waitingFor,
        })
      }
    })
  }

  private async checkpointNegotiatedHoldIfIdle(
    woId: string,
    ticketId: string,
    holdSig: string,
    signal?: AbortSignal,
  ): Promise<void> {
    await this.withWoLock(woId, async () => {
      if (this.host.isTurnRunning(ticketId)) return
      await this.checkpointNegotiatedHoldInner(woId, ticketId, holdSig, signal)
    })
  }

  private async checkpointNegotiatedHoldInner(
    woId: string,
    ticketId: string,
    holdSig: string,
    signal?: AbortSignal,
  ): Promise<void> {
    const lastCheckpointed = this.host.store.get(KV.ops.holdCheckpointedByWo(woId))
    if (lastCheckpointed === holdSig) return
    await this.host.killResidualJobs(ticketId)
    await this.host.archiver.archive(woId, 'hold', {
      sessionId: workerSessionId(ticketId),
      contextSummary: `工单进入协商挂起（${holdSig}），本轮分析结束后自动存盘真实上下文并释放并发槽位`,
      signal,
    })
    this.host.store.set(KV.ops.holdCheckpointedByWo(woId), holdSig)
  }

  /**
   * Polls `/v3/agent/control-state` under each active leased Worker's scoped token so engineer
   * Pause/Stop/Division commands aimed at `worker:<wo_id>:W1` are handled promptly in host Node.js
   * without running any background shell job inside the Worker.
   */
  async pollActiveLeaseControls(signal?: AbortSignal): Promise<void> {
    for (const lease of this.host.leases.listActive()) {
      if (lease.workerRole === 'kb_summary') continue
      await this.pollSingleLeaseControl(lease, signal)
    }
  }

  private async pollSingleLeaseControl(
    lease: ReturnType<WorkerLeaseManager['listActive']>[number],
    signal?: AbortSignal,
  ): Promise<void> {
    if (!lease.workerToken) return
    let state: Awaited<ReturnType<OpsApiClient['getControlState']>>
    try {
      state = await this.host.leases.clientFor(lease.woId).getControlState(signal)
    } catch (error) {
      if (error instanceof OpsApiError && error.status === 401) {
        this.host.leases.updateControlState(lease.woId, { status: 'revoked', workerToken: '' })
        if (lease.ticketId) await this.host.haltWorkerTurn(lease.ticketId, 'lease_revoked').catch(() => {})
      } else if (error instanceof OpsApiError && error.status === 403 && (error.code === 'agent_membership_revoked' || error.code === 'agent_must_reinvite')) {
        this.host.leases.updateControlState(lease.woId, { status: 'revoked', removedFromOrder: true, workerToken: '' })
        if (lease.ticketId) {
          await this.host.haltWorkerTurn(lease.ticketId, 'member_removed_from_order').catch(() => {})
          const ticket = this.host.store.tickets.get(lease.ticketId)
          if (ticket && liveTicket(ticket)) this.host.engine.stopTicket(lease.ticketId, 'member_removed_from_order')
        }
      }
      return
    }

    let handledPauseCmd = false
    let handledStopCmd = false
    for (const cmd of state.pending_commands ?? []) {
      const cmdId = String(cmd.command_id ?? '').trim()
      const cmdType = String(cmd.command_type ?? cmd.action ?? '').trim().toLowerCase()
      if (!cmdId || this.ackedCommands.has(cmdId) || this.inFlightCommands.has(cmdId)) continue
      const evName = cmdType === 'stop' ? 'agent.stop' : cmdType === 'pause' ? 'agent.pause' : `agent.${cmdType}`
      if (evName === 'agent.pause') handledPauseCmd = true
      if (evName === 'agent.stop') handledStopCmd = true
      await this.handleControlEvent({
        seqId: 0,
        event: evName,
        hubInstanceId: String(state.hub_instance_id ?? ''),
        envScope: String(state.env_scope ?? ''),
        runId: String(cmd.run_id ?? lease.runId),
        workOrderId: String(cmd.work_order_id ?? lease.woId),
        commandId: cmdId,
        action: cmdType,
        divisionVersion: typeof cmd.division_version === 'number' ? cmd.division_version : lease.divisionVersion,
        data: cmd,
      }, signal)
    }

    if (handledPauseCmd || handledStopCmd) return

    // Reconcile authoritative run state (`pause_unconfirmed`, `stop_unconfirmed`, `stopped`, `completed`, `admin_override_stop`, division bumps)
    const freshLease = this.host.leases.get(lease.woId) ?? lease
    const matchingRun = (state.runs ?? []).find(r => String(r.run_id ?? '') === freshLease.runId)
    if (!matchingRun) return

    const remoteDiv = Number(matchingRun.division_version ?? freshLease.divisionVersion)
    const remoteStatus = String(matchingRun.status ?? '').toLowerCase()
    const adminOverride = Number(matchingRun.admin_override_stop ?? 0) === 1

    if (adminOverride && freshLease.status !== 'stopped') {
      await this.handleControlEvent({
        seqId: 0,
        event: 'agent.stop',
        hubInstanceId: String(state.hub_instance_id ?? ''),
        envScope: String(state.env_scope ?? ''),
        runId: freshLease.runId,
        workOrderId: freshLease.woId,
        commandId: '',
        action: 'stop',
        data: { ...matchingRun, is_admin_override: true, offline_converged: remoteStatus === 'stopped' },
      }, signal)
      return
    }
    if (remoteStatus === 'stopped' && freshLease.status !== 'stopped') {
      await this.handleControlEvent({
        seqId: 0,
        event: 'agent.stop',
        hubInstanceId: String(state.hub_instance_id ?? ''),
        envScope: String(state.env_scope ?? ''),
        runId: freshLease.runId,
        workOrderId: freshLease.woId,
        commandId: '',
        action: 'stop',
        data: { ...matchingRun, offline_converged: true },
      }, signal)
      return
    }
    if (remoteStatus === 'completed' && freshLease.status !== 'completed') {
      this.host.leases.markCompleted(freshLease.woId)
      return
    }
    if (!handledStopCmd && (remoteStatus === 'stop_requested' || remoteStatus === 'stop_unconfirmed') && freshLease.status !== 'stopped') {
      await this.handleControlEvent({
        seqId: 0,
        event: 'agent.stop',
        hubInstanceId: String(state.hub_instance_id ?? ''),
        envScope: String(state.env_scope ?? ''),
        runId: freshLease.runId,
        workOrderId: freshLease.woId,
        commandId: '',
        action: 'stop',
        data: matchingRun,
      }, signal)
      return
    }
    if (!handledPauseCmd && (remoteStatus === 'pause_requested' || remoteStatus === 'pause_unconfirmed') && freshLease.status !== 'paused') {
      await this.handleControlEvent({
        seqId: 0,
        event: 'agent.pause',
        hubInstanceId: String(state.hub_instance_id ?? ''),
        envScope: String(state.env_scope ?? ''),
        runId: freshLease.runId,
        workOrderId: freshLease.woId,
        commandId: '',
        action: 'pause',
        data: matchingRun,
      }, signal)
      return
    }

    const resumedFromPause = remoteStatus === 'running' && freshLease.status === 'paused' && remoteDiv >= freshLease.divisionVersion
    const liveDivisionBump = remoteStatus === 'running' && remoteDiv > freshLease.divisionVersion
    if (resumedFromPause || liveDivisionBump) {
      await this.handleControlEvent({
        seqId: 0,
        event: 'agent.division_confirmed',
        hubInstanceId: String(state.hub_instance_id ?? ''),
        envScope: String(state.env_scope ?? ''),
        runId: freshLease.runId,
        workOrderId: freshLease.woId,
        commandId: '',
        action: 'division_confirmed',
        divisionVersion: remoteDiv,
        data: matchingRun,
      }, signal)
    }
  }

  /** Handles normalized control events from master SSE, master WS, or active-lease control polling. */
  async handleControlEvent(ev: ControlEventEnvelope, signal?: AbortSignal): Promise<void> {
    const woId = ev.workOrderId || String(ev.data.work_order_id ?? '').trim()
    if (!woId && ev.event !== 'connected') return

    if (ev.event === 'agent.invited') {
      const title = String(ev.data.issue_title ?? woId).trim()
      await this.ensureDispatchedWorkOrder(
        woId,
        title,
        buildInitialIntakePrompt(woId, title),
        {
          actorId: String(ev.data.invited_by ?? 'engineer'),
          human: true,
          folderKey: String(ev.data.folder_key ?? '').trim() || undefined,
          reinvite: true,
          signal,
        },
      )
      return
    }

    if (ev.event === 'agent.mentioned') {
      await this.withWoLock(woId, async () => {
        const lease = this.host.leases.get(woId)
        const ticketId = lease?.ticketId ?? this.host.leases.ticketIdFor(woId)
        if (!lease || !ticketId) return
        if (lease.status !== 'active' || lease.workerRole !== 'worker' || lease.adminOverrideStopped || lease.removedFromOrder) return

        const senderId = String(ev.data.sender_id ?? ev.data.sender_actor_id ?? '').trim()
        const senderType = String(ev.data.sender_type ?? '').trim().toLowerCase()
        const senderName = String(ev.data.sender_name ?? senderId ?? '用户').trim()
        const rawText = String(ev.data.text ?? ev.data.content ?? '').trim()
        const hasAttachments = Array.isArray(ev.data.attachments) && ev.data.attachments.length > 0
        const text = rawText || (hasAttachments ? '[附图消息，请查看共享区最新附件]' : '')
        const seq = Number(ev.data.seq ?? 0)
        const targetWorkerId = String(ev.data.target_worker_id ?? ev.data.mentioned_id ?? '').trim()

        if (!text) return
        if (senderType === 'bot' || senderType === 'system') return
        if (senderId === lease.workerActorId || senderId === 'bot:resolver' || senderId.startsWith(`worker:${woId}:`)) return
        const canonicalWorkerId = `worker:${woId}:${lease.workerSuffix || 'W1'}`
        if (
          targetWorkerId
          && targetWorkerId !== 'bot:resolver'
          && targetWorkerId.toLowerCase() !== lease.workerActorId.toLowerCase()
          && targetWorkerId.toLowerCase() !== canonicalWorkerId.toLowerCase()
          && targetWorkerId.toLowerCase() !== `sim:${canonicalWorkerId}`.toLowerCase()
        ) {
          return
        }

        const prevSeq = this.host.store.get(KV.ops.lastSeqByWo(woId)) ?? 0
        const dedupKey = seq > 0 ? `${woId}:${seq}` : `${woId}:msg:${String(ev.data.msg_id ?? ev.seqId ?? Date.now())}`
        if (this.deliveredMentionSeqs.has(dedupKey)) return
        if (Number.isFinite(seq) && seq > 0 && seq <= prevSeq) return

        const ticket = this.host.store.tickets.get(ticketId)
        // Allow waking live tickets AND tickets that ended naturally via worker `ready` report (never human-stopped tickets)
        if (!ticket || (!liveTicket(ticket) && ticket.ended?.by === 'human')) return

        const trig = this.buildTrigger(
          key('ops', 'mention', woId, seq > 0 ? String(seq) : String(ev.data.msg_id ?? ev.seqId ?? Date.now())),
          woId,
          senderId || senderName,
          true,
          buildMentionTriggerPrompt(senderName, senderType, Number.isFinite(seq) ? seq : 0, text),
          String(ev.data.created_at ?? new Date().toISOString()),
          {
            seq: Number.isFinite(seq) ? seq : 0,
            msgId: String(ev.data.msg_id ?? ''),
            senderType,
            senderName,
            mentioned: true,
          },
        )
        this.deliveredMentionSeqs.add(dedupKey)
        if (Number.isFinite(seq) && seq > prevSeq) {
          this.host.store.set(KV.ops.lastSeqByWo(woId), seq)
        }
        this.host.engine.deliverDirect(ticketId, trig, 'mention_only')
        this.host.logger?.info('[ops-sse] Woke %s (%s) on agent.mentioned seq=%d from %s', woId, lease.workerActorId || canonicalWorkerId, seq, senderName)
        await this.sendHeartbeat(woId, '收到 @ 指令，正在读取最新上下文并响应', 'DSH-Worker', woId, signal, {
          activityState: 'working',
          waitingFor: '',
        })
      })
      return
    }

    if (ev.event === 'agent.pause' || ev.event === 'agent.stop') {
      if (ev.commandId && (this.ackedCommands.has(ev.commandId) || this.inFlightCommands.has(ev.commandId))) return
      if (ev.commandId) this.inFlightCommands.add(ev.commandId)
      try {
        await this.withWoLock(woId, async () => {
          const lease = this.host.leases.get(woId)
          const ticketId = lease?.ticketId ?? this.host.leases.ticketIdFor(woId)
          if (!lease || !ticketId) return
          const targetRunId = ev.runId || lease.runId
          const isStop = ev.event === 'agent.stop'
          const offlineConverged = Boolean(ev.data.offline_converged)
          const stopReason = String(ev.data.reason ?? '').trim()
          const removedFromOrder = isStop && stopReason === 'member_removed_from_order'
          const isAdminOverride = Boolean(ev.data.is_admin_override) || Number(ev.data.admin_override_stop ?? 0) === 1

          // Deduplicate duplicate offline-converged / stop notifications for an already-stopped run
          if (isStop && !ev.commandId && (lease.status === 'stopped' || lease.status === 'revoked') && lease.runId === targetRunId) {
            if (removedFromOrder && !lease.removedFromOrder) {
              this.host.leases.updateControlState(woId, { status: 'revoked', removedFromOrder: true, workerToken: '' })
            } else if (isAdminOverride && !lease.adminOverrideStopped) {
              this.host.leases.updateControlState(woId, { adminOverrideStopped: true, workerToken: '' })
            }
            return
          }

          await this.host.haltWorkerTurn(ticketId, ev.event)

          // Section 5.3: `force-offline-stop` (`offline_converged: true`) has ALREADY set run='stopped' and revoked the lease.
          // Do NOT call `/worker-context` or `/ack` with the dead token; immediately clear local state and stop the ticket.
          if (isStop && offlineConverged) {
            this.host.leases.updateControlState(woId, {
              status: removedFromOrder ? 'revoked' : 'stopped',
              workerToken: '',
              ...(isAdminOverride ? { adminOverrideStopped: true } : {}),
              ...(removedFromOrder ? { removedFromOrder: true } : {}),
            })
            if (ev.commandId) this.ackedCommands.add(ev.commandId)
            const ticket = this.host.store.tickets.get(ticketId)
            if (ticket && liveTicket(ticket)) this.host.engine.stopTicket(ticketId, 'offline_converged_stop')
            return
          }

          let finalStatus: 'paused' | 'stopped' = isStop ? 'stopped' : 'paused'
          this.host.leases.updateControlState(woId, {
            status: finalStatus,
            ...(isAdminOverride ? { adminOverrideStopped: true } : {}),
            ...(removedFromOrder ? { removedFromOrder: true } : {}),
          })

          if (lease.workerToken) {
            try {
              // V3WorkerContextArchiveRequest.checkpoint_reason accepts Literal["hold", "archive", "handoff", "manual"]
              await this.host.archiver.archive(woId, isStop ? 'archive' : 'hold', {
                sessionId: workerSessionId(ticketId),
                contextSummary: isStop ? '收到工程师停止指令，已保存终止前真实上下文并释放槽位' : '收到工程师暂停指令，已保存暂停检查点并等待新分工',
                signal,
              })
            } catch { /* Best-effort archive even if lease is being revoked. */ }
          }

          if (targetRunId && lease.workerToken) {
            try {
              await this.host.leases.clientFor(woId).ackControl(
                targetRunId,
                {
                  status: finalStatus,
                  command_id: ev.commandId || undefined,
                  done_summary: finalStatus === 'stopped'
                    ? '已立即中止当前分析并保存上下文检查点。'
                    : '已立即暂停当前分析并释放执行槽位，等待新分工指令。',
                  ask_division: finalStatus === 'paused',
                },
                signal,
              )
            } catch (error) {
              // Section 4.3 / 8.2: stop ALWAYS takes precedence over pause (`409 stop_takes_precedence`).
              if (!isStop && error instanceof OpsApiError && error.status === 409 && error.code === 'stop_takes_precedence') {
                finalStatus = 'stopped'
                this.host.leases.updateControlState(woId, { status: 'stopped' })
                try {
                  await this.host.leases.clientFor(woId).ackControl(
                    targetRunId,
                    {
                      status: 'stopped',
                      done_summary: '检测到停止指令覆盖暂停，已立即停止并释放槽位。',
                      ask_division: false,
                    },
                    signal,
                  )
                } catch { /* Already stopped/revoked. */ }
              }
            }
          }

          if (ev.commandId) this.ackedCommands.add(ev.commandId)

          if (finalStatus === 'stopped') {
            // Section 5.1: server immediately revokes lease upon `ack(stopped)`; clear dead token locally.
            this.host.leases.updateControlState(woId, {
              status: removedFromOrder ? 'revoked' : 'stopped',
              workerToken: '',
              ...(isAdminOverride ? { adminOverrideStopped: true } : {}),
              ...(removedFromOrder ? { removedFromOrder: true } : {}),
            })
            const ticket = this.host.store.tickets.get(ticketId)
            if (ticket && liveTicket(ticket)) {
              this.host.engine.stopTicket(ticketId, removedFromOrder ? 'member_removed_from_order' : 'engineer_stop')
            }
          }
        })
      } finally {
        if (ev.commandId) this.inFlightCommands.delete(ev.commandId)
      }
      return
    }

    if (ev.event === 'agent.division_confirmed') {
      await this.withWoLock(woId, async () => {
        const lease = this.host.leases.get(woId)
        const ticketId = lease?.ticketId ?? this.host.leases.ticketIdFor(woId)
        if (!lease || !ticketId) return
        if (lease.adminOverrideStopped || lease.removedFromOrder) return
        const nextDiv = ev.divisionVersion ?? Number(ev.data.division_version ?? lease.divisionVersion + 1)
        if (lease.status === 'active' && nextDiv <= lease.divisionVersion) return
        this.host.leases.updateControlState(woId, { status: 'active', divisionVersion: nextDiv })
        // Section 4.4: server resets `executor_acked_at = NULL` on /division resume; send immediate `working` heartbeat so card turns green.
        await this.sendHeartbeat(woId, `已确认分工 (v${nextDiv})，恢复响应`, 'DSH-Worker', woId, signal, {
          activityState: 'working',
          waitingFor: '',
        })
        const agentTask = String(ev.data.agent_task ?? '').trim()
        const humanTask = String(ev.data.human_task ?? '').trim()
        const divisionText = String(ev.data.division_text ?? ev.data.note ?? '').trim()
        const summaryLines = [
          `[分工已更新 division_version=${nextDiv}]`,
          agentTask ? `Agent 任务范围：${agentTask}` : '',
          humanTask ? `工程师协同分工：${humanTask}` : '',
          divisionText || (!agentTask && !humanTask ? '工程师已确认最新分工，请继续处理。' : ''),
        ].filter(Boolean).join('\n')
        const trig = this.buildTrigger(
          key('ops', 'division', woId, String(nextDiv), String(ev.seqId || Date.now())),
          woId,
          String(ev.data.engineer_id ?? 'engineer'),
          true,
          summaryLines,
          new Date().toISOString(),
          { divisionVersion: nextDiv, ...(agentTask ? { agentTask } : {}), ...(humanTask ? { humanTask } : {}) },
        )
        this.host.engine.deliverDirect(ticketId, trig, `division_version=${nextDiv}`)
      })
      return
    }

    if (ev.event === 'agent.worker_restart_requested' || ev.event === 'agent.restart') {
      await this.withWoLock(woId, async () => {
        const currentLease = this.host.leases.get(woId)
        const ticketId = this.host.leases.ticketIdFor(woId)
        const suffix = String(ev.data.worker_suffix ?? currentLease?.workerSuffix ?? 'W1').trim() || 'W1'
        const targetRunId = ev.runId || String(ev.data.run_id ?? '').trim()
        const prevRunId = String(ev.data.prev_run_id ?? '').trim()
        const roundNo = typeof ev.data.round_no === 'number' && Number.isFinite(ev.data.round_no)
          ? Math.trunc(ev.data.round_no)
          : undefined
        const agentTask = String(ev.data.agent_task ?? '').trim()
        const humanTask = String(ev.data.human_task ?? '').trim()
        const restartedBy = String(ev.data.restarted_by ?? 'engineer').trim()
        const restartedByName = String(ev.data.restarted_by_name ?? restartedBy).trim()
        const reason = String(ev.data.reason ?? '').trim()

        // Deduplicate if this exact restarted run_id is already active on a valid lease
        if (currentLease && currentLease.status === 'active' && targetRunId && currentLease.runId === targetRunId && currentLease.workerToken) {
          return
        }

        if (ticketId) {
          let renewed: Awaited<ReturnType<WorkerLeaseManager['renewForRestart']>>
          try {
            renewed = await this.host.leases.renewForRestart(
              woId,
              ticketId,
              suffix,
              targetRunId,
              {
                taskScope: agentTask || `Restarted DSH Worker #${suffix} for ${woId}`,
                roundNo,
                signal,
              },
            )
          } catch (error) {
            if (error instanceof OpsApiError && (error.status === 403 || error.status === 409)) {
              this.host.logger?.warn('Restart renewal for %s refused by server (%d %s): %s', woId, error.status, error.code, error.message)
              return
            }
            throw error
          }
          if (ev.divisionVersion && ev.divisionVersion > renewed.divisionVersion) {
            this.host.leases.updateControlState(woId, { divisionVersion: ev.divisionVersion })
          }
          // Section 6.3 step 4: immediately report `working` heartbeat on new run_id so workbench switches from `waiting_executor` -> green `active`.
          await this.sendHeartbeat(
            woId,
            agentTask ? `新一轮任务已拉起：${agentTask}` : '新一轮 Worker 已续签上线',
            'DSH-Worker',
            woId,
            signal,
            { activityState: 'working', waitingFor: '' },
          )

          const wakeLines = [
            `工程师 ${restartedByName} 已重新拉起本工单 Worker（#${renewed.workerSuffix}${roundNo ? ` · 第 ${roundNo} 轮` : ''}，新租约已续签，run_id=${renewed.runId}${prevRunId ? `，接续自 ${prevRunId}` : ''}）。`,
            agentTask ? `本轮 Agent 任务范围：${agentTask}` : '',
            humanTask ? `本轮工程师分工：${humanTask}` : '',
            reason ? `重拉说明：${reason}` : '',
            agentTask
              ? '请先调用 ops_get_work_order(after_seq=0) 核对最新对话与共享区文件清单；若上述任务范围已明确给出具体步骤请直接按步协助，完成后立即回复并调用 orchestrator_report(state="waiting") 回到待命态等待 @ 指令。'
              : '请轻量调用 ops_get_work_order(after_seq=0) 核对最新上下文后简短回复并调用 orchestrator_report(state="waiting") 进入待命态，等待人工在对话中 @我 下达具体指令。',
          ].filter(Boolean).join('\n')

          const trig = this.buildTrigger(
            key('ops', 'restart', woId, targetRunId || renewed.runId || String(Date.now())),
            woId,
            restartedBy,
            true,
            wakeLines,
            new Date().toISOString(),
            {
              restarted: true,
              runId: renewed.runId,
              ...(prevRunId ? { prevRunId } : {}),
              ...(roundNo !== undefined ? { roundNo } : {}),
              ...(agentTask ? { agentTask } : {}),
              ...(humanTask ? { humanTask } : {}),
            },
          )
          this.host.engine.wakeForSummary(ticketId, trig, 'engineer_restart')
        } else {
          // Fresh local state taking over an existing server-restarted Worker (e.g. after host migration or historical platform-BUG order restart):
          // pass workerSuffix + targetRunId + reuseExisting=true so server renews #W1 on the engineer-restarted run directly!
          try {
            await this.ensureDispatchedWorkOrder(
              woId,
              String(ev.data.issue_title ?? woId),
              [
                `工程师 ${restartedByName} 已重新拉起工单 ${woId}（#${suffix}${roundNo ? ` · 第 ${roundNo} 轮` : ''}，run_id=${targetRunId}${prevRunId ? `，接续自 ${prevRunId}` : ''}）。`,
                agentTask ? `本轮 Agent 任务范围：${agentTask}` : '',
                humanTask ? `本轮工程师分工：${humanTask}` : '',
                agentTask
                  ? '请先调用 ops_get_work_order(after_seq=0) 核对最新对话与共享区文件清单；若任务范围明确请先执行该步骤，完成后简短汇报并进入待命等待 @ 指令。'
                  : '请轻量调用 ops_get_work_order(after_seq=0) 核对最新上下文后简短回复并进入待命态，等待人工在对话中 @我 下达具体指令。',
              ].filter(Boolean).join('\n'),
              {
                actorId: restartedBy,
                human: true,
                folderKey: String(ev.data.folder_key ?? '').trim() || undefined,
                workerSuffix: suffix,
                targetRunId: targetRunId || undefined,
                reuseExisting: true,
                roundNo,
                taskScope: agentTask || `Restarted DSH Worker #${suffix} for ${woId}`,
                signal,
              },
            )
          } catch (error) {
            if (error instanceof OpsApiError && (error.status === 403 || error.status === 409)) {
              this.host.logger?.warn('Fresh restart takeover for %s refused by server (%d %s): %s', woId, error.status, error.code, error.message)
              return
            }
            throw error
          }
        }
      })
      return
    }

    if (ev.event === 'archive.knowledge_summary_required' || ev.event === 'work_order.archive_knowledge_summary') {
      await this.handleArchiveSummaryEvent(ev.data, signal)
      return
    }

    if (ev.event === 'machine.tools_changed') {
      const ticketId = this.host.leases.ticketIdFor(woId)
      if (!ticketId) return
      const ticket = this.host.store.tickets.get(ticketId)
      if (!ticket || !liveTicket(ticket)) return
      const trig = this.buildTrigger(
        key('ops', 'tools-changed', woId, String(ev.seqId || Date.now())),
        woId,
        'ops-platform',
        false,
        `现场机台工具目录或授权已更新，请重新调用 f2_machine_get_access 获取最新 revision 与 catalog_version。`,
        new Date().toISOString(),
        { toolsChanged: true },
      )
      this.host.engine.deliverDirect(ticketId, trig)
    }
  }

  /** Handles a Bot WS event from `/bots/ws`. */
  async handleBotWsEvent(ev: BotWsEvent, signal?: AbortSignal): Promise<void> {
    if (ev.eventId > 0) {
      const prev = this.host.store.get(KV.ops.wsLastEventId) ?? 0
      if (ev.eventId <= prev) return
      this.host.store.set(KV.ops.wsLastEventId, ev.eventId)
    }
    const cfg = this.host.config()
    if (ev.sandbox && cfg?.envScope === 'prod') return

    if (ev.event === 'work_order.archive_knowledge_summary') {
      await this.handleArchiveSummaryEvent(ev.data, signal)
      return
    }
    if (ev.event === 'work_order.created' && cfg?.autoClaimPool) {
      const woId = String(ev.data.work_order_id ?? '').trim()
      if (!woId || (Boolean(ev.data.is_demo) && cfg.envScope === 'prod')) return
      if (isPlatformBugOrder(ev.data)) return
      const title = String(ev.data.issue_title ?? woId).trim()
      try {
        await this.ensureDispatchedWorkOrder(
          woId,
          title,
          buildInitialIntakePrompt(woId, title),
          { folderKey: String(ev.data.folder_key ?? '').trim() || undefined, signal },
        )
      } catch (error) {
        if (error instanceof OpsApiError && (error.status === 403 || error.code === 'platform_bug_bot_forbidden')) {
          return
        }
        throw error
      }
    }
  }

  /**
   * Mandatory closure knowledge summary & real Worker context dual-archive handler.
   * Reuses the existing `worker-<ticketId>` session if this order had one (even if previously stopped),
   * or creates a dedicated `#KB1` summary Ticket for pure-human orders.
   */
  async handleArchiveSummaryEvent(data: Record<string, unknown>, signal?: AbortSignal): Promise<void> {
    const woId = String(data.work_order_id ?? '').trim()
    const jobId = String(data.job_id ?? woId).trim()
    if (!woId) return
    if (this.host.store.get(KV.ops.kbCompletedByJob(jobId))) return
    const cfg = this.host.config()
    const dataScope = String(data.env_scope ?? '').trim().toLowerCase()
    if (cfg) {
      if (dataScope ? dataScope !== cfg.envScope : (Boolean(data.is_demo) && cfg.envScope === 'prod')) return
    }
    this.host.store.set(KV.ops.activeArchiveJobByWo(woId), jobId)

    const title = String(data.issue_title ?? woId).trim()
    const closureNote = String(data.closure_summary ?? data.resolution ?? '').trim()
    const summaryPrompt = [
      `【结案强制知识总结（只读模式）】工单 ${woId}（${title}）已结案进入归档（job_id=${jobId}）。`,
      closureNote ? `结案摘要参考：${closureNote}` : '',
      '请先调用 ops_get_work_order(include_worker_context=true) 核对全量对话、根因、措施及合并副单记录，',
      '随后编写结构化中文 Markdown 总结稿并调用 ops_submit_knowledge_summary 提交（系统将自动附带你的完整会话上下文双归档进工单文件夹）。',
      '注意：结案只读模式下禁止调用 F2 机台工具或 ops_post_message。',
    ].filter(Boolean).join('\n')

    const existingTicketId = this.host.leases.ticketIdFor(woId)
    const trig = this.buildTrigger(
      key('ops', 'kb', woId, jobId),
      woId,
      'ops-archive',
      true,
      summaryPrompt,
      new Date().toISOString(),
      { jobId, kbSummary: true },
    )

    if (existingTicketId && this.host.store.tickets.get(existingTicketId)) {
      await this.host.leases.ensureKbSummaryLease(woId, existingTicketId, signal)
      this.host.engine.wakeForSummary(existingTicketId, trig, `kb_summary:${jobId}`)
    } else {
      const predictedTicketId = key('ticket', key('decision', 'direct', trig.id))
      const lease = await this.host.leases.ensureKbSummaryLease(woId, predictedTicketId, signal)
      let resolvedFolderKey = String(data.folder_key ?? '').trim()
      if (!resolvedFolderKey) {
        try {
          const detail = await this.host.leases.clientFor(woId).getWorkOrder(woId, 0, signal)
          const woObj = (detail.work_order && typeof detail.work_order === 'object' ? detail.work_order : detail) as Record<string, unknown>
          resolvedFolderKey = String(woObj.folder_key ?? detail.folder_key ?? '').trim()
        } catch { /* Fall back to exact woId if detail lookup fails transiently. */ }
      }
      const ticket = this.host.engine.dispatchDirect(trig, {
        title: `[结案总结] ${woId} ${title}`.trim().slice(0, 200),
        scope: `${woId}:kb_summary`,
        worktreeName: resolveWorkOrderFolderName(resolvedFolderKey, woId),
        exactDirectory: true,
        note: `kb_summary:${jobId}`,
      })
      if (ticket.id !== predictedTicketId) {
        this.host.leases.save({ ...lease, ticketId: ticket.id, updatedAt: new Date().toISOString() })
      } else {
        this.host.leases.bindTicket(woId, ticket.id, 'kb_summary')
      }
    }
  }

  /**
   * Fallback reconciliation against `GET /v3/archive/overview` so no mandatory closure summary job
   * is ever lost across an `ops-api` restart or transient disconnect.
   */
  async reconcilePendingArchives(signal?: AbortSignal): Promise<number> {
    const client = this.host.masterClient()
    const cfg = this.host.config()
    if (!client || !cfg) return 0
    let overview: Record<string, unknown>
    try {
      overview = await client.getArchiveOverview(signal)
    } catch {
      return 0
    }
    const jobs = Array.isArray(overview.jobs) ? (overview.jobs as Array<Record<string, unknown>>) : []
    let triggered = 0
    for (const job of jobs) {
      // row_to_archive_job() exposes env_scope ("prod" | "demo" | "unknown"), never is_demo.
      // Fail-closed: only accept jobs whose env_scope explicitly matches cfg.envScope.
      const jobScope = String(job.env_scope ?? '').trim().toLowerCase()
      if (jobScope !== cfg.envScope) continue
      const kbStatus = String(job.kb_summary_status ?? '').trim().toLowerCase()
      if (kbStatus !== 'dispatched' && kbStatus !== 'pending' && kbStatus !== 'required') continue
      const jobId = String(job.job_id ?? '').trim()
      const woId = String(job.work_order_id ?? '').trim()
      if (!woId || !jobId) continue
      const existingLease = this.host.leases.get(woId)
      if (existingLease?.workerRole === 'kb_summary' && existingLease.status === 'active') continue
      if (this.host.store.get(KV.ops.kbCompletedByJob(jobId))) continue
      await this.handleArchiveSummaryEvent(job, signal)
      triggered++
    }
    return triggered
  }

  async markArchiveJobCompleted(woId: string, cleanupDir?: string): Promise<void> {
    const jobId = this.host.store.get(KV.ops.activeArchiveJobByWo(woId)) ?? woId
    this.host.store.set(KV.ops.kbCompletedByJob(jobId), new Date().toISOString())
    this.host.store.delete(KV.ops.activeArchiveJobByWo(woId))
    const ticketId = this.host.leases.ticketIdFor(woId)
    if (!ticketId) return
    const ticket = this.host.store.tickets.get(ticketId)
    if (ticket && liveTicket(ticket)) {
      this.host.engine.stopTicket(ticketId, 'kb_summary_completed')
    }
    if (cleanupDir && this.host.stateDir) {
      if (this.host.isTurnRunning(ticketId)) {
        this.host.store.set(KV.ops.pendingWorkspaceCleanupByWo(woId), cleanupDir)
      } else {
        await this.host.archiver.cleanupWorkspace(cleanupDir, this.host.stateDir).catch(() => false)
        this.host.store.delete(KV.ops.pendingWorkspaceCleanupByWo(woId))
      }
    }
  }
}

let activeLeaseProvider: (() => WorkerLeaseManager | undefined) | undefined

export const opsKind: SourceKind<OpsSourceConfig> = {
  kind: 'ops',
  title: { zh: '工单协作平台 (ops-platform-v3)', en: 'Work-Order Platform (ops-platform-v3)' },
  description: {
    zh: '直连工单协作平台 HTTPS/WSS/SSE，为每张工单派驻独立 Worker 租约，内置 22 个工单（含 Checklist / 计划表）与 F2 现场机台只读诊断工具。',
    en: 'Connects directly to ops-platform-v3 over HTTPS/WSS/SSE with per-order scoped Worker leases and 22 native ops/Checklist/Plan/F2 tools.',
  },
  schema: OpsSourceConfigSchema,
  fields: [
    { key: 'baseUrl', type: 'text', label: { zh: '工单平台地址 (HTTPS)', en: 'Platform Base URL (HTTPS)' } },
    { key: 'botToken', type: 'text', label: { zh: '主控机器人令牌 (bot:resolver)', en: 'Master Bot Token (bot:resolver)' } },
    {
      key: 'envScope',
      type: 'select',
      label: { zh: '运行环境', en: 'Environment Scope' },
      options: [
        { value: 'prod', label: { zh: '正式生产 (prod)', en: 'Production (prod)' } },
        { value: 'demo', label: { zh: '演示隔离 (demo)', en: 'Demo (demo)' } },
      ],
    },
    { key: 'analysisHost', type: 'text', label: { zh: '本机分析主机名', en: 'Analysis Host Name' } },
    { key: 'autoClaimPool', type: 'switch', label: { zh: '默认自动接开放池新工单', en: 'Auto-dispatch open pool work orders' } },
    { key: 'cleanupWorkspaceOnClose', type: 'switch', label: { zh: '结案归档后自动清理本单临时目录', en: 'Clean temporary workspace after closure archive' } },
    { key: 'pollSeconds', type: 'number', advanced: true, min: 5, max: 300, label: { zh: '工单增量对账间隔 / 秒', en: 'Sync interval / seconds' } },
    { key: 'controlPollSeconds', type: 'number', advanced: true, min: 2, max: 60, label: { zh: '活跃 Worker 控制面轮询 / 秒', en: 'Control poll interval / seconds' } },
  ],
  health: ['ops', 'ops-ws', 'ops-sse'],
  find: query => {
    const ids = [...new Set(query.match(/\bWO-[A-Z0-9-]+\b/g) ?? [])]
    return { threads: ids.map(id => `ops:${id}`), terms: ids }
  },
  scope: () => ({ listened: true, observed: true, row: 'ops' }),
  channel: {
    allowed: () => true,
    send: async (_host, message: OutboundMessage) => {
      const woId = String(message.channel.address.workOrderId ?? '').trim()
      const leases = activeLeaseProvider?.()
      if (!woId || !leases) return 'gone'
      const lease = leases.get(woId)
      if (!lease || lease.workerRole === 'kb_summary' || lease.status === 'completed' || lease.status === 'revoked') return 'gone'
      await leases.clientFor(woId).postMessage(woId, message.text, message.id)
      return 'sent'
    },
    link: address => ({
      url: address.url ?? '',
      label: { zh: `工单 ${address.workOrderId ?? ''}`, en: `Work Order ${address.workOrderId ?? ''}` },
    }),
  },
  environment: {
    variables: [
      { key: 'DSH_OPS_BASE_URL', description: { zh: '当前接入的工单平台地址（不含凭据）', en: 'Configured work-order platform URL (no credentials)' } },
      { key: 'DSH_OPS_ENV_SCOPE', description: { zh: '当前绑定运行环境（prod 或 demo）', en: 'Bound environment scope (prod or demo)' } },
      { key: 'DSH_OPS_WORK_ORDER_ID', description: { zh: '当前 Worker 绑定的工单号（WO-...）', en: 'Work-order ID bound to this Worker' } },
    ],
    values: ({ deployment, trigger }) => ({
      DSH_OPS_BASE_URL: deployment.ops.baseUrl,
      DSH_OPS_ENV_SCOPE: deployment.ops.envScope,
      DSH_OPS_WORK_ORDER_ID: trigger?.source === 'ops' ? String(trigger.meta.workOrderId ?? '') : '',
    }),
  },
}

export const name = 'dsh-ops-superagent-ops'
export const inject = ['orchestrator']

export function apply(ctx: Context): void {
  activeLeaseProvider = () => ctx.orchestrator.leases
  ctx.effect(() => () => { activeLeaseProvider = undefined }, 'ops: lease provider cleanup')
  ctx.effect(() => ctx.orchestrator.sources.register(opsKind), 'ops: source kind')
  ctx.effect(() => {
    const source = sourceContext(ctx.orchestrator, opsKind)
    const controller = new AbortController()
    const running = Promise.allSettled([
      watchBotWs(ctx, source, controller.signal),
      watchMasterSse(ctx, source, controller.signal),
      watchSyncAndControl(ctx, source, controller.signal),
    ])
    return async () => {
      controller.abort()
      await running
    }
  })
}

async function watchBotWs(ctx: Context, source: SourceContext, signal: AbortSignal): Promise<void> {
  await source.ready
  if (!source.configured()) { source.report('ops-ws', health('paused', 'setupPending')); return }
  let backoffMs = 2_000
  while (!signal.aborted) {
    const cfg = source.config<OpsSourceConfig>('ops')
    const opsController = ctx.orchestrator.opsController
    const client = ctx.orchestrator.opsClient?.()
    if (!cfg || !opsController || !client) {
      source.report('ops-ws', health('paused', 'sourceOff'))
      await delay(5_000, undefined, { signal }).catch(() => {})
      continue
    }
    try {
      const lastEventId = source.state.get(KV.ops.wsLastEventId) ?? 0
      await client.connectBotWs(lastEventId, signal, {
        onAuthOk: info => {
          backoffMs = 2_000
          source.report('ops-ws', { state: 'ready', detail: `WS online as ${info.botId}`, at: new Date().toISOString() })
        },
        onEvent: ev => opsController.handleBotWsEvent(ev, signal),
      })
    } catch (error) {
      if (!signal.aborted) {
        source.report('ops-ws', { state: 'error', detail: String(error), at: new Date().toISOString() })
      }
    }
    await delay(backoffMs, undefined, { signal }).catch(() => {})
    backoffMs = Math.min(backoffMs * 2, 60_000)
  }
}

async function watchMasterSse(ctx: Context, source: SourceContext, signal: AbortSignal): Promise<void> {
  await source.ready
  if (!source.configured()) { source.report('ops-sse', health('paused', 'setupPending')); return }
  let backoffMs = 2_000
  while (!signal.aborted) {
    const cfg = source.config<OpsSourceConfig>('ops')
    const opsController = ctx.orchestrator.opsController
    const client = ctx.orchestrator.opsClient?.()
    if (!cfg || !opsController || !client) {
      source.report('ops-sse', health('paused', 'sourceOff'))
      await delay(5_000, undefined, { signal }).catch(() => {})
      continue
    }
    try {
      const lastEventId = source.state.get(KV.ops.lastEventId) ?? 0
      await client.streamAgentEvents(lastEventId, signal, async ev => {
        if (ev.event === 'connected') {
          backoffMs = 2_000
          source.report('ops-sse', { state: 'ready', detail: `SSE connected (${ev.envScope || cfg.envScope})`, at: new Date().toISOString() })
          await opsController.reconcilePendingArchives(signal)
          return
        }
        if (ev.seqId > 0) source.state.set(KV.ops.lastEventId, ev.seqId)
        await opsController.handleControlEvent(ev, signal)
      })
    } catch (error) {
      if (!signal.aborted) {
        source.report('ops-sse', { state: 'error', detail: String(error), at: new Date().toISOString() })
      }
    }
    await delay(backoffMs, undefined, { signal }).catch(() => {})
    backoffMs = Math.min(backoffMs * 2, 60_000)
  }
}

async function watchSyncAndControl(ctx: Context, source: SourceContext, signal: AbortSignal): Promise<void> {
  await source.ready
  if (!source.configured()) { source.report('ops', health('paused', 'setupPending')); return }
  let lastFullSync = 0
  let lastHeartbeat = 0
  let failures = 0
  while (!signal.aborted) {
    const cfg = source.config<OpsSourceConfig>('ops')
    const opsController = ctx.orchestrator.opsController
    if (!cfg || !opsController) {
      source.report('ops', health('paused', 'sourceOff'))
      await delay(5_000, undefined, { signal }).catch(() => {})
      continue
    }
    try {
      await opsController.pollActiveLeaseControls(signal)
      const nowMs = Date.now()
      if (nowMs - lastHeartbeat >= HEARTBEAT_INTERVAL_MS) {
        await opsController.sendActiveHeartbeats(signal)
        lastHeartbeat = nowMs
      }
      if (nowMs - lastFullSync >= cfg.pollSeconds * 1000) {
        const stats = await opsController.syncOnce(signal)
        const kbCount = await opsController.reconcilePendingArchives(signal)
        lastFullSync = nowMs
        failures = 0
        source.report('ops', {
          state: 'ready',
          detail: `Synced: +${stats.dispatched} orders, +${stats.messages} msgs, +${kbCount} summaries`,
          at: new Date().toISOString(),
        })
      }
    } catch (error) {
      failures++
      if (!signal.aborted && failures >= 3) {
        source.report('ops', { state: 'error', detail: `Sync failed (${failures}x): ${String(error)}`, at: new Date().toISOString() })
      }
    }
    await delay(cfg.controlPollSeconds * 1000, undefined, { signal }).catch(() => {})
  }
}
