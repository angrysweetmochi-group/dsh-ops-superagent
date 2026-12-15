/**
 * Per-instance v1.1 Unified Agent MCP session manager (`WorkerMcpSessionManager`).
 *
 * Enforces strict per-instance isolation (keyed by `instanceKey = env|wo|actor|instanceId`):
 * - Durable local task inbox (`KV.ops.taskInboxByInstance`) & event deduplication written BEFORE advancing cursors
 * - Single-model-start task lifecycle (`get_task -> claim_task -> get_context -> ... -> finish_task`)
 * - Early-arriving approval sealing & single continuation dispatch
 * - Dynamic `order / machine / market` catalog caching with immediate invalidation on `machine.tools_changed`,
 *   `machine.hold_changed`, hold switch (A -> B), revocation, pause/stop, or `409 stale_*`
 * - Strict filtering: blocks `forms` (no personal forms on Workers), blocks `machine`/`market` in `kb_summary`,
 *   and prevents `market` extensions from shadowing reserved native/order/machine tool names
 * - Side-effect `operation_id` persistence & `lookup_operation` read-only status query on unknown/timeout results
 *   (NEVER auto-retries unknown writes and NEVER falls back to legacy REST/F2 on v1.1 timeouts)
 */
import { createHash } from 'node:crypto'
import type { Store } from '../app/store.ts'
import {
  KV,
  type PersistedMachineHold,
  type PersistedOperationRecord,
  type PersistedTaskQueueItem,
  type PersistedWorkerLease,
} from '../kv.ts'
import {
  OpsApiError,
  type AgentMcpCatalogRelease,
  type AgentMcpDescribeResult,
  type AgentMcpExecuteResult,
  type AgentMcpLookupOperationResult,
} from './client.ts'
import { leaseKeyOf, type WorkerLeaseManager } from './leases.ts'

const RESERVED_TOOL_PREFIXES = ['ops_', 'f2_machine_', 'orchestrator_', 'hub_']
const RESERVED_EXACT_NAMES = new Set([
  'read',
  'get_task',
  'claim_task',
  'get_context',
  'finish_task',
  'lookup_operation',
  'hub_catalog',
  'hub_describe',
  'hub_execute',
])

const UPLOAD_CAPABILITY_PATTERN = /(?:^|[._-])(upload|capture|commit_f2_asset)(?:$|[._-])/i
const HALTED_STATUSES = new Set(['paused', 'stopped', 'revoked', 'completed'])
const MAX_PROCESSED_EVENT_HISTORY = 500

export function isReservedToolName(toolName: string): boolean {
  const clean = toolName.trim()
  if (!clean) return true
  if (RESERVED_EXACT_NAMES.has(clean)) return true
  return RESERVED_TOOL_PREFIXES.some(prefix => clean.startsWith(prefix))
}

function stableArgsDigest(args: Record<string, unknown>): string {
  const sortObj = (v: unknown): unknown => {
    if (Array.isArray(v)) return v.map(sortObj)
    if (v && typeof v === 'object') {
      const out: Record<string, unknown> = {}
      for (const k of Object.keys(v as Record<string, unknown>).sort()) {
        out[k] = sortObj((v as Record<string, unknown>)[k])
      }
      return out
    }
    return v
  }
  return createHash('sha256').update(JSON.stringify(sortObj(args))).digest('hex').slice(0, 24)
}

function isTransportOrTimeoutError(error: unknown): boolean {
  if (error instanceof OpsApiError) {
    return error.code === 'unknown' || error.status === 504 || error.status === 408
  }
  const msg = error instanceof Error ? `${error.name} ${error.message}` : String(error)
  return /TimeoutError|AbortError|fetch failed|ECONNRESET|ETIMEDOUT|UND_ERR|socket hang up|network/i.test(msg)
}

function parseHoldObject(raw: unknown): PersistedMachineHold | null {
  if (!raw || typeof raw !== 'object') return null
  const h = raw as Record<string, unknown>
  const holdId = String(h.hold_id ?? '').trim()
  if (!holdId) return null
  const rawRev = Number(h.hold_revision ?? 0)
  const holdRevision = Number.isFinite(rawRev) ? Math.trunc(rawRev) : 0
  const permissions = Array.isArray(h.permissions)
    ? h.permissions.map(p => String(p).trim().toUpperCase()).filter(Boolean)
    : []
  return {
    holdId,
    holdRevision,
    machine: String(h.machine ?? h.machine_key ?? h.machine_uuid ?? h.machine_label ?? '').trim(),
    ...(h.machine_label ? { machineLabel: String(h.machine_label).trim() } : {}),
    ...(h.app_id ? { appId: String(h.app_id).trim() } : {}),
    permissions,
    ...(h.machine_instance_revision ? { machineInstanceRevision: String(h.machine_instance_revision) } : {}),
    ...(h.machine_catalog_revision ? { machineCatalogRevision: String(h.machine_catalog_revision) } : {}),
  }
}

export interface CachedInstanceCatalog {
  revision: string
  items: AgentMcpCatalogRelease[]
  holdId: string | null
  holdRevision?: number
  fetchedAt: string
}

export interface EnqueueTaskResult {
  enqueued: boolean
  duplicate: boolean
  item: PersistedTaskQueueItem
  needsSealOldTask?: {
    taskRef: string
    taskRevision: number
    requestId?: string
  }
}

export interface BeginTaskResult {
  alreadyStarted: boolean
  taskRef: string
  taskRevision: number
  context: Record<string, unknown>
  catalog: CachedInstanceCatalog
  currentHold: PersistedMachineHold | null
}

/** Manages per-instance v1.1 MCP task queues, dynamic catalogs, hold snapshots, and operation receipts. */
export class WorkerMcpSessionManager {
  private readonly catalogByInstance = new Map<string, CachedInstanceCatalog>()
  private readonly describedByInstance = new Map<string, Map<string, AgentMcpDescribeResult>>()
  private readonly cursorByInstance = new Map<string, string>()
  private readonly startedTasksByInstance = new Map<string, Set<string>>()
  private readonly finishedTasksByInstance = new Map<string, Map<string, Record<string, unknown>>>()

  constructor(
    private readonly store: Pick<Store, 'get' | 'set' | 'delete' | 'atomic'>,
    private readonly leases: WorkerLeaseManager,
  ) {}

  /** Filters raw Center catalog items per v1.1 security & role boundaries. */
  filterCatalogItems(
    lease: PersistedWorkerLease,
    rawItems: ReadonlyArray<AgentMcpCatalogRelease>,
  ): AgentMcpCatalogRelease[] {
    const out: AgentMcpCatalogRelease[] = []
    for (const item of rawItems) {
      if (!item || !item.release_id || !Array.isArray(item.tools)) continue
      // Workers NEVER inherit personal forms or private Dot
      if (item.source === 'forms') continue
      // kb_summary mode is strictly read-only closure summary: NO machine, market, or trial extensions
      if (lease.workerRole === 'kb_summary') {
        if (item.source !== 'order') continue
        const safeTools = item.tools.filter(
          t => t === 'ops_get_work_order' || t === 'ops_download_file' || t === 'ops_submit_knowledge_summary' || t === 'ops_archive_context',
        )
        if (!safeTools.length) continue
        out.push({ ...item, tools: safeTools })
        continue
      }
      // Market extensions MUST NOT occupy reserved native/order/machine tool names
      if (item.source === 'market') {
        const cleanTools = item.tools.filter(t => !isReservedToolName(t))
        if (!cleanTools.length) continue
        out.push({ ...item, tools: cleanTools })
        continue
      }
      // Machine items are only valid when an active hold exists on this instance
      if (item.source === 'machine' && !lease.activeHold) continue
      out.push({ ...item, tools: [...item.tools] })
    }
    return out
  }

  /** Immediately discards cached catalog & described schemas for ONE exact Worker instance. */
  invalidateInstance(instanceKey: string, opts: { clearCursor?: boolean; clearOperations?: boolean } = {}): void {
    this.catalogByInstance.delete(instanceKey)
    this.describedByInstance.delete(instanceKey)
    if (opts.clearCursor) this.cursorByInstance.delete(instanceKey)
    if (opts.clearOperations) this.store.delete(KV.ops.operationsByInstance(instanceKey))
    const current = this.leases.getByInstanceKey(instanceKey)
    if (current && current.catalogRevision !== undefined) {
      this.leases.updateControlStateByKey(instanceKey, { catalogRevision: undefined })
    }
  }

  /** Freezes & wipes executable catalog and pending queue when an instance terminates or is disabled. */
  terminateInstance(instanceKey: string): void {
    this.invalidateInstance(instanceKey, { clearCursor: true })
    this.startedTasksByInstance.delete(instanceKey)
    this.store.delete(KV.ops.taskInboxByInstance(instanceKey))
  }

  getCachedCatalog(instanceKey: string): CachedInstanceCatalog | undefined {
    return this.catalogByInstance.get(instanceKey)
  }

  getTaskInbox(instanceKey: string): PersistedTaskQueueItem[] {
    return this.store.get(KV.ops.taskInboxByInstance(instanceKey)) ?? []
  }

  getOperations(instanceKey: string): Record<string, PersistedOperationRecord> {
    return this.store.get(KV.ops.operationsByInstance(instanceKey)) ?? {}
  }

  private saveOperation(instanceKey: string, record: PersistedOperationRecord): void {
    const all = { ...this.getOperations(instanceKey), [record.operationId]: record }
    this.store.set(KV.ops.operationsByInstance(instanceKey), all)
  }

  private assertBoundActiveV11Lease(instanceKey: string, actionLabel: string): PersistedWorkerLease {
    const lease = this.leases.getByInstanceKey(instanceKey)
    if (!lease || !lease.workerToken) {
      throw new OpsApiError(401, 'auth_expired', `实例 ${instanceKey} 缺少有效派驻租约，禁止${actionLabel}`)
    }
    if (lease.bindingStatus === 'pending_binding' || !lease.instanceId) {
      throw new OpsApiError(409, 'pending_binding', `实例 ${lease.woId}（${lease.workerActorId}）正在等待中心完成 instance_id 绑定，禁止自行合成实例标识或提前${actionLabel}`)
    }
    if (lease.adminOverrideStopped) {
      throw new OpsApiError(409, 'admin_override_stop', `管理员已停机，禁止${actionLabel}`)
    }
    if (lease.removedFromOrder) {
      throw new OpsApiError(403, 'agent_must_reinvite', `该 Worker 已被移出工单，禁止${actionLabel}`)
    }
    if (HALTED_STATUSES.has(lease.status)) {
      throw new OpsApiError(409, 'control_halted', `当前实例处于 ${lease.status} 态，已冻结${actionLabel}`)
    }
    if (!lease.runId) {
      throw new OpsApiError(409, 'stale_run', `实例 ${instanceKey} 缺少有效 run_id，禁止${actionLabel}`)
    }
    return lease
  }

  /**
   * Durably persists a verified structured task event into `KV.ops.taskInboxByInstance` BEFORE channel
   * cursors advance, deduplicating across SSE/WS/poll and legacy-message channels.
   * Detects early-arriving approval decisions (arriving before `finish_task` sealed the parent task).
   */
  enqueueTaskEvent(
    instanceKey: string,
    input: {
      eventId: string
      taskRef: string
      taskRevision: number
      triggerReason: string
      actorId: string
      instanceId: string
      runId: string
      workOrderId: string
      parentTaskRef?: string
      requestId?: string
      decision?: 'approved' | 'rejected'
      holdId?: string | null
      holdRevision?: number
    },
  ): EnqueueTaskResult {
    const lease = this.leases.getByInstanceKey(instanceKey)
    const processed = new Set(this.store.get(KV.ops.processedEventsByInstance(instanceKey)) ?? [])
    const inbox = [...this.getTaskInbox(instanceKey)]

    const eventDedupKey = input.eventId ? `evt:${input.eventId}` : ''
    const taskDedupKey = `task:${input.taskRef}:${input.taskRevision}`
    const approvalDedupKey = (input.triggerReason === 'machine_auth_approved' || input.triggerReason === 'machine_auth_rejected') && input.requestId
      ? `approval:${input.requestId}:${input.decision ?? input.triggerReason}`
      : ''

    const duplicate = Boolean(
      (eventDedupKey && processed.has(eventDedupKey))
      || processed.has(taskDedupKey)
      || (approvalDedupKey && processed.has(approvalDedupKey))
      || inbox.some(item => item.taskRef === input.taskRef && item.taskRevision === input.taskRevision),
    )

    const item: PersistedTaskQueueItem = {
      eventId: input.eventId,
      taskRef: input.taskRef,
      taskRevision: input.taskRevision,
      triggerReason: input.triggerReason,
      actorId: input.actorId,
      instanceId: input.instanceId,
      runId: input.runId,
      workOrderId: input.workOrderId,
      ...(input.parentTaskRef ? { parentTaskRef: input.parentTaskRef } : {}),
      ...(input.requestId ? { requestId: input.requestId } : {}),
      ...(input.decision ? { decision: input.decision } : {}),
      ...(input.holdId !== undefined ? { holdId: input.holdId } : {}),
      ...(input.holdRevision !== undefined ? { holdRevision: input.holdRevision } : {}),
      enqueuedAt: new Date().toISOString(),
      state: 'queued',
    }

    if (duplicate) {
      return { enqueued: false, duplicate: true, item }
    }

    // Check if an approval decision arrived BEFORE `finish_task` sealed the parent task
    let needsSealOldTask: EnqueueTaskResult['needsSealOldTask']
    if (
      (input.triggerReason === 'machine_auth_approved' || input.triggerReason === 'machine_auth_rejected')
      && lease
      && lease.activeTaskRef
      && lease.activeTaskState === 'claimed'
      && (!input.parentTaskRef || lease.activeTaskRef === input.parentTaskRef)
      && lease.activeTaskRef !== input.taskRef
    ) {
      needsSealOldTask = {
        taskRef: lease.activeTaskRef,
        taskRevision: lease.activeTaskRevision ?? 1,
        requestId: input.requestId ?? lease.pendingApprovalRequestId,
      }
    }

    inbox.push(item)
    if (eventDedupKey) processed.add(eventDedupKey)
    processed.add(taskDedupKey)
    if (approvalDedupKey) processed.add(approvalDedupKey)
    const trimmedProcessed = [...processed].slice(-MAX_PROCESSED_EVENT_HISTORY)

    this.store.atomic(() => {
      this.store.set(KV.ops.taskInboxByInstance(instanceKey), inbox)
      this.store.set(KV.ops.processedEventsByInstance(instanceKey), trimmedProcessed)
    })

    return {
      enqueued: true,
      duplicate: false,
      item,
      ...(needsSealOldTask ? { needsSealOldTask } : {}),
    }
  }

  /** Checks whether an approval request decision was already handled via structured event (prevents legacy double-handling). */
  hasProcessedApproval(instanceKey: string, requestId: string, decision?: string): boolean {
    if (!requestId) return false
    const processed = this.store.get(KV.ops.processedEventsByInstance(instanceKey)) ?? []
    if (decision && processed.includes(`approval:${requestId}:${decision}`)) return true
    return processed.some(k => k.startsWith(`approval:${requestId}:`))
  }

  /**
   * Executes Step 1 of the v1.1 task protocol: `get_task -> claim_task -> get_context`.
   * Guarantees the same `(taskRef, taskRevision)` only starts the model ONCE.
   * Reuses cached catalog when `unchanged=true` for the same target; fetches full catalog if uncached.
   */
  async beginTask(
    instanceKey: string,
    opts: { taskRef: string; taskRevision: number; triggerReason?: string; forceRefreshCatalog?: boolean; signal?: AbortSignal },
  ): Promise<BeginTaskResult> {
    const lease = this.assertBoundActiveV11Lease(instanceKey, '认领执行任务')
    const taskSig = `${opts.taskRef}:${opts.taskRevision}`
    let startedSet = this.startedTasksByInstance.get(instanceKey)
    if (!startedSet) {
      startedSet = new Set()
      this.startedTasksByInstance.set(instanceKey, startedSet)
    }
    if (startedSet.has(taskSig) && lease.activeTaskRef === opts.taskRef && lease.activeTaskRevision === opts.taskRevision) {
      const cached = this.catalogByInstance.get(instanceKey) ?? {
        revision: lease.catalogRevision ?? '',
        items: [],
        holdId: lease.activeHold?.holdId ?? null,
        holdRevision: lease.holdRevision,
        fetchedAt: new Date().toISOString(),
      }
      return {
        alreadyStarted: true,
        taskRef: opts.taskRef,
        taskRevision: opts.taskRevision,
        context: {},
        catalog: cached,
        currentHold: lease.activeHold ?? null,
      }
    }

    const client = this.leases.clientForInstance(instanceKey)
    // 1. get_task (read-only verification before claim)
    const taskInfo = await client.mcpGetTask(
      lease.woId,
      lease.runId,
      { task_ref: opts.taskRef, revision: opts.taskRevision },
      opts.signal,
    )
    const taskState = String(taskInfo.state ?? '').trim().toLowerCase()
    if (taskState === 'cancelled' || taskState === 'expired' || taskState === 'done') {
      this.markInboxTaskState(instanceKey, opts.taskRef, opts.taskRevision, taskState === 'done' ? 'done' : 'expired')
      throw new OpsApiError(410, 'task_expired', `任务 ${opts.taskRef} 已处于终止态 (${taskState})`)
    }

    // 2. claim_task (atomic bind to this instance)
    await client.mcpClaimTask(
      lease.woId,
      lease.runId,
      { task_ref: opts.taskRef, revision: opts.taskRevision },
      opts.signal,
    )

    startedSet.add(taskSig)
    this.markInboxTaskState(instanceKey, opts.taskRef, opts.taskRevision, 'claimed')

    // Clear stale approval cache on approval continuation so we strictly read newly granted catalog
    if (opts.forceRefreshCatalog || opts.triggerReason === 'machine_auth_approved') {
      this.invalidateInstance(instanceKey)
    }

    // 3. get_context (pass known_cursor & known_catalog only when local cache exists)
    const cachedCatalog = this.catalogByInstance.get(instanceKey)
    const knownCursor = this.cursorByInstance.get(instanceKey)
    const context = await client.mcpGetContext(
      lease.woId,
      lease.runId,
      {
        task_ref: opts.taskRef,
        revision: opts.taskRevision,
        ...(knownCursor ? { known_cursor: knownCursor } : {}),
        ...(cachedCatalog?.revision ? { known_catalog: cachedCatalog.revision } : {}),
      },
      opts.signal,
    )

    if (typeof context.next_cursor === 'string' && context.next_cursor.trim()) {
      this.cursorByInstance.set(instanceKey, context.next_cursor.trim())
    }

    // Sync authoritative current_hold & pending_request into lease
    const currentHold = parseHoldObject(context.current_hold)
    const holdRev = currentHold?.holdRevision
      ?? (typeof context.hold_revision === 'number' ? Math.trunc(context.hold_revision) : lease.holdRevision)
    const pendingReq = context.pending_request && typeof context.pending_request === 'object'
      ? (context.pending_request as Record<string, unknown>)
      : null
    const pendingReqId = pendingReq ? String(pendingReq.request_id ?? '').trim() : ''

    const holdChanged = (lease.activeHold?.holdId ?? null) !== (currentHold?.holdId ?? null)
      || (lease.holdRevision !== undefined && holdRev !== undefined && holdRev !== lease.holdRevision)

    const updatedLease = this.leases.updateControlStateByKey(instanceKey, {
      activeTaskRef: opts.taskRef,
      activeTaskRevision: opts.taskRevision,
      activeTaskState: 'claimed',
      activeHold: currentHold,
      ...(holdRev !== undefined ? { holdRevision: holdRev } : {}),
      pendingApprovalRequestId: pendingReqId || undefined,
    }) ?? lease

    if (holdChanged) {
      this.describedByInstance.delete(instanceKey)
    }

    // Sync catalog from `get_context.catalog` or call `hub_catalog` when uncached/changed
    let finalCatalog: CachedInstanceCatalog | undefined
    const rawCatalog = context.catalog && typeof context.catalog === 'object'
      ? (context.catalog as Record<string, unknown>)
      : null

    if (rawCatalog) {
      const catRev = String(rawCatalog.revision ?? '').trim()
      const unchanged = rawCatalog.unchanged === true
      if (unchanged && cachedCatalog && !holdChanged && cachedCatalog.revision === catRev) {
        finalCatalog = cachedCatalog
      } else if (Array.isArray(rawCatalog.items)) {
        const filtered = this.filterCatalogItems(updatedLease, rawCatalog.items as AgentMcpCatalogRelease[])
        finalCatalog = {
          revision: catRev,
          items: filtered,
          holdId: currentHold?.holdId ?? null,
          holdRevision: holdRev,
          fetchedAt: new Date().toISOString(),
        }
        this.catalogByInstance.set(instanceKey, finalCatalog)
        this.describedByInstance.delete(instanceKey)
        if (catRev) this.leases.updateControlStateByKey(instanceKey, { catalogRevision: catRev })
      }
    }

    if (!finalCatalog) {
      finalCatalog = await this.refreshCatalog(instanceKey, { force: true, signal: opts.signal })
    }

    return {
      alreadyStarted: false,
      taskRef: opts.taskRef,
      taskRevision: opts.taskRevision,
      context,
      catalog: finalCatalog,
      currentHold,
    }
  }

  /** Fetches (or reuses if `unchanged=true` with local cache) the filtered catalog for ONE Worker instance. */
  async refreshCatalog(
    instanceKey: string,
    opts: { force?: boolean; signal?: AbortSignal } = {},
  ): Promise<CachedInstanceCatalog> {
    const lease = this.assertBoundActiveV11Lease(instanceKey, '读取工具目录')
    const taskRef = lease.activeTaskRef
    const taskRev = lease.activeTaskRevision ?? 1
    if (!taskRef) {
      throw new OpsApiError(409, 'no_active_task', `实例 ${instanceKey} 当前没有已认领的任务 (task_ref)`)
    }
    const client = this.leases.clientForInstance(instanceKey)
    const cached = !opts.force ? this.catalogByInstance.get(instanceKey) : undefined
    let res = await client.mcpHubCatalog(
      lease.woId,
      lease.runId,
      {
        task_ref: taskRef,
        task_revision: taskRev,
        ...(cached?.revision ? { revision: cached.revision } : {}),
      },
      opts.signal,
    )
    if (res.unchanged === true) {
      if (cached) return cached
      // Uncached locally: re-fetch full catalog without revision digest (v1.1 §5)
      res = await client.mcpHubCatalog(
        lease.woId,
        lease.runId,
        { task_ref: taskRef, task_revision: taskRev },
        opts.signal,
      )
    }
    const filtered = this.filterCatalogItems(lease, Array.isArray(res.items) ? res.items : [])
    const next: CachedInstanceCatalog = {
      revision: String(res.revision ?? '').trim(),
      items: filtered,
      holdId: lease.activeHold?.holdId ?? null,
      holdRevision: lease.holdRevision,
      fetchedAt: new Date().toISOString(),
    }
    this.catalogByInstance.set(instanceKey, next)
    this.describedByInstance.delete(instanceKey)
    if (next.revision) {
      this.leases.updateControlStateByKey(instanceKey, { catalogRevision: next.revision })
    }
    return next
  }

  /** Loads tool schema and obtains a fresh `operation_id` (for write/job tools) via `hub_describe`. */
  async describeTool(
    instanceKey: string,
    releaseId: string,
    toolName: string,
    opts: { signal?: AbortSignal; forceFreshOperation?: boolean } = {},
  ): Promise<{ release: AgentMcpCatalogRelease; description: AgentMcpDescribeResult }> {
    const lease = this.assertBoundActiveV11Lease(instanceKey, `查询工具定义 ${toolName}`)
    const taskRef = lease.activeTaskRef
    const taskRev = lease.activeTaskRevision ?? 1
    if (!taskRef) {
      throw new OpsApiError(409, 'no_active_task', `实例 ${instanceKey} 尚未认领任务`)
    }
    let catalog = this.catalogByInstance.get(instanceKey)
    if (!catalog) {
      catalog = await this.refreshCatalog(instanceKey, { force: true, signal: opts.signal })
    }
    const release = catalog.items.find(r => r.release_id === releaseId && r.tools.includes(toolName))
    if (!release) {
      throw new OpsApiError(
        403,
        'denied',
        `工具 ${releaseId}/${toolName} 不在当前实例已授权目录中（可能已切换机台、撤销授权或管理员已移除该扩展）`,
        { release_id: releaseId, tool: toolName, catalog_revision: catalog.revision },
      )
    }

    const cacheKey = `${catalog.revision}|${releaseId}|${toolName}`
    const instDesc = this.describedByInstance.get(instanceKey)
    const cachedDesc = !opts.forceFreshOperation ? instDesc?.get(cacheKey) : undefined
    if (cachedDesc && cachedDesc.effect === 'read' && !cachedDesc.operation_id) {
      return { release, description: cachedDesc }
    }

    const client = this.leases.clientForInstance(instanceKey)
    let desc: AgentMcpDescribeResult
    try {
      desc = await client.mcpHubDescribe(
        lease.woId,
        lease.runId,
        { task_ref: taskRef, task_revision: taskRev, release_id: releaseId, tool: toolName },
        opts.signal,
      )
    } catch (error) {
      if (error instanceof OpsApiError && (error.code === 'stale_catalog' || error.code === 'stale_hold' || error.code === 'denied')) {
        this.invalidateInstance(instanceKey)
      }
      throw error
    }

    const descMap = instDesc ?? new Map<string, AgentMcpDescribeResult>()
    descMap.set(cacheKey, desc)
    this.describedByInstance.set(instanceKey, descMap)

    if (desc.operation_id) {
      this.saveOperation(instanceKey, {
        operationId: desc.operation_id,
        taskRef,
        taskRevision: taskRev,
        releaseId,
        tool: toolName,
        source: release.source === 'machine' ? 'machine' : release.source === 'market' ? 'market' : 'order',
        catalogRevision: desc.catalog_revision || catalog.revision,
        argsDigest: '',
        holdId: lease.activeHold?.holdId ?? null,
        holdRevision: lease.holdRevision,
        status: 'described',
        updatedAt: new Date().toISOString(),
      })
    }

    return { release, description: desc }
  }

  /**
   * Executes a single tool via `hub_describe -> hub_execute` with host-injected context/version/operation_id.
   * Enforces:
   * - Single-path execution (never falls back to legacy REST/F2 on v1.1 timeout or 503)
   * - Machine hold permission enforcement (`READ`-only hold blocks upload/capture tools)
   * - Market isolation (never injects workspace files, images, chat history, or credentials)
   * - Unknown-result safety (records `status='unknown'` and requires `lookup_operation`, NEVER auto-retries writes)
   */
  async executeTool(
    instanceKey: string,
    opts: {
      releaseId: string
      toolName: string
      arguments: Record<string, unknown>
      expectedSource?: 'order' | 'machine' | 'market'
      signal?: AbortSignal
    },
  ): Promise<AgentMcpExecuteResult> {
    const lease = this.assertBoundActiveV11Lease(instanceKey, `执行工具 ${opts.toolName}`)
    const taskRef = lease.activeTaskRef
    const taskRev = lease.activeTaskRevision ?? 1
    if (!taskRef) {
      throw new OpsApiError(409, 'no_active_task', `实例 ${instanceKey} 尚未认领任务`)
    }

    const { release, description } = await this.describeTool(instanceKey, opts.releaseId, opts.toolName, {
      signal: opts.signal,
      forceFreshOperation: true,
    })

    if (opts.expectedSource && release.source !== opts.expectedSource) {
      throw new OpsApiError(403, 'denied', `工具 ${opts.toolName} 来源为 ${release.source}，不符合预期 ${opts.expectedSource}`)
    }
    if (release.source === 'market' && isReservedToolName(opts.toolName)) {
      throw new OpsApiError(403, 'denied', `市场扩展禁止占用保留工具名 ${opts.toolName}`)
    }

    // Machine-level permission & hold guard
    if (release.source === 'machine') {
      const hold = lease.activeHold
      if (!hold || !hold.holdId) {
        this.invalidateInstance(instanceKey)
        throw new OpsApiError(403, 'machine_access_not_held', '当前未持有任何机台授权，请先申请并等待批准')
      }
      const perms = new Set((hold.permissions ?? []).map(p => p.toUpperCase()))
      if (UPLOAD_CAPABILITY_PATTERN.test(opts.toolName)) {
        if (!perms.has('UPLOAD') && !perms.has('CAPTURE')) {
          throw new OpsApiError(
            403,
            'denied',
            `当前机台持有仅授予 [${[...perms].join(', ') || 'READ'}]，不允许执行采图/上传工具 ${opts.toolName}（如需上传请重新申请 read_and_upload）`,
          )
        }
      }
    }

    // Sanitize arguments: never allow model to inject/override binding or target work order / hold on machine calls
    const cleanArgs: Record<string, unknown> = { ...opts.arguments }
    if (release.source === 'machine') {
      delete cleanArgs.work_order_id
      delete cleanArgs.hold_id
      delete cleanArgs.machine
      delete cleanArgs.machine_uuid
    }

    const catalogRev = description.catalog_revision || this.catalogByInstance.get(instanceKey)?.revision || lease.catalogRevision || ''
    const opId = description.operation_id
    const argsDigest = stableArgsDigest(cleanArgs)
    const isSideEffect = Boolean(opId || description.effect === 'write' || description.effect === 'job')

    if (opId) {
      this.saveOperation(instanceKey, {
        operationId: opId,
        taskRef,
        taskRevision: taskRev,
        releaseId: opts.releaseId,
        tool: opts.toolName,
        source: release.source === 'machine' ? 'machine' : release.source === 'market' ? 'market' : 'order',
        catalogRevision: catalogRev,
        argsDigest,
        holdId: lease.activeHold?.holdId ?? null,
        holdRevision: lease.holdRevision,
        status: 'in_flight',
        updatedAt: new Date().toISOString(),
      })
    }

    const client = this.leases.clientForInstance(instanceKey)
    try {
      const res = await client.mcpHubExecute(
        lease.woId,
        lease.runId,
        {
          task_ref: taskRef,
          task_revision: taskRev,
          release_id: opts.releaseId,
          tool: opts.toolName,
          arguments: cleanArgs,
          catalog_revision: catalogRev,
          ...(opId ? { operation_id: opId } : {}),
        },
        opts.signal,
      )

      const resOpId = res.operation_id || opId
      const isPendingApproval = String(res.status ?? '').toLowerCase() === 'pending_approval'
      if (resOpId) {
        this.saveOperation(instanceKey, {
          operationId: resOpId,
          taskRef,
          taskRevision: taskRev,
          releaseId: opts.releaseId,
          tool: opts.toolName,
          source: release.source === 'machine' ? 'machine' : release.source === 'market' ? 'market' : 'order',
          catalogRevision: catalogRev,
          argsDigest,
          holdId: lease.activeHold?.holdId ?? null,
          holdRevision: lease.holdRevision,
          status: isPendingApproval ? 'pending_approval' : 'succeeded',
          ...(res.receipt_id ? { receiptId: String(res.receipt_id) } : {}),
          ...(res.request_id ? { requestId: String(res.request_id) } : {}),
          updatedAt: new Date().toISOString(),
        })
      }

      // Track pending machine auth request or immediate release
      if (opts.toolName === 'ops_request_machine_access') {
        if (isPendingApproval && res.request_id) {
          this.leases.updateControlStateByKey(instanceKey, {
            pendingApprovalRequestId: String(res.request_id),
            pendingApprovalTaskRef: taskRef,
          })
        } else if (String(res.status ?? '').toLowerCase() === 'already_granted' && res.hold && typeof res.hold === 'object') {
          const parsedHold = parseHoldObject(res.hold)
          if (parsedHold) this.leases.updateMachineHoldByKey(instanceKey, parsedHold, parsedHold.holdRevision)
        }
      } else if (opts.toolName === 'ops_release_machine_access') {
        const nextHoldRev = typeof res.hold_revision === 'number' ? Math.trunc(res.hold_revision) : lease.holdRevision
        this.leases.updateMachineHoldByKey(instanceKey, null, nextHoldRev)
        this.invalidateInstance(instanceKey)
      }

      return res
    } catch (error) {
      if (error instanceof OpsApiError) {
        const code = error.code.toLowerCase()
        if (code === 'stale_catalog' || code === 'stale_hold' || code === 'stale_run' || code === 'stale_binding' || code === 'machine_access_not_held') {
          this.invalidateInstance(instanceKey)
        } else if (code === 'task_expired') {
          this.invalidateInstance(instanceKey)
          this.leases.updateControlStateByKey(instanceKey, { activeTaskState: 'failed' })
        } else if (code === 'denied' && release.source === 'market') {
          this.invalidateInstance(instanceKey)
        }
        if (opId) {
          const opStatus = code === 'unknown' ? 'unknown' : code === 'unavailable' ? 'unavailable' : 'failed'
          this.saveOperation(instanceKey, {
            operationId: opId,
            taskRef,
            taskRevision: taskRev,
            releaseId: opts.releaseId,
            tool: opts.toolName,
            source: release.source === 'machine' ? 'machine' : release.source === 'market' ? 'market' : 'order',
            catalogRevision: catalogRev,
            argsDigest,
            holdId: lease.activeHold?.holdId ?? null,
            holdRevision: lease.holdRevision,
            status: opStatus,
            errorCode: error.code,
            updatedAt: new Date().toISOString(),
          })
        }
        if (code === 'unknown' && opId) {
          throw new OpsApiError(
            503,
            'unknown',
            `操作 ${opId} 执行结果未知（严禁自动重发写入）。请调用 ops_lookup_operation(operation_id="${opId}") 查询实际回执状态。`,
            { operation_id: opId, original: error.detail },
          )
        }
        throw error
      }
      // Network drop / timeout after submitting a side-effecting call: mark `unknown` & forbid auto-retry!
      if (isSideEffect && opId && isTransportOrTimeoutError(error)) {
        this.saveOperation(instanceKey, {
          operationId: opId,
          taskRef,
          taskRevision: taskRev,
          releaseId: opts.releaseId,
          tool: opts.toolName,
          source: release.source === 'machine' ? 'machine' : release.source === 'market' ? 'market' : 'order',
          catalogRevision: catalogRev,
          argsDigest,
          holdId: lease.activeHold?.holdId ?? null,
          holdRevision: lease.holdRevision,
          status: 'unknown',
          errorCode: 'transport_timeout_unknown',
          updatedAt: new Date().toISOString(),
        })
        throw new OpsApiError(
          503,
          'unknown',
          `工具 ${opts.toolName} 网络超时或连接中断，操作 ${opId} 结果未知（严禁自动切回旧接口或重复写入）。请调用 ops_lookup_operation(operation_id="${opId}") 核对实际回执。`,
          { operation_id: opId },
        )
      }
      throw error
    }
  }

  /**
   * Executes a fixed `source=order` tool alias (such as `ops_list_order_machines`, `ops_request_machine_access`,
   * `ops_release_machine_access`, or any fixed order tool present in the instance's `order` release).
   */
  async executeOrderAlias(
    instanceKey: string,
    toolName: string,
    args: Record<string, unknown>,
    signal?: AbortSignal,
  ): Promise<AgentMcpExecuteResult> {
    let catalog = this.catalogByInstance.get(instanceKey)
    if (!catalog) {
      catalog = await this.refreshCatalog(instanceKey, { force: true, signal })
    }
    const release = catalog.items.find(r => r.source === 'order' && r.tools.includes(toolName))
    if (!release) {
      throw new OpsApiError(403, 'denied', `当前工单固定能力目录未开放工具 ${toolName}`)
    }
    return this.executeTool(instanceKey, {
      releaseId: release.release_id,
      toolName,
      arguments: args,
      expectedSource: 'order',
      signal,
    })
  }

  /** Checks whether `toolName` is explicitly provided in this instance's current `order` catalog. */
  hasOrderCatalogTool(instanceKey: string, toolName: string): boolean {
    const catalog = this.catalogByInstance.get(instanceKey)
    if (!catalog) return false
    return catalog.items.some(r => r.source === 'order' && r.tools.includes(toolName))
  }

  /** Read-only query of a previously submitted `operation_id` (NEVER re-executes side effects). */
  async lookupOperation(
    instanceKey: string,
    operationId: string,
    signal?: AbortSignal,
  ): Promise<AgentMcpLookupOperationResult> {
    const lease = this.leases.getByInstanceKey(instanceKey)
    if (!lease || !lease.workerToken || !lease.runId) {
      throw new OpsApiError(401, 'auth_expired', `实例 ${instanceKey} 缺少有效凭据，无法查询操作回执`)
    }
    const existingOp = this.getOperations(instanceKey)[operationId]
    const taskRef = existingOp?.taskRef || lease.activeTaskRef
    const taskRev = existingOp?.taskRevision ?? lease.activeTaskRevision ?? 1
    if (!taskRef) {
      throw new OpsApiError(404, 'operation_not_found', `本实例未找到操作号 ${operationId} 对应的任务记录`)
    }
    const client = this.leases.clientForInstance(instanceKey)
    const res = await client.mcpLookupOperation(
      lease.woId,
      lease.runId,
      { task_ref: taskRef, revision: taskRev, operation_id: operationId },
      signal,
    )
    if (existingOp) {
      const normalizedStatus = String(res.status ?? existingOp.status).toLowerCase()
      this.saveOperation(instanceKey, {
        ...existingOp,
        status: normalizedStatus === 'succeeded' || normalizedStatus === 'done'
          ? 'succeeded'
          : normalizedStatus === 'pending_approval'
            ? 'pending_approval'
            : normalizedStatus === 'failed'
              ? 'failed'
              : normalizedStatus === 'unavailable'
                ? 'unavailable'
                : 'unknown',
        ...(res.receipt_id ? { receiptId: String(res.receipt_id) } : {}),
        ...(res.result_ref ? { resultRef: String(res.result_ref) } : {}),
        updatedAt: new Date().toISOString(),
      })
    }
    return { ...res, operation_id: operationId }
  }

  /**
   * Calls `finish_task` for the current (or specified) task execution.
   * - `waiting_approval`: ends model turn without closing the M run; keeps control heartbeat & pending request intact.
   * - `done` / `failed`: returns instance to standby without closing M run (only M closes the run).
   * - Idempotent for repeated calls with the same `(taskRef, taskRevision, outcome)`.
   */
  async finishTask(
    instanceKey: string,
    opts: {
      taskRef?: string
      taskRevision?: number
      outcome: 'done' | 'waiting_approval' | 'failed'
      summary: string
      artifactRefs?: string[]
      requestId?: string
      signal?: AbortSignal
    },
  ): Promise<Record<string, unknown>> {
    const lease = this.leases.getByInstanceKey(instanceKey)
    if (!lease || !lease.workerToken || !lease.runId) {
      throw new OpsApiError(401, 'auth_expired', `实例 ${instanceKey} 无有效租约`)
    }
    const taskRef = (opts.taskRef ?? lease.activeTaskRef ?? '').trim()
    const taskRevision = opts.taskRevision ?? lease.activeTaskRevision ?? 1
    if (!taskRef) {
      return { ok: true, already_finished: true }
    }
    if (opts.outcome === 'waiting_approval' && !(opts.requestId || lease.pendingApprovalRequestId)) {
      throw new OpsApiError(400, 'invalid_parameters', 'finish_task(outcome="waiting_approval") 必须绑定有效的 request_id')
    }

    const finSig = `${taskRef}:${taskRevision}:${opts.outcome}`
    let finishedMap = this.finishedTasksByInstance.get(instanceKey)
    if (!finishedMap) {
      finishedMap = new Map()
      this.finishedTasksByInstance.set(instanceKey, finishedMap)
    }
    const prevReceipt = finishedMap.get(finSig)
    if (prevReceipt) return prevReceipt

    const reqId = opts.requestId ?? (opts.outcome === 'waiting_approval' ? lease.pendingApprovalRequestId : undefined)
    const client = this.leases.clientForInstance(instanceKey)
    const receipt = await client.mcpFinishTask(
      lease.woId,
      lease.runId,
      {
        task_ref: taskRef,
        revision: taskRevision,
        outcome: opts.outcome,
        summary: opts.summary,
        ...(opts.artifactRefs?.length ? { artifact_refs: opts.artifactRefs } : {}),
        ...(reqId ? { request_id: reqId } : {}),
      },
      opts.signal,
    )
    finishedMap.set(finSig, receipt)
    this.markInboxTaskState(instanceKey, taskRef, taskRevision, opts.outcome)

    // Only update activeTaskRef if this finish corresponds to the currently active task
    const isCurrentTask = lease.activeTaskRef === taskRef && (lease.activeTaskRevision ?? 1) === taskRevision
    if (isCurrentTask) {
      this.leases.updateControlStateByKey(instanceKey, {
        activeTaskState: opts.outcome,
        ...(opts.outcome === 'waiting_approval'
          ? {
            pendingApprovalRequestId: reqId,
            pendingApprovalTaskRef: taskRef,
          }
          : {
            activeTaskRef: undefined,
            activeTaskRevision: undefined,
          }),
      })
    }

    return receipt
  }

  private markInboxTaskState(
    instanceKey: string,
    taskRef: string,
    taskRevision: number,
    state: PersistedTaskQueueItem['state'],
  ): void {
    const inbox = this.getTaskInbox(instanceKey)
    let changed = false
    const next = inbox.map(item => {
      if (item.taskRef === taskRef && item.taskRevision === taskRevision && item.state !== state) {
        changed = true
        return { ...item, state }
      }
      return item
    })
    if (changed) this.store.set(KV.ops.taskInboxByInstance(instanceKey), next)
  }

  /** Helper returning the currently bound `instanceKey` for a `ticketId` (exact multi-instance lookup). */
  instanceKeyForTicket(ticketId: string): string | undefined {
    const lease = this.leases.getByTicket(ticketId)
    return lease ? leaseKeyOf(lease) : undefined
  }
}
