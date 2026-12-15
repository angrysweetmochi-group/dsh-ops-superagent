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
  type OperationStatus,
  type OperationTerminalReason,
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
const MAX_PROCESSED_EVENT_HISTORY = 5000
const MAX_CONTEXT_PAGES = 20

const POST_SEND_AMBIGUOUS_PATTERN = /non_json|read.?timeout|timed.?out|remote.?protocol|stream|truncated|premature|closed|broken pipe|reset|socket|terminated|unexpected end|json|abort|timeout|network|und_err|502|503|504/i

/** Normalizes pagination cursors across integer (`20`) and string (`"20"` / `"cur_20"`) formats (R2-13). */
export function normalizeContextCursor(raw: unknown): string | undefined {
  if (typeof raw === 'number' && Number.isFinite(raw)) {
    const n = Math.trunc(raw)
    return n > 0 ? String(n) : undefined
  }
  if (typeof raw === 'string') {
    const clean = raw.trim()
    if (!clean || clean === '0') return undefined
    return clean
  }
  return undefined
}

function optionalPositiveInt(raw: unknown): number | undefined {
  if (typeof raw === 'number' && Number.isFinite(raw) && raw > 0) return Math.trunc(raw)
  if (typeof raw === 'string' && /^\d+$/.test(raw.trim())) {
    const n = Number.parseInt(raw.trim(), 10)
    return n > 0 ? n : undefined
  }
  return undefined
}

function buildSanitizedRequestSummary(tool: string, args: Record<string, unknown>): string {
  const parts: string[] = []
  for (const k of Object.keys(args).sort().slice(0, 8)) {
    if (/token|secret|password|auth|key|cookie|credential/i.test(k)) {
      parts.push(`${k}=[redacted]`)
      continue
    }
    const v = args[k]
    if (typeof v === 'string') parts.push(`${k}=${v.slice(0, 32)}`)
    else if (typeof v === 'number' || typeof v === 'boolean') parts.push(`${k}=${String(v)}`)
    else if (v === null) parts.push(`${k}=null`)
    else if (Array.isArray(v)) parts.push(`${k}=[len:${v.length}]`)
    else if (v && typeof v === 'object') parts.push(`${k}={...}`)
  }
  return `${tool}(${parts.join(', ')})`.slice(0, 200)
}

function isProvablePreSendConnectionRefused(error: unknown): boolean {
  if (!error || typeof error !== 'object') return false
  const e = error as { code?: unknown; cause?: { code?: unknown } }
  const code = String(e.code ?? e.cause?.code ?? '').trim().toUpperCase()
  return code === 'ECONNREFUSED' || code === 'ENOTFOUND' || code === 'EAI_AGAIN'
}

export interface ClassifiedSideEffectError {
  status: OperationStatus
  terminalReason?: OperationTerminalReason
  code: string
  message: string
  isUnknownAmbiguous: boolean
}

/**
 * Classifies errors raised during side-effecting `hub_execute` calls (R2-07):
 * - Provable pre-acceptance rejections (4xx business errors except 408, or explicit provable `unavailable`)
 *   map to `failed` / `unavailable`.
 * - Any post-send or unprovable failure (5xx, 408, proxy drop, truncated/non-JSON body, stream reset, timeout)
 *   MUST map to `unknown` so the operation enters the read-only `lookup_operation` reconciliation queue
 *   instead of terminating prematurely or re-executing!
 */
export function classifySideEffectError(error: unknown): ClassifiedSideEffectError {
  if (error instanceof OpsApiError) {
    const code = error.code.toLowerCase()
    const detailObj = error.detail && typeof error.detail === 'object' ? (error.detail as Record<string, unknown>) : undefined
    if (code === 'unknown' || code === 'invalid_json_response' || code === 'mcp_protocol_error') {
      return {
        status: 'unknown',
        code: error.code || 'unknown',
        message: error.rawMessage,
        isUnknownAmbiguous: true,
      }
    }
    if (code === 'unavailable') {
      const maybePostSend = detailObj?.accepted_unknown === true
        || detailObj?.post_send === true
        || POST_SEND_AMBIGUOUS_PATTERN.test(error.rawMessage)
      if (maybePostSend) {
        return {
          status: 'unknown',
          code: 'proxy_response_ambiguous_unknown',
          message: error.rawMessage,
          isUnknownAmbiguous: true,
        }
      }
      return {
        status: 'unavailable',
        code: 'unavailable',
        message: error.rawMessage,
        isUnknownAmbiguous: false,
      }
    }
    if (error.status === 408 || error.status >= 500) {
      return {
        status: 'unknown',
        code: error.code || `http_${error.status}_unknown`,
        message: error.rawMessage,
        isUnknownAmbiguous: true,
      }
    }
    const terminalReason: OperationTerminalReason = code === 'cancelled' || code === 'canceled'
      ? 'cancelled'
      : code === 'expired'
        ? 'expired'
        : 'failed'
    return {
      status: 'failed',
      terminalReason,
      code: error.code || 'failed',
      message: error.rawMessage,
      isUnknownAmbiguous: false,
    }
  }

  const msg = error instanceof Error ? `${error.name}: ${error.message}` : String(error)
  if (isProvablePreSendConnectionRefused(error)) {
    return {
      status: 'unavailable',
      code: 'connection_refused_unavailable',
      message: msg,
      isUnknownAmbiguous: false,
    }
  }
  return {
    status: 'unknown',
    code: 'transport_or_parse_unknown',
    message: msg,
    isUnknownAmbiguous: true,
  }
}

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
    return error.code === 'unknown' || error.code === 'invalid_json_response' || error.status === 504 || error.status === 502 || error.status === 408
  }
  const msg = error instanceof Error ? `${error.name} ${error.message}` : String(error)
  return /TimeoutError|AbortError|fetch failed|ECONNRESET|ETIMEDOUT|EPIPE|ECONNABORTED|UND_ERR|socket hang up|premature|terminated|other side closed|unexpected end|network/i.test(msg)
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

export interface NormalizedOperationResult {
  status: OperationStatus
  terminalReason?: OperationTerminalReason
  jobId?: string
  receiptId?: string
  resultRef?: string
  requestId?: string
  errorCode?: string
  errorMessage?: string
}

export function isTerminalOperationStatus(status: OperationStatus | string | undefined): boolean {
  return status === 'succeeded' || status === 'failed'
}

function extractErrorDetails(raw: Record<string, unknown>): { errorCode?: string; errorMessage?: string } {
  const err = raw.error
  if (err && typeof err === 'object') {
    const e = err as Record<string, unknown>
    return {
      errorCode: String(e.code ?? raw.code ?? '').trim() || undefined,
      errorMessage: String(e.message ?? e.reason ?? raw.message ?? raw.reason ?? '').trim() || undefined,
    }
  }
  return {
    errorCode: String(raw.code ?? '').trim() || undefined,
    errorMessage: String(typeof err === 'string' ? err : (raw.message ?? raw.reason ?? '')).trim() || undefined,
  }
}

/**
 * Shared three-party operation state normalizer (P0-04) used by BOTH initial `hub_execute` responses,
 * subsequent `lookup_operation` queries, and startup/restart recovery parsing:
 * - `pending_approval` -> `pending_approval`
 * - `queued` / `accepted` -> `queued` (never falsely marked succeeded)
 * - `running` / `in_progress` -> `running`
 * - `failed` / `cancelled` / `expired` -> `failed` with exact `terminalReason`
 * - `completed` / `succeeded` / `done` / `ok` -> `succeeded` ONLY when confirmed (machine upload tools MUST carry `receipt_id`)
 * - `unknown` or bare `job_id` without reliable terminal status -> `unknown` (pending lookup only, never re-executed)
 * - `unavailable` -> `unavailable`
 */
export function normalizeOperationStatus(
  raw: Record<string, unknown>,
  opts: { tool: string; source: 'order' | 'machine' | 'market'; priorJobId?: string } = { tool: '', source: 'order' },
): NormalizedOperationResult {
  const inner = raw.result && typeof raw.result === 'object' && !Array.isArray(raw.result)
    ? (raw.result as Record<string, unknown>)
    : undefined
  const jobId = String(raw.job_id ?? inner?.job_id ?? opts.priorJobId ?? '').trim() || undefined
  const receiptId = String(raw.receipt_id ?? inner?.receipt_id ?? '').trim() || undefined
  const resultRef = String(raw.result_ref ?? inner?.result_ref ?? '').trim() || undefined
  const requestId = String(raw.request_id ?? inner?.request_id ?? '').trim() || undefined
  const { errorCode, errorMessage } = extractErrorDetails(raw)

  const outerRaw = String(raw.status ?? '').trim().toLowerCase()
  const innerRaw = String(inner?.status ?? '').trim().toLowerCase()
  // If outer envelope says generic "ok" while carrying an explicit async job status inside `result.status`, honor the inner job status.
  const effectiveRaw = (outerRaw === 'ok' && innerRaw && innerRaw !== 'ok') ? innerRaw : (outerRaw || innerRaw)
  const rawTerminalReason = String(raw.terminal_reason ?? inner?.terminal_reason ?? raw.reason ?? '').trim().toLowerCase()

  const base = {
    ...(jobId ? { jobId } : {}),
    ...(receiptId ? { receiptId } : {}),
    ...(resultRef ? { resultRef } : {}),
    ...(requestId ? { requestId } : {}),
    ...(errorCode ? { errorCode } : {}),
    ...(errorMessage ? { errorMessage } : {}),
  }

  if (effectiveRaw === 'pending_approval') {
    return { status: 'pending_approval', ...base }
  }
  if (effectiveRaw === 'queued' || effectiveRaw === 'accepted') {
    return { status: 'queued', ...base }
  }
  if (effectiveRaw === 'running' || effectiveRaw === 'in_progress') {
    return { status: 'running', ...base }
  }
  if (effectiveRaw === 'cancelled' || effectiveRaw === 'canceled') {
    return { status: 'failed', terminalReason: 'cancelled', ...base }
  }
  if (effectiveRaw === 'expired') {
    return { status: 'failed', terminalReason: 'expired', ...base }
  }
  if (effectiveRaw === 'failed') {
    const tr: OperationTerminalReason = rawTerminalReason === 'cancelled' || rawTerminalReason === 'canceled'
      ? 'cancelled'
      : rawTerminalReason === 'expired'
        ? 'expired'
        : 'failed'
    return { status: 'failed', terminalReason: tr, ...base }
  }
  if (effectiveRaw === 'unavailable') {
    return { status: 'unavailable', ...base }
  }
  if (effectiveRaw === 'unknown') {
    return { status: 'unknown', ...base }
  }
  if (effectiveRaw === 'completed' || effectiveRaw === 'succeeded' || effectiveRaw === 'done' || effectiveRaw === 'ok' || effectiveRaw === 'already_granted') {
    // Upload-class machine jobs MUST obtain a confirmed business `receipt_id` before reporting `succeeded` (P0-04)
    if (opts.source === 'machine' && UPLOAD_CAPABILITY_PATTERN.test(opts.tool) && !receiptId) {
      return {
        status: 'unknown',
        ...base,
        errorCode: errorCode ?? 'missing_upload_receipt',
        errorMessage: errorMessage ?? '上传作业尚未取得实际业务回执 receipt_id，维持待核状态',
      }
    }
    // Generic `ok` envelope with a `job_id` and no explicit completion status must NOT be promoted to `succeeded`
    if (effectiveRaw === 'ok' && jobId && !receiptId && !resultRef) {
      return { status: 'unknown', ...base }
    }
    return { status: 'succeeded', ...base }
  }

  // Missing or unrecognized status (including historical records holding only `job_id`): mark `unknown` (never falsely succeeded!)
  return { status: 'unknown', ...base }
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
  /** Present when an existing inbox item is still in a recoverable pre-dispatched state (`inbox`/`queued`/`claimed`). */
  recoverablePending?: PersistedTaskQueueItem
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
  /** Exact triggering message matched by `trigger_message_id` / `trigger_seq` across paginated context pages (R2-13). */
  triggerMessage?: Record<string, unknown>
  /** Incremental messages fetched during this turn's paginated `get_context` call(s). */
  deltaMessages: Array<Record<string, unknown>>
  /** Number of `get_context` pages loaded on this turn. */
  pagesLoaded: number
  /** Normalized cursor persisted after this turn (`"20"`, `"25"`, etc.). */
  nextCursor?: string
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
  private readonly inFlightLookups = new Map<string, Promise<AgentMcpLookupOperationResult>>()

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
    if (opts.clearCursor) {
      this.cursorByInstance.delete(instanceKey)
      this.store.delete(KV.ops.contextCursorByInstance(instanceKey))
    }
    if (opts.clearOperations) this.store.delete(KV.ops.operationsByInstance(instanceKey))
    const current = this.leases.getByInstanceKey(instanceKey)
    if (current && current.catalogRevision !== undefined) {
      this.leases.updateControlStateByKey(instanceKey, { catalogRevision: undefined })
    }
  }

  getContextCursor(instanceKey: string): string | undefined {
    const cached = this.cursorByInstance.get(instanceKey)
    if (cached) return cached
    const persisted = normalizeContextCursor(this.store.get(KV.ops.contextCursorByInstance(instanceKey)))
    if (persisted) this.cursorByInstance.set(instanceKey, persisted)
    return persisted
  }

  setContextCursor(instanceKey: string, cursor: string | number | undefined): void {
    const norm = normalizeContextCursor(cursor)
    if (!norm) return
    this.cursorByInstance.set(instanceKey, norm)
    this.store.set(KV.ops.contextCursorByInstance(instanceKey), norm)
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

  /** Lists inbox tasks still awaiting claim or executor delivery (`inbox`, `queued`, `claimed`). */
  listPendingInboxTasks(instanceKey: string): PersistedTaskQueueItem[] {
    return this.getTaskInbox(instanceKey).filter(
      item => item.state === 'inbox' || item.state === 'queued' || item.state === 'claimed',
    )
  }

  getInboxTask(instanceKey: string, taskRef: string, taskRevision: number): PersistedTaskQueueItem | undefined {
    return this.getTaskInbox(instanceKey).find(item => item.taskRef === taskRef && item.taskRevision === taskRevision)
  }

  /** Updates an inbox task's lifecycle state and metadata (3-stage accounting: inbox -> claimed -> dispatched). */
  updateInboxTask(
    instanceKey: string,
    taskRef: string,
    taskRevision: number,
    patch: Partial<Pick<PersistedTaskQueueItem, 'state' | 'claimedAt' | 'dispatchedAt' | 'executorTriggerId' | 'lastAttemptAt' | 'lastError'>>,
  ): void {
    const inbox = this.getTaskInbox(instanceKey)
    let changed = false
    const next = inbox.map(item => {
      if (item.taskRef === taskRef && item.taskRevision === taskRevision) {
        changed = true
        return { ...item, ...patch }
      }
      return item
    })
    if (changed) this.store.set(KV.ops.taskInboxByInstance(instanceKey), next)
  }

  getOperations(instanceKey: string): Record<string, PersistedOperationRecord> {
    return this.store.get(KV.ops.operationsByInstance(instanceKey)) ?? {}
  }

  getOperationRecord(instanceKey: string, operationId: string): PersistedOperationRecord | undefined {
    return this.getOperations(instanceKey)[operationId]
  }

  /**
   * Startup / restart recovery parser (P0-04):
   * - Converts interrupted `in_flight` records (process restarted after submit) to `unknown`.
   * - Converts any malformed historical record carrying a `jobId` without a reliable terminal status to `unknown`.
   * - NEVER promotes ambiguous records to `succeeded` and NEVER re-executes writes.
   */
  recoverOperationsOnStartup(instanceKey: string): PersistedOperationRecord[] {
    const all = this.getOperations(instanceKey)
    let changed = false
    const next: Record<string, PersistedOperationRecord> = {}
    const pending: PersistedOperationRecord[] = []
    for (const [opId, rec] of Object.entries(all)) {
      let updated = rec
      if (rec.status === 'in_flight') {
        updated = {
          ...rec,
          status: 'unknown',
          errorCode: rec.errorCode ?? 'restarted_in_flight_unknown',
          updatedAt: new Date().toISOString(),
        }
        changed = true
      } else if (
        rec.jobId
        && rec.status !== 'queued'
        && rec.status !== 'running'
        && rec.status !== 'succeeded'
        && rec.status !== 'failed'
        && rec.status !== 'unknown'
        && rec.status !== 'unavailable'
        && rec.status !== 'pending_approval'
      ) {
        updated = { ...rec, status: 'unknown', updatedAt: new Date().toISOString() }
        changed = true
      } else if (
        rec.status === 'succeeded'
        && rec.source === 'machine'
        && UPLOAD_CAPABILITY_PATTERN.test(rec.tool)
        && !rec.receiptId
      ) {
        updated = {
          ...rec,
          status: 'unknown',
          errorCode: 'missing_upload_receipt',
          updatedAt: new Date().toISOString(),
        }
        changed = true
      }
      next[opId] = updated
      if (updated.status === 'queued' || updated.status === 'running' || updated.status === 'unknown') {
        pending.push(updated)
      }
    }
    if (changed) this.store.set(KV.ops.operationsByInstance(instanceKey), next)
    return pending
  }

  /**
   * Pure host-side reconciliation of all `queued` / `running` / `unknown` operations on `instanceKey` (ZERO model wake!).
   * Queries ONLY `lookup_operation` against original `(taskRef, taskRevision, operationId)`; stops once terminal.
   */
  async reconcilePendingOperations(
    instanceKey: string,
    signal?: AbortSignal,
  ): Promise<{ checked: number; terminal: number; pending: number; records: PersistedOperationRecord[] }> {
    const pendingList = this.recoverOperationsOnStartup(instanceKey)
    let checked = 0
    let terminal = 0
    let stillPending = 0
    const updatedRecords: PersistedOperationRecord[] = []
    for (const rec of pendingList) {
      checked++
      try {
        await this.lookupOperation(instanceKey, rec.operationId, { signal, forceRemote: true })
      } catch {
        // Keep current `unknown` / `queued` / `running` status intact on transient lookup failure
      }
      const after = this.getOperationRecord(instanceKey, rec.operationId) ?? rec
      updatedRecords.push(after)
      if (isTerminalOperationStatus(after.status)) terminal++
      else stillPending++
    }
    return { checked, terminal, pending: stillPending, records: updatedRecords }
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
      decisionNote?: string
      senderId?: string
      senderName?: string
      senderType?: string
      text?: string
      seq?: number
      triggerMessageId?: string
      createdAt?: string
      bindingRevision?: number
      runRevision?: number
      leaseRevision?: number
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

    const existingInboxItem = inbox.find(item => item.taskRef === input.taskRef && item.taskRevision === input.taskRevision)
    const duplicate = Boolean(
      existingInboxItem
      || (eventDedupKey && processed.has(eventDedupKey))
      || processed.has(taskDedupKey)
      || (approvalDedupKey && processed.has(approvalDedupKey)),
    )

    const item: PersistedTaskQueueItem = existingInboxItem ?? {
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
      ...(input.decisionNote ? { decisionNote: input.decisionNote } : {}),
      ...(input.senderId ? { senderId: input.senderId } : {}),
      ...(input.senderName ? { senderName: input.senderName } : {}),
      ...(input.senderType ? { senderType: input.senderType } : {}),
      ...(input.text ? { text: input.text } : {}),
      ...(input.seq ? { seq: input.seq } : {}),
      ...(input.triggerMessageId ? { triggerMessageId: input.triggerMessageId } : {}),
      ...(input.createdAt ? { createdAt: input.createdAt } : {}),
      ...(input.bindingRevision !== undefined ? { bindingRevision: input.bindingRevision } : {}),
      ...(input.runRevision !== undefined ? { runRevision: input.runRevision } : {}),
      ...(input.leaseRevision !== undefined ? { leaseRevision: input.leaseRevision } : {}),
      enqueuedAt: new Date().toISOString(),
      state: 'inbox',
    }

    if (duplicate) {
      const isPending = existingInboxItem && (existingInboxItem.state === 'inbox' || existingInboxItem.state === 'queued' || existingInboxItem.state === 'claimed')
      return {
        enqueued: false,
        duplicate: true,
        ...(isPending ? { recoverablePending: existingInboxItem } : {}),
        item,
      }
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
   * Executes Step 1 of the v1.1 task protocol: `get_task -> claim_task -> get_context` (with R2-13 pagination).
   * Guarantees:
   * - Separates `inbox` -> `claimed` -> `dispatched` accounting so crash/workspace-delay after `claim_task`
   *   recovers cleanly without double-claiming or double-starting the model.
   * - Normalizes integer & string cursors durably and pages `get_context` on demand to locate `triggerMessageId` / `triggerSeq`.
   * - Reuses cached catalog when `unchanged=true` for the same target; fetches full catalog if uncached.
   */
  async beginTask(
    instanceKey: string,
    opts: {
      taskRef: string
      taskRevision: number
      triggerReason?: string
      triggerMessageId?: string
      triggerSeq?: number
      forceRefreshCatalog?: boolean
      signal?: AbortSignal
    },
  ): Promise<BeginTaskResult> {
    const lease = this.assertBoundActiveV11Lease(instanceKey, '认领执行任务')
    const taskSig = `${opts.taskRef}:${opts.taskRevision}`
    const inboxItem = this.getInboxTask(instanceKey, opts.taskRef, opts.taskRevision)
    const alreadyDispatched = inboxItem?.state === 'dispatched' || inboxItem?.state === 'done' || inboxItem?.state === 'waiting_approval'

    let startedSet = this.startedTasksByInstance.get(instanceKey)
    if (!startedSet) {
      startedSet = new Set()
      this.startedTasksByInstance.set(instanceKey, startedSet)
    }
    if (alreadyDispatched || (startedSet.has(taskSig) && inboxItem?.state !== 'claimed' && lease.activeTaskRef === opts.taskRef && lease.activeTaskRevision === opts.taskRevision)) {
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
        deltaMessages: [],
        pagesLoaded: 0,
        nextCursor: this.getContextCursor(instanceKey),
        catalog: cached,
        currentHold: lease.activeHold ?? null,
      }
    }

    const client = this.leases.clientForInstance(instanceKey)
    // 1. get_task (read-only verification before claim — also recovers already-claimed state after restart!)
    const taskInfo = await client.mcpGetTask(
      lease.woId,
      lease.runId,
      { task_ref: opts.taskRef, revision: opts.taskRevision },
      opts.signal,
    )
    const taskState = String(taskInfo.state ?? '').trim().toLowerCase()
    if (taskState === 'cancelled' || taskState === 'canceled' || taskState === 'expired' || taskState === 'done' || taskState === 'failed') {
      this.markInboxTaskState(instanceKey, opts.taskRef, opts.taskRevision, taskState === 'done' ? 'done' : taskState === 'failed' ? 'failed' : 'expired')
      throw new OpsApiError(410, 'task_expired', `任务 ${opts.taskRef} 已处于终止态 (${taskState})`)
    }

    // 2. claim_task (atomic bind to this instance — skip duplicate claim if already claimed on Center by this instance!)
    const alreadyClaimedOnCenter = taskState === 'claimed'
    if (!alreadyClaimedOnCenter) {
      await client.mcpClaimTask(
        lease.woId,
        lease.runId,
        { task_ref: opts.taskRef, revision: opts.taskRevision },
        opts.signal,
      )
    }

    startedSet.add(taskSig)
    this.updateInboxTask(instanceKey, opts.taskRef, opts.taskRevision, {
      state: 'claimed',
      claimedAt: inboxItem?.claimedAt ?? new Date().toISOString(),
      lastAttemptAt: new Date().toISOString(),
      lastError: undefined,
    })

    // Clear stale approval cache on approval continuation so we strictly read newly granted catalog
    if (opts.forceRefreshCatalog || opts.triggerReason === 'machine_auth_approved') {
      this.invalidateInstance(instanceKey)
    }

    // Resolve target trigger message identity from event or Center task metadata (R2-13)
    const taskSourceEvent = taskInfo.source_event && typeof taskInfo.source_event === 'object'
      ? (taskInfo.source_event as Record<string, unknown>)
      : undefined
    const triggerMessageId = String(
      opts.triggerMessageId
      ?? taskInfo.trigger_message_id
      ?? taskInfo.message_id
      ?? taskSourceEvent?.message_id
      ?? taskSourceEvent?.msg_id
      ?? '',
    ).trim() || undefined
    const triggerSeq = opts.triggerSeq
      ?? optionalPositiveInt(taskInfo.trigger_seq ?? taskInfo.seq ?? taskSourceEvent?.seq)

    // 3. get_context with unified cursor normalization & on-demand pagination (R2-13)
    const cachedCatalog = this.catalogByInstance.get(instanceKey)
    let cursor = this.getContextCursor(instanceKey)
    let context: Record<string, unknown> = {}
    const deltaMessages: Array<Record<string, unknown>> = []
    const seenMsgKeys = new Set<string>()
    let triggerMessage: Record<string, unknown> | undefined
    let pagesLoaded = 0

    const matchTriggerMessage = (msg: Record<string, unknown>): boolean => {
      const mid = String(msg.msg_id ?? msg.message_id ?? msg.id ?? '').trim()
      const mseq = optionalPositiveInt(msg.seq)
      if (triggerMessageId && mid && mid === triggerMessageId) return true
      if (triggerSeq !== undefined && mseq !== undefined && mseq === triggerSeq) return true
      return false
    }

    while (pagesLoaded < MAX_CONTEXT_PAGES) {
      const prevCursor = cursor
      const page = await client.mcpGetContext(
        lease.woId,
        lease.runId,
        {
          task_ref: opts.taskRef,
          revision: opts.taskRevision,
          ...(cursor ? { known_cursor: cursor } : {}),
          ...(pagesLoaded === 0 && cachedCatalog?.revision ? { known_catalog: cachedCatalog.revision } : {}),
        },
        opts.signal,
      )
      pagesLoaded++
      context = pagesLoaded === 1 ? { ...page } : { ...context, ...page }

      const pageMsgs = Array.isArray(page.messages) ? (page.messages as Array<Record<string, unknown>>) : []
      let maxPageSeq = 0
      for (const m of pageMsgs) {
        if (!m || typeof m !== 'object') continue
        const mid = String(m.msg_id ?? m.message_id ?? m.id ?? '').trim()
        const mseq = optionalPositiveInt(m.seq)
        if (mseq && mseq > maxPageSeq) maxPageSeq = mseq
        const dedup = mid ? `id:${mid}` : (mseq ? `seq:${mseq}` : `idx:${deltaMessages.length}`)
        if (!seenMsgKeys.has(dedup)) {
          seenMsgKeys.add(dedup)
          deltaMessages.push(m)
        }
        if (!triggerMessage && matchTriggerMessage(m)) {
          triggerMessage = m
        }
      }

      const rawNextCursor = normalizeContextCursor(page.next_cursor)
        ?? (maxPageSeq > 0 ? String(maxPageSeq) : undefined)
      if (rawNextCursor) {
        cursor = rawNextCursor
        this.setContextCursor(instanceKey, rawNextCursor)
      }

      const hasMore = page.has_more === true
      const cursorAdvanced = Boolean(rawNextCursor && rawNextCursor !== prevCursor)
      if (!hasMore || !cursorAdvanced) break
      // When targeting a specific trigger message and it has already been located, stop fetching later pages
      if ((triggerMessageId || triggerSeq !== undefined) && triggerMessage) break
      // Without a specific trigger target, cap unsolicited pagination to 5 pages
      if (!triggerMessageId && triggerSeq === undefined && pagesLoaded >= 5) break
    }

    context.messages = deltaMessages
    if (cursor) context.next_cursor = cursor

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
      ...(triggerMessage ? { triggerMessage } : {}),
      deltaMessages,
      pagesLoaded,
      ...(cursor ? { nextCursor: cursor } : {}),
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
    const requestSummary = buildSanitizedRequestSummary(opts.toolName, cleanArgs)
    const isSideEffect = Boolean(opId || description.effect === 'write' || description.effect === 'job')

    if (opId) {
      const existingSameOp = this.getOperationRecord(instanceKey, opId)
      if (existingSameOp && existingSameOp.argsDigest && existingSameOp.argsDigest !== argsDigest) {
        throw new OpsApiError(
          409,
          'idempotency_conflict',
          `操作号 ${opId} 已被不同业务参数锁定（同号异参），禁止覆写或重发`,
          { operation_id: opId },
        )
      }
      this.saveOperation(instanceKey, {
        operationId: opId,
        taskRef,
        taskRevision: taskRev,
        releaseId: opts.releaseId,
        tool: opts.toolName,
        source: release.source === 'machine' ? 'machine' : release.source === 'market' ? 'market' : 'order',
        catalogRevision: catalogRev,
        argsDigest,
        requestSummary,
        ...(lease.activeHold?.machine ? { machine: lease.activeHold.machine } : {}),
        holdId: lease.activeHold?.holdId ?? null,
        holdRevision: lease.holdRevision,
        status: 'in_flight',
        updatedAt: new Date().toISOString(),
      })
    }

    const opSource: 'order' | 'machine' | 'market' = release.source === 'machine' ? 'machine' : release.source === 'market' ? 'market' : 'order'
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

      // R2-07: Preserve original business `operation_id` (NEVER substitute proxy-generated `op_rpc_*`!).
      const returnedOpId = typeof res.operation_id === 'string' && !res.operation_id.startsWith('op_rpc_')
        ? res.operation_id.trim()
        : undefined
      const resOpId = opId || returnedOpId
      const normalized = normalizeOperationStatus(res as Record<string, unknown>, {
        tool: opts.toolName,
        source: opSource,
      })
      const isPendingApproval = normalized.status === 'pending_approval'
      if (resOpId) {
        this.saveOperation(instanceKey, {
          operationId: resOpId,
          taskRef,
          taskRevision: taskRev,
          releaseId: opts.releaseId,
          tool: opts.toolName,
          source: opSource,
          catalogRevision: catalogRev,
          argsDigest,
          requestSummary,
          ...(lease.activeHold?.machine ? { machine: lease.activeHold.machine } : {}),
          holdId: lease.activeHold?.holdId ?? null,
          holdRevision: lease.holdRevision,
          ...(normalized.jobId ? { jobId: normalized.jobId } : {}),
          status: normalized.status,
          ...(normalized.terminalReason ? { terminalReason: normalized.terminalReason } : {}),
          ...(normalized.receiptId ? { receiptId: normalized.receiptId } : {}),
          ...(normalized.resultRef ? { resultRef: normalized.resultRef } : {}),
          ...(normalized.requestId ? { requestId: normalized.requestId } : {}),
          ...(normalized.errorCode ? { errorCode: normalized.errorCode } : {}),
          ...(normalized.errorMessage ? { errorMessage: normalized.errorMessage } : {}),
          updatedAt: new Date().toISOString(),
        })
      }

      // Track pending machine auth request or immediate release
      if (opts.toolName === 'ops_request_machine_access') {
        if (isPendingApproval && normalized.requestId) {
          this.leases.updateControlStateByKey(instanceKey, {
            pendingApprovalRequestId: normalized.requestId,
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

      if (normalized.status === 'queued' || normalized.status === 'running') {
        return {
          ...res,
          status: normalized.status,
          ...(resOpId ? { operation_id: resOpId } : {}),
          ...(normalized.jobId ? { job_id: normalized.jobId } : {}),
          pending_terminal: true,
          next_action: `作业当前为 ${normalized.status}（尚未完成），请通过 ops_lookup_operation(operation_id="${resOpId ?? ''}") 跟踪真实终态，严禁提前报成功或重复提交。`,
        }
      }
      if (normalized.status === 'failed') {
        return {
          ...res,
          status: 'failed',
          ...(normalized.terminalReason ? { terminal_reason: normalized.terminalReason } : {}),
          ...(resOpId ? { operation_id: resOpId } : {}),
          ...(normalized.jobId ? { job_id: normalized.jobId } : {}),
        }
      }
      if (normalized.status === 'unknown') {
        return {
          ...res,
          status: 'unknown',
          ...(resOpId ? { operation_id: resOpId } : {}),
          ...(normalized.jobId ? { job_id: normalized.jobId } : {}),
          next_action: `操作 ${resOpId ?? ''} 尚未取得可靠终态/回执，请通过 ops_lookup_operation(operation_id="${resOpId ?? ''}") 核对实际结果，严禁重跑。`,
        }
      }

      return {
        ...res,
        ...(resOpId && !res.operation_id ? { operation_id: resOpId } : {}),
      }
    } catch (error) {
      if (error instanceof OpsApiError) {
        const code = error.code.toLowerCase()
        if (code === 'idempotency_conflict') {
          // Never overwrite existing original operation record on 409 idempotency_conflict!
          throw error
        }
        if (code === 'stale_catalog' || code === 'stale_hold' || code === 'stale_run' || code === 'stale_binding' || code === 'machine_access_not_held') {
          this.invalidateInstance(instanceKey)
        } else if (code === 'task_expired') {
          this.invalidateInstance(instanceKey)
          this.leases.updateControlStateByKey(instanceKey, { activeTaskState: 'failed' })
        } else if (code === 'denied' && release.source === 'market') {
          this.invalidateInstance(instanceKey)
        }
        const classified = classifySideEffectError(error)
        if (opId) {
          this.saveOperation(instanceKey, {
            operationId: opId,
            taskRef,
            taskRevision: taskRev,
            releaseId: opts.releaseId,
            tool: opts.toolName,
            source: opSource,
            catalogRevision: catalogRev,
            argsDigest,
            requestSummary,
            ...(lease.activeHold?.machine ? { machine: lease.activeHold.machine } : {}),
            holdId: lease.activeHold?.holdId ?? null,
            holdRevision: lease.holdRevision,
            status: classified.status,
            ...(classified.terminalReason ? { terminalReason: classified.terminalReason } : {}),
            errorCode: classified.code,
            errorMessage: classified.message,
            updatedAt: new Date().toISOString(),
          })
        }
        if (classified.isUnknownAmbiguous && opId) {
          throw new OpsApiError(
            503,
            'unknown',
            `操作 ${opId} 提交后回包异常或结果不明（严禁自动重发写入）。已登记待核队列，请等待后台对账或调用 ops_lookup_operation(operation_id="${opId}") 查询实际回执。`,
            { operation_id: opId, original_code: error.code, original_status: error.status },
          )
        }
        throw error
      }
      // Post-send network drop / stream reset / truncated JSON / timeout: classify via R2-07 & forbid auto-retry!
      if (isSideEffect && opId) {
        const classified = classifySideEffectError(error)
        this.saveOperation(instanceKey, {
          operationId: opId,
          taskRef,
          taskRevision: taskRev,
          releaseId: opts.releaseId,
          tool: opts.toolName,
          source: opSource,
          catalogRevision: catalogRev,
          argsDigest,
          requestSummary,
          ...(lease.activeHold?.machine ? { machine: lease.activeHold.machine } : {}),
          holdId: lease.activeHold?.holdId ?? null,
          holdRevision: lease.holdRevision,
          status: classified.status,
          ...(classified.terminalReason ? { terminalReason: classified.terminalReason } : {}),
          errorCode: classified.code,
          errorMessage: classified.message,
          updatedAt: new Date().toISOString(),
        })
        if (classified.isUnknownAmbiguous || isTransportOrTimeoutError(error)) {
          throw new OpsApiError(
            503,
            'unknown',
            `工具 ${opts.toolName} 网络超时或回包中断，操作 ${opId} 结果未知（严禁自动切回旧接口或重复写入）。已登记待核队列，请通过 ops_lookup_operation(operation_id="${opId}") 核对实际回执。`,
            { operation_id: opId },
          )
        }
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

  /**
   * Read-only query of a previously submitted `operation_id` (P0-04):
   * - Uses persisted `(taskRef, taskRevision, operationId)` so it works after D restart, disconnect, or machine switch A -> B.
   * - Stops remote polling once a terminal state (`succeeded` / `failed`) is reached unless `forceRemote: true`.
   * - Coalesces concurrent queries for the same `operationId` and shares `normalizeOperationStatus()` with first execution.
   * - NEVER re-executes writes, NEVER retargets another machine, and NEVER falls back to legacy endpoints.
   */
  async lookupOperation(
    instanceKey: string,
    operationId: string,
    signalOrOpts?: AbortSignal | { signal?: AbortSignal; forceRemote?: boolean },
  ): Promise<AgentMcpLookupOperationResult> {
    const opts = signalOrOpts && typeof signalOrOpts === 'object' && !('aborted' in signalOrOpts)
      ? signalOrOpts
      : { signal: signalOrOpts as AbortSignal | undefined, forceRemote: false }
    const lease = this.leases.getByInstanceKey(instanceKey)
    if (!lease || !lease.workerToken || !lease.runId) {
      throw new OpsApiError(401, 'auth_expired', `实例 ${instanceKey} 缺少有效凭据，无法查询操作回执`)
    }
    const existingOp = this.getOperationRecord(instanceKey, operationId)
    // Stop remote polling once terminal (P0-04) unless caller explicitly forces a remote check
    if (existingOp && !opts.forceRemote && isTerminalOperationStatus(existingOp.status)) {
      return {
        operation_id: operationId,
        status: existingOp.status,
        ...(existingOp.terminalReason ? { terminal_reason: existingOp.terminalReason } : {}),
        ...(existingOp.jobId ? { job_id: existingOp.jobId } : {}),
        ...(existingOp.receiptId ? { receipt_id: existingOp.receiptId } : {}),
        ...(existingOp.resultRef ? { result_ref: existingOp.resultRef } : {}),
        ...(existingOp.errorCode || existingOp.errorMessage
          ? { error: { code: existingOp.errorCode, message: existingOp.errorMessage } }
          : {}),
        from_persisted_terminal: true,
      }
    }
    const taskRef = existingOp?.taskRef || lease.activeTaskRef
    const taskRev = existingOp?.taskRevision ?? lease.activeTaskRevision ?? 1
    if (!taskRef) {
      throw new OpsApiError(404, 'operation_not_found', `本实例未找到操作号 ${operationId} 对应的任务记录`)
    }

    const coalesceKey = `${instanceKey}|${operationId}`
    const inflight = this.inFlightLookups.get(coalesceKey)
    if (inflight) return inflight

    const runQuery = (async (): Promise<AgentMcpLookupOperationResult> => {
      const client = this.leases.clientForInstance(instanceKey)
      let res: AgentMcpLookupOperationResult
      try {
        res = await client.mcpLookupOperation(
          lease.woId,
          lease.runId,
          { task_ref: taskRef, revision: taskRev, operation_id: operationId },
          opts.signal,
        )
      } catch (error) {
        // R2-07: On transient/transport/5xx lookup failure, keep persisted `unknown`/`queued`/`running` intact!
        if (existingOp && !isTerminalOperationStatus(existingOp.status)) {
          const nowIso = new Date().toISOString()
          this.saveOperation(instanceKey, {
            ...existingOp,
            lastQueriedAt: nowIso,
            updatedAt: nowIso,
          })
        }
        throw error
      }
      const normalized = normalizeOperationStatus(res as Record<string, unknown>, {
        tool: existingOp?.tool ?? '',
        source: existingOp?.source ?? 'order',
        priorJobId: existingOp?.jobId,
      })
      const nowIso = new Date().toISOString()
      if (existingOp) {
        this.saveOperation(instanceKey, {
          ...existingOp,
          status: normalized.status,
          ...(normalized.terminalReason ? { terminalReason: normalized.terminalReason } : {}),
          ...(normalized.jobId ? { jobId: normalized.jobId } : {}),
          ...(normalized.receiptId ? { receiptId: normalized.receiptId } : {}),
          ...(normalized.resultRef ? { resultRef: normalized.resultRef } : {}),
          ...(normalized.errorCode ? { errorCode: normalized.errorCode } : {}),
          ...(normalized.errorMessage ? { errorMessage: normalized.errorMessage } : {}),
          lastQueriedAt: nowIso,
          updatedAt: nowIso,
        })
      }
      return {
        ...res,
        operation_id: operationId,
        status: normalized.status,
        ...(normalized.terminalReason ? { terminal_reason: normalized.terminalReason } : {}),
        ...(normalized.jobId ? { job_id: normalized.jobId } : {}),
        ...(normalized.receiptId ? { receipt_id: normalized.receiptId } : {}),
        ...(normalized.resultRef ? { result_ref: normalized.resultRef } : {}),
      }
    })()

    this.inFlightLookups.set(coalesceKey, runQuery)
    try {
      return await runQuery
    } finally {
      if (this.inFlightLookups.get(coalesceKey) === runQuery) {
        this.inFlightLookups.delete(coalesceKey)
      }
    }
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
