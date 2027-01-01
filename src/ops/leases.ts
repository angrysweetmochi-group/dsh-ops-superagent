/**
 * Manages durable per-instance scoped `opsworker_...` leases in SQLite (`KV.ops`).
 *
 * Keying model (v1.1 multi-instance compliant):
 * - Primary index: composite key `(envScope, woId, workerActorId, instanceId)` so multiple concurrent
 *   Workers (`W1`, `W2`) on the same work order remain strictly isolated in lease, ticket, run, hold,
 *   catalog, task queue, and operation IDs.
 * - Reverse index: `ticketId -> instanceKey` (`KV.ops.instanceKeyByTicket`) for exact tool & idle binding.
 * - Legacy single-per-wo cache (`KV.ops.leaseByWo`) is safely migrated ONLY when `(actor, run, lease)` maps
 *   unambiguously; conflicts are flagged for authoritative re-query from M without guessing "latest by woId".
 * - Missing Center binding (`instance_id` absent on a v1.1 response) is marked `pending_binding` and NEVER
 *   synthesized locally.
 */
import { randomUUID } from 'node:crypto'
import type { Store } from '../app/store.ts'
import {
  KV,
  type LegacyMigrationConflict,
  type PersistedLocalUploadProposal,
  type PersistedMachineHold,
  type PersistedMentionFallbackState,
  type PersistedWorkerLease,
} from '../kv.ts'
import { OpsApiError, type EnvScope, type OpsApiClient } from './client.ts'

// CM-060/CM-066 Wave 3: T manages Worker residency directly without time-based short-TTL lease renewals.
const NON_FALLBACK_RENEW_CODES = new Set([
  'admin_override_stop',
  'agent_must_reinvite',
  'agent_membership_revoked',
  'platform_bug_bot_forbidden',
  'newer_run_exists',
  'control_halted',
  'run_stopped_use_restart',
  'template_required',
  'stale_binding',
  'bind_failed',
  'idempotency_conflict',
])

export type CenterBindStatus = 'bound' | 'pending_bind' | 'bind_failed' | 'unbound'
export type InternalBindingStatus = 'bound' | 'pending_binding' | 'bind_failed' | 'unbound' | 'legacy'

/** Recognizes unified protocol versions (`v1.1`, `v1.2`, ...). */
export function isUnifiedProtocolVersion(raw: unknown): boolean {
  return /^v1\.\d+$/i.test(String(raw ?? '').trim())
}

/**
 * Returns true ONLY when a server payload carries a genuine Agent Center unified-protocol signal:
 * - non-empty `instance_id`, `agent_id`, or `template_id`
 * - `binding_pending === true`
 * - explicit non-unbound Center bind state (`bound | pending_bind | pending_binding | waiting_binding | bind_failed | template_required`)
 *
 * Does NOT treat M's SQL fallback defaults (`protocol_version='v1.1'`, `center_bind_status='unbound'`,
 * `lease_revision/run_revision/binding_revision=1`, `template_revision/policy_revision=0`) on legacy unbound rows
 * as an upgrade into unified Center mode.
 */
export function hasAuthoritativeCenterSignal(params: {
  centerBindStatusRaw?: unknown
  legacyBindingStatusRaw?: unknown
  bindingPendingFlag?: unknown
  instanceId?: string
  agentId?: string
  templateId?: string
}): boolean {
  if (params.bindingPendingFlag === true) return true
  if (String(params.instanceId ?? '').trim()) return true
  if (String(params.agentId ?? '').trim()) return true
  if (String(params.templateId ?? '').trim()) return true
  const canonical = String(params.centerBindStatusRaw ?? '').trim().toLowerCase()
  const legacy = String(params.legacyBindingStatusRaw ?? '').trim().toLowerCase()
  const raw = canonical || legacy
  return (
    raw === 'bound'
    || raw === 'pending_bind'
    || raw === 'pending_binding'
    || raw === 'waiting_binding'
    || raw === 'bind_failed'
    || raw === 'template_required'
  )
}

function isExplicitUnboundWithoutCenterMeta(params: {
  centerBindStatusRaw?: unknown
  legacyBindingStatusRaw?: unknown
  bindingPendingFlag?: unknown
  instanceId?: string
  agentId?: string
  templateId?: string
}): boolean {
  if (hasAuthoritativeCenterSignal(params)) return false
  const canonical = String(params.centerBindStatusRaw ?? '').trim().toLowerCase()
  const legacy = String(params.legacyBindingStatusRaw ?? '').trim().toLowerCase()
  return canonical === 'unbound' || (!canonical && legacy === 'unbound')
}

function firstNonEmpty(...values: unknown[]): string {
  for (const v of values) {
    if (typeof v === 'string' && v.trim()) return v.trim()
  }
  return ''
}

/**
 * Resolves explicit Center binding state (v1.2 §2.1 & §3).
 * Explicit non-bound states (`pending_bind`, `bind_failed`, `template_required`, `unbound`) ALWAYS take precedence
 * over any residual `instance_id` so D never claims while pending or failed.
 */
export function resolveBindingStatus(params: {
  centerBindStatusRaw?: unknown
  legacyBindingStatusRaw?: unknown
  bindingPendingFlag?: unknown
  instanceId?: string
  hasV11Metadata: boolean
}): { centerBindStatus?: CenterBindStatus; bindingStatus: InternalBindingStatus } {
  const canonical = String(params.centerBindStatusRaw ?? '').trim().toLowerCase()
  const legacy = String(params.legacyBindingStatusRaw ?? '').trim().toLowerCase()
  const raw = canonical || legacy
  const inst = (params.instanceId ?? '').trim()

  if (raw === 'pending_bind' || raw === 'pending_binding' || raw === 'waiting_binding' || params.bindingPendingFlag === true) {
    return { centerBindStatus: 'pending_bind', bindingStatus: 'pending_binding' }
  }
  if (raw === 'bind_failed' || raw === 'template_required') {
    return { centerBindStatus: 'bind_failed', bindingStatus: 'bind_failed' }
  }
  if (raw === 'unbound') {
    return { centerBindStatus: 'unbound', bindingStatus: 'unbound' }
  }
  if (raw === 'bound') {
    // Bound requires actual server-issued instance_id; missing instance_id stays frozen in pending_binding
    return inst
      ? { centerBindStatus: 'bound', bindingStatus: 'bound' }
      : { centerBindStatus: 'pending_bind', bindingStatus: 'pending_binding' }
  }
  if (!params.hasV11Metadata) {
    return { bindingStatus: 'legacy' }
  }
  return inst
    ? { centerBindStatus: 'bound', bindingStatus: 'bound' }
    : { centerBindStatus: 'pending_bind', bindingStatus: 'pending_binding' }
}

/** True ONLY when a v1.1/v1.2 Worker binding is explicitly ready (`bound` + server-issued `instanceId`). */
export function isLeaseBindingReady(lease: PersistedWorkerLease | undefined): boolean {
  if (!lease) return false
  if (lease.centerBindStatus && lease.centerBindStatus !== 'bound') return false
  if (lease.bindingStatus && lease.bindingStatus !== 'bound') return false
  return Boolean(lease.instanceId && lease.instanceId.trim())
}

function positiveIntOrUndefined(raw: unknown): number | undefined {
  if (typeof raw === 'number' && Number.isFinite(raw) && raw >= 0) return Math.trunc(raw)
  if (typeof raw === 'string' && /^\d+$/.test(raw.trim())) return Number.parseInt(raw.trim(), 10)
  return undefined
}

/** Returns true when a persisted `instanceKey` still uses a placeholder suffix (`legacy:...` or `pending:...`). */
export function isPlaceholderInstanceKey(instanceKey: string): boolean {
  const parts = instanceKey.split('|')
  const tail = parts.length >= 4 ? parts.slice(3).join('|') : ''
  return tail.startsWith('legacy:') || tail.startsWith('pending:')
}

/** Builds a deterministic composite storage key for a Worker instance (never synthesizes `instanceId`). */
export function makeWorkerInstanceKey(params: {
  envScope?: EnvScope
  woId: string
  actorId: string
  instanceId?: string
  leaseId?: string
  bindingStatus?: InternalBindingStatus
}): string {
  const env = params.envScope ?? 'prod'
  const wo = params.woId.trim()
  const actor = params.actorId.trim() || `worker:${wo}:W1`
  const inst = (params.instanceId ?? '').trim()
  if (inst) return `${env}|${wo}|${actor}|${inst}`
  const suffix = params.bindingStatus === 'pending_binding' || params.bindingStatus === 'bind_failed' || params.bindingStatus === 'unbound'
    ? `pending:${(params.leaseId ?? '').trim() || 'unbound'}`
    : `legacy:${(params.leaseId ?? '').trim() || 'default'}`
  return `${env}|${wo}|${actor}|${suffix}`
}

/** Resolves the composite key of a persisted lease record. */
export function leaseKeyOf(lease: PersistedWorkerLease): string {
  if (lease.instanceKey && lease.instanceKey.trim()) return lease.instanceKey.trim()
  return makeWorkerInstanceKey({
    envScope: lease.envScope,
    woId: lease.woId,
    actorId: lease.workerActorId || `worker:${lease.woId}:${lease.workerSuffix || 'W1'}`,
    instanceId: lease.instanceId,
    leaseId: lease.leaseId,
    bindingStatus: lease.bindingStatus,
  })
}

export interface WorkerInstanceQuery {
  envScope?: EnvScope
  woId: string
  actorId?: string
  instanceId?: string
  runId?: string
  leaseId?: string
  workerSuffix?: string
  ticketId?: string
  workerRole?: 'worker' | 'kb_summary'
}

export interface RevisionCheckInput {
  bindingRevision?: number
  runRevision?: number
  leaseRevision?: number
}

export interface LegacyMigrationResult {
  migrated: string[]
  conflicts: LegacyMigrationConflict[]
  skipped: string[]
}

/** Extracts trailing worker suffix (e.g. `W2`, `KB1`) from canonical `worker:<wo>:<suffix>` / `kb:<wo>:<suffix>` actor IDs. */
export function inferWorkerSuffixFromActorId(actorId: string | undefined): string {
  const raw = String(actorId ?? '').trim()
  if (!raw) return ''
  const m = /(?:^|:)(?:worker|kb):[^:]+:([A-Za-z0-9_-]{1,24})$/i.exec(raw)
  return m?.[1] ?? ''
}

/**
 * Parses M's dispatch or renewal response into a fresh `PersistedWorkerLease`.
 * Strictly enforces:
 * - `instance_id` is NEVER synthesized locally; missing Center binding is flagged `bindingStatus='pending_binding'`.
 * - Reopened/restarted instances never inherit old holds, operation IDs, or task states.
 */
export function parseDispatchLease(
  woId: string,
  ticketId: string,
  role: 'worker' | 'kb_summary',
  resp: Record<string, unknown>,
  opts: { fallbackRoundNo?: number; envScope?: EnvScope; allowMissingToken?: boolean; poolWorkerId?: string; workerCustomName?: string } = {},
): PersistedWorkerLease {
  const rawData = (resp.data && typeof resp.data === 'object' && !Array.isArray(resp.data) ? resp.data : null) as Record<string, unknown> | null
  const dataObj = rawData
    && (
      'lease_id' in rawData
      || 'worker_token_once' in rawData
      || 'worker_token' in rawData
      || 'worker' in rawData
      || 'lease' in rawData
      || 'instance_id' in rawData
      || 'center_bind_status' in rawData
      || 'protocol_version' in rawData
    )
    ? rawData
    : null
  const worker = (
    (resp.worker && typeof resp.worker === 'object' && !Array.isArray(resp.worker) ? resp.worker : null)
    ?? (dataObj?.worker && typeof dataObj.worker === 'object' && !Array.isArray(dataObj.worker) ? dataObj.worker : null)
  ) as Record<string, unknown> | null
  const lease = (
    (resp.lease && typeof resp.lease === 'object' && !Array.isArray(resp.lease) ? resp.lease : null)
    ?? (dataObj?.lease && typeof dataObj.lease === 'object' && !Array.isArray(dataObj.lease) ? dataObj.lease : null)
    ?? worker
    ?? dataObj
    ?? resp
  ) as Record<string, unknown>
  const run = (
    (resp.run && typeof resp.run === 'object' && !Array.isArray(resp.run) ? resp.run : null)
    ?? (dataObj?.run && typeof dataObj.run === 'object' && !Array.isArray(dataObj.run) ? dataObj.run : null)
    ?? {}
  ) as Record<string, unknown>
  const binding = (
    (resp.binding && typeof resp.binding === 'object' && !Array.isArray(resp.binding) ? resp.binding : null)
    ?? (dataObj?.binding && typeof dataObj.binding === 'object' && !Array.isArray(dataObj.binding) ? dataObj.binding : null)
    ?? {}
  ) as Record<string, unknown>
  const workerToken = firstNonEmpty(
    resp.worker_token_once,
    resp.worker_token,
    dataObj?.worker_token_once,
    dataObj?.worker_token,
    lease.worker_token_once,
    lease.worker_token,
  )
  if (!workerToken && !opts.allowMissingToken) {
    throw new OpsApiError(502, 'missing_worker_token', `dispatch-worker for ${woId} returned no worker_token_once`)
  }
  const rawEnv = firstNonEmpty(resp.env_scope, dataObj?.env_scope, lease.env_scope, binding.env_scope, opts.envScope ?? 'prod').toLowerCase()
  const envScope: EnvScope = rawEnv === 'demo' ? 'demo' : 'prod'
  const rawDiv = run.division_version ?? resp.division_version ?? dataObj?.division_version ?? lease.division_version ?? 1
  const divisionVersion = typeof rawDiv === 'number' && Number.isFinite(rawDiv) && rawDiv >= 1 ? Math.trunc(rawDiv) : 1
  const rawRound = run.round_no ?? resp.round_no ?? dataObj?.round_no ?? lease.round_no ?? opts.fallbackRoundNo
  const roundNo = typeof rawRound === 'number' && Number.isFinite(rawRound) && rawRound >= 1 ? Math.trunc(rawRound) : undefined

  const explicitSuffix = firstNonEmpty(lease.worker_suffix, resp.worker_suffix, dataObj?.worker_suffix)
  const rawActorId = firstNonEmpty(
    lease.actor_id,
    resp.actor_id,
    dataObj?.actor_id,
    lease.worker_actor_id,
    resp.worker_actor_id,
    dataObj?.worker_actor_id,
  )
  const workerSuffix = explicitSuffix || inferWorkerSuffixFromActorId(rawActorId) || (role === 'kb_summary' ? 'KB1' : 'W1')
  const workerActorId = rawActorId || `worker:${woId}:${workerSuffix}`
  const leaseId = firstNonEmpty(lease.lease_id, resp.lease_id, dataObj?.lease_id)
  const runId = firstNonEmpty(run.run_id, lease.run_id, resp.run_id, dataObj?.run_id)

  // v1.1 / v1.2 Center binding metadata — strictly server-supplied, never synthesized
  const controllerId = firstNonEmpty(resp.controller_id, dataObj?.controller_id, worker?.controller_id, lease.controller_id, binding.controller_id) || undefined
  const instanceId = firstNonEmpty(resp.instance_id, dataObj?.instance_id, worker?.instance_id, lease.instance_id, binding.instance_id)
  const agentId = firstNonEmpty(resp.agent_id, dataObj?.agent_id, worker?.agent_id, lease.agent_id, binding.agent_id)
  const templateId = firstNonEmpty(resp.template_id, dataObj?.template_id, worker?.template_id, lease.template_id, binding.template_id)
  const templateRevision = positiveIntOrUndefined(resp.template_revision ?? dataObj?.template_revision ?? worker?.template_revision ?? lease.template_revision ?? binding.template_revision)
  const bindingRevision = positiveIntOrUndefined(resp.binding_revision ?? dataObj?.binding_revision ?? worker?.binding_revision ?? lease.binding_revision ?? binding.binding_revision)
  const policyRevision = positiveIntOrUndefined(resp.policy_revision ?? dataObj?.policy_revision ?? worker?.policy_revision ?? lease.policy_revision ?? binding.policy_revision)
  const runRevision = positiveIntOrUndefined(run.run_revision ?? resp.run_revision ?? dataObj?.run_revision ?? worker?.run_revision ?? lease.run_revision)
  const leaseRevision = positiveIntOrUndefined(lease.lease_revision ?? worker?.lease_revision ?? resp.lease_revision ?? dataObj?.lease_revision)
  const centerBindRaw = resp.center_bind_status ?? dataObj?.center_bind_status ?? worker?.center_bind_status ?? lease.center_bind_status ?? binding.center_bind_status
  const legacyBindRaw = resp.binding_status ?? dataObj?.binding_status ?? worker?.binding_status ?? lease.binding_status ?? binding.status
  const bindingPendingFlag = resp.binding_pending === true || dataObj?.binding_pending === true || worker?.binding_pending === true || lease.binding_pending === true
  const protocolVersionRaw = firstNonEmpty(resp.protocol_version, dataObj?.protocol_version, worker?.protocol_version, lease.protocol_version, binding.protocol_version)

  const isSqlDefaultUnboundLegacy = isExplicitUnboundWithoutCenterMeta({
    centerBindStatusRaw: centerBindRaw,
    legacyBindingStatusRaw: legacyBindRaw,
    bindingPendingFlag,
    instanceId,
    agentId,
    templateId,
  })
  const hasV11Metadata = !isSqlDefaultUnboundLegacy && Boolean(
    hasAuthoritativeCenterSignal({
      centerBindStatusRaw: centerBindRaw,
      legacyBindingStatusRaw: legacyBindRaw,
      bindingPendingFlag,
      instanceId,
      agentId,
      templateId,
    })
    || isUnifiedProtocolVersion(protocolVersionRaw)
    || controllerId
    || templateRevision !== undefined
    || bindingRevision !== undefined
    || policyRevision !== undefined
    || runRevision !== undefined
    || leaseRevision !== undefined,
  )

  const protocolMode: 'v1.1' | 'legacy' = hasV11Metadata ? 'v1.1' : 'legacy'
  const { centerBindStatus, bindingStatus } = resolveBindingStatus({
    centerBindStatusRaw: isSqlDefaultUnboundLegacy ? undefined : centerBindRaw,
    legacyBindingStatusRaw: isSqlDefaultUnboundLegacy ? undefined : legacyBindRaw,
    bindingPendingFlag,
    instanceId,
    hasV11Metadata,
  })

  const instanceKey = makeWorkerInstanceKey({
    envScope,
    woId,
    actorId: workerActorId,
    instanceId,
    leaseId,
    bindingStatus,
  })

  const isTDirectDispatch = Boolean(
    resp.mcp_url
    || resp.org_url
    || resp.events_url
    || resp.worker_token
    || dataObj?.mcp_url
    || (instanceId && agentId && workerToken && !workerToken.startsWith('opsworker_')),
  )
  const poolWorkerId = firstNonEmpty(
    resp.pool_worker_id,
    dataObj?.pool_worker_id,
    worker?.pool_worker_id,
    lease.pool_worker_id,
    binding.pool_worker_id,
    opts.poolWorkerId,
  ) || undefined
  const workerCustomName = firstNonEmpty(
    resp.worker_custom_name,
    resp.custom_name,
    dataObj?.worker_custom_name,
    dataObj?.custom_name,
    worker?.worker_custom_name,
    worker?.custom_name,
    lease.worker_custom_name,
    lease.custom_name,
    opts.workerCustomName,
  ) || undefined

  return {
    instanceKey,
    envScope,
    woId,
    ticketId,
    leaseId,
    ...(leaseRevision !== undefined ? { leaseRevision } : {}),
    ...(controllerId ? { controllerId } : {}),
    workerActorId,
    workerSuffix,
    workerDisplayName: firstNonEmpty(workerCustomName, lease.worker_display_name, resp.worker_display_name, resp.display_name, dataObj?.worker_display_name, dataObj?.display_name),
    ...(poolWorkerId ? { poolWorkerId } : {}),
    ...(workerCustomName ? { workerCustomName } : {}),
    runId,
    ...(runRevision !== undefined ? { runRevision } : {}),
    ...(roundNo !== undefined ? { roundNo } : {}),
    workerToken,
    workerRole: role,
    divisionVersion,
    protocolMode,
    ...(centerBindStatus ? { centerBindStatus } : {}),
    bindingStatus,
    ...(agentId ? { agentId } : {}),
    ...(instanceId ? { instanceId } : {}),
    ...(templateId ? { templateId } : {}),
    ...(templateRevision !== undefined ? { templateRevision } : {}),
    ...(bindingRevision !== undefined ? { bindingRevision } : {}),
    ...(policyRevision !== undefined ? { policyRevision } : {}),
    ...(isTDirectDispatch ? { tAdopted: true } : {}),
    activeHold: null,
    activeTaskState: 'idle',
    status: 'active',
    adminOverrideStopped: false,
    removedFromOrder: false,
    expiresAt: firstNonEmpty(lease.expires_at, resp.expires_at, dataObj?.expires_at),
    updatedAt: new Date().toISOString(),
  }
}

export type LeaseControlPatch = Partial<Pick<
  PersistedWorkerLease,
  | 'status'
  | 'protocolMode'
  | 'divisionVersion'
  | 'runId'
  | 'runRevision'
  | 'roundNo'
  | 'leaseRevision'
  | 'bindingRevision'
  | 'policyRevision'
  | 'templateId'
  | 'templateRevision'
  | 'agentId'
  | 'instanceId'
  | 'controllerId'
  | 'centerBindStatus'
  | 'bindingStatus'
  | 'activeHold'
  | 'grantSnapshot'
  | 'machineReadiness'
  | 'tAdopted'
  | 'holdRevision'
  | 'catalogRevision'
  | 'activeTaskRef'
  | 'activeTaskRevision'
  | 'activeTaskState'
  | 'pendingApprovalRequestId'
  | 'pendingApprovalTaskRef'
  | 'lastTriggerActorId'
  | 'lastTriggerActorName'
  | 'lastTriggerActorType'
  | 'lastTriggerMessageId'
  | 'orderClosed'
  | 'restartCheckSuppressed'
  | 'lastBusinessRevision'
  | 'poolWorkerId'
  | 'workerCustomName'
  | 'workerDisplayName'
  | 'adminOverrideStopped'
  | 'removedFromOrder'
  | 'workerToken'
  | 'expiresAt'
>>

export interface AuthoritativeBindingSnapshot {
  envScope?: EnvScope
  woId: string
  actorId?: string
  controllerId?: string
  runId?: string
  leaseId?: string
  instanceId?: string
  agentId?: string
  templateId?: string
  templateRevision?: number
  bindingRevision?: number
  policyRevision?: number
  runRevision?: number
  leaseRevision?: number
  protocolVersion?: string
  centerBindStatusRaw?: unknown
  legacyBindingStatusRaw?: unknown
  bindingPendingFlag?: boolean
}

export interface AuthoritativeBindingApplyResult {
  lease: PersistedWorkerLease
  previousKey: string
  newKey: string
  rekeyed: boolean
  wasReady: boolean
  becameBoundReady: boolean
}

/** Manages per-instance scoped `opsworker_...` leases, multi-instance isolation, restart renewals, and `kb_summary` transitions. */
export class WorkerLeaseManager {
  private readonly rekeyListeners = new Set<(oldKey: string, newKey: string) => void>()
  private readonly haltListeners = new Set<(instanceKey: string, reason: string) => void>()

  constructor(
    private readonly store: Pick<Store, 'get' | 'set' | 'delete' | 'keys' | 'atomic'>,
    private readonly masterClient: () => OpsApiClient,
  ) {}

  /** Subscribes to atomic placeholder -> bound `instanceKey` re-indexing events (keeps in-memory caches synced). */
  onInstanceRekeyed(listener: (oldKey: string, newKey: string) => void): () => void {
    this.rekeyListeners.add(listener)
    return () => { this.rekeyListeners.delete(listener) }
  }

  /** Subscribes to instance halt/termination transitions (`paused` / `stopped` / `revoked` / `completed` / `removed`). */
  onInstanceHalted(listener: (instanceKey: string, reason: string) => void): () => void {
    this.haltListeners.add(listener)
    return () => { this.haltListeners.delete(listener) }
  }

  private notifyRekeyed(oldKey: string, newKey: string): void {
    if (!oldKey || !newKey || oldKey === newKey) return
    for (const listener of this.rekeyListeners) {
      try { listener(oldKey, newKey) } catch { /* Best-effort cache sync. */ }
    }
  }

  private notifyHalted(instanceKey: string, reason: string): void {
    if (!instanceKey) return
    for (const listener of this.haltListeners) {
      try { listener(instanceKey, reason) } catch { /* Best-effort transfer/session cleanup. */ }
    }
  }

  private currentEnvScope(): EnvScope {
    try {
      return this.masterClient().envScope
    } catch {
      return 'prod'
    }
  }

  /**
   * Persists a stable `operation_id` BEFORE issuing dispatch / renew / restart calls (v1.2 §3).
   * Retries of the same action reuse the exact persisted `operation_id`.
   */
  private getOrCreateActionOperationId(actionKey: string, explicitOpId?: string): string {
    if (explicitOpId && explicitOpId.trim()) {
      const clean = explicitOpId.trim()
      this.store.set(KV.ops.operationIdByAction(actionKey), clean)
      return clean
    }
    const existing = this.store.get(KV.ops.operationIdByAction(actionKey))
    if (existing && existing.trim()) return existing.trim()
    const safeKey = actionKey.replace(/[^a-zA-Z0-9_-]/g, '_').slice(0, 48)
    const generated = `op_${safeKey}_${randomUUID().slice(0, 8)}`
    this.store.set(KV.ops.operationIdByAction(actionKey), generated)
    return generated
  }

  /** Primary composite lookup by `instanceKey` (falls back to exact-key unmigrated `leaseByWo` only when unambiguous). */
  getByInstanceKey(instanceKey: string): PersistedWorkerLease | undefined {
    const row = this.store.get(KV.ops.leaseByKey(instanceKey))
    if (row) return { ...row, instanceKey: row.instanceKey || instanceKey }
    const parts = instanceKey.split('|')
    if (parts.length >= 4 && parts[1]) {
      const legacy = this.store.get(KV.ops.leaseByWo(parts[1]))
      if (legacy && leaseKeyOf(legacy) === instanceKey) {
        return { ...legacy, instanceKey }
      }
    }
    return undefined
  }

  /** Reverse lookup: `ticketId -> instanceKey`. */
  instanceKeyForTicket(ticketId: string): string | undefined {
    const direct = this.store.get(KV.ops.instanceKeyByTicket(ticketId))
    if (direct) return direct
    const woId = this.store.get(KV.ops.woByTicket(ticketId))
    if (!woId) return undefined
    const matches = this.listByWo(woId).filter(row => row.ticketId === ticketId)
    if (matches.length === 1) return leaseKeyOf(matches[0]!)
    const legacy = this.store.get(KV.ops.leaseByWo(woId))
    if (legacy && (!legacy.ticketId || legacy.ticketId === ticketId)) return leaseKeyOf(legacy)
    return undefined
  }

  /** Reverse lookup: `ticketId -> PersistedWorkerLease` (exact instance isolation for W1/W2). */
  getByTicket(ticketId: string): PersistedWorkerLease | undefined {
    const instKey = this.store.get(KV.ops.instanceKeyByTicket(ticketId))
    if (instKey) {
      const exact = this.getByInstanceKey(instKey)
      if (exact) return exact
    }
    const woId = this.woIdFor(ticketId)
    if (!woId) return undefined
    const byTicket = this.listByWo(woId).find(row => row.ticketId === ticketId)
    if (byTicket) return byTicket
    const legacy = this.store.get(KV.ops.leaseByWo(woId))
    if (legacy && (!legacy.ticketId || legacy.ticketId === ticketId)) return legacy
    return undefined
  }

  /** Lists all persisted Worker instances across both composite storage and any unmigrated legacy records. */
  listAll(envScope?: EnvScope): PersistedWorkerLease[] {
    const byKey = new Map<string, PersistedWorkerLease>()
    for (const k of this.store.keys(KV.ops.leaseByKey)) {
      const row = this.store.get(k)
      if (!row) continue
      const normalized: PersistedWorkerLease = { ...row, instanceKey: row.instanceKey || k.slice(KV.ops.leaseByKey.prefix.length) }
      if (envScope && normalized.envScope && normalized.envScope !== envScope) continue
      byKey.set(normalized.instanceKey!, normalized)
    }
    // Include any legacy `leaseByWo` records not yet mirrored under `leaseByKey`
    for (const k of this.store.keys(KV.ops.leaseByWo)) {
      const legacy = this.store.get(k)
      if (!legacy) continue
      if (envScope && legacy.envScope && legacy.envScope !== envScope) continue
      const alreadyPresent = [...byKey.values()].some(
        existing => existing.woId === legacy.woId
          && (
            (legacy.instanceKey && existing.instanceKey === legacy.instanceKey)
            || (legacy.leaseId && existing.leaseId === legacy.leaseId)
            || (legacy.workerActorId && existing.workerActorId === legacy.workerActorId && legacy.runId === existing.runId)
          ),
      )
      if (!alreadyPresent) {
        const key = leaseKeyOf(legacy)
        byKey.set(key, { ...legacy, instanceKey: key })
      }
    }
    return [...byKey.values()]
  }

  /** Lists all persisted Worker instances belonging to `woId` (e.g. both W1 and W2). */
  listByWo(woId: string, envScope?: EnvScope): PersistedWorkerLease[] {
    return this.listAll(envScope).filter(row => row.woId === woId)
  }

  /**
   * Exact composite instance finder using `(envScope, woId, actorId, instanceId, runId, leaseId, workerSuffix, ticketId)`.
   * Returns `undefined` when ambiguous (multiple matching instances) so callers never pick an arbitrary Worker.
   */
  findInstance(query: WorkerInstanceQuery): PersistedWorkerLease | undefined {
    if (query.ticketId) {
      const byTicket = this.getByTicket(query.ticketId)
      if (!byTicket) return undefined
      if (byTicket.woId !== query.woId) return undefined
      if (query.envScope && byTicket.envScope && byTicket.envScope !== query.envScope) return undefined
      if (query.instanceId && byTicket.instanceId && byTicket.instanceId !== query.instanceId) return undefined
      if (query.actorId && byTicket.workerActorId && byTicket.workerActorId.toLowerCase() !== query.actorId.toLowerCase()) return undefined
      return byTicket
    }
    const candidates = this.listByWo(query.woId, query.envScope).filter(row => {
      if (query.workerRole && row.workerRole !== query.workerRole) return false
      if (query.instanceId) {
        if (row.instanceId !== query.instanceId) return false
      }
      if (query.actorId) {
        const want = query.actorId.trim().toLowerCase()
        const canonical = `worker:${row.woId}:${row.workerSuffix || 'W1'}`.toLowerCase()
        const rowActor = (row.workerActorId || canonical).toLowerCase()
        if (rowActor !== want && canonical !== want && `sim:${canonical}` !== want) return false
      }
      if (query.runId && row.runId && row.runId !== query.runId) return false
      if (query.leaseId && row.leaseId && row.leaseId !== query.leaseId) return false
      if (query.workerSuffix && row.workerSuffix.toLowerCase() !== query.workerSuffix.trim().toLowerCase()) return false
      return true
    })
    if (candidates.length === 1) return candidates[0]
    // If multiple historical rows match the same actor/suffix, disambiguate ONLY if exactly one is active/paused
    if (candidates.length > 1 && !query.instanceId && !query.runId && !query.leaseId) {
      const live = candidates.filter(r => r.status === 'active' || r.status === 'paused')
      if (live.length === 1) return live[0]
    }
    return undefined
  }

  /**
   * Verifies incoming control/event revision monotonicity against the persisted instance lease.
   * Rejects stale events whose `bindingRevision`, `runRevision`, or `leaseRevision` is older than stored state.
   */
  verifyRevisions(lease: PersistedWorkerLease, incoming: RevisionCheckInput): { ok: boolean; staleField?: string } {
    if (
      incoming.bindingRevision !== undefined
      && lease.bindingRevision !== undefined
      && incoming.bindingRevision < lease.bindingRevision
    ) {
      return { ok: false, staleField: 'binding_revision' }
    }
    if (
      incoming.runRevision !== undefined
      && lease.runRevision !== undefined
      && incoming.runRevision < lease.runRevision
    ) {
      return { ok: false, staleField: 'run_revision' }
    }
    if (
      incoming.leaseRevision !== undefined
      && lease.leaseRevision !== undefined
      && incoming.leaseRevision < lease.leaseRevision
    ) {
      return { ok: false, staleField: 'lease_revision' }
    }
    return { ok: true }
  }

  /**
   * Finds ONE unique local unbound/legacy placeholder lease (`!row.instanceId`) matching authoritative server
   * identity `(envScope, woId, actorId, runId, leaseId[, controllerId][, bindingRevision])`.
   * Strictly NEVER matches an already-bound instance, NEVER guesses by suffix (`W1`), and returns `undefined`
   * if 0 or >1 candidates match or if any required identity field is absent/conflicting.
   */
  findUniqueUnboundMatch(query: {
    envScope?: EnvScope
    woId: string
    actorId?: string
    controllerId?: string
    runId?: string
    leaseId?: string
    bindingRevision?: number
    strictBindingRevision?: boolean
  }): PersistedWorkerLease | undefined {
    const env = query.envScope ?? this.currentEnvScope()
    const woId = query.woId.trim()
    const actor = String(query.actorId ?? '').trim().toLowerCase()
    const ctrl = String(query.controllerId ?? '').trim()
    const runId = String(query.runId ?? '').trim()
    const leaseId = String(query.leaseId ?? '').trim()
    if (!woId || !actor || !runId || !leaseId) return undefined

    const candidates = this.listByWo(woId, env).filter(row => {
      if (row.workerRole !== 'worker') return false
      if (row.status !== 'active' && row.status !== 'paused') return false
      // Strictly ONLY unbound/legacy placeholder records lacking a server-issued instanceId!
      if (row.instanceId && row.instanceId.trim()) return false
      if (row.envScope && row.envScope !== env) return false
      const rowActor = String(row.workerActorId ?? '').trim().toLowerCase()
      if (!rowActor || rowActor !== actor) return false
      if (row.runId !== runId) return false
      if (row.leaseId !== leaseId) return false
      if (ctrl && row.controllerId && row.controllerId !== ctrl) return false
      if (query.bindingRevision !== undefined && row.bindingRevision !== undefined) {
        if (query.strictBindingRevision ? query.bindingRevision !== row.bindingRevision : query.bindingRevision < row.bindingRevision) {
          return false
        }
      }
      return true
    })
    return candidates.length === 1 ? candidates[0] : undefined
  }

  /**
   * Atomically migrates a placeholder/legacy lease storage key (`oldKey`) to its canonical key (`newKey`)
   * along with ALL per-instance KV records, reverse ticket pointers, and compatible `leaseByWo` entry.
   * Refuses to overwrite a distinct existing instance occupying `newKey`.
   */
  rekeyAndSaveLease(oldKey: string, nextLease: PersistedWorkerLease): PersistedWorkerLease {
    const normalized: PersistedWorkerLease = {
      ...nextLease,
      envScope: nextLease.envScope ?? this.currentEnvScope(),
      instanceKey: nextLease.instanceKey || leaseKeyOf(nextLease),
    }
    const newKey = normalized.instanceKey!
    if (!oldKey || oldKey === newKey) {
      return this.save(normalized)
    }

    const occupant = this.getByInstanceKey(newKey)
    if (
      occupant
      && (
        occupant.woId !== normalized.woId
        || occupant.workerActorId.toLowerCase() !== normalized.workerActorId.toLowerCase()
        || (occupant.runId && normalized.runId && occupant.runId !== normalized.runId)
        || (occupant.leaseId && normalized.leaseId && occupant.leaseId !== normalized.leaseId)
      )
    ) {
      throw new OpsApiError(
        409,
        'stale_binding',
        `目标实例键 ${newKey} 已被其他有效绑定占用，拒绝覆盖归属`,
        { old_key: oldKey, target_key: newKey },
      )
    }

    this.store.atomic(() => {
      this.store.set(KV.ops.leaseByKey(newKey), normalized)
      this.store.delete(KV.ops.leaseByKey(oldKey))

      // 1. Incremental message seq cursor
      const oldSeq = this.store.get(KV.ops.lastSeqByInstance(oldKey))
      const newSeq = this.store.get(KV.ops.lastSeqByInstance(newKey))
      if (oldSeq !== undefined) {
        this.store.set(KV.ops.lastSeqByInstance(newKey), newSeq !== undefined ? Math.max(oldSeq, newSeq) : oldSeq)
        this.store.delete(KV.ops.lastSeqByInstance(oldKey))
      }

      // 2. Hold checkpoint signature
      const oldHoldCp = this.store.get(KV.ops.holdCheckpointedByInstance(oldKey))
      if (oldHoldCp !== undefined) {
        if (this.store.get(KV.ops.holdCheckpointedByInstance(newKey)) === undefined) {
          this.store.set(KV.ops.holdCheckpointedByInstance(newKey), oldHoldCp)
        }
        this.store.delete(KV.ops.holdCheckpointedByInstance(oldKey))
      }

      // 3. Durable task inbox
      const oldTasks = this.store.get(KV.ops.taskInboxByInstance(oldKey))
      if (oldTasks && oldTasks.length > 0) {
        const curTasks = this.store.get(KV.ops.taskInboxByInstance(newKey)) ?? []
        const seen = new Set(curTasks.map(t => `${t.taskRef}:${t.taskRevision}`))
        const merged = [...curTasks]
        for (const t of oldTasks) {
          const sig = `${t.taskRef}:${t.taskRevision}`
          if (seen.has(sig)) continue
          seen.add(sig)
          merged.push({
            ...t,
            ...(!t.instanceId && normalized.instanceId ? { instanceId: normalized.instanceId } : {}),
          })
        }
        this.store.set(KV.ops.taskInboxByInstance(newKey), merged)
        this.store.delete(KV.ops.taskInboxByInstance(oldKey))
      }

      // 4. Processed event dedup history
      const oldEvents = this.store.get(KV.ops.processedEventsByInstance(oldKey))
      if (oldEvents && oldEvents.length > 0) {
        const curEvents = this.store.get(KV.ops.processedEventsByInstance(newKey)) ?? []
        const merged = [...new Set([...oldEvents, ...curEvents])].slice(-5000)
        this.store.set(KV.ops.processedEventsByInstance(newKey), merged)
        this.store.delete(KV.ops.processedEventsByInstance(oldKey))
      }

      // 5. Persisted MCP operations
      const oldOps = this.store.get(KV.ops.operationsByInstance(oldKey))
      if (oldOps && Object.keys(oldOps).length > 0) {
        const curOps = this.store.get(KV.ops.operationsByInstance(newKey)) ?? {}
        this.store.set(KV.ops.operationsByInstance(newKey), { ...oldOps, ...curOps })
        this.store.delete(KV.ops.operationsByInstance(oldKey))
      }

      // 6. Persisted local >4 GiB upload proposals
      const oldProps = this.store.get(KV.ops.localUploadProposalsByInstance(oldKey))
      if (oldProps && Object.keys(oldProps).length > 0) {
        const curProps = this.store.get(KV.ops.localUploadProposalsByInstance(newKey)) ?? {}
        this.store.set(KV.ops.localUploadProposalsByInstance(newKey), { ...oldProps, ...curProps })
        this.store.delete(KV.ops.localUploadProposalsByInstance(oldKey))
      }

      // 7. Context cursor
      const oldCtx = this.store.get(KV.ops.contextCursorByInstance(oldKey))
      if (oldCtx !== undefined) {
        if (this.store.get(KV.ops.contextCursorByInstance(newKey)) === undefined) {
          this.store.set(KV.ops.contextCursorByInstance(newKey), oldCtx)
        }
        this.store.delete(KV.ops.contextCursorByInstance(oldKey))
      }

      // 8. Pending control ACKs
      const oldPendingAcks = this.store.get(KV.ops.pendingControlAcksByInstance(oldKey))
      if (oldPendingAcks && oldPendingAcks.length > 0) {
        const curPendingAcks = this.store.get(KV.ops.pendingControlAcksByInstance(newKey)) ?? []
        const seen = new Set(curPendingAcks.map(a => a.commandId))
        const merged = [...curPendingAcks, ...oldPendingAcks.filter(a => !seen.has(a.commandId))]
        this.store.set(KV.ops.pendingControlAcksByInstance(newKey), merged)
        this.store.delete(KV.ops.pendingControlAcksByInstance(oldKey))
      }

      // 9. Acked command history
      const oldAcked = this.store.get(KV.ops.ackedCommandsByInstance(oldKey))
      if (oldAcked && oldAcked.length > 0) {
        const curAcked = this.store.get(KV.ops.ackedCommandsByInstance(newKey)) ?? []
        const merged = [...new Set([...oldAcked, ...curAcked])].slice(-500)
        this.store.set(KV.ops.ackedCommandsByInstance(newKey), merged)
        this.store.delete(KV.ops.ackedCommandsByInstance(oldKey))
      }

      // 9b. Minimal `@`-mention fallback state
      const oldFb = this.store.get(KV.ops.mentionFallbackByInstance(oldKey))
      if (oldFb) {
        const curFb = this.store.get(KV.ops.mentionFallbackByInstance(newKey))
        this.store.set(KV.ops.mentionFallbackByInstance(newKey), {
          unansweredKeys: [...new Set([...(oldFb.unansweredKeys ?? []), ...(curFb?.unansweredKeys ?? [])])].slice(-20),
          lastFallbackSeq: Math.max(oldFb.lastFallbackSeq ?? 0, curFb?.lastFallbackSeq ?? 0),
          ...(oldFb.fallbackReplyOnce || curFb?.fallbackReplyOnce ? { fallbackReplyOnce: true } : {}),
          updatedAt: new Date().toISOString(),
        })
        this.store.delete(KV.ops.mentionFallbackByInstance(oldKey))
      }

      // 9c. Per-instance T directed event cursor
      const oldTEvCursor = this.store.get(KV.ops.workerEventCursorByInstance(oldKey))
      if (oldTEvCursor !== undefined) {
        const curTEvCursor = this.store.get(KV.ops.workerEventCursorByInstance(newKey)) ?? 0
        this.store.set(KV.ops.workerEventCursorByInstance(newKey), Math.max(oldTEvCursor, curTEvCursor))
        this.store.delete(KV.ops.workerEventCursorByInstance(oldKey))
      }

      // 10. Reverse ticket -> instanceKey pointers
      for (const tk of this.store.keys(KV.ops.instanceKeyByTicket)) {
        if (this.store.get(tk) === oldKey) {
          this.store.set(tk, newKey)
        }
      }
      if (normalized.ticketId) {
        this.store.set(KV.ops.instanceKeyByTicket(normalized.ticketId), newKey)
        this.store.set(KV.ops.woByTicket(normalized.ticketId), normalized.woId)
        this.store.set(KV.ops.modeByTicket(normalized.ticketId), normalized.workerRole === 'kb_summary' ? 'kb_summary' : 'work')
      }

      // 11. Legacy single-per-wo mirror (update ONLY when unambiguous)
      const prevLegacy = this.store.get(KV.ops.leaseByWo(normalized.woId))
      const sameLegacySlot = !prevLegacy
        || prevLegacy.instanceKey === oldKey
        || prevLegacy.instanceKey === newKey
        || (
          prevLegacy.workerActorId === normalized.workerActorId
          && prevLegacy.leaseId === normalized.leaseId
          && prevLegacy.runId === normalized.runId
        )
        || (prevLegacy.workerActorId === normalized.workerActorId && (!prevLegacy.instanceId || prevLegacy.instanceId === normalized.instanceId))
        || (prevLegacy.status !== 'active' && prevLegacy.status !== 'paused' && normalized.status === 'active')
      if (sameLegacySlot) {
        this.store.set(KV.ops.leaseByWo(normalized.woId), normalized)
        if (normalized.ticketId) this.store.set(KV.ops.ticketByWo(normalized.woId), normalized.ticketId)
      }

      // 12. Clear legacy migration conflict ONLY if its snapshot matches this exact resolved lease
      const conflict = this.store.get(KV.ops.legacyMigrationConflictByWo(normalized.woId))
      if (
        conflict
        && conflict.legacySnapshot.workerActorId === normalized.workerActorId
        && conflict.legacySnapshot.leaseId === normalized.leaseId
        && conflict.legacySnapshot.runId === normalized.runId
      ) {
        this.store.delete(KV.ops.legacyMigrationConflictByWo(normalized.woId))
      }
    })

    this.notifyRekeyed(oldKey, newKey)
    return normalized
  }

  /**
   * Applies an authoritative server binding snapshot (`worker_holds[]` or `work.binding_changed`) to ONE exact lease.
   * - Never synthesizes `instanceId`.
   * - Never overwrites an already-bound `instanceId` unless `allowReplaceInstance` is explicitly set (e.g. `work.binding_changed`).
   * - Upgrades `protocolMode` to `'v1.1'` whenever authoritative server v1.1/v1.2 binding metadata is present.
   * - Atomically re-indexes from placeholder/legacy key to canonical key when `instanceId` or binding state transitions.
   */
  applyAuthoritativeBinding(
    currentKey: string,
    snap: AuthoritativeBindingSnapshot,
    opts: { allowReplaceInstance?: boolean; directBindingRevision?: boolean; fromControlStateSnapshot?: boolean } = {},
  ): AuthoritativeBindingApplyResult | undefined {
    const current = this.getByInstanceKey(currentKey)
    if (!current) return undefined
    const wasReady = isLeaseBindingReady(current)

    const incomingInst = String(snap.instanceId ?? '').trim()
    if (incomingInst && current.instanceId && incomingInst !== current.instanceId && !opts.allowReplaceInstance) {
      return undefined
    }
    const nextInstId = incomingInst || current.instanceId || ''
    const nextAgentId = String(snap.agentId ?? '').trim() || current.agentId || ''
    const nextControllerId = String(snap.controllerId ?? '').trim() || current.controllerId || ''
    const nextTemplateId = String(snap.templateId ?? '').trim() || current.templateId || ''

    const incomingCenterSignal = hasAuthoritativeCenterSignal({
      centerBindStatusRaw: snap.centerBindStatusRaw,
      legacyBindingStatusRaw: snap.legacyBindingStatusRaw,
      bindingPendingFlag: snap.bindingPendingFlag,
      instanceId: incomingInst,
      agentId: String(snap.agentId ?? '').trim(),
      templateId: String(snap.templateId ?? '').trim(),
    })
    const currentHasCenterIdentity = Boolean(
      current.instanceId?.trim()
      || current.agentId?.trim()
      || current.templateId?.trim()
      || current.centerBindStatus === 'bound'
      || current.centerBindStatus === 'bind_failed'
      || current.bindingStatus === 'bound'
      || current.bindingStatus === 'bind_failed',
    )
    const isUnboundControlStateFallback = Boolean(
      opts.fromControlStateSnapshot
      && !incomingCenterSignal
      && !currentHasCenterIdentity
      && (
        current.protocolMode !== 'v1.1'
        || current.bindingStatus === 'unbound'
        || (current.bindingStatus === 'pending_binding' && Boolean(current.ticketId))
      ),
    )

    const hasServerV11Metadata = !isUnboundControlStateFallback && Boolean(
      current.protocolMode === 'v1.1'
      || incomingCenterSignal
      || isUnifiedProtocolVersion(snap.protocolVersion)
      || nextInstId
      || nextAgentId
      || nextTemplateId
      || snap.centerBindStatusRaw !== undefined
      || snap.legacyBindingStatusRaw !== undefined
      || snap.bindingPendingFlag === true
      || snap.bindingRevision !== undefined
      || snap.leaseRevision !== undefined
      || snap.runRevision !== undefined
      || snap.policyRevision !== undefined
      || snap.templateRevision !== undefined,
    )
    const nextProtocolMode: 'v1.1' | 'legacy' = hasServerV11Metadata ? 'v1.1' : 'legacy'

    const hasExplicitBindState = !isUnboundControlStateFallback && (
      snap.centerBindStatusRaw !== undefined
      || snap.legacyBindingStatusRaw !== undefined
      || snap.bindingPendingFlag === true
    )
    const resolvedBind = isUnboundControlStateFallback
      ? { bindingStatus: 'legacy' as InternalBindingStatus }
      : hasExplicitBindState
        ? resolveBindingStatus({
          centerBindStatusRaw: snap.centerBindStatusRaw,
          legacyBindingStatusRaw: snap.legacyBindingStatusRaw,
          bindingPendingFlag: snap.bindingPendingFlag,
          instanceId: nextInstId,
          hasV11Metadata: nextProtocolMode === 'v1.1',
        })
        : resolveBindingStatus({
          centerBindStatusRaw: current.centerBindStatus,
          legacyBindingStatusRaw: current.bindingStatus === 'legacy' ? undefined : current.bindingStatus,
          instanceId: nextInstId,
          hasV11Metadata: nextProtocolMode === 'v1.1',
        })

    const nextRunRev = snap.runRevision !== undefined
      ? Math.max(snap.runRevision, current.runRevision ?? 0)
      : current.runRevision
    const nextLeaseRev = snap.leaseRevision !== undefined
      ? Math.max(snap.leaseRevision, current.leaseRevision ?? 0)
      : current.leaseRevision
    const nextBindingRev = snap.bindingRevision !== undefined
      ? (opts.directBindingRevision ? snap.bindingRevision : Math.max(snap.bindingRevision, current.bindingRevision ?? 0))
      : current.bindingRevision
    const nextTemplateRev = snap.templateRevision !== undefined
      ? Math.max(snap.templateRevision, current.templateRevision ?? 0)
      : current.templateRevision
    const nextPolicyRev = snap.policyRevision !== undefined
      ? Math.max(snap.policyRevision, current.policyRevision ?? 0)
      : current.policyRevision

    const envScope = current.envScope ?? snap.envScope ?? this.currentEnvScope()
    const canonicalKey = makeWorkerInstanceKey({
      envScope,
      woId: current.woId,
      actorId: current.workerActorId || `worker:${current.woId}:${current.workerSuffix || 'W1'}`,
      instanceId: nextInstId || undefined,
      leaseId: current.leaseId,
      bindingStatus: resolvedBind.bindingStatus,
    })
    const canUpgradeLegacyRenewedPlaceholder = isPlaceholderInstanceKey(currentKey)
      && Boolean(incomingInst)
      && incomingInst === current.instanceId
      && resolvedBind.centerBindStatus === 'bound'
      && resolvedBind.bindingStatus === 'bound'
    const canRekey = (!current.instanceId && (Boolean(nextInstId) || current.bindingStatus !== resolvedBind.bindingStatus))
      || canUpgradeLegacyRenewedPlaceholder
      || (Boolean(opts.allowReplaceInstance) && Boolean(nextInstId) && nextInstId !== current.instanceId)
    const targetKey = canRekey ? canonicalKey : currentKey

    const { centerBindStatus: _dropPrevCenterBind, ...restCurrent } = current
    const nextLease: PersistedWorkerLease = {
      ...restCurrent,
      envScope,
      instanceKey: targetKey,
      protocolMode: nextProtocolMode,
      ...(nextControllerId ? { controllerId: nextControllerId } : {}),
      ...(nextAgentId ? { agentId: nextAgentId } : {}),
      ...(nextInstId ? { instanceId: nextInstId } : {}),
      ...(nextTemplateId ? { templateId: nextTemplateId } : {}),
      ...(nextTemplateRev !== undefined ? { templateRevision: nextTemplateRev } : {}),
      ...(nextBindingRev !== undefined ? { bindingRevision: nextBindingRev } : {}),
      ...(nextPolicyRev !== undefined ? { policyRevision: nextPolicyRev } : {}),
      ...(nextRunRev !== undefined ? { runRevision: nextRunRev } : {}),
      ...(nextLeaseRev !== undefined ? { leaseRevision: nextLeaseRev } : {}),
      ...(resolvedBind.centerBindStatus ? { centerBindStatus: resolvedBind.centerBindStatus } : {}),
      bindingStatus: resolvedBind.bindingStatus,
      updatedAt: new Date().toISOString(),
    }

    const saved = targetKey !== currentKey
      ? this.rekeyAndSaveLease(currentKey, nextLease)
      : this.save(nextLease)

    return {
      lease: saved,
      previousKey: currentKey,
      newKey: leaseKeyOf(saved),
      rekeyed: leaseKeyOf(saved) !== currentKey,
      wasReady,
      becameBoundReady: !wasReady && isLeaseBindingReady(saved),
    }
  }

  /**
   * Backwards-compatible single-work-order getter.
   * For multi-instance work orders (W1 + W2), prefer `getByTicket(ticketId)`, `getByInstanceKey(key)`, or `findInstance(...)`.
   */
  get(woId: string): PersistedWorkerLease | undefined {
    const all = this.listByWo(woId)
    if (all.length === 1) return all[0]
    if (all.length > 1) {
      const legacy = this.store.get(KV.ops.leaseByWo(woId))
      if (legacy) {
        const matched = all.find(r => r.instanceKey === legacy.instanceKey || (legacy.instanceId && r.instanceId === legacy.instanceId))
        if (matched) return matched
      }
      const active = all.filter(r => r.status === 'active' || r.status === 'paused')
      if (active.length === 1) return active[0]
      return legacy ?? all[0]
    }
    return this.store.get(KV.ops.leaseByWo(woId))
  }

  ticketIdFor(woId: string): string | undefined {
    const lease = this.get(woId)
    if (lease?.ticketId) return lease.ticketId
    return this.store.get(KV.ops.ticketByWo(woId))
  }

  woIdFor(ticketId: string): string | undefined {
    const instKey = this.store.get(KV.ops.instanceKeyByTicket(ticketId))
    if (instKey) {
      const lease = this.getByInstanceKey(instKey)
      if (lease?.woId) return lease.woId
    }
    return this.store.get(KV.ops.woByTicket(ticketId))
  }

  modeOf(ticketId: string): 'work' | 'kb_summary' {
    const byTicket = this.getByTicket(ticketId)
    if (byTicket) return byTicket.workerRole === 'kb_summary' ? 'kb_summary' : 'work'
    return this.store.get(KV.ops.modeByTicket(ticketId)) ?? 'work'
  }

  /** Reads durable `@`-mention fallback state for one Worker instance. */
  getMentionFallbackState(instanceKey: string): PersistedMentionFallbackState {
    const existing = this.store.get(KV.ops.mentionFallbackByInstance(instanceKey))
    return existing ?? { unansweredKeys: [], lastFallbackSeq: 0, updatedAt: '' }
  }

  /**
   * Records one distinct unanswered human `@` mention for this Worker instance (deduplicated by `mentionKey`,
   * ignoring messages at or before `lastFallbackSeq` so handled turns never double-count).
   */
  recordUnansweredMention(
    instanceKey: string,
    mentionKey: string,
    seq = 0,
  ): { count: number; state: PersistedMentionFallbackState } {
    const prev = this.getMentionFallbackState(instanceKey)
    if (Number.isFinite(seq) && seq > 0 && seq <= prev.lastFallbackSeq) {
      return { count: prev.unansweredKeys.length, state: prev }
    }
    const cleanKey = mentionKey.trim()
    if (!cleanKey) return { count: prev.unansweredKeys.length, state: prev }
    const keys = prev.unansweredKeys.includes(cleanKey)
      ? prev.unansweredKeys
      : [...prev.unansweredKeys, cleanKey].slice(-20)
    const next: PersistedMentionFallbackState = {
      unansweredKeys: keys,
      lastFallbackSeq: prev.lastFallbackSeq,
      ...(prev.fallbackReplyOnce ? { fallbackReplyOnce: true } : {}),
      updatedAt: new Date().toISOString(),
    }
    this.store.set(KV.ops.mentionFallbackByInstance(instanceKey), next)
    return { count: next.unansweredKeys.length, state: next }
  }

  /** Resets unanswered `@` counter (and optionally anchors `lastFallbackSeq` / toggles one-shot fallback reply grant). */
  resetMentionFallbackState(
    instanceKey: string,
    opts: { lastFallbackSeq?: number; grantReplyOnce?: boolean } = {},
  ): void {
    const prev = this.getMentionFallbackState(instanceKey)
    const nextSeq = typeof opts.lastFallbackSeq === 'number' && Number.isFinite(opts.lastFallbackSeq)
      ? Math.max(prev.lastFallbackSeq, Math.trunc(opts.lastFallbackSeq))
      : prev.lastFallbackSeq
    const nextGrant = opts.grantReplyOnce !== undefined ? opts.grantReplyOnce : Boolean(prev.fallbackReplyOnce)
    this.store.set(KV.ops.mentionFallbackByInstance(instanceKey), {
      unansweredKeys: [],
      lastFallbackSeq: nextSeq,
      ...(nextGrant ? { fallbackReplyOnce: true } : {}),
      updatedAt: new Date().toISOString(),
    })
  }

  /** True while this Worker instance holds a one-shot plain-text reply grant from a 3rd-`@` fallback wake. */
  hasFallbackReplyGrant(instanceKey: string): boolean {
    return this.store.get(KV.ops.mentionFallbackByInstance(instanceKey))?.fallbackReplyOnce === true
  }

  /** Consumes the one-shot fallback reply grant and clears any unanswered `@` strikes (back to healthy `@` mode). */
  consumeFallbackReplyGrant(instanceKey: string): void {
    const prev = this.store.get(KV.ops.mentionFallbackByInstance(instanceKey))
    if (!prev) return
    if (!prev.fallbackReplyOnce && prev.unansweredKeys.length === 0) return
    this.store.set(KV.ops.mentionFallbackByInstance(instanceKey), {
      unansweredKeys: [],
      lastFallbackSeq: prev.lastFallbackSeq,
      updatedAt: new Date().toISOString(),
    })
  }

  /** Lists all active or paused Worker instances (across `envScope` if specified). */
  listActive(envScope?: EnvScope): PersistedWorkerLease[] {
    return this.listAll(envScope).filter(row => row.status === 'active' || row.status === 'paused')
  }

  listStopped(envScope?: EnvScope): PersistedWorkerLease[] {
    return this.listAll(envScope).filter(row => row.status === 'stopped')
  }

  /** Lists instances whose Center `instance_id` binding is pending (surfaces "等待绑定" in UI/health). */
  listPendingBindings(envScope?: EnvScope): PersistedWorkerLease[] {
    return this.listAll(envScope).filter(
      row => (row.bindingStatus === 'pending_binding' || row.centerBindStatus === 'pending_bind')
        && (row.status === 'active' || row.status === 'paused'),
    )
  }

  /**
   * Lists non-`kb_summary` instances eligible for engineer restart reconciliation (`stopped`, `completed`, or `revoked`).
   * Deduplicates by `(envScope, woId, workerActorId)` keeping only the latest instance per actor so historical
   * superseded leases never trigger stale restarts after a newer lease was active, removed, or admin-stopped.
   */
  listRestartEligible(envScope?: EnvScope): PersistedWorkerLease[] {
    const all = this.listAll(envScope)
    const latestByActor = new Map<string, PersistedWorkerLease>()
    for (const row of all) {
      const actorKey = `${row.envScope ?? 'prod'}|${row.woId}|${(row.workerActorId || row.workerSuffix).toLowerCase()}`
      const prev = latestByActor.get(actorKey)
      if (!prev) {
        latestByActor.set(actorKey, row)
        continue
      }
      const prevActive = prev.status === 'active' || prev.status === 'paused'
      const rowActive = row.status === 'active' || row.status === 'paused'
      if (rowActive && !prevActive) {
        latestByActor.set(actorKey, row)
      } else if (rowActive === prevActive && (row.updatedAt >= prev.updatedAt || (row.roundNo ?? 0) > (prev.roundNo ?? 0))) {
        latestByActor.set(actorKey, row)
      }
    }
    return [...latestByActor.values()].filter(
      row => row.workerRole !== 'kb_summary'
        && !row.removedFromOrder
        && !row.orderClosed
        && !row.restartCheckSuppressed
        && (row.status === 'stopped' || row.status === 'completed' || row.status === 'revoked'),
    )
  }

  bindTicket(woId: string, ticketId: string, mode: 'work' | 'kb_summary' = 'work', instanceKey?: string): void {
    this.store.atomic(() => {
      if (instanceKey) {
        this.store.set(KV.ops.instanceKeyByTicket(ticketId), instanceKey)
      }
      const existingWoTicket = this.store.get(KV.ops.ticketByWo(woId))
      if (!existingWoTicket || existingWoTicket === ticketId) {
        this.store.set(KV.ops.ticketByWo(woId), ticketId)
      }
      this.store.set(KV.ops.woByTicket(ticketId), woId)
      this.store.set(KV.ops.modeByTicket(ticketId), mode)
    })
  }

  save(lease: PersistedWorkerLease): PersistedWorkerLease {
    const normalized: PersistedWorkerLease = {
      ...lease,
      envScope: lease.envScope ?? this.currentEnvScope(),
      instanceKey: lease.instanceKey || leaseKeyOf(lease),
    }
    const instKey = normalized.instanceKey!
    this.store.atomic(() => {
      this.store.set(KV.ops.leaseByKey(instKey), normalized)
      // Maintain legacy `leaseByWo` / `ticketByWo` ONLY when unambiguous (absent or same instance/actor)
      const prevLegacy = this.store.get(KV.ops.leaseByWo(normalized.woId))
      const sameLegacySlot = !prevLegacy
        || prevLegacy.instanceKey === instKey
        || (prevLegacy.workerActorId === normalized.workerActorId && (!prevLegacy.instanceId || prevLegacy.instanceId === normalized.instanceId))
        || (prevLegacy.status !== 'active' && prevLegacy.status !== 'paused' && normalized.status === 'active')
      if (sameLegacySlot) {
        this.store.set(KV.ops.leaseByWo(normalized.woId), normalized)
        if (normalized.ticketId) this.store.set(KV.ops.ticketByWo(normalized.woId), normalized.ticketId)
      }
      if (normalized.ticketId) {
        this.store.set(KV.ops.instanceKeyByTicket(normalized.ticketId), instKey)
        this.store.set(KV.ops.woByTicket(normalized.ticketId), normalized.woId)
        this.store.set(KV.ops.modeByTicket(normalized.ticketId), normalized.workerRole === 'kb_summary' ? 'kb_summary' : 'work')
      }
    })
    return normalized
  }

  /**
   * Atomically persists `poolWorkerId` onto an existing lease without disturbing ticket/run/binding pointers.
   * Used by CM-016 legacy Worker adoption and remote backfill reconciliation.
   */
  bindPoolWorkerId(instanceKey: string, poolWorkerId: string): boolean {
    const cleanKey = String(instanceKey ?? '').trim()
    const cleanPoolId = String(poolWorkerId ?? '').trim()
    if (!cleanKey || !cleanPoolId) return false
    const existing = this.getByInstanceKey(cleanKey)
    if (!existing) return false
    if (existing.poolWorkerId === cleanPoolId) return true
    const updated: PersistedWorkerLease = {
      ...existing,
      instanceKey: existing.instanceKey || cleanKey,
      poolWorkerId: cleanPoolId,
    }
    this.store.atomic(() => {
      const inComposite = this.store.get(KV.ops.leaseByKey(cleanKey))
      if (inComposite) {
        this.store.set(KV.ops.leaseByKey(cleanKey), updated)
      }
      const prevLegacy = this.store.get(KV.ops.leaseByWo(updated.woId))
      if (prevLegacy && (prevLegacy.instanceKey === cleanKey || leaseKeyOf(prevLegacy) === cleanKey)) {
        this.store.set(KV.ops.leaseByWo(updated.woId), updated)
      } else if (!inComposite) {
        this.store.set(KV.ops.leaseByKey(cleanKey), updated)
      }
    })
    return true
  }

  /**
   * Synchronizes (or clears when `customName` is `undefined`) `workerCustomName` and `workerDisplayName`
   * across all local active/paused leases bound to `poolWorkerId` so server-cleared names never resurrect.
   */
  syncPoolWorkerName(poolWorkerId: string, customName: string | undefined, displayName: string): number {
    const cleanPoolId = String(poolWorkerId ?? '').trim()
    if (!cleanPoolId) return 0
    const cleanCustom = String(customName ?? '').trim() || undefined
    const cleanDisplay = String(displayName ?? '').trim()
    let updatedCount = 0
    for (const lease of this.listAll()) {
      if (lease.workerRole !== 'worker' || lease.poolWorkerId !== cleanPoolId) continue
      if (lease.status !== 'active' && lease.status !== 'paused') continue
      const instKey = leaseKeyOf(lease)
      const nextDisplay = cleanCustom || cleanDisplay || lease.workerDisplayName
      if (lease.workerCustomName === cleanCustom && lease.workerDisplayName === nextDisplay) continue
      const updated: PersistedWorkerLease = {
        ...lease,
        instanceKey: lease.instanceKey || instKey,
        workerDisplayName: nextDisplay,
      }
      if (cleanCustom) {
        updated.workerCustomName = cleanCustom
      } else {
        delete updated.workerCustomName
      }
      this.store.atomic(() => {
        const inComposite = this.store.get(KV.ops.leaseByKey(instKey))
        if (inComposite) this.store.set(KV.ops.leaseByKey(instKey), updated)
        const prevLegacy = this.store.get(KV.ops.leaseByWo(updated.woId))
        if (prevLegacy && (prevLegacy.instanceKey === instKey || leaseKeyOf(prevLegacy) === instKey)) {
          this.store.set(KV.ops.leaseByWo(updated.woId), updated)
        }
      })
      updatedCount++
    }
    return updatedCount
  }

  /**
   * Registers a lease directly from an M dispatch/renew payload (e.g. multi-instance W1/W2 or template dispatch).
   */
  registerDispatchedLease(
    woId: string,
    ticketId: string,
    role: 'worker' | 'kb_summary',
    resp: Record<string, unknown>,
    opts: { fallbackRoundNo?: number; envScope?: EnvScope; allowMissingToken?: boolean } = {},
  ): PersistedWorkerLease {
    const parsed = parseDispatchLease(woId, ticketId, role, resp, {
      envScope: opts.envScope ?? this.currentEnvScope(),
      fallbackRoundNo: opts.fallbackRoundNo,
      allowMissingToken: opts.allowMissingToken,
    })
    return this.save(parsed)
  }

  /**
   * Migrates legacy `KV.ops.leaseByWo` records into composite `KV.ops.leaseByKey` records.
   * Strictly enforces U2-to-D §1:
   * - Only records uniquely mapping `(workerActorId, leaseId, runId|kb_summary)` with zero conflict are migrated.
   * - Ambiguous or conflicting records are NEVER guessed by "latest woId" — they are flagged in
   *   `KV.ops.legacyMigrationConflictByWo` for authoritative re-query from M, while preserving original
   *   `ticketId` and session history for read-only tracing.
   */
  migrateLegacyCache(envScope?: EnvScope): LegacyMigrationResult {
    const targetEnv = envScope ?? this.currentEnvScope()
    const result: LegacyMigrationResult = { migrated: [], conflicts: [], skipped: [] }
    const existingComposite = this.store.keys(KV.ops.leaseByKey)
      .map(k => this.store.get(k))
      .filter((r): r is PersistedWorkerLease => r !== undefined)

    for (const legacyKey of this.store.keys(KV.ops.leaseByWo)) {
      const legacy = this.store.get(legacyKey)
      if (!legacy) continue
      const woId = legacy.woId || legacyKey.slice(KV.ops.leaseByWo.prefix.length)
      const legacyEnv = legacy.envScope ?? targetEnv
      if (envScope && legacyEnv !== envScope) {
        result.skipped.push(woId)
        continue
      }

      const actor = String(legacy.workerActorId ?? '').trim()
      const leaseId = String(legacy.leaseId ?? '').trim()
      const runId = String(legacy.runId ?? '').trim()
      const isKb = legacy.workerRole === 'kb_summary'

      // Must uniquely identify original actor, lease, and run (unless kb_summary)
      if (!actor || !leaseId || (!isKb && !runId)) {
        const conflict: LegacyMigrationConflict = {
          woId,
          reason: 'missing_unique_identity_fields',
          preservedTicketId: legacy.ticketId || undefined,
          detectedAt: new Date().toISOString(),
          legacySnapshot: { workerActorId: actor, runId, leaseId, workerRole: legacy.workerRole },
        }
        this.store.set(KV.ops.legacyMigrationConflictByWo(woId), conflict)
        result.conflicts.push(conflict)
        continue
      }

      const sameWoComposite = existingComposite.filter(r => r.woId === woId && (r.envScope ?? targetEnv) === legacyEnv)
      const exactExisting = sameWoComposite.find(
        r => r.workerActorId === actor && r.leaseId === leaseId && r.runId === runId,
      )
      if (exactExisting) {
        result.skipped.push(woId)
        continue
      }
      // Conflict if another distinct composite instance already exists on the same woId with different actor/run/lease
      if (sameWoComposite.length > 0) {
        const conflict: LegacyMigrationConflict = {
          woId,
          reason: 'conflicting_composite_instances_requery_m',
          preservedTicketId: legacy.ticketId || undefined,
          detectedAt: new Date().toISOString(),
          legacySnapshot: { workerActorId: actor, runId, leaseId, workerRole: legacy.workerRole },
        }
        this.store.set(KV.ops.legacyMigrationConflictByWo(woId), conflict)
        result.conflicts.push(conflict)
        continue
      }

      const hasV11Meta = Boolean(
        hasAuthoritativeCenterSignal({
          centerBindStatusRaw: legacy.centerBindStatus,
          legacyBindingStatusRaw: legacy.bindingStatus === 'legacy' ? undefined : legacy.bindingStatus,
          instanceId: legacy.instanceId,
          agentId: legacy.agentId,
          templateId: legacy.templateId,
        })
        || (
          legacy.protocolMode === 'v1.1'
          && legacy.centerBindStatus !== 'unbound'
          && legacy.bindingStatus !== 'unbound'
        ),
      )
      const protocolMode: 'v1.1' | 'legacy' = hasV11Meta ? 'v1.1' : 'legacy'
      const { centerBindStatus, bindingStatus } = resolveBindingStatus({
        centerBindStatusRaw: hasV11Meta ? legacy.centerBindStatus : undefined,
        legacyBindingStatusRaw: hasV11Meta && legacy.bindingStatus !== 'legacy' ? legacy.bindingStatus : undefined,
        instanceId: legacy.instanceId,
        hasV11Metadata: hasV11Meta,
      })
      const instKey = makeWorkerInstanceKey({
        envScope: legacyEnv,
        woId,
        actorId: actor,
        instanceId: legacy.instanceId,
        leaseId,
        bindingStatus,
      })
      const { centerBindStatus: _dropLegacyCenterBind, ...restLegacy } = legacy
      const migratedLease: PersistedWorkerLease = {
        ...restLegacy,
        envScope: legacyEnv,
        instanceKey: instKey,
        protocolMode,
        ...(centerBindStatus ? { centerBindStatus } : {}),
        bindingStatus,
      }
      this.store.atomic(() => {
        this.store.set(KV.ops.leaseByKey(instKey), migratedLease)
        this.store.set(KV.ops.leaseByWo(woId), migratedLease)
        if (migratedLease.ticketId) {
          this.store.set(KV.ops.instanceKeyByTicket(migratedLease.ticketId), instKey)
          this.store.set(KV.ops.woByTicket(migratedLease.ticketId), woId)
        }
        const legacySeq = this.store.get(KV.ops.lastSeqByWo(woId))
        if (legacySeq !== undefined && this.store.get(KV.ops.lastSeqByInstance(instKey)) === undefined) {
          this.store.set(KV.ops.lastSeqByInstance(instKey), legacySeq)
        }
        this.store.delete(KV.ops.legacyMigrationConflictByWo(woId))
      })
      existingComposite.push(migratedLease)
      result.migrated.push(instKey)
    }
    return result
  }

  getMigrationConflicts(): LegacyMigrationConflict[] {
    return this.store.keys(KV.ops.legacyMigrationConflictByWo)
      .map(k => this.store.get(k))
      .filter((r): r is LegacyMigrationConflict => r !== undefined)
  }

  clearMigrationConflict(woId: string): void {
    this.store.delete(KV.ops.legacyMigrationConflictByWo(woId))
  }

  /**
   * Ensures an active single-instance `opsworker_...` lease exists.
   * Supports multiple concurrent instances (`W1`, `W2`) on the same work order when `workerSuffix`, `actorId`,
   * `instanceId`, or `allowMultipleInstances` is specified.
   */
  async ensureWorkLease(
    woId: string,
    ticketId: string,
    opts: {
      operationId?: string
      taskScope?: string
      workerSuffix?: string
      actorId?: string
      instanceId?: string
      templateId?: string
      templateRevision?: number
      ttlMinutes?: number
      targetRunId?: string
      reuseExisting?: boolean
      allowMultipleInstances?: boolean
      roundNo?: number
      initialTask?: boolean
      poolWorkerId?: string
      workerCustomName?: string
    } = {},
    signal?: AbortSignal,
  ): Promise<PersistedWorkerLease> {
    const envScope = this.currentEnvScope()
    const existing = opts.allowMultipleInstances || opts.actorId || opts.instanceId || opts.workerSuffix
      ? (
        this.findInstance({
          envScope,
          woId,
          ticketId: opts.allowMultipleInstances && !opts.actorId && !opts.instanceId && !opts.workerSuffix ? ticketId : undefined,
          actorId: opts.actorId,
          instanceId: opts.instanceId,
          workerSuffix: opts.workerSuffix,
          workerRole: 'worker',
        })
      )
      : this.get(woId)

    if (
      existing
      && existing.workerRole === 'worker'
      && existing.status === 'active'
      && existing.workerToken
      && existing.tAdopted === true
      && (!opts.targetRunId || existing.runId === opts.targetRunId)
    ) {
      if (existing.ticketId !== ticketId) {
        return this.save({ ...existing, ticketId, updatedAt: new Date().toISOString() })
      }
      return existing
    }

    // Adopt an active in-progress Worker on T in-place (reusing exact instance/run/legacy_lease without minting a duplicate)
    if (existing && existing.workerRole === 'worker' && existing.status === 'active' && (existing.instanceId || existing.leaseId || existing.runId) && !opts.targetRunId) {
      return await this.renewLeaseInPlace(leaseKeyOf(existing), {
        ticketId,
        ttlMinutes: opts.ttlMinutes ?? 180,
        operationId: opts.operationId,
        signal,
      })
    }

    const dispatchOpId = this.getOrCreateActionOperationId(
      `dispatch:${envScope}:${woId}:${opts.workerSuffix || opts.actorId || 'W1'}:${opts.targetRunId || ticketId}`,
      opts.operationId,
    )
    const resp = await this.masterClient().dispatchWorker(
      woId,
      {
        operationId: dispatchOpId,
        workerRole: 'worker',
        workerSuffix: opts.workerSuffix ?? '',
        taskScope: opts.taskScope ?? '',
        ttlMinutes: opts.ttlMinutes ?? 180,
        reuseExisting: opts.reuseExisting ?? Boolean(!opts.allowMultipleInstances && (opts.workerSuffix || opts.targetRunId)),
        initialTask: opts.initialTask ?? false,
        ...(opts.targetRunId ? { targetRunId: opts.targetRunId } : {}),
        ...(opts.instanceId ? { targetInstanceId: opts.instanceId } : {}),
        ...(opts.templateId ? { templateId: opts.templateId } : {}),
        ...(opts.templateRevision !== undefined ? { templateRevision: opts.templateRevision } : {}),
        ...(opts.poolWorkerId ? { poolWorkerId: opts.poolWorkerId } : {}),
      },
      signal,
    )
    return this.save(parseDispatchLease(woId, ticketId, 'worker', resp, {
      fallbackRoundNo: opts.roundNo,
      envScope,
      poolWorkerId: opts.poolWorkerId,
      workerCustomName: opts.workerCustomName,
    }))
  }

  /**
   * Adopts or refreshes an active Worker instance exclusively through Agent Center T
   * (`POST /org/work-orders/{wo_id}/dispatch-worker` with `reuse_existing: true` + `target_instance_id`/`target_run_id`/`legacy_lease_id`).
   * Direct M `POST /v3/work-orders/{wo_id}/workers/{lease_id}/renew` is RETIRED (T manages residency automatically).
   * Never revives a stopped/revoked instance (`409 stale_binding` / `worker_stopped`).
   */
  async renewLeaseInPlace(
    instanceKey: string,
    opts: { ticketId?: string; ttlMinutes?: number; operationId?: string; signal?: AbortSignal } = {},
  ): Promise<PersistedWorkerLease> {
    const existing = this.getByInstanceKey(instanceKey)
    if (!existing) {
      throw new OpsApiError(404, 'worker_lease_not_found', `未找到实例 ${instanceKey} 的有效记录`)
    }
    if (
      existing.status === 'stopped'
      || existing.status === 'revoked'
      || existing.status === 'completed'
      || existing.adminOverrideStopped
      || existing.removedFromOrder
    ) {
      throw new OpsApiError(409, 'worker_stopped', `已停止或撤销的 Worker 实例 ${instanceKey} 禁止复活`)
    }
    // CM-060/CM-066 Wave 3: once an active Worker is T-adopted and bound with a valid token,
    // NEVER re-dispatch on an obsolete legacy `expiresAt` clock (T owns residency; explicit revoke/stop ends it).
    if (existing.tAdopted === true && existing.workerToken && existing.instanceId && !existing.workerToken.startsWith('opsworker_')) {
      if (opts.ticketId && existing.ticketId !== opts.ticketId) {
        return this.save({ ...existing, ticketId: opts.ticketId, updatedAt: new Date().toISOString() })
      }
      return existing
    }
    const envScope = existing.envScope ?? this.currentEnvScope()
    const opId = this.getOrCreateActionOperationId(
      `adopt_t:${envScope}:${existing.woId}:${existing.instanceId || existing.leaseId || existing.runId}:rev${existing.leaseRevision ?? 0}`,
      opts.operationId,
    )
    let resp: Record<string, unknown>
    try {
      resp = await this.masterClient().dispatchWorker(
        existing.woId,
        {
          operationId: opId,
          workerRole: existing.workerRole,
          workerSuffix: existing.workerSuffix || (existing.workerRole === 'kb_summary' ? 'KB1' : 'W1'),
          reuseExisting: true,
          initialTask: false,
          ...(existing.instanceId ? { targetInstanceId: existing.instanceId } : {}),
          ...(existing.runId ? { targetRunId: existing.runId } : {}),
          ...(existing.leaseId ? { legacyLeaseId: existing.leaseId } : {}),
          ...(existing.templateId ? { templateId: existing.templateId } : {}),
          ...(existing.templateRevision !== undefined ? { templateRevision: existing.templateRevision } : {}),
        },
        opts.signal,
      )
    } catch (error) {
      if (error instanceof OpsApiError) {
        const isTerminalNotFound = error.status === 404
          && (error.code === 'not_found' || error.code === 'worker_lease_not_found' || error.code === 'work_order_not_found' || error.code === 'http_error')
        const isTerminalConflict = error.status === 409 && (error.code === 'stale_binding' || error.code === 'worker_stopped')
        if (isTerminalConflict || isTerminalNotFound) {
          this.updateControlStateByKey(instanceKey, {
            status: existing.workerRole === 'kb_summary' ? 'completed' : 'stopped',
            workerToken: '',
            activeHold: null,
            grantSnapshot: null,
            ...(isTerminalNotFound && !existing.tAdopted ? { removedFromOrder: true } : {}),
          })
        } else {
          this.recordLeaseGuardErrorByKey(instanceKey, error)
        }
      }
      throw error
    }

    const parsed = parseDispatchLease(existing.woId, opts.ticketId ?? existing.ticketId, existing.workerRole, resp, {
      fallbackRoundNo: existing.roundNo,
      envScope,
      allowMissingToken: Boolean(existing.workerToken),
    })
    // Strict same-binding guard when existing already had an authoritative server instanceId or was already T-adopted.
    // Pre-migration legacy M leases (`!existing.instanceId && !existing.tAdopted`) legitimately receive a newly minted
    // T-managed `instance_id` and `run_id` upon first upgrade adoption (Criterion 07).
    const enforceSameBinding = Boolean(existing.instanceId || existing.tAdopted)
    if (existing.instanceId && parsed.instanceId && parsed.instanceId !== existing.instanceId) {
      throw new OpsApiError(
        409,
        'stale_binding',
        `接管返回的 instance_id (${parsed.instanceId}) 与原绑定 (${existing.instanceId}) 不一致，禁止沿用旧授权`,
        { expected_instance_id: existing.instanceId, actual_instance_id: parsed.instanceId },
      )
    }
    if (enforceSameBinding && existing.runId && parsed.runId && parsed.runId !== existing.runId) {
      throw new OpsApiError(
        409,
        'stale_binding',
        `接管返回的 run_id (${parsed.runId}) 与原绑定 (${existing.runId}) 不一致，禁止沿用旧授权`,
        { expected_run_id: existing.runId, actual_run_id: parsed.runId },
      )
    }

    const effectiveInstanceId = parsed.instanceId || existing.instanceId
    const effectiveLeaseId = parsed.leaseId || existing.leaseId
    const effectiveActorId = parsed.workerActorId || existing.workerActorId
    const effectiveRunId = parsed.runId || existing.runId
    const effectiveProtocolMode = parsed.protocolMode === 'v1.1' || existing.protocolMode === 'v1.1'
      ? (parsed.protocolMode === 'legacy' && existing.protocolMode === 'legacy' ? 'legacy' : 'v1.1')
      : 'legacy'
    const effectiveBindingStatus = parsed.bindingStatus && parsed.bindingStatus !== 'legacy'
      ? parsed.bindingStatus
      : (existing.bindingStatus && existing.bindingStatus !== 'legacy'
        ? existing.bindingStatus
        : (effectiveInstanceId ? 'bound' : 'legacy'))
    const effectiveCenterBindStatus = parsed.centerBindStatus
      ?? (effectiveProtocolMode === 'v1.1'
        ? (existing.centerBindStatus ?? (effectiveInstanceId ? 'bound' : undefined))
        : undefined)

    const oldKey = leaseKeyOf(existing)
    const targetKey = isPlaceholderInstanceKey(oldKey) && effectiveBindingStatus === 'bound' && effectiveInstanceId
      ? makeWorkerInstanceKey({
        envScope,
        woId: existing.woId,
        actorId: effectiveActorId,
        instanceId: effectiveInstanceId,
        leaseId: effectiveLeaseId,
        bindingStatus: effectiveBindingStatus,
      })
      : oldKey
    const merged: PersistedWorkerLease = {
      ...existing,
      ...parsed,
      instanceKey: targetKey,
      ticketId: opts.ticketId ?? existing.ticketId,
      leaseId: effectiveLeaseId,
      runId: effectiveRunId,
      workerActorId: effectiveActorId,
      workerSuffix: existing.workerSuffix || parsed.workerSuffix,
      workerDisplayName: parsed.workerDisplayName || existing.workerDisplayName,
      ...(parsed.poolWorkerId || existing.poolWorkerId ? { poolWorkerId: parsed.poolWorkerId || existing.poolWorkerId } : {}),
      ...(parsed.workerCustomName || existing.workerCustomName ? { workerCustomName: parsed.workerCustomName || existing.workerCustomName } : {}),
      workerToken: parsed.workerToken || existing.workerToken,
      protocolMode: effectiveProtocolMode,
      ...(effectiveCenterBindStatus ? { centerBindStatus: effectiveCenterBindStatus } : { centerBindStatus: undefined }),
      bindingStatus: effectiveBindingStatus,
      ...(effectiveInstanceId ? { instanceId: effectiveInstanceId } : {}),
      ...(parsed.agentId || existing.agentId ? { agentId: parsed.agentId || existing.agentId } : {}),
      ...(parsed.controllerId || existing.controllerId ? { controllerId: parsed.controllerId || existing.controllerId } : {}),
      ...(parsed.templateId || existing.templateId ? { templateId: parsed.templateId || existing.templateId } : {}),
      ...(parsed.leaseRevision !== undefined || existing.leaseRevision !== undefined
        ? { leaseRevision: Math.max(parsed.leaseRevision ?? 0, existing.leaseRevision ?? 0) }
        : {}),
      ...(parsed.runRevision !== undefined || existing.runRevision !== undefined
        ? { runRevision: Math.max(parsed.runRevision ?? 0, existing.runRevision ?? 0) }
        : {}),
      ...(parsed.bindingRevision !== undefined || existing.bindingRevision !== undefined
        ? { bindingRevision: Math.max(parsed.bindingRevision ?? 0, existing.bindingRevision ?? 0) }
        : {}),
      ...(parsed.policyRevision !== undefined || existing.policyRevision !== undefined
        ? { policyRevision: Math.max(parsed.policyRevision ?? 0, existing.policyRevision ?? 0) }
        : {}),
      ...(parsed.templateRevision !== undefined || existing.templateRevision !== undefined
        ? { templateRevision: Math.max(parsed.templateRevision ?? 0, existing.templateRevision ?? 0) }
        : {}),
      // Preserve local paused status & active task/approval state across renew/adoption!
      status: existing.status === 'paused' ? 'paused' : 'active',
      activeHold: existing.activeHold ?? parsed.activeHold ?? null,
      grantSnapshot: existing.grantSnapshot,
      machineReadiness: existing.machineReadiness,
      activeTaskRef: existing.activeTaskRef,
      activeTaskRevision: existing.activeTaskRevision,
      activeTaskState: existing.activeTaskState ?? 'idle',
      pendingApprovalRequestId: existing.pendingApprovalRequestId,
      pendingApprovalTaskRef: existing.pendingApprovalTaskRef,
      tAdopted: Boolean(parsed.tAdopted || existing.tAdopted || parsed.workerToken),
      updatedAt: new Date().toISOString(),
    }
    return targetKey !== oldKey
      ? this.rekeyAndSaveLease(oldKey, merged)
      : this.save(merged)
  }

  /**
   * Criterion 07: Smoothly adopts active/paused legacy Worker leases onto Agent Center T after client upgrade.
   * - Already stopped/revoked/completed instances are strictly skipped and NEVER resurrected.
   * - Pre-migration ephemeral `kb_summary` passes are retired locally (`completed`) instead of hitting M legacy adoption;
   *   any genuinely pending archive summary is cleanly dispatched fresh via `reconcilePendingArchives`.
   * - Instances missing or stopped on T/M (`404 not_found` / `409 stale_binding` / `worker_stopped` / `403`)
   *   are converged locally to `stopped`/`completed` so they never loop or pollute active outage lists.
   * - Transient T outages (`503`/network) leave local state intact and surface in `failed` for retry on recovery.
   */
  async adoptLegacyLeasesOnT(signal?: AbortSignal): Promise<{
    adopted: string[]
    stopped: string[]
    failed: Array<{ instanceKey: string; woId: string; error: string }>
  }> {
    const adopted: string[] = []
    const stopped: string[] = []
    const failed: Array<{ instanceKey: string; woId: string; error: string }> = []
    for (const lease of this.listAll(this.currentEnvScope())) {
      const key = leaseKeyOf(lease)
      if (
        lease.status === 'stopped'
        || lease.status === 'revoked'
        || lease.status === 'completed'
        || lease.adminOverrideStopped
        || lease.removedFromOrder
        || lease.bindingStatus === 'pending_binding'
        || lease.centerBindStatus === 'pending_bind'
      ) {
        continue
      }
      if (lease.tAdopted === true && lease.workerToken && !lease.workerToken.startsWith('opsworker_')) {
        // Self-heal historical T-adopted leases whose workerSuffix defaulted to W1 when actor_id carried e.g. `:W2`
        const inferred = inferWorkerSuffixFromActorId(lease.workerActorId)
        if (inferred && lease.workerSuffix !== inferred) {
          this.save({ ...lease, workerSuffix: inferred, updatedAt: new Date().toISOString() })
        }
        continue
      }
      // Pre-migration ephemeral `kb_summary` leases are short-lived 30m passes that cannot be adopted via legacy M leases;
      // retire them cleanly so stale Dec-12 kb_summary entries never block sync or appear as affected active tasks.
      if (lease.workerRole === 'kb_summary') {
        this.updateControlStateByKey(key, {
          status: 'completed',
          workerToken: '',
          activeHold: null,
          grantSnapshot: null,
        })
        stopped.push(key)
        continue
      }
      try {
        const next = await this.renewLeaseInPlace(key, { ticketId: lease.ticketId, signal })
        adopted.push(leaseKeyOf(next))
      } catch (error) {
        if (
          error instanceof OpsApiError
          && (
            (error.status === 409 && (error.code === 'stale_binding' || error.code === 'worker_stopped'))
            || (error.status === 404 && (error.code === 'not_found' || error.code === 'worker_lease_not_found' || error.code === 'work_order_not_found' || error.code === 'http_error'))
            || (error.status === 403 && (error.code === 'agent_membership_revoked' || error.code === 'agent_must_reinvite' || error.code === 'denied'))
          )
        ) {
          stopped.push(key)
        } else {
          failed.push({ instanceKey: key, woId: lease.woId, error: error instanceof Error ? error.message : String(error) })
        }
      }
    }
    return { adopted, stopped, failed }
  }

  /**
   * Criterion 02: Stops ONE exact Organization Worker instance on Agent Center T (`POST /org/workers/{id}/stop`)
   * without disturbing any sibling Worker on the same or other work orders.
   */
  async stopWorkerOnT(instanceKey: string, reason = 'controller_stopped', signal?: AbortSignal): Promise<Record<string, unknown>> {
    const existing = this.getByInstanceKey(instanceKey)
    if (!existing) {
      return { ok: true, already_stopped: true, instance_key: instanceKey }
    }
    const targetId = existing.instanceId || existing.leaseId || existing.runId
    let remote: Record<string, unknown> = { ok: true, already_stopped: true }
    if (targetId) {
      remote = await this.masterClient().stopWorker(targetId, reason, signal)
    }
    this.updateControlStateByKey(instanceKey, {
      status: 'stopped',
      workerToken: '',
      activeHold: null,
      grantSnapshot: null,
      machineReadiness: 'stopped',
    })
    return remote
  }

  private recordLeaseGuardErrorByKey(instanceKey: string, error: OpsApiError): void {
    if (error.code === 'admin_override_stop') {
      this.updateControlStateByKey(instanceKey, { status: 'stopped', adminOverrideStopped: true, workerToken: '' })
    } else if (error.code === 'agent_must_reinvite' || error.code === 'agent_membership_revoked') {
      this.updateControlStateByKey(instanceKey, { status: 'revoked', removedFromOrder: true, workerToken: '' })
    }
  }

  /**
   * Cross-round restart dispatch (`agent.worker_restart_requested`, 21-04 Step 3).
   * Strictly enforces:
   * - Validates `prevRunId` against local lease (if `targetRunId` already bound locally, returns it with 0 rotations).
   * - Sends actual `target_run_id`, `reuse_existing: false`, `initial_task: false`, display `worker_suffix`, and durable `operation_id`.
   * - NEVER strips `target_run_id` or falls back to a plain dispatch on conflict (`409 stale_binding`/`bind_failed`/`idempotency_conflict`).
   * - On duplicate receipt without `worker_token_once`, reuses ONLY matching local credentials for that SAME `targetRunId`
   *   (NEVER copies old run's token; if truly missing, surfaces `需工程师重新派驻`).
   * - Preserves prior pending operations (`operationsByInstance`) and NEVER wipes prior inbox before new binding succeeds.
   */
  async renewForRestart(
    woId: string,
    ticketId: string,
    workerSuffix: string,
    targetRunId?: string,
    signalOrOpts?: AbortSignal | {
      taskScope?: string
      roundNo?: number
      instanceKey?: string
      templateId?: string
      templateRevision?: number
      prevRunId?: string
      operationId?: string
      signal?: AbortSignal
    },
    maybeSignal?: AbortSignal,
  ): Promise<PersistedWorkerLease> {
    const opts = signalOrOpts && typeof signalOrOpts === 'object' && !('aborted' in signalOrOpts)
      ? signalOrOpts
      : {}
    const signal = maybeSignal ?? (signalOrOpts && 'aborted' in signalOrOpts ? signalOrOpts : opts.signal)
    const envScope = this.currentEnvScope()
    const cleanTargetRun = (targetRunId ?? '').trim()
    const cleanPrevRun = (opts.prevRunId ?? '').trim()

    // Check if targetRunId is ALREADY bound locally for this (envScope, woId, suffix) -> idempotent duplicate receipt!
    const existingTarget = cleanTargetRun
      ? this.listByWo(woId, envScope).find(
        r => r.runId === cleanTargetRun
          && (!workerSuffix.trim() || r.workerSuffix.toLowerCase() === workerSuffix.trim().toLowerCase()),
      )
      : undefined
    if (existingTarget && existingTarget.status === 'active' && existingTarget.workerToken && isLeaseBindingReady(existingTarget)) {
      if (ticketId && existingTarget.ticketId !== ticketId) {
        return this.save({ ...existingTarget, ticketId, updatedAt: new Date().toISOString() })
      }
      return existingTarget
    }

    const prior = (opts.instanceKey ? this.getByInstanceKey(opts.instanceKey) : undefined)
      ?? (cleanPrevRun
        ? this.listByWo(woId, envScope).find(
          r => r.runId === cleanPrevRun
            && (!workerSuffix.trim() || r.workerSuffix.toLowerCase() === workerSuffix.trim().toLowerCase()),
        )
        : undefined)
      ?? this.getByTicket(ticketId)
      ?? this.findInstance({ envScope, woId, workerSuffix: workerSuffix || undefined })
      ?? this.get(woId)

    // Validate prev_run_id when supplied: reject stale restart events targeting an unrelated old run
    if (cleanPrevRun && prior?.runId && prior.runId !== cleanPrevRun && prior.runId !== cleanTargetRun) {
      throw new OpsApiError(
        409,
        'stale_run',
        `重拉事件的 prev_run_id (${cleanPrevRun}) 与本地当前轮次 (${prior.runId}) 不一致，拒绝覆盖`,
        { expected_prev_run_id: prior.runId, actual_prev_run_id: cleanPrevRun, target_run_id: cleanTargetRun },
      )
    }

    const suffix = workerSuffix.trim() || prior?.workerSuffix || 'W1'
    const priorKey = prior ? leaseKeyOf(prior) : undefined
    const opId = this.getOrCreateActionOperationId(
      `restart:${envScope}:${woId}:${suffix}:${cleanTargetRun || 'next'}`,
      opts.operationId,
    )

    const finalizeFreshRestart = (resp: Record<string, unknown>): PersistedWorkerLease => {
      // Explicit server-side bind_failed MUST NOT pretend 200 or carry over old instance
      const rawCenterStatus = String(resp.center_bind_status ?? '').trim().toLowerCase()
      if (rawCenterStatus === 'bind_failed') {
        throw new OpsApiError(
          409,
          String(resp.code ?? 'bind_failed'),
          String(resp.message ?? `跨轮重拉 ${woId} (${cleanTargetRun || suffix}) 中心绑定失败 (bind_failed)`),
          resp,
        )
      }

      // Parse allowing missing token first so duplicate receipt can reuse ONLY local matching targetRunId credentials
      const parsed = parseDispatchLease(woId, ticketId, 'worker', resp, {
        fallbackRoundNo: opts.roundNo,
        envScope,
        allowMissingToken: true,
      })

      if (!parsed.workerToken) {
        // Look up local matching credentials for the EXACT SAME new runId & leaseId (NEVER old run's token!)
        const localMatch = this.listByWo(woId, envScope).find(
          r => r.workerToken
            && r.runId === parsed.runId
            && (!parsed.leaseId || r.leaseId === parsed.leaseId)
            && (!prior || r.runId !== prior.runId || r.leaseId === parsed.leaseId),
        )
        if (localMatch?.workerToken) {
          parsed.workerToken = localMatch.workerToken
        } else {
          throw new OpsApiError(
            409,
            'worker_token_lost_redispatch_required',
            `需工程师重新派驻：工单 ${woId} 轮次 ${parsed.runId || cleanTargetRun} 重复回执未返回一次性凭据且本地无匹配新轮凭据`,
            { work_order_id: woId, target_run_id: parsed.runId || cleanTargetRun, needs_redispatch: true },
          )
        }
      }

      // Only AFTER new binding parsed & credential-verified: save fresh lease first, then demote prior lease
      // Preserve prior `operationsByInstance(priorKey)` (pending receipt records) and never delete prior inbox beforehand!
      const saved = this.save(parsed)
      if (prior && priorKey && priorKey !== saved.instanceKey) {
        this.store.set(KV.ops.leaseByKey(priorKey), {
          ...prior,
          status: prior.status === 'revoked' ? 'revoked' : 'stopped',
          workerToken: '',
          activeHold: null,
          activeTaskState: 'idle',
          pendingApprovalRequestId: undefined,
          pendingApprovalTaskRef: undefined,
          updatedAt: new Date().toISOString(),
        })
      }
      return saved
    }

    try {
      const resp = await this.masterClient().dispatchWorker(
        woId,
        {
          operationId: opId,
          workerRole: 'worker',
          workerSuffix: suffix,
          taskScope: (opts.taskScope ?? '').slice(0, 400),
          ttlMinutes: 180,
          reuseExisting: false,
          initialTask: false,
          ...(cleanTargetRun ? { targetRunId: cleanTargetRun } : {}),
          ...(opts.templateId ? { templateId: opts.templateId } : {}),
          ...(opts.templateRevision !== undefined ? { templateRevision: opts.templateRevision } : {}),
        },
        signal,
      )
      return finalizeFreshRestart(resp)
    } catch (error) {
      if (error instanceof OpsApiError && priorKey) {
        this.recordLeaseGuardErrorByKey(priorKey, error)
      }
      // Step 3 (21-04): NEVER strip `target_run_id` or fall back to plain dispatch on any conflict/error!
      throw error
    }
  }

  /**
   * Dispatches a 30-minute read-only `kb_summary` lease (`reuseExisting=true`).
   * Strictly clears any machine hold or extension catalog upon transitioning to `kb_summary`.
   */
  async ensureKbSummaryLease(woId: string, ticketId: string, signal?: AbortSignal): Promise<PersistedWorkerLease> {
    const envScope = this.currentEnvScope()
    const existing = this.getByTicket(ticketId) ?? this.get(woId)
    if (
      existing
      && existing.workerRole === 'kb_summary'
      && existing.status === 'active'
      && existing.workerToken
    ) {
      if (existing.ticketId !== ticketId) {
        return this.save({ ...existing, ticketId, activeHold: null, catalogRevision: undefined, updatedAt: new Date().toISOString() })
      }
      return existing
    }
    const resp = await this.masterClient().dispatchWorker(
      woId,
      {
        workerRole: 'kb_summary',
        taskScope: `Mandatory closure knowledge summary & context archive for ${woId}`,
        ttlMinutes: 30,
        reuseExisting: true,
        initialTask: false,
      },
      signal,
    )
    const parsed = parseDispatchLease(woId, ticketId, 'kb_summary', resp, { envScope })
    if (existing) {
      const priorKey = leaseKeyOf(existing)
      if (priorKey !== parsed.instanceKey) {
        // Demote old work instance cleanly while keeping its read-only history
        this.store.set(KV.ops.leaseByKey(priorKey), {
          ...existing,
          status: existing.status === 'active' || existing.status === 'paused' ? 'completed' : existing.status,
          workerToken: '',
          activeHold: null,
          catalogRevision: undefined,
          updatedAt: new Date().toISOString(),
        })
      }
    }
    return this.save({
      ...parsed,
      activeHold: null,
      catalogRevision: undefined,
      pendingApprovalRequestId: undefined,
      pendingApprovalTaskRef: undefined,
    })
  }

  /** Updates persisted control/binding/hold/task state for ONE exact Worker instance. */
  updateControlStateByKey(instanceKey: string, patch: LeaseControlPatch): PersistedWorkerLease | undefined {
    const current = this.getByInstanceKey(instanceKey)
    if (!current) return undefined
    const nextStatus = patch.status ?? current.status
    const terminating = nextStatus === 'stopped' || nextStatus === 'revoked' || nextStatus === 'completed'
    const next: PersistedWorkerLease = {
      ...current,
      ...patch,
      ...(terminating
        ? {
          activeHold: null,
          catalogRevision: undefined,
          pendingApprovalRequestId: undefined,
          pendingApprovalTaskRef: undefined,
        }
        : {}),
      ...(patch.workerToken !== undefined ? { workerToken: patch.workerToken } : {}),
      updatedAt: new Date().toISOString(),
    }
    const saved = this.save(next)
    const haltedReason = next.removedFromOrder
      ? 'removed_from_order'
      : next.adminOverrideStopped
        ? 'admin_override_stop'
        : (nextStatus === 'paused' || nextStatus === 'stopped' || nextStatus === 'revoked' || nextStatus === 'completed')
          ? nextStatus
          : ''
    if (haltedReason) {
      this.notifyHalted(instanceKey, haltedReason)
    }
    return saved
  }

  /** Updates persisted machine hold snapshot for ONE exact Worker instance (monotone `holdRevision`). */
  updateMachineHoldByKey(
    instanceKey: string,
    hold: PersistedMachineHold | null,
    holdRevision?: number,
  ): PersistedWorkerLease | undefined {
    const current = this.getByInstanceKey(instanceKey)
    if (!current) return undefined
    const effectiveRev = holdRevision ?? hold?.holdRevision ?? current.holdRevision
    if (
      effectiveRev !== undefined
      && current.holdRevision !== undefined
      && effectiveRev < current.holdRevision
    ) {
      return current
    }
    return this.save({
      ...current,
      activeHold: hold,
      ...(effectiveRev !== undefined ? { holdRevision: effectiveRev } : {}),
      // Invalidate cached catalog whenever hold changes
      catalogRevision: undefined,
      updatedAt: new Date().toISOString(),
    })
  }

  /** Persists T `get_context` authoritative `grant_snapshot` & `machine_readiness` separately from catalog cache. */
  updateGrantSnapshotByKey(
    instanceKey: string,
    grantSnapshot: Record<string, unknown> | null | undefined,
    machineReadiness?: string,
  ): PersistedWorkerLease | undefined {
    const current = this.getByInstanceKey(instanceKey)
    if (!current) return undefined
    return this.save({
      ...current,
      ...(grantSnapshot !== undefined ? { grantSnapshot } : {}),
      ...(machineReadiness !== undefined ? { machineReadiness } : {}),
      updatedAt: new Date().toISOString(),
    })
  }

  /** Backwards-compatible control-state updater for single-instance work orders. */
  updateControlState(woId: string, patch: LeaseControlPatch): PersistedWorkerLease | undefined {
    const current = this.get(woId)
    if (!current) return undefined
    return this.updateControlStateByKey(leaseKeyOf(current), patch)
  }

  markCompletedByKey(instanceKey: string): PersistedWorkerLease | undefined {
    return this.updateControlStateByKey(instanceKey, { status: 'completed' })
  }

  markCompleted(woId: string): PersistedWorkerLease | undefined {
    return this.updateControlState(woId, { status: 'completed' })
  }

  /** Persists and queries >4 GiB local file upload proposals scoped per Worker instance. */
  getLocalUploadProposals(instanceKey: string): Record<string, PersistedLocalUploadProposal> {
    return this.store.get(KV.ops.localUploadProposalsByInstance(instanceKey)) ?? {}
  }

  getLocalUploadProposal(instanceKey: string, proposalId: string): PersistedLocalUploadProposal | undefined {
    const clean = proposalId.trim()
    if (!clean) return undefined
    return this.getLocalUploadProposals(instanceKey)[clean]
  }

  findPendingLocalUploadProposal(
    instanceKey: string,
    woId: string,
    filePath: string,
    totalBytes: number,
    sha256: string,
  ): PersistedLocalUploadProposal | undefined {
    const wantSha = sha256.trim().toLowerCase()
    return Object.values(this.getLocalUploadProposals(instanceKey)).find(
      p => p.status === 'pending_approval'
        && p.woId === woId
        && p.filePath === filePath
        && p.totalBytes === totalBytes
        && p.sha256 === wantSha,
    )
  }

  saveLocalUploadProposal(instanceKey: string, proposal: PersistedLocalUploadProposal): void {
    const all = { ...this.getLocalUploadProposals(instanceKey), [proposal.proposalId]: proposal }
    this.store.set(KV.ops.localUploadProposalsByInstance(instanceKey), all)
  }

  /** Returns a scoped `OpsApiClient` bound exclusively to ONE exact Worker instance's `opsworker_...` token. */
  clientForInstance(instanceKey: string): OpsApiClient {
    const lease = this.getByInstanceKey(instanceKey)
    if (!lease || !lease.workerToken) {
      throw new OpsApiError(401, 'lease_not_found', `No active scoped opsworker lease found for instance ${instanceKey}`)
    }
    return this.masterClient().withToken(lease.workerToken)
  }

  /** Returns a scoped `OpsApiClient` bound exclusively to `ticketId`'s Worker instance token. */
  clientForTicket(ticketId: string): OpsApiClient {
    const lease = this.getByTicket(ticketId)
    if (!lease || !lease.workerToken) {
      throw new OpsApiError(401, 'lease_not_found', `No active scoped opsworker lease found for ticket ${ticketId}`)
    }
    return this.masterClient().withToken(lease.workerToken)
  }

  /** Backwards-compatible scoped `OpsApiClient` lookup by `woId`. */
  clientFor(woId: string): OpsApiClient {
    const lease = this.get(woId)
    if (!lease || !lease.workerToken) {
      throw new OpsApiError(401, 'lease_not_found', `No scoped opsworker lease found for ${woId}`)
    }
    return this.masterClient().withToken(lease.workerToken)
  }
}
