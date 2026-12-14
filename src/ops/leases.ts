/**
 * Manages durable per-work-order scoped `opsworker_...` leases in SQLite (`KV.ops`).
 * Ensures the master bot token is only used for dispatching/revoking leases, while all
 * per-order collaboration, F2 calls, and archiving execute under the order's scoped lease token.
 */
import type { Store } from '../app/store.ts'
import { KV, type PersistedWorkerLease } from '../kv.ts'
import { OpsApiError, type OpsApiClient } from './client.ts'

const RENEW_SKEW_MS = 10 * 60_000

function isExpiringSoon(expiresAt: string): boolean {
  if (!expiresAt) return false
  const ts = Date.parse(expiresAt)
  return Number.isFinite(ts) && ts - Date.now() <= RENEW_SKEW_MS
}

const NON_FALLBACK_RENEW_CODES = new Set([
  'admin_override_stop',
  'agent_must_reinvite',
  'agent_membership_revoked',
  'platform_bug_bot_forbidden',
  'newer_run_exists',
  'control_halted',
  'run_stopped_use_restart',
])

function parseDispatchLease(
  woId: string,
  ticketId: string,
  role: 'worker' | 'kb_summary',
  resp: Record<string, unknown>,
  fallbackRoundNo?: number,
): PersistedWorkerLease {
  const lease = (resp.lease && typeof resp.lease === 'object' ? resp.lease : resp) as Record<string, unknown>
  const run = (resp.run && typeof resp.run === 'object' ? resp.run : {}) as Record<string, unknown>
  const workerToken = String(resp.worker_token_once ?? resp.worker_token ?? lease.worker_token_once ?? lease.worker_token ?? '').trim()
  if (!workerToken) {
    throw new OpsApiError(502, 'missing_worker_token', `dispatch-worker for ${woId} returned no worker_token_once`)
  }
  const rawDiv = run.division_version ?? resp.division_version ?? lease.division_version ?? 1
  const divisionVersion = typeof rawDiv === 'number' && Number.isFinite(rawDiv) && rawDiv >= 1 ? Math.trunc(rawDiv) : 1
  const rawRound = run.round_no ?? resp.round_no ?? lease.round_no ?? fallbackRoundNo
  const roundNo = typeof rawRound === 'number' && Number.isFinite(rawRound) && rawRound >= 1 ? Math.trunc(rawRound) : undefined
  return {
    woId,
    ticketId,
    leaseId: String(lease.lease_id ?? resp.lease_id ?? '').trim(),
    workerActorId: String(lease.worker_actor_id ?? resp.worker_actor_id ?? '').trim(),
    workerSuffix: String(lease.worker_suffix ?? resp.worker_suffix ?? (role === 'kb_summary' ? 'KB1' : 'W1')).trim(),
    workerDisplayName: String(lease.worker_display_name ?? resp.worker_display_name ?? '').trim(),
    runId: String(run.run_id ?? lease.run_id ?? resp.run_id ?? '').trim(),
    ...(roundNo !== undefined ? { roundNo } : {}),
    workerToken,
    workerRole: role,
    divisionVersion,
    status: 'active',
    adminOverrideStopped: false,
    removedFromOrder: false,
    expiresAt: String(lease.expires_at ?? resp.expires_at ?? '').trim(),
    updatedAt: new Date().toISOString(),
  }
}

/** Manages per-work-order scoped `opsworker_...` leases, restart renewals, and `kb_summary` lease transitions. */
export class WorkerLeaseManager {
  constructor(
    private readonly store: Pick<Store, 'get' | 'set' | 'delete' | 'keys' | 'atomic'>,
    private readonly masterClient: () => OpsApiClient,
  ) {}

  get(woId: string): PersistedWorkerLease | undefined {
    return this.store.get(KV.ops.leaseByWo(woId))
  }

  ticketIdFor(woId: string): string | undefined {
    return this.store.get(KV.ops.ticketByWo(woId))
  }

  woIdFor(ticketId: string): string | undefined {
    return this.store.get(KV.ops.woByTicket(ticketId))
  }

  getByTicket(ticketId: string): PersistedWorkerLease | undefined {
    const woId = this.woIdFor(ticketId)
    return woId ? this.get(woId) : undefined
  }

  modeOf(ticketId: string): 'work' | 'kb_summary' {
    return this.store.get(KV.ops.modeByTicket(ticketId)) ?? 'work'
  }

  listAll(): PersistedWorkerLease[] {
    return this.store.keys(KV.ops.leaseByWo)
      .map(key => this.store.get(key))
      .filter((row): row is PersistedWorkerLease => row !== undefined)
  }

  listActive(): PersistedWorkerLease[] {
    return this.listAll().filter(row => row.status === 'active' || row.status === 'paused')
  }

  listStopped(): PersistedWorkerLease[] {
    return this.listAll().filter(row => row.status === 'stopped')
  }

  /**
   * Lists all non-`kb_summary` leases that are not currently active/paused and have not been removed from
   * the work order, so host reconciliation detects engineer restarts from `stopped`, `completed`, or `revoked`
   * (e.g. after offline convergence) states.
   */
  listRestartEligible(): PersistedWorkerLease[] {
    return this.listAll().filter(
      row => row.workerRole !== 'kb_summary'
        && !row.removedFromOrder
        && (row.status === 'stopped' || row.status === 'completed' || row.status === 'revoked'),
    )
  }

  bindTicket(woId: string, ticketId: string, mode: 'work' | 'kb_summary' = 'work'): void {
    this.store.atomic(() => {
      this.store.set(KV.ops.ticketByWo(woId), ticketId)
      this.store.set(KV.ops.woByTicket(ticketId), woId)
      this.store.set(KV.ops.modeByTicket(ticketId), mode)
    })
  }

  save(lease: PersistedWorkerLease): PersistedWorkerLease {
    this.store.atomic(() => {
      this.store.set(KV.ops.leaseByWo(lease.woId), lease)
      if (lease.ticketId) {
        this.store.set(KV.ops.ticketByWo(lease.woId), lease.ticketId)
        this.store.set(KV.ops.woByTicket(lease.ticketId), lease.woId)
        this.store.set(KV.ops.modeByTicket(lease.ticketId), lease.workerRole === 'kb_summary' ? 'kb_summary' : 'work')
      }
    })
    return lease
  }

  /**
   * Ensures an active single-work-order `opsworker_...` lease exists for `woId`.
   * Reuses an existing active non-expiring lease; otherwise dispatches a fresh lease from the master bot.
   */
  async ensureWorkLease(
    woId: string,
    ticketId: string,
    opts: { taskScope?: string; workerSuffix?: string; ttlMinutes?: number; targetRunId?: string; reuseExisting?: boolean; roundNo?: number } = {},
    signal?: AbortSignal,
  ): Promise<PersistedWorkerLease> {
    const existing = this.get(woId)
    if (
      existing
      && existing.workerRole === 'worker'
      && existing.status === 'active'
      && existing.workerToken
      && (!opts.targetRunId || existing.runId === opts.targetRunId)
      && !isExpiringSoon(existing.expiresAt)
    ) {
      if (existing.ticketId !== ticketId) this.save({ ...existing, ticketId, updatedAt: new Date().toISOString() })
      return this.get(woId)!
    }

    // If an active #W1 lease is merely nearing expiry (and not switching to a new targetRunId), renew it in-place rather than minting a duplicate #W2.
    if (existing && existing.workerRole === 'worker' && existing.status === 'active' && existing.leaseId && !opts.targetRunId) {
      try {
        const extended = await this.masterClient().renewWorker(woId, existing.leaseId, opts.ttlMinutes ?? 180, signal)
        const nextExpires = String(
          (extended.lease && typeof extended.lease === 'object' ? (extended.lease as Record<string, unknown>).expires_at : undefined)
          ?? extended.expires_at
          ?? existing.expiresAt,
        ).trim()
        return this.save({
          ...existing,
          ticketId,
          expiresAt: nextExpires,
          updatedAt: new Date().toISOString(),
        })
      } catch (error) {
        if (error instanceof OpsApiError && NON_FALLBACK_RENEW_CODES.has(error.code)) {
          this.recordLeaseGuardError(woId, error)
          throw error
        }
        // Fall through to in-place dispatch-worker renewal reusing the same suffix & runId.
      }
      const inPlace = await this.masterClient().dispatchWorker(
        woId,
        {
          workerRole: 'worker',
          workerSuffix: existing.workerSuffix || opts.workerSuffix || 'W1',
          taskScope: opts.taskScope ?? `Renewed DSH Worker #${existing.workerSuffix || 'W1'} for ${woId}`,
          ttlMinutes: opts.ttlMinutes ?? 180,
          reuseExisting: true,
          ...(existing.runId ? { targetRunId: existing.runId } : {}),
        },
        signal,
      )
      return this.save(parseDispatchLease(woId, ticketId, 'worker', inPlace, existing.roundNo))
    }

    const resp = await this.masterClient().dispatchWorker(
      woId,
      {
        workerRole: 'worker',
        workerSuffix: opts.workerSuffix ?? '',
        taskScope: opts.taskScope ?? `DSH Worker for ${woId}`,
        ttlMinutes: opts.ttlMinutes ?? 180,
        reuseExisting: opts.reuseExisting ?? Boolean(opts.workerSuffix || opts.targetRunId),
        ...(opts.targetRunId ? { targetRunId: opts.targetRunId } : {}),
      },
      signal,
    )
    return this.save(parseDispatchLease(woId, ticketId, 'worker', resp, opts.roundNo))
  }

  private recordLeaseGuardError(woId: string, error: OpsApiError): void {
    if (error.code === 'admin_override_stop') {
      this.updateControlState(woId, { status: 'stopped', adminOverrideStopped: true, workerToken: '' })
    } else if (error.code === 'agent_must_reinvite' || error.code === 'agent_membership_revoked') {
      this.updateControlState(woId, { status: 'revoked', removedFromOrder: true, workerToken: '' })
    }
  }

  /**
   * Renews an existing Worker's lease in-place when an engineer clicks Restart (`agent.worker_restart_requested`).
   * Strictly passes `reuse_existing: true`, `worker_suffix`, and `target_run_id` so the server renews `#W1`
   * on the engineer-created run without spawning `#W2`. Never bypasses `admin_override_stop`,
   * `agent_must_reinvite`, `platform_bug_bot_forbidden`, or `newer_run_exists` guards.
   */
  async renewForRestart(
    woId: string,
    ticketId: string,
    workerSuffix: string,
    targetRunId?: string,
    signalOrOpts?: AbortSignal | { taskScope?: string; roundNo?: number; signal?: AbortSignal },
    maybeSignal?: AbortSignal,
  ): Promise<PersistedWorkerLease> {
    const opts = signalOrOpts && typeof signalOrOpts === 'object' && !('aborted' in signalOrOpts)
      ? signalOrOpts
      : {}
    const signal = maybeSignal ?? (signalOrOpts && 'aborted' in signalOrOpts ? signalOrOpts : opts.signal)
    const suffix = workerSuffix.trim() || this.get(woId)?.workerSuffix || 'W1'
    try {
      const resp = await this.masterClient().dispatchWorker(
        woId,
        {
          workerRole: 'worker',
          workerSuffix: suffix,
          taskScope: (opts.taskScope ?? `Restarted DSH Worker #${suffix} for ${woId}`).slice(0, 400),
          ttlMinutes: 180,
          reuseExisting: true,
          ...(targetRunId ? { targetRunId } : {}),
        },
        signal,
      )
      return this.save(parseDispatchLease(woId, ticketId, 'worker', resp, opts.roundNo))
    } catch (error) {
      if (error instanceof OpsApiError) {
        this.recordLeaseGuardError(woId, error)
        if (error.status === 403 || NON_FALLBACK_RENEW_CODES.has(error.code)) {
          throw error
        }
        // Only degrade when talking to an ancient pre-patch server that rejects target_run_id (400/422 or legacy 409 lease_not_active).
        if (error.status === 400 || error.status === 422 || (error.status === 409 && error.code === 'lease_not_active')) {
          const fallback = await this.masterClient().dispatchWorker(
            woId,
            {
              workerRole: 'worker',
              taskScope: (opts.taskScope ?? `Successor DSH Worker for ${woId}`).slice(0, 400),
              ttlMinutes: 180,
              reuseExisting: false,
            },
            signal,
          )
          return this.save(parseDispatchLease(woId, ticketId, 'worker', fallback, opts.roundNo))
        }
      }
      throw error
    }
  }

  /**
   * Dispatches a 30-minute read-only `kb_summary` lease (`reuseExisting=true`), reusing the existing
   * `#W1` identity if this order had a Worker or auto-allocating `#KB1` for pure-human orders.
   */
  async ensureKbSummaryLease(woId: string, ticketId: string, signal?: AbortSignal): Promise<PersistedWorkerLease> {
    const existing = this.get(woId)
    if (
      existing
      && existing.workerRole === 'kb_summary'
      && existing.status === 'active'
      && existing.workerToken
      && !isExpiringSoon(existing.expiresAt)
    ) {
      if (existing.ticketId !== ticketId) this.save({ ...existing, ticketId, updatedAt: new Date().toISOString() })
      return this.get(woId)!
    }
    const resp = await this.masterClient().dispatchWorker(
      woId,
      {
        workerRole: 'kb_summary',
        taskScope: `Mandatory closure knowledge summary & context archive for ${woId}`,
        ttlMinutes: 30,
        reuseExisting: true,
      },
      signal,
    )
    return this.save(parseDispatchLease(woId, ticketId, 'kb_summary', resp))
  }

  updateControlState(
    woId: string,
    patch: Partial<Pick<PersistedWorkerLease, 'status' | 'divisionVersion' | 'runId' | 'roundNo' | 'adminOverrideStopped' | 'removedFromOrder' | 'workerToken' | 'expiresAt'>>,
  ): PersistedWorkerLease | undefined {
    const current = this.get(woId)
    if (!current) return undefined
    return this.save({
      ...current,
      ...patch,
      updatedAt: new Date().toISOString(),
    })
  }

  markCompleted(woId: string): PersistedWorkerLease | undefined {
    return this.updateControlState(woId, { status: 'completed' })
  }

  /** Returns a scoped `OpsApiClient` bound exclusively to `woId`'s `opsworker_...` lease token. */
  clientFor(woId: string): OpsApiClient {
    const lease = this.get(woId)
    if (!lease || !lease.workerToken) {
      throw new OpsApiError(401, 'lease_not_found', `No scoped opsworker lease found for ${woId}`)
    }
    return this.masterClient().withToken(lease.workerToken)
  }
}
