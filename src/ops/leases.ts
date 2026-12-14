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

function parseDispatchLease(
  woId: string,
  ticketId: string,
  role: 'worker' | 'kb_summary',
  resp: Record<string, unknown>,
): PersistedWorkerLease {
  const lease = (resp.lease && typeof resp.lease === 'object' ? resp.lease : resp) as Record<string, unknown>
  const run = (resp.run && typeof resp.run === 'object' ? resp.run : {}) as Record<string, unknown>
  const workerToken = String(resp.worker_token_once ?? resp.worker_token ?? lease.worker_token_once ?? lease.worker_token ?? '').trim()
  if (!workerToken) {
    throw new OpsApiError(502, 'missing_worker_token', `dispatch-worker for ${woId} returned no worker_token_once`)
  }
  const rawDiv = run.division_version ?? resp.division_version ?? lease.division_version ?? 1
  const divisionVersion = typeof rawDiv === 'number' && Number.isFinite(rawDiv) && rawDiv >= 1 ? Math.trunc(rawDiv) : 1
  return {
    woId,
    ticketId,
    leaseId: String(lease.lease_id ?? resp.lease_id ?? '').trim(),
    workerActorId: String(lease.worker_actor_id ?? resp.worker_actor_id ?? '').trim(),
    workerSuffix: String(lease.worker_suffix ?? resp.worker_suffix ?? (role === 'kb_summary' ? 'KB1' : 'W1')).trim(),
    workerDisplayName: String(lease.worker_display_name ?? resp.worker_display_name ?? '').trim(),
    runId: String(run.run_id ?? lease.run_id ?? resp.run_id ?? '').trim(),
    workerToken,
    workerRole: role,
    divisionVersion,
    status: 'active',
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
    opts: { taskScope?: string; workerSuffix?: string; ttlMinutes?: number } = {},
    signal?: AbortSignal,
  ): Promise<PersistedWorkerLease> {
    const existing = this.get(woId)
    if (
      existing
      && existing.workerRole === 'worker'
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
        workerRole: 'worker',
        workerSuffix: opts.workerSuffix ?? '',
        taskScope: opts.taskScope ?? `DSH Worker for ${woId}`,
        ttlMinutes: opts.ttlMinutes ?? 180,
        reuseExisting: false,
      },
      signal,
    )
    return this.save(parseDispatchLease(woId, ticketId, 'worker', resp))
  }

  /**
   * Renews a stopped Worker's lease when an engineer clicks Restart in the workbench (`agent.worker_restart_requested`).
   * Uses `reuseExisting=true` + `targetRunId` when Role M's compatibility patch is active, and gracefully degrades
   * to minting a fresh successor lease (`reuseExisting=false`) against unpatched `ops-api` v3.1.0.
   */
  async renewForRestart(
    woId: string,
    ticketId: string,
    workerSuffix: string,
    targetRunId?: string,
    signal?: AbortSignal,
  ): Promise<PersistedWorkerLease> {
    try {
      const resp = await this.masterClient().dispatchWorker(
        woId,
        {
          workerRole: 'worker',
          workerSuffix,
          taskScope: `Restarted DSH Worker #${workerSuffix || 'W1'} for ${woId}`,
          ttlMinutes: 180,
          reuseExisting: true,
          ...(targetRunId ? { targetRunId } : {}),
        },
        signal,
      )
      return this.save(parseDispatchLease(woId, ticketId, 'worker', resp))
    } catch (error) {
      const status = error instanceof OpsApiError ? error.status : 0
      if (status !== 400 && status !== 409 && status !== 422) throw error
      // Graceful degraded fallback when Role M's 25-line patch is not yet deployed.
      const fallback = await this.masterClient().dispatchWorker(
        woId,
        {
          workerRole: 'worker',
          taskScope: `Successor DSH Worker for ${woId}`,
          ttlMinutes: 180,
          reuseExisting: false,
        },
        signal,
      )
      return this.save(parseDispatchLease(woId, ticketId, 'worker', fallback))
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
    patch: Partial<Pick<PersistedWorkerLease, 'status' | 'divisionVersion' | 'runId'>>,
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
