/**
 * L-161 regression tests for persistent Worker pool synchronization (`WorkerPoolManager`) & dispatch rollback:
 * 1. Incremental `memory_summary` deduplication by content hash: sends on first sync or after content change,
 *    omits unchanged summaries on routine 45s heartbeats, and never caches hashes when sync fails.
 * 2. Per-sync `memory_summary` byte budget keeps 40+ full-memory Workers far below T's 128 KiB limit and
 *    trickle-syncs all summaries cleanly across multiple passes without hitting HTTP 413.
 * 3. HTTP 413 automatic degradation fallback: immediately retries ONCE with ALL `memory_summary` stripped so
 *    status snapshots never stall, logs a warning, and does NOT falsely mark stripped summaries as synced.
 * 4. Real-time `work_order_turn_running` passthrough in `WorkerPoolSyncItem` (`true` only when bound + active turn,
 *    explicitly `false` for standby bound, roaming, idle, and offline Workers).
 * 5. Item 3 hardening: dispatch-failure rollback (`releaseReason: 'idle'`) does not inflate `totalOrdersServed`,
 *    does not pollute `recentWorkOrderIds`, skips `extractOrderReflection`, immediately syncs pool state, and
 *    stale late `releaseFromWorkOrder` never clobbers a Worker reassigned to another work order.
 */
import { mkdtempSync, rmSync } from 'node:fs'
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { Store } from '../src/app/store.ts'
import { Engine, type Policy, type SourceScope } from '../src/core/index.ts'
import { OpsApiClient, OpsApiError, type WorkerPoolSyncPayload } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager } from '../src/ops/leases.ts'
import { WorkerPoolManager, type WorkerPoolLeaseSummary } from '../src/ops/worker-pool.ts'
import { OpsWorkOrderController, type OpsSourceConfig } from '../src/sources/ops.ts'

function sendJson(res: ServerResponse, status: number, payload: unknown): void {
  res.statusCode = status
  res.setHeader('Content-Type', 'application/json; charset=utf-8')
  res.end(JSON.stringify(payload))
}

function seedProfile(
  pool: WorkerPoolManager,
  poolWorkerId: string,
  overrides: Partial<{
    poolState: 'idle' | 'busy' | 'roaming'
    currentWorkOrderId: string
    currentInstanceKey: string
    customName: string
    displayName: string
    totalOrdersServed: number
  }> = {},
) {
  const numMatch = /^wpool_(\d+)$/.exec(poolWorkerId)
  const defaultCode = numMatch ? `Worker #${numMatch[1]}` : `Worker (${poolWorkerId})`
  return pool.saveProfile({
    poolWorkerId,
    defaultCode,
    ...(overrides.customName ? { customName: overrides.customName } : {}),
    displayName: overrides.customName || overrides.displayName || defaultCode,
    poolState: overrides.poolState ?? 'idle',
    ...(overrides.currentWorkOrderId ? { currentWorkOrderId: overrides.currentWorkOrderId } : {}),
    ...(overrides.currentInstanceKey ? { currentInstanceKey: overrides.currentInstanceKey } : {}),
    totalOrdersServed: overrides.totalOrdersServed ?? 0,
    totalRoamsCompleted: 0,
    createdAt: '2027-01-01T00:00:00.000Z',
    updatedAt: '2027-01-02T00:00:00.000Z',
  })
}

describe('L-161 persistent Worker pool sync & turnRunning hardening', () => {
  const cleanups: Array<() => void | Promise<void>> = []

  function createTempState(): { dir: string; store: Store } {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-ops-l161-'))
    const store = new Store(join(dir, 'state.sqlite'))
    cleanups.push(() => {
      try { store.close() } catch { /* ignore */ }
      rmSync(dir, { recursive: true, force: true })
    })
    return { dir, store }
  }

  afterEach(async () => {
    for (const fn of cleanups.splice(0).reverse()) {
      await fn()
    }
  })

  it('deduplicates unchanged memory_summary across syncs, re-sends on content change, and never caches hashes on failed sync', async () => {
    const { dir, store } = createTempState()

    const payloads: WorkerPoolSyncPayload[] = []
    let failNextWith500 = false
    const mockClient = {
      syncWorkerPool: vi.fn(async (payload: WorkerPoolSyncPayload) => {
        payloads.push(payload)
        if (failNextWith500) {
          failNextWith500 = false
          throw new OpsApiError(500, 'internal_error', 'transient 500')
        }
        return {
          ok: true,
          profiles: payload.workers.map(w => ({
            profile_id: w.pool_worker_id,
            default_code: w.default_code,
            pool_state: w.status === 'offline' ? 'idle' : w.status,
            current_work_order_id: w.current_work_order_id,
          })),
        }
      }),
    } as unknown as OpsApiClient

    const pool = new WorkerPoolManager({
      store,
      stateDir: dir,
      hostId: () => 'd-host-l161',
      masterClient: () => mockClient,
    })

    seedProfile(pool, 'wpool_01', { poolState: 'idle' })
    seedProfile(pool, 'wpool_02', { poolState: 'idle' })
    pool.appendOrderReflection('wpool_01', {
      workOrderId: 'WO-101',
      releaseReason: 'archived',
      reflection: '确认光源控制器串口波特率误设导致频闪。',
    })
    pool.appendOrderReflection('wpool_02', {
      workOrderId: 'WO-102',
      releaseReason: 'archived',
      reflection: '巨型帧 MTU 未开启造成千兆网口丢包。',
    })

    // 1. Failed first sync (500) must NOT mark summaries as synced
    failNextWith500 = true
    const failedSync = await pool.syncWithServer()
    expect(failedSync.synced).toBe(false)
    expect(payloads[0]!.workers.find(w => w.pool_worker_id === 'wpool_01')?.memory_summary).toContain('波特率')
    expect(payloads[0]!.workers.find(w => w.pool_worker_id === 'wpool_02')?.memory_summary).toContain('巨型帧')

    // 2. First successful sync sends both summaries
    const sync1 = await pool.syncWithServer()
    expect(sync1.synced).toBe(true)
    expect(payloads[1]!.workers.find(w => w.pool_worker_id === 'wpool_01')?.memory_summary).toContain('波特率')
    expect(payloads[1]!.workers.find(w => w.pool_worker_id === 'wpool_02')?.memory_summary).toContain('巨型帧')

    // 3. Routine 45s sync with unchanged memory omits memory_summary for both Workers
    const sync2 = await pool.syncWithServer()
    expect(sync2.synced).toBe(true)
    expect(payloads[2]!.workers.find(w => w.pool_worker_id === 'wpool_01')?.memory_summary).toBeUndefined()
    expect(payloads[2]!.workers.find(w => w.pool_worker_id === 'wpool_02')?.memory_summary).toBeUndefined()

    // 4. Updating ONLY wpool_02 memory.md sends ONLY wpool_02 on the next sync
    pool.appendRoamReflection('wpool_02', {
      roamId: 'roam_l161_01',
      topicTitle: '相机掉线复盘',
      summary: '建议同步核查网卡节能 EEE 选项与网线屏蔽接地。',
    })
    const sync3 = await pool.syncWithServer()
    expect(sync3.synced).toBe(true)
    expect(payloads[3]!.workers.find(w => w.pool_worker_id === 'wpool_01')?.memory_summary).toBeUndefined()
    expect(payloads[3]!.workers.find(w => w.pool_worker_id === 'wpool_02')?.memory_summary).toContain('网卡节能 EEE')

    // 5. Next routine sync deduplicates wpool_02 again
    const sync4 = await pool.syncWithServer()
    expect(sync4.synced).toBe(true)
    expect(payloads[4]!.workers.every(w => w.memory_summary === undefined)).toBe(true)
  })

  it('bounds per-sync memory_summary bytes so 40 full-memory Workers never exceed 128 KiB and converge across passes', async () => {
    const { dir, store } = createTempState()

    const payloadByteSizes: number[] = []
    const syncedSummaryIds = new Set<string>()
    const mockClient = {
      syncWorkerPool: vi.fn(async (payload: WorkerPoolSyncPayload) => {
        const bytes = Buffer.byteLength(JSON.stringify(payload), 'utf8')
        payloadByteSizes.push(bytes)
        for (const w of payload.workers) {
          if (w.memory_summary) syncedSummaryIds.add(w.pool_worker_id)
        }
        return { ok: true, profiles: [] }
      }),
    } as unknown as OpsApiClient

    const pool = new WorkerPoolManager({
      store,
      stateDir: dir,
      hostId: () => 'd-host-40w',
      masterClient: () => mockClient,
    })

    // Seed 40 Workers, each with ~1450 Chinese characters (~4.3 KB UTF-8 each -> ~172 KB total if sent at once!)
    for (let i = 1; i <= 40; i++) {
      const pid = `wpool_${String(i).padStart(2, '0')}`
      seedProfile(pool, pid, { poolState: 'idle' })
      pool.appendOrderReflection(pid, {
        workOrderId: `WO-20270102-${String(i).padStart(3, '0')}`,
        releaseReason: 'archived',
        reflection: `工单 ${i} 复盘记录：${'视觉定位标定与相机取图超时排查经验总结，核对触发防抖与网口巨型帧配置。'.repeat(35)}`,
      })
    }

    // Run sync rounds until all 40 Workers have synced their summaries (each request stays well under 128 KiB)
    for (let round = 0; round < 6; round++) {
      const res = await pool.syncWithServer()
      expect(res.synced).toBe(true)
    }
    expect(syncedSummaryIds.size).toBe(40)
    for (const bytes of payloadByteSizes) {
      expect(bytes).toBeLessThan(90 * 1024)
    }

    // Subsequent routine 45s heartbeat sends ZERO memory_summary and stays tiny (< 20 KiB for 40 Workers)
    const beforeSteady = payloadByteSizes.length
    const steady = await pool.syncWithServer()
    expect(steady.synced).toBe(true)
    expect(payloadByteSizes[beforeSteady]!).toBeLessThan(20 * 1024)
  })

  it('automatically strips all memory_summary and retries once on HTTP 413 without falsely caching stripped hashes', async () => {
    const { dir, store } = createTempState()

    const payloads: WorkerPoolSyncPayload[] = []
    const warnings: string[] = []
    let rejectSummariesWith413 = true

    const mockClient = {
      syncWorkerPool: vi.fn(async (payload: WorkerPoolSyncPayload) => {
        payloads.push(payload)
        if (rejectSummariesWith413 && payload.workers.some(w => Boolean(w.memory_summary))) {
          throw new OpsApiError(413, 'payload_too_large', 'request entity too large (128 KiB)')
        }
        return {
          ok: true,
          profiles: payload.workers.map(w => ({
            profile_id: w.pool_worker_id,
            default_code: w.default_code,
            custom_name: w.pool_worker_id === 'wpool_37' ? '鹿角蕨' : '',
            display_name: w.pool_worker_id === 'wpool_37' ? '鹿角蕨' : w.default_code,
            pool_state: 'idle',
            current_work_order_id: '',
          })),
        }
      }),
    } as unknown as OpsApiClient

    const pool = new WorkerPoolManager({
      store,
      stateDir: dir,
      hostId: () => 'd-host-413',
      masterClient: () => mockClient,
      logger: {
        warn: (msg, ...args) => warnings.push(`${msg} ${args.map(String).join(' ')}`),
      },
    })

    seedProfile(pool, 'wpool_37', { poolState: 'idle' })
    pool.appendOrderReflection('wpool_37', {
      workOrderId: 'WO-3701',
      releaseReason: 'archived',
      reflection: '确认编码器脉冲丢步导致切刀位置漂移。',
    })

    // 1. First sync hits 413 -> immediately retries once with memory_summary stripped -> succeeds!
    const res1 = await pool.syncWithServer()
    expect(res1.synced).toBe(true)
    expect(payloads).toHaveLength(2)
    expect(payloads[0]!.workers[0]!.memory_summary).toContain('编码器脉冲')
    expect(payloads[1]!.workers[0]!.memory_summary).toBeUndefined()
    expect(payloads[1]!.workers[0]!.status).toBe('idle')
    expect(payloads[1]!.workers[0]!.work_order_turn_running).toBe(false)
    expect(warnings.some(w => w.includes('HTTP 413'))).toBe(true)
    expect(pool.getProfile('wpool_37')?.customName).toBe('鹿角蕨')

    // 2. Stripped summaries were NOT falsely cached; once server accepts again, summary syncs!
    rejectSummariesWith413 = false
    const res2 = await pool.syncWithServer()
    expect(res2.synced).toBe(true)
    expect(payloads).toHaveLength(3)
    expect(payloads[2]!.workers[0]!.memory_summary).toContain('编码器脉冲')

    // 3. Subsequent sync deduplicates cleanly now that summary actually succeeded
    const res3 = await pool.syncWithServer()
    expect(res3.synced).toBe(true)
    expect(payloads).toHaveLength(4)
    expect(payloads[3]!.workers[0]!.memory_summary).toBeUndefined()

    // 4. Shutdown markOffline omits memory_summary and reports work_order_turn_running=false
    const resOff = await pool.syncWithServer(undefined, { markOffline: true })
    expect(resOff.synced).toBe(true)
    expect(payloads[4]!.workers[0]).toMatchObject({
      pool_worker_id: 'wpool_37',
      status: 'offline',
      connected: false,
      work_order_connected: false,
      work_order_turn_running: false,
    })
    expect(payloads[4]!.workers[0]!.memory_summary).toBeUndefined()
  })

  it('passes real-time work_order_turn_running accurately across active turn, standby bound, roaming, idle, and offline states', async () => {
    const { dir, store } = createTempState()

    const payloads: WorkerPoolSyncPayload[] = []
    const mockClient = {
      syncWorkerPool: vi.fn(async (payload: WorkerPoolSyncPayload) => {
        payloads.push(payload)
        return { ok: true, profiles: [] }
      }),
    } as unknown as OpsApiClient

    let leases: WorkerPoolLeaseSummary[] = [
      {
        woId: 'WO-ACTIVE-1',
        instanceKey: 'inst_active_1',
        runId: 'run_active_1',
        workerActorId: 'worker:WO-ACTIVE-1:W1',
        poolWorkerId: 'wpool_01',
        status: 'active',
        workerRole: 'worker',
        activeTaskState: 'claimed',
        turnRunning: true,
        workOrderConnected: true,
        updatedAt: '2027-01-02T10:00:00.000Z',
      },
      {
        woId: 'WO-STANDBY-2',
        instanceKey: 'inst_standby_2',
        runId: 'run_standby_2',
        workerActorId: 'worker:WO-STANDBY-2:W1',
        poolWorkerId: 'wpool_02',
        status: 'active',
        workerRole: 'worker',
        activeTaskState: 'idle',
        turnRunning: false,
        workOrderConnected: true,
        updatedAt: '2027-01-02T10:00:00.000Z',
      },
      {
        woId: 'WO-ROAM-STANDBY-3',
        instanceKey: 'inst_roam_3',
        runId: 'run_roam_3',
        workerActorId: 'worker:WO-ROAM-STANDBY-3:W1',
        poolWorkerId: 'wpool_03',
        status: 'active',
        workerRole: 'worker',
        activeTaskState: 'idle',
        turnRunning: false,
        workOrderConnected: true,
        updatedAt: '2027-01-02T10:00:00.000Z',
      },
    ]

    const pool = new WorkerPoolManager({
      store,
      stateDir: dir,
      hostId: () => 'd-host-turn',
      masterClient: () => mockClient,
      listActiveWorkLeases: () => leases,
      listAllWorkLeases: () => leases,
    })

    seedProfile(pool, 'wpool_01', { poolState: 'busy', currentWorkOrderId: 'WO-ACTIVE-1', currentInstanceKey: 'inst_active_1' })
    seedProfile(pool, 'wpool_02', { poolState: 'busy', currentWorkOrderId: 'WO-STANDBY-2', currentInstanceKey: 'inst_standby_2' })
    seedProfile(pool, 'wpool_03', { poolState: 'busy', currentWorkOrderId: 'WO-ROAM-STANDBY-3', currentInstanceKey: 'inst_roam_3' })
    seedProfile(pool, 'wpool_37', { poolState: 'idle' })

    const roamClaim = pool.tryStartRoaming('wpool_03', 'roam_l161_turn')
    expect(roamClaim.ok).toBe(true)

    // Sync #1: wpool_01 turnRunning=true, wpool_02 standby=false, wpool_03 roaming standby=false, wpool_37 idle=false
    await pool.syncWithServer()
    const w1 = payloads[0]!.workers.find(w => w.pool_worker_id === 'wpool_01')!
    const w2 = payloads[0]!.workers.find(w => w.pool_worker_id === 'wpool_02')!
    const w3 = payloads[0]!.workers.find(w => w.pool_worker_id === 'wpool_03')!
    const w37 = payloads[0]!.workers.find(w => w.pool_worker_id === 'wpool_37')!

    expect(w1).toMatchObject({ status: 'busy', current_work_order_id: 'WO-ACTIVE-1', work_order_turn_running: true })
    expect(w2).toMatchObject({ status: 'busy', current_work_order_id: 'WO-STANDBY-2', work_order_turn_running: false })
    expect(w3).toMatchObject({ status: 'roaming', current_work_order_id: 'WO-ROAM-STANDBY-3', work_order_turn_running: false })
    expect(w37).toMatchObject({ status: 'idle', current_work_order_id: '', work_order_turn_running: false })

    // Sync #2: wpool_01 finishes its turn -> transitions to work_order_turn_running=false immediately
    leases = leases.map(l => (l.poolWorkerId === 'wpool_01' ? { ...l, activeTaskState: 'idle', turnRunning: false } : l))
    await pool.syncWithServer()
    expect(payloads[1]!.workers.find(w => w.pool_worker_id === 'wpool_01')).toMatchObject({
      status: 'busy',
      current_work_order_id: 'WO-ACTIVE-1',
      work_order_turn_running: false,
    })

    // Sync #3: markOffline forces work_order_turn_running=false even if a lease previously had turnRunning=true
    leases = leases.map(l => (l.poolWorkerId === 'wpool_01' ? { ...l, turnRunning: true } : l))
    await pool.syncWithServer(undefined, { markOffline: true })
    expect(payloads[2]!.workers.find(w => w.pool_worker_id === 'wpool_01')).toMatchObject({
      status: 'offline',
      current_work_order_id: '',
      work_order_turn_running: false,
    })
  })

  it('guards releaseFromWorkOrder against stale reassignment clobber and cleanly rolls back & syncs on failed dispatch', async () => {
    const { dir, store } = createTempState()

    const extractSpy = vi.fn(async () => 'should not be called for idle rollback')
    const releaseCalls: Array<Record<string, unknown>> = []
    const syncCalls: Array<Record<string, unknown>> = []

    const server = createServer((req: IncomingMessage, res: ServerResponse) => {
      const chunks: Buffer[] = []
      req.on('data', c => chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c)))
      req.on('end', () => {
        const raw = Buffer.concat(chunks).toString('utf8')
        const body = raw ? JSON.parse(raw) as Record<string, unknown> : {}
        const u = new URL(req.url ?? '/', 'http://127.0.0.1')

        if (u.pathname.endsWith('/org/worker-pool/acquire')) {
          return sendJson(res, 200, {
            ok: true,
            reused: true,
            profile: {
              profile_id: 'wpool_37',
              default_code: 'Worker #37',
              custom_name: '鹿角蕨',
              display_name: '鹿角蕨',
              pool_state: 'busy',
              current_work_order_id: String(body.work_order_id ?? ''),
              total_orders_served: 3,
            },
          })
        }
        if (u.pathname.endsWith('/org/worker-pool/release')) {
          releaseCalls.push(body)
          return sendJson(res, 200, { ok: true, profile_id: 'wpool_37', pool_state: 'idle', total_orders_served: 3 })
        }
        if (u.pathname.endsWith('/org/worker-pool/sync')) {
          syncCalls.push(body)
          return sendJson(res, 200, {
            ok: true,
            profiles: [{
              profile_id: 'wpool_37',
              default_code: 'Worker #37',
              custom_name: '鹿角蕨',
              display_name: '鹿角蕨',
              pool_state: 'idle',
              current_work_order_id: '',
              total_orders_served: 3,
            }],
          })
        }
        if (u.pathname.includes('/dispatch-worker')) {
          return sendJson(res, 409, { code: 'shift_already_claimed', message: 'shift order rejected' })
        }
        return sendJson(res, 200, { ok: true })
      })
    })
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()))
    cleanups.push(() => new Promise<void>(resolve => server.close(() => resolve())))
    const addr = server.address() as { port: number }
    const baseUrl = `http://127.0.0.1:${addr.port}/personal-assistant/center/v1`

    const client = new OpsApiClient({
      baseUrl,
      token: 'ctl_l161_test_token',
      envScope: 'demo',
      analysisHost: 'd-host-rollback',
      timeoutMs: 5000,
    })
    const leases = new WorkerLeaseManager(store, () => client)
    const archiver = new ContextArchiver(
      { agents: { get: () => undefined }, sessionController: { inspect: async () => ({ events: [] }) } } as never,
      leases,
    )
    const workerPool = new WorkerPoolManager({
      store,
      stateDir: dir,
      hostId: () => 'd-host-rollback',
      masterClient: () => client,
      listActiveWorkLeases: () => leases.listActive('demo').map(l => ({
        woId: l.woId,
        instanceKey: l.instanceKey,
        runId: l.runId,
        workerActorId: l.workerActorId,
        poolWorkerId: l.poolWorkerId,
        status: l.status,
        workerRole: l.workerRole,
        activeTaskState: l.activeTaskState ?? 'idle',
        turnRunning: false,
        workOrderConnected: false,
        updatedAt: l.updatedAt,
      })),
      extractOrderReflection: extractSpy,
    })
    workerPool.saveProfile({
      poolWorkerId: 'wpool_37',
      defaultCode: 'Worker #37',
      customName: '鹿角蕨',
      displayName: '鹿角蕨',
      poolState: 'idle',
      totalOrdersServed: 3,
      totalRoamsCompleted: 1,
      createdAt: '2027-01-01T00:00:00.000Z',
      updatedAt: '2027-01-02T00:00:00.000Z',
    })

    const policy: Policy = {
      version: 'v1',
      paused: false,
      evalTimeoutMs: 60_000,
      gate: () => ({ admissible: false, reason: 'direct_only' }),
      revalidate: () => false,
      admitsInferred: () => false,
    }
    const scope: SourceScope = { scope: () => ({ listened: true, observed: true }) }
    const engine = new Engine({
      repo: store,
      scope,
      policy: () => policy,
      assessor: { request: () => {}, release: () => {} },
      executor: { start: () => {}, deliver: () => {}, stop: () => {} },
      outbox: { send: () => ({ id: 'm1', status: 'queued', reused: false }), withdraw: () => {}, status: () => undefined },
      prepareTicket: (ticket, outcome) => ({
        ...ticket,
        execution: {
          name: outcome.name ?? ticket.id,
          directory: join(dir, 'work', outcome.name ?? ticket.id),
          assignment: '',
        },
      }),
    })
    const cfg: OpsSourceConfig = {
      baseUrl,
      botToken: 'ctl_l161_test_token',
      envScope: 'demo',
      analysisHost: 'd-host-rollback',
      autoClaimPool: false,
      pollSeconds: 15,
      controlPollSeconds: 5,
      cleanupWorkspaceOnClose: true,
      notifyArchiveDm: false,
      archiveNotifyRecipient: '',
    }
    const controller = new OpsWorkOrderController({
      store,
      engine,
      leases,
      archiver,
      workerPool,
      stateDir: dir,
      masterClient: () => client,
      config: () => cfg,
      isTurnRunning: () => false,
      haltWorkerTurn: async () => {},
      killResidualJobs: async () => {},
      archiveWorkerSession: async () => 'archived',
    })

    // 1. Failed SHIFT-* dispatch rolls back via releaseFromWorkOrder(idle) AND immediately syncs idle to server!
    await expect(
      controller.ensureDispatchedWorkOrder('SHIFT-20270102-13662CB6', '隐藏班次巡检', 'init'),
    ).rejects.toThrow()

    expect(extractSpy).not.toHaveBeenCalled()
    expect(releaseCalls).toHaveLength(1)
    expect(releaseCalls[0]).toMatchObject({
      pool_worker_id: 'wpool_37',
      work_order_id: 'SHIFT-20270102-13662CB6',
      release_reason: 'idle',
    })
    expect(syncCalls).toHaveLength(1)
    const syncedW37 = (syncCalls[0]!.workers as Array<Record<string, unknown>>).find(w => w.pool_worker_id === 'wpool_37')!
    expect(syncedW37).toMatchObject({
      pool_worker_id: 'wpool_37',
      status: 'idle',
      current_work_order_id: '',
      work_order_turn_running: false,
    })
    const afterRollback = workerPool.getProfile('wpool_37')!
    expect(afterRollback.poolState).toBe('idle')
    expect(afterRollback.currentWorkOrderId).toBeUndefined()
    expect(afterRollback.totalOrdersServed).toBe(3)
    expect(afterRollback.recentWorkOrderIds ?? []).not.toContain('SHIFT-20270102-13662CB6')

    // 2. Late releaseFromWorkOrder for an OLD work order must NEVER clobber a newer active work order binding
    workerPool.bindWorkOrder({
      poolWorkerId: 'wpool_37',
      workOrderId: 'WO-NEW-ACTIVE',
      instanceKey: 'inst_new_active',
    })
    const beforeReleaseCount = releaseCalls.length
    const guarded = await workerPool.releaseFromWorkOrder({
      poolWorkerId: 'wpool_37',
      workOrderId: 'WO-OLD-STALE',
      releaseReason: 'archived',
    })
    expect(guarded?.poolState).toBe('busy')
    expect(guarded?.currentWorkOrderId).toBe('WO-NEW-ACTIVE')
    expect(releaseCalls).toHaveLength(beforeReleaseCount)
  })

  it('queues follow-up idle sync and never restores stale busy when a work order is released while syncWithServer is in flight (QA defect 1)', async () => {
    const { dir, store } = createTempState()

    const payloads: WorkerPoolSyncPayload[] = []
    let releaseFirstSync!: () => void
    const firstSyncGate = new Promise<void>(resolve => {
      releaseFirstSync = resolve
    })
    let firstSyncArrived!: () => void
    const firstSyncArrivedPromise = new Promise<void>(resolve => {
      firstSyncArrived = resolve
    })

    let leases: WorkerPoolLeaseSummary[] = [
      {
        woId: 'WO-INFLIGHT-A',
        instanceKey: 'inst_inflight_a',
        runId: 'run_inflight_a',
        workerActorId: 'worker:WO-INFLIGHT-A:W1',
        poolWorkerId: 'wpool_37',
        status: 'active',
        workerRole: 'worker',
        activeTaskState: 'claimed',
        turnRunning: true,
        workOrderConnected: true,
        updatedAt: '2027-01-02T10:00:00.000Z',
      },
    ]

    const releaseSpy = vi.fn(async () => ({
      ok: true,
      profile_id: 'wpool_37',
      pool_state: 'idle',
      total_orders_served: 4,
    }))
    const syncSpy = vi.fn(async (payload: WorkerPoolSyncPayload) => {
      const idx = payloads.length
      payloads.push(payload)
      if (idx === 0) {
        firstSyncArrived()
        await firstSyncGate
        // Server echoes back the stale busy(WO-INFLIGHT-A) snapshot from call #1
        return {
          ok: true,
          profiles: [{
            profile_id: 'wpool_37',
            default_code: 'Worker #37',
            custom_name: '鹿角蕨',
            display_name: '鹿角蕨',
            pool_state: 'busy',
            current_work_order_id: 'WO-INFLIGHT-A',
            total_orders_served: 3,
          }],
        }
      }
      // Follow-up sync #2 echoes back the fresh idle snapshot
      const w37 = payload.workers.find(w => w.pool_worker_id === 'wpool_37')!
      return {
        ok: true,
        profiles: [{
          profile_id: 'wpool_37',
          default_code: 'Worker #37',
          custom_name: '鹿角蕨',
          display_name: '鹿角蕨',
          pool_state: w37.status === 'busy' ? 'busy' : 'idle',
          current_work_order_id: w37.current_work_order_id,
          total_orders_served: 4,
        }],
      }
    })

    const mockClient = {
      syncWorkerPool: syncSpy,
      releaseWorkerPool: releaseSpy,
    } as unknown as OpsApiClient

    const pool = new WorkerPoolManager({
      store,
      stateDir: dir,
      hostId: () => 'd-host-qa1',
      masterClient: () => mockClient,
      listActiveWorkLeases: () => leases,
      listAllWorkLeases: () => leases,
    })

    seedProfile(pool, 'wpool_37', {
      customName: '鹿角蕨',
      displayName: '鹿角蕨',
      poolState: 'busy',
      currentWorkOrderId: 'WO-INFLIGHT-A',
      currentInstanceKey: 'inst_inflight_a',
      totalOrdersServed: 3,
    })

    // 1. Start sync #1 while wpool_37 is busy on WO-INFLIGHT-A and wait until it is in flight
    const inFlightSync = pool.syncWithServer()
    await firstSyncArrivedPromise
    expect(payloads).toHaveLength(1)
    expect(payloads[0]!.workers.find(w => w.pool_worker_id === 'wpool_37')).toMatchObject({
      status: 'busy',
      current_work_order_id: 'WO-INFLIGHT-A',
      work_order_turn_running: true,
    })

    // 2. While sync #1 is still in flight: archive WO-INFLIGHT-A, remove its lease, release Worker, and request immediate sync!
    leases = []
    await pool.releaseFromWorkOrder({
      poolWorkerId: 'wpool_37',
      workOrderId: 'WO-INFLIGHT-A',
      releaseReason: 'archived',
      reflection: '确认光源供电虚接并紧固后恢复正常。',
    })
    const immediateSync = pool.syncWithServer()

    // 3. Unblock stale sync #1 and wait for both the stale pass and the queued follow-up pass to settle
    releaseFirstSync()
    const [res1, res2] = await Promise.all([inFlightSync, immediateSync])
    expect(res1.synced).toBe(true)
    expect(res2.synced).toBe(true)

    // 4. Must have issued a follow-up sync #2 carrying idle + work_order_turn_running=false
    expect(payloads).toHaveLength(2)
    expect(payloads[1]!.workers.find(w => w.pool_worker_id === 'wpool_37')).toMatchObject({
      pool_worker_id: 'wpool_37',
      status: 'idle',
      current_work_order_id: '',
      work_order_turn_running: false,
    })

    // 5. Local profile MUST remain idle (currentWorkOrderId cleared) and DM tryStartRoaming MUST succeed!
    const finalProfile = pool.getProfile('wpool_37')!
    expect(finalProfile.poolState).toBe('idle')
    expect(finalProfile.currentWorkOrderId).toBeUndefined()
    expect(finalProfile.currentInstanceKey).toBeUndefined()

    const dmClaim = pool.tryStartRoaming('wpool_37', 'roam_dm_qa1_pass')
    expect(dmClaim.ok).toBe(true)
    if (dmClaim.ok) {
      expect(dmClaim.profile.poolState).toBe('roaming')
      expect(dmClaim.profile.currentRoamId).toBe('roam_dm_qa1_pass')
      expect(dmClaim.profile.currentWorkOrderId).toBeUndefined()
    }
  })

  it('re-checks fresh profile and active leases after await extractOrderReflection so concurrent bindWorkOrder(B) is never clobbered (QA defect 2)', async () => {
    const { dir, store } = createTempState()

    let resolveExtract!: (value: string | undefined) => void
    const extractGate = new Promise<string | undefined>(resolve => {
      resolveExtract = resolve
    })
    let extractStarted!: () => void
    const extractStartedPromise = new Promise<void>(resolve => {
      extractStarted = resolve
    })

    const releaseSpy = vi.fn(async () => ({
      ok: true,
      profile_id: 'wpool_37',
      pool_state: 'idle',
      total_orders_served: 4,
    }))
    const mockClient = {
      releaseWorkerPool: releaseSpy,
    } as unknown as OpsApiClient

    let leases: WorkerPoolLeaseSummary[] = []
    const pool = new WorkerPoolManager({
      store,
      stateDir: dir,
      hostId: () => 'd-host-qa2',
      masterClient: () => mockClient,
      listActiveWorkLeases: () => leases,
      extractOrderReflection: async () => {
        extractStarted()
        return await extractGate
      },
    })

    seedProfile(pool, 'wpool_37', {
      customName: '鹿角蕨',
      displayName: '鹿角蕨',
      poolState: 'busy',
      currentWorkOrderId: 'WO-OLD-A',
      currentInstanceKey: 'inst_a',
      totalOrdersServed: 3,
    })

    // 1. Start releaseFromWorkOrder(WO-OLD-A) and suspend while awaiting extractOrderReflection
    const releasePromise = pool.releaseFromWorkOrder({
      poolWorkerId: 'wpool_37',
      workOrderId: 'WO-OLD-A',
      releaseReason: 'archived',
    })
    await extractStartedPromise

    // 2. Concurrently reassign wpool_37 to new work order WO-NEW-B before extractOrderReflection resolves
    pool.bindWorkOrder({
      poolWorkerId: 'wpool_37',
      workOrderId: 'WO-NEW-B',
      instanceKey: 'inst_b',
    })

    // 3. Resume extractOrderReflection and await completion of stale release(WO-OLD-A)
    resolveExtract('工单 A 排查总结：相机增益参数异常。')
    const returned = await releasePromise

    // 4. WO-NEW-B binding & busy state MUST remain completely untouched, with 0 calls to releaseWorkerPool!
    expect(returned?.poolState).toBe('busy')
    expect(returned?.currentWorkOrderId).toBe('WO-NEW-B')
    expect(returned?.currentInstanceKey).toBe('inst_b')
    expect(pool.getProfile('wpool_37')).toMatchObject({
      poolState: 'busy',
      currentWorkOrderId: 'WO-NEW-B',
      currentInstanceKey: 'inst_b',
      totalOrdersServed: 3,
    })
    expect(releaseSpy).not.toHaveBeenCalled()

    // 5. Lease-level reassignment guard: even if KV profile still shows WO-OLD-A, an active lease for WO-NEW-C blocks stale release
    seedProfile(pool, 'wpool_37', {
      customName: '鹿角蕨',
      displayName: '鹿角蕨',
      poolState: 'busy',
      currentWorkOrderId: 'WO-OLD-A',
      currentInstanceKey: 'inst_a',
      totalOrdersServed: 3,
    })
    leases = [{
      woId: 'WO-NEW-C',
      instanceKey: 'inst_c',
      poolWorkerId: 'wpool_37',
      status: 'active',
      workerRole: 'worker',
      activeTaskState: 'idle',
      turnRunning: false,
      workOrderConnected: true,
    }]
    const guardedByLease = await pool.releaseFromWorkOrder({
      poolWorkerId: 'wpool_37',
      workOrderId: 'WO-OLD-A',
      releaseReason: 'archived',
      reflection: '已有新租约 C 时不可释放旧单 A。',
    })
    expect(guardedByLease?.poolState).toBe('busy')
    expect(guardedByLease?.currentWorkOrderId).toBe('WO-OLD-A')
    expect(releaseSpy).not.toHaveBeenCalled()
  })
})
