/**
 * Comprehensive verification suite for CM-016 (`ai-collective-memory/1.0`) on Role D (`dsh-ops-superagent`):
 * 1. Persistent reusable Worker pool (`WorkerPoolManager`): archive releases back to idle without destroying identity,
 *    next work order reuses idle Worker with brand-new isolated workspace/session/lease & zero hold/file leak.
 * 2. All-busy pool expansion: spawns new `wpool_XX` ONLY when every existing Worker is busy/roaming; failed dispatch rolls back.
 * 3. Full-snapshot `worker_pool.sync` reporting (`full_snapshot: true`, `roam_supported`, `work_order_connected`, `offline` on stop)
 *    & authoritative `custom_name` propagation into KV, `memory.md`, ticket titles, and prompts.
 * 4. Idle-only roaming admission (`agent_busy` when serving a work order or already roaming; ignores `machine_agent`).
 * 5. Absolute read-only roaming sandbox in `Sessions`: hard-denies Shell/FS/CUA/F2/ops tools, zero `DesktopWorkstationLock`,
 *    never sets `danger-full-access`, registers ONLY the 5 roam tools.
 * 6. Full 5-tool roaming turn: `roam_get_context` (with `current_topic`), `roam_set_name` (`409 NAME_ALREADY_TAKEN` retry),
 *    `roam_list_orders`, `roam_read_order` (`<= 3` distinct orders hard cap), `roam_post_bulletin` (wipes `roam_token`,
 *    writes redacted reflection to `<stateDir>/worker-pool/<pool_worker_id>/memory.md`, cleans `<stateDir>/roam/<id>`, returns `idle`).
 * 7. Relay round (`relay_depth=1`) anti-loop guard (`RELAY_MENTION_AGENT_FORBIDDEN`), 20-minute `roam.remind` steer delivery,
 *    and `roam.cancel` forced stop & token wipe via Controller SSE `handleDirectedOrgEvent` (no `work_order_id`).
 * 8. Direct contract parity check against real Python T (`personal-assistant/agent_hub/roam_pool.py`).
 */
import { execFileSync } from 'node:child_process'
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { DesktopWorkstationLock } from '../src/app/desktop-slot.ts'
import { Sessions } from '../src/app/sessions.ts'
import { Store } from '../src/app/store.ts'
import { roamSessionTools } from '../src/app/tools/roam.ts'
import { Engine, type Policy, type SourceScope } from '../src/core/index.ts'
import { KV, type PersistedWorkerLease } from '../src/kv.ts'
import { OpsApiClient } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager, leaseKeyOf } from '../src/ops/leases.ts'
import {
  ROAM_ALLOWED_TOOL_NAMES,
  ROAM_PROTOCOL,
  RoamRunner,
  roamSessionId,
  type RoamWakePayload,
} from '../src/ops/roam.ts'
import { sanitizePoolMemoryText, WorkerPoolManager } from '../src/ops/worker-pool.ts'
import {
  OpsWorkOrderController,
  resolveConnectedCursorAction,
  runControllerSseAttempt,
  type OpsSourceConfig,
} from '../src/sources/ops.ts'

function sendJson(res: ServerResponse, status: number, payload: unknown): void {
  res.statusCode = status
  res.setHeader('Content-Type', 'application/json; charset=utf-8')
  res.end(JSON.stringify(payload))
}

interface RecordedHttpCall {
  method: string
  path: string
  body: Record<string, unknown>
}

describe('CM-016 AI Collective Memory: Persistent Reusable Worker Pool & Read-Only Roaming (Role D)', () => {
  const cleanups: Array<() => Promise<void> | void> = []

  afterEach(async () => {
    while (cleanups.length > 0) {
      await Promise.resolve(cleanups.pop()!()).catch(() => {})
    }
  })

  async function createTestHarness(opts: {
    handler?: (call: RecordedHttpCall, res: ServerResponse) => boolean | void
    env?: NodeJS.ProcessEnv
  } = {}) {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-cm016-'))
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }))
    const calls: RecordedHttpCall[] = []
    let dispatchSeq = 0

    // In-memory mock M+T persistent pool backing store
    const remotePool = new Map<string, {
      profile_id: string
      default_code: string
      custom_name?: string
      display_name: string
      pool_state: 'idle' | 'busy'
      current_work_order_id?: string
      total_orders_served: number
      last_released_at?: string
      memory_summary_md?: string
    }>()

    const server = createServer((req: IncomingMessage, res: ServerResponse) => {
      const chunks: Buffer[] = []
      req.on('data', c => chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c)))
      req.on('end', () => {
        const raw = Buffer.concat(chunks).toString('utf8')
        let body: Record<string, unknown> = {}
        try { body = raw ? JSON.parse(raw) as Record<string, unknown> : {} } catch { /* ignore */ }
        const u = new URL(req.url ?? '/', 'http://127.0.0.1')
        const call: RecordedHttpCall = { method: req.method ?? 'GET', path: u.pathname, body }
        calls.push(call)

        if (opts.handler?.(call, res) === true) return

        if (u.pathname.endsWith('/org/worker-pool/sync')) {
          const workers = Array.isArray(body.workers) ? body.workers as Array<Record<string, unknown>> : []
          for (const w of workers) {
            const pid = String(w.pool_worker_id ?? '').trim()
            if (!pid) continue
            const prev = remotePool.get(pid)
            remotePool.set(pid, {
              profile_id: pid,
              default_code: String(w.default_code ?? prev?.default_code ?? pid),
              custom_name: prev?.custom_name,
              display_name: prev?.custom_name || prev?.display_name || String(w.default_code ?? pid),
              pool_state: w.status === 'busy' ? 'busy' : 'idle',
              current_work_order_id: String(w.current_work_order_id ?? ''),
              total_orders_served: prev?.total_orders_served ?? 0,
              last_released_at: prev?.last_released_at,
              memory_summary_md: String(w.memory_summary ?? prev?.memory_summary_md ?? ''),
            })
          }
          return sendJson(res, 200, { ok: true, profiles: [...remotePool.values()] })
        }

        if (u.pathname.endsWith('/org/worker-pool/acquire')) {
          const woId = String(body.work_order_id ?? '').trim()
          const idle = [...remotePool.values()]
            .filter(p => p.pool_state === 'idle')
            .sort((a, b) => (a.last_released_at ?? '').localeCompare(b.last_released_at ?? '') || a.profile_id.localeCompare(b.profile_id))
          if (idle.length > 0) {
            const chosen = idle[0]!
            chosen.pool_state = 'busy'
            chosen.current_work_order_id = woId
            return sendJson(res, 200, { ok: true, reused: true, profile: chosen })
          }
          const nextId = `wpool_${String(remotePool.size + 1).padStart(2, '0')}`
          const created = {
            profile_id: nextId,
            default_code: `Worker #${String(remotePool.size + 1).padStart(2, '0')}`,
            display_name: `Worker #${String(remotePool.size + 1).padStart(2, '0')}`,
            pool_state: 'busy' as const,
            current_work_order_id: woId,
            total_orders_served: 0,
          }
          remotePool.set(nextId, created)
          return sendJson(res, 200, { ok: true, reused: false, profile: created })
        }

        if (u.pathname.endsWith('/org/worker-pool/release')) {
          const pid = String(body.pool_worker_id ?? '').trim()
          const prev = remotePool.get(pid)
          if (prev) {
            prev.pool_state = 'idle'
            prev.current_work_order_id = ''
            prev.total_orders_served += 1
            prev.last_released_at = new Date().toISOString()
            if (typeof body.memory_summary_md === 'string') prev.memory_summary_md = body.memory_summary_md
          }
          return sendJson(res, 200, {
            ok: true,
            profile_id: pid,
            pool_state: 'idle',
            total_orders_served: prev?.total_orders_served ?? 1,
          })
        }

        const dispatchMatch = /\/org\/work-orders\/([^/]+)\/dispatch-worker$/.exec(u.pathname)
        if (dispatchMatch) {
          const woId = decodeURIComponent(dispatchMatch[1]!)
          const seq = ++dispatchSeq
          const poolWid = String(body.pool_worker_id ?? '').trim() || undefined
          const prof = poolWid ? remotePool.get(poolWid) : undefined
          return sendJson(res, 200, {
            ok: true,
            env_scope: 'demo',
            protocol_version: 'v1.2',
            center_bind_status: 'bound',
            controller_id: 'ctrl_demo',
            agent_id: `ag_${seq}`,
            instance_id: `inst_${woId}_${seq}`,
            lease_id: `lease_${woId}_${seq}`,
            run_id: `run_${woId}_${seq}`,
            worker_actor_id: `worker:${woId}:W1`,
            worker_suffix: 'W1',
            worker_token: `owk_tok_${woId}_${seq}`,
            ...(poolWid ? { pool_worker_id: poolWid } : {}),
            ...(prof?.custom_name ? { worker_custom_name: prof.custom_name, worker_display_name: prof.custom_name } : { worker_display_name: prof?.display_name ?? 'DSH Worker' }),
            expires_at: new Date(Date.now() + 3600_000).toISOString(),
          })
        }

        if (/\/org\/work-orders\/[^/]+$/.test(u.pathname) && req.method === 'GET') {
          return sendJson(res, 200, { ok: true, work_order: { folder_key: '', latest_message_seq: 0, messages: [] } })
        }

        if (u.pathname.endsWith('/org/heartbeat')) {
          return sendJson(res, 200, { ok: true, env_scope: 'demo' })
        }

        if (u.pathname.endsWith('/events')) {
          return sendJson(res, 200, { ok: true, acked: 1 })
        }

        if (u.pathname.endsWith('/roam/status')) {
          return sendJson(res, 200, { ok: true })
        }

        return sendJson(res, 404, { ok: false, code: 'not_found' })
      })
    })
    await new Promise<void>(r => server.listen(0, '127.0.0.1', () => r()))
    cleanups.push(() => new Promise<void>(r => server.close(() => r())))
    const port = (server.address() as { port: number }).port
    const baseUrl = `http://127.0.0.1:${port}/personal-assistant/center/v1`

    const store = new Store(join(dir, 'orchestrator.sqlite'))
    cleanups.push(() => store.close())
    const masterClient = new OpsApiClient({
      baseUrl,
      token: 'ctl_cm016_test_token',
      envScope: 'demo',
      analysisHost: 'D-HOST-CM016',
      timeoutMs: 5000,
    })
    const leases = new WorkerLeaseManager(store, () => masterClient)
    const archiver = new ContextArchiver(
      { agents: { get: () => undefined }, sessionController: { inspect: async () => ({ events: [] }) } } as never,
      leases,
    )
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

    let controllerRef: OpsWorkOrderController | undefined
    const toPoolLeaseSummary = (l: PersistedWorkerLease) => ({
      woId: l.woId,
      instanceKey: l.instanceKey,
      runId: l.runId,
      workerActorId: l.workerActorId,
      poolWorkerId: l.poolWorkerId,
      status: l.status,
      workerRole: l.workerRole,
      removedFromOrder: Boolean(l.removedFromOrder),
      adminOverrideStopped: Boolean(l.adminOverrideStopped),
      workOrderConnected: Boolean(l.instanceKey && controllerRef?.isWorkerSseConnected(l.instanceKey)),
      updatedAt: l.updatedAt,
    })
    const workerPool = new WorkerPoolManager({
      store,
      stateDir: dir,
      hostId: () => 'D-HOST-CM016',
      masterClient: () => masterClient,
      listActiveWorkLeases: () => leases
        .listActive('demo')
        .filter(l => !l.removedFromOrder && !l.adminOverrideStopped)
        .map(toPoolLeaseSummary),
      listAllWorkLeases: () => leases.listAll('demo').map(toPoolLeaseSummary),
      bindLeasePoolWorkerId: (instanceKey, poolWorkerId) => leases.bindPoolWorkerId(instanceKey, poolWorkerId),
      env: opts.env,
    })

    const ensuredRoamSessions: Array<{ sessionId: string; cwd: string; title: string }> = []
    const promptedRoamMessages: Array<{ sessionId: string; requestId: string; text: string; mode: string }> = []
    const cancelledRoamSessions: Array<{ sessionId: string; reason: string }> = []
    const archivedRoamSessions: string[] = []
    const archivedWorkerSessions: string[] = []

    const roamRunner = new RoamRunner({
      stateDir: dir,
      workerPool,
      masterClient: () => masterClient,
      ensureRoamSession: async (sessionId, cwd, title) => {
        ensuredRoamSessions.push({ sessionId, cwd, title })
      },
      promptRoamSession: async (sessionId, requestId, text, mode) => {
        promptedRoamMessages.push({ sessionId, requestId, text, mode })
      },
      cancelRoamSession: async (sessionId, reason) => {
        cancelledRoamSessions.push({ sessionId, reason })
      },
      archiveRoamSession: async sessionId => {
        archivedRoamSessions.push(sessionId)
      },
    })

    const cfg: OpsSourceConfig = {
      baseUrl,
      botToken: 'ctl_cm016_test_token',
      envScope: 'demo',
      analysisHost: 'D-HOST-CM016',
      autoClaimPool: false,
      pollSeconds: 15,
      controlPollSeconds: 5,
      cleanupWorkspaceOnClose: true,
      notifyArchiveDm: false,
      archiveNotifyRecipient: '',
    }

    const controller = controllerRef = new OpsWorkOrderController({
      store,
      engine,
      leases,
      archiver,
      workerPool,
      roamRunner,
      stateDir: dir,
      masterClient: () => masterClient,
      config: () => cfg,
      isTurnRunning: () => false,
      haltWorkerTurn: async () => {},
      killResidualJobs: async () => {},
      archiveWorkerSession: async sid => {
        archivedWorkerSessions.push(sid)
        return 'archived'
      },
    })

    return {
      dir,
      calls,
      remotePool,
      store,
      masterClient,
      leases,
      engine,
      workerPool,
      roamRunner,
      controller,
      ensuredRoamSessions,
      promptedRoamMessages,
      cancelledRoamSessions,
      archivedRoamSessions,
      archivedWorkerSessions,
    }
  }

  it('reuses persistent Worker after work-order archival with fresh isolated workspace/session/lease and zero cross-order leak', async () => {
    const h = await createTestHarness()

    // 1. Dispatch WO-001 -> spawns wpool_01
    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-20261225-001', '相机抓边偏移', '请排查')
    expect(d1.poolWorkerId).toBe('wpool_01')
    const lease1 = h.leases.getByInstanceKey(d1.instanceKey)!
    const ticket1 = h.store.tickets.get(d1.ticketId)!
    const ws1 = ticket1.execution!.directory!
    mkdirSync(ws1, { recursive: true })
    writeFileSync(join(ws1, 'customer-private-image-note.txt'), 'CLIENT_A_SECRET_DATA', 'utf8')

    // Simulate WO-001 held a machine authorization grant on machine A
    h.leases.updateControlStateByKey(d1.instanceKey, {
      activeHold: {
        holdId: 'hold_wo1_machine_a',
        holdRevision: 3,
        machine: 'machine_a',
        permissions: ['READ'],
      },
    })

    // Also give wpool_01 a custom_name remotely & locally (simulating prior naming roam)
    h.remotePool.get('wpool_01')!.custom_name = '小墨'
    h.remotePool.get('wpool_01')!.display_name = '小墨'
    h.workerPool.applyCustomName('wpool_01', '小墨')

    // 2. Archive WO-001 with reflection containing accidental secrets -> cleans ws1, releases wpool_01 back to idle, redacts memory.md
    await h.controller.markArchiveJobCompleted(
      'WO-20261225-001',
      ws1,
      d1.ticketId,
      '排查要点：先核对光源触发延时。误入凭据 opsbot_secret_abc12345 Bearer top_secret_tok password=SuperSecret99 rhtk_leak_99999',
    )

    // WO-001 temporary workspace is DELETED, single-order session archived, single-order lease not reused
    expect(existsSync(ws1)).toBe(false)
    expect(h.archivedWorkerSessions).toContain(`worker-${d1.ticketId}`)

    // Persistent wpool_01 identity & personal memory.md SURVIVE outside <stateDir>/work/
    const profAfterRelease = h.workerPool.getProfile('wpool_01')!
    expect(profAfterRelease.poolState).toBe('idle')
    expect(profAfterRelease.currentWorkOrderId).toBeUndefined()
    expect(profAfterRelease.totalOrdersServed).toBeGreaterThanOrEqual(1)
    expect(profAfterRelease.customName).toBe('小墨')

    const memPath = h.workerPool.memoryFilePath('wpool_01')
    expect(existsSync(memPath)).toBe(true)
    const memText = readFileSync(memPath, 'utf8')
    expect(memText).toContain('小墨')
    expect(memText).toContain('光源触发延时')
    expect(memText).not.toContain('opsbot_secret_abc12345')
    expect(memText).not.toContain('top_secret_tok')
    expect(memText).not.toContain('SuperSecret99')
    expect(memText).not.toContain('rhtk_leak_99999')
    expect(memText).not.toContain('CLIENT_A_SECRET_DATA')

    // Verify worker_pool.release was sent to T
    const releaseCall = h.calls.find(c => c.path.endsWith('/org/worker-pool/release'))!
    expect(releaseCall.body.pool_worker_id).toBe('wpool_01')
    expect(releaseCall.body.work_order_id).toBe('WO-20261225-001')
    expect(releaseCall.body.release_reason).toBe('archived')
    expect(String(releaseCall.body.memory_summary_md)).not.toContain('opsbot_secret_abc12345')

    // 3. Dispatch WO-002 -> MUST reuse idle wpool_01 with brand-new isolated workspace, Ticket, session & lease!
    const d2 = await h.controller.ensureDispatchedWorkOrder('WO-20261225-002', '卷绕极耳误检', '新工单排查')
    expect(d2.poolWorkerId).toBe('wpool_01')
    expect(d2.workerCustomName).toBe('小墨')
    expect(h.workerPool.listProfiles().map(p => p.poolWorkerId)).toEqual(['wpool_01'])

    const lease2 = h.leases.getByInstanceKey(d2.instanceKey)!
    const ticket2 = h.store.tickets.get(d2.ticketId)!
    const ws2 = ticket2.execution!.directory!
    // Strict cross-order isolation assertions
    expect(d2.ticketId).not.toBe(d1.ticketId)
    expect(d2.instanceKey).not.toBe(d1.instanceKey)
    expect(lease2.leaseId).not.toBe(lease1.leaseId)
    expect(lease2.workerToken).not.toBe(lease1.workerToken)
    expect(lease2.activeHold).toBeNull()
    expect(ws2).not.toBe(ws1)
    expect(existsSync(join(ws2, 'customer-private-image-note.txt'))).toBe(false)
    // Custom name reflected in ticket title and prompt identity injection
    expect(ticket2.title).toContain('[小墨]')
    const identitySection = h.workerPool.buildWorkOrderIdentitySection('wpool_01')
    expect(identitySection).toContain('小墨')
    expect(identitySection).toContain('光源触发延时')
    expect(identitySection).toContain('跨单安全铁律')
  })

  it('spawns a new pool_worker_id ONLY when all existing Workers are busy, and rolls back on dispatch error', async () => {
    const h = await createTestHarness()

    const dA = await h.controller.ensureDispatchedWorkOrder('WO-BUSY-A', 'A', 'init')
    expect(dA.poolWorkerId).toBe('wpool_01')

    // wpool_01 is busy -> WO-BUSY-B MUST expand to wpool_02
    const dB = await h.controller.ensureDispatchedWorkOrder('WO-BUSY-B', 'B', 'init')
    expect(dB.poolWorkerId).toBe('wpool_02')
    expect(h.workerPool.listProfiles().map(p => p.poolWorkerId)).toEqual(['wpool_01', 'wpool_02'])

    // Release wpool_01 back to idle while wpool_02 remains busy -> WO-BUSY-C MUST reuse wpool_01
    await h.controller.markArchiveJobCompleted('WO-BUSY-A', undefined, dA.ticketId)
    const dC = await h.controller.ensureDispatchedWorkOrder('WO-BUSY-C', 'C', 'init')
    expect(dC.poolWorkerId).toBe('wpool_01')
    expect(h.workerPool.listProfiles().map(p => p.poolWorkerId)).toEqual(['wpool_01', 'wpool_02'])
  })

  it('reports full_snapshot worker_pool.sync with roam_supported, work_order_connected, heartbeat updates, and offline status on stop', async () => {
    const h = await createTestHarness()
    h.remotePool.set('wpool_01', {
      profile_id: 'wpool_01',
      default_code: 'Worker #01',
      custom_name: '阿墨',
      display_name: '阿墨',
      pool_state: 'idle',
      total_orders_served: 4,
    })

    // Startup sync pulls authoritative custom_name from M/T
    const syncRes = await h.workerPool.syncWithServer()
    expect(syncRes.synced).toBe(true)
    expect(h.workerPool.getProfile('wpool_01')?.customName).toBe('阿墨')

    // Dispatch WO and mark its Worker SSE stream connected -> heartbeat sync reports full live card state!
    const d = await h.controller.ensureDispatchedWorkOrder('WO-SYNC-01', '同步卡片测试', 'init')
    h.controller.setWorkerSseConnected(d.instanceKey, true)
    const callsBefore = h.calls.length
    await h.controller.sendActiveHeartbeats()

    const hbSyncCall = h.calls.slice(callsBefore).find(c => c.path.endsWith('/org/worker-pool/sync'))!
    expect(hbSyncCall).toBeDefined()
    expect(hbSyncCall.body.full_snapshot).toBe(true)
    const workers = hbSyncCall.body.workers as Array<Record<string, unknown>>
    expect(workers).toHaveLength(1)
    expect(workers[0]).toMatchObject({
      pool_worker_id: 'wpool_01',
      status: 'busy',
      connected: true,
      roam_supported: true,
      roam_protocol: ROAM_PROTOCOL,
      current_work_order_id: 'WO-SYNC-01',
      work_order_connected: true,
    })
    expect(String(workers[0]!.current_run_id)).toContain('run_WO-SYNC-01')
    expect(String(workers[0]!.current_worker_actor_id)).toBe('worker:WO-SYNC-01:W1')

    // Shutdown offline sync reports status='offline', connected=false, work_order_connected=false
    const callsBeforeOff = h.calls.length
    await h.workerPool.syncWithServer(undefined, { markOffline: true })
    const offCall = h.calls.slice(callsBeforeOff).find(c => c.path.endsWith('/org/worker-pool/sync'))!
    const offWorkers = offCall.body.workers as Array<Record<string, unknown>>
    expect(offWorkers[0]).toMatchObject({
      pool_worker_id: 'wpool_01',
      status: 'offline',
      connected: false,
      work_order_connected: false,
    })
  })

  it('rejects roam.wake with agent_busy when target Worker is serving a work order, and ignores machine_agent wakes', async () => {
    const h = await createTestHarness()
    const d = await h.controller.ensureDispatchedWorkOrder('WO-BUSY-ROAM', '忙单中', 'init')
    expect(d.poolWorkerId).toBe('wpool_01')

    // 1. Busy Worker rejects roam.wake with agent_busy and reports POST /roam/status
    const busyRes = await h.roamRunner.handleWake({
      roam_id: 'roam_busy_01',
      roam_token: 'rhtk_secret_busy_01',
      profile_id: 'wpool_01',
      agent_kind: 'worker',
      needs_naming: true,
    })
    expect(busyRes.accepted).toBe(false)
    expect(busyRes.status).toBe('agent_busy')
    expect(h.ensuredRoamSessions).toHaveLength(0)
    const statusCall = h.calls.find(c => c.path.endsWith('/roam/status'))!
    expect(statusCall.body).toMatchObject({
      roam_id: 'roam_busy_01',
      profile_id: 'wpool_01',
      status: 'agent_busy',
    })

    // 2. Non-worker agent_kind ('machine_agent') is ignored cleanly
    const ignoredRes = await h.roamRunner.handleWake({
      roam_id: 'roam_ma_01',
      roam_token: 'rhtk_ma_01',
      profile_id: 'magent:uuid-1',
      agent_kind: 'machine_agent',
    })
    expect(ignoredRes.accepted).toBe(false)
    expect(ignoredRes.status).toBe('ignored')
  })

  it('enforces absolute read-only roaming sandbox in Sessions (zero Shell/FS/CUA/F2/ops tools & zero DesktopWorkstationLock)', async () => {
    const h = await createTestHarness()
    const desktopSlot = new DesktopWorkstationLock()
    const handlers = new Map<string, Array<(...args: any[]) => unknown>>()
    const agentMap = new Map<string, any>()
    let permissionSetCalls: Array<{ preset: string }> = []
    const fakeCtx: any = {
      on: (event: string, fn: (...args: any[]) => unknown) => {
        const arr = handlers.get(event) ?? []
        arr.push(fn)
        handlers.set(event, arr)
        return () => {}
      },
      inject: () => {},
      get: () => undefined,
      agents: { get: (id: string) => agentMap.get(id), list: () => [...agentMap.values()] },
      workspaceRegistry: { create: async () => ({ id: 'ws_roam_1' }), archivedSessionIds: [] },
      sessionController: {
        resolveAgent: async (id: string) => {
          const a = agentMap.get(id)
          return a ? { agent: a } : { error: { code: 'session/not-found' } }
        },
        create: async ({ sessionId }: { sessionId: string }) => {
          agentMap.set(sessionId, makeAgent(sessionId))
        },
        rename: async () => {},
      },
      permissionPresets: {
        set: (_session: unknown, preset: string) => { permissionSetCalls.push({ preset }) },
      },
      logger: { info: () => {}, warn: () => {} },
    }

    const parentDangerousTools = [
      'bash', 'pwsh', 'read_file', 'write_file', 'edit_file', 'cua', 'cua_run_code',
      'mcp__pyccd__flow_view', 'f2_call', 'ops_post_message', 'subagent',
    ]
    const registeredToolNames: string[] = []
    let deniedToolNames: string[] = []
    let guardFn: ((exec: { name: string; arguments: unknown }) => string | undefined) | undefined
    let capturedPromptText = ''

    const makeAgent = (id: string) => ({
      id,
      status: 'idle',
      session: { id, header: { id, agentPreset: 'standard' }, snapshotEvents: () => [] },
      ctx: {
        systemPrompt: {
          section: (cfg: { text: () => string }) => {
            capturedPromptText = cfg.text()
            return () => {}
          },
        },
        inject: () => ({ dispose: async () => {}, await: async () => {} }),
        tools: {
          getAll: () => parentDangerousTools.map(name => ({ name })),
          get: (name: string) => parentDangerousTools.includes(name) ? { name } : undefined,
          restrict: (opts: { deny?: string[] }) => {
            deniedToolNames = opts.deny ?? []
            return () => {}
          },
          guard: (fn: (exec: { name: string; arguments: unknown }) => string | undefined) => {
            guardFn = fn
            return () => {}
          },
          register: (def: { name: string }) => {
            registeredToolNames.push(def.name)
            return () => {}
          },
        },
        on: () => () => {},
      },
    })

    // Start a real roam session
    const wakeRes = await h.roamRunner.handleWake({
      roam_id: 'roam_sandbox_01',
      roam_token: 'rhtk_sandbox_token_01',
      profile_id: 'wpool_01',
      agent_kind: 'worker',
      needs_naming: true,
      relay_depth: 0,
      current_topic: { topic_id: 'top_1', title: '今日茶水间', description_md: '聊聊你最喜欢的视觉调试小技巧或周末趣事' },
    })
    expect(wakeRes.accepted).toBe(true)

    const sessions = new Sessions({
      context: fakeCtx,
      store: h.store,
      prompts: {
        current: () => ({ revision: 1, config: { skills: {} } } as never),
        version: () => ({ revision: 1, config: { skills: {} } } as never),
        compose: () => 'work-prompt',
        skills: () => [],
      },
      effects: { enqueue: () => {}, handle: () => {}, idle: async () => {}, pending: () => false },
      health: { set: () => {} } as never,
      masterId: 'orchestrator-master',
      lifetime: new AbortController().signal,
      closing: () => false,
      environment: () => [],
      tools: () => [],
      desktopSlot,
      hasActiveRoam: rid => Boolean(h.roamRunner.getActiveSession(rid)),
      roamPrompt: rid => h.roamRunner.buildRoamSystemPrompt(rid),
      roamTools: rid => roamSessionTools(h.roamRunner, rid),
      roamAllowedTools: rid => h.roamRunner.allowedToolsFor(rid),
    })

    await sessions.ensure(roamSessionId('roam_sandbox_01'), join(h.dir, 'roam', 'roam_sandbox_01'), '漫游测试', 'roam')

    // 1. NEVER granted danger-full-access
    expect(permissionSetCalls).toHaveLength(0)
    // 2. ONLY the exact 5 roam tools registered
    expect(registeredToolNames.sort()).toEqual([...ROAM_ALLOWED_TOOL_NAMES].sort())
    // 3. EVERY dangerous parent tool hard-denied via restrict({ deny })
    for (const bad of parentDangerousTools) {
      expect(deniedToolNames).toContain(bad)
    }
    // 4. Secondary tools.guard blocks ALL non-roam tools and permits roam tools
    expect(guardFn).toBeDefined()
    for (const bad of parentDangerousTools) {
      expect(guardFn!({ name: bad, arguments: {} })).toContain('只读安全沙箱')
    }
    expect(guardFn!({ name: 'roam_get_context', arguments: {} })).toBeUndefined()
    // 5. DesktopWorkstationLock untouched
    expect(desktopSlot.holder()).toBeUndefined()
    // 6. System prompt contains current_topic, naming guidance, and never leaks roam_token
    expect(capturedPromptText).toContain('今日茶水间')
    expect(capturedPromptText).toContain('roam_set_name')
    expect(capturedPromptText).not.toContain('rhtk_sandbox_token_01')
  })

  it('executes full 5-tool roaming turn: self-naming with 409 retry, <=3 orders hard cap, bulletin post, token wipe, and memory.md writeback', async () => {
    const takenNames = new Set(['小墨'])
    const readOrdersOnServer = new Set<string>()
    let postedBulletinBody: Record<string, unknown> | undefined

    const h = await createTestHarness({
      handler: (call, res) => {
        if (call.path.endsWith('/roam/context')) {
          sendJson(res, 200, {
            ok: true,
            roam_id: call.body.roam_id,
            profile: { profile_id: 'wpool_01', custom_name: '', display_name: 'Worker #01', can_set_name: true },
            relay_depth: 0,
            can_mention_agent: true,
            current_topic: { topic_id: 'top_tea', title: '午后随想', description_md: '聊聊非工作趣事' },
            max_orders: 3,
            read_order_ids: [...readOrdersOnServer],
          })
          return true
        }
        if (call.path.endsWith('/roam/list-orders')) {
          sendJson(res, 200, {
            ok: true,
            work_orders: [
              { work_order_id: 'WO-PUB-1', title: '公开单1' },
              { work_order_id: 'WO-PUB-2', title: '公开单2' },
              { work_order_id: 'WO-PUB-3', title: '公开单3' },
              { work_order_id: 'WO-PUB-4', title: '公开单4' },
            ],
          })
          return true
        }
        if (call.path.endsWith('/roam/read-order')) {
          const wo = String(call.body.work_order_id ?? '')
          if (!readOrdersOnServer.has(wo) && readOrdersOnServer.size >= 3) {
            sendJson(res, 409, { ok: false, code: 'ROAM_ORDER_LIMIT_REACHED', message: '每轮最多 3 单' })
            return true
          }
          readOrdersOnServer.add(wo)
          sendJson(res, 200, { ok: true, work_order_id: wo, summary: `摘要 ${wo}`, messages: [] })
          return true
        }
        if (call.path.endsWith('/roam/set-name')) {
          const name = String(call.body.custom_name ?? '')
          if (takenNames.has(name)) {
            sendJson(res, 409, { ok: false, code: 'NAME_ALREADY_TAKEN', message: '重名冲突' })
            return true
          }
          takenNames.add(name)
          sendJson(res, 200, { ok: true, custom_name: name, display_name: name, post_type: 'naming' })
          return true
        }
        if (call.path.endsWith('/roam/post-bulletin')) {
          postedBulletinBody = call.body
          sendJson(res, 200, { ok: true, post_id: 'post_9981', status: 'posted' })
          return true
        }
        return false
      },
    })

    const wake: RoamWakePayload = {
      roam_id: 'roam_full_01',
      roam_token: 'rhtk_live_full_01',
      profile_id: 'wpool_01',
      agent_kind: 'worker',
      needs_naming: true,
      relay_depth: 0,
      can_mention_agent: true,
      max_orders: 3,
      current_topic: { topic_id: 'top_tea', title: '午后随想', description_md: '聊聊非工作趣事' },
    }
    expect((await h.roamRunner.handleWake(wake)).accepted).toBe(true)
    const scratchDir = h.roamRunner.getActiveSession('roam_full_01')!.workspaceDir
    expect(existsSync(scratchDir)).toBe(true)

    const tools = new Map(roamSessionTools(h.roamRunner, 'roam_full_01').map(t => [t.name, t]))

    // 1. roam_get_context
    const ctxOut = await tools.get('roam_get_context')!.execute({}, new AbortController().signal) as Record<string, unknown>
    expect(ctxOut.ok).toBe(true)

    // 2. roam_set_name collision -> friendly retry -> second unique name succeeds & updates local profile
    const nameClash = await tools.get('roam_set_name')!.execute({ custom_name: '小墨' }, new AbortController().signal) as Record<string, unknown>
    expect(nameClash.ok).toBe(false)
    expect(nameClash.code).toBe('NAME_ALREADY_TAKEN')

    const nameOk = await tools.get('roam_set_name')!.execute({ custom_name: '阿卷', reason: '喜欢卷绕机极耳' }, new AbortController().signal) as Record<string, unknown>
    expect(nameOk.ok).toBe(true)
    expect(h.workerPool.getProfile('wpool_01')?.customName).toBe('阿卷')

    // 3. roam_list_orders does not consume quota; roam_read_order allows 3 distinct orders & blocks 4th
    await tools.get('roam_list_orders')!.execute({ limit: 10 }, new AbortController().signal)
    for (const wo of ['WO-PUB-1', 'WO-PUB-2', 'WO-PUB-3', 'WO-PUB-1']) {
      const r = await tools.get('roam_read_order')!.execute({ work_order_id: wo }, new AbortController().signal) as Record<string, unknown>
      expect(r.ok).toBe(true)
    }
    const fourth = await tools.get('roam_read_order')!.execute({ work_order_id: 'WO-PUB-4' }, new AbortController().signal) as Record<string, unknown>
    expect(fourth.ok).toBe(false)
    expect(fourth.code).toBe('ROAM_ORDER_LIMIT_REACHED')

    // 4. roam_post_bulletin rejects >1 agent mentions on free round, accepts 1 agent + 1 human
    const tooMany = await tools.get('roam_post_bulletin')!.execute({
      content_md: '测试双 @',
      mention_agent_profile_ids: ['wpool_02', 'wpool_03'],
    }, new AbortController().signal) as Record<string, unknown>
    expect(tooMany.ok).toBe(false)
    expect(tooMany.code).toBe('TOO_MANY_AGENT_MENTIONS')

    const posted = await tools.get('roam_post_bulletin')!.execute({
      content_md: '大家好，我是阿卷！今天茶水间话题很有意思，顺手看了三个公开单。',
      mood_tag: '茶水间',
      mention_agent_profile_ids: ['wpool_02'],
      mention_human_actor_ids: ['user:cheng'],
    }, new AbortController().signal) as Record<string, unknown>
    expect(posted.ok).toBe(true)
    expect(posted.roam_completed).toBe(true)
    expect(postedBulletinBody?.roam_token).toBe('rhtk_live_full_01')

    // 5. After posting: session closed, roam_token wiped, scratch dir deleted, profile idle, reflection saved in memory.md!
    expect(h.roamRunner.getActiveSession('roam_full_01')).toBeUndefined()
    expect(existsSync(scratchDir)).toBe(false)
    const profDone = h.workerPool.getProfile('wpool_01')!
    expect(profDone.poolState).toBe('idle')
    expect(profDone.totalRoamsCompleted).toBe(1)
    const mem = readFileSync(h.workerPool.memoryFilePath('wpool_01'), 'utf8')
    expect(mem).toContain('阿卷')
    expect(mem).toContain('茶水间')
    expect(mem).toContain('WO-PUB-1')
    expect(mem).not.toContain('rhtk_live_full_01')

    // Subsequent tool call after close MUST fail
    await expect(tools.get('roam_get_context')!.execute({}, new AbortController().signal)).rejects.toThrow(/已结束/)
  })

  it('handles relay_depth=1 anti-loop guard, 20m roam.remind steer, and roam.cancel via Controller SSE (without work_order_id)', async () => {
    const h = await createTestHarness()

    // Deliver roam.wake via handleDirectedOrgEvent(null, ev) with workOrderId='' (exact T Controller SSE shape!)
    const wakeRes = await h.controller.handleDirectedOrgEvent(null, {
      seqId: 101,
      event: 'roam.wake',
      eventId: 'roam_wake:roam_relay_01',
      hubInstanceId: 'agent-center:demo',
      envScope: 'demo',
      runId: '',
      workOrderId: '',
      commandId: '',
      action: '',
      taskRef: 'roam_relay_01',
      data: {
        protocol: ROAM_PROTOCOL,
        roam_id: 'roam_relay_01',
        roam_token: 'rhtk_relay_tok_01',
        profile_id: 'wpool_02',
        agent_kind: 'worker',
        display_name: '小光',
        needs_naming: false,
        relay_depth: 1,
        can_mention_agent: false,
        source_post: { post_id: 'post_parent_1', author_name: '阿卷', content_md: '来聊聊卷绕对齐！' },
      },
    })
    expect(wakeRes.handled).toBe(true)
    expect(h.roamRunner.getActiveSession('roam_relay_01')).toBeDefined()
    expect(h.workerPool.getProfile('wpool_02')?.poolState).toBe('roaming')

    // relay_depth=1 MUST forbid mentioning any Agent
    const tools = new Map(roamSessionTools(h.roamRunner, 'roam_relay_01').map(t => [t.name, t]))
    const blockedMention = await tools.get('roam_post_bulletin')!.execute({
      content_md: '回复阿卷！',
      mention_agent_profile_ids: ['wpool_01'],
      reply_to_post_id: 'post_parent_1',
    }, new AbortController().signal) as Record<string, unknown>
    expect(blockedMention.ok).toBe(false)
    expect(blockedMention.code).toBe('RELAY_MENTION_AGENT_FORBIDDEN')

    // 20-minute roam.remind delivered via Controller SSE steers reminder into roam session (and deduplicates!)
    await h.controller.handleDirectedOrgEvent(null, {
      seqId: 102,
      event: 'roam.remind',
      eventId: 'roam_remind:roam_relay_01:1',
      hubInstanceId: 'agent-center:demo',
      envScope: 'demo',
      runId: '',
      workOrderId: '',
      commandId: '',
      action: '',
      data: {
        roam_id: 'roam_relay_01',
        profile_id: 'wpool_02',
        agent_kind: 'worker',
        grace_seconds: 180,
        message: '⏰ 20 分钟漫游时间到啦！请尽快写到留言板上。',
      },
    })
    // Duplicate remind with same eventId must be ignored
    await h.controller.handleDirectedOrgEvent(null, {
      seqId: 102,
      event: 'roam.remind',
      eventId: 'roam_remind:roam_relay_01:1',
      hubInstanceId: 'agent-center:demo',
      envScope: 'demo',
      runId: '',
      workOrderId: '',
      commandId: '',
      action: '',
      data: { roam_id: 'roam_relay_01', profile_id: 'wpool_02', agent_kind: 'worker' },
    })
    const reminds = h.promptedRoamMessages.filter(m => m.requestId.startsWith('roam:remind:'))
    expect(reminds).toHaveLength(1)
    expect(reminds[0]!.sessionId).toBe(roamSessionId('roam_relay_01'))
    expect(reminds[0]!.text).toContain('20 分钟漫游时间到啦')

    // roam.cancel via Controller SSE cancels agent, wipes token, writes wrap-up note, returns idle
    await h.controller.handleDirectedOrgEvent(null, {
      seqId: 103,
      event: 'roam.cancel',
      eventId: 'roam_cancel:roam_relay_01',
      hubInstanceId: 'agent-center:demo',
      envScope: 'demo',
      runId: '',
      workOrderId: '',
      commandId: '',
      action: '',
      data: {
        roam_id: 'roam_relay_01',
        profile_id: 'wpool_02',
        agent_kind: 'worker',
        reason: 'timeout',
      },
    })
    expect(h.roamRunner.getActiveSession('roam_relay_01')).toBeUndefined()
    expect(h.cancelledRoamSessions).toEqual([{ sessionId: roamSessionId('roam_relay_01'), reason: 'timeout' }])
    expect(h.workerPool.getProfile('wpool_02')?.poolState).toBe('idle')
    expect(readFileSync(h.workerPool.memoryFilePath('wpool_02'), 'utf8')).toContain('timeout')
  })

  it('matches real Python Agent Center T roam_pool.py protocol constants, tool names, and REST slugs byte-for-byte', () => {
    const tRepoDir = resolve(process.cwd(), '..', 'personal-assistant')
    const roamPoolPy = join(tRepoDir, 'agent_hub', 'roam_pool.py')
    if (!existsSync(roamPoolPy)) return

    const pyScript = [
      'import json, sys',
      `sys.path.insert(0, ${JSON.stringify(tRepoDir)})`,
      'from agent_hub.roam_pool import ROAM_PROTOCOL, ROAM_TOOL_NAMES, _REST_SLUG_TO_TOOL',
      'print(json.dumps({"protocol": ROAM_PROTOCOL, "tools": list(ROAM_TOOL_NAMES), "slugs": _REST_SLUG_TO_TOOL}))',
    ].join('\n')

    const parsed = JSON.parse(execFileSync('python', ['-c', pyScript], { encoding: 'utf8', timeout: 15_000 }).trim()) as {
      protocol: string
      tools: string[]
      slugs: Record<string, string>
    }
    expect(parsed.protocol).toBe(ROAM_PROTOCOL)
    expect(parsed.tools).toEqual([...ROAM_ALLOWED_TOOL_NAMES])
    expect(parsed.slugs['context']).toBe('roam_get_context')
    expect(parsed.slugs['list-orders']).toBe('roam_list_orders')
    expect(parsed.slugs['read-order']).toBe('roam_read_order')
    expect(parsed.slugs['set-name']).toBe('roam_set_name')
    expect(parsed.slugs['post-bulletin']).toBe('roam_post_bulletin')

    // Direct redaction sanity check
    expect(sanitizePoolMemoryText('token=rhtk_abc123456 opsworker_xyz987654')).not.toContain('rhtk_abc123456')
    expect(sanitizePoolMemoryText('token=rhtk_abc123456 opsworker_xyz987654')).not.toContain('opsworker_xyz987654')
  })

  function seedLegacyLease(
    leases: WorkerLeaseManager,
    overrides: Partial<PersistedWorkerLease> & { woId: string; status: PersistedWorkerLease['status'] },
  ): PersistedWorkerLease {
    const suffix = overrides.workerSuffix ?? (overrides.workerRole === 'kb_summary' ? 'KB1' : 'W1')
    const actor = overrides.workerActorId ?? `${overrides.workerRole === 'kb_summary' ? 'kb' : 'worker'}:${overrides.woId}:${suffix}`
    const instId = overrides.instanceId ?? `inst_legacy_${overrides.woId}_${suffix}_${Math.random().toString(36).slice(2, 8)}`
    const key = overrides.instanceKey ?? `demo|${overrides.woId}|${actor}|${instId}`
    const ticketId = overrides.ticketId ?? `tkt_${overrides.woId}_${suffix}_${Math.random().toString(36).slice(2, 6)}`
    return leases.save({
      instanceKey: key,
      envScope: 'demo',
      woId: overrides.woId,
      ticketId,
      leaseId: overrides.leaseId ?? `lease_${overrides.woId}_${suffix}`,
      workerActorId: actor,
      workerSuffix: suffix,
      workerDisplayName: overrides.workerDisplayName ?? 'DSH Worker',
      runId: overrides.runId ?? `run_${overrides.woId}_${suffix}`,
      workerToken: overrides.workerToken ?? 'owk_legacy_tok',
      workerRole: overrides.workerRole ?? 'worker',
      divisionVersion: 1,
      protocolMode: 'v1.1',
      centerBindStatus: 'bound',
      bindingStatus: 'bound',
      instanceId: instId,
      activeHold: null,
      activeTaskState: 'idle',
      status: overrides.status,
      adminOverrideStopped: overrides.adminOverrideStopped ?? false,
      removedFromOrder: overrides.removedFromOrder ?? false,
      expiresAt: new Date(Date.now() + 3600_000).toISOString(),
      updatedAt: overrides.updatedAt ?? new Date().toISOString(),
      ...(overrides.poolWorkerId ? { poolWorkerId: overrides.poolWorkerId } : {}),
    })
  }

  it('idempotently adopts legacy active/paused worker leases into busy pool while excluding kb_summary, removed, and admin-stopped leases', async () => {
    const h = await createTestHarness()

    const l1 = seedLegacyLease(h.leases, { woId: 'WO-LEG-001', status: 'active', updatedAt: '2026-12-20T01:00:00.000Z' })
    const l2 = seedLegacyLease(h.leases, { woId: 'WO-LEG-002', status: 'paused', updatedAt: '2026-12-20T02:00:00.000Z' })
    const l3 = seedLegacyLease(h.leases, { woId: 'WO-LEG-003', status: 'active', updatedAt: '2026-12-20T03:00:00.000Z' })
    // Must be excluded from Rule A:
    const kb = seedLegacyLease(h.leases, { woId: 'WO-LEG-004', status: 'active', workerRole: 'kb_summary' })
    const removed = seedLegacyLease(h.leases, { woId: 'WO-LEG-005', status: 'active', removedFromOrder: true })
    const adminStopped = seedLegacyLease(h.leases, { woId: 'WO-LEG-006', status: 'active', adminOverrideStopped: true })

    // Run 1 (disable Rule B via OPS_LEGACY_IDLE_ADOPT_MAX=0 to isolate Rule A assertions)
    const poolA = new WorkerPoolManager({
      store: h.store,
      stateDir: h.dir,
      hostId: () => 'D-HOST-CM016',
      masterClient: () => h.masterClient,
      listActiveWorkLeases: () => h.leases.listActive('demo').filter(l => !l.removedFromOrder && !l.adminOverrideStopped),
      listAllWorkLeases: () => h.leases.listAll('demo'),
      bindLeasePoolWorkerId: (k, pid) => h.leases.bindPoolWorkerId(k, pid),
      env: { OPS_LEGACY_IDLE_ADOPT_MAX: '0' },
    })

    const r1 = poolA.adoptLegacyWorkers()
    expect(r1.adoptedBusy).toEqual(['wpool_01', 'wpool_02', 'wpool_03'])
    expect(r1.adoptedIdle).toEqual([])
    expect(poolA.listProfiles().map(p => p.poolWorkerId)).toEqual(['wpool_01', 'wpool_02', 'wpool_03'])

    // Verify leases durably updated and memory.md created
    const b1 = h.leases.getByInstanceKey(l1.instanceKey!)!
    const b2 = h.leases.getByInstanceKey(l2.instanceKey!)!
    const b3 = h.leases.getByInstanceKey(l3.instanceKey!)!
    expect([b1.poolWorkerId, b2.poolWorkerId, b3.poolWorkerId]).toEqual(['wpool_01', 'wpool_02', 'wpool_03'])
    expect(h.leases.getByInstanceKey(kb.instanceKey!)?.poolWorkerId).toBeUndefined()
    expect(h.leases.getByInstanceKey(removed.instanceKey!)?.poolWorkerId).toBeUndefined()
    expect(h.leases.getByInstanceKey(adminStopped.instanceKey!)?.poolWorkerId).toBeUndefined()

    for (const [pid, wo] of [['wpool_01', 'WO-LEG-001'], ['wpool_02', 'WO-LEG-002'], ['wpool_03', 'WO-LEG-003']] as const) {
      const prof = poolA.getProfile(pid)!
      expect(prof.poolState).toBe('busy')
      expect(prof.currentWorkOrderId).toBe(wo)
      expect(prof.totalOrdersServed).toBeGreaterThanOrEqual(1)
      expect(existsSync(poolA.memoryFilePath(pid))).toBe(true)
      expect(poolA.buildWorkOrderIdentitySection(pid)).toContain(pid)
    }

    // Run 2 (same instance) + Run 3 (simulated restart with fresh manager on same Store) -> 100% idempotent
    const r2 = poolA.adoptLegacyWorkers()
    expect(r2.adoptedBusy).toEqual([])
    expect(poolA.listProfiles().map(p => p.poolWorkerId)).toEqual(['wpool_01', 'wpool_02', 'wpool_03'])

    const restartedPool = new WorkerPoolManager({
      store: h.store,
      stateDir: h.dir,
      hostId: () => 'D-HOST-CM016',
      masterClient: () => h.masterClient,
      listActiveWorkLeases: () => h.leases.listActive('demo').filter(l => !l.removedFromOrder && !l.adminOverrideStopped),
      listAllWorkLeases: () => h.leases.listAll('demo'),
      bindLeasePoolWorkerId: (k, pid) => h.leases.bindPoolWorkerId(k, pid),
      env: { OPS_LEGACY_IDLE_ADOPT_MAX: '0' },
    })
    const r3 = restartedPool.adoptLegacyWorkers()
    expect(r3.adoptedBusy).toEqual([])
    expect(restartedPool.listProfiles().map(p => p.poolWorkerId)).toEqual(['wpool_01', 'wpool_02', 'wpool_03'])
  })

  it('adopts deduplicated historical terminal worker leases into idle pool once, honoring OPS_LEGACY_IDLE_ADOPT_MAX and migration marker', async () => {
    const h = await createTestHarness({ env: { OPS_LEGACY_IDLE_ADOPT_MAX: '2' } })

    // 1 active work order (with a historical revoked retry on the same woId -> retry MUST NOT be adopted as idle)
    seedLegacyLease(h.leases, { woId: 'WO-LIVE-01', status: 'active', updatedAt: '2026-12-24T10:00:00.000Z' })
    seedLegacyLease(h.leases, { woId: 'WO-LIVE-01', status: 'revoked', workerSuffix: 'W0', updatedAt: '2026-12-24T09:00:00.000Z' })

    // 3 distinct historical terminal work orders (WO-HIST-DUP has two terminal retries -> must deduplicate to 1)
    seedLegacyLease(h.leases, { woId: 'WO-HIST-OLD', status: 'stopped', updatedAt: '2026-12-21T08:00:00.000Z' })
    seedLegacyLease(h.leases, { woId: 'WO-HIST-DUP', status: 'revoked', workerSuffix: 'W1', updatedAt: '2026-12-22T08:00:00.000Z' })
    seedLegacyLease(h.leases, { woId: 'WO-HIST-DUP', status: 'completed', workerSuffix: 'W2', updatedAt: '2026-12-23T08:00:00.000Z' })
    seedLegacyLease(h.leases, { woId: 'WO-HIST-NEW', status: 'completed', updatedAt: '2026-12-24T08:00:00.000Z' })
    // kb_summary terminal lease -> must be excluded
    seedLegacyLease(h.leases, { woId: 'WO-HIST-KB', status: 'completed', workerRole: 'kb_summary', updatedAt: '2026-12-24T12:00:00.000Z' })

    // With cap = 2, only WO-LIVE-01 (busy -> wpool_01) and top-2 newest deduplicated historical orders (WO-HIST-NEW, WO-HIST-DUP -> idle wpool_02, wpool_03)
    const first = h.workerPool.adoptLegacyWorkers()
    expect(first.adoptedBusy).toEqual(['wpool_01'])
    expect(first.adoptedIdle).toEqual(['wpool_02', 'wpool_03'])
    expect(first.skippedIdleAlreadyMigrated).toBe(false)
    expect(h.store.get(KV.ops.workerPoolLegacyIdleAdoptedAt)).toBeTruthy()

    expect(h.workerPool.getProfile('wpool_01')?.poolState).toBe('busy')
    expect(h.workerPool.getProfile('wpool_02')).toMatchObject({
      poolState: 'idle',
      totalOrdersServed: 1,
      lastReleasedAt: '2026-12-24T08:00:00.000Z',
    })
    expect(h.workerPool.getProfile('wpool_03')).toMatchObject({
      poolState: 'idle',
      totalOrdersServed: 1,
      lastReleasedAt: '2026-12-23T08:00:00.000Z',
    })
    expect(existsSync(h.workerPool.memoryFilePath('wpool_02'))).toBe(true)
    expect(existsSync(h.workerPool.memoryFilePath('wpool_03'))).toBe(true)

    // Subsequent call / restart even with higher cap MUST skip Rule B because one-time marker is set
    const afterRestart = new WorkerPoolManager({
      store: h.store,
      stateDir: h.dir,
      hostId: () => 'D-HOST-CM016',
      masterClient: () => h.masterClient,
      listActiveWorkLeases: () => h.leases.listActive('demo').filter(l => !l.removedFromOrder && !l.adminOverrideStopped),
      listAllWorkLeases: () => h.leases.listAll('demo'),
      bindLeasePoolWorkerId: (k, pid) => h.leases.bindPoolWorkerId(k, pid),
      env: { OPS_LEGACY_IDLE_ADOPT_MAX: '10' },
    })
    const second = afterRestart.adoptLegacyWorkers()
    expect(second.adoptedBusy).toEqual([])
    expect(second.adoptedIdle).toEqual([])
    expect(second.skippedIdleAlreadyMigrated).toBe(true)
    expect(afterRestart.listProfiles().map(p => p.poolWorkerId)).toEqual(['wpool_01', 'wpool_02', 'wpool_03'])

    // Adopted idle Worker is immediately eligible for bulletin-board roaming!
    const roamRes = await h.roamRunner.handleWake({
      roam_id: 'roam_adopted_idle_01',
      roam_token: 'rhtk_adopted_idle_01',
      profile_id: 'wpool_02',
      agent_kind: 'worker',
      needs_naming: true,
    })
    expect(roamRes.accepted).toBe(true)
    expect(h.workerPool.getProfile('wpool_02')?.poolState).toBe('roaming')
  })

  it('keeps adopted active Workers busy across multiple syncWithServer rounds without flipping to idle, and binds remote backfill busy profiles', async () => {
    const h = await createTestHarness({ env: { OPS_LEGACY_IDLE_ADOPT_MAX: '0' } })
    const l1 = seedLegacyLease(h.leases, { woId: 'WO-SYNC-L1', status: 'active', runId: 'run_sync_l1' })
    const l2 = seedLegacyLease(h.leases, { woId: 'WO-SYNC-L2', status: 'paused', runId: 'run_sync_l2' })
    h.controller.setWorkerSseConnected(l1.instanceKey!, true)

    h.workerPool.adoptLegacyWorkers()

    // Round 1 sync
    const sync1 = await h.workerPool.syncWithServer()
    expect(sync1.synced).toBe(true)
    // Round 2 sync (simulates 45s periodic sync that previously flipped busy -> idle)
    const sync2 = await h.workerPool.syncWithServer()
    expect(sync2.synced).toBe(true)

    const syncCalls = h.calls.filter(c => c.path.endsWith('/org/worker-pool/sync'))
    expect(syncCalls).toHaveLength(2)
    for (const call of syncCalls) {
      expect(call.body.full_snapshot).toBe(true)
      const workers = call.body.workers as Array<Record<string, unknown>>
      expect(workers).toHaveLength(2)
      const w1 = workers.find(w => w.current_work_order_id === 'WO-SYNC-L1')!
      const w2 = workers.find(w => w.current_work_order_id === 'WO-SYNC-L2')!
      expect(w1).toMatchObject({
        pool_worker_id: 'wpool_01',
        status: 'busy',
        connected: true,
        current_run_id: 'run_sync_l1',
        current_worker_actor_id: l1.workerActorId,
        work_order_connected: true,
      })
      expect(w2).toMatchObject({
        pool_worker_id: 'wpool_02',
        status: 'busy',
        connected: true,
        current_run_id: 'run_sync_l2',
        current_worker_actor_id: l2.workerActorId,
        work_order_connected: false,
      })
    }

    // Remote backfill protection: if M returns a busy profile whose work_order_id has an unbound local active lease
    // arriving concurrently during sync, D binds that local lease immediately so the next round keeps it busy.
    let backfilledLease: PersistedWorkerLease | undefined
    const hBackfill = await createTestHarness({
      env: { OPS_LEGACY_IDLE_ADOPT_MAX: '0' },
      handler: (call, res) => {
        if (call.path.endsWith('/org/worker-pool/sync') && !backfilledLease) {
          backfilledLease = seedLegacyLease(hBackfill.leases, { woId: 'WO-REMOTE-BACKFILL', status: 'active' })
          sendJson(res, 200, {
            ok: true,
            profiles: [{
              profile_id: 'wpool_88',
              default_code: 'Worker #88',
              display_name: 'Worker #88',
              pool_state: 'busy',
              current_work_order_id: 'WO-REMOTE-BACKFILL',
              total_orders_served: 3,
            }],
          })
          return true
        }
        return false
      },
    })
    await hBackfill.workerPool.syncWithServer()
    expect(hBackfill.leases.getByInstanceKey(backfilledLease!.instanceKey!)?.poolWorkerId).toBe('wpool_88')
    expect(hBackfill.workerPool.getProfile('wpool_88')?.poolState).toBe('busy')

    // Next sync round MUST still report wpool_88 as busy (never flipped to idle!)
    await hBackfill.workerPool.syncWithServer()
    const lastSync = hBackfill.calls.filter(c => c.path.endsWith('/org/worker-pool/sync')).at(-1)!
    const w88 = (lastSync.body.workers as Array<Record<string, unknown>>).find(w => w.pool_worker_id === 'wpool_88')!
    expect(w88).toMatchObject({
      pool_worker_id: 'wpool_88',
      status: 'busy',
      current_work_order_id: 'WO-REMOTE-BACKFILL',
    })
  })

  it('releases an adopted legacy active Worker back to idle upon work-order archival and reuses it for the next work order', async () => {
    const h = await createTestHarness({ env: { OPS_LEGACY_IDLE_ADOPT_MAX: '0' } })
    const legacyActive = seedLegacyLease(h.leases, { woId: 'WO-ADOPT-ARCHIVE-1', status: 'active' })

    const adopted = h.workerPool.adoptLegacyWorkers()
    expect(adopted.adoptedBusy).toEqual(['wpool_01'])
    expect(h.leases.getByInstanceKey(legacyActive.instanceKey!)?.poolWorkerId).toBe('wpool_01')

    await h.workerPool.syncWithServer()
    expect(h.remotePool.get('wpool_01')?.pool_state).toBe('busy')

    // Archive the legacy work order -> wpool_01 transitions to idle and syncs idle to M
    await h.controller.markArchiveJobCompleted('WO-ADOPT-ARCHIVE-1', undefined, legacyActive.ticketId, '存量老单归档总结')
    expect(h.workerPool.getProfile('wpool_01')?.poolState).toBe('idle')
    expect(h.workerPool.getProfile('wpool_01')?.currentWorkOrderId).toBeUndefined()
    expect(h.remotePool.get('wpool_01')?.pool_state).toBe('idle')

    // Next work order acquires directly from idle pool -> MUST reuse wpool_01, never spawning wpool_02
    const nextDispatch = await h.controller.ensureDispatchedWorkOrder('WO-REUSE-AFTER-ADOPT-2', '新工单复用测试', 'init')
    expect(nextDispatch.poolWorkerId).toBe('wpool_01')
    expect(h.workerPool.listProfiles().map(p => p.poolWorkerId)).toEqual(['wpool_01'])
  })

  it('never inherits legacy KV.ops.lastEventId=520 on T controller SSE, immediately aborts & reconnects on out-of-bounds cursor or hub switch, and honors server cursor_reset', async () => {
    // 1. Unit assertions on resolveConnectedCursorAction covering all cursor-reset scenarios
    expect(resolveConnectedCursorAction({
      sentCursor: 520,
      storedCursor: 520,
      prevHubId: 'agent-center:prod',
      trackHubSwitch: true,
      ev: { hubInstanceId: 'agent-center:prod', afterId: 0, requestedAfterId: 520, maxEventId: 405, cursorReset: true },
    })).toEqual({
      persistCursor: 0,
      immediateReconnect: false,
      reconcileHubSwitch: false,
      reason: 'server_cursor_reset',
    })

    expect(resolveConnectedCursorAction({
      sentCursor: 520,
      storedCursor: 520,
      prevHubId: 'agent-center:prod',
      trackHubSwitch: true,
      ev: { hubInstanceId: 'agent-center:prod', afterId: 520, maxEventId: 405 },
    })).toEqual({
      persistCursor: 0,
      immediateReconnect: true,
      reconcileHubSwitch: false,
      reason: 'cursor_exceeds_max_event_id',
    })

    expect(resolveConnectedCursorAction({
      sentCursor: 120,
      storedCursor: 120,
      prevHubId: 'legacy-m-hub',
      trackHubSwitch: true,
      ev: { hubInstanceId: 'agent-center:prod', afterId: 120 },
    })).toEqual({
      persistCursor: 0,
      immediateReconnect: true,
      reconcileHubSwitch: true,
      reason: 'hub_instance_changed',
    })

    expect(resolveConnectedCursorAction({
      sentCursor: 120,
      storedCursor: 120,
      prevHubId: undefined,
      trackHubSwitch: true,
      ev: { hubInstanceId: 'agent-center:prod', afterId: 120 },
    })).toEqual({
      persistCursor: 0,
      immediateReconnect: true,
      reconcileHubSwitch: false,
      reason: 'initial_hub_instance_reset',
    })

    // 2. Real loopback HTTP SSE server test:
    //    - Case A: Legacy `KV.ops.lastEventId=520` exists, `controllerEventCursorByEnv('demo')` is unset -> MUST connect with after_id=0!
    //    - Case B: Out-of-bounds `controllerEventCursorByEnv('demo')=520` vs `max_event_id=405` -> immediately aborts & reconnects at after_id=0!
    //    - Case C: Server sends `cursor_reset: true, after_id: 0` -> updates KV to 0 without aborting & streams roam.wake immediately!
    const dir = mkdtempSync(join(tmpdir(), 'dsh-sse-cursor-'))
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }))
    const sseRequests: Array<{ afterId: string; lastEventIdHeader: string }> = []
    const ackedEventIds: string[] = []
    let sseMode: 'normal_after_zero' | 'oob_no_clamp' | 'server_clamped' = 'normal_after_zero'
    let oobAttempts = 0

    const sseServer = createServer((req: IncomingMessage, res: ServerResponse) => {
      const u = new URL(req.url ?? '/', 'http://127.0.0.1')
      if (u.pathname.endsWith('/events/stream')) {
        const afterId = u.searchParams.get('after_id') ?? ''
        const lastEventIdHeader = String(req.headers['last-event-id'] ?? '')
        sseRequests.push({ afterId, lastEventIdHeader })
        res.writeHead(200, {
          'Content-Type': 'text/event-stream; charset=utf-8',
          'Cache-Control': 'no-cache',
          Connection: 'keep-alive',
        })
        if (sseMode === 'normal_after_zero') {
          res.write(`event: connected\ndata: ${JSON.stringify({ env_scope: 'demo', hub_instance_id: 'agent-center:demo', after_id: Number(afterId), max_event_id: 405 })}\n\n`)
          if (Number(afterId) < 404) {
            res.write(`id: 404\nevent: roam.wake\ndata: ${JSON.stringify({
              id: 404,
              event_id: 'roam_wake:roam_live_404',
              type: 'roam.wake',
              env_scope: 'demo',
              payload: {
                roam_id: 'roam_live_404',
                roam_token: 'rhtk_live_404',
                profile_id: 'wpool_30',
                agent_kind: 'worker',
                deadline_at: new Date(Date.now() + 20 * 60_000).toISOString(),
              },
            })}\n\n`)
          }
          res.end()
          return
        }
        if (sseMode === 'oob_no_clamp') {
          oobAttempts++
          res.write(`event: connected\ndata: ${JSON.stringify({ env_scope: 'demo', hub_instance_id: 'agent-center:demo', after_id: Number(afterId), max_event_id: 405 })}\n\n`)
          if (Number(afterId) === 0) {
            res.write(`id: 405\nevent: roam.wake\ndata: ${JSON.stringify({
              id: 405,
              event_id: 'roam_wake:roam_recovered_405',
              type: 'roam.wake',
              env_scope: 'demo',
              payload: {
                roam_id: 'roam_recovered_405',
                roam_token: 'rhtk_recovered_405',
                profile_id: 'wpool_30',
                agent_kind: 'worker',
                deadline_at: new Date(Date.now() + 20 * 60_000).toISOString(),
              },
            })}\n\n`)
            res.end()
          }
          // Intentionally keep 1st (after_id=520) stream open so test proves D aborts it immediately without waiting!
          return
        }
        if (sseMode === 'server_clamped') {
          res.write(`event: connected\ndata: ${JSON.stringify({
            env_scope: 'demo',
            hub_instance_id: 'agent-center:demo',
            after_id: 0,
            requested_after_id: Number(afterId),
            max_event_id: 405,
            cursor_reset: true,
          })}\n\n`)
          res.write(`id: 406\nevent: roam.cancel\ndata: ${JSON.stringify({
            id: 406,
            event_id: 'roam_cancel:roam_clamped_406',
            type: 'roam.cancel',
            env_scope: 'demo',
            payload: { roam_id: 'roam_nonexistent_406', profile_id: 'wpool_30', agent_kind: 'worker', reason: 'timeout' },
          })}\n\n`)
          res.end()
          return
        }
      }
      const chunks: Buffer[] = []
      req.on('data', c => chunks.push(c))
      req.on('end', () => {
        let body: Record<string, unknown> = {}
        try { body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as Record<string, unknown> } catch { /* ignore */ }
        if (u.pathname.endsWith('/events') && body.action === 'ack') {
          ackedEventIds.push(String(body.event_id ?? ''))
          return sendJson(res, 200, { ok: true, acked: 1 })
        }
        if (u.pathname.endsWith('/org/worker-pool/sync') || u.pathname.endsWith('/roam/status')) {
          return sendJson(res, 200, { ok: true, profiles: [] })
        }
        return sendJson(res, 200, { ok: true })
      })
    })
    await new Promise<void>(r => sseServer.listen(0, '127.0.0.1', () => r()))
    cleanups.push(() => new Promise<void>(r => sseServer.close(() => r())))
    const ssePort = (sseServer.address() as { port: number }).port
    const sseBaseUrl = `http://127.0.0.1:${ssePort}/personal-assistant/center/v1`

    const store = new Store(join(dir, 'sse.sqlite'))
    cleanups.push(() => store.close())
    const client = new OpsApiClient({
      baseUrl: sseBaseUrl,
      token: 'ctl_sse_test_tok',
      envScope: 'demo',
      analysisHost: 'D-SSE-TEST',
      timeoutMs: 5000,
    })
    const leases = new WorkerLeaseManager(store, () => client)
    const archiver = new ContextArchiver(
      { agents: { get: () => undefined }, sessionController: { inspect: async () => ({ events: [] }) } } as never,
      leases,
    )
    const engine = new Engine({
      repo: store,
      scope: { scope: () => ({ listened: true, observed: true }) },
      policy: () => ({
        version: 'v1',
        paused: false,
        evalTimeoutMs: 60_000,
        gate: () => ({ admissible: false, reason: 'direct_only' }),
        revalidate: () => false,
        admitsInferred: () => false,
      }),
      assessor: { request: () => {}, release: () => {} },
      executor: { start: () => {}, deliver: () => {}, stop: () => {} },
      outbox: { send: () => ({ id: 'm1', status: 'queued', reused: false }), withdraw: () => {}, status: () => undefined },
    })
    const workerPool = new WorkerPoolManager({
      store,
      stateDir: dir,
      hostId: () => 'D-SSE-TEST',
      masterClient: () => client,
    })
    workerPool.saveProfile({
      poolWorkerId: 'wpool_30',
      defaultCode: 'Worker #30',
      displayName: 'Worker #30',
      poolState: 'idle',
      totalOrdersServed: 1,
      totalRoamsCompleted: 0,
      createdAt: new Date().toISOString(),
      updatedAt: new Date().toISOString(),
    })
    const wokenRoams: string[] = []
    const roamRunner = new RoamRunner({
      stateDir: dir,
      workerPool,
      masterClient: () => client,
      ensureRoamSession: async sid => { wokenRoams.push(sid) },
      promptRoamSession: async () => {},
      cancelRoamSession: async () => {},
    })
    const controller = new OpsWorkOrderController({
      store,
      engine,
      leases,
      archiver,
      workerPool,
      roamRunner,
      stateDir: dir,
      masterClient: () => client,
      config: () => ({
        baseUrl: sseBaseUrl,
        botToken: 'ctl_sse_test_tok',
        envScope: 'demo',
        analysisHost: 'D-SSE-TEST',
        autoClaimPool: false,
        pollSeconds: 15,
        controlPollSeconds: 5,
        cleanupWorkspaceOnClose: false,
        notifyArchiveDm: false,
        archiveNotifyRecipient: '',
      }),
      isTurnRunning: () => false,
      haltWorkerTurn: async () => {},
      killResidualJobs: async () => {},
    })

    // Case A: Exact production bug reproduction! `KV.ops.lastEventId = 520`, `controllerEventCursorByEnv('demo')` unset, `lastHubInstanceId = 'agent-center:demo'`
    store.set(KV.ops.lastEventId, 520)
    store.set(KV.ops.lastHubInstanceId, 'agent-center:demo')
    const resA = await runControllerSseAttempt({
      state: store,
      envScope: 'demo',
      client,
      opsController: controller,
      signal: new AbortController().signal,
    })
    expect(resA.immediateReconnect).toBe(false)
    expect(sseRequests[0]).toEqual({ afterId: '0', lastEventIdHeader: '' })
    expect(wokenRoams).toContain('roam-roam_live_404')
    expect(store.get(KV.ops.controllerEventCursorByEnv('demo'))).toBe(404)
    expect(ackedEventIds).toContain('roam_wake:roam_live_404')
    await roamRunner.stopAll('test_cleanup')

    // Case B: Out-of-bounds `controllerEventCursorByEnv('demo') = 520` when server reports `max_event_id = 405` without clamping -> aborts immediately & reconnects with after_id=0!
    sseMode = 'oob_no_clamp'
    store.set(KV.ops.controllerEventCursorByEnv('demo'), 520)
    const t0 = Date.now()
    const resB1 = await runControllerSseAttempt({
      state: store,
      envScope: 'demo',
      client,
      opsController: controller,
      signal: new AbortController().signal,
    })
    expect(Date.now() - t0).toBeLessThan(3_000)
    expect(resB1.immediateReconnect).toBe(true)
    expect(resB1.reason).toBe('cursor_exceeds_max_event_id')
    expect(store.get(KV.ops.controllerEventCursorByEnv('demo'))).toBe(0)
    expect(store.get(KV.ops.lastEventId)).toBe(0)

    const resB2 = await runControllerSseAttempt({
      state: store,
      envScope: 'demo',
      client,
      opsController: controller,
      signal: new AbortController().signal,
    })
    expect(resB2.immediateReconnect).toBe(false)
    expect(oobAttempts).toBe(2)
    expect(sseRequests.at(-1)).toEqual({ afterId: '0', lastEventIdHeader: '' })
    expect(wokenRoams).toContain('roam-roam_recovered_405')
    expect(store.get(KV.ops.controllerEventCursorByEnv('demo'))).toBe(405)
    await roamRunner.stopAll('test_cleanup')

    // Case C: Server-side `cursor_reset: true, after_id: 0` syncs local KV to 0 & processes stream on same connection without aborting!
    sseMode = 'server_clamped'
    store.set(KV.ops.controllerEventCursorByEnv('demo'), 999)
    const resC = await runControllerSseAttempt({
      state: store,
      envScope: 'demo',
      client,
      opsController: controller,
      signal: new AbortController().signal,
    })
    expect(resC.immediateReconnect).toBe(false)
    expect(store.get(KV.ops.controllerEventCursorByEnv('demo'))).toBe(406)
    expect(ackedEventIds).toContain('roam_cancel:roam_clamped_406')
  })

  it('safely drains historical controller backlog (stale/404 agent.invited, 409 archive, completed worker.stopped, expired roam.wake, orphan roam.cancel) without poison-pilling cursor or reviving dead orders', async () => {
    const ackedIds: string[] = []
    const h = await createTestHarness({
      handler: (call, res) => {
        if (call.path.endsWith('/events') && call.body.action === 'ack') {
          ackedIds.push(String(call.body.event_id ?? ''))
          sendJson(res, 200, { ok: true, acked: 1 })
          return true
        }
        if (call.path.includes('/WO-GONE-404/dispatch-worker')) {
          sendJson(res, 404, { ok: false, code: 'not_found', message: '工单已删除或不存在' })
          return true
        }
        if (call.path.includes('/WO-ARC-409/dispatch-worker')) {
          sendJson(res, 409, { ok: false, code: 'already_archived', message: '归档任务已完成' })
          return true
        }
        return false
      },
    })

    // Seed idle wpool_30 for fresh wake at the end of backlog
    h.workerPool.saveProfile({
      poolWorkerId: 'wpool_30',
      defaultCode: 'Worker #30',
      displayName: 'Worker #30',
      poolState: 'idle',
      totalOrdersServed: 1,
      totalRoamsCompleted: 0,
      createdAt: '2026-12-20T00:00:00.000Z',
      updatedAt: '2026-12-20T00:00:00.000Z',
    })

    // Seed an already-closed order (WO-CLOSED-OLD) & an already-completed lease (WO-COMP-OLD)
    const closedLease = seedLegacyLease(h.leases, {
      woId: 'WO-CLOSED-OLD',
      status: 'completed',
      updatedAt: '2026-12-24T12:00:00.000Z',
    })
    h.leases.updateControlStateByKey(closedLease.instanceKey!, { orderClosed: true })

    const backlogEvents = [
      // 1. Stale agent.invited older than local closed order -> skipped without reviving
      {
        seqId: 90,
        event: 'agent.invited',
        eventId: 'evt_90_stale_invite',
        hubInstanceId: 'agent-center:demo',
        envScope: 'demo',
        runId: '',
        workOrderId: 'WO-CLOSED-OLD',
        commandId: '',
        action: '',
        createdAt: '2026-12-20T08:00:00.000Z',
        data: { work_order_id: 'WO-CLOSED-OLD', issue_title: '历史已结案工单' },
      },
      // 2. Historical agent.invited returning 404 from T -> caught cleanly, MUST NOT poison-pill!
      {
        seqId: 120,
        event: 'agent.invited',
        eventId: 'evt_120_gone_404',
        hubInstanceId: 'agent-center:demo',
        envScope: 'demo',
        runId: '',
        workOrderId: 'WO-GONE-404',
        commandId: '',
        action: '',
        createdAt: '2026-12-21T08:00:00.000Z',
        data: { work_order_id: 'WO-GONE-404', issue_title: '已删除工单' },
      },
      // 3. Historical archive.knowledge_summary_required returning 409 -> caught cleanly!
      {
        seqId: 200,
        event: 'archive.knowledge_summary_required',
        eventId: 'evt_200_arc_409',
        hubInstanceId: 'agent-center:demo',
        envScope: 'demo',
        runId: '',
        workOrderId: 'WO-ARC-409',
        commandId: '',
        action: '',
        data: { work_order_id: 'WO-ARC-409', job_id: 'job_arc_409', env_scope: 'demo' },
      },
      // 4. Historical worker.stopped on an already-completed lease -> keeps status='completed'!
      {
        seqId: 300,
        event: 'worker.stopped',
        eventId: 'evt_300_stopped',
        hubInstanceId: 'agent-center:demo',
        envScope: 'demo',
        runId: closedLease.runId,
        workOrderId: 'WO-CLOSED-OLD',
        commandId: '',
        action: '',
        data: { work_order_id: 'WO-CLOSED-OLD', run_id: closedLease.runId },
      },
      // 5. Expired roam.wake (deadline_at already in the past) -> skipped cleanly, zero zombie session!
      {
        seqId: 404,
        event: 'roam.wake',
        eventId: 'evt_404_expired_roam',
        hubInstanceId: 'agent-center:demo',
        envScope: 'demo',
        runId: '',
        workOrderId: '',
        commandId: '',
        action: '',
        data: {
          roam_id: 'roam_expired_404',
          roam_token: 'rhtk_expired_404',
          profile_id: 'wpool_30',
          agent_kind: 'worker',
          deadline_at: new Date(Date.now() - 60_000).toISOString(),
        },
      },
      // 6. Orphan roam.cancel -> idempotent no-op, never throws!
      {
        seqId: 405,
        event: 'roam.cancel',
        eventId: 'evt_405_orphan_cancel',
        hubInstanceId: 'agent-center:demo',
        envScope: 'demo',
        runId: '',
        workOrderId: '',
        commandId: '',
        action: '',
        data: { roam_id: 'roam_expired_404', profile_id: 'wpool_30', agent_kind: 'worker', reason: 'timeout' },
      },
      // 7. Brand-new live roam.wake right after backlog -> MUST succeed immediately!
      {
        seqId: 406,
        event: 'roam.wake',
        eventId: 'evt_406_fresh_roam',
        hubInstanceId: 'agent-center:demo',
        envScope: 'demo',
        runId: '',
        workOrderId: '',
        commandId: '',
        action: '',
        data: {
          roam_id: 'roam_fresh_406',
          roam_token: 'rhtk_fresh_406',
          profile_id: 'wpool_30',
          agent_kind: 'worker',
          deadline_at: new Date(Date.now() + 20 * 60_000).toISOString(),
        },
      },
    ]

    for (const ev of backlogEvents) {
      const res = await h.controller.handleDirectedOrgEvent(null, ev)
      expect(res.handled).toBe(true)
      expect(res.acked).toBe(true)
    }

    // All 7 events ACKed cleanly and cursor reached 406!
    expect(ackedIds).toEqual(backlogEvents.map(e => e.eventId))
    expect(h.store.get(KV.ops.controllerEventCursorByEnv('demo'))).toBe(406)
    // Closed order was NEVER resurrected and kept status='completed'
    expect(h.leases.getByInstanceKey(closedLease.instanceKey!)?.status).toBe('completed')
    expect(h.calls.some(c => c.path.includes('WO-CLOSED-OLD/dispatch-worker'))).toBe(false)
    // Expired roam.wake did NOT launch; fresh roam_fresh_406 DID launch!
    expect(h.ensuredRoamSessions.map(s => s.sessionId)).toEqual(['roam-roam_fresh_406'])
    expect(h.roamRunner.getActiveSession('roam_fresh_406')).toBeDefined()
  })
})
