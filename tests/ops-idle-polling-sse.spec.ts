/**
 * Regression suite for "M致D-消除空闲态15秒全量轮询尖峰与回归SSE按需唤醒根治改造单.md":
 * 1. P0 Item 1: Zero 15s `work.detail` polling for standby Workers while their independent T SSE streams are healthy;
 *    lightweight query params (`include_files/events/checklist/plan/merged/runs=false`, `lite=true`, `since_revision`)
 *    on startup / SSE reconnect / low-frequency jittered safety-net catch-up; handles `unchanged=true` fast path.
 * 2. P0 Item 2: Permanent suppression (`orderClosed` + `restartCheckSuppressed`) for closed/merged/cancelled/archived/404
 *    work orders in `listRestartEligible()`; zero 15s polling of stopped leases while controller SSE is online;
 *    lightweight `include_runs=true` check on startup / reconnect; instant restart via SSE `agent.worker_restart_requested`.
 * 3. P0 Item 3: Zero periodic `work.archive_overview` polling in `watchSyncAndControl` & `watchControllerEvents`;
 *    explicit manual archive push events still handled, and `403/503 kb_summary_disabled` skipped silently without retry loops.
 * 4. P1 Item 4: Zero 15s `work.pool` polling while controller SSE is online; uses `stage=active` on startup/reconnect/fallback.
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import { mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { Store } from '../src/app/store.ts'
import { Engine, type Policy, type SourceScope } from '../src/core/index.ts'
import { KV } from '../src/kv.ts'
import { OpsApiClient } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager, leaseKeyOf } from '../src/ops/leases.ts'
import { OpsWorkOrderController, type OpsSourceConfig } from '../src/sources/ops.ts'

function sendJson(res: ServerResponse, status: number, payload: unknown): void {
  res.statusCode = status
  res.setHeader('Content-Type', 'application/json; charset=utf-8')
  res.end(JSON.stringify(payload))
}

interface RecordedReq {
  method: string
  path: string
  query: Record<string, string>
  body: Record<string, unknown>
}

describe('Eliminate 15s idle polling spikes & restore SSE-first on-demand wake (M-to-D root-cause fix)', () => {
  const cleanups: Array<() => Promise<void>> = []

  afterEach(async () => {
    while (cleanups.length) {
      await cleanups.pop()!().catch(() => {})
    }
  })

  async function createHarness(opts: {
    nowRef: { value: number }
    workerSseFallbackIntervalMs?: number
    workerSseFallbackJitterMaxMs?: number
    poolSseFallbackIntervalMs?: number
    handler: (req: RecordedReq, res: ServerResponse) => void
  }) {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-idle-sse-'))
    const requests: RecordedReq[] = []
    const server = createServer((req: IncomingMessage, res: ServerResponse) => {
      const chunks: Buffer[] = []
      req.on('data', c => chunks.push(c))
      req.on('end', () => {
        const raw = Buffer.concat(chunks).toString('utf8')
        let body: Record<string, unknown> = {}
        try { body = raw ? JSON.parse(raw) as Record<string, unknown> : {} } catch { /* ignore */ }
        const u = new URL(req.url ?? '/', 'http://127.0.0.1')
        const query: Record<string, string> = {}
        u.searchParams.forEach((v, k) => { query[k] = v })
        const rec: RecordedReq = {
          method: req.method ?? 'GET',
          path: u.pathname,
          query,
          body,
        }
        requests.push(rec)
        opts.handler(rec, res)
      })
    })
    await new Promise<void>(r => server.listen(0, '127.0.0.1', () => r()))
    const port = (server.address() as { port: number }).port
    const baseUrl = `http://127.0.0.1:${port}/personal-assistant/center/v1`

    const store = new Store(join(dir, 'orchestrator.sqlite'))
    const masterClient = new OpsApiClient({
      baseUrl,
      token: 't_ctrl_idle_test',
      envScope: 'demo',
      analysisHost: 'CLOUD-D-TEST',
      timeoutMs: 5000,
    })
    const leases = new WorkerLeaseManager(store, () => masterClient)
    const archiver = new ContextArchiver(
      { agents: { get: () => undefined }, sessionController: { inspect: async () => ({ events: [] }) } } as never,
      leases,
    )
    const delivered: Array<{ ticketId: string; text: string }> = []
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
      executor: {
        start: t => {
          const last = [...t.inputs].reverse().find(i => i.kind === 'trigger')
          const trig = last?.kind === 'trigger' ? store.triggers.get(last.triggerId) : store.triggers.get(t.origin.triggerId)
          delivered.push({ ticketId: t.id, text: trig?.text ?? '' })
        },
        deliver: t => {
          const last = [...t.inputs].reverse().find(i => i.kind === 'trigger')
          const trig = last?.kind === 'trigger' ? store.triggers.get(last.triggerId) : undefined
          delivered.push({ ticketId: t.id, text: trig?.text ?? '' })
        },
        stop: () => {},
      },
      outbox: { send: () => ({ id: 'm1', status: 'queued', reused: false }), withdraw: () => {}, status: () => undefined },
    })

    const cfg: OpsSourceConfig = {
      baseUrl,
      botToken: 't_ctrl_idle_test',
      envScope: 'demo',
      analysisHost: 'CLOUD-D-TEST',
      autoClaimPool: true,
      pollSeconds: 15,
      controlPollSeconds: 5,
      cleanupWorkspaceOnClose: false,
      notifyArchiveDm: false,
      archiveNotifyRecipient: '',
    }

    const warnings: string[] = []
    const controller = new OpsWorkOrderController({
      store,
      engine,
      leases,
      archiver,
      stateDir: dir,
      masterClient: () => masterClient,
      config: () => cfg,
      isTurnRunning: () => false,
      haltWorkerTurn: async () => {},
      killResidualJobs: async () => {},
      nowMs: () => opts.nowRef.value,
      workerSseFallbackIntervalMs: opts.workerSseFallbackIntervalMs,
      workerSseFallbackJitterMaxMs: opts.workerSseFallbackJitterMaxMs,
      poolSseFallbackIntervalMs: opts.poolSseFallbackIntervalMs,
      logger: {
        info: () => {},
        warn: (msg, ...args) => { warnings.push(`${msg} ${args.map(String).join(' ')}`) },
      },
    })

    cleanups.push(async () => {
      await new Promise<void>(r => server.close(() => r()))
      store.close()
      rmSync(dir, { recursive: true, force: true })
    })

    return { dir, requests, store, leases, engine, controller, delivered, warnings }
  }

  it('Items 1 & 4: produces ZERO work.detail and ZERO work.pool calls across 5 idle minutes when SSE is online, uses lightweight params + since_revision + stage=active, and catches up on reconnect', async () => {
    const nowRef = { value: 1_700_000_000_000 }
    let wo1BizRev = 42
    let wo1Unchanged = false
    let wo1Messages: Array<Record<string, unknown>> = []

    const h = await createHarness({
      nowRef,
      workerSseFallbackIntervalMs: 10 * 60_000,
      workerSseFallbackJitterMaxMs: 60_000,
      poolSseFallbackIntervalMs: 5 * 60_000,
      handler: (req, res) => {
        if (req.path.endsWith('/org/work-orders/pool')) {
          sendJson(res, 200, { ok: true, work_orders: [] })
          return
        }
        if (req.path.endsWith('/org/control-state')) {
          sendJson(res, 200, { ok: true, env_scope: 'demo', runs: [], pending_commands: [], pending_worker_tasks: [] })
          return
        }
        if (req.path.endsWith('/org/workers')) {
          sendJson(res, 200, { ok: true, env_scope: 'demo', workers: [] })
          return
        }
        if (req.path.includes('/org/work-orders/WO-')) {
          const woId = decodeURIComponent(req.path.split('/org/work-orders/')[1]!)
          if (woId === 'WO-IDLE-1' && wo1Unchanged && Number(req.query.since_revision) === wo1BizRev) {
            sendJson(res, 200, {
              ok: true,
              work_order_id: woId,
              unchanged: true,
              business_revision: wo1BizRev,
              stage: 'in_progress',
              status: 'in_progress',
              latest_message_seq: 12,
              active_hold: null,
              messages: [],
            })
            return
          }
          sendJson(res, 200, {
            ok: true,
            work_order: {
              work_order_id: woId,
              status: 'in_progress',
              stage: 'in_progress',
              business_revision: wo1BizRev,
              latest_message_seq: 10,
              active_hold: null,
              messages: woId === 'WO-IDLE-1' ? wo1Messages : [],
            },
          })
          return
        }
        sendJson(res, 200, { ok: true })
      },
    })

    // Seed 3 active standby Workers
    const activeLeases = []
    for (const i of [1, 2, 3]) {
      const woId = `WO-IDLE-${i}`
      const ticket = h.engine.dispatchDirect({
        id: `trig-idle-${i}`,
        source: 'ops',
        threads: [{ source: 'ops', id: woId }],
        actor: { source: 'ops', id: 'eng' },
        human: true,
        addressed: 'direct',
        at: new Date(nowRef.value).toISOString(),
        text: `init ${woId}`,
        channel: { source: 'ops', thread: `ops:${woId}`, address: { workOrderId: woId } },
        meta: { workOrderId: woId },
      }, { title: woId, scope: woId, worktreeName: woId, standby: true })
      const lease = h.leases.save({
        envScope: 'demo',
        woId,
        ticketId: ticket.id,
        leaseId: `wl-${i}`,
        workerActorId: `worker:${woId}:W1`,
        workerSuffix: 'W1',
        workerDisplayName: `DSH Worker #W1`,
        runId: `run-${i}`,
        workerToken: `t_wrk_tok_${i}`,
        workerRole: 'worker',
        divisionVersion: 1,
        protocolMode: 'legacy',
        tAdopted: true,
        status: 'active',
        expiresAt: new Date(nowRef.value + 3600_000).toISOString(),
        updatedAt: new Date(nowRef.value).toISOString(),
      })
      h.leases.bindTicket(woId, ticket.id, 'work', leaseKeyOf(lease))
      activeLeases.push(lease)
    }

    // Startup sync: runs once with stage=active and lightweight getWorkOrder params
    await h.controller.syncOnce()
    const startupPools = h.requests.filter(r => r.path.endsWith('/org/work-orders/pool'))
    expect(startupPools).toHaveLength(1)
    expect(startupPools[0]!.query.stage).toBe('active')

    const startupDetails = h.requests.filter(r => r.path.includes('/org/work-orders/WO-'))
    expect(startupDetails).toHaveLength(3)
    for (const d of startupDetails) {
      expect(d.query.include_messages).toBe('true')
      expect(d.query.include_files).toBe('false')
      expect(d.query.include_events).toBe('false')
      expect(d.query.include_checklist).toBe('false')
      expect(d.query.include_plan).toBe('false')
      expect(d.query.include_merged).toBe('false')
      expect(d.query.include_runs).toBe('false')
      expect(d.query.lite).toBe('true')
    }
    // Business revision persisted for next since_revision fast path
    expect(h.leases.getByInstanceKey(leaseKeyOf(activeLeases[0]!))?.lastBusinessRevision).toBe(42)

    // Controller SSE & all 3 Worker SSE streams come online
    h.controller.setControllerSseConnected(true)
    for (const l of activeLeases) h.controller.setWorkerSseConnected(leaseKeyOf(l), true)

    // Simulate 5 idle minutes (19 ticks x 15s = 285s < 5 min pool fallback & < 10 min worker fallback)
    h.requests.length = 0
    for (let tick = 0; tick < 19; tick++) {
      nowRef.value += 15_000
      await h.controller.syncOnce()
    }
    expect(h.requests.filter(r => r.path.includes('/org/work-orders/WO-'))).toHaveLength(0)
    expect(h.requests.filter(r => r.path.endsWith('/org/work-orders/pool'))).toHaveLength(0)
    expect(h.requests.filter(r => r.path.includes('/archive/overview'))).toHaveLength(0)

    // Simulate Worker 1 SSE disconnect + reconnect catch-up using since_revision=42 -> unchanged=true fast path!
    wo1Unchanged = true
    const l1Key = leaseKeyOf(activeLeases[0]!)
    h.controller.setWorkerSseConnected(l1Key, false)
    h.controller.setWorkerSseConnected(l1Key, true)
    await h.controller.syncWorkOrderMessagesAndHold(h.leases.getByInstanceKey(l1Key)!)
    const reconnectDetails = h.requests.filter(r => r.path.endsWith('/org/work-orders/WO-IDLE-1'))
    expect(reconnectDetails).toHaveLength(1)
    expect(reconnectDetails[0]!.query.since_revision).toBe('42')
    expect(h.store.get(KV.ops.lastSeqByInstance(l1Key))).toBe(12)

    // Simulate offline mention missed during disconnect -> next reconnect catch-up delivers it!
    wo1Unchanged = false
    wo1BizRev = 43
    wo1Messages = [{
      seq: 13,
      sender_actor_id: 'human:eng-1',
      sender_name: '王工',
      sender_type: 'human',
      text: '@DSH Worker 帮我看下现场报错',
      mentions: [{ actor_id: 'worker:WO-IDLE-1:W1' }],
    }]
    const deliveredCount = await h.controller.syncWorkOrderMessagesAndHold(h.leases.getByInstanceKey(l1Key)!)
    expect(deliveredCount).toBe(1)
    expect(h.leases.getByInstanceKey(l1Key)?.lastBusinessRevision).toBe(43)
    expect(h.delivered.some(d => d.text.includes('帮我看下现场报错'))).toBe(true)

    // Advance clock past 5 min pool fallback -> pool refreshes once with stage=active, workers still skipped (<10m)
    h.requests.length = 0
    nowRef.value += 5 * 60_000 + 1_000
    await h.controller.syncOnce()
    expect(h.requests.filter(r => r.path.endsWith('/org/work-orders/pool'))).toHaveLength(1)
    expect(h.requests.filter(r => r.path.includes('/org/work-orders/WO-'))).toHaveLength(0)

    // Advance clock past 10m + 60s max jitter -> safety-net worker catch-up runs once with lightweight params
    h.requests.length = 0
    nowRef.value += 11 * 60_000
    await h.controller.syncOnce()
    expect(h.requests.filter(r => r.path.includes('/org/work-orders/WO-'))).toHaveLength(3)
  })

  it('Item 2: permanently suppresses closed/merged/cancelled/archived/404 orders in listRestartEligible and skips stopped-lease polling while controller SSE is online', async () => {
    const nowRef = { value: 1_700_000_000_000 }
    const orderStatusByWo = new Map<string, string | 404>([
      ['WO-CLOSED-1', 'closed'],
      ['WO-MERGED-2', 'merged'],
      ['WO-CANCEL-3', 'cancelled'],
      ['WO-ARCH-4', 'archived'],
      ['WO-GONE-5', 404],
      ['WO-OPEN-STOPPED-6', 'in_progress'],
    ])
    let restartedRunForOpen = false

    const h = await createHarness({
      nowRef,
      handler: (req, res) => {
        if (req.path.endsWith('/org/work-orders/pool')) {
          sendJson(res, 200, { ok: true, work_orders: [] })
          return
        }
        if (req.path.endsWith('/org/control-state')) {
          sendJson(res, 200, { ok: true, env_scope: 'demo', runs: [], pending_commands: [], pending_worker_tasks: [] })
          return
        }
        if (req.path.endsWith('/org/workers')) {
          sendJson(res, 200, { ok: true, env_scope: 'demo', workers: [] })
          return
        }
        if (req.path.includes('/dispatch-worker')) {
          sendJson(res, 200, {
            ok: true,
            lease_id: 'wl-restarted-6',
            instance_id: 'ins-restarted-6',
            work_order_id: 'WO-OPEN-STOPPED-6',
            run_id: 'run-new-6',
            round_no: 2,
            worker_actor_id: 'worker:WO-OPEN-STOPPED-6:W1',
            worker_suffix: 'W1',
            worker_display_name: 'DSH Worker #W1',
            worker_role: 'worker',
            status: 'active',
            worker_token: 't_wrk_restarted_6',
            expires_at: new Date(nowRef.value + 3600_000).toISOString(),
          })
          return
        }
        if (req.path.includes('/org/work-orders/WO-')) {
          const woId = decodeURIComponent(req.path.split('/org/work-orders/')[1]!)
          const st = orderStatusByWo.get(woId)
          if (st === 404) {
            sendJson(res, 404, { code: 'not_found', detail: 'work order deleted' })
            return
          }
          sendJson(res, 200, {
            ok: true,
            work_order: {
              work_order_id: woId,
              status: st ?? 'in_progress',
              stage: st ?? 'in_progress',
              runs: woId === 'WO-OPEN-STOPPED-6' && restartedRunForOpen
                ? [{ run_id: 'run-new-6', status: 'running', round_no: 2, agent_actor_id: 'worker:WO-OPEN-STOPPED-6:W1', started_by: 'human:eng' }]
                : [],
            },
          })
          return
        }
        sendJson(res, 200, { ok: true })
      },
    })

    for (const woId of orderStatusByWo.keys()) {
      h.leases.save({
        envScope: 'demo',
        woId,
        ticketId: `tk-${woId}`,
        leaseId: `wl-${woId}`,
        workerActorId: `worker:${woId}:W1`,
        workerSuffix: 'W1',
        workerDisplayName: 'DSH Worker #W1',
        runId: `run-old-${woId}`,
        roundNo: 1,
        workerToken: '',
        workerRole: 'worker',
        divisionVersion: 1,
        status: 'stopped',
        expiresAt: new Date(nowRef.value + 3600_000).toISOString(),
        updatedAt: new Date(nowRef.value).toISOString(),
      })
    }

    expect(h.leases.listRestartEligible('demo')).toHaveLength(6)

    // First startup reconcile checks all 6 ONCE with lightweight include_runs=true, permanently suppressing the 5 terminal/404 ones!
    await h.controller.reconcileAfterReconnect()
    const detailReqs = h.requests.filter(r => r.path.includes('/org/work-orders/WO-'))
    expect(detailReqs).toHaveLength(6)
    for (const d of detailReqs) {
      expect(d.query.include_messages).toBe('false')
      expect(d.query.include_files).toBe('false')
      expect(d.query.include_events).toBe('false')
      expect(d.query.include_checklist).toBe('false')
      expect(d.query.include_plan).toBe('false')
      expect(d.query.include_merged).toBe('false')
      expect(d.query.include_runs).toBe('true')
      expect(d.query.lite).toBe('true')
    }

    // ONLY the 1 non-terminal stopped order remains in listRestartEligible()!
    const remaining = h.leases.listRestartEligible('demo')
    expect(remaining.map(r => r.woId)).toEqual(['WO-OPEN-STOPPED-6'])
    for (const closedWo of ['WO-CLOSED-1', 'WO-MERGED-2', 'WO-CANCEL-3', 'WO-ARCH-4', 'WO-GONE-5']) {
      const saved = h.leases.listByWo(closedWo, 'demo')[0]!
      expect(saved.orderClosed).toBe(true)
      expect(saved.restartCheckSuppressed).toBe(true)
    }

    // With controller SSE online, repeated syncOnce ticks issue ZERO work.detail calls even for WO-OPEN-STOPPED-6!
    h.controller.setControllerSseConnected(true)
    h.requests.length = 0
    for (let i = 0; i < 10; i++) {
      nowRef.value += 15_000
      await h.controller.syncOnce()
    }
    expect(h.requests.filter(r => r.path.includes('/org/work-orders/WO-'))).toHaveLength(0)

    // Even when controller SSE goes offline and syncOnce falls back, closed/404 orders are STILL 0!
    h.controller.setControllerSseConnected(false)
    h.requests.length = 0
    await h.controller.syncOnce()
    const offlineStoppedReqs = h.requests.filter(r => r.path.includes('/org/work-orders/WO-'))
    expect(offlineStoppedReqs.map(r => r.path)).toEqual(['/personal-assistant/center/v1/org/work-orders/WO-OPEN-STOPPED-6'])

    // On SSE reconnect after an offline restart click, reconcileAfterReconnect detects the new run and restarts only WO-OPEN-STOPPED-6!
    restartedRunForOpen = true
    h.requests.length = 0
    await h.controller.reconcileAfterReconnect()
    expect(h.requests.some(r => r.path.endsWith('/org/work-orders/WO-OPEN-STOPPED-6'))).toBe(true)
    expect(h.requests.some(r => r.path.includes('WO-CLOSED-1'))).toBe(false)
    expect(h.leases.listActive('demo').some(r => r.woId === 'WO-OPEN-STOPPED-6')).toBe(true)
  })

  it('Item 3: removes periodic reconcilePendingArchives from background loops and silently skips 403/503 kb_summary_disabled on explicit archive push events', async () => {
    const opsSrc = readFileSync(join(import.meta.dirname, '..', 'src', 'sources', 'ops.ts'), 'utf8')
    const watchCtrlSection = opsSrc.slice(opsSrc.indexOf('async function watchControllerEvents('), opsSrc.indexOf('async function watchWorkerEventStreams('))
    const watchSyncSection = opsSrc.slice(opsSrc.indexOf('async function watchSyncAndControl('))
    expect(watchCtrlSection).not.toContain('reconcilePendingArchives')
    expect(watchSyncSection).not.toContain('reconcilePendingArchives')

    const nowRef = { value: 1_700_000_000_000 }
    const h = await createHarness({
      nowRef,
      handler: (req, res) => {
        if (req.path.includes('/dispatch-worker') && req.body.worker_role === 'kb_summary') {
          sendJson(res, 403, { code: 'kb_summary_disabled', detail: 'Knowledge summary is disabled globally' })
          return
        }
        sendJson(res, 200, { ok: true })
      },
    })

    // Explicit SSE push event when M has OPS_KB_SUMMARY_ENABLED=0 -> logs warning and skips cleanly without throwing!
    await expect(h.controller.handleArchiveSummaryEvent({
      work_order_id: 'WO-KB-OFF-1',
      job_id: 'arc-kb-off-1',
      env_scope: 'demo',
      issue_title: '测试屏蔽单',
    })).resolves.toBeUndefined()
    expect(h.store.get(KV.ops.activeArchiveJobByWo('WO-KB-OFF-1'))).toBeUndefined()
    expect(h.warnings.some(w => w.includes('Knowledge summary disabled'))).toBe(true)
    expect(h.requests.filter(r => r.path.includes('/archive/overview'))).toHaveLength(0)
  })
})
