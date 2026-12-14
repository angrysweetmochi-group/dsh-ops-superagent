/** Task 6 E2E tests: OpsWorkOrderSource full lifecycle against in-process localhost Mock ops-api. */
import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { Store } from '../src/app/store.ts'
import { Engine, liveTicket, type Policy, type SourceScope } from '../src/core/index.ts'
import { ticketExecution } from '../src/executor/dsh.ts'
import { resolveWorkOrderFolderName, sanitizeFolderSegment } from '../src/infra/environment.ts'
import { OpsApiClient } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager } from '../src/ops/leases.ts'
import { OpsWorkOrderController, type OpsSourceConfig } from '../src/sources/ops.ts'

interface MockOrder {
  work_order_id: string
  folder_key?: string
  issue_title: string
  stage: string
  status: string
  is_demo: number
  active_hold?: { status: string; reason?: string } | null
  runs?: Array<Record<string, unknown>>
  messages: Array<{ seq: number; sender_actor_id: string; sender_type: string; sender_name: string; text: string; created_at: string }>
}

describe('Task 6: OpsWorkOrderSource full lifecycle (pool, messages, hold vs pause, stop/restart, kb_summary)', () => {
  const dirs: string[] = []
  const stores: Store[] = []
  const servers: Server[] = []

  afterEach(async () => {
    for (const srv of servers.splice(0)) {
      srv.closeAllConnections?.()
      await new Promise<void>(resolve => srv.close(() => resolve()))
    }
    for (const s of stores.splice(0)) s.close()
    for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true })
  })

  async function createHarness(configOverrides: Partial<OpsSourceConfig> = {}) {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-ops-e2e-'))
    dirs.push(dir)
    const store = new Store(join(dir, 'orchestrator.sqlite'))
    stores.push(store)

    const orders = new Map<string, MockOrder>()
    const archiveJobs: Array<Record<string, unknown>> = []
    const pendingByActor = new Map<string, Array<Record<string, unknown>>>()
    const runsByActor = new Map<string, Array<Record<string, unknown>>>()
    const log = {
      masterClaims: 0,
      masterJoins: 0,
      dispatches: [] as Array<{ woId: string; body: Record<string, unknown> }>,
      acks: [] as Array<{ runId: string; body: Record<string, unknown> }>,
      archives: [] as Array<{ woId: string; body: Record<string, unknown> }>,
      kbSubmits: [] as Array<{ woId: string; body: Record<string, unknown> }>,
    }
    let leaseSeq = 0

    const srv = createServer((req: IncomingMessage, res: ServerResponse) => {
      const chunks: Buffer[] = []
      req.on('data', c => chunks.push(c as Buffer))
      req.on('end', () => {
        const raw = Buffer.concat(chunks).toString('utf8')
        const body = raw ? JSON.parse(raw) as Record<string, unknown> : {}
        const url = new URL(req.url ?? '/', 'http://127.0.0.1')
        const path = url.pathname.replace(/^\/machine-hub\/v2/, '')
        const token = String(req.headers['x-bot-token'] ?? '')
        const json = (status: number, data: unknown) => {
          res.writeHead(status, { 'content-type': 'application/json' })
          res.end(JSON.stringify(data))
        }

        if (path === '/v3/work-orders/pool') {
          const workOrders = [...orders.values()].filter(o => o.status !== 'closed').map(o => ({
            work_order_id: o.work_order_id,
            ...(o.folder_key ? { folder_key: o.folder_key } : {}),
            issue_title: o.issue_title,
            stage: o.stage,
            status: o.status,
            is_demo: o.is_demo,
          }))
          return json(200, { ok: true, scope: 'pool', work_orders: workOrders })
        }

        const claimMatch = /^\/v3\/work-orders\/([^/]+)\/claim$/.exec(path)
        if (claimMatch) { log.masterClaims++; return json(200, { ok: true }) }
        const joinMatch = /^\/v3\/work-orders\/([^/]+)\/join$/.exec(path)
        if (joinMatch) { log.masterJoins++; return json(200, { ok: true }) }

        const dispMatch = /^\/v3\/work-orders\/([^/]+)\/dispatch-worker$/.exec(path)
        if (dispMatch) {
          const woId = decodeURIComponent(dispMatch[1]!)
          log.dispatches.push({ woId, body })
          leaseSeq++
          const role = body.worker_role === 'kb_summary' ? 'kb_summary' : 'worker'
          const suffix = String(body.worker_suffix || (role === 'kb_summary' ? (body.reuse_existing ? 'W1' : `KB${leaseSeq}`) : `W${leaseSeq}`))
          const runId = role === 'kb_summary' ? '' : String(body.target_run_id || `run-${woId}-${suffix}-${leaseSeq}`)
          const actorId = `worker:${woId}:${suffix}`
          const tok = `opsworker_${woId}_${suffix}_${leaseSeq}`
          if (runId) {
            runsByActor.set(tok, [{ run_id: runId, work_order_id: woId, agent_actor_id: actorId, status: 'running', division_version: 1 }])
          }
          // Exact live ops-api v3.1.0 response: flat lease fields + worker_token_once + run: null in kb_summary mode
          return json(200, {
            ok: true,
            lease_id: `wl-${leaseSeq}`,
            work_order_id: woId,
            run_id: runId,
            worker_actor_id: actorId,
            worker_suffix: suffix,
            worker_display_name: `DSH SuperAgent #${suffix}`,
            worker_role: role,
            status: 'active',
            expires_at: new Date(Date.now() + 3600_000).toISOString(),
            worker_token_once: tok,
            division_version: 1,
            run: role === 'kb_summary' ? null : { run_id: runId, division_version: 1 },
          })
        }

        const woMatch = /^\/v3\/work-orders\/([^/]+)$/.exec(path)
        if (woMatch && req.method === 'GET') {
          const woId = decodeURIComponent(woMatch[1]!)
          const order = orders.get(woId)
          if (!order) return json(404, { detail: { code: 'not_found', message: 'not found' } })
          const afterSeq = Number(url.searchParams.get('after_seq') ?? '0')
          // Exact live ops-api v3.1.0 response: messages nested inside work_order
          return json(200, {
            ok: true,
            work_order: {
              work_order_id: order.work_order_id,
              ...(order.folder_key ? { folder_key: order.folder_key } : {}),
              issue_title: order.issue_title,
              stage: order.stage,
              status: order.status,
              active_hold: order.active_hold ?? null,
              runs: order.runs ?? [],
              messages: order.messages.filter(m => m.seq > afterSeq),
            },
          })
        }

        if (path === '/v3/agent/control-state') {
          return json(200, {
            ok: true,
            env_scope: 'prod',
            hub_instance_id: 'hub-mock',
            agent_actor_id: token.startsWith('opsworker_') ? 'worker' : 'bot:resolver',
            runs: runsByActor.get(token) ?? [],
            pending_commands: pendingByActor.get(token) ?? [],
          })
        }

        const ackMatch = /^\/v3\/agent\/runs\/([^/]+)\/ack$/.exec(path)
        if (ackMatch) {
          if (body.status !== 'paused' && body.status !== 'stopped') {
            return json(422, { detail: 'V3AgentAckRequest.status only accepts paused|stopped' })
          }
          const runId = decodeURIComponent(ackMatch[1]!)
          log.acks.push({ runId, body })
          pendingByActor.set(token, [])
          return json(200, { ok: true })
        }

        const ctxMatch = /^\/v3\/work-orders\/([^/]+)\/worker-context$/.exec(path)
        if (ctxMatch && req.method === 'POST') {
          if (!['hold', 'archive', 'handoff', 'manual'].includes(String(body.checkpoint_reason ?? ''))) {
            return json(422, { detail: 'V3WorkerContextArchiveRequest.checkpoint_reason must be hold|archive|handoff|manual' })
          }
          log.archives.push({ woId: decodeURIComponent(ctxMatch[1]!), body })
          return json(200, { ok: true })
        }

        const kbMatch = /^\/v3\/work-orders\/([^/]+)\/knowledge-summary$/.exec(path)
        if (kbMatch) {
          log.kbSubmits.push({ woId: decodeURIComponent(kbMatch[1]!), body })
          return json(200, { ok: true })
        }

        if (path === '/v3/archive/overview') {
          return json(200, { ok: true, jobs: archiveJobs })
        }

        return json(404, { detail: { code: 'unknown', message: path } })
      })
    })
    servers.push(srv)
    await new Promise<void>(resolve => srv.listen(0, '127.0.0.1', () => resolve()))
    const port = (srv.address() as { port: number }).port
    const baseUrl = `http://127.0.0.1:${port}/machine-hub/v2`

    const masterClient = new OpsApiClient({
      baseUrl,
      token: 'opsbot_master_e2e_12345',
      envScope: 'prod',
      analysisHost: 'AG-07',
    })
    const leases = new WorkerLeaseManager(store, () => masterClient)
    const fakeEvents = [{ type: 'user/message', data: { role: 'user', content: [{ type: 'text', text: '现场机台报定位偏移' }] } }]
    const fakeCtx = {
      agents: { get: () => ({ session: { snapshotEvents: () => fakeEvents } }) },
      sessionController: { inspect: async () => ({ events: fakeEvents }) },
    }
    const archiver = new ContextArchiver(fakeCtx as never, leases)

    const started: string[] = []
    const delivered: string[] = []
    const halted: Array<{ ticketId: string; reason: string }> = []
    const killedJobs: string[] = []
    const activeTurns = new Set<string>()

    const strictPolicy: Policy = {
      version: 'v1',
      paused: false,
      evalTimeoutMs: 60_000,
      gate: () => ({ admissible: false, reason: 'not_allowed' }),
      revalidate: () => false,
      admitsInferred: () => false,
    }
    const scope: SourceScope = { scope: () => ({ listened: true, observed: true }) }
    const engine = new Engine({
      repo: store,
      scope,
      policy: () => strictPolicy,
      assessor: { request: () => {}, release: () => {} },
      executor: {
        start: t => { started.push(t.id); activeTurns.add(t.id) },
        deliver: t => { delivered.push(t.id); activeTurns.add(t.id) },
        stop: () => {},
      },
      prepareTicket: (ticket, outcome) => ({ ...ticket, execution: ticketExecution(ticket, outcome, store.settings(), dir) }),
      outbox: { send: () => ({ id: 'm', status: 'queued', reused: false }), withdraw: () => {}, status: () => undefined },
    })

    const cfg: OpsSourceConfig = {
      baseUrl,
      botToken: 'opsbot_master_e2e_12345',
      envScope: 'prod',
      analysisHost: 'AG-07',
      autoClaimPool: true,
      pollSeconds: 15,
      controlPollSeconds: 5,
      cleanupWorkspaceOnClose: true,
      ...configOverrides,
    }

    const controller = new OpsWorkOrderController({
      store,
      engine,
      leases,
      archiver,
      stateDir: dir,
      masterClient: () => masterClient,
      config: () => cfg,
      isTurnRunning: ticketId => activeTurns.has(ticketId),
      haltWorkerTurn: async (ticketId, reason) => {
        halted.push({ ticketId, reason })
        activeTurns.delete(ticketId)
      },
      killResidualJobs: async (ticketId) => { killedJobs.push(ticketId) },
    })

    return { dir, store, engine, leases, controller, orders, archiveJobs, pendingByActor, runsByActor, log, started, delivered, halted, killedJobs, activeTurns }
  }

  it('auto-dispatches open-pool work orders with #W1 (never master /claim or /join) and routes machine/human message deltas', async () => {
    const h = await createHarness()
    h.orders.set('WO-20261214-101', {
      work_order_id: 'WO-20261214-101',
      issue_title: '卷绕机007偏移',
      stage: 'open',
      status: 'open',
      is_demo: 0,
      messages: [
        { seq: 1, sender_actor_id: 'machine:019b', sender_type: 'machine', sender_name: '卷绕机007', text: '出现偏移报警', created_at: '2026-12-14T08:00:00Z' },
      ],
    })

    await h.controller.syncOnce()
    expect(h.log.masterClaims).toBe(0)
    expect(h.log.masterJoins).toBe(0)
    expect(h.log.dispatches).toHaveLength(1)
    expect(h.log.dispatches[0]!.woId).toBe('WO-20261214-101')
    const ticketId = h.leases.ticketIdFor('WO-20261214-101')!
    expect(ticketId).toBeTruthy()
    expect(h.started).toEqual([ticketId])

    // Simulate assignment running, then a new machine follow-up message arrives
    const ticket = h.store.tickets.get(ticketId)!
    h.engine.assignmentStarted(ticketId, ticket.assignments[0]!.id)
    h.orders.get('WO-20261214-101')!.messages.push({
      seq: 2,
      sender_actor_id: 'machine:019b',
      sender_type: 'machine',
      sender_name: '卷绕机007',
      text: '已补充上传原图',
      created_at: '2026-12-14T08:01:00Z',
    })
    await h.controller.syncOnce()
    expect(h.delivered).toContain(ticketId)
  })

  it('does NOT cancel in-flight turn on negotiated hold (checkpoints on idle), while immediately cancelling on agent.pause and waking on division_confirmed (Review Focus #3)', async () => {
    const h = await createHarness()
    h.orders.set('WO-20261214-102', {
      work_order_id: 'WO-20261214-102',
      issue_title: '模切机012误报',
      stage: 'in_progress',
      status: 'in_progress',
      is_demo: 0,
      messages: [],
    })
    await h.controller.syncOnce()
    const ticketId = h.leases.ticketIdFor('WO-20261214-102')!
    const lease = h.leases.get('WO-20261214-102')!
    const t = h.store.tickets.get(ticketId)!
    h.engine.assignmentStarted(ticketId, t.assignments[0]!.id)

    // 1) Negotiated hold while turn is still active -> must NOT halt turn immediately
    h.orders.get('WO-20261214-102')!.active_hold = { status: 'active', reason: '等待换料' }
    await h.controller.syncOnce()
    expect(h.halted).toHaveLength(0)
    expect(h.log.archives).toHaveLength(0)

    // Once turn naturally becomes idle -> checkpoint hold + kill residual jobs
    h.activeTurns.delete(ticketId)
    await h.controller.handleWorkerIdle(ticketId)
    expect(h.killedJobs).toContain(ticketId)
    expect(h.log.archives).toHaveLength(1)
    expect(h.log.archives[0]!.body.checkpoint_reason).toBe('hold')

    // 2) Hard agent.pause mid-turn -> immediately cancels turn, checkpoints 'hold' (schema-valid), and acks 'paused'
    h.activeTurns.add(ticketId)
    h.pendingByActor.set(lease.workerToken, [{
      command_id: 'cmd-pause-1',
      work_order_id: 'WO-20261214-102',
      run_id: lease.runId,
      command_type: 'pause',
      division_version: 1,
    }])
    await h.controller.pollActiveLeaseControls()
    expect(h.halted).toEqual([{ ticketId, reason: 'agent.pause' }])
    expect(h.log.archives).toHaveLength(2)
    expect(h.log.archives[1]!.body.checkpoint_reason).toBe('hold')
    expect(h.log.acks).toHaveLength(1)
    expect(h.log.acks[0]!.body.status).toBe('paused')
    expect(h.leases.get('WO-20261214-102')!.status).toBe('paused')

    // 3) agent.division_confirmed bumps divisionVersion and wakes the same worker-<ticketId>
    await h.controller.handleControlEvent({
      seqId: 50,
      event: 'agent.division_confirmed',
      hubInstanceId: 'hub-mock',
      envScope: 'prod',
      runId: lease.runId,
      workOrderId: 'WO-20261214-102',
      commandId: '',
      action: 'division_confirmed',
      divisionVersion: 2,
      data: { work_order_id: 'WO-20261214-102', run_id: lease.runId, division_version: 2, division_text: '先查相机标定' },
    })
    expect(h.leases.get('WO-20261214-102')!.divisionVersion).toBe(2)
    expect(h.leases.get('WO-20261214-102')!.status).toBe('active')
    expect(h.delivered).toContain(ticketId)

    // 4) Live division_version bump while already running (status=active) is also picked up by pollActiveLeaseControls
    h.runsByActor.set(lease.workerToken, [{ run_id: lease.runId, work_order_id: 'WO-20261214-102', agent_actor_id: lease.workerActorId, status: 'running', division_version: 3 }])
    await h.controller.pollActiveLeaseControls()
    expect(h.leases.get('WO-20261214-102')!.divisionVersion).toBe(3)
  })

  it('handles agent.stop -> remote restart reconciliation on unpatched ops-api, env_scope archive filtering, and deferred cleanup', async () => {
    const h = await createHarness()
    h.orders.set('WO-20261214-103', {
      work_order_id: 'WO-20261214-103',
      issue_title: '贴标机异常',
      stage: 'in_progress',
      status: 'in_progress',
      is_demo: 0,
      messages: [],
    })
    await h.controller.syncOnce()
    const ticketId = h.leases.ticketIdFor('WO-20261214-103')!
    const lease1 = h.leases.get('WO-20261214-103')!

    // Engineer stops #W1 -> checkpoints 'archive' (schema-valid) and stops Ticket
    await h.controller.handleControlEvent({
      seqId: 60,
      event: 'agent.stop',
      hubInstanceId: 'hub-mock',
      envScope: 'prod',
      runId: lease1.runId,
      workOrderId: 'WO-20261214-103',
      commandId: 'cmd-stop-1',
      action: 'stop',
      data: { work_order_id: 'WO-20261214-103', run_id: lease1.runId, command_id: 'cmd-stop-1' },
    })
    expect(h.leases.get('WO-20261214-103')!.status).toBe('stopped')
    expect(h.log.archives.at(-1)!.body.checkpoint_reason).toBe('archive')
    expect(liveTicket(h.store.tickets.get(ticketId)!)).toBe(false)

    // Unpatched ops-api: engineer clicks Restart without emitting master SSE event -> syncOnce detects new running run_id on work_order.runs!
    h.orders.get('WO-20261214-103')!.runs = [{
      run_id: 'run-restarted-w1',
      agent_actor_id: lease1.workerActorId,
      status: 'running',
      division_version: 2,
    }]
    await h.controller.syncOnce()
    expect(h.leases.get('WO-20261214-103')!.status).toBe('active')
    expect(h.leases.get('WO-20261214-103')!.divisionVersion).toBe(2)
    expect(liveTicket(h.store.tickets.get(ticketId)!)).toBe(true)

    // Now stop again and close -> mandatory archive.knowledge_summary_required wakes the SAME worker-<ticketId> in kb_summary mode
    h.engine.stopTicket(ticketId, 'engineer_stop')
    await h.controller.handleArchiveSummaryEvent({
      work_order_id: 'WO-20261214-103',
      job_id: 'arc-103',
      env_scope: 'prod',
      issue_title: '贴标机异常',
      closure_summary: '更换传感器后正常',
    })
    expect(h.leases.get('WO-20261214-103')!.workerRole).toBe('kb_summary')
    expect(liveTicket(h.store.tickets.get(ticketId)!)).toBe(true)

    // Completing kb_summary while turn is active defers workspace cleanup until handleWorkerIdle AND persists kbCompletedByJob
    const woWorkDir = join(h.dir, 'work', 'wo-20261214-103')
    mkdirSync(woWorkDir, { recursive: true })
    writeFileSync(join(woWorkDir, 'note.txt'), 'tmp')
    h.activeTurns.add(ticketId)
    await h.controller.markArchiveJobCompleted('WO-20261214-103', woWorkDir)
    expect(existsSync(woWorkDir)).toBe(true)
    h.activeTurns.delete(ticketId)
    await h.controller.handleWorkerIdle(ticketId)
    expect(existsSync(woWorkDir)).toBe(false)

    // /v3/archive/overview filters strictly by env_scope: demo job is REJECTED in prod, completed arc-103 is skipped, pure-human prod arc-204 spawns #KB1!
    h.archiveJobs.push(
      { job_id: 'arc-103', work_order_id: 'WO-20261214-103', issue_title: '贴标机异常', env_scope: 'prod', kb_summary_status: 'dispatched' },
      { job_id: 'arc-demo-999', work_order_id: 'WO-DEMO-999', issue_title: '演示单禁止混入生产', env_scope: 'demo', kb_summary_status: 'dispatched' },
      { job_id: 'arc-204', work_order_id: 'WO-20261214-204', folder_key: 'WO-20261214-204__人工__纯人工处理单', issue_title: '纯人工处理单', env_scope: 'prod', kb_summary_status: 'dispatched' },
    )
    const reconciled = await h.controller.reconcilePendingArchives()
    expect(reconciled).toBe(1)
    expect(h.leases.ticketIdFor('WO-DEMO-999')).toBeUndefined()
    const kbTicketId = h.leases.ticketIdFor('WO-20261214-204')
    expect(kbTicketId).toBeTruthy()
    expect(h.leases.get('WO-20261214-204')!.workerRole).toBe('kb_summary')
    const kbTicket = h.store.tickets.get(kbTicketId!)!
    expect(kbTicket.execution?.name).toBe('WO-20261214-204__人工__纯人工处理单')
    expect(kbTicket.execution?.directory).toBe(join(h.dir, 'work', 'WO-20261214-204__人工__纯人工处理单'))
  })

  it('aligns DSH session workspace folder name 1:1 with ops-api server folder_key (no lowercase or hash suffix)', async () => {
    const h = await createHarness()
    const serverFolderKey = 'WO-20261212-003__PYCCD__极耳翻折漏检'
    h.orders.set('WO-20261212-003', {
      work_order_id: 'WO-20261212-003',
      folder_key: serverFolderKey,
      issue_title: '极耳翻折漏检',
      stage: 'open',
      status: 'open',
      is_demo: 0,
      messages: [],
    })

    await h.controller.syncOnce()
    const ticketId = h.leases.ticketIdFor('WO-20261212-003')!
    const ticket = h.store.tickets.get(ticketId)!
    expect(ticket.execution?.name).toBe(serverFolderKey)
    expect(ticket.execution?.directory).toBe(join(h.dir, 'work', serverFolderKey))

    // Sanitizer matches ops-api vault.py rules (Windows reserved names, traversal, fallback to exact woId)
    expect(resolveWorkOrderFolderName(undefined, 'WO-20261214-009')).toBe('WO-20261214-009')
    expect(resolveWorkOrderFolderName('WO-20261212-005__第三方-MES客户端__条码接口504超时', 'WO-20261212-005'))
      .toBe('WO-20261212-005__第三方-MES客户端__条码接口504超时')
    expect(sanitizeFolderSegment('CON', 110, 'WO')).toBe('WO')
    expect(sanitizeFolderSegment('../bad/path:name*', 110, 'WO')).toBe('bad_path_name')
  })
})
