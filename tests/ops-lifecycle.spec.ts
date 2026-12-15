/** Task 6 E2E tests: OpsWorkOrderSource full lifecycle against in-process localhost Mock ops-api. */
import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { Store } from '../src/app/store.ts'
import { opsWorkerTools } from '../src/app/tools/ops-worker.ts'
import { Engine, liveTicket, type Policy, type SourceScope } from '../src/core/index.ts'
import { ticketExecution } from '../src/executor/dsh.ts'
import { resolveWorkOrderFolderName, sanitizeFolderSegment } from '../src/infra/environment.ts'
import { OpsApiClient } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager } from '../src/ops/leases.ts'
import { OpsWorkOrderController, isMentionTargetingLease, parseMessageMentions, type OpsSourceConfig } from '../src/sources/ops.ts'

interface MockOrder {
  work_order_id: string
  folder_key?: string
  issue_title: string
  source_app?: string
  external_ref?: string
  stage: string
  status: string
  is_demo: number
  active_hold?: { status: string; reason?: string } | null
  runs?: Array<Record<string, unknown>>
  messages: Array<{
    seq: number
    sender_actor_id: string
    sender_type: string
    sender_name: string
    text: string
    created_at: string
    mentions?: Array<{ kind: string; id: string; display_name?: string }>
  }>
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
      heartbeats: [] as Array<{ runId: string; body: Record<string, unknown> }>,
      acks: [] as Array<{ runId: string; body: Record<string, unknown> }>,
      archives: [] as Array<{ woId: string; body: Record<string, unknown> }>,
      kbSubmits: [] as Array<{ woId: string; body: Record<string, unknown> }>,
    }
    const ackOverrideStatusByRun = new Map<string, { status: number; code: string }>()
    const heartbeatOverrideByRun = new Map<string, { status: number; code: string; control_state?: string }>()
    const progressOverrideByRun = new Map<string, { status: number; code: string }>()
    const runStateByRun = new Map<string, Record<string, unknown>>()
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
            ...(o.source_app ? { source_app: o.source_app } : {}),
            ...(o.external_ref ? { external_ref: o.external_ref } : {}),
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
              ...(order.source_app ? { source_app: order.source_app } : {}),
              ...(order.external_ref ? { external_ref: order.external_ref } : {}),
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

        const hbMatch = /^\/v3\/agent\/runs\/([^/]+)\/heartbeat$/.exec(path)
        if (hbMatch) {
          const runId = decodeURIComponent(hbMatch[1]!)
          const ov = heartbeatOverrideByRun.get(runId)
          if (ov) {
            return json(ov.status, { detail: { code: ov.code, control_state: ov.control_state ?? 'pause_requested', message: ov.code } })
          }
          log.heartbeats.push({ runId, body })
          return json(200, { ok: true, run: { run_id: runId, status: 'running', liveness_state: 'active' } })
        }

        const progMatch = /^\/v3\/agent\/runs\/([^/]+)\/progress$/.exec(path)
        if (progMatch) {
          const runId = decodeURIComponent(progMatch[1]!)
          const ov = progressOverrideByRun.get(runId)
          if (ov) return json(ov.status, { detail: { code: ov.code, message: ov.code } })
          return json(200, { ok: true, run: { run_id: runId, status: body.completed ? 'completed' : 'running' } })
        }

        const runGetMatch = /^\/v3\/agent\/runs\/([^/]+)$/.exec(path)
        if (runGetMatch && req.method === 'GET') {
          const runId = decodeURIComponent(runGetMatch[1]!)
          return json(200, { ok: true, env_scope: 'prod', run: runStateByRun.get(runId) ?? { run_id: runId, status: 'running', division_version: 1 } })
        }

        const ackMatch = /^\/v3\/agent\/runs\/([^/]+)\/ack$/.exec(path)
        if (ackMatch) {
          if (body.status !== 'paused' && body.status !== 'stopped') {
            return json(422, { detail: 'V3AgentAckRequest.status only accepts paused|stopped' })
          }
          const runId = decodeURIComponent(ackMatch[1]!)
          const ov = ackOverrideStatusByRun.get(runId)
          if (ov && body.status === 'paused') {
            return json(ov.status, { detail: { code: ov.code, message: ov.code } })
          }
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

    return {
      dir, store, engine, leases, archiver, controller, orders, archiveJobs, pendingByActor, runsByActor,
      ackOverrideStatusByRun, heartbeatOverrideByRun, progressOverrideByRun, runStateByRun,
      log, started, delivered, halted, killedJobs, activeTurns,
    }
  }

  it('auto-dispatches open-pool work orders with lightweight ask-first prompt and enforces strict @mention-only trigger during polling', async () => {
    const h = await createHarness()
    h.orders.set('WO-20261214-101', {
      work_order_id: 'WO-20261214-101',
      issue_title: '卷绕机007偏移',
      stage: 'open',
      status: 'open',
      is_demo: 0,
      messages: [
        { seq: 1, sender_actor_id: 'machine:019b', sender_type: 'machine', sender_name: '卷绕机007', text: '出现偏移报警', created_at: '2026-12-14T08:00:00Z', mentions: [] },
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

    // Verify lightweight ask-first initial trigger prompt (no unsolicited full analysis)
    const ticket = h.store.tickets.get(ticketId)!
    const originTrig = h.store.triggers.get(ticket.origin.triggerId)!
    expect(originTrig.text).toContain('默认不要下载大文件')
    expect(originTrig.text).toContain('@我')
    expect(originTrig.text).toContain('orchestrator_report(state="waiting")')

    // Ordinary non-mention chat messages MUST advance seq cursor WITHOUT waking the Worker
    h.engine.assignmentStarted(ticketId, ticket.assignments[0]!.id)
    h.orders.get('WO-20261214-101')!.messages.push({
      seq: 2,
      sender_actor_id: 'machine:019b',
      sender_type: 'machine',
      sender_name: '卷绕机007',
      text: '已补充上传原图到共享区',
      created_at: '2026-12-14T08:01:00Z',
      mentions: [],
    }, {
      seq: 3,
      sender_actor_id: 'human:eng_a',
      sender_type: 'human',
      sender_name: '程庆宇',
      text: '好的我先看下机台侧参数',
      created_at: '2026-12-14T08:02:00Z',
      mentions: [{ kind: 'machine', id: 'machine:019b', display_name: '卷绕机007' }],
    })
    const syncedNormal = await h.controller.syncOnce()
    expect(syncedNormal.messages).toBe(0)
    expect(h.delivered).toEqual([])

    // Explicit @mention of this Worker wakes it with context-catchup hint & immediately sends `working` heartbeat
    const lease = h.leases.get('WO-20261214-101')!
    h.orders.get('WO-20261214-101')!.messages.push({
      seq: 4,
      sender_actor_id: 'machine:019b',
      sender_type: 'machine',
      sender_name: '卷绕机007',
      text: '@DSH SuperAgent #W1 请看下共享区刚传的原图',
      created_at: '2026-12-14T08:03:00Z',
      mentions: [{ kind: 'worker', id: lease.workerActorId, display_name: 'DSH SuperAgent #W1' }],
    })
    const syncedMention = await h.controller.syncOnce()
    expect(syncedMention.messages).toBe(1)
    expect(h.delivered).toEqual([ticketId])
    expect(h.log.heartbeats.at(-1)!.body.activity_state).toBe('working')
    const updatedTicket = h.store.tickets.get(ticketId)!
    const latestTrigId = [...updatedTicket.inputs].reverse().find(i => i.kind === 'trigger')?.triggerId
    const latestTrig = latestTrigId ? h.store.triggers.get(latestTrigId) : undefined
    expect(latestTrig?.text).toContain('ops_get_work_order(after_seq=0)')
    expect(latestTrig?.text).toContain('ops_download_file')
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

  it('satisfies M-to-D full lifecycle rules: initial/periodic heartbeats, offline_converged stop, stop_takes_precedence, completed/revoked restart with prev_run_id & round_no, member removal, platform-BUG isolation, and 409 division_version self-sync', async () => {
    const h = await createHarness()

    // 1) Clean platform-BUG work order in /pool & WS is strictly ignored (Section 7)
    h.orders.set('WO-BUG-CLEAN-001', {
      work_order_id: 'WO-BUG-CLEAN-001',
      issue_title: '看板导出按钮异常',
      source_app: '平台BUG反馈箱',
      external_ref: 'bug_dispatch:99',
      stage: 'open',
      status: 'open',
      is_demo: 0,
      messages: [],
    })
    h.orders.set('WO-20261214-301', {
      work_order_id: 'WO-20261214-301',
      folder_key: 'WO-20261214-301__PYCCD__离线收敛与重拉联测',
      issue_title: '离线收敛与重拉联测',
      stage: 'open',
      status: 'open',
      is_demo: 0,
      messages: [],
    })

    await h.controller.syncOnce()
    expect(h.leases.ticketIdFor('WO-BUG-CLEAN-001')).toBeUndefined()
    const ticketId = h.leases.ticketIdFor('WO-20261214-301')!
    expect(ticketId).toBeTruthy()
    // Initial liveness heartbeat sent immediately upon dispatch so workbench leaves `waiting_executor` -> `active`
    expect(h.log.heartbeats.length).toBeGreaterThanOrEqual(1)
    const run1 = h.leases.get('WO-20261214-301')!.runId

    // Periodic heartbeat sends while active
    const hbBefore = h.log.heartbeats.length
    expect(await h.controller.sendActiveHeartbeats()).toBe(1)
    expect(h.log.heartbeats.length).toBe(hbBefore + 1)

    // 2) `offline_converged: true` (`force-offline-stop`): halts turn, skips /worker-context & /ack, clears dead token, stops ticket
    const archivesBefore = h.log.archives.length
    const acksBefore = h.log.acks.length
    await h.controller.handleControlEvent({
      seqId: 11,
      event: 'agent.stop',
      hubInstanceId: 'hub-mock',
      envScope: 'prod',
      runId: run1,
      workOrderId: 'WO-20261214-301',
      commandId: '',
      action: 'stop',
      data: { offline_converged: true, run_id: run1, worker_suffix: 'W1' },
    })
    expect(h.log.archives.length).toBe(archivesBefore)
    expect(h.log.acks.length).toBe(acksBefore)
    expect(h.leases.get('WO-20261214-301')!.status).toBe('stopped')
    expect(h.leases.get('WO-20261214-301')!.workerToken).toBe('')
    expect(liveTicket(h.store.tickets.get(ticketId)!)).toBe(false)

    // 3) Engineer clicks Restart -> `agent.worker_restart_requested` with exact M payload (`prev_run_id`, `round_no`, `agent_task`, `human_task`, `restarted_by_name`)
    await h.controller.handleControlEvent({
      seqId: 12,
      event: 'agent.worker_restart_requested',
      hubInstanceId: 'hub-mock',
      envScope: 'prod',
      runId: 'run-WO-20261214-301-r2-deadbeef',
      workOrderId: 'WO-20261214-301',
      commandId: '',
      action: 'restart',
      divisionVersion: 1,
      data: {
        work_order_id: 'WO-20261214-301',
        prev_run_id: run1,
        run_id: 'run-WO-20261214-301-r2-deadbeef',
        worker_actor_id: 'worker:WO-20261214-301:W1',
        worker_suffix: 'W1',
        action: 'restart',
        restarted_by: 'human:eng01',
        restarted_by_name: '程庆宇',
        division_version: 1,
        round_no: 2,
        agent_task: '复核最新日志',
        human_task: '协同核对结论与后续处理',
      },
    })
    const afterRestart = h.leases.get('WO-20261214-301')!
    expect(afterRestart.status).toBe('active')
    expect(afterRestart.runId).toBe('run-WO-20261214-301-r2-deadbeef')
    expect(afterRestart.roundNo).toBe(2)
    expect(h.log.dispatches.at(-1)!.body).toMatchObject({
      reuse_existing: false,
      initial_task: false,
      worker_suffix: 'W1',
      target_run_id: 'run-WO-20261214-301-r2-deadbeef',
      task_scope: '复核最新日志',
    })
    // Immediate heartbeat sent on new run_id
    expect(h.log.heartbeats.at(-1)!.runId).toBe('run-WO-20261214-301-r2-deadbeef')
    expect(liveTicket(h.store.tickets.get(ticketId)!)).toBe(true)

    // 4) Tool `ops_report_progress` handles `409 division_version_conflict` by syncing latest division_version,
    //    and `completed: true` transitions local lease to `completed` (eligible for future engineer restart!)
    const tools = opsWorkerTools(
      { leases: h.leases, archiver: h.archiver, stateDir: h.dir, cleanupWorkspaceOnClose: () => true },
      h.store.tickets.get(ticketId)!,
    )
    const reportProgTool = tools.find(t => t.name === 'ops_report_progress')!
    h.progressOverrideByRun.set(afterRestart.runId, { status: 409, code: 'division_version_conflict' })
    h.runStateByRun.set(afterRestart.runId, { run_id: afterRestart.runId, status: 'running', division_version: 4 })
    await expect(reportProgTool.execute({ action_text: 'step 1', tool_name: 'DSH-Worker', target_name: '', completed: false }, new AbortController().signal))
      .rejects.toThrow(/division_version_conflict/)
    expect(h.leases.get('WO-20261214-301')!.divisionVersion).toBe(4)

    h.progressOverrideByRun.delete(afterRestart.runId)
    await reportProgTool.execute({ action_text: 'done', tool_name: 'DSH-Worker', target_name: '', completed: true }, new AbortController().signal)
    expect(h.leases.get('WO-20261214-301')!.status).toBe('completed')

    // 5) Fallback reconciliation detects engineer restart from `completed` state (round_no 3 > round_no 2)
    h.orders.get('WO-20261214-301')!.runs = [{
      run_id: 'run-WO-20261214-301-r3-cafebabe',
      round_no: 3,
      agent_actor_id: afterRestart.workerActorId,
      status: 'running',
      started_by: 'human:eng01',
      executor_acked_at: null,
      division_version: 1,
      agent_task: '二次复测确认',
    }]
    await h.controller.syncOnce()
    expect(h.leases.get('WO-20261214-301')!.status).toBe('active')
    expect(h.leases.get('WO-20261214-301')!.runId).toBe('run-WO-20261214-301-r3-cafebabe')
    expect(h.leases.get('WO-20261214-301')!.roundNo).toBe(3)

    // 6) `409 stop_takes_precedence` during `agent.pause` ack upgrades immediately to `stopped` + ack(stopped)
    const run3 = h.leases.get('WO-20261214-301')!.runId
    h.ackOverrideStatusByRun.set(run3, { status: 409, code: 'stop_takes_precedence' })
    await h.controller.handleControlEvent({
      seqId: 13,
      event: 'agent.pause',
      hubInstanceId: 'hub-mock',
      envScope: 'prod',
      runId: run3,
      workOrderId: 'WO-20261214-301',
      commandId: 'cmd-pause-superseded',
      action: 'pause',
      data: { run_id: run3 },
    })
    expect(h.log.acks.at(-1)!.body.status).toBe('stopped')
    expect(h.leases.get('WO-20261214-301')!.status).toBe('stopped')
    expect(liveTicket(h.store.tickets.get(ticketId)!)).toBe(false)

    // 7) `member_removed_from_order` marks `removedFromOrder: true` and stops restart polling
    await h.controller.handleControlEvent({
      seqId: 14,
      event: 'agent.stop',
      hubInstanceId: 'hub-mock',
      envScope: 'prod',
      runId: run3,
      workOrderId: 'WO-20261214-301',
      commandId: 'cmd-remove-1',
      action: 'stop',
      data: { run_id: run3, reason: 'member_removed_from_order' },
    })
    expect(h.leases.get('WO-20261214-301')!.removedFromOrder).toBe(true)
    expect(h.leases.listRestartEligible().some(r => r.woId === 'WO-20261214-301')).toBe(false)
  })

  it('handles real-time SSE agent.mentioned with polling dedup, idle standby/waiting_reply heartbeat transitions, and paused/stopped/bot guards', async () => {
    const h = await createHarness()
    h.orders.set('WO-20261215-001', {
      work_order_id: 'WO-20261215-001',
      folder_key: 'WO-20261215-001__PYCCD__张力日志问答协作',
      issue_title: '张力日志问答协作',
      stage: 'open',
      status: 'open',
      is_demo: 0,
      messages: [
        { seq: 1, sender_actor_id: 'machine:m01', sender_type: 'machine', sender_name: '卷绕机01', text: '张力偶发抖动', created_at: '2026-12-15T01:00:00Z', mentions: [] },
      ],
    })

    await h.controller.syncOnce()
    const ticketId = h.leases.ticketIdFor('WO-20261215-001')!
    const lease = h.leases.get('WO-20261215-001')!
    const ticket = h.store.tickets.get(ticketId)!
    h.engine.assignmentStarted(ticketId, ticket.assignments[0]!.id)

    // 1) Worker finishes turn with `waiting` report asking 发起人 -> handleWorkerIdle immediately sends `waiting_reply` heartbeat
    h.engine.report(ticketId, { state: 'waiting', summary: '已向发起人提出2个澄清问题，等待 @ 回复' })
    h.activeTurns.delete(ticketId)
    await h.controller.handleWorkerIdle(ticketId)
    expect(h.log.heartbeats.at(-1)!.body).toMatchObject({
      activity_state: 'waiting_reply',
      waiting_for: '发起人',
    })

    // Periodic heartbeat preserves `waiting_reply` while idle
    await h.controller.sendActiveHeartbeats()
    expect(h.log.heartbeats.at(-1)!.body).toMatchObject({
      activity_state: 'waiting_reply',
      waiting_for: '发起人',
    })

    // 2) Real-time SSE `agent.mentioned` (seq=5) wakes Worker immediately with `working` heartbeat
    await h.controller.handleControlEvent({
      seqId: 50,
      event: 'agent.mentioned',
      hubInstanceId: 'hub-mock',
      envScope: 'prod',
      runId: lease.runId,
      workOrderId: 'WO-20261215-001',
      commandId: '',
      action: 'mention',
      data: {
        work_order_id: 'WO-20261215-001',
        msg_id: 'msg-5',
        seq: 5,
        sender_id: 'human:eng_a',
        sender_type: 'human',
        sender_name: '程庆宇',
        text: '@DSH SuperAgent #W1 结合刚才聊天和共享区日志给个判断',
        target_worker_id: lease.workerActorId,
        mentioned_id: lease.workerActorId,
      },
    })
    expect(h.delivered).toHaveLength(1)
    expect(h.log.heartbeats.at(-1)!.body.activity_state).toBe('working')

    // 3) Subsequent 15s polling returning the SAME seq=5 MUST deduplicate (0 extra deliveries!)
    h.orders.get('WO-20261215-001')!.messages.push({
      seq: 5,
      sender_actor_id: 'human:eng_a',
      sender_type: 'human',
      sender_name: '程庆宇',
      text: '@DSH SuperAgent #W1 结合刚才聊天和共享区日志给个判断',
      created_at: '2026-12-15T01:05:00Z',
      mentions: [{ kind: 'worker', id: lease.workerActorId, display_name: 'DSH SuperAgent #W1' }],
    })
    const dupPoll = await h.controller.syncOnce()
    expect(dupPoll.messages).toBe(0)
    expect(h.delivered).toHaveLength(1)

    // 4) Bot sender, wrong target_worker_id, and paused/stopped leases are strictly rejected on `agent.mentioned`
    await h.controller.handleControlEvent({
      seqId: 51,
      event: 'agent.mentioned',
      hubInstanceId: 'hub-mock',
      envScope: 'prod',
      runId: lease.runId,
      workOrderId: 'WO-20261215-001',
      commandId: '',
      action: 'mention',
      data: { work_order_id: 'WO-20261215-001', seq: 6, sender_id: 'bot:triage', sender_type: 'bot', sender_name: '分流', text: '@W1 ping', target_worker_id: lease.workerActorId },
    })
    await h.controller.handleControlEvent({
      seqId: 52,
      event: 'agent.mentioned',
      hubInstanceId: 'hub-mock',
      envScope: 'prod',
      runId: lease.runId,
      workOrderId: 'WO-20261215-001',
      commandId: '',
      action: 'mention',
      data: { work_order_id: 'WO-20261215-001', seq: 7, sender_id: 'human:eng_a', sender_type: 'human', sender_name: '程庆宇', text: '@W2 ping', target_worker_id: 'worker:WO-20261215-001:W2' },
    })
    h.leases.updateControlState('WO-20261215-001', { status: 'paused' })
    await h.controller.handleControlEvent({
      seqId: 53,
      event: 'agent.mentioned',
      hubInstanceId: 'hub-mock',
      envScope: 'prod',
      runId: lease.runId,
      workOrderId: 'WO-20261215-001',
      commandId: '',
      action: 'mention',
      data: { work_order_id: 'WO-20261215-001', seq: 8, sender_id: 'human:eng_a', sender_type: 'human', sender_name: '程庆宇', text: '@W1 paused test', target_worker_id: lease.workerActorId },
    })
    expect(h.delivered).toHaveLength(1)

    // 5) When active and idle without a `waiting` report (e.g., `progress` report), handleWorkerIdle sends `standby`
    h.leases.updateControlState('WO-20261215-001', { status: 'active' })
    h.engine.report(ticketId, { state: 'progress', summary: '单步核对完成' })
    h.activeTurns.delete(ticketId)
    await h.controller.handleWorkerIdle(ticketId)
    expect(h.log.heartbeats.at(-1)!.body).toMatchObject({
      activity_state: 'standby',
      waiting_for: '',
    })
  })

  it('wakes Worker via 15s polling fallback (and SSE) even after Worker ended prior turn with ready, and matches kind=worker mentions robustly (WO-20261215-002 regression)', async () => {
    const h = await createHarness()
    h.orders.set('WO-20261215-002', {
      work_order_id: 'WO-20261215-002',
      folder_key: 'WO-20261215-002__PYCCD__轮询兜底回归',
      issue_title: '轮询兜底回归',
      stage: 'open',
      status: 'open',
      is_demo: 0,
      messages: [
        { seq: 12, sender_actor_id: 'human:eng_a', sender_type: 'human', sender_name: '程庆宇', text: '普通消息', created_at: '2026-12-15T12:39:00Z', mentions: [] },
      ],
    })

    await h.controller.syncOnce()
    const ticketId = h.leases.ticketIdFor('WO-20261215-002')!
    const lease = h.leases.get('WO-20261215-002')!
    const ticket = h.store.tickets.get(ticketId)!
    h.engine.assignmentStarted(ticketId, ticket.assignments[0]!.id)

    // Worker finishes prior turn with `orchestrator_report(state="ready")` -> Core marks ticket ended (by='executor'), liveTicket becomes FALSE while lease stays ACTIVE!
    h.engine.report(ticketId, { state: 'ready', summary: '已向发起人提问完毕' })
    expect(liveTicket(h.store.tickets.get(ticketId)!)).toBe(false)
    expect(h.leases.get('WO-20261215-002')!.status).toBe('active')
    const startedBefore = h.started.length

    // SSE misses #13; 15s polling fetches after_seq=12 and receives #13 with kind='worker' mention
    h.orders.get('WO-20261215-002')!.messages.push({
      seq: 13,
      sender_actor_id: 'human:eng_a',
      sender_type: 'human',
      sender_name: '程庆宇',
      text: '@DSH SuperAgent（主控智能体） #W1 看一下刚传的日志',
      created_at: '2026-12-15T12:40:04Z',
      mentions: [
        { kind: 'worker', id: `worker:WO-20261215-002:${lease.workerSuffix}`, display_name: 'DSH SuperAgent（主控智能体） #W1' },
      ],
    })

    const polled = await h.controller.syncOnce()
    expect(polled.messages).toBe(1)
    expect(liveTicket(h.store.tickets.get(ticketId)!)).toBe(true)
    expect(h.started.length).toBe(startedBefore + 1)
    expect(h.started.at(-1)).toBe(ticketId)
    expect(h.log.heartbeats.at(-1)!.body.activity_state).toBe('working')

    // Also verify SSE `agent.mentioned` wakes a `ready`-ended ticket
    const resumedTicket = h.store.tickets.get(ticketId)!
    h.engine.assignmentStarted(ticketId, resumedTicket.assignments.at(-1)!.id)
    h.engine.report(ticketId, { state: 'ready', summary: '已回复 #13' })
    expect(liveTicket(h.store.tickets.get(ticketId)!)).toBe(false)
    const startedBeforeSse = h.started.length
    await h.controller.handleControlEvent({
      seqId: 99,
      event: 'agent.mentioned',
      hubInstanceId: 'hub-mock',
      envScope: 'prod',
      runId: lease.runId,
      workOrderId: 'WO-20261215-002',
      commandId: '',
      action: 'mention',
      data: {
        work_order_id: 'WO-20261215-002',
        msg_id: 'msg-14',
        seq: 14,
        sender_id: 'machine:m02',
        sender_type: 'machine',
        sender_name: '卷绕机02',
        text: '@DSH SuperAgent #W1 补充说明',
        target_worker_id: `worker:WO-20261215-002:${lease.workerSuffix}`,
      },
    })
    expect(liveTicket(h.store.tickets.get(ticketId)!)).toBe(true)
    expect(h.started.length).toBe(startedBeforeSse + 1)

    // Helper coverage: kind=worker matching (including empty stored workerActorId, actor_id alias, mentions_json string) & strict #W1 vs #W2 isolation
    const parsedFromJson = parseMessageMentions({
      mentions_json: JSON.stringify([{ kind: 'worker', actor_id: 'worker:WO-20261215-002:W1', display_name: 'DSH SuperAgent #W1' }]),
    })
    expect(isMentionTargetingLease(parsedFromJson, 'WO-20261215-002', { workerActorId: '', workerSuffix: 'W1', workerDisplayName: 'DSH SuperAgent #W1' })).toBe(true)
    expect(isMentionTargetingLease(parsedFromJson, 'WO-20261215-002', { workerActorId: 'worker:WO-20261215-002:W2', workerSuffix: 'W2', workerDisplayName: 'DSH SuperAgent #W2' })).toBe(false)
  })
})
