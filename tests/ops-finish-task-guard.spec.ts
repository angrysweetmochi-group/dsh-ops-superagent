/**
 * Regression suite for `T致D-Worker漏调finish_task防死锁与宿主兜底保护说明.md` (D1–D6 + Protections 1–4):
 * - D1: Model replies & exits turn without `ops_finish_task` -> `handleWorkerIdle` auto-finishes `done` and claims queued `@` immediately; paused/stopped NEVER auto-finish (Case C).
 * - D2: Model requests machine access (`pending_approval`) & exits without `ops_finish_task` -> `handleWorkerIdle` auto-finishes `waiting_approval`; fast-approval race (`already_approved=true, state="queued"`) + `preserved_continuation` + `preserved_cancelled` + `already_decided` pass `validateFinishTaskReceipt` without `finish_receipt_mismatch`.
 * - D3: Unfinished large-file `upload_proposal` or in-progress machine operation (`stopPolling===false && inProgress===true`) prevents `handleWorkerIdle` from closing claimed task as `done` (Case B).
 * - D4: T self-heals orphan task to `state="completed"` (or `"finished"`) -> D recognizes terminal done in BOTH `processPendingInboxTasks` (`get_task`) and `beginTask`, updating lease & local inbox and claiming queued `@` without re-running old task.
 * - D5: Active long-running turn (`isTurnRunning===true`) keeps reporting `working` heartbeat, retains queued `@` in inbox without closing old task, and runs queued `@` only after turn ends.
 * - D6: Process restart / desynced `409 busy` & `429 busy` self-heal: retains inbox task, reconciles stale local `activeTaskRef` if present, reports `standby` heartbeat (never `working`), and retries on backoff schedule until T heals and claims queued task automatically.
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { Store } from '../src/app/store.ts'
import { Engine, type Policy, type SourceScope } from '../src/core/index.ts'
import { ticketExecution } from '../src/executor/dsh.ts'
import { KV } from '../src/kv.ts'
import { OpsApiClient } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager } from '../src/ops/leases.ts'
import { doesFinishStateMatchOutcome, validateFinishTaskReceipt, WorkerMcpSessionManager } from '../src/ops/worker-mcp.ts'
import { OpsWorkOrderController, type OpsSourceConfig } from '../src/sources/ops.ts'

function sendJson(res: ServerResponse, status: number, payload: unknown): void {
  res.statusCode = status
  res.setHeader('Content-Type', 'application/json; charset=utf-8')
  res.end(JSON.stringify(payload))
}

function mcpTextOk(id: unknown, payload: Record<string, unknown>): Record<string, unknown> {
  return {
    jsonrpc: '2.0',
    id,
    result: { content: [{ type: 'text', text: JSON.stringify(payload) }] },
  }
}

function mcpTextErr(id: unknown, code: string, message: string, extra: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    jsonrpc: '2.0',
    id,
    result: {
      isError: true,
      content: [{ type: 'text', text: JSON.stringify({ ok: false, error: code, code, message, ...extra }) }],
    },
  }
}

function makeOrderRelease(id = 'rel_order_guard') {
  return {
    release_id: id,
    name: '工单协作固定能力',
    version: '1.2',
    source: 'order' as const,
    tools: ['ops_report_progress', 'ops_list_order_machines', 'ops_request_machine_access', 'ops_release_machine_access'],
  }
}

describe('Worker finish_task deadlock-prevention & host fallback guards (D1–D6)', () => {
  const cleanups: Array<() => Promise<void>> = []

  afterEach(async () => {
    while (cleanups.length) {
      await cleanups.pop()!()
    }
  })

  async function createGuardHarness(
    handler: (ctx: {
      req: IncomingMessage
      url: URL
      body: Record<string, unknown>
      res: ServerResponse
    }) => void,
    opts: { busyRetryDelaysMs?: readonly number[] } = {},
  ) {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-finish-guard-'))
    const server = createServer((req, res) => {
      const chunks: Buffer[] = []
      req.on('data', c => chunks.push(c))
      req.on('end', () => {
        const raw = Buffer.concat(chunks).toString('utf8')
        let body: Record<string, unknown> = {}
        try { body = raw ? JSON.parse(raw) : {} } catch { /* ignore */ }
        const url = new URL(req.url ?? '/', 'http://127.0.0.1')
        handler({ req, url, body, res })
      })
    })
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()))
    const addr = server.address() as { port: number }
    const baseUrl = `http://127.0.0.1:${addr.port}/personal-assistant/center/v1`

    const store = new Store(join(dir, 'orchestrator.sqlite'))
    const masterClient = new OpsApiClient({
      baseUrl,
      token: 'ctrl_tok_guard_1',
      envScope: 'demo',
      analysisHost: 'DSH-GUARD-HOST',
      timeoutMs: 5000,
    })
    const leases = new WorkerLeaseManager(store, () => masterClient)
    const workerMcp = new WorkerMcpSessionManager(store, leases)
    const archiver = new ContextArchiver(
      {
        agents: { get: () => undefined },
        sessionController: { inspect: async () => ({ events: [] }) },
      } as never,
      leases,
    )

    const started: string[] = []
    const delivered: Array<{ ticketId: string; text: string }> = []
    const activeTurns = new Set<string>()
    const strictPolicy: Policy = {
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
      policy: () => strictPolicy,
      assessor: { request: () => {}, release: () => {} },
      executor: {
        start: t => {
          started.push(t.id)
          const last = [...t.inputs].reverse().find(i => i.kind === 'trigger')
          const trig = last?.kind === 'trigger' ? store.triggers.get(last.triggerId) : store.triggers.get(t.origin.triggerId)
          delivered.push({ ticketId: t.id, text: trig?.text ?? '' })
          activeTurns.add(t.id)
        },
        deliver: t => {
          const last = [...t.inputs].reverse().find(i => i.kind === 'trigger')
          const trig = last?.kind === 'trigger' ? store.triggers.get(last.triggerId) : undefined
          delivered.push({ ticketId: t.id, text: trig?.text ?? '' })
          activeTurns.add(t.id)
        },
        stop: t => {
          activeTurns.delete(t.id)
        },
      },
      prepareTicket: (ticket, outcome) => {
        const exec = ticketExecution(ticket, outcome, store.settings(), dir)
        mkdirSync(exec.directory, { recursive: true })
        return { ...ticket, execution: exec }
      },
      outbox: { send: () => ({ id: 'm', status: 'queued', reused: false }), withdraw: () => {}, status: () => undefined },
    })

    const cfg: OpsSourceConfig = {
      baseUrl,
      botToken: 'ctrl_tok_guard_1',
      envScope: 'demo',
      analysisHost: 'DSH-GUARD-HOST',
      autoClaimPool: false,
      pollSeconds: 15,
      controlPollSeconds: 5,
      cleanupWorkspaceOnClose: false,
    }

    const controller = new OpsWorkOrderController({
      store,
      engine,
      stateDir: dir,
      leases,
      workerMcp,
      archiver,
      masterClient: () => masterClient,
      config: () => cfg,
      isTurnRunning: ticketId => activeTurns.has(ticketId),
      haltWorkerTurn: async ticketId => { activeTurns.delete(ticketId) },
      killResidualJobs: async () => {},
      ...(opts.busyRetryDelaysMs ? { busyRetryDelaysMs: opts.busyRetryDelaysMs } : {}),
    })

    cleanups.push(async () => {
      controller.dispose()
      store.close()
      await new Promise<void>(resolve => server.close(() => resolve()))
      rmSync(dir, { recursive: true, force: true })
    })

    const dispatchBoundWorker = async (woId = 'WO-20261217-002') => {
      return controller.ensureDispatchedWorkOrder(woId, '流程图 BUG 提报', 'W1', {
        workerSuffix: 'W1',
        instanceId: 'ins_guard_1',
        preDispatchedLease: {
          protocol_version: 'v1.1',
          lease_id: 'lse_guard_1',
          lease_revision: 1,
          run_id: 'run_guard_1',
          run_revision: 1,
          binding_revision: 1,
          policy_revision: 1,
          template_id: 'tpl_dsh',
          template_revision: 1,
          instance_id: 'ins_guard_1',
          agent_id: 'ag_guard_1',
          actor_id: `worker:${woId}:W1`,
          worker_actor_id: `worker:${woId}:W1`,
          worker_suffix: 'W1',
          worker_role: 'worker',
          center_bind_status: 'bound',
          worker_token: 'opsworker_guard_tok_1',
          expires_at: '2099-01-01T00:00:00Z',
        },
      })
    }

    return { dir, store, leases, workerMcp, engine, controller, started, delivered, activeTurns, dispatchBoundWorker }
  }

  it('D1 (+ Case C): auto-finishes orphaned claimed task on handleWorkerIdle and claims queued @ immediately; paused/stopped NEVER auto-finish', async () => {
    const tasks = new Map<string, { state: string; rev: number; text: string }>([
      ['TASK_9', { state: 'queued', rev: 1, text: '@W1 第9条排查问题' }],
      ['TASK_11', { state: 'queued', rev: 1, text: '@W1 第11条继续排查' }],
    ])
    const finishCalls: Array<Record<string, unknown>> = []
    const heartbeats: Array<Record<string, unknown>> = []

    const h = await createGuardHarness(({ url, body, res }) => {
      if (url.pathname.endsWith('/org/heartbeat')) {
        heartbeats.push(body)
        return sendJson(res, 200, { ok: true })
      }
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const name = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        const tref = String(args.task_ref ?? '')
        if (name === 'get_task') {
          const t = tasks.get(tref)
          return sendJson(res, 200, mcpTextOk(body.id, { task_ref: tref, revision: t?.rev ?? 1, state: t?.state ?? 'queued', trigger_reason: 'direct_mention' }))
        }
        if (name === 'claim_task') {
          // Single-task mutex just like real T
          for (const [k, v] of tasks.entries()) {
            if (k !== tref && v.state === 'claimed') {
              return sendJson(res, 200, mcpTextErr(body.id, 'busy', `busy with ${k}`))
            }
          }
          const t = tasks.get(tref)!
          t.state = 'claimed'
          return sendJson(res, 200, mcpTextOk(body.id, { claimed: true, task_ref: tref, revision: t.rev, state: 'claimed' }))
        }
        if (name === 'get_context') {
          const t = tasks.get(tref)!
          return sendJson(res, 200, mcpTextOk(body.id, {
            work_order_id: 'WO-20261217-002',
            run_id: 'run_guard_1',
            messages: [{ msg_id: `msg_${tref}`, seq: tref === 'TASK_9' ? 9 : 11, sender_name: '程庆宇', text: t.text }],
            next_cursor: tref === 'TASK_9' ? '9' : '11',
            has_more: false,
            current_hold: null,
            catalog: { revision: 'cat_d1', unchanged: false, items: [makeOrderRelease()] },
          }))
        }
        if (name === 'finish_task') {
          finishCalls.push(args)
          const t = tasks.get(tref)!
          const mapped = args.outcome === 'done' ? 'completed' : String(args.outcome)
          t.state = mapped
          return sendJson(res, 200, mcpTextOk(body.id, {
            ok: true,
            task_ref: tref,
            revision: t.rev,
            outcome: args.outcome,
            state: mapped,
          }))
        }
      }
      return sendJson(res, 200, { ok: true })
    })

    const d = await h.dispatchBoundWorker('WO-20261217-002')
    // Task #9 claimed and running
    h.workerMcp.enqueueTaskEvent(d.instanceKey, {
      eventId: 'evt_9', taskRef: 'TASK_9', taskRevision: 1, triggerReason: 'direct_mention',
      actorId: 'worker:WO-20261217-002:W1', instanceId: 'ins_guard_1', runId: 'run_guard_1', workOrderId: 'WO-20261217-002',
      triggerMessageId: 'msg_TASK_9', seq: 9, text: '@W1 第9条排查问题',
    })
    await h.controller.processPendingInboxTasks(d.instanceKey)
    expect(h.leases.getByInstanceKey(d.instanceKey)!.activeTaskRef).toBe('TASK_9')
    expect(h.leases.getByInstanceKey(d.instanceKey)!.activeTaskState).toBe('claimed')

    // Task #11 arrives while turn #9 is running -> queued in inbox
    h.workerMcp.enqueueTaskEvent(d.instanceKey, {
      eventId: 'evt_11', taskRef: 'TASK_11', taskRevision: 1, triggerReason: 'direct_mention',
      actorId: 'worker:WO-20261217-002:W1', instanceId: 'ins_guard_1', runId: 'run_guard_1', workOrderId: 'WO-20261217-002',
      triggerMessageId: 'msg_TASK_11', seq: 11, text: '@W1 第11条继续排查',
    })
    await h.controller.processPendingInboxTasks(d.instanceKey)
    expect(h.workerMcp.getInboxTask(d.instanceKey, 'TASK_11', 1)?.state).toBe('inbox')
    expect(finishCalls).toHaveLength(0)

    // Model ends turn #9 WITHOUT calling `ops_finish_task`!
    h.activeTurns.delete(d.ticketId)
    await h.controller.handleWorkerIdle(d.ticketId)

    // Protection 1 immediately auto-finished TASK_9 as `done` AND immediately claimed & delivered TASK_11!
    expect(finishCalls).toHaveLength(1)
    expect(finishCalls[0]).toMatchObject({ task_ref: 'TASK_9', revision: 1, outcome: 'done' })
    expect(h.workerMcp.getInboxTask(d.instanceKey, 'TASK_9', 1)?.state).toBe('done')
    expect(h.workerMcp.getInboxTask(d.instanceKey, 'TASK_11', 1)?.state).toBe('dispatched')
    expect(h.leases.getByInstanceKey(d.instanceKey)!.activeTaskRef).toBe('TASK_11')
    expect(h.delivered.at(-1)?.text).toContain('第11条继续排查')

    // Case C: If paused or stopped while TASK_11 is claimed, handleWorkerIdle MUST NOT auto-finish!
    h.leases.updateControlStateByKey(d.instanceKey, { status: 'paused' })
    h.activeTurns.delete(d.ticketId)
    await h.controller.handleWorkerIdle(d.ticketId)
    expect(finishCalls).toHaveLength(1)

    h.leases.updateControlStateByKey(d.instanceKey, { status: 'stopped' })
    await h.controller.handleWorkerIdle(d.ticketId)
    expect(finishCalls).toHaveLength(1)
  })

  it('D2 (+ Protection 3): auto-finishes waiting_approval when model forgot; accepts fast-approval already_approved/preserved_continuation/preserved_cancelled/already_decided receipts cleanly', async () => {
    // 1. Unit assertions for Protection 3 `validateFinishTaskReceipt` & `doesFinishStateMatchOutcome`
    expect(doesFinishStateMatchOutcome('queued', 'waiting_approval', { alreadyApproved: true })).toBe(true)
    expect(doesFinishStateMatchOutcome('queued', 'done', { preservedContinuation: true })).toBe(true)
    expect(doesFinishStateMatchOutcome('cancelled', 'done', { preservedCancelled: true })).toBe(true)
    expect(doesFinishStateMatchOutcome('failed', 'waiting_approval', { alreadyDecided: true })).toBe(true)

    // Valid T protective receipts
    expect(validateFinishTaskReceipt(
      { ok: true, task_ref: 'T1', revision: 2, outcome: 'waiting_approval', state: 'queued', already_approved: true },
      { taskRef: 'T1', taskRevision: 1, outcome: 'waiting_approval', requestId: 'req_1' },
    )).toMatchObject({ valid: true, preservedContinuation: true })
    expect(validateFinishTaskReceipt(
      { ok: true, task_ref: 'T1', revision: 2, outcome: 'done', state: 'queued', already_approved: true, preserved_continuation: true },
      { taskRef: 'T1', taskRevision: 1, outcome: 'done' },
    )).toMatchObject({ valid: true, preservedContinuation: true })
    expect(validateFinishTaskReceipt(
      { ok: true, task_ref: 'T1', revision: 1, outcome: 'done', state: 'cancelled', preserved_cancelled: true },
      { taskRef: 'T1', taskRevision: 1, outcome: 'done' },
    )).toMatchObject({ valid: true, preservedCancelled: true })
    expect(validateFinishTaskReceipt(
      { ok: true, task_ref: 'T1', revision: 1, outcome: 'waiting_approval', state: 'failed', already_decided: true, decision_state: 'rejected' },
      { taskRef: 'T1', taskRevision: 1, outcome: 'waiting_approval', requestId: 'req_1' },
    )).toMatchObject({ valid: true, alreadyDecided: true })

    // Strict A05 guards remain intact: bare revision mismatch or lower revision MUST fail
    expect(validateFinishTaskReceipt(
      { ok: true, task_ref: 'T1', revision: 2, outcome: 'done', state: 'done' },
      { taskRef: 'T1', taskRevision: 1, outcome: 'done' },
    ).valid).toBe(false)
    expect(validateFinishTaskReceipt(
      { ok: true, task_ref: 'T1', revision: 1, outcome: 'done', state: 'queued', already_approved: true },
      { taskRef: 'T1', taskRevision: 2, outcome: 'done' },
    ).valid).toBe(false)

    // 2. Runtime D2-a (normal pending_approval) & D2-b (fast-approval race -> already_approved=true, state="queued", rev=2)
    let fastApproved = false
    const finishCalls: Array<Record<string, unknown>> = []
    const heartbeats: Array<Record<string, unknown>> = []

    const h = await createGuardHarness(({ url, body, res }) => {
      if (url.pathname.endsWith('/org/heartbeat')) {
        heartbeats.push(body)
        return sendJson(res, 200, { ok: true })
      }
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const name = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        const tref = String(args.task_ref ?? '')
        const rev = Number(args.revision ?? 1)
        if (name === 'get_task') {
          return sendJson(res, 200, mcpTextOk(body.id, { task_ref: tref, revision: rev, state: 'queued', trigger_reason: rev === 2 ? 'machine_auth_approved' : 'direct_mention' }))
        }
        if (name === 'claim_task') {
          return sendJson(res, 200, mcpTextOk(body.id, { claimed: true, task_ref: tref, revision: rev, state: 'claimed' }))
        }
        if (name === 'get_context') {
          return sendJson(res, 200, mcpTextOk(body.id, {
            work_order_id: 'WO-20261217-002',
            run_id: 'run_guard_1',
            messages: [{ msg_id: `msg_${tref}_${rev}`, seq: rev === 2 ? 20 : 10, sender_name: '程庆宇', text: rev === 2 ? '继续机台核查' : '@W1 请申请查看机台' }],
            next_cursor: String(rev === 2 ? 20 : 10),
            has_more: false,
            current_hold: rev === 2 ? { hold_id: 'hold_A', hold_revision: 2, machine_key: 'demo_A', permissions: ['READ'], status: 'active' } : null,
            catalog: { revision: `cat_rev_${rev}`, unchanged: false, items: [makeOrderRelease()] },
          }))
        }
        if (name === 'finish_task') {
          finishCalls.push(args)
          if (fastApproved) {
            return sendJson(res, 200, mcpTextOk(body.id, {
              ok: true,
              task_ref: tref,
              revision: 2,
              outcome: args.outcome,
              state: 'queued',
              already_approved: true,
              grant_id: 'gr_fast_1',
            }))
          }
          return sendJson(res, 200, mcpTextOk(body.id, {
            ok: true,
            task_ref: tref,
            revision: rev,
            outcome: 'waiting_approval',
            state: 'waiting_approval',
            request_id: args.request_id,
          }))
        }
      }
      return sendJson(res, 200, { ok: true })
    })

    const d = await h.dispatchBoundWorker('WO-20261217-002')

    // D2-a: Model requested machine access (pendingApprovalRequestId set) and exited without calling `ops_finish_task`
    h.workerMcp.enqueueTaskEvent(d.instanceKey, {
      eventId: 'evt_d2a', taskRef: 'TASK_AUTH_1', taskRevision: 1, triggerReason: 'direct_mention',
      actorId: 'worker:WO-20261217-002:W1', instanceId: 'ins_guard_1', runId: 'run_guard_1', workOrderId: 'WO-20261217-002',
    })
    await h.controller.processPendingInboxTasks(d.instanceKey)
    h.leases.updateControlStateByKey(d.instanceKey, {
      pendingApprovalRequestId: 'req_mach_1',
      pendingApprovalTaskRef: 'TASK_AUTH_1',
    })
    h.activeTurns.delete(d.ticketId)
    await h.controller.handleWorkerIdle(d.ticketId)

    expect(finishCalls).toHaveLength(1)
    expect(finishCalls[0]).toMatchObject({ task_ref: 'TASK_AUTH_1', revision: 1, outcome: 'waiting_approval', request_id: 'req_mach_1' })
    expect(h.leases.getByInstanceKey(d.instanceKey)!.activeTaskState).toBe('waiting_approval')
    expect(heartbeats.at(-1)).toMatchObject({ activity_state: 'waiting_reply', waiting_for: '机台授权审批' })

    // D2-b: Fast-approval race — engineer already approved (rev 2 continuation queued) BEFORE model's turn ended!
    fastApproved = true
    h.workerMcp.enqueueTaskEvent(d.instanceKey, {
      eventId: 'evt_d2b_1', taskRef: 'TASK_FAST_1', taskRevision: 1, triggerReason: 'direct_mention',
      actorId: 'worker:WO-20261217-002:W1', instanceId: 'ins_guard_1', runId: 'run_guard_1', workOrderId: 'WO-20261217-002',
    })
    await h.controller.processPendingInboxTasks(d.instanceKey)
    h.leases.updateControlStateByKey(d.instanceKey, {
      pendingApprovalRequestId: 'req_fast_1',
      pendingApprovalTaskRef: 'TASK_FAST_1',
    })
    // Continuation rev=2 arrives while rev=1 turn is finishing
    h.workerMcp.enqueueTaskEvent(d.instanceKey, {
      eventId: 'evt_d2b_2', taskRef: 'TASK_FAST_1', taskRevision: 2, triggerReason: 'machine_auth_approved',
      actorId: 'worker:WO-20261217-002:W1', instanceId: 'ins_guard_1', runId: 'run_guard_1', workOrderId: 'WO-20261217-002',
      requestId: 'req_fast_1',
    })
    h.activeTurns.delete(d.ticketId)
    await h.controller.handleWorkerIdle(d.ticketId)

    // Auto-finish received `already_approved=true, state="queued", revision=2` -> NO mismatch error; rev=1 sealed done, rev=2 immediately claimed & delivered!
    expect(finishCalls).toHaveLength(2)
    expect(finishCalls[1]).toMatchObject({ task_ref: 'TASK_FAST_1', revision: 1, outcome: 'waiting_approval', request_id: 'req_fast_1' })
    expect(h.workerMcp.getInboxTask(d.instanceKey, 'TASK_FAST_1', 1)?.state).toBe('done')
    expect(h.workerMcp.getInboxTask(d.instanceKey, 'TASK_FAST_1', 2)?.state).toBe('dispatched')
    expect(h.leases.getByInstanceKey(d.instanceKey)!.activeTaskRef).toBe('TASK_FAST_1')
    expect(h.leases.getByInstanceKey(d.instanceKey)!.activeTaskRevision).toBe(2)
  })

  it('D3 (Case B): does NOT auto-close claimed task as done when upload_proposal wait or in-progress machine operation is active', async () => {
    const finishCalls: Array<Record<string, unknown>> = []
    const h = await createGuardHarness(({ url, body, res }) => {
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const name = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        if (name === 'get_task') return sendJson(res, 200, mcpTextOk(body.id, { task_ref: args.task_ref, revision: 1, state: 'queued', trigger_reason: 'direct_mention' }))
        if (name === 'claim_task') return sendJson(res, 200, mcpTextOk(body.id, { claimed: true, task_ref: args.task_ref, revision: 1, state: 'claimed' }))
        if (name === 'get_context') {
          return sendJson(res, 200, mcpTextOk(body.id, {
            work_order_id: 'WO-20261217-002', run_id: 'run_guard_1', messages: [], next_cursor: '1', has_more: false,
            current_hold: null, catalog: { revision: 'cat_d3', unchanged: false, items: [makeOrderRelease()] },
          }))
        }
        if (name === 'finish_task') {
          finishCalls.push(args)
          return sendJson(res, 200, mcpTextOk(body.id, { ok: true, task_ref: args.task_ref, revision: 1, outcome: args.outcome, state: 'completed' }))
        }
      }
      return sendJson(res, 200, { ok: true })
    })

    const d = await h.dispatchBoundWorker('WO-20261217-002')
    h.workerMcp.enqueueTaskEvent(d.instanceKey, {
      eventId: 'evt_d3', taskRef: 'TASK_D3', taskRevision: 1, triggerReason: 'direct_mention',
      actorId: 'worker:WO-20261217-002:W1', instanceId: 'ins_guard_1', runId: 'run_guard_1', workOrderId: 'WO-20261217-002',
    })
    await h.controller.processPendingInboxTasks(d.instanceKey)

    // D3-a: Active local large-file upload_proposal in `pending_approval`
    h.store.set(KV.ops.localUploadProposalsByInstance(d.instanceKey), {
      prop_1: {
        proposalId: 'prop_1',
        woId: 'WO-20261217-002',
        runId: 'run_guard_1',
        filePath: 'C:/tmp/huge.bin',
        filename: 'huge.bin',
        totalBytes: 5 * 1024 ** 3,
        sha256: 'abc',
        mtimeMs: 1,
        status: 'pending_approval',
        updatedAt: new Date().toISOString(),
      },
    })
    h.activeTurns.delete(d.ticketId)
    await h.controller.handleWorkerIdle(d.ticketId)
    expect(finishCalls).toHaveLength(0)
    expect(h.leases.getByInstanceKey(d.instanceKey)!.activeTaskState).toBe('claimed')

    // Clear local proposal, now test D3-b: in-progress machine operation (`stopPolling: false, inProgress: true`)
    h.store.set(KV.ops.localUploadProposalsByInstance(d.instanceKey), {})
    h.store.set(KV.ops.operationsByInstance(d.instanceKey), {
      op_mach_1: {
        operationId: 'op_mach_1',
        taskRef: 'TASK_D3',
        taskRevision: 1,
        releaseId: 'rel_mach_1',
        tool: 'capture.batch',
        source: 'machine',
        catalogRevision: 'cat_d3',
        argsDigest: 'dig1',
        status: 'running',
        stopPolling: false,
        inProgress: true,
        updatedAt: new Date().toISOString(),
      },
    })
    await h.controller.handleWorkerIdle(d.ticketId)
    expect(finishCalls).toHaveLength(0)
    expect(h.leases.getByInstanceKey(d.instanceKey)!.activeTaskState).toBe('claimed')

    // Once machine op finishes (`stopPolling: true, inProgress: false, status: 'succeeded'`), idle guard CAN seal cleanly!
    h.store.set(KV.ops.operationsByInstance(d.instanceKey), {
      op_mach_1: {
        operationId: 'op_mach_1',
        taskRef: 'TASK_D3',
        taskRevision: 1,
        releaseId: 'rel_mach_1',
        tool: 'capture.batch',
        source: 'machine',
        catalogRevision: 'cat_d3',
        argsDigest: 'dig1',
        status: 'succeeded',
        stopPolling: true,
        inProgress: false,
        updatedAt: new Date().toISOString(),
      },
    })
    await h.controller.handleWorkerIdle(d.ticketId)
    expect(finishCalls).toHaveLength(1)
    expect(finishCalls[0]).toMatchObject({ task_ref: 'TASK_D3', outcome: 'done' })
  })

  it('D4 (Protection 2): recognizes T state="completed"/"finished" in BOTH processPendingInboxTasks and beginTask, marking lease & inbox done without re-running old task', async () => {
    const taskStates = new Map<string, string>([
      ['TASK_OLD_HEALED', 'completed'],
      ['TASK_NEW_12', 'queued'],
      ['TASK_DUP_FINISHED', 'finished'],
    ])
    const claimCalls: string[] = []

    const h = await createGuardHarness(({ url, body, res }) => {
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const name = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        const tref = String(args.task_ref ?? '')
        if (name === 'get_task') {
          return sendJson(res, 200, mcpTextOk(body.id, { task_ref: tref, revision: 1, state: taskStates.get(tref) ?? 'queued', trigger_reason: 'direct_mention' }))
        }
        if (name === 'claim_task') {
          claimCalls.push(tref)
          taskStates.set(tref, 'claimed')
          return sendJson(res, 200, mcpTextOk(body.id, { claimed: true, task_ref: tref, revision: 1, state: 'claimed' }))
        }
        if (name === 'get_context') {
          return sendJson(res, 200, mcpTextOk(body.id, {
            work_order_id: 'WO-20261217-002', run_id: 'run_guard_1',
            messages: [{ msg_id: 'msg_12', seq: 12, sender_name: '程庆宇', text: '@W1 第12条新指令' }],
            next_cursor: '12', has_more: false, current_hold: null,
            catalog: { revision: 'cat_d4', unchanged: false, items: [makeOrderRelease()] },
          }))
        }
      }
      return sendJson(res, 200, { ok: true })
    })

    const d = await h.dispatchBoundWorker('WO-20261217-002')
    // Simulate local state where TASK_OLD_HEALED is still locally `claimed`, while T already self-healed it to `completed`
    h.workerMcp.enqueueTaskEvent(d.instanceKey, {
      eventId: 'evt_old', taskRef: 'TASK_OLD_HEALED', taskRevision: 1, triggerReason: 'direct_mention',
      actorId: 'worker:WO-20261217-002:W1', instanceId: 'ins_guard_1', runId: 'run_guard_1', workOrderId: 'WO-20261217-002',
    })
    h.workerMcp.updateInboxTask(d.instanceKey, 'TASK_OLD_HEALED', 1, { state: 'dispatched' })
    h.leases.updateControlStateByKey(d.instanceKey, {
      activeTaskRef: 'TASK_OLD_HEALED',
      activeTaskRevision: 1,
      activeTaskState: 'claimed',
    })

    // Enqueue TASK_NEW_12 -> processPendingInboxTasks probes get_task(TASK_OLD_HEALED) -> sees `completed` -> syncs local inbox to `done` & immediately claims TASK_NEW_12!
    h.workerMcp.enqueueTaskEvent(d.instanceKey, {
      eventId: 'evt_12', taskRef: 'TASK_NEW_12', taskRevision: 1, triggerReason: 'direct_mention',
      actorId: 'worker:WO-20261217-002:W1', instanceId: 'ins_guard_1', runId: 'run_guard_1', workOrderId: 'WO-20261217-002',
    })
    const dispatched = await h.controller.processPendingInboxTasks(d.instanceKey)
    expect(dispatched).toBe(1)
    expect(h.workerMcp.getInboxTask(d.instanceKey, 'TASK_OLD_HEALED', 1)?.state).toBe('done')
    expect(h.workerMcp.getInboxTask(d.instanceKey, 'TASK_NEW_12', 1)?.state).toBe('dispatched')
    expect(claimCalls).toEqual(['TASK_NEW_12'])

    // Replay of an already `completed`/`finished` task in `beginTask` -> marks inbox `done` & throws 410 without claiming!
    h.leases.updateControlStateByKey(d.instanceKey, { activeTaskState: 'idle', activeTaskRef: undefined, activeTaskRevision: undefined })
    h.workerMcp.enqueueTaskEvent(d.instanceKey, {
      eventId: 'evt_dup_fin', taskRef: 'TASK_DUP_FINISHED', taskRevision: 1, triggerReason: 'direct_mention',
      actorId: 'worker:WO-20261217-002:W1', instanceId: 'ins_guard_1', runId: 'run_guard_1', workOrderId: 'WO-20261217-002',
    })
    await expect(
      h.workerMcp.beginTask(d.instanceKey, { taskRef: 'TASK_DUP_FINISHED', taskRevision: 1 }),
    ).rejects.toMatchObject({ status: 410, code: 'task_expired' })
    expect(h.workerMcp.getInboxTask(d.instanceKey, 'TASK_DUP_FINISHED', 1)?.state).toBe('done')
    expect(claimCalls).toEqual(['TASK_NEW_12'])
  })

  it('D5: long-running active turn keeps working heartbeat, retains queued @ without closing old task, and executes sequentially on idle', async () => {
    const finishCalls: Array<Record<string, unknown>> = []
    const heartbeats: Array<Record<string, unknown>> = []
    const states = new Map<string, string>([['TASK_LONG', 'queued'], ['TASK_NEXT', 'queued']])

    const h = await createGuardHarness(({ url, body, res }) => {
      if (url.pathname.endsWith('/org/heartbeat')) {
        heartbeats.push(body)
        return sendJson(res, 200, { ok: true })
      }
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const name = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        const tref = String(args.task_ref ?? '')
        if (name === 'get_task') return sendJson(res, 200, mcpTextOk(body.id, { task_ref: tref, revision: 1, state: states.get(tref) ?? 'queued', trigger_reason: 'direct_mention' }))
        if (name === 'claim_task') {
          states.set(tref, 'claimed')
          return sendJson(res, 200, mcpTextOk(body.id, { claimed: true, task_ref: tref, revision: 1, state: 'claimed' }))
        }
        if (name === 'get_context') {
          return sendJson(res, 200, mcpTextOk(body.id, {
            work_order_id: 'WO-20261217-002', run_id: 'run_guard_1',
            messages: [{ msg_id: `m_${tref}`, seq: tref === 'TASK_LONG' ? 1 : 2, sender_name: '程庆宇', text: tref }],
            next_cursor: tref === 'TASK_LONG' ? '1' : '2', has_more: false, current_hold: null,
            catalog: { revision: 'cat_d5', unchanged: false, items: [makeOrderRelease()] },
          }))
        }
        if (name === 'finish_task') {
          finishCalls.push(args)
          states.set(tref, 'completed')
          return sendJson(res, 200, mcpTextOk(body.id, { ok: true, task_ref: tref, revision: 1, outcome: args.outcome, state: 'completed' }))
        }
      }
      return sendJson(res, 200, { ok: true })
    })

    const d = await h.dispatchBoundWorker('WO-20261217-002')
    h.workerMcp.enqueueTaskEvent(d.instanceKey, {
      eventId: 'evt_long', taskRef: 'TASK_LONG', taskRevision: 1, triggerReason: 'direct_mention',
      actorId: 'worker:WO-20261217-002:W1', instanceId: 'ins_guard_1', runId: 'run_guard_1', workOrderId: 'WO-20261217-002',
    })
    await h.controller.processPendingInboxTasks(d.instanceKey)
    expect(h.activeTurns.has(d.ticketId)).toBe(true)

    // While running: heartbeat reports `working`, new `@` stays queued, spurious handleWorkerIdle does NOT close TASK_LONG
    await h.controller.sendActiveHeartbeats()
    expect(heartbeats.some(hb => hb.activity_state === 'working' && hb.tool_name === 'DSH-Worker')).toBe(true)
    h.workerMcp.enqueueTaskEvent(d.instanceKey, {
      eventId: 'evt_next', taskRef: 'TASK_NEXT', taskRevision: 1, triggerReason: 'direct_mention',
      actorId: 'worker:WO-20261217-002:W1', instanceId: 'ins_guard_1', runId: 'run_guard_1', workOrderId: 'WO-20261217-002',
    })
    await h.controller.processPendingInboxTasks(d.instanceKey)
    await h.controller.handleWorkerIdle(d.ticketId)
    expect(finishCalls).toHaveLength(0)
    expect(h.workerMcp.getInboxTask(d.instanceKey, 'TASK_NEXT', 1)?.state).toBe('inbox')

    // Once turn finishes -> idle seals TASK_LONG and executes TASK_NEXT in order
    h.activeTurns.delete(d.ticketId)
    await h.controller.handleWorkerIdle(d.ticketId)
    expect(finishCalls).toHaveLength(1)
    expect(finishCalls[0]).toMatchObject({ task_ref: 'TASK_LONG', outcome: 'done' })
    expect(h.workerMcp.getInboxTask(d.instanceKey, 'TASK_NEXT', 1)?.state).toBe('dispatched')
  })

  it('D6 (Protection 4): recovers from crash/restart 409 busy via standby heartbeat + backoff timer retry, and reconciles stale local activeTaskRef immediately', async () => {
    // D6-a: Lost local `activeTaskRef` after crash -> hits `409 busy` twice -> reports `standby` heartbeat (never `working`) -> T heals after 2nd standby -> backoff retry claims queued task automatically!
    let busyCount = 2
    const workerHeartbeats: Array<Record<string, unknown>> = []
    let claimAttempts = 0

    const h = await createGuardHarness(({ url, body, res }) => {
      if (url.pathname.endsWith('/org/heartbeat')) {
        if (body.tool_name === 'DSH-Worker') workerHeartbeats.push(body)
        return sendJson(res, 200, { ok: true })
      }
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const name = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        const tref = String(args.task_ref ?? '')
        if (name === 'get_task') return sendJson(res, 200, mcpTextOk(body.id, { task_ref: tref, revision: 1, state: 'queued', trigger_reason: 'direct_mention' }))
        if (name === 'claim_task') {
          claimAttempts++
          if (busyCount > 0) {
            busyCount--
            return sendJson(res, 200, mcpTextErr(body.id, 'busy', 'orphaned claimed task still active'))
          }
          return sendJson(res, 200, mcpTextOk(body.id, { claimed: true, task_ref: tref, revision: 1, state: 'claimed' }))
        }
        if (name === 'get_context') {
          return sendJson(res, 200, mcpTextOk(body.id, {
            work_order_id: 'WO-20261217-002', run_id: 'run_guard_1',
            messages: [{ msg_id: 'msg_d6', seq: 30, sender_name: '程庆宇', text: '@W1 重启后自动恢复' }],
            next_cursor: '30', has_more: false, current_hold: null,
            catalog: { revision: 'cat_d6', unchanged: false, items: [makeOrderRelease()] },
          }))
        }
      }
      return sendJson(res, 200, { ok: true })
    }, { busyRetryDelaysMs: [25, 45, 80] })

    const d = await h.dispatchBoundWorker('WO-20261217-002')
    // Local lease lost `activeTaskRef` after crash
    h.leases.updateControlStateByKey(d.instanceKey, { activeTaskRef: undefined, activeTaskRevision: undefined, activeTaskState: 'idle' })
    h.workerMcp.enqueueTaskEvent(d.instanceKey, {
      eventId: 'evt_d6a', taskRef: 'TASK_D6_RECOVER', taskRevision: 1, triggerReason: 'direct_mention',
      actorId: 'worker:WO-20261217-002:W1', instanceId: 'ins_guard_1', runId: 'run_guard_1', workOrderId: 'WO-20261217-002',
      triggerMessageId: 'msg_d6', seq: 30, text: '@W1 重启后自动恢复',
    })

    // Initial attempt hits 409 busy -> retained in inbox, standby heartbeat emitted, backoff timer armed
    const initDispatched = await h.controller.processPendingInboxTasks(d.instanceKey)
    expect(initDispatched).toBe(0)
    expect(h.workerMcp.getInboxTask(d.instanceKey, 'TASK_D6_RECOVER', 1)?.state).toBe('inbox')
    expect(workerHeartbeats.some(hb => hb.activity_state === 'standby')).toBe(true)
    expect(workerHeartbeats.some(hb => hb.activity_state === 'working')).toBe(false)

    // Periodic idle heartbeat while waiting also reports `standby` (never `working`)
    await h.controller.sendActiveHeartbeats()
    expect(workerHeartbeats.every(hb => hb.activity_state === 'standby')).toBe(true)

    // Wait for backoff retries (25ms + 45ms) -> automatically claims & dispatches WITHOUT any new SSE event!
    const deadline = Date.now() + 2000
    while (Date.now() < deadline && h.workerMcp.getInboxTask(d.instanceKey, 'TASK_D6_RECOVER', 1)?.state !== 'dispatched') {
      await new Promise(r => setTimeout(r, 20))
    }
    expect(claimAttempts).toBe(3)
    expect(h.workerMcp.getInboxTask(d.instanceKey, 'TASK_D6_RECOVER', 1)?.state).toBe('dispatched')
    expect(h.delivered.at(-1)?.text).toContain('重启后自动恢复')

    // D6-b: Stale local `activeTaskRef` on 409 busy when `!isTurnRunning` triggers Protection 1 fallback immediately!
    let staleTaskSealed = false
    const finishCallsB: Array<Record<string, unknown>> = []
    const h2 = await createGuardHarness(({ url, body, res }) => {
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const name = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        const tref = String(args.task_ref ?? '')
        if (name === 'get_task') {
          // Simulate get_task on TASK_STALE returning 409/unknown or TASK_NEW_B returning queued
          if (tref === 'TASK_STALE_B') return sendJson(res, 200, mcpTextOk(body.id, { task_ref: tref, revision: 1, state: staleTaskSealed ? 'completed' : 'claimed' }))
          return sendJson(res, 200, mcpTextOk(body.id, { task_ref: tref, revision: 1, state: 'queued', trigger_reason: 'direct_mention' }))
        }
        if (name === 'claim_task') {
          if (!staleTaskSealed) return sendJson(res, 200, mcpTextErr(body.id, 'busy', 'stale task still claimed'))
          return sendJson(res, 200, mcpTextOk(body.id, { claimed: true, task_ref: tref, revision: 1, state: 'claimed' }))
        }
        if (name === 'finish_task') {
          finishCallsB.push(args)
          if (tref === 'TASK_STALE_B') staleTaskSealed = true
          return sendJson(res, 200, mcpTextOk(body.id, { ok: true, task_ref: tref, revision: 1, outcome: args.outcome, state: 'completed' }))
        }
        if (name === 'get_context') {
          return sendJson(res, 200, mcpTextOk(body.id, {
            work_order_id: 'WO-20261217-002', run_id: 'run_guard_1',
            messages: [{ msg_id: 'msg_d6b', seq: 31, sender_name: '程庆宇', text: '@W1 本地旧任务兜底封口' }],
            next_cursor: '31', has_more: false, current_hold: null,
            catalog: { revision: 'cat_d6b', unchanged: false, items: [makeOrderRelease()] },
          }))
        }
      }
      return sendJson(res, 200, { ok: true })
    }, { busyRetryDelaysMs: [25, 45, 80] })

    const d2 = await h2.dispatchBoundWorker('WO-20261217-002')
    // Local lease carries stale `activeTaskRef=TASK_STALE_B` after partial crash recovery while `claim_task` hits 409 busy
    h2.leases.updateControlStateByKey(d2.instanceKey, { activeTaskRef: 'TASK_STALE_B', activeTaskRevision: 1, activeTaskState: 'idle' })
    h2.workerMcp.enqueueTaskEvent(d2.instanceKey, {
      eventId: 'evt_d6b', taskRef: 'TASK_NEW_B', taskRevision: 1, triggerReason: 'direct_mention',
      actorId: 'worker:WO-20261217-002:W1', instanceId: 'ins_guard_1', runId: 'run_guard_1', workOrderId: 'WO-20261217-002',
    })
    const dispatchedB = await h2.controller.processPendingInboxTasks(d2.instanceKey)
    expect(dispatchedB).toBe(1)
    expect(finishCallsB).toHaveLength(1)
    expect(finishCallsB[0]).toMatchObject({ task_ref: 'TASK_STALE_B', outcome: 'done' })
    expect(h2.workerMcp.getInboxTask(d2.instanceKey, 'TASK_NEW_B', 1)?.state).toBe('dispatched')
  })
})
