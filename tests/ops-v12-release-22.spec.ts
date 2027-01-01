/**
 * Release #22 (U2致M、T、D、S-22号统一Agent上线修改与验收协同单) end-to-end verification tests for Role D:
 * - A05 + R2:
 *   1. Real `opsWorkerTools().ops_report_progress` sends ONLY `{ action_text, step?, total? }` (0..100 integers),
 *      strips legacy `completed`/`tool_name`/`target_name`, NEVER marks local v1.1 instance `completed`
 *      (even on final step, 100%, or `completed: true`).
 *   2. Unified v1.1 dispatcher (`executeOrderActionSinglePath`) NEVER falls back to legacy REST when binding,
 *      activeTaskRef, or catalog entry is missing; legacy mode continues working independently.
 *   3. `ops_report_progress` hitting ambiguous response (empty 202 / empty 502 / bare ok) keeps instance active
 *      and reconciles via original `operation_id` lookup without closing the run.
 *   4. Real `opsWorkerTools().ops_finish_task` verifies server receipt consistency (`task_ref`, `revision`,
 *      `outcome`, `state`, `receipt_id`) BEFORE writing local finished state; on ambiguous response checks
 *      `get_task` without mistaking timeout/unknown for completed.
 *   5. R2 full flow: engineer joins & posts normal chat during active work (0 pause, 0 extra task), W1 reports
 *      final step via real `ops_report_progress`, finishes via real `ops_finish_task`, then receives a 2nd `@`
 *      on the same work order & same W1 -> same `run_id` & `instance_id`, new `task_ref`, 1 enqueue, 1 claim,
 *      1 executor wake; explicit `agent.stop` still terminates cleanly.
 * - A06 + R3:
 *   1. Missing material confirmation (`403 material_confirmation_required`) on `upload.files`, `upload.flow`,
 *      `result.upload` -> definite rejection (`status: 'failed'`, `stop_polling: true`, `in_progress: false`),
 *      prompts 「请工程师确认本次上传材料」 (distinguishing confirmation vs uploaded), 0 jobs, 0 polls.
 *   2. Confirmed material upload (`upload.files` w/ `file_id`, `upload.flow` w/ `flow_id/revision/image_id`,
 *      `result.upload` w/ `frame_id`) -> 1 job, independent `receipt_id` (`!== batch_id`, `!== job_id`),
 *      attached work-order attachments displayed, repeated `ops_lookup_operation` returns cached terminal with
 *      0 extra polls and 0 duplicate attachments.
 *   3. Only `batch_id`, only `result_ref`, `receipt_id === batch_id`, `receipt_id === job_id`, `receipt: null`,
 *      or `receipt.state !== 'attached'` -> `unknown`, `stop_polling: false`, `in_progress: true`,
 *      display 「正在核对原操作，请勿重复上传」, suppresses duplicate upload while `unknown`.
 *   4. Accepted upload losing response (empty 202 / empty 502) -> `unknown` with original `operation_id` ->
 *      subsequent `ops_lookup_operation` receives attached receipt -> converges to `succeeded` with total 1 job;
 *      historical persisted upload records lacking independent `receipt_id` stay `unknown` on startup recovery.
 *   5. Ordinary local `ops_upload_artifact` remains completely unaffected.
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { Store } from '../src/app/store.ts'
import { opsWorkerTools } from '../src/app/tools/ops-worker.ts'
import { Engine, type Policy, type SourceScope } from '../src/core/index.ts'
import { ticketExecution } from '../src/executor/dsh.ts'
import { KV } from '../src/kv.ts'
import { OpsApiClient, OpsApiError, type AgentMcpCatalogRelease } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager } from '../src/ops/leases.ts'
import {
  UPLOAD_PROMPT_CONFIRM_REQUIRED,
  UPLOAD_PROMPT_VERIFYING,
  WorkerMcpSessionManager,
  isMachineUploadTool,
  normalizeOperationStatus,
  validateFinishTaskReceipt,
} from '../src/ops/worker-mcp.ts'
import { OpsWorkOrderController, type OpsSourceConfig } from '../src/sources/ops.ts'

const dirs: string[] = []
const stores: Store[] = []
const servers: Array<ReturnType<typeof createServer>> = []

afterEach(async () => {
  for (const s of stores.splice(0)) s.close()
  for (const srv of servers.splice(0)) await new Promise<void>(r => srv.close(() => r()))
  for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true })
})

function mcpTextOk(id: number | string, data: Record<string, unknown>, operationId?: string) {
  return {
    jsonrpc: '2.0',
    id,
    result: {
      content: [{ type: 'text', text: JSON.stringify({ ok: true, ...(operationId ? { operation_id: operationId } : {}), data }) }],
      isError: false,
    },
  }
}

function mcpTextErr(id: number | string, code: string, message: string, extra: Record<string, unknown> = {}) {
  return {
    jsonrpc: '2.0',
    id,
    result: {
      content: [{ type: 'text', text: JSON.stringify({ ok: false, code, message, ...extra }) }],
      isError: true,
    },
  }
}

function sendJson(res: ServerResponse, status: number, body: unknown) {
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8' })
  res.end(JSON.stringify(body))
}

function makeOrderRelease(tools: string[] = [
  'ops_get_work_order',
  'ops_get_run_state',
  'ops_post_message',
  'ops_list_order_machines',
  'ops_request_machine_access',
  'ops_release_machine_access',
  'ops_report_progress',
]): AgentMcpCatalogRelease {
  return {
    release_id: 'rel_order_22',
    name: '工单固定能力',
    version: '1.2',
    source: 'order',
    tools,
  }
}

function makeMachineUploadRelease(): AgentMcpCatalogRelease {
  return {
    release_id: 'rel_machine_A',
    name: 'PyCCD A',
    version: '2.0',
    source: 'machine',
    machine_label: '模拟机台A',
    app_id: 'pyccd',
    permissions: ['READ', 'CAPTURE', 'UPLOAD'],
    tools: ['read_diag', 'upload.files', 'upload.flow', 'result.upload'],
  }
}

function defaultPreDispatchedLease(token = 'opsworker_demo_22_w1'): Record<string, unknown> {
  return {
    ok: true,
    work_order_id: 'WO-DEMO-22',
    env_scope: 'demo',
    worker_actor_id: 'worker:WO-DEMO-22:W1',
    worker_suffix: 'W1',
    worker_role: 'worker',
    agent_id: 'ag_w1',
    instance_id: 'ins_22_1',
    template_id: 'tpl_dsh_worker',
    template_revision: 3,
    binding_revision: 5,
    binding_status: 'bound',
    center_bind_status: 'bound',
    run_id: 'run_22_1',
    run_revision: 1,
    lease_id: 'lease_22_1',
    lease_revision: 1,
    division_version: 1,
    protocol_mode: 'v1.1',
    worker_token_once: token,
  }
}

async function createRelease22Harness(
  routeHandler: (ctx: {
    req: IncomingMessage
    res: ServerResponse
    url: URL
    method: string
    body: Record<string, unknown>
    rawBody: string
    token: string
  }) => void | Promise<void>,
) {
  const dir = mkdtempSync(join(tmpdir(), 'dsh-release-22-'))
  dirs.push(dir)
  const store = new Store(join(dir, 'orchestrator.sqlite'))
  stores.push(store)

  const srv = createServer(async (req, res) => {
    const chunks: Buffer[] = []
    for await (const ch of req) chunks.push(ch as Buffer)
    const rawBody = Buffer.concat(chunks).toString('utf8')
    let body: Record<string, unknown> = {}
    if (rawBody.trim()) {
      try { body = JSON.parse(rawBody) as Record<string, unknown> } catch { body = {} }
    }
    const url = new URL(req.url ?? '/', 'http://127.0.0.1')
    const token = String(req.headers['authorization'] ?? '').replace(/^Bearer\s+/i, '').trim() || String(req.headers['x-bot-token'] ?? '')
    await routeHandler({ req, res, url, method: req.method ?? 'GET', body, rawBody, token })
  })
  servers.push(srv)
  await new Promise<void>(resolveReady => srv.listen(0, '127.0.0.1', resolveReady))
  const port = (srv.address() as { port: number }).port
  const baseUrl = `http://127.0.0.1:${port}/personal-assistant/center/v1`

  const masterClient = new OpsApiClient({
    baseUrl,
    token: 'opsbot_demo_master_22',
    envScope: 'demo',
    analysisHost: 'DSH-22-TEST',
    timeoutMs: 5_000,
  })
  const leases = new WorkerLeaseManager(store, () => masterClient)
  const workerMcp = new WorkerMcpSessionManager(store, leases)
  const archiver = new ContextArchiver(
    { agents: { get: () => undefined }, sessionController: { inspect: async () => ({ events: [] }) } } as never,
    leases,
  )

  const started: string[] = []
  const delivered: Array<{ ticketId: string; triggerId: string; text: string }> = []
  const activeTurns = new Set<string>()
  const halted: Array<{ ticketId: string; reason: string }> = []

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
      start: t => {
        started.push(t.id)
        const latest = t.inputs.at(-1)
        const triggerId = latest?.kind === 'trigger' ? latest.triggerId : ''
        const text = triggerId ? (store.triggers.get(triggerId)?.text ?? '') : ''
        delivered.push({ ticketId: t.id, triggerId, text })
        activeTurns.add(t.id)
      },
      deliver: t => {
        const latest = t.inputs.at(-1)
        const triggerId = latest?.kind === 'trigger' ? latest.triggerId : ''
        const text = triggerId ? (store.triggers.get(triggerId)?.text ?? '') : ''
        delivered.push({ ticketId: t.id, triggerId, text })
        activeTurns.add(t.id)
      },
      stop: () => {},
    },
    prepareTicket: (ticket, outcome) => ({ ...ticket, execution: ticketExecution(ticket, outcome, store.settings(), dir) }),
    outbox: { send: () => ({ id: 'm', status: 'queued', reused: false }), withdraw: () => {}, status: () => undefined },
  })

  const cfg: OpsSourceConfig = {
    baseUrl,
    botToken: 'opsbot_demo_master_22',
    envScope: 'demo',
    analysisHost: 'DSH-22-TEST',
    autoClaimPool: false,
    pollSeconds: 15,
    controlPollSeconds: 5,
    cleanupWorkspaceOnClose: true,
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
    isTurnRunning: id => activeTurns.has(id),
    haltWorkerTurn: async (ticketId, reason) => { halted.push({ ticketId, reason }); activeTurns.delete(ticketId) },
    killResidualJobs: async () => {},
  })

  const makeTools = (ticketId: string) => {
    const ticket = store.tickets.get(ticketId)!
    const list = opsWorkerTools({
      leases,
      workerMcp,
      archiver,
      stateDir: dir,
      cleanupWorkspaceOnClose: () => false,
      onKnowledgeSummarySubmitted: (woId, tid, cleanupDir) => controller.markArchiveJobCompleted(woId, cleanupDir, tid),
    }, ticket)
    return new Map(list.map(t => [t.name, t]))
  }

  return { dir, store, baseUrl, masterClient, leases, workerMcp, archiver, engine, controller, started, delivered, activeTurns, halted, makeTools }
}

describe('Release #22 — A05 (Progress / Finish Receipt / 2nd @) & R2', () => {
  it('A05 + R2: real ops_report_progress sends only {action_text, step?, total?} (0..100), never closes v1.1 run; engineer join causes 0 pause; real ops_finish_task validates receipt; 2nd @ keeps same run_id & instance_id with new task_ref; explicit stop terminates cleanly', async () => {
    const legacyProgressCalls: Array<Record<string, unknown>> = []
    const mcpProgressArgs: Array<Record<string, unknown>> = []
    const claimCalls: string[] = []
    const finishCalls: Array<Record<string, unknown>> = []
    let opSeq = 0

    const taskStates = new Map<string, { state: string; trigger_reason: string; text: string; msg_id: string; seq: number }>([
      ['WO_TASK_22_1', { state: 'queued', trigger_reason: 'direct_mention', text: '第一次 @W1 请核对检测项并回报进度', msg_id: 'msg_101', seq: 11 }],
      ['WO_TASK_22_2', { state: 'queued', trigger_reason: 'direct_mention', text: '第二次 @W1 继续分析第二组图', msg_id: 'msg_103', seq: 13 }],
    ])

    const h = await createRelease22Harness(({ url, body, res }) => {
      if (url.pathname.endsWith('/progress')) {
        legacyProgressCalls.push(body)
        return sendJson(res, 200, { ok: true, legacy: true })
      }
      if (url.pathname.endsWith('/mcp')) {
        const params = body.params as { name: string; arguments: Record<string, unknown> }
        const toolName = params.name
        const args = params.arguments ?? {}

        if (toolName === 'get_task') {
          const ref = String(args.task_ref)
          const t = taskStates.get(ref)
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            task_ref: ref,
            revision: Number(args.revision ?? 1),
            state: t?.state ?? 'queued',
            trigger_reason: t?.trigger_reason ?? 'direct_mention',
            trigger_message_id: t?.msg_id,
          }))
        }
        if (toolName === 'claim_task') {
          const ref = String(args.task_ref)
          claimCalls.push(ref)
          const t = taskStates.get(ref)
          if (t) t.state = 'claimed'
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            task_ref: ref,
            revision: Number(args.revision ?? 1),
            state: 'claimed',
          }))
        }
        if (toolName === 'get_context') {
          const ref = String(args.task_ref)
          const t = taskStates.get(ref)!
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            task_ref: ref,
            revision: Number(args.revision ?? 1),
            anchor_message: { msg_id: t.msg_id, seq: t.seq, sender_name: '测试工程师', sender_type: 'human', text: t.text },
            messages: [{ msg_id: t.msg_id, seq: t.seq, sender_name: '测试工程师', sender_type: 'human', text: t.text }],
            cursor: String(t.seq),
            has_more: false,
            catalog: { revision: 'cat_22_r2', items: [makeOrderRelease()] },
          }))
        }
        if (toolName === 'hub_catalog') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            revision: 'cat_22_r2',
            items: [makeOrderRelease()],
          }))
        }
        if (toolName === 'hub_describe') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            name: String(args.tool),
            description: `Order tool ${String(args.tool)}`,
            inputSchema: { type: 'object', additionalProperties: false },
            catalog_revision: 'cat_22_r2',
            effect: 'write',
            operation_id: `op_prog_${++opSeq}`,
          }))
        }
        if (toolName === 'hub_execute') {
          const targetTool = String(args.tool)
          const opId = String(args.operation_id ?? '')
          const toolArgs = (args.arguments ?? {}) as Record<string, unknown>
          if (targetTool === 'ops_report_progress') {
            mcpProgressArgs.push(toolArgs)
            // Enforce M's strict additionalProperties=false schema on wire!
            const forbidden = Object.keys(toolArgs).filter(k => k !== 'action_text' && k !== 'step' && k !== 'total')
            if (forbidden.length > 0) {
              return sendJson(res, 200, mcpTextErr(body.id as number, 'invalid_parameters', `Forbidden extra fields: ${forbidden.join(',')}`))
            }
            return sendJson(res, 200, mcpTextOk(body.id as number, {
              status: 'succeeded',
              operation_id: opId,
              receipt_id: `rcpt_${opId}`,
            }, opId))
          }
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            status: 'succeeded',
            operation_id: opId,
            receipt_id: `rcpt_${opId}`,
          }, opId))
        }
        if (toolName === 'finish_task') {
          const ref = String(args.task_ref)
          const rev = Number(args.revision ?? 1)
          const outcome = String(args.outcome)
          finishCalls.push(args)
          const t = taskStates.get(ref)
          if (t) t.state = outcome
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            ok: true,
            task_ref: ref,
            revision: rev,
            outcome,
            state: outcome,
            receipt_id: `rcpt_finish_${ref}_${rev}`,
          }))
        }
      }
      if (url.pathname.endsWith('/ack-control')) {
        return sendJson(res, 200, { ok: true, status: body.status })
      }
      return sendJson(res, 200, { ok: true })
    })

    // 1) Dispatch W1 standby (0 model starts)
    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-22', 'A05/R2 全链测试', 'W1', {
      workerSuffix: 'W1',
      instanceId: 'ins_22_1',
      preDispatchedLease: defaultPreDispatchedLease(),
    })
    expect(h.delivered).toHaveLength(0)

    // 2) First `@` arrives -> 1 enqueue, 1 claim, 1 executor delivery
    await h.controller.handleControlEvent({
      seqId: 1, event: 'agent.mentioned', eventId: 'evt_22_1', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-22', actorId: 'worker:WO-DEMO-22:W1', instanceId: 'ins_22_1',
      runId: 'run_22_1', runRevision: 1, commandId: '', action: 'mentioned',
      taskRef: 'WO_TASK_22_1', taskRevision: 1, triggerReason: 'direct_mention',
      data: { text: '第一次 @W1 请核对检测项并回报进度' },
    })
    expect(claimCalls).toEqual(['WO_TASK_22_1'])
    expect(h.delivered).toHaveLength(1)

    // 3) While W1 is working, an engineer joins & sends normal chat (NO auto-pause, NO extra task!)
    await h.controller.handleControlEvent({
      seqId: 2, event: 'work_order.message', eventId: 'evt_eng_join', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-22', actorId: 'worker:WO-DEMO-22:W1', instanceId: 'ins_22_1',
      runId: 'run_22_1', runRevision: 1, commandId: '', action: 'message',
      data: { sender_type: 'human', sender_name: '新加入工程师', text: '我进来看一下进展（不暂停 W1）', mentions: [] },
    })
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.status).toBe('active')
    expect(h.delivered).toHaveLength(1)
    expect(h.halted).toHaveLength(0)

    // 4) Use REAL `opsWorkerTools().ops_report_progress` (NOT just executeOrderAlias!)
    const tools = h.makeTools(d1.ticketId)
    const reportProg = tools.get('ops_report_progress')!
    const finishTool = tools.get('ops_finish_task')!
    const signal = new AbortController().signal

    // Verify Zod schema allows 0..100 integers and rejects out-of-range
    expect(reportProg.schema.parse({ action_text: '初始化检查', step: 0, total: 100 })).toMatchObject({ step: 0, total: 100 })
    expect(() => reportProg.schema.parse({ action_text: '非法步数', step: 101, total: 100 })).toThrow()
    expect(() => reportProg.schema.parse({ action_text: '非法负数', step: -1, total: 10 })).toThrow()

    // Report final step (3/3) WITH legacy `completed: true, tool_name, target_name`
    const parsedFinal = reportProg.schema.parse({
      action_text: '已完成全部 3 步检测项核对',
      step: 3,
      total: 3,
      tool_name: 'legacy_tool_should_strip',
      target_name: 'legacy_target_should_strip',
      completed: true,
    })
    const progRes = await reportProg.execute(parsedFinal, signal) as Record<string, unknown>
    expect(progRes.status).toBe('succeeded')
    expect(String(progRes.task_finish_notice ?? '')).toContain('ops_finish_task')
    // Wire payload MUST contain ONLY `{ action_text, step, total }`!
    expect(mcpProgressArgs).toEqual([{ action_text: '已完成全部 3 步检测项核对', step: 3, total: 3 }])
    // ZERO fallback to legacy REST progress endpoint!
    expect(legacyProgressCalls).toHaveLength(0)
    // CRITICAL A05 ASSERTION: local lease MUST remain `active` (NOT `completed`!)
    const leaseAfterProg = h.leases.getByInstanceKey(d1.instanceKey)!
    expect(leaseAfterProg.status).toBe('active')
    expect(leaseAfterProg.runId).toBe('run_22_1')
    expect(leaseAfterProg.instanceId).toBe('ins_22_1')
    expect(leaseAfterProg.activeTaskRef).toBe('WO_TASK_22_1')

    // 5) End task via REAL `opsWorkerTools().ops_finish_task`
    const finRes = await finishTool.execute(
      finishTool.schema.parse({ outcome: 'done', summary: '第一轮核对完成，返回待命' }),
      signal,
    ) as Record<string, unknown>
    expect(finRes.task_ref).toBe('WO_TASK_22_1')
    expect(finRes.receipt_id).toBe('rcpt_finish_WO_TASK_22_1_1')
    expect(finishCalls).toHaveLength(1)

    // Lease returned to standby: STILL `active`, SAME `run_id`, SAME `instance_id`, `activeTaskRef` cleared!
    const leaseStandby = h.leases.getByInstanceKey(d1.instanceKey)!
    expect(leaseStandby.status).toBe('active')
    expect(leaseStandby.runId).toBe('run_22_1')
    expect(leaseStandby.instanceId).toBe('ins_22_1')
    expect(leaseStandby.activeTaskRef).toBeUndefined()
    expect(leaseStandby.activeTaskState).toBe('done')

    // 6) Second `@` on same WO & same W1 -> SAME `run_id`, SAME `instance_id`, NEW `task_ref`, 1 enqueue, 1 claim, 1 executor delivery!
    h.activeTurns.delete(d1.ticketId)
    await h.controller.handleControlEvent({
      seqId: 3, event: 'agent.mentioned', eventId: 'evt_22_2', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-22', actorId: 'worker:WO-DEMO-22:W1', instanceId: 'ins_22_1',
      runId: 'run_22_1', runRevision: 1, commandId: '', action: 'mentioned',
      taskRef: 'WO_TASK_22_2', taskRevision: 1, triggerReason: 'direct_mention',
      data: { text: '第二次 @W1 继续分析第二组图' },
    })
    expect(claimCalls).toEqual(['WO_TASK_22_1', 'WO_TASK_22_2'])
    expect(h.delivered).toHaveLength(2)
    const leaseOnSecond = h.leases.getByInstanceKey(d1.instanceKey)!
    expect(leaseOnSecond.runId).toBe('run_22_1')
    expect(leaseOnSecond.instanceId).toBe('ins_22_1')
    expect(leaseOnSecond.activeTaskRef).toBe('WO_TASK_22_2')
    expect(h.workerMcp.getTaskInbox(d1.instanceKey).filter(i => i.taskRef === 'WO_TASK_22_2')).toHaveLength(1)

    // 7) Explicit stop still terminates cleanly
    await h.controller.handleControlEvent({
      seqId: 4, event: 'agent.stop', eventId: 'evt_22_stop', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-22', actorId: 'worker:WO-DEMO-22:W1', instanceId: 'ins_22_1',
      runId: 'run_22_1', runRevision: 2, commandId: 'cmd_stop_22', action: 'stop',
      data: { reason: '工程师明确停止' },
    })
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.status).toBe('stopped')
    expect(h.halted.some(x => x.ticketId === d1.ticketId)).toBe(true)
  })

  it('A05: unified mode never falls back to legacy REST when binding/activeTask/catalog is missing; ambiguous progress or finish_task never closes instance and verifies via lookup_operation / get_task', async () => {
    const legacyProgressCalls: Array<Record<string, unknown>> = []
    let includeProgressInCatalog = false
    let progressMode: 'empty_202' | 'normal' = 'empty_202'
    let finishMode: 'mismatch_ref' | 'empty_502_still_claimed' | 'empty_502_confirmed_done' | 'empty_receipt_id' = 'mismatch_ref'
    let remoteTaskState = 'claimed'
    let opSeq = 0
    const lookupCalls: string[] = []
    const getTaskCalls: Array<Record<string, unknown>> = []

    const h = await createRelease22Harness(({ url, body, res }) => {
      if (url.pathname.endsWith('/progress')) {
        legacyProgressCalls.push(body)
        return sendJson(res, 200, { ok: true, legacy: true })
      }
      if (url.pathname.endsWith('/mcp')) {
        const params = body.params as { name: string; arguments: Record<string, unknown> }
        const toolName = params.name
        const args = params.arguments ?? {}

        if (toolName === 'get_task') {
          getTaskCalls.push(args)
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            task_ref: String(args.task_ref),
            revision: Number(args.revision ?? 1),
            state: remoteTaskState,
            ...(remoteTaskState === 'done' ? { outcome: 'done', receipt_id: 'rcpt_fin_verified_1' } : {}),
            trigger_reason: 'direct_mention',
            trigger_message_id: 'msg_ambig_1',
          }))
        }
        if (toolName === 'claim_task') {
          remoteTaskState = 'claimed'
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            task_ref: String(args.task_ref),
            revision: Number(args.revision ?? 1),
            state: 'claimed',
          }))
        }
        if (toolName === 'get_context') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            task_ref: String(args.task_ref),
            revision: Number(args.revision ?? 1),
            anchor_message: { msg_id: 'msg_ambig_1', seq: 20, sender_name: '工程师', sender_type: 'human', text: '@W1 执行' },
            messages: [{ msg_id: 'msg_ambig_1', seq: 20, sender_name: '工程师', sender_type: 'human', text: '@W1 执行' }],
            cursor: '20',
            has_more: false,
            catalog: {
              revision: includeProgressInCatalog ? 'cat_with_prog' : 'cat_no_prog',
              items: [makeOrderRelease(includeProgressInCatalog ? ['ops_post_message', 'ops_report_progress'] : ['ops_post_message'])],
            },
          }))
        }
        if (toolName === 'hub_catalog') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            revision: includeProgressInCatalog ? 'cat_with_prog' : 'cat_no_prog',
            items: [makeOrderRelease(includeProgressInCatalog ? ['ops_post_message', 'ops_report_progress'] : ['ops_post_message'])],
          }))
        }
        if (toolName === 'hub_describe') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            name: String(args.tool),
            description: 'Progress tool',
            inputSchema: { type: 'object', additionalProperties: false },
            catalog_revision: 'cat_with_prog',
            effect: 'write',
            operation_id: `op_ambig_${++opSeq}`,
          }))
        }
        if (toolName === 'hub_execute') {
          if (progressMode === 'empty_202') {
            res.writeHead(202, { 'Content-Type': 'application/json' })
            res.end('')
            return
          }
          const opId = String(args.operation_id)
          return sendJson(res, 200, mcpTextOk(body.id as number, { status: 'succeeded', operation_id: opId, receipt_id: `rcpt_${opId}` }, opId))
        }
        if (toolName === 'lookup_operation') {
          const opId = String(args.operation_id)
          lookupCalls.push(opId)
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            operation_id: opId,
            status: 'succeeded',
            receipt_id: `rcpt_lookup_${opId}`,
          }))
        }
        if (toolName === 'finish_task') {
          if (finishMode === 'mismatch_ref') {
            return sendJson(res, 200, mcpTextOk(body.id as number, {
              ok: true,
              task_ref: 'WO_TASK_WRONG',
              revision: 1,
              outcome: 'done',
              state: 'done',
              receipt_id: 'rcpt_wrong',
            }))
          }
          if (finishMode === 'empty_receipt_id') {
            return sendJson(res, 200, mcpTextOk(body.id as number, {
              ok: true,
              task_ref: String(args.task_ref),
              revision: 1,
              outcome: 'done',
              state: 'done',
              receipt_id: '',
            }))
          }
          if (finishMode === 'empty_502_still_claimed') {
            remoteTaskState = 'claimed'
            res.writeHead(502)
            res.end('')
            return
          }
          if (finishMode === 'empty_502_confirmed_done') {
            remoteTaskState = 'done'
            res.writeHead(502)
            res.end('')
            return
          }
        }
      }
      return sendJson(res, 200, { ok: true })
    })

    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-22', 'A05 不回退与不明响应', 'W1', {
      workerSuffix: 'W1',
      instanceId: 'ins_22_1',
      preDispatchedLease: defaultPreDispatchedLease(),
    })
    const tools = h.makeTools(d1.ticketId)
    const reportProg = tools.get('ops_report_progress')!
    const lookupTool = tools.get('ops_lookup_operation')!
    const finishTool = tools.get('ops_finish_task')!
    const signal = new AbortController().signal

    // 1) Missing `activeTaskRef` or `pending_binding` on v1.1 MUST fail explicitly (NEVER fall back to legacy REST!)
    h.leases.updateControlStateByKey(d1.instanceKey, { bindingStatus: 'pending_binding', centerBindStatus: 'pending_bind' })
    await expect(
      reportProg.execute(reportProg.schema.parse({ action_text: '未绑定尝试上报', step: 1, total: 2 }), signal),
    ).rejects.toThrow(/pending_binding|绑定/)
    expect(legacyProgressCalls).toHaveLength(0)
    h.leases.updateControlStateByKey(d1.instanceKey, { bindingStatus: 'bound', centerBindStatus: 'bound' })

    await expect(
      reportProg.execute(reportProg.schema.parse({ action_text: '未领任务尝试上报', step: 1, total: 2 }), signal),
    ).rejects.toThrow(/no_active_task|禁止回退旧接口/)
    expect(legacyProgressCalls).toHaveLength(0)

    // 2) Claim task, but catalog lacks `ops_report_progress` -> MUST prompt to refresh/wait (NEVER fall back to legacy!)
    remoteTaskState = 'queued'
    await h.controller.handleControlEvent({
      seqId: 1, event: 'agent.mentioned', eventId: 'evt_ambig_1', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-22', actorId: 'worker:WO-DEMO-22:W1', instanceId: 'ins_22_1',
      runId: 'run_22_1', runRevision: 1, commandId: '', action: 'mentioned',
      taskRef: 'WO_TASK_AMBIG_1', taskRevision: 1, triggerReason: 'direct_mention', data: { text: '@W1' },
    })
    await expect(
      reportProg.execute(reportProg.schema.parse({ action_text: '缺目录尝试上报', step: 1, total: 2 }), signal),
    ).rejects.toThrow(/catalog_tool_unavailable|刷新目录|禁止回退旧接口/)
    expect(legacyProgressCalls).toHaveLength(0)

    // 3) Add `ops_report_progress` to catalog, invalidate cache, hit empty 202 -> `unknown`, instance stays active, lookup reconciles!
    includeProgressInCatalog = true
    h.workerMcp.invalidateInstance(d1.instanceKey)
    progressMode = 'empty_202'
    await expect(
      reportProg.execute(reportProg.schema.parse({ action_text: '上报最后一步', step: 2, total: 2, completed: true }), signal),
    ).rejects.toThrow(/unknown|结果不明/)
    expect(legacyProgressCalls).toHaveLength(0)
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.status).toBe('active')
    const savedProgOp = h.workerMcp.getOperationRecord(d1.instanceKey, 'op_ambig_1')
    expect(savedProgOp?.status).toBe('unknown')

    const lookedProg = await lookupTool.execute({ operation_id: 'op_ambig_1' }, signal) as Record<string, unknown>
    expect(lookedProg.status).toBe('succeeded')
    expect(lookupCalls).toEqual(['op_ambig_1'])
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.status).toBe('active')

    // 4) `finish_task` receipt mismatch (`task_ref` mismatch) -> rejected, local inbox & activeTaskRef NOT closed!
    finishMode = 'mismatch_ref'
    await expect(
      finishTool.execute(finishTool.schema.parse({ outcome: 'done', summary: '尝试结束' }), signal),
    ).rejects.toThrow(/finish_receipt_mismatch|task_ref_mismatch/)
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.activeTaskRef).toBe('WO_TASK_AMBIG_1')
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.status).toBe('active')

    // 5) `finish_task` with explicitly empty `receipt_id: ""` & Center still `claimed` -> NOT closed!
    finishMode = 'empty_receipt_id'
    await expect(
      finishTool.execute(finishTool.schema.parse({ outcome: 'done', summary: '空回执编号测试' }), signal),
    ).rejects.toThrow(/unknown|missing_receipt_id/)
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.activeTaskRef).toBe('WO_TASK_AMBIG_1')

    // 6) `finish_task` hits empty 502 while Center `get_task` still says `claimed` -> stays `unknown`, instance stays active!
    finishMode = 'empty_502_still_claimed'
    const getTaskCountBefore = getTaskCalls.length
    await expect(
      finishTool.execute(finishTool.schema.parse({ outcome: 'done', summary: '502 未完成测试' }), signal),
    ).rejects.toThrow(/unknown|尚未进入 done 终态/)
    expect(getTaskCalls.length).toBeGreaterThan(getTaskCountBefore)
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.activeTaskRef).toBe('WO_TASK_AMBIG_1')
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.status).toBe('active')

    // 7) `finish_task` hits empty 502 AFTER Center actually committed `done` -> `get_task` verifies and converges to standby!
    finishMode = 'empty_502_confirmed_done'
    const converged = await finishTool.execute(finishTool.schema.parse({ outcome: 'done', summary: '502 已落单核对' }), signal) as Record<string, unknown>
    expect(converged.verified_via_get_task).toBe(true)
    expect(converged.task_ref).toBe('WO_TASK_AMBIG_1')
    expect(converged.outcome).toBe('done')
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.activeTaskRef).toBeUndefined()
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.status).toBe('active')

    // Unit-check `validateFinishTaskReceipt` directly for revision / outcome / state / waiting_approval request_id mismatches
    expect(validateFinishTaskReceipt({ ok: true, task_ref: 'T1', revision: 2, outcome: 'done', state: 'done', receipt_id: 'r1' }, { taskRef: 'T1', taskRevision: 1, outcome: 'done' }).valid).toBe(false)
    expect(validateFinishTaskReceipt({ ok: true, task_ref: 'T1', revision: 1, outcome: 'failed', state: 'failed', receipt_id: 'r1' }, { taskRef: 'T1', taskRevision: 1, outcome: 'done' }).valid).toBe(false)
    expect(validateFinishTaskReceipt({ ok: true, task_ref: 'T1', revision: 1, outcome: 'done', state: 'claimed', receipt_id: 'r1' }, { taskRef: 'T1', taskRevision: 1, outcome: 'done' }).valid).toBe(false)
    expect(validateFinishTaskReceipt({ ok: true, task_ref: 'T1', revision: 1, outcome: 'waiting_approval', state: 'waiting_approval', request_id: 'req_wrong', receipt_id: 'r1' }, { taskRef: 'T1', taskRevision: 1, outcome: 'waiting_approval', requestId: 'req_1' }).valid).toBe(false)
    expect(validateFinishTaskReceipt({ ok: true, task_ref: 'T1', revision: 1, outcome: 'waiting_approval', state: 'waiting_approval', request_id: 'req_1', receipt_id: 'r1' }, { taskRef: 'T1', taskRevision: 1, outcome: 'waiting_approval', requestId: 'req_1' }).valid).toBe(true)
    expect(validateFinishTaskReceipt({ ok: true }, { taskRef: 'T1', taskRevision: 1, outcome: 'done' }).valid).toBe(false)
  })
})

describe('Release #22 — A06 (Machine Upload Receipt Verification, Unified Prompts & Dedup) & R3', () => {
  it('A06 + R3: covers all 4 scenarios across upload.files, upload.flow, result.upload and verifies ops_upload_artifact unaffected', async () => {
    let opSeq = 0
    let jobSeq = 0
    let uploadBehavior:
      | 'confirm_required_403'
      | 'confirmed_attached_success'
      | 'only_batch_id'
      | 'only_result_ref'
      | 'mirrored_receipt_eq_batch'
      | 'receipt_null'
      | 'receipt_pending'
      | 'empty_202_then_lookup_attached'
      | 'empty_502_then_lookup_attached' = 'confirm_required_403'

    const executeCalls: Array<{ tool: string; opId: string; args: Record<string, unknown> }> = []
    const lookupCalls: string[] = []
    const artifactUploads: Array<string> = []
    const createdJobs = new Map<string, { jobId: string; tool: string; batchId: string; receiptId: string; filename: string }>()

    const h = await createRelease22Harness(({ url, body, res }) => {
      if (url.pathname.endsWith('/transfers/upload-ticket')) {
        artifactUploads.push(url.pathname)
        return sendJson(res, 200, {
          ok: true,
          transfer_id: 'tf_local_1',
          upload_id: 'up_local_1',
          status: 'open',
          upload_url: `/personal-assistant/center/v1/transfers/up/tk_up_${'2'.repeat(32)}`,
        })
      }
      if (url.pathname.includes('/transfers/up/')) {
        return sendJson(res, 200, {
          ok: true,
          status: 'completed',
          transfer_id: 'tf_local_1',
          upload_id: 'up_local_1',
          artifact_id: 'art_local_1',
          batch_id: 'batch_local_1',
        })
      }
      if (url.pathname.includes('/artifact') || url.pathname.includes('/uploads')) {
        artifactUploads.push(url.pathname)
        return sendJson(res, 200, { ok: true, artifact_id: 'art_local_1', batch_id: 'batch_local_1' })
      }
      if (url.pathname.endsWith('/mcp')) {
        const params = body.params as { name: string; arguments: Record<string, unknown> }
        const toolName = params.name
        const args = params.arguments ?? {}

        if (toolName === 'get_task') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            task_ref: String(args.task_ref),
            revision: 1,
            state: 'queued',
            trigger_reason: 'direct_mention',
            trigger_message_id: 'msg_a06_1',
          }))
        }
        if (toolName === 'claim_task') {
          return sendJson(res, 200, mcpTextOk(body.id as number, { task_ref: String(args.task_ref), revision: 1, state: 'claimed' }))
        }
        if (toolName === 'get_context') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            task_ref: String(args.task_ref),
            revision: 1,
            anchor_message: { msg_id: 'msg_a06_1', seq: 30, sender_name: '工程师', sender_type: 'human', text: '@W1 上传机台确认材料' },
            messages: [{ msg_id: 'msg_a06_1', seq: 30, sender_name: '工程师', sender_type: 'human', text: '@W1 上传机台确认材料' }],
            cursor: '30',
            has_more: false,
            current_hold: {
              hold_id: 'hold_A_22',
              hold_revision: 2,
              machine_key: 'demo_A',
              machine_label: '模拟机台A',
              app_id: 'pyccd',
              permissions: ['READ', 'CAPTURE', 'UPLOAD'],
              status: 'active',
              activation_state: 'active',
            },
            catalog: { revision: 'cat_a06', items: [makeOrderRelease(), makeMachineUploadRelease()] },
          }))
        }
        if (toolName === 'hub_catalog') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            revision: 'cat_a06',
            items: [makeOrderRelease(), makeMachineUploadRelease()],
          }))
        }
        if (toolName === 'hub_describe') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            name: String(args.tool),
            description: `Machine upload tool ${String(args.tool)}`,
            inputSchema: { type: 'object', additionalProperties: true },
            catalog_revision: 'cat_a06',
            effect: 'job',
            operation_id: `op_up_${++opSeq}`,
          }))
        }
        if (toolName === 'hub_execute') {
          const targetTool = String(args.tool)
          const opId = String(args.operation_id)
          const toolArgs = (args.arguments ?? {}) as Record<string, unknown>
          executeCalls.push({ tool: targetTool, opId, args: toolArgs })

          if (uploadBehavior === 'confirm_required_403') {
            // 0 jobs created!
            return sendJson(res, 200, mcpTextErr(body.id as number, 'material_confirmation_required', '本次上传缺少工程师确认材料', { operation_id: opId }))
          }

          const jobId = `job_f2_${++jobSeq}`
          const batchId = `batch_f2_${jobSeq}`
          const receiptId = `rcpt_wo_attached_${jobSeq}`
          const filename = targetTool === 'upload.files'
            ? `file_${String(toolArgs.file_id ?? 'x')}.png`
            : targetTool === 'upload.flow'
              ? `flow_${String(toolArgs.flow_id ?? 'x')}_r${String(toolArgs.revision ?? 1)}.pyccd`
              : `frame_${String(toolArgs.frame_id ?? 'x')}.png`
          createdJobs.set(opId, { jobId, tool: targetTool, batchId, receiptId, filename })

          if (uploadBehavior === 'confirmed_attached_success') {
            return sendJson(res, 200, mcpTextOk(body.id as number, {
              status: 'succeeded',
              stop_polling: true,
              in_progress: false,
              operation_id: opId,
              job_id: jobId,
              batch_id: batchId,
              receipt_id: receiptId,
              result_ref: `wo://WO-DEMO-22/${batchId}`,
              receipt: { state: 'attached', receipt_id: receiptId, batch_id: batchId },
              attached_items: [{ attachment_id: `att_${jobSeq}`, batch_id: batchId, filename, size_bytes: 4096 }],
            }, opId))
          }
          if (uploadBehavior === 'only_batch_id') {
            return sendJson(res, 200, mcpTextOk(body.id as number, {
              status: 'succeeded',
              operation_id: opId,
              job_id: jobId,
              batch_id: batchId,
            }, opId))
          }
          if (uploadBehavior === 'only_result_ref') {
            return sendJson(res, 200, mcpTextOk(body.id as number, {
              status: 'succeeded',
              operation_id: opId,
              job_id: jobId,
              result_ref: `wo://WO-DEMO-22/${batchId}`,
            }, opId))
          }
          if (uploadBehavior === 'mirrored_receipt_eq_batch') {
            return sendJson(res, 200, mcpTextOk(body.id as number, {
              status: 'succeeded',
              operation_id: opId,
              job_id: jobId,
              batch_id: batchId,
              receipt_id: batchId,
            }, opId))
          }
          if (uploadBehavior === 'receipt_null') {
            return sendJson(res, 200, mcpTextOk(body.id as number, {
              status: 'succeeded',
              operation_id: opId,
              job_id: jobId,
              batch_id: batchId,
              receipt_id: receiptId,
              receipt: null,
            }, opId))
          }
          if (uploadBehavior === 'receipt_pending') {
            return sendJson(res, 200, mcpTextOk(body.id as number, {
              status: 'succeeded',
              operation_id: opId,
              job_id: jobId,
              batch_id: batchId,
              receipt_id: receiptId,
              receipt: { state: 'pending', receipt_id: receiptId, batch_id: batchId },
            }, opId))
          }
          if (uploadBehavior === 'empty_202_then_lookup_attached') {
            res.writeHead(202, { 'Content-Type': 'application/json' })
            res.end('')
            return
          }
          if (uploadBehavior === 'empty_502_then_lookup_attached') {
            res.writeHead(502)
            res.end('')
            return
          }
        }
        if (toolName === 'lookup_operation') {
          const opId = String(args.operation_id)
          lookupCalls.push(opId)
          const j = createdJobs.get(opId)
          if (!j) return sendJson(res, 200, mcpTextOk(body.id as number, { operation_id: opId, status: 'unknown' }))
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            operation_id: opId,
            status: 'succeeded',
            stop_polling: true,
            in_progress: false,
            job_id: j.jobId,
            batch_id: j.batchId,
            receipt_id: j.receiptId,
            result_ref: `wo://WO-DEMO-22/${j.batchId}`,
            receipt: { state: 'attached', receipt_id: j.receiptId, batch_id: j.batchId },
            attached_items: [{ attachment_id: `att_${j.jobId}`, batch_id: j.batchId, filename: j.filename, size_bytes: 8192 }],
          }))
        }
      }
      return sendJson(res, 200, { ok: true })
    })

    // Verify all 3 upload tool names are explicitly recognized
    expect(isMachineUploadTool('upload.files')).toBe(true)
    expect(isMachineUploadTool('upload.flow')).toBe(true)
    expect(isMachineUploadTool('result.upload')).toBe(true)

    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-22', 'A06 上传回执核对', 'W1', {
      workerSuffix: 'W1',
      instanceId: 'ins_22_1',
      preDispatchedLease: defaultPreDispatchedLease(),
    })
    await h.controller.handleControlEvent({
      seqId: 1, event: 'agent.mentioned', eventId: 'evt_a06_1', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-22', actorId: 'worker:WO-DEMO-22:W1', instanceId: 'ins_22_1',
      runId: 'run_22_1', runRevision: 1, commandId: '', action: 'mentioned',
      taskRef: 'WO_TASK_A06_1', taskRevision: 1, triggerReason: 'direct_mention', data: { text: '@W1 上传材料' },
    })

    const tools = h.makeTools(d1.ticketId)
    const hubExec = tools.get('ops_hub_execute')!
    const lookupTool = tools.get('ops_lookup_operation')!
    const artifactTool = tools.get('ops_upload_artifact')!
    const signal = new AbortController().signal

    // ==================== Scenario 1: 403 material_confirmation_required across ALL 3 upload tools (0 jobs, 0 polls) ====================
    uploadBehavior = 'confirm_required_403'
    const confirmChecks: Array<{ tool: 'upload.files' | 'upload.flow' | 'result.upload'; args: Record<string, unknown>; expectedOpId: string }> = [
      { tool: 'upload.files', args: { file_id: 'f_unconfirmed_1' }, expectedOpId: 'op_up_1' },
      { tool: 'upload.flow', args: { flow_id: 'flow_unconfirmed_1', revision: 1, image_id: 'img_u1' }, expectedOpId: 'op_up_2' },
      { tool: 'result.upload', args: { frame_id: 'frame_unconfirmed_1' }, expectedOpId: 'op_up_3' },
    ]
    for (const chk of confirmChecks) {
      let caughtErr: unknown
      try {
        await hubExec.execute({
          release_id: 'rel_machine_A',
          tool: chk.tool,
          arguments: chk.args,
        }, signal)
      } catch (err) {
        caughtErr = err
      }
      expect(caughtErr).toBeInstanceOf(OpsApiError)
      const matErr = caughtErr as OpsApiError
      expect(matErr.status).toBe(403)
      expect(matErr.code).toBe('material_confirmation_required')
      expect(matErr.message).toContain('请工程师确认本次上传材料')
      expect(matErr.message).toContain('不代表文件已上传')
      expect((matErr.detail as Record<string, unknown>).stop_polling).toBe(true)
      expect((matErr.detail as Record<string, unknown>).in_progress).toBe(false)
      expect((matErr.detail as Record<string, unknown>).uploaded).toBe(false)
      expect((matErr.detail as Record<string, unknown>).needs_material_confirmation).toBe(true)
      const actualOpId = String((matErr.detail as Record<string, unknown>).operation_id ?? '')
      expect(actualOpId).toBeTruthy()
      const rejectedRec = h.workerMcp.getOperationRecord(d1.instanceKey, actualOpId)!
      expect(rejectedRec.status).toBe('failed')
      expect(rejectedRec.stopPolling).toBe(true)
      expect(rejectedRec.inProgress).toBe(false)
      expect(rejectedRec.displayMessage).toBe(UPLOAD_PROMPT_CONFIRM_REQUIRED)
    }
    expect(createdJobs.size).toBe(0)
    // Reconciliation MUST perform 0 polls on definite 403 rejections!
    const reconAfter403 = await h.workerMcp.reconcilePendingOperations(d1.instanceKey, signal)
    expect(reconAfter403.checked).toBe(0)
    expect(lookupCalls).toHaveLength(0)

    // ==================== Scenario 2: Confirmed uploads across ALL 3 tools (`upload.files`, `upload.flow`, `result.upload`) ====================
    uploadBehavior = 'confirmed_attached_success'
    // 2a) `upload.files` (same `file_id` as prior rejected attempt -> allowed because prior was `failed`!)
    const resFiles = await hubExec.execute({
      release_id: 'rel_machine_A',
      tool: 'upload.files',
      arguments: { file_id: 'f_unconfirmed_1' },
    }, signal) as Record<string, unknown>
    expect(resFiles.status).toBe('succeeded')
    expect(resFiles.uploaded).toBe(true)
    expect(resFiles.stop_polling).toBe(true)
    expect(resFiles.in_progress).toBe(false)
    expect(resFiles.receipt_id).toBe('rcpt_wo_attached_1')
    expect(resFiles.receipt_id).not.toBe(resFiles.batch_id)
    expect(resFiles.receipt_id).not.toBe(resFiles.job_id)
    expect(Array.isArray(resFiles.attached_items)).toBe(true)
    expect((resFiles.attached_items as Array<Record<string, unknown>>)[0]!.filename).toBe('file_f_unconfirmed_1.png')
    expect(String(resFiles.display_message)).toContain('rcpt_wo_attached_1')
    expect(String(resFiles.display_message)).toContain('file_f_unconfirmed_1.png')

    // Repeated lookup of the same `operation_id` -> cached terminal, 0 extra remote lookups, 0 duplicate attachments!
    const repeatFiles = await lookupTool.execute({ operation_id: String(resFiles.operation_id) }, signal) as Record<string, unknown>
    expect(repeatFiles.status).toBe('succeeded')
    expect(repeatFiles.from_persisted_terminal).toBe(true)
    expect(repeatFiles.receipt_id).toBe('rcpt_wo_attached_1')
    expect((repeatFiles.attached_items as Array<Record<string, unknown>>)).toHaveLength(1)
    expect(lookupCalls).toHaveLength(0)

    // 2b) `upload.flow` (`flow_id`, `revision`, `image_id`)
    const resFlow = await hubExec.execute({
      release_id: 'rel_machine_A',
      tool: 'upload.flow',
      arguments: { flow_id: 'flow_07', revision: 4, image_id: 'img_99' },
    }, signal) as Record<string, unknown>
    expect(resFlow.status).toBe('succeeded')
    expect(resFlow.uploaded).toBe(true)
    expect(resFlow.receipt_id).toBe('rcpt_wo_attached_2')
    expect((resFlow.attached_items as Array<Record<string, unknown>>)[0]!.filename).toBe('flow_flow_07_r4.pyccd')

    // 2c) `result.upload` (`frame_id`)
    const resFrame = await hubExec.execute({
      release_id: 'rel_machine_A',
      tool: 'result.upload',
      arguments: { frame_id: 'frame_88' },
    }, signal) as Record<string, unknown>
    expect(resFrame.status).toBe('succeeded')
    expect(resFrame.uploaded).toBe(true)
    expect(resFrame.receipt_id).toBe('rcpt_wo_attached_3')
    expect((resFrame.attached_items as Array<Record<string, unknown>>)[0]!.filename).toBe('frame_frame_88.png')

    // ==================== Scenario 3: Only batch_id / only result_ref / receipt_id===batch_id / receipt:null / receipt.state!=='attached' ====================
    const incompleteModes: Array<{
      mode: 'only_batch_id' | 'only_result_ref' | 'mirrored_receipt_eq_batch' | 'receipt_null' | 'receipt_pending'
      tool: 'upload.files' | 'upload.flow' | 'result.upload'
      args: Record<string, unknown>
    }> = [
      { mode: 'only_batch_id', tool: 'upload.files', args: { file_id: 'f_batch_only' } },
      { mode: 'only_result_ref', tool: 'upload.flow', args: { flow_id: 'flow_ref_only', revision: 1, image_id: 'i1' } },
      { mode: 'mirrored_receipt_eq_batch', tool: 'result.upload', args: { frame_id: 'frame_mirrored' } },
      { mode: 'receipt_null', tool: 'upload.files', args: { file_id: 'f_receipt_null' } },
      { mode: 'receipt_pending', tool: 'upload.flow', args: { flow_id: 'flow_pending', revision: 2, image_id: 'i2' } },
    ]
    let firstUnknownOpId = ''
    for (const c of incompleteModes) {
      uploadBehavior = c.mode
      const r = await hubExec.execute({ release_id: 'rel_machine_A', tool: c.tool, arguments: c.args }, signal) as Record<string, unknown>
      expect(r.status).toBe('unknown')
      expect(r.stop_polling).toBe(false)
      expect(r.in_progress).toBe(true)
      expect(r.uploaded).toBe(false)
      expect(r.reason).toBe('missing_upload_receipt')
      expect(r.display_message).toBe(UPLOAD_PROMPT_VERIFYING)
      if (!firstUnknownOpId) firstUnknownOpId = String(r.operation_id)
    }

    // Duplicate upload guard: re-calling `upload.files` with `{ file_id: 'f_batch_only' }` while `unknown` MUST NOT create a 2nd job!
    const execCountBeforeDup = executeCalls.length
    const dupSuppressed = await hubExec.execute({
      release_id: 'rel_machine_A',
      tool: 'upload.files',
      arguments: { file_id: 'f_batch_only' },
    }, signal) as Record<string, unknown>
    expect(executeCalls.length).toBe(execCountBeforeDup)
    expect(dupSuppressed.duplicate_suppressed).toBe(true)
    expect(dupSuppressed.status).toBe('unknown')
    expect(dupSuppressed.operation_id).toBe(firstUnknownOpId)
    expect(dupSuppressed.display_message).toBe(UPLOAD_PROMPT_VERIFYING)

    // Also unit-check `receipt_id === job_id` -> `unknown`
    const normJobEqRcpt = normalizeOperationStatus(
      { status: 'succeeded', job_id: 'job_x', receipt_id: 'job_x', batch_id: 'batch_x' },
      { tool: 'result.upload', source: 'machine' },
    )
    expect(normJobEqRcpt.status).toBe('unknown')
    expect(normJobEqRcpt.displayMessage).toBe(UPLOAD_PROMPT_VERIFYING)

    // ==================== Scenario 4: Empty 202 & Empty 502 -> `unknown` -> lookup converges to `succeeded` (1 job total) ====================
    for (const dropMode of ['empty_202_then_lookup_attached', 'empty_502_then_lookup_attached'] as const) {
      uploadBehavior = dropMode
      const jobsBefore = createdJobs.size
      let dropErr: unknown
      try {
        await hubExec.execute({
          release_id: 'rel_machine_A',
          tool: dropMode === 'empty_202_then_lookup_attached' ? 'upload.files' : 'result.upload',
          arguments: dropMode === 'empty_202_then_lookup_attached' ? { file_id: 'f_drop_202' } : { frame_id: 'frame_drop_502' },
        }, signal)
      } catch (err) {
        dropErr = err
      }
      expect(dropErr).toBeInstanceOf(OpsApiError)
      const uErr = dropErr as OpsApiError
      expect(uErr.code).toBe('unknown')
      expect(uErr.message).toContain(UPLOAD_PROMPT_VERIFYING)
      const origOpId = String((uErr.detail as Record<string, unknown>).operation_id)
      expect(createdJobs.size).toBe(jobsBefore + 1)
      expect(h.workerMcp.getOperationRecord(d1.instanceKey, origOpId)?.status).toBe('unknown')

      // Lookup original `operation_id` -> converges to `succeeded`, total job count stays `jobsBefore + 1`!
      const recovered = await lookupTool.execute({ operation_id: origOpId }, signal) as Record<string, unknown>
      expect(recovered.status).toBe('succeeded')
      expect(recovered.stop_polling).toBe(true)
      expect(recovered.in_progress).toBe(false)
      expect(recovered.uploaded).toBe(true)
      expect(recovered.operation_id).toBe(origOpId)
      expect(Array.isArray(recovered.attached_items)).toBe(true)
      expect(createdJobs.size).toBe(jobsBefore + 1)
    }

    // Startup recovery: historical persisted upload records lacking real independent `receipt_id` MUST stay `unknown`!
    const existingOps = h.store.get(KV.ops.operationsByInstance(d1.instanceKey)) ?? {}
    h.store.set(KV.ops.operationsByInstance(d1.instanceKey), {
      ...existingOps,
      op_hist_no_rcpt: {
        operationId: 'op_hist_no_rcpt',
        taskRef: 'WO_TASK_A06_1',
        taskRevision: 1,
        releaseId: 'rel_machine_A',
        tool: 'upload.files',
        source: 'machine',
        catalogRevision: 'cat_a06',
        argsDigest: 'hist_1',
        jobId: 'job_hist_1',
        batchId: 'batch_hist_1',
        status: 'succeeded',
        updatedAt: new Date().toISOString(),
      },
      op_hist_mirrored_rcpt: {
        operationId: 'op_hist_mirrored_rcpt',
        taskRef: 'WO_TASK_A06_1',
        taskRevision: 1,
        releaseId: 'rel_machine_A',
        tool: 'result.upload',
        source: 'machine',
        catalogRevision: 'cat_a06',
        argsDigest: 'hist_2',
        jobId: 'job_hist_2',
        batchId: 'batch_hist_2',
        receiptId: 'batch_hist_2',
        status: 'succeeded',
        updatedAt: new Date().toISOString(),
      },
    })
    const pendingRecovered = h.workerMcp.recoverOperationsOnStartup(d1.instanceKey)
    expect(pendingRecovered.some(r => r.operationId === 'op_hist_no_rcpt' && r.status === 'unknown')).toBe(true)
    expect(pendingRecovered.some(r => r.operationId === 'op_hist_mirrored_rcpt' && r.status === 'unknown')).toBe(true)
    expect(h.workerMcp.getOperationRecord(d1.instanceKey, 'op_hist_no_rcpt')?.displayMessage).toBe(UPLOAD_PROMPT_VERIFYING)
    expect(h.workerMcp.getOperationRecord(d1.instanceKey, 'op_hist_mirrored_rcpt')?.displayMessage).toBe(UPLOAD_PROMPT_VERIFYING)

    // ==================== Ordinary local `ops_upload_artifact` remains completely unaffected ====================
    const localFile = join(h.dir, 'local_note.txt')
    writeFileSync(localFile, 'local artifact content unaffected by A06', 'utf8')
    const artRes = await artifactTool.execute(
      artifactTool.schema.parse({ file_path: localFile, artifact_role: 'report', note: '常规本地产物测试', post_to_chat: false }),
      signal,
    ) as Record<string, unknown>
    expect(artRes.ok).toBe(true)
    expect(artRes.artifact_id).toBe('art_local_1')
    expect(artifactUploads).toHaveLength(1)
  })
})
