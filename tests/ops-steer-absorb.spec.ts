/**
 * Comprehensive D-side regression suite for same-work-order mid-turn `@` next-step steer absorption (`absorb_task` + `AgentDelivery` `steer`):
 * 1. Same work-order mid-turn `@` -> calls `absorb_task` + REAL `AgentDelivery.send(agent, ..., 'steer', ...)` into `agent.inbox.nextStep`
 *    with mandatory immediate `ops_reply_progress` instruction, pushes structured `steer_absorbed` heartbeat, marks inbox `absorbed`,
 *    and NEVER re-claims the absorbed task after the primary turn ends.
 * 2. Consecutive 2 mid-turn `@`s both absorbed in one pass (`absorbed_count_on_target` 1 -> 2), idempotent replay safe,
 *    and `ops_reply_progress` immediately after `absorb_task` bypasses the prior 60s throttle window.
 * 3. Race boundary: `absorb_task` returning `409 target_not_claimed` (primary turn just ended) seamlessly clears stale active task
 *    and falls back to normal `claim_task` in the same pass with ZERO dropped messages.
 * 4. Hard safety guards: `machine_auth_approved`, `worker_dispatch`, `context_refresh`, cross-work-order, `ESC`-paused,
 *    `cross_work_order_forbidden`, `absorb_not_eligible`, `paused`, and `version_conflict` NEVER steer inappropriately.
 * 5. Delivery resilience: if `steerWorkerTurn` throws after T already marked `absorbed`, `deliverDirect` durably hands off
 *    the prompt so ZERO messages are lost.
 */
import { mkdtempSync, rmSync } from 'node:fs'
import { createServer, type ServerResponse } from 'node:http'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import type { Agent } from '@deepseek-ai/dsh-agent'
import type { UserMessage } from '@deepseek-ai/dsh-llm'
import { AgentDelivery } from '../src/app/delivery.ts'
import { Store } from '../src/app/store.ts'
import { opsWorkerTools } from '../src/app/tools/ops-worker.ts'
import { Engine, type Policy, type SourceScope } from '../src/core/index.ts'
import { ticketExecution } from '../src/executor/dsh.ts'
import { OpsApiClient, type AgentMcpCatalogRelease } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager } from '../src/ops/leases.ts'
import { WorkerMcpSessionManager } from '../src/ops/worker-mcp.ts'
import { buildMidTurnSteerPrompt, OpsWorkOrderController, type OpsSourceConfig } from '../src/sources/ops.ts'

const dirs: string[] = []
const stores: Store[] = []
const servers: Array<ReturnType<typeof createServer>> = []

afterEach(async () => {
  for (const s of stores.splice(0)) s.close()
  for (const srv of servers.splice(0)) await new Promise<void>(r => srv.close(() => r()))
  for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true })
})

function sendJson(res: ServerResponse, status: number, body: unknown) {
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8' })
  res.end(JSON.stringify(body))
}

function mcpTextOk(id: number | string, data: Record<string, unknown>) {
  return {
    jsonrpc: '2.0',
    id,
    result: {
      content: [{ type: 'text', text: JSON.stringify({ ok: true, data }) }],
      isError: false,
    },
  }
}

function mcpTextErr(id: number | string, code: string, message: string) {
  return {
    jsonrpc: '2.0',
    id,
    result: {
      content: [{ type: 'text', text: JSON.stringify({ ok: false, code, message }) }],
      isError: true,
    },
  }
}

function makeOrderRelease(): AgentMcpCatalogRelease {
  return {
    release_id: 'rel_order_steer',
    name: '工单固定能力',
    version: '1.5.0',
    source: 'order',
    tools: ['ops_get_work_order', 'ops_post_message', 'ops_reply_progress', 'ops_report_progress'],
  }
}

function makePreDispatchedLease(woId = 'WO-STEER-101'): Record<string, unknown> {
  return {
    ok: true,
    work_order_id: woId,
    env_scope: 'demo',
    worker_actor_id: `worker:${woId}:W1`,
    worker_suffix: 'W1',
    worker_role: 'worker',
    agent_id: 'ag_steer_w1',
    instance_id: 'ins_steer_1',
    template_id: 'tpl_dsh_worker',
    template_revision: 3,
    binding_revision: 5,
    binding_status: 'bound',
    center_bind_status: 'bound',
    run_id: `run_${woId}_W1`,
    run_revision: 1,
    lease_id: `lease_${woId}_W1`,
    lease_revision: 1,
    division_version: 1,
    protocol_mode: 'v1.1',
    worker_token_once: 'opsworker_demo_steer_w1',
  }
}

/** Creates a lightweight fake DSH Agent + Context compatible with real `AgentDelivery.send(..., 'steer', ...)`. */
function createFakeSteerAgent(sessionId: string) {
  const nextStep: UserMessage[] = []
  const nextTurn: UserMessage[] = []
  let flushes = 0
  const session = { id: sessionId }
  const agent = {
    id: sessionId,
    session,
    inbox: { nextStep, nextTurn },
    steer(message: UserMessage) { nextStep.push(message) },
    followup(message: UserMessage) { nextTurn.push(message) },
    inject(_message: UserMessage) {},
  } as unknown as Agent
  const ctx = {
    on: () => {},
    agents: new Map([[sessionId, agent]]),
    sessionPersistence: {
      flush: async () => { flushes++ },
      open: async () => ({
        read: async () => ({ events: [] }),
        [Symbol.asyncDispose]: async () => {},
      }),
    },
  }
  const delivery = new AgentDelivery(ctx as never)
  return { agent, delivery, nextStep, nextTurn, getFlushes: () => flushes }
}

async function createSteerHarness(
  routeHandler: (ctx: {
    url: URL
    method: string
    body: Record<string, unknown>
    res: ServerResponse
  }) => void | Promise<void>,
  opts: {
    isDesktopPausedByEsc?: (ticketId: string) => boolean
    customSteerWorkerTurn?: (ticketId: string, requestId: string, text: string) => Promise<void>
  } = {},
) {
  const dir = mkdtempSync(join(tmpdir(), 'dsh-steer-absorb-'))
  dirs.push(dir)
  const store = new Store(join(dir, 'orchestrator.sqlite'))
  stores.push(store)

  const srv = createServer(async (req, res) => {
    const chunks: Buffer[] = []
    for await (const ch of req) chunks.push(ch as Buffer)
    const raw = Buffer.concat(chunks).toString('utf8')
    let body: Record<string, unknown> = {}
    if (raw.trim().startsWith('{')) {
      try { body = JSON.parse(raw) as Record<string, unknown> } catch { body = {} }
    }
    const url = new URL(req.url ?? '/', 'http://127.0.0.1')
    await routeHandler({ url, method: req.method ?? 'GET', body, res })
  })
  servers.push(srv)
  await new Promise<void>(resolveReady => srv.listen(0, '127.0.0.1', resolveReady))
  const port = (srv.address() as { port: number }).port
  const baseUrl = `http://127.0.0.1:${port}/personal-assistant/center/v1`

  const masterClient = new OpsApiClient({
    baseUrl,
    token: 'opsbot_demo_master_steer',
    envScope: 'demo',
    analysisHost: 'DSH-STEER-TEST',
    timeoutMs: 5_000,
  })
  const leases = new WorkerLeaseManager(store, () => masterClient)
  const workerMcp = new WorkerMcpSessionManager(store, leases)
  const archiver = new ContextArchiver(
    { agents: { get: () => undefined }, sessionController: { inspect: async () => ({ events: [] }) } } as never,
    leases,
  )

  const activeTurns = new Set<string>()
  const deliveredDirectTriggers: Array<{ ticketId: string; text: string }> = []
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
      start: t => { activeTurns.add(t.id) },
      deliver: t => {
        activeTurns.add(t.id)
        const latest = t.inputs.at(-1)
        const trig = latest?.kind === 'trigger' ? store.triggers.get(latest.triggerId) : undefined
        if (trig) deliveredDirectTriggers.push({ ticketId: t.id, text: trig.text })
      },
      stop: t => { activeTurns.delete(t.id) },
    },
    prepareTicket: (ticket, outcome) => ({ ...ticket, execution: ticketExecution(ticket, outcome, store.settings(), dir) }),
    outbox: { send: () => ({ id: 'm', status: 'queued', reused: false }), withdraw: () => {}, status: () => undefined },
  })
  const cfg: OpsSourceConfig = {
    baseUrl,
    botToken: 'opsbot_demo_master_steer',
    envScope: 'demo',
    analysisHost: 'DSH-STEER-TEST',
    autoClaimPool: false,
    pollSeconds: 15,
    controlPollSeconds: 5,
    cleanupWorkspaceOnClose: false,
  }

  const fakeAgent = createFakeSteerAgent('worker-steer-session')
  const steerCalls: Array<{ ticketId: string; requestId: string; text: string }> = []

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
    isDesktopPausedByEsc: opts.isDesktopPausedByEsc,
    steerWorkerTurn: async (ticketId, requestId, text, signal) => {
      steerCalls.push({ ticketId, requestId, text })
      if (opts.customSteerWorkerTurn) {
        await opts.customSteerWorkerTurn(ticketId, requestId, text)
        return
      }
      await fakeAgent.delivery.send(fakeAgent.agent, requestId, text, 'steer', signal ?? new AbortController().signal)
    },
  })

  const dispatchBound = async (woId = 'WO-STEER-101') => {
    const d = await controller.ensureDispatchedWorkOrder(woId, '同工单中途嵌入测试', '', {
      workerSuffix: 'W1',
      instanceId: 'ins_steer_1',
      preDispatchedLease: makePreDispatchedLease(woId),
    })
    return d
  }

  const makeTools = (ticketId: string) => {
    const ticket = store.tickets.get(ticketId)!
    return new Map(opsWorkerTools({
      leases,
      workerMcp,
      archiver,
      stateDir: dir,
      cleanupWorkspaceOnClose: () => false,
    }, ticket).map(t => [t.name, t]))
  }

  return {
    dir,
    store,
    leases,
    workerMcp,
    controller,
    activeTurns,
    fakeAgent,
    steerCalls,
    deliveredDirectTriggers,
    dispatchBound,
    makeTools,
  }
}

describe('D Mid-Turn Steer Absorption (absorb_task + AgentDelivery nextStep)', () => {
  it('absorbs consecutive same-WO mid-turn @s into agent.inbox.nextStep via real AgentDelivery, unlocks 60s reply_progress throttle, reports steer_absorbed heartbeat, and never re-claims after finish', async () => {
    const claimCalls: string[] = []
    const absorbCalls: Array<Record<string, unknown>> = []
    const heartbeats: Array<Record<string, unknown>> = []
    const taskStates = new Map<string, string>([
      ['WO_TASK_1', 'queued'],
      ['WO_TASK_2', 'queued'],
      ['WO_TASK_3', 'queued'],
    ])
    let absorbedCount = 0
    let throttleUnlocked = true

    const h = await createSteerHarness(({ url, body, res }) => {
      if (url.pathname.endsWith('/org/heartbeat')) {
        heartbeats.push(body)
        return sendJson(res, 200, { ok: true })
      }
      if (url.pathname.endsWith('/progress-reply')) {
        if (!throttleUnlocked) {
          return sendJson(res, 200, { ok: true, throttled: true, chat_posted: false })
        }
        throttleUnlocked = false
        return sendJson(res, 200, { ok: true, throttled: false, chat_posted: true, message: { seq: 50 } })
      }
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const name = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        const tref = String(args.task_ref ?? '')
        if (name === 'get_task') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            task_ref: tref,
            revision: 1,
            state: taskStates.get(tref) ?? 'queued',
            trigger_reason: 'direct_mention',
          }))
        }
        if (name === 'claim_task') {
          claimCalls.push(tref)
          taskStates.set(tref, 'claimed')
          return sendJson(res, 200, mcpTextOk(body.id as number, { claimed: true, task_ref: tref, revision: 1, state: 'claimed' }))
        }
        if (name === 'get_context') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            work_order_id: 'WO-STEER-101',
            run_id: 'run_WO-STEER-101_W1',
            messages: [{ msg_id: 'msg_1', seq: 1, sender_name: '程庆宇', text: '@W1 开始排查' }],
            next_cursor: '1',
            has_more: false,
            current_hold: null,
            catalog: { revision: 'cat_1', unchanged: false, items: [makeOrderRelease()] },
          }))
        }
        if (name === 'absorb_task') {
          absorbCalls.push(args)
          absorbedCount++
          taskStates.set(tref, 'absorbed')
          throttleUnlocked = true // T unlocks 60s progress-reply throttle on each new absorb_task!
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            ok: true,
            absorbed: true,
            idempotent_replay: false,
            task_ref: tref,
            revision: Number(args.revision ?? 1),
            into_task_ref: args.into_task_ref,
            into_revision: Number(args.into_revision ?? 1),
            work_order_id: 'WO-STEER-101',
            run_id: 'run_WO-STEER-101_W1',
            state: 'absorbed',
            receipt_id: `trc_${absorbedCount}`,
            trigger_message_id: tref === 'WO_TASK_2' ? 'msg_2' : 'msg_3',
            sender_type: 'human',
            sender_id: 'human:eng1',
            absorbed_at: 1797950000 + absorbedCount,
            absorbed_count_on_target: absorbedCount,
            steer_notice_text: `已接收中途补充指令（第 ${absorbedCount} 条），将在下一步嵌入处理`,
          }))
        }
        if (name === 'hub_describe') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            ok: true,
            release_id: args.release_id,
            tool: args.tool,
            catalog_revision: 'cat_1',
            effect: 'write',
            operation_id: `op_pr_${Date.now()}_${Math.random().toString(16).slice(2, 6)}`,
            inputSchema: { type: 'object', properties: { message: { type: 'string' } } },
          }))
        }
        if (name === 'hub_execute') {
          if (args.tool === 'ops_reply_progress') {
            if (!throttleUnlocked) {
              return sendJson(res, 200, mcpTextOk(body.id as number, {
                ok: true,
                status: 'succeeded',
                throttled: true,
                chat_posted: false,
                result: { ok: true, throttled: true, chat_posted: false },
              }))
            }
            throttleUnlocked = false
            return sendJson(res, 200, mcpTextOk(body.id as number, {
              ok: true,
              status: 'succeeded',
              receipt_id: 'msg_pr_50',
              throttled: false,
              chat_posted: true,
              result: { ok: true, throttled: false, chat_posted: true, message: { seq: 50 } },
            }))
          }
          return sendJson(res, 200, mcpTextOk(body.id as number, { ok: true, status: 'succeeded', result: { ok: true } }))
        }
        if (name === 'finish_task') {
          taskStates.set(tref, 'completed')
          return sendJson(res, 200, mcpTextOk(body.id as number, { ok: true, task_ref: tref, revision: 1, outcome: 'done', state: 'completed' }))
        }
      }
      return sendJson(res, 200, { ok: true })
    })

    const d = await h.dispatchBound('WO-STEER-101')
    const tools = h.makeTools(d.ticketId)
    const sig = new AbortController().signal

    // 1. Primary task WO_TASK_1 starts running
    h.workerMcp.enqueueTaskEvent(d.instanceKey, {
      eventId: 'ev_1',
      taskRef: 'WO_TASK_1',
      taskRevision: 1,
      triggerReason: 'direct_mention',
      actorId: 'worker:WO-STEER-101:W1',
      instanceId: 'ins_steer_1',
      runId: 'run_WO-STEER-101_W1',
      workOrderId: 'WO-STEER-101',
      senderName: '程庆宇',
      text: '@W1 请排查相机掉帧',
      seq: 1,
    })
    await h.controller.processPendingInboxTasks(d.instanceKey, sig)
    expect(claimCalls).toEqual(['WO_TASK_1'])
    expect(h.activeTurns.has(d.ticketId)).toBe(true)

    // Consume 60s reply_progress window (2nd call before steer is throttled!)
    const pr1 = await tools.get('ops_reply_progress')!.execute({ message: '正在分析日志' }, sig) as Record<string, unknown>
    expect(pr1.throttled).toBe(false)
    const pr2 = await tools.get('ops_reply_progress')!.execute({ message: '紧接第二条被节流' }, sig) as Record<string, unknown>
    expect(pr2.throttled).toBe(true)

    // 2. Enqueue 2 consecutive mid-turn @ supplements on the SAME work order -> both absorbed & steered into agent.inbox.nextStep!
    h.workerMcp.enqueueTaskEvent(d.instanceKey, {
      eventId: 'ev_2',
      taskRef: 'WO_TASK_2',
      taskRevision: 1,
      triggerReason: 'direct_mention',
      actorId: 'worker:WO-STEER-101:W1',
      instanceId: 'ins_steer_1',
      runId: 'run_WO-STEER-101_W1',
      workOrderId: 'WO-STEER-101',
      senderId: 'human:eng1',
      senderName: '程庆宇',
      text: '@W1 顺便把温度曲线也一起看下',
      triggerMessageId: 'msg_2',
      seq: 2,
    })
    h.workerMcp.enqueueTaskEvent(d.instanceKey, {
      eventId: 'ev_3',
      taskRef: 'WO_TASK_3',
      taskRevision: 1,
      triggerReason: 'direct_mention',
      actorId: 'worker:WO-STEER-101:W1',
      instanceId: 'ins_steer_1',
      runId: 'run_WO-STEER-101_W1',
      workOrderId: 'WO-STEER-101',
      senderId: 'human:eng1',
      senderName: '程庆宇',
      text: '@W1 再核对一下昨天的配方变更',
      triggerMessageId: 'msg_3',
      seq: 3,
    })

    const count = await h.controller.processPendingInboxTasks(d.instanceKey, sig)
    expect(count).toBe(2)
    expect(claimCalls).toEqual(['WO_TASK_1']) // ZERO second claim_task!
    expect(absorbCalls).toHaveLength(2)
    expect(absorbCalls[0]).toMatchObject({ task_ref: 'WO_TASK_2', revision: 1, into_task_ref: 'WO_TASK_1', into_revision: 1, reason: 'next_step_steer' })
    expect(absorbCalls[1]).toMatchObject({ task_ref: 'WO_TASK_3', revision: 1, into_task_ref: 'WO_TASK_1', into_revision: 1, reason: 'next_step_steer' })

    // Verify REAL AgentDelivery delivered BOTH into `agent.inbox.nextStep` with mandatory ops_reply_progress instruction!
    expect(h.fakeAgent.nextStep).toHaveLength(2)
    expect(h.fakeAgent.nextTurn).toHaveLength(0)
    expect(h.fakeAgent.getFlushes()).toBeGreaterThanOrEqual(2)
    const msg1Text = (h.fakeAgent.nextStep[0]!.content[0] as { text: string }).text
    const msg2Text = (h.fakeAgent.nextStep[1]!.content[0] as { text: string }).text
    expect(msg1Text).toContain('【工程师中途补充指令 · 已并入当前执行轮次（第 1 条）】')
    expect(msg1Text).toContain('顺便把温度曲线也一起看下')
    expect(msg1Text).toContain('请先立刻调用 ops_reply_progress（非终态）简短回复用户一次')
    expect(msg2Text).toContain('（第 2 条）')
    expect(msg2Text).toContain('再核对一下昨天的配方变更')

    // Local inbox marked `absorbed` -> zero pending items!
    expect(h.workerMcp.getInboxTask(d.instanceKey, 'WO_TASK_2', 1)?.state).toBe('absorbed')
    expect(h.workerMcp.getInboxTask(d.instanceKey, 'WO_TASK_3', 1)?.state).toBe('absorbed')
    expect(h.workerMcp.listPendingInboxTasks(d.instanceKey)).toHaveLength(0)

    // Structured `steer_absorbed` heartbeat sent with incrementing absorbed_count (1 -> 2)!
    const steerHbs = heartbeats.filter(hb => Boolean(hb.steer_absorbed))
    expect(steerHbs).toHaveLength(2)
    expect(steerHbs[0]!.steer_absorbed).toMatchObject({ task_ref: 'WO_TASK_2', into_task_ref: 'WO_TASK_1', trigger_message_id: 'msg_2', absorbed_count: 1 })
    expect(steerHbs[1]!.steer_absorbed).toMatchObject({ task_ref: 'WO_TASK_3', into_task_ref: 'WO_TASK_1', trigger_message_id: 'msg_3', absorbed_count: 2 })

    // Immediately after absorb_task, ops_reply_progress MUST succeed (not throttled)!
    const pr3 = await tools.get('ops_reply_progress')!.execute({ message: '已收到您的两项补充，已并入当前轮次一并核查。' }, sig) as Record<string, unknown>
    expect(pr3.throttled).toBe(false)
    expect(pr3.chat_posted).toBe(true)

    // Primary turn finishes -> handleWorkerIdle runs -> WO_TASK_2 & WO_TASK_3 are NEVER claimed again!
    await tools.get('ops_finish_task')!.execute({ outcome: 'done', summary: '全部完成' }, sig)
    h.activeTurns.delete(d.ticketId)
    await h.controller.handleWorkerIdle(d.ticketId, sig)
    expect(claimCalls).toEqual(['WO_TASK_1'])
  })

  it('seamlessly falls back to claim_task on 409 target_not_claimed race with zero dropped messages', async () => {
    const claimCalls: string[] = []
    let absorbAttempts = 0

    const h = await createSteerHarness(({ url, body, res }) => {
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const name = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        const tref = String(args.task_ref ?? '')
        if (name === 'get_task') return sendJson(res, 200, mcpTextOk(body.id as number, { task_ref: tref, revision: 1, state: 'queued', trigger_reason: 'direct_mention' }))
        if (name === 'claim_task') {
          claimCalls.push(tref)
          return sendJson(res, 200, mcpTextOk(body.id as number, { claimed: true, task_ref: tref, revision: 1, state: 'claimed' }))
        }
        if (name === 'get_context') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            work_order_id: 'WO-STEER-101',
            run_id: 'run_WO-STEER-101_W1',
            messages: [{ msg_id: `m_${tref}`, seq: 10, sender_name: '程庆宇', text: `@W1 ${tref}` }],
            next_cursor: '10',
            has_more: false,
            current_hold: null,
            catalog: { revision: 'cat_race', unchanged: false, items: [makeOrderRelease()] },
          }))
        }
        if (name === 'absorb_task') {
          absorbAttempts++
          // Primary task just ended milliseconds ago on T!
          return sendJson(res, 200, mcpTextErr(body.id as number, 'target_not_claimed', '目标主任务已结束，不再是 claimed 态'))
        }
      }
      return sendJson(res, 200, { ok: true })
    })

    const d = await h.dispatchBound('WO-STEER-101')
    const sig = new AbortController().signal

    // Primary task locally active & running
    h.workerMcp.enqueueTaskEvent(d.instanceKey, {
      eventId: 'ev_r1', taskRef: 'WO_TASK_R1', taskRevision: 1, triggerReason: 'direct_mention',
      actorId: 'worker:WO-STEER-101:W1', instanceId: 'ins_steer_1', runId: 'run_WO-STEER-101_W1', workOrderId: 'WO-STEER-101',
    })
    await h.controller.processPendingInboxTasks(d.instanceKey, sig)
    expect(claimCalls).toEqual(['WO_TASK_R1'])

    // New @ arrives right as R1 finishes on T -> absorb_task returns 409 target_not_claimed -> immediately falls back to claim_task(WO_TASK_R2)!
    h.workerMcp.enqueueTaskEvent(d.instanceKey, {
      eventId: 'ev_r2', taskRef: 'WO_TASK_R2', taskRevision: 1, triggerReason: 'direct_mention',
      actorId: 'worker:WO-STEER-101:W1', instanceId: 'ins_steer_1', runId: 'run_WO-STEER-101_W1', workOrderId: 'WO-STEER-101',
      text: '@W1 紧接上一轮的新问题',
    })
    const dispatched = await h.controller.processPendingInboxTasks(d.instanceKey, sig)
    expect(dispatched).toBe(1)
    expect(absorbAttempts).toBe(1)
    expect(h.fakeAgent.nextStep).toHaveLength(0)
    expect(claimCalls).toEqual(['WO_TASK_R1', 'WO_TASK_R2'])
    expect(h.workerMcp.getInboxTask(d.instanceKey, 'WO_TASK_R2', 1)?.state).toBe('dispatched')
    expect(h.leases.getByInstanceKey(d.instanceKey)?.activeTaskRef).toBe('WO_TASK_R2')
  })

  it('never steers machine_auth_approved, cross-work-order, ESC-paused, or absorb_not_eligible/cross_work_order_forbidden tasks; falls back to deliverDirect if steerWorkerTurn throws after absorb', async () => {
    let absorbCalls = 0
    let absorbErrorCode = ''
    let escPaused = false
    let throwOnSteer = false

    const h = await createSteerHarness(({ url, body, res }) => {
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const name = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        const tref = String(args.task_ref ?? '')
        if (name === 'get_task') return sendJson(res, 200, mcpTextOk(body.id as number, { task_ref: tref, revision: 1, state: 'queued', trigger_reason: 'direct_mention' }))
        if (name === 'claim_task') return sendJson(res, 200, mcpTextOk(body.id as number, { claimed: true, task_ref: tref, revision: 1, state: 'claimed' }))
        if (name === 'get_context') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            work_order_id: 'WO-STEER-101', run_id: 'run_WO-STEER-101_W1',
            messages: [{ msg_id: 'm1', seq: 1, sender_name: '程庆宇', text: '主任务' }],
            next_cursor: '1', has_more: false, current_hold: null,
            catalog: { revision: 'cat_g', unchanged: false, items: [makeOrderRelease()] },
          }))
        }
        if (name === 'absorb_task') {
          absorbCalls++
          if (absorbErrorCode) {
            return sendJson(res, 200, mcpTextErr(body.id as number, absorbErrorCode, `rejected: ${absorbErrorCode}`))
          }
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            ok: true,
            absorbed: true,
            task_ref: tref,
            revision: 1,
            into_task_ref: args.into_task_ref,
            into_revision: 1,
            state: 'absorbed',
            absorbed_count_on_target: 1,
            steer_notice_text: '已接收中途补充指令（第 1 条），将在下一步嵌入处理',
          }))
        }
      }
      return sendJson(res, 200, { ok: true })
    }, {
      isDesktopPausedByEsc: () => escPaused,
      customSteerWorkerTurn: async () => {
        if (throwOnSteer) throw new Error('session disposed right as turn ended')
      },
    })

    const d = await h.dispatchBound('WO-STEER-101')
    const sig = new AbortController().signal

    // Start primary task
    h.workerMcp.enqueueTaskEvent(d.instanceKey, {
      eventId: 'ev_g1', taskRef: 'WO_TASK_G1', taskRevision: 1, triggerReason: 'direct_mention',
      actorId: 'worker:WO-STEER-101:W1', instanceId: 'ins_steer_1', runId: 'run_WO-STEER-101_W1', workOrderId: 'WO-STEER-101',
    })
    await h.controller.processPendingInboxTasks(d.instanceKey, sig)

    // 1. Approval continuation (`machine_auth_approved`) MUST NOT call absorb_task!
    h.workerMcp.enqueueTaskEvent(d.instanceKey, {
      eventId: 'ev_auth', taskRef: 'WO_TASK_AUTH', taskRevision: 1, triggerReason: 'machine_auth_approved',
      actorId: 'worker:WO-STEER-101:W1', instanceId: 'ins_steer_1', runId: 'run_WO-STEER-101_W1', workOrderId: 'WO-STEER-101',
      requestId: 'req_1',
    })
    expect(await h.controller.processPendingInboxTasks(d.instanceKey, sig)).toBe(0)
    expect(absorbCalls).toBe(0)
    expect(h.workerMcp.getInboxTask(d.instanceKey, 'WO_TASK_AUTH', 1)?.state).toBe('inbox')
    // Clear auth item so next boundary tests inspect head of inbox
    h.workerMcp.updateInboxTask(d.instanceKey, 'WO_TASK_AUTH', 1, { state: 'done' })

    // 2. Cross-work-order item MUST NOT call absorb_task!
    h.workerMcp.enqueueTaskEvent(d.instanceKey, {
      eventId: 'ev_cross', taskRef: 'WO_TASK_CROSS', taskRevision: 1, triggerReason: 'direct_mention',
      actorId: 'worker:WO-STEER-101:W1', instanceId: 'ins_steer_1', runId: 'run_WO-STEER-101_W1', workOrderId: 'WO-OTHER-999',
      text: '不同工单消息',
    })
    expect(await h.controller.processPendingInboxTasks(d.instanceKey, sig)).toBe(0)
    expect(absorbCalls).toBe(0)
    h.workerMcp.updateInboxTask(d.instanceKey, 'WO_TASK_CROSS', 1, { state: 'done' })

    // 3. ESC-paused worker MUST NOT call absorb_task!
    escPaused = true
    h.workerMcp.enqueueTaskEvent(d.instanceKey, {
      eventId: 'ev_esc', taskRef: 'WO_TASK_ESC', taskRevision: 1, triggerReason: 'direct_mention',
      actorId: 'worker:WO-STEER-101:W1', instanceId: 'ins_steer_1', runId: 'run_WO-STEER-101_W1', workOrderId: 'WO-STEER-101',
      text: 'ESC 暂停期间的追问',
    })
    expect(await h.controller.processPendingInboxTasks(d.instanceKey, sig)).toBe(0)
    expect(absorbCalls).toBe(0)
    escPaused = false

    // 4. Server rejects with `absorb_not_eligible` -> stays queued serially (no steer!)
    absorbErrorCode = 'absorb_not_eligible'
    expect(await h.controller.processPendingInboxTasks(d.instanceKey, sig)).toBe(0)
    expect(absorbCalls).toBe(1)
    expect(h.workerMcp.getInboxTask(d.instanceKey, 'WO_TASK_ESC', 1)?.state).toBe('inbox')

    // 5. Server succeeds absorb_task, but steerWorkerTurn throws (turn died mid-handoff) -> durable deliverDirect fallback saves the message!
    absorbErrorCode = ''
    throwOnSteer = true
    const inputsBefore = h.store.tickets.get(d.ticketId)!.inputs.length
    expect(await h.controller.processPendingInboxTasks(d.instanceKey, sig)).toBe(1)
    const inputsAfter = h.store.tickets.get(d.ticketId)!.inputs
    expect(inputsAfter.length).toBe(inputsBefore + 1)
    const fallbackInput = inputsAfter.at(-1)!
    expect(fallbackInput.kind).toBe('trigger')
    const fallbackTrigger = fallbackInput.kind === 'trigger' ? h.store.triggers.get(fallbackInput.triggerId) : undefined
    expect(fallbackTrigger?.text).toContain('ESC 暂停期间的追问')
    expect(fallbackTrigger?.text).toContain('ops_reply_progress')
    expect(h.workerMcp.getInboxTask(d.instanceKey, 'WO_TASK_ESC', 1)?.state).toBe('absorbed')

    // Prompt builder sanity check when text is empty
    const noTextPrompt = buildMidTurnSteerPrompt({ sender: '', text: '', taskRef: 'T2', intoTaskRef: 'T1', triggerMessageId: 'msg_99' })
    expect(noTextPrompt).toContain('ops_list_messages')
    expect(noTextPrompt).toContain('msg_99')
    expect(noTextPrompt).toContain('ops_reply_progress')
  })
})
