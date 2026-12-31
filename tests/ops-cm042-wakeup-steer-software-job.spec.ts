/**
 * CM-042 Regression Suite:
 * 1. Universal `wakeup_guidance` propagation (`/events` / `get_task` / `get_context` + safe default fallback on direct `@` mention)
 *    & built-in prompt/skill alignment (`>10s` step-1 ack + async `software_job_finished` no-polling).
 * 2. Step-1 non-terminal `ops_reply_progress` (both `message` and `text` alias, MCP + HTTP fallback, throttled graceful handling)
 *    & `ops_post_message` without prematurely ending turns.
 * 3. Async `software_job_finished` wakeup (`event="agent.mentioned"` + `trigger_reason="software_job_finished"` AND direct
 *    `event="software_job_finished"`), `software_job` structured prompt rendering (success/failure, `lease_token` stripping, secret redaction),
 *    early buffering, and non-steer isolation.
 * 4. Mid-turn `steer` anti-STCP-only-reply host guard: forwards sanitized user-facing text when the model skips `ops_reply_progress`,
 *    strictly excludes thinking/reasoning & subagents, redacts secrets, and never double-sends when the model calls the chat tool.
 */
import { mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { createServer, type ServerResponse } from 'node:http'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import type { Agent } from '@deepseek-ai/dsh-agent'
import type { UserMessage } from '@deepseek-ai/dsh-llm'
import { AgentDelivery } from '../src/app/delivery.ts'
import { Store } from '../src/app/store.ts'
import { opsWorkerTools } from '../src/app/tools/ops-worker.ts'
import { Engine, type Policy, type SourceScope } from '../src/core/index.ts'
import { ticketExecution } from '../src/executor/dsh.ts'
import { OpsApiClient, extractControlEvent, type AgentMcpCatalogRelease } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager } from '../src/ops/leases.ts'
import {
  DEFAULT_WORKER_WAKEUP_GUIDANCE,
  WorkerMcpSessionManager,
  extractSoftwareJobMeta,
} from '../src/ops/worker-mcp.ts'
import {
  OpsWorkOrderController,
  buildStructuredTaskPrompt,
  describeWorkerToolActivityPlain,
  sanitizeSteerFallbackText,
  type OpsSourceConfig,
} from '../src/sources/ops.ts'

const dirs: string[] = []
const stores: Store[] = []
const servers: Array<ReturnType<typeof createServer>> = []

afterEach(async () => {
  for (const s of stores.splice(0)) s.close()
  for (const srv of servers.splice(0)) await new Promise<void>(r => srv.close(() => r()))
  for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true })
})

function makeControlEvent(event: string, seq: number, payload: Record<string, unknown>) {
  return extractControlEvent({
    event,
    id: String(seq),
    payload,
  })
}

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

function makeOrderRelease(includeReplyProgress = true): AgentMcpCatalogRelease {
  return {
    release_id: 'rel_order_cm042',
    name: '工单固定能力',
    version: '1.5.7',
    source: 'order',
    tools: includeReplyProgress
      ? ['ops_get_work_order', 'ops_post_message', 'ops_reply_progress', 'ops_report_progress']
      : ['ops_get_work_order', 'ops_post_message', 'ops_report_progress'],
  }
}

function makePreDispatchedLease(woId = 'WO-CM042-001'): Record<string, unknown> {
  return {
    ok: true,
    work_order_id: woId,
    env_scope: 'demo',
    worker_actor_id: `worker:${woId}:W1`,
    worker_suffix: 'W1',
    worker_role: 'worker',
    agent_id: 'ag_cm042_w1',
    instance_id: 'ins_cm042_1',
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
    worker_token_once: 'opsworker_demo_cm042_w1',
  }
}

function createFakeSteerAgent(sessionId: string) {
  const nextStep: UserMessage[] = []
  const nextTurn: UserMessage[] = []
  const agent = {
    id: sessionId,
    session: { id: sessionId },
    inbox: { nextStep, nextTurn },
    steer(message: UserMessage) { nextStep.push(message) },
    followup(message: UserMessage) { nextTurn.push(message) },
    inject(_message: UserMessage) {},
  } as unknown as Agent
  const ctx = {
    on: () => {},
    agents: new Map([[sessionId, agent]]),
    sessionPersistence: {
      flush: async () => {},
      open: async () => ({
        read: async () => ({ events: [] }),
        [Symbol.asyncDispose]: async () => {},
      }),
    },
  }
  const delivery = new AgentDelivery(ctx as never)
  return { agent, delivery, nextStep, nextTurn }
}

async function createCm042Harness(
  routeHandler: (ctx: {
    url: URL
    method: string
    body: Record<string, unknown>
    res: ServerResponse
  }) => void | Promise<void>,
) {
  const dir = mkdtempSync(join(tmpdir(), 'dsh-cm042-'))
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
    token: 'opsbot_demo_master_cm042',
    envScope: 'demo',
    analysisHost: 'DSH-CM042-TEST',
    timeoutMs: 5_000,
  })
  const leases = new WorkerLeaseManager(store, () => masterClient)
  const workerMcp = new WorkerMcpSessionManager(store, leases)
  const archiver = new ContextArchiver(
    { agents: { get: () => undefined }, sessionController: { inspect: async () => ({ events: [] }) } } as never,
    leases,
  )

  const activeTurns = new Set<string>()
  const deliveredTriggers: Array<{ ticketId: string; text: string; triggerReason?: string }> = []
  const strictPolicy: Policy = {
    version: 'v1',
    paused: false,
    evalTimeoutMs: 60_000,
    gate: () => ({ admissible: false, reason: 'not_allowed' }),
    revalidate: () => false,
    admitsInferred: () => false,
  }
  const scope: SourceScope = { scope: () => ({ listened: true, observed: true }) }
  const recordDelivered = (t: { id: string; origin: { triggerId: string }; inputs: Array<{ kind: string; triggerId?: string }> }) => {
    const latest = t.inputs.at(-1)
    const trigId = latest?.kind === 'trigger' && latest.triggerId ? latest.triggerId : t.origin.triggerId
    const trig = trigId ? store.triggers.get(trigId) : undefined
    if (trig) {
      deliveredTriggers.push({
        ticketId: t.id,
        text: trig.text,
        triggerReason: typeof trig.meta?.triggerReason === 'string' ? trig.meta.triggerReason : undefined,
      })
    }
  }
  const engine = new Engine({
    repo: store,
    scope,
    policy: () => strictPolicy,
    assessor: { request: () => {}, release: () => {} },
    executor: {
      start: t => {
        activeTurns.add(t.id)
        recordDelivered(t)
      },
      deliver: t => {
        activeTurns.add(t.id)
        recordDelivered(t)
      },
      stop: t => { activeTurns.delete(t.id) },
    },
    prepareTicket: (ticket, outcome) => ({ ...ticket, execution: ticketExecution(ticket, outcome, store.settings(), dir) }),
    outbox: { send: () => ({ id: 'm', status: 'queued', reused: false }), withdraw: () => {}, status: () => undefined },
  })
  const cfg: OpsSourceConfig = {
    baseUrl,
    botToken: 'opsbot_demo_master_cm042',
    envScope: 'demo',
    analysisHost: 'DSH-CM042-TEST',
    autoClaimPool: false,
    pollSeconds: 15,
    controlPollSeconds: 5,
    cleanupWorkspaceOnClose: false,
  }
  const fakeAgent = createFakeSteerAgent('worker-cm042-session')
  const steerCalls: Array<{ ticketId: string; requestId: string; text: string }> = []
  const chatSpokenEvents: Array<{ ticketId: string; kind: string }> = []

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
    steerWorkerTurn: async (ticketId, requestId, text, signal) => {
      steerCalls.push({ ticketId, requestId, text })
      await fakeAgent.delivery.send(fakeAgent.agent, requestId, text, 'steer', signal ?? new AbortController().signal)
    },
  })

  const dispatchBound = async (woId = 'WO-CM042-001') => {
    return await controller.ensureDispatchedWorkOrder(woId, 'CM-042 综合验收测试', '', {
      workerSuffix: 'W1',
      instanceId: 'ins_cm042_1',
      preDispatchedLease: makePreDispatchedLease(woId),
    })
  }

  const makeTools = (ticketId: string) => {
    const ticket = store.tickets.get(ticketId)!
    return new Map(opsWorkerTools({
      leases,
      workerMcp,
      archiver,
      stateDir: dir,
      cleanupWorkspaceOnClose: () => false,
      onWorkerChatSpoken: (tid, kind) => {
        chatSpokenEvents.push({ ticketId: tid, kind })
        controller.recordWorkerChatSpoken(tid, kind)
      },
    }, ticket).map(t => [t.name, t]))
  }

  return {
    dir,
    store,
    leases,
    workerMcp,
    controller,
    activeTurns,
    deliveredTriggers,
    steerCalls,
    chatSpokenEvents,
    fakeAgent,
    dispatchBound,
    makeTools,
  }
}

describe('CM-042: wakeup_guidance, step-1 ack, software_job_finished, and mid-turn steer guard', () => {
  it('extracts wakeup_guidance & sanitized software_job (stripping lease_token) in extractControlEvent and propagates into Worker prompt with default fallback', async () => {
    const parsedFromPayload = makeControlEvent('agent.mentioned', 11, {
      event_id: 'ev_11',
      work_order_id: 'WO-CM042-001',
      run_id: 'run_WO-CM042-001_W1',
      task_ref: 'task_wg_1',
      trigger_reason: 'software_job_finished',
      payload: {
        wakeup_guidance: '【自定义唤醒须知】耗时超过 10 秒的任务请先简短回复收到。',
        software_job: {
          job_id: 'sj_1001',
          action: 'update',
          status: 'succeeded',
          previous_version: '0.3.60',
          target_version: '0.3.61',
          verified_version: '0.3.61',
          target_channel: 'beta',
          lease_token: 'secret_lease_must_be_dropped',
          duration_ms: 42300,
          exit_code: 0,
        },
      },
    })
    expect(parsedFromPayload.wakeupGuidance).toBe('【自定义唤醒须知】耗时超过 10 秒的任务请先简短回复收到。')
    expect(parsedFromPayload.softwareJob).toMatchObject({
      job_id: 'sj_1001',
      action: 'update',
      status: 'succeeded',
      previous_version: '0.3.60',
      target_version: '0.3.61',
      verified_version: '0.3.61',
      target_channel: 'beta',
      duration_ms: 42300,
      exit_code: 0,
    })
    expect((parsedFromPayload.softwareJob as Record<string, unknown> | undefined)?.lease_token).toBeUndefined()
    expect(extractSoftwareJobMeta({ job_id: 'sj_x', lease_token: 'should_not_pass' })).toEqual({ job_id: 'sj_x' })

    // Verify end-to-end propagation: get_context wakeup_guidance wins over event, and missing guidance falls back to DEFAULT_WORKER_WAKEUP_GUIDANCE
    let contextGuidance: string | undefined = '如预计耗时超过 10 秒，第一步请先回复一句「已收到，正在处理」再继续排查。'
    const h = await createCm042Harness(({ url, body, res }) => {
      if (url.pathname.endsWith('/org/heartbeat')) return sendJson(res, 200, { ok: true })
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const name = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        const tref = String(args.task_ref ?? '')
        if (name === 'get_task') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            task_ref: tref,
            revision: 1,
            state: 'queued',
            trigger_reason: 'direct_mention',
            ...(contextGuidance ? { wakeup_guidance: 'task-level guidance' } : {}),
          }))
        }
        if (name === 'claim_task') {
          return sendJson(res, 200, mcpTextOk(body.id as number, { claimed: true, task_ref: tref, revision: 1, state: 'claimed' }))
        }
        if (name === 'get_context') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            work_order_id: 'WO-CM042-001',
            run_id: 'run_WO-CM042-001_W1',
            messages: [{ msg_id: `msg_${tref}`, seq: tref === 'task_wg_a' ? 1 : 2, sender_name: '程庆宇', text: '@W1 请分析这个大日志包' }],
            next_cursor: tref === 'task_wg_a' ? '1' : '2',
            has_more: false,
            current_hold: null,
            ...(contextGuidance ? { wakeup_guidance: contextGuidance } : {}),
            catalog: { revision: 'cat_1', unchanged: false, items: [makeOrderRelease(true)] },
          }))
        }
      }
      return sendJson(res, 404, { ok: false })
    })

    const dispatched = await h.dispatchBound('WO-CM042-001')
    // 1) Server-provided wakeup_guidance from get_context + auto ops_reply_progress pointer
    await h.controller.handleControlEvent(makeControlEvent('agent.mentioned', 21, {
      event_id: 'ev_wg_a',
      work_order_id: 'WO-CM042-001',
      run_id: 'run_WO-CM042-001_W1',
      instance_id: 'ins_cm042_1',
      task_ref: 'task_wg_a',
      revision: 1,
      trigger_reason: 'direct_mention',
      message_id: 'msg_task_wg_a',
      seq: 1,
      sender_name: '程庆宇',
      text: '@W1 请分析这个大日志包',
      wakeup_guidance: 'event-level guidance',
    }))
    expect(h.deliveredTriggers).toHaveLength(1)
    expect(h.deliveredTriggers[0]!.text).toContain(contextGuidance)
    expect(h.deliveredTriggers[0]!.text).not.toContain('event-level guidance')
    expect(h.deliveredTriggers[0]!.text).toContain('ops_reply_progress')

    // 2) Missing wakeup_guidance on direct_mention safely falls back to DEFAULT_WORKER_WAKEUP_GUIDANCE
    h.activeTurns.delete(dispatched.ticketId)
    h.leases.updateControlStateByKey(dispatched.instanceKey, { activeTaskRef: undefined, activeTaskRevision: undefined, activeTaskState: 'idle' })
    contextGuidance = undefined
    await h.controller.handleControlEvent(makeControlEvent('agent.mentioned', 22, {
      event_id: 'ev_wg_b',
      work_order_id: 'WO-CM042-001',
      run_id: 'run_WO-CM042-001_W1',
      instance_id: 'ins_cm042_1',
      task_ref: 'task_wg_b',
      revision: 1,
      trigger_reason: 'direct_mention',
      message_id: 'msg_task_wg_b',
      seq: 2,
      sender_name: '程庆宇',
      text: '@W1 再核查一下另一台机台',
    }))
    expect(h.deliveredTriggers).toHaveLength(2)
    expect(h.deliveredTriggers[1]!.text).toContain(DEFAULT_WORKER_WAKEUP_GUIDANCE)
    expect(h.deliveredTriggers[1]!.text).toContain('10 秒')
    expect(h.deliveredTriggers[1]!.text).toContain('ops_reply_progress')

    // 3) Built-in prompts and workorder skill reflect the unified >10s rule and async software_job_finished guidance
    const repoRoot = resolve(process.cwd())
    const workerMd = readFileSync(join(repoRoot, 'prompts', 'worker.md'), 'utf8')
    const repliesMd = readFileSync(join(repoRoot, 'prompts', 'replies.md'), 'utf8')
    const skillMd = readFileSync(join(repoRoot, 'skills', 'dsh-ops-workorder', 'SKILL.md'), 'utf8')
    for (const content of [workerMd, repliesMd, skillMd]) {
      expect(content).toContain('10 秒')
      expect(content).toContain('ops_reply_progress')
    }
    for (const content of [workerMd, skillMd]) {
      expect(content).toContain('software_job_finished')
    }
    expect(repliesMd).not.toContain('超过 2~3 分钟')
    expect(skillMd).not.toContain('超过 2~3 分钟')
  })

  it('allows step-1 non-terminal ops_reply_progress (message & text alias, MCP & HTTP fallback, throttled graceful handling) and ops_post_message without ending turn', async () => {
    let includeMcpReplyProgress = true
    let nextThrottled = false
    const mcpExecutePayloads: Array<{ tool: string; args: Record<string, unknown> }> = []
    const httpReplyPayloads: Array<Record<string, unknown>> = []
    const finishCalls: Array<Record<string, unknown>> = []

    const h = await createCm042Harness(({ url, body, res }) => {
      if (url.pathname.endsWith('/org/heartbeat')) return sendJson(res, 200, { ok: true })
      if (url.pathname.endsWith('/progress-reply')) {
        httpReplyPayloads.push(body)
        if (nextThrottled) {
          return sendJson(res, 200, { ok: true, throttled: true, chat_posted: false })
        }
        return sendJson(res, 200, { ok: true, throttled: false, chat_posted: true, message: { seq: 10 } })
      }
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const name = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        if (name === 'get_task') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            task_ref: String(args.task_ref ?? 'task_step1'),
            revision: 1,
            state: 'queued',
            trigger_reason: 'direct_mention',
          }))
        }
        if (name === 'claim_task') {
          return sendJson(res, 200, mcpTextOk(body.id as number, { claimed: true, task_ref: args.task_ref, revision: 1, state: 'claimed' }))
        }
        if (name === 'get_context') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            work_order_id: 'WO-CM042-001',
            run_id: 'run_WO-CM042-001_W1',
            messages: [{ msg_id: 'msg_s1', seq: 1, sender_name: '程庆宇', text: '@W1 请查机台日志' }],
            next_cursor: '1',
            has_more: false,
            current_hold: null,
            catalog: { revision: includeMcpReplyProgress ? 'cat_mcp' : 'cat_http', unchanged: false, items: [makeOrderRelease(includeMcpReplyProgress)] },
          }))
        }
        if (name === 'hub_catalog') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            revision: includeMcpReplyProgress ? 'cat_mcp' : 'cat_http',
            unchanged: false,
            items: [makeOrderRelease(includeMcpReplyProgress)],
          }))
        }
        if (name === 'hub_describe') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            release_id: String(args.release_id ?? 'rel_order_cm042'),
            tool: String(args.tool ?? ''),
            description: 'mock order tool',
            input_schema: { type: 'object', properties: {} },
          }))
        }
        if (name === 'hub_execute') {
          const toolName = String(args.tool ?? '')
          const innerArgs = (args.arguments ?? {}) as Record<string, unknown>
          mcpExecutePayloads.push({ tool: toolName, args: innerArgs })
          if (toolName === 'ops_reply_progress') {
            return sendJson(res, 200, mcpTextOk(body.id as number, {
              status: 'succeeded',
              operation_id: `op_rp_${mcpExecutePayloads.length}`,
              result: nextThrottled
                ? { ok: true, throttled: true, chat_posted: false }
                : { ok: true, throttled: false, chat_posted: true, message: { seq: 11 } },
            }))
          }
          if (toolName === 'ops_post_message') {
            return sendJson(res, 200, mcpTextOk(body.id as number, {
              status: 'succeeded',
              operation_id: `op_pm_${mcpExecutePayloads.length}`,
              result: { ok: true, message_id: 'msg_out_1', seq: 12 },
            }))
          }
        }
        if (name === 'finish_task') {
          finishCalls.push(args)
          return sendJson(res, 200, mcpTextOk(body.id as number, { finished: true }))
        }
      }
      return sendJson(res, 404, { ok: false })
    })

    const dispatched = await h.dispatchBound('WO-CM042-001')
    await h.controller.handleControlEvent(makeControlEvent('agent.mentioned', 31, {
      event_id: 'ev_step1',
      work_order_id: 'WO-CM042-001',
      run_id: 'run_WO-CM042-001_W1',
      instance_id: 'ins_cm042_1',
      task_ref: 'task_step1',
      revision: 1,
      trigger_reason: 'direct_mention',
      message_id: 'msg_s1',
      seq: 1,
      sender_name: '程庆宇',
      text: '@W1 请查机台日志',
    }))

    const tools = h.makeTools(dispatched.ticketId)
    const replyProgress = tools.get('ops_reply_progress')!
    const postMessage = tools.get('ops_post_message')!
    const sig = new AbortController().signal

    // Schema rejects blank/empty calls
    expect(replyProgress.schema.safeParse({}).success).toBe(false)
    expect(replyProgress.schema.safeParse({ message: '   ' }).success).toBe(false)

    // Step-1 call with standard `message` via MCP order alias
    const r1 = await replyProgress.execute({ message: '已收到，正在拉取机台日志并核查…', stage: 'working' }, sig) as Record<string, unknown>
    expect(r1.status).toBe('succeeded')
    expect(mcpExecutePayloads).toHaveLength(1)
    expect(mcpExecutePayloads[0]).toEqual({
      tool: 'ops_reply_progress',
      args: { message: '已收到，正在拉取机台日志并核查…', stage: 'working' },
    })
    expect(h.chatSpokenEvents).toHaveLength(1)

    // Step-1 alias `{ text: "..." }` also succeeds and normalizes to `message`
    const r2 = await replyProgress.execute({ text: '已收到，开始检查附件压缩包。' }, sig) as Record<string, unknown>
    expect(r2.status).toBe('succeeded')
    expect(mcpExecutePayloads[1]!.args).toEqual({ message: '已收到，开始检查附件压缩包。' })
    expect(h.chatSpokenEvents).toHaveLength(2)

    // MCP wrapped `chat_posted: false, throttled: true` does NOT throw and does NOT mark chat spoken
    nextThrottled = true
    const r3 = await replyProgress.execute({ message: '再次更新进度' }, sig) as Record<string, unknown>
    expect((r3.result as Record<string, unknown>).throttled).toBe(true)
    expect(h.chatSpokenEvents).toHaveLength(2)

    // HTTP fallback path when catalog does not include ops_reply_progress
    includeMcpReplyProgress = false
    nextThrottled = false
    await h.workerMcp.refreshCatalog(dispatched.instanceKey, { force: true })
    const r4 = await replyProgress.execute({ text: '已收到，正在通过 HTTP 回退发送进度。' }, sig) as Record<string, unknown>
    expect(r4.ok).toBe(true)
    expect(r4.chat_posted).toBe(true)
    expect(httpReplyPayloads).toHaveLength(1)
    expect(httpReplyPayloads[0]!.message).toBe('已收到，正在通过 HTTP 回退发送进度。')
    expect(h.chatSpokenEvents).toHaveLength(3)

    // ops_post_message on step 1 is also non-terminal
    const r5 = await postMessage.execute({ text: '已收到，同步在工单发一条简短确认。' }, sig) as Record<string, unknown>
    expect(r5.status).toBe('succeeded')
    expect(h.chatSpokenEvents).toHaveLength(4)

    // Strictly non-terminal: active task stays `claimed` and zero `finish_task` calls occurred
    expect(h.leases.getByInstanceKey(dispatched.instanceKey)?.activeTaskState).toBe('claimed')
    expect(finishCalls).toHaveLength(0)
  })

  it('handles software_job_finished wakeups (both agent.mentioned and direct event, success & redacted failure) without dropping or misrouting to steer', async () => {
    const absorbCalls: Array<Record<string, unknown>> = []
    const claimCalls: string[] = []
    const softwareJobByTask = new Map<string, Record<string, unknown>>([
      ['task_sj_ok', {
        job_id: 'sj_ok_001',
        action: 'update',
        status: 'succeeded',
        previous_version: '0.3.60',
        target_version: '0.3.61',
        verified_version: '0.3.61',
        target_channel: 'beta',
        target_machine_label: '兰溪锂威 / 3-2下料',
        target_machine_uuid: 'uuid-demo-001',
        backup_dir: 'D:\\PyCCD\\backups\\0.3.60',
        duration_ms: 68400,
        exit_code: 0,
        lease_token: 'leaked_lease_token_drop_me',
      }],
      ['task_sj_fail', {
        job_id: 'sj_fail_002',
        action: 'deploy',
        status: 'failed',
        previous_version: '0.3.60',
        target_version: '0.3.61',
        target_channel: 'stable',
        error_code: 'VERIFY_FAILED',
        error: 'health check failed with Bearer eyJhbGciOiJIUzI1NiJ9.secret.sig',
        stderr_tail: 'Traceback:\nAuthorization: opsworker_live_secret_token_99999\nExit 1',
        exit_code: 1,
      }],
    ])

    const h = await createCm042Harness(({ url, body, res }) => {
      if (url.pathname.endsWith('/org/heartbeat')) return sendJson(res, 200, { ok: true })
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const name = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        const tref = String(args.task_ref ?? '')
        if (name === 'get_task') {
          const sj = softwareJobByTask.get(tref)
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            task_ref: tref,
            revision: 1,
            state: 'queued',
            trigger_reason: sj ? 'software_job_finished' : 'direct_mention',
            ...(sj ? { software_job: sj } : {}),
          }))
        }
        if (name === 'claim_task') {
          claimCalls.push(tref)
          return sendJson(res, 200, mcpTextOk(body.id as number, { claimed: true, task_ref: tref, revision: 1, state: 'claimed' }))
        }
        if (name === 'absorb_task') {
          absorbCalls.push(args)
          return sendJson(res, 200, mcpTextOk(body.id as number, { absorbed: true }))
        }
        if (name === 'get_context') {
          const sj = softwareJobByTask.get(tref)
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            work_order_id: 'WO-CM042-001',
            run_id: 'run_WO-CM042-001_W1',
            messages: sj ? [] : [{ msg_id: 'msg_init', seq: 1, sender_name: '程庆宇', text: '@W1 升级软件' }],
            next_cursor: '1',
            has_more: false,
            current_hold: null,
            ...(sj ? { software_job: sj } : {}),
            catalog: { revision: 'cat_sj', unchanged: false, items: [makeOrderRelease(true)] },
          }))
        }
      }
      return sendJson(res, 404, { ok: false })
    })

    const dispatched = await h.dispatchBound('WO-CM042-001')

    // Start primary turn first so we verify software_job_finished is NOT misrouted into mid-turn steer
    await h.controller.handleControlEvent(makeControlEvent('agent.mentioned', 41, {
      event_id: 'ev_init',
      work_order_id: 'WO-CM042-001',
      run_id: 'run_WO-CM042-001_W1',
      instance_id: 'ins_cm042_1',
      task_ref: 'task_primary',
      revision: 1,
      trigger_reason: 'direct_mention',
      message_id: 'msg_init',
      seq: 1,
      sender_name: '程庆宇',
      text: '@W1 升级软件',
    }))
    expect(h.activeTurns.has(dispatched.ticketId)).toBe(true)

    // 1) Outer event="agent.mentioned" + trigger_reason="software_job_finished" arrives while busy -> queued, NOT steered
    await h.controller.handleControlEvent(makeControlEvent('agent.mentioned', 42, {
      event_id: 'ev_sj_ok',
      work_order_id: 'WO-CM042-001',
      run_id: 'run_WO-CM042-001_W1',
      instance_id: 'ins_cm042_1',
      task_ref: 'task_sj_ok',
      revision: 1,
      trigger_reason: 'software_job_finished',
      payload: { software_job: softwareJobByTask.get('task_sj_ok') },
    }))
    expect(absorbCalls).toHaveLength(0)
    expect(h.steerCalls).toHaveLength(0)
    expect(h.deliveredTriggers).toHaveLength(1)

    // End primary turn and drain inbox -> software_job_finished wakes Worker with structured prompt even though messages=[]
    h.activeTurns.delete(dispatched.ticketId)
    h.leases.updateControlStateByKey(dispatched.instanceKey, { activeTaskRef: undefined, activeTaskRevision: undefined, activeTaskState: 'idle' })
    await h.controller.processPendingInboxTasks(dispatched.instanceKey)
    expect(claimCalls).toContain('task_sj_ok')
    expect(h.deliveredTriggers).toHaveLength(2)
    const okPrompt = h.deliveredTriggers[1]!.text
    expect(okPrompt).toContain('[software_job_finished]')
    expect(okPrompt).toContain('sj_ok_001')
    expect(okPrompt).toContain('0.3.60 -> 0.3.61')
    expect(okPrompt).toContain('verified_version')
    expect(okPrompt).toContain('0.3.61')
    expect(okPrompt).toContain('D:\\PyCCD\\backups\\0.3.60')
    expect(okPrompt).not.toContain('leaked_lease_token_drop_me')

    // 2) Direct event="software_job_finished" with failed outcome & secrets in error/stderr_tail -> redacted!
    h.activeTurns.delete(dispatched.ticketId)
    h.leases.updateControlStateByKey(dispatched.instanceKey, { activeTaskRef: undefined, activeTaskRevision: undefined, activeTaskState: 'idle' })
    await h.controller.handleControlEvent(makeControlEvent('software_job_finished', 43, {
      event_id: 'ev_sj_fail',
      work_order_id: 'WO-CM042-001',
      run_id: 'run_WO-CM042-001_W1',
      instance_id: 'ins_cm042_1',
      task_ref: 'task_sj_fail',
      revision: 1,
      payload: { software_job: softwareJobByTask.get('task_sj_fail') },
    }))
    expect(claimCalls).toContain('task_sj_fail')
    expect(h.deliveredTriggers).toHaveLength(3)
    const failPrompt = h.deliveredTriggers[2]!.text
    expect(failPrompt).toContain('[software_job_finished]')
    expect(failPrompt).toContain('sj_fail_002')
    expect(failPrompt).toContain('VERIFY_FAILED')
    expect(failPrompt).toContain('stderr_tail')
    expect(failPrompt).not.toContain('opsworker_live_secret_token_99999')
    expect(failPrompt).not.toContain('eyJhbGciOiJIUzI1NiJ9.secret.sig')

    // Plain-language progress label mapping for software.* tools
    expect(describeWorkerToolActivityPlain('ops_hub_execute', { tool: 'software.update' })?.stage).toBe('waiting_tool')
    expect(describeWorkerToolActivityPlain('ops_hub_execute', { tool: 'software.status' })?.stage).toBe('working')
    expect(buildStructuredTaskPrompt({
      woId: 'WO-CM042-001',
      taskRef: 'task_x',
      taskRevision: 1,
      triggerReason: 'software_job_finished',
      currentHold: null,
      softwareJob: { job_id: 'sj_direct', action: 'rollback', status: 'succeeded', previous_version: '0.3.61', target_version: '0.3.60' },
    })).toContain('回滚')
  })

  it('guards mid-turn steer against STCP-only replies: sanitizes & forwards user text when model skips ops_reply_progress, excludes thinking/subagents, and avoids double-send', async () => {
    // Unit-check sanitizer first
    expect(sanitizeSteerFallbackText('<think>内部推理不应外发</think>收到，我先改查相机掉线日志。')).toBe('收到，我先改查相机掉线日志。')
    expect(sanitizeSteerFallbackText('<thinking>未闭合思维链')).toBe('')
    expect(sanitizeSteerFallbackText('{"tool":"ops_hub_execute","ok":true}')).toBe('')
    expect(sanitizeSteerFallbackText('```json\n{"a":1}\n```')).toBe('')
    const redacted = sanitizeSteerFallbackText('收到，正在排查（令牌 opsworker_secret_abcdef123456 不会外发）')
    expect(redacted).toContain('收到，正在排查')
    expect(redacted).not.toContain('opsworker_secret_abcdef123456')

    const progressReplies: Array<Record<string, unknown>> = []
    const taskStates = new Map<string, string>([
      ['WO_STEER_MAIN', 'queued'],
      ['WO_STEER_S1', 'queued'],
      ['WO_STEER_S2', 'queued'],
      ['WO_STEER_S3', 'queued'],
    ])
    let absorbedCount = 0

    const h = await createCm042Harness(({ url, body, res }) => {
      if (url.pathname.endsWith('/org/heartbeat')) return sendJson(res, 200, { ok: true })
      if (url.pathname.endsWith('/progress-reply')) {
        progressReplies.push(body)
        return sendJson(res, 200, { ok: true, throttled: false, chat_posted: true, message: { seq: 80 + progressReplies.length } })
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
          taskStates.set(tref, 'claimed')
          return sendJson(res, 200, mcpTextOk(body.id as number, { claimed: true, task_ref: tref, revision: 1, state: 'claimed' }))
        }
        if (name === 'get_context') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            work_order_id: 'WO-CM042-001',
            run_id: 'run_WO-CM042-001_W1',
            messages: [{ msg_id: 'msg_main', seq: 1, sender_name: '程庆宇', text: '@W1 开始排查' }],
            next_cursor: '1',
            has_more: false,
            current_hold: null,
            catalog: { revision: 'cat_st', unchanged: false, items: [makeOrderRelease(false)] },
          }))
        }
        if (name === 'absorb_task') {
          absorbedCount++
          taskStates.set(tref, 'absorbed')
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            ok: true,
            absorbed: true,
            task_ref: tref,
            revision: 1,
            into_task_ref: args.into_task_ref,
            into_revision: 1,
            absorbed_count_on_target: absorbedCount,
            text: tref === 'WO_STEER_S1' ? '先停手，改看相机掉线' : tref === 'WO_STEER_S2' ? '顺便看下曝光参数' : '最后确认版本号',
          }))
        }
      }
      return sendJson(res, 404, { ok: false })
    })

    const dispatched = await h.dispatchBound('WO-CM042-001')
    // Start primary turn
    await h.controller.handleControlEvent(makeControlEvent('agent.mentioned', 51, {
      event_id: 'ev_st_main',
      work_order_id: 'WO-CM042-001',
      run_id: 'run_WO-CM042-001_W1',
      instance_id: 'ins_cm042_1',
      task_ref: 'WO_STEER_MAIN',
      revision: 1,
      trigger_reason: 'direct_mention',
      message_id: 'msg_main',
      seq: 1,
      sender_name: '程庆宇',
      text: '@W1 开始排查',
    }))

    // Case A: Mid-turn steer S1 -> subagent emits text (MUST IGNORE) -> main model emits reasoning + user text + non-chat tool_call
    await h.controller.handleControlEvent(makeControlEvent('agent.mentioned', 52, {
      event_id: 'ev_st_s1',
      work_order_id: 'WO-CM042-001',
      run_id: 'run_WO-CM042-001_W1',
      instance_id: 'ins_cm042_1',
      task_ref: 'WO_STEER_S1',
      revision: 1,
      trigger_reason: 'direct_mention',
      message_id: 'msg_s1',
      seq: 2,
      sender_name: '程庆宇',
      text: '@W1 先停手，改看相机掉线',
    }))
    expect(h.steerCalls).toHaveLength(1)

    // Subagent message must NEVER leak or trigger fallback
    h.controller.recordWorkerSessionEvent(dispatched.ticketId, 'subagent-sess-1', {
      type: 'assistant/message',
      seq: 1,
      time: Date.now(),
      data: {
        message: {
          content: [
            { type: 'text', text: '子智能体内部草稿，绝不能发往工单' },
            { type: 'tool_call', name: 'ops_hub_execute' },
          ],
        },
      },
    }, { subagent: true })
    await new Promise(r => setTimeout(r, 20))
    expect(progressReplies).toHaveLength(0)

    // Main Worker emits reasoning + natural-language ack + non-chat tool_call (skips ops_reply_progress)
    h.controller.recordWorkerSessionEvent(dispatched.ticketId, 'worker-cm042-session', {
      type: 'assistant/message',
      seq: 2,
      time: Date.now(),
      data: {
        message: {
          content: [
            { type: 'reasoning', text: '内部思维链：用户让我先改查相机掉线，不要泄漏这段思考。' },
            { type: 'text', text: '<think>隐藏草稿</think>收到，我立刻切去核查相机掉线日志（token=opsworker_secret_12345）。' },
            { type: 'tool_call', name: 'ops_hub_execute' },
          ],
        },
      },
    })
    await new Promise(r => setTimeout(r, 30))
    expect(progressReplies).toHaveLength(1)
    expect(progressReplies[0]!.request_id).toBe('prply_steer_fb_WO_STEER_S1')
    expect(String(progressReplies[0]!.message)).toContain('收到，我立刻切去核查相机掉线日志')
    expect(String(progressReplies[0]!.message)).not.toContain('内部思维链')
    expect(String(progressReplies[0]!.message)).not.toContain('隐藏草稿')
    expect(String(progressReplies[0]!.message)).not.toContain('opsworker_secret_12345')
    // Active task remains claimed (strictly non-terminal)
    expect(h.leases.getByInstanceKey(dispatched.instanceKey)?.activeTaskState).toBe('claimed')

    // Case B: Mid-turn steer S2 -> model DOES call `ops_reply_progress` -> ZERO duplicate fallback!
    await h.controller.handleControlEvent(makeControlEvent('agent.mentioned', 53, {
      event_id: 'ev_st_s2',
      work_order_id: 'WO-CM042-001',
      run_id: 'run_WO-CM042-001_W1',
      instance_id: 'ins_cm042_1',
      task_ref: 'WO_STEER_S2',
      revision: 1,
      trigger_reason: 'direct_mention',
      message_id: 'msg_s2',
      seq: 3,
      sender_name: '程庆宇',
      text: '@W1 顺便看下曝光参数',
    }))
    h.controller.recordWorkerSessionEvent(dispatched.ticketId, 'worker-cm042-session', {
      type: 'assistant/message',
      seq: 3,
      time: Date.now(),
      data: {
        message: {
          content: [
            { type: 'text', text: '收到，顺便一起核查曝光参数。' },
            { type: 'tool_call', name: 'ops_reply_progress' },
          ],
        },
      },
    })
    h.controller.recordWorkerToolActivity(dispatched.ticketId, 'ops_hub_execute', { tool: 'pyccd.inspect' })
    await new Promise(r => setTimeout(r, 30))
    expect(progressReplies).toHaveLength(1) // No extra fallback reply!

    // Case C: Mid-turn steer S3 -> model outputs plain text with NO tool calls, then turn/end fires -> flushed once!
    await h.controller.handleControlEvent(makeControlEvent('agent.mentioned', 54, {
      event_id: 'ev_st_s3',
      work_order_id: 'WO-CM042-001',
      run_id: 'run_WO-CM042-001_W1',
      instance_id: 'ins_cm042_1',
      task_ref: 'WO_STEER_S3',
      revision: 1,
      trigger_reason: 'direct_mention',
      message_id: 'msg_s3',
      seq: 4,
      sender_name: '程庆宇',
      text: '@W1 最后确认版本号',
    }))
    h.controller.recordWorkerSessionEvent(dispatched.ticketId, 'worker-cm042-session', {
      type: 'assistant/message',
      seq: 4,
      time: Date.now(),
      data: {
        message: {
          content: [{ type: 'text', text: '收到，已核对当前运行版本为 0.3.61。' }],
        },
      },
    })
    h.controller.recordWorkerTurnEvent(dispatched.ticketId, 'turn/end')
    await new Promise(r => setTimeout(r, 30))
    expect(progressReplies).toHaveLength(2)
    expect(progressReplies[1]!.request_id).toBe('prply_steer_fb_WO_STEER_S3')
    expect(progressReplies[1]!.message).toBe('收到，已核对当前运行版本为 0.3.61。')
  })
})
