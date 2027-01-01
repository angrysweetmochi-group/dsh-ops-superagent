/**
 * CM-077 regression suite: prevents duplicate public work-order replies across direct tools
 * (`ops_post_message`, `ops_reply_progress`, `ops_report_work`), `ops_hub_execute`-wrapped chat tools,
 * mid-turn `steer` fallback forwarding, and concurrent dynamic heartbeat auto-progress replies.
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { Store } from '../src/app/store.ts'
import { opsWorkerTools, type OpsWorkerToolsHost } from '../src/app/tools/ops-worker.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { extractControlEvent, OpsApiClient, type ControlEventEnvelope } from '../src/ops/client.ts'
import { WorkerLeaseManager } from '../src/ops/leases.ts'
import {
  classifyPublicChatToolCall,
  normalizePublicReplyTextForDedup,
  publicReplyDedupHash,
} from '../src/ops/reply-dedup.ts'
import { WorkerMcpSessionManager } from '../src/ops/worker-mcp.ts'
import { OpsWorkOrderController, type OpsControllerHost } from '../src/sources/ops.ts'
import { Engine, type Policy, type SourceScope } from '../src/core/index.ts'
import { ticketExecution } from '../src/executor/dsh.ts'

function readBody(req: IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = []
    req.on('data', c => chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c)))
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')))
    req.on('error', reject)
  })
}

function sendJson(res: ServerResponse, status: number, payload: unknown): void {
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8' })
  res.end(JSON.stringify(payload))
}

function mcpTextOk(id: number | string, data: Record<string, unknown>): Record<string, unknown> {
  return {
    jsonrpc: '2.0',
    id,
    result: { content: [{ type: 'text', text: JSON.stringify({ ok: true, data }) }], isError: false },
  }
}

function makeOrderRelease(tools: string[]): Record<string, unknown> {
  return {
    release_id: 'rel_order_cm077',
    name: '工单固定能力',
    version: '1.5.7',
    source: 'order',
    tools,
  }
}

function makeControlEvent(
  eventType: string,
  cursor: number,
  payload: Record<string, unknown>,
): ControlEventEnvelope {
  return extractControlEvent({
    event: eventType,
    id: String(cursor),
    payload,
  })
}

describe('CM-077: public work-order reply deduplication & fallback race guard', () => {
  const cleanups: Array<() => Promise<void> | void> = []

  afterEach(async () => {
    while (cleanups.length > 0) {
      await Promise.resolve(cleanups.pop()!()).catch(() => {})
    }
  })

  it('normalizes [第N步] / stage prefixes and classifies direct & ops_hub_execute-wrapped public chat tools', () => {
    const base = normalizePublicReplyTextForDedup('已核查完成：相机掉线原因为网口松动。')
    expect(normalizePublicReplyTextForDedup('[第15步] 已核查完成：相机掉线原因为网口松动。')).toBe(base)
    expect(normalizePublicReplyTextForDedup('[第 15 / 20 步 · 等待工具] 已核查完成：相机掉线原因为网口松动。')).toBe(base)
    expect(normalizePublicReplyTextForDedup('[等待工具] [第15步] 已核查完成：相机掉线原因为网口松动。')).toBe(base)
    expect(normalizePublicReplyTextForDedup('【第3步】 已核查完成：相机掉线原因为网口松动。')).toBe(base)
    expect(normalizePublicReplyTextForDedup('[step 3/10] 已核查完成：相机掉线原因为网口松动。')).toBe(base)
    expect(publicReplyDedupHash('[第15步] 已核查完成：相机掉线原因为网口松动。').hash)
      .toBe(publicReplyDedupHash('已核查完成：相机掉线原因为网口松动。').hash)

    // User-facing tags such as stickers and section titles are preserved
    expect(normalizePublicReplyTextForDedup('[表情:开心] 已完成核查')).toBe('[表情:开心] 已完成核查')
    expect(normalizePublicReplyTextForDedup('【根因分析】网线接触不良')).toBe('【根因分析】网线接触不良')

    // Direct & hub-wrapped chat tool classification (including JSON string arguments from ToolCallBlock)
    expect(classifyPublicChatToolCall('ops_post_message', { text: '你好' })).toMatchObject({
      isChat: true,
      kind: 'post_message',
      extractedText: '你好',
    })
    expect(classifyPublicChatToolCall('ops_reply_progress', JSON.stringify({ message: '进度中', next_step: '继续看日志' }))).toMatchObject({
      isChat: true,
      kind: 'reply_progress',
      extractedText: '进度中\n继续看日志',
    })
    expect(classifyPublicChatToolCall('ops_report_work', { action: 'reply', text: '最终回复' })).toMatchObject({
      isChat: true,
      kind: 'post_message',
      extractedText: '最终回复',
    })
    expect(classifyPublicChatToolCall('ops_report_work', { action: 'progress', text: '进度条' })).toEqual({ isChat: false })
    expect(classifyPublicChatToolCall(
      'ops_hub_execute',
      JSON.stringify({
        release_id: 'rel_order_cm077',
        tool: 'ops_report_work',
        arguments: { action: 'reply', text: '通过二级入口回复' },
      }),
    )).toMatchObject({
      isChat: true,
      kind: 'post_message',
      extractedText: '通过二级入口回复',
    })
    expect(classifyPublicChatToolCall(
      'ops_hub_execute',
      JSON.stringify({ release_id: 'rel_m1', tool: 'pyccd.inspect', arguments: {} }),
    )).toEqual({ isChat: false })
  })

  async function createHarness(
    handler: (ctx: {
      method: string
      url: URL
      body: Record<string, unknown>
      res: ServerResponse
    }) => void | Promise<void>,
    opts: { nowMs?: () => number; autoProgressFirstSilenceMs?: number } = {},
  ) {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-cm077-'))
    const store = new Store(join(dir, 'orchestrator.sqlite'))
    const server = createServer(async (req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1')
      const raw = await readBody(req)
      let body: Record<string, unknown> = {}
      if (raw.trim()) {
        try { body = JSON.parse(raw) as Record<string, unknown> } catch { body = {} }
      }
      await handler({ method: req.method ?? 'GET', url, body, res })
    })
    await new Promise<void>(r => server.listen(0, '127.0.0.1', r))
    const port = (server.address() as { port: number }).port
    const baseUrl = `http://127.0.0.1:${port}/personal-assistant/center/v1`

    cleanups.push(async () => {
      await new Promise<void>(r => server.close(() => r()))
      store.close()
      rmSync(dir, { recursive: true, force: true })
    })

    const masterClient = new OpsApiClient({ baseUrl, token: 'org_ctrl_tok', envScope: 'prod', analysisHost: 'D-CM077' })
    const leases = new WorkerLeaseManager(store, () => masterClient)
    const workerMcp = new WorkerMcpSessionManager(store, leases)
    const archiver = new ContextArchiver(
      { agents: { get: () => undefined, list: () => [] } } as never,
      leases,
    )

    const runningTurns = new Set<string>()
    const steerCalls: Array<{ ticketId: string; requestId: string; text: string }> = []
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
        start: t => { runningTurns.add(t.id) },
        deliver: t => { runningTurns.add(t.id) },
        stop: t => { runningTurns.delete(t.id) },
      },
      prepareTicket: (ticket, outcome) => {
        const exec = ticketExecution(ticket, outcome, store.settings(), dir)
        mkdirSync(exec.directory, { recursive: true })
        return { ...ticket, execution: exec }
      },
      outbox: { send: () => ({ id: 'm', status: 'queued', reused: false }), withdraw: () => {}, status: () => undefined },
    })

    const host: OpsControllerHost = {
      store,
      leases,
      workerMcp,
      transfers: undefined as never,
      archiver,
      stateDir: dir,
      masterClient: () => masterClient,
      config: () => ({
        baseUrl,
        botToken: 'org_ctrl_tok',
        envScope: 'prod',
        analysisHost: 'D-CM077',
        autoClaimPool: true,
        cleanupWorkspaceOnClose: false,
        notifyArchiveDm: false,
        pollSeconds: 15,
        controlPollSeconds: 10,
      }),
      engine,
      isTurnRunning: ticketId => runningTurns.has(ticketId),
      haltWorkerTurn: async ticketId => { runningTurns.delete(ticketId) },
      steerWorkerTurn: async (ticketId, requestId, text) => {
        steerCalls.push({ ticketId, requestId, text })
      },
      killResidualJobs: async () => {},
      nowMs: opts.nowMs,
      autoProgressFirstSilenceMs: opts.autoProgressFirstSilenceMs,
    }
    const controller = new OpsWorkOrderController(host)

    const dispatchBound = async (woId = 'WO-20261215-002') => {
      const disp = await controller.ensureDispatchedWorkOrder(woId, 'CM-077 防重测试', '', {
        workerSuffix: 'W1',
        instanceId: 'ins_cm077_1',
        preDispatchedLease: {
          ok: true,
          work_order_id: woId,
          env_scope: 'prod',
          worker_actor_id: `worker:${woId}:W1`,
          display_name: 'DSH SuperAgent',
          worker_suffix: 'W1',
          worker_role: 'worker',
          agent_id: 'ag_cm077_w1',
          status: 'active',
          instance_id: 'ins_cm077_1',
          binding_status: 'bound',
          center_bind_status: 'bound',
          run_id: `run_${woId}_W1`,
          run_revision: 1,
          lease_id: `lease_${woId}_W1`,
          lease_revision: 1,
          division_version: 1,
          protocol_mode: 'v1.1',
          worker_token_once: 'opsworker_cm077_tok',
        },
      })
      return disp
    }

    const makeTools = (ticketId: string) => {
      const toolHost: OpsWorkerToolsHost = {
        leases,
        archiver,
        workerMcp,
        stateDir: dir,
        cleanupWorkspaceOnClose: () => false,
        onWorkerChatSpoken: (tid, kind, text) => controller.recordWorkerChatSpoken(tid, kind, text),
        beginWorkerPublicReply: (tid, o) => controller.beginWorkerPublicReply(tid, o),
        finishWorkerPublicReply: (tid, o) => controller.finishWorkerPublicReply(tid, o),
      }
      return new Map(opsWorkerTools(toolHost, store.tickets.get(ticketId)!).map(t => [t.name, t]))
    }

    return { controller, leases, workerMcp, steerCalls, runningTurns, dispatchBound, makeTools }
  }

  it('deduplicates same-turn replies across [第N步] prefixes, parallel calls, and ops_hub_execute while never blocking after throttled chat_posted=false', async () => {
    const sentMcp: Array<{ tool: string; args: Record<string, unknown> }> = []
    let nextReplyProgressThrottled = false
    let releaseSlowPost: (() => void) | undefined
    let holdSlowPost = false

    const h = await createHarness(async ({ url, body, res }) => {
      if (url.pathname.endsWith('/org/heartbeat')) return sendJson(res, 200, { ok: true })
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const name = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        if (name === 'get_task') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            task_ref: args.task_ref,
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
            work_order_id: 'WO-20261215-002',
            run_id: 'run_WO-20261215-002_W1',
            messages: [{ msg_id: 'msg_1', seq: 1, sender_name: '程庆宇', text: '@W1 核查防重' }],
            next_cursor: '1',
            has_more: false,
            current_hold: null,
            catalog: {
              revision: 'cat_cm077',
              unchanged: false,
              items: [makeOrderRelease(['ops_post_message', 'ops_reply_progress', 'ops_report_work'])],
            },
          }))
        }
        if (name === 'hub_describe') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            name: args.tool,
            description: 'order tool',
            inputSchema: {},
            catalog_revision: 'cat_cm077',
            effect: 'write',
            operation_id: `op_${sentMcp.length + 1}_${Date.now()}`,
          }))
        }
        if (name === 'hub_execute') {
          const toolName = String(args.tool ?? '')
          const toolArgs = (args.arguments ?? {}) as Record<string, unknown>
          if (holdSlowPost) {
            await new Promise<void>(r => { releaseSlowPost = r })
          }
          sentMcp.push({ tool: toolName, args: toolArgs })
          if (toolName === 'ops_reply_progress' && nextReplyProgressThrottled) {
            return sendJson(res, 200, mcpTextOk(body.id as number, {
              status: 'succeeded',
              result: { ok: true, throttled: true, chat_posted: false, non_terminal: true },
            }))
          }
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            status: 'succeeded',
            result: { ok: true, throttled: false, chat_posted: true, seq: 1340 + sentMcp.length },
          }))
        }
      }
      return sendJson(res, 404, { ok: false })
    })

    const disp = await h.dispatchBound('WO-20261215-002')
    await h.controller.handleControlEvent(makeControlEvent('agent.mentioned', 1, {
      event_id: 'ev_1',
      work_order_id: 'WO-20261215-002',
      run_id: 'run_WO-20261215-002_W1',
      instance_id: 'ins_cm077_1',
      task_ref: 'T_MAIN_1',
      revision: 1,
      trigger_reason: 'direct_mention',
      message_id: 'msg_1',
      seq: 1,
      sender_name: '程庆宇',
      text: '@W1 核查防重',
    }))

    const tools = h.makeTools(disp.ticketId)
    const sig = new AbortController().signal
    h.controller.recordWorkerTurnEvent(disp.ticketId, 'turn/start')

    // 1. Model posts via ops_reply_progress with step=15 -> then tries ops_post_message with identical body (no prefix & prefixed)
    await tools.get('ops_reply_progress')!.execute({ message: '已定位问题：极片相机触发线接触不良。', step: 15 }, sig)
    expect(sentMcp).toHaveLength(1)

    const dupNoPrefix = await tools.get('ops_post_message')!.execute({ text: '已定位问题：极片相机触发线接触不良。' }, sig) as Record<string, unknown>
    expect(dupNoPrefix.deduplicated).toBe(true)
    expect(dupNoPrefix.chat_posted).toBe(false)
    expect(sentMcp).toHaveLength(1)

    const dupWithPrefix = await tools.get('ops_post_message')!.execute({ text: '[第15步] 已定位问题：极片相机触发线接触不良。' }, sig) as Record<string, unknown>
    expect(dupWithPrefix.deduplicated).toBe(true)
    expect(sentMcp).toHaveLength(1)

    // Same via ops_hub_execute wrapping ops_report_work(action="reply") -> also deduplicated!
    const dupHub = await tools.get('ops_hub_execute')!.execute({
      release_id: 'rel_order_cm077',
      tool: 'ops_report_work',
      arguments: { action: 'reply', text: '[第 15 步 · 处理中] 已定位问题：极片相机触发线接触不良。' },
    }, sig) as Record<string, unknown>
    expect(dupHub.deduplicated).toBe(true)
    expect(sentMcp).toHaveLength(1)

    // 2. Concurrent same-second parallel race: ops_reply_progress + ops_post_message with same normalized body -> only 1 reaches T!
    holdSlowPost = true
    const p1 = tools.get('ops_reply_progress')!.execute({ message: '[第16步] 并发双发拦截验证正文。', step: 16 }, sig)
    // Yield microtasks so p1 acquires inFlightReplyHashes and enters hub_execute
    await new Promise(r => setTimeout(r, 25))
    const p2 = await tools.get('ops_post_message')!.execute({ text: '并发双发拦截验证正文。' }, sig) as Record<string, unknown>
    expect(p2.deduplicated).toBe(true)
    holdSlowPost = false
    releaseSlowPost?.()
    await p1
    expect(sentMcp).toHaveLength(2)

    // 3. Throttled ops_reply_progress (`chat_posted=false`) MUST NOT poison dedup -> follow-up ops_post_message succeeds!
    nextReplyProgressThrottled = true
    await tools.get('ops_reply_progress')!.execute({ message: '节流未发出的结论，应允许正式回复发出。' }, sig)
    expect(sentMcp).toHaveLength(3)
    nextReplyProgressThrottled = false
    const afterThrottle = await tools.get('ops_post_message')!.execute({ text: '节流未发出的结论，应允许正式回复发出。' }, sig) as Record<string, unknown>
    expect(afterThrottle.deduplicated).toBeUndefined()
    expect(sentMcp).toHaveLength(4)

    // 4. Fresh turn (`turn/start`) allows sending the same text legitimately in a later turn
    h.controller.recordWorkerTurnEvent(disp.ticketId, 'turn/start')
    const nextTurnRes = await tools.get('ops_post_message')!.execute({ text: '已定位问题：极片相机触发线接触不良。' }, sig) as Record<string, unknown>
    expect(nextTurnRes.deduplicated).toBeUndefined()
    expect(sentMcp).toHaveLength(5)
  })

  it('prevents steer fallback double-posting when model calls ops_hub_execute chat tool, ignores pre-steer in-flight step, and suppresses concurrent auto-progress while chat tool is in-flight', async () => {
    const httpProgressReplies: Array<Record<string, unknown>> = []
    const httpPostMessages: Array<Record<string, unknown>> = []
    let now = 1_700_000_000_000
    let releaseSlowHttpPost: (() => void) | undefined
    let holdSlowHttpPost = false

    const h = await createHarness(async ({ url, body, res }) => {
      if (url.pathname.endsWith('/org/heartbeat')) return sendJson(res, 200, { ok: true })
      if (url.pathname.endsWith('/progress-reply')) {
        httpProgressReplies.push(body)
        return sendJson(res, 200, { ok: true, throttled: false, chat_posted: true, seq: 1500 + httpProgressReplies.length })
      }
      if (url.pathname.endsWith('/messages')) {
        if (holdSlowHttpPost) {
          await new Promise<void>(r => { releaseSlowHttpPost = r })
        }
        httpPostMessages.push(body)
        return sendJson(res, 200, { ok: true, seq: 1600 + httpPostMessages.length })
      }
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const name = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        if (name === 'get_task') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            task_ref: args.task_ref,
            revision: 1,
            state: 'queued',
            trigger_reason: 'direct_mention',
          }))
        }
        if (name === 'claim_task') {
          return sendJson(res, 200, mcpTextOk(body.id as number, { claimed: true, task_ref: args.task_ref, revision: 1, state: 'claimed' }))
        }
        if (name === 'absorb_task') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            ok: true,
            absorbed: true,
            task_ref: args.task_ref,
            revision: 1,
            into_task_ref: args.into_task_ref,
            into_revision: 1,
            absorbed_count_on_target: 1,
            text: '顺便看下相机曝光参数',
          }))
        }
        if (name === 'get_context') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            work_order_id: 'WO-20261215-002',
            run_id: 'run_WO-20261215-002_W1',
            messages: [{ msg_id: 'msg_1', seq: 1, sender_name: '程庆宇', text: '@W1 开始排查' }],
            next_cursor: '1',
            has_more: false,
            current_hold: null,
            catalog: { revision: 'cat_cm077_2', unchanged: false, items: [makeOrderRelease(['ops_report_work'])] },
          }))
        }
      }
      return sendJson(res, 404, { ok: false })
    }, { nowMs: () => now, autoProgressFirstSilenceMs: 90_000 })

    const disp = await h.dispatchBound('WO-20261215-002')
    await h.controller.handleControlEvent(makeControlEvent('agent.mentioned', 10, {
      event_id: 'ev_main',
      work_order_id: 'WO-20261215-002',
      run_id: 'run_WO-20261215-002_W1',
      instance_id: 'ins_cm077_1',
      task_ref: 'T_MAIN',
      revision: 1,
      trigger_reason: 'direct_mention',
      message_id: 'msg_1',
      seq: 1,
      sender_name: '程庆宇',
      text: '@W1 开始排查',
    }))

    // 1. Pre-steer in-flight step race: step/start fired -> steer arrives -> pre-steer assistant/message finishes -> MUST NOT flush pre-steer text!
    h.controller.recordWorkerTurnEvent(disp.ticketId, 'turn/start')
    h.controller.recordWorkerTurnEvent(disp.ticketId, 'step/start')
    await h.controller.handleControlEvent(makeControlEvent('agent.mentioned', 11, {
      event_id: 'ev_steer_1',
      work_order_id: 'WO-20261215-002',
      run_id: 'run_WO-20261215-002_W1',
      instance_id: 'ins_cm077_1',
      task_ref: 'T_STEER_1',
      revision: 1,
      trigger_reason: 'direct_mention',
      message_id: 'msg_2',
      seq: 2,
      sender_name: '程庆宇',
      text: '@W1 顺便看下相机曝光参数',
    }))

    // Pre-steer step finishes with text + non-chat tool -> skipped!
    expect(h.steerCalls).toHaveLength(1)
    h.controller.recordWorkerSessionEvent(disp.ticketId, 'worker-sess', {
      type: 'assistant/message',
      seq: 1,
      time: now,
      data: {
        message: {
          content: [
            { type: 'text', text: '这是 steer 到达之前旧步骤的中间文本，绝不能误发。' },
            { type: 'tool-call', name: 'read', arguments: '{}' },
          ],
        },
      },
    })
    h.controller.recordWorkerToolActivity(disp.ticketId, 'read', {})
    await new Promise(r => setTimeout(r, 20))
    expect(httpProgressReplies).toHaveLength(0)

    // 2. Post-steer step starts -> model outputs text + ops_hub_execute wrapping ops_report_work(action="reply") + sibling non-chat tool -> ZERO steer fallback!
    h.controller.recordWorkerTurnEvent(disp.ticketId, 'step/start')
    h.controller.recordWorkerSessionEvent(disp.ticketId, 'worker-sess', {
      type: 'assistant/message',
      seq: 2,
      time: now,
      data: {
        message: {
          content: [
            { type: 'text', text: '收到，顺便一起核查相机曝光参数。' },
            {
              type: 'tool-call',
              name: 'ops_hub_execute',
              arguments: JSON.stringify({
                release_id: 'rel_order_cm077',
                tool: 'ops_report_work',
                arguments: { action: 'reply', text: '收到，顺便一起核查相机曝光参数。' },
              }),
            },
            { type: 'tool-call', name: 'ops_hub_execute', arguments: JSON.stringify({ release_id: 'rel_m1', tool: 'pyccd.inspect', arguments: {} }) },
          ],
        },
      },
    })
    h.controller.recordWorkerToolActivity(disp.ticketId, 'ops_hub_execute', {
      release_id: 'rel_order_cm077',
      tool: 'ops_report_work',
      arguments: { action: 'reply', text: '收到，顺便一起核查相机曝光参数。' },
    })
    h.controller.recordWorkerToolActivity(disp.ticketId, 'ops_hub_execute', { release_id: 'rel_m1', tool: 'pyccd.inspect', arguments: {} })
    await new Promise(r => setTimeout(r, 25))
    expect(httpProgressReplies).toHaveLength(0)

    // 3. New steer S2 where model skips ALL chat tools -> steer fallback fires AT MOST ONCE, and subsequent identical ops_reply_progress is deduplicated!
    await h.controller.handleControlEvent(makeControlEvent('agent.mentioned', 12, {
      event_id: 'ev_steer_2',
      work_order_id: 'WO-20261215-002',
      run_id: 'run_WO-20261215-002_W1',
      instance_id: 'ins_cm077_1',
      task_ref: 'T_STEER_2',
      revision: 1,
      trigger_reason: 'direct_mention',
      message_id: 'msg_3',
      seq: 3,
      sender_name: '程庆宇',
      text: '@W1 再看下白平衡',
    }))
    expect(h.steerCalls).toHaveLength(2)
    h.controller.recordWorkerTurnEvent(disp.ticketId, 'step/start')
    h.controller.recordWorkerSessionEvent(disp.ticketId, 'worker-sess', {
      type: 'assistant/message',
      seq: 3,
      time: now,
      data: {
        message: {
          content: [
            { type: 'text', text: '收到，我马上一并核查白平衡配置。' },
            { type: 'tool-call', name: 'read', arguments: '{}' },
          ],
        },
      },
    })
    await new Promise(r => setTimeout(r, 25))
    expect(httpProgressReplies).toHaveLength(1)
    expect(httpProgressReplies[0]!.request_id).toBe('prply_steer_fb_T_STEER_2')

    // Model then calls ops_reply_progress (HTTP fallback path, omitting request_id) with same text (even with [第15步] prefix) -> deduplicated!
    const tools = h.makeTools(disp.ticketId)
    const sig = new AbortController().signal
    const dupAfterSteerFb = await tools.get('ops_reply_progress')!.execute({ message: '[第15步] 收到，我马上一并核查白平衡配置。' }, sig) as Record<string, unknown>
    expect(dupAfterSteerFb.deduplicated).toBe(true)
    expect(httpProgressReplies).toHaveLength(1)

    // Genuine new HTTP progress reply without explicit request_id synthesizes deterministic request_id
    const freshHttpRes = await tools.get('ops_reply_progress')!.execute({ message: '白平衡参数核查完成，正在整理结论。' }, sig) as Record<string, unknown>
    expect(freshHttpRes.ok).toBe(true)
    expect(httpProgressReplies).toHaveLength(2)
    expect(String(httpProgressReplies[1]!.request_id)).toMatch(/^prply_/)

    // 4. Heartbeat auto-progress (`maybeSendDynamicProgressReply`) MUST yield while a model chat tool is in-flight!
    // Switch lease to legacy mode briefly to exercise direct HTTP postMessage slow path + deterministic request_id
    h.leases.updateControlStateByKey(disp.instanceKey, { protocolMode: 'legacy' })
    now += 100_000 // Exceed 90s silence threshold
    holdSlowHttpPost = true
    const slowPostPromise = tools.get('ops_post_message')!.execute({ text: '最终结论：已核查曝光与白平衡均正常。' }, sig)
    await new Promise(r => setTimeout(r, 20))

    // Concurrent heartbeat tick while ops_post_message is in-flight -> MUST return false (no concurrent [第N步] reply!)
    const autoSent = await h.controller.maybeSendDynamicProgressReply(h.leases.getByInstanceKey(disp.instanceKey)!, sig)
    expect(autoSent).toBe(false)
    expect(httpProgressReplies).toHaveLength(2)

    holdSlowHttpPost = false
    releaseSlowHttpPost?.()
    await slowPostPromise
    expect(httpPostMessages).toHaveLength(1)
    expect(String(httpPostMessages[0]!.request_id)).toMatch(/^wmsg_/)

    // Turn ends cleanly -> zero extra fallback posts
    h.controller.recordWorkerTurnEvent(disp.ticketId, 'turn/end')
    await new Promise(r => setTimeout(r, 20))
    expect(httpProgressReplies).toHaveLength(2)
    expect(httpPostMessages).toHaveLength(1)
  })
})
