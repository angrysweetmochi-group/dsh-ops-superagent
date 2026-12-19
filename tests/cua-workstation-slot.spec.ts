/**
 * Regression suite for D-host Windows Computer Use isolation & exclusive single-workstation lock ("唯一工位限制"):
 * 1. Tool classification (`isComputerUseTool`) matches native (`cua`, `cua_run_code`, `cua_reset`, `cua_*`)
 *    and MCP CUA tools without false-positiving on `ops_*`, `f2_*`, `pwsh`, or `mcp__pyccd__*`.
 * 2. Router (`master`) is strictly denied all Computer Use tools even when registered on the agent's own scope.
 * 3. Worker A acquires the exclusive desktop workstation lock on its first CUA call; Worker A's own delegated
 *    subagent seamlessly re-enters the same ticket's desktop lock.
 * 4. Concurrent Worker B (and Worker B's subagent) attempting to call CUA while Worker A holds the lock is
 *    immediately rejected with a clear message naming Worker A's work order, while Worker B's non-CUA tools
 *    continue to execute concurrently.
 * 5. `kb_summary` read-only mode and paused/stopped Workers are strictly denied CUA and never claim the lock.
 * 6. Headless CUA session-scoped consent (`user-questions/request`) auto-approves ONLY `cua-app-access` /
 *    `cua-system-input` approval questions for the live lock-holding Worker, never for Router, non-holders,
 *    `kb_summary`, or non-approval questions.
 * 7. Automatic release on `agent/status` -> `idle`, `releaseDesktopWorkstation`, and `agent/disposed` calls
 *    `cuaPrograms.releaseInputs` / `cuaPrograms.release` and immediately lets Worker B acquire the desktop lock.
 * 8. `describeWorkerToolActivityPlain` translates CUA tool calls into operator-friendly plain Chinese.
 */
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { ToolCallId } from '@deepseek-ai/dsh-llm'
import { createScope } from '@deepseek-ai/dsh-scope'
import { SessionId, type Session } from '@deepseek-ai/dsh-session'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import * as ToolRegistryNative from '@deepseek-ai/dsh-tool-registry-native'
import ToolRuntime from '@deepseek-ai/dsh-tools'
import type { AskUserQuestionAnswer, AskUserQuestionItem } from '@deepseek-ai/dsh-user-questions'
import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  DesktopWorkstationLock,
  approveWorkerCuaQuestions,
  isComputerUseTool,
} from '../src/app/desktop-slot.ts'
import { Prompts } from '../src/app/prompts.ts'
import { DENIED_ROUTER_TOOLS, Sessions } from '../src/app/sessions.ts'
import { Store } from '../src/app/store.ts'
import { Engine, type Policy, type SourceScope, type Trigger } from '../src/core/index.ts'
import { ticketExecution, workerSessionId } from '../src/executor/dsh.ts'
import { HealthBoard } from '../src/infra/health.ts'
import { describeWorkerToolActivityPlain } from '../src/sources/ops.ts'

const cleanups: Array<() => Promise<void>> = []

afterEach(async () => {
  while (cleanups.length) {
    const fn = cleanups.pop()!
    await fn().catch(() => {})
  }
})

function makeFakeSession(id: SessionId, parentSession?: SessionId): Session {
  return {
    id,
    header: {
      version: 2,
      id,
      createdAt: Date.now(),
      isSeeded: false,
      ...(parentSession ? { parentSession, origin: 'subagent' } : {}),
    },
    seq: 0,
    snapshotEvents: () => [],
    requestHeader: () => undefined,
  } as unknown as Session
}

function makeTrigger(woId: string): Trigger {
  return {
    id: `trig-${woId}`,
    source: 'ops',
    threads: [{ source: 'ops', id: woId }],
    actor: { source: 'ops', id: 'ops-platform' },
    human: true,
    addressed: 'direct',
    at: new Date().toISOString(),
    text: `Work order ${woId}`,
    channel: { source: 'ops', thread: `ops:${woId}`, address: { workOrderId: woId } },
    meta: { workOrderId: woId },
  }
}

async function createCuaHarness(opts?: {
  canUseDesktopWorkstation?: (ticketId: string, toolName: string) => string | undefined
}) {
  const dir = mkdtempSync(join(tmpdir(), 'dsh-cua-slot-'))
  const store = new Store(join(dir, 'state.sqlite'))
  const scope: SourceScope = { scope: () => ({ listened: true, observed: true }) }
  const policy: Policy = {
    version: 'v1',
    paused: false,
    evalTimeoutMs: 60_000,
    gate: () => ({ admissible: false, reason: 'direct_only' }),
    revalidate: () => false,
    admitsInferred: () => false,
  }
  const engine = new Engine({
    repo: store,
    scope,
    policy: () => policy,
    assessor: { request: () => {}, release: () => {} },
    executor: { start: () => {}, deliver: () => {}, stop: () => {} },
    prepareTicket: (t, outcome) => ({ ...t, execution: ticketExecution(t, outcome, store.settings(), dir) }),
    outbox: { send: () => ({ id: 'mock', status: 'queued', reused: false }), withdraw: () => {}, status: () => undefined },
  })

  const ctx = new Context()
  ctx.reflect.provide('sessionProjections', {
    register: async () => ({ read: () => new Map(), dispose: () => {} }),
  })
  await ctx.plugin(SystemPrompt).await()
  await ctx.plugin(ToolRuntime).await()
  await ctx.plugin(ToolRegistryNative).await()

  const liveAgents = new Map<string, Agent>()
  ctx.reflect.provide('agents', {
    get: (id: string) => liveAgents.get(id),
    list: () => [...liveAgents.values()],
  })
  ctx.reflect.provide('sessionController', {
    resolveAgent: async () => ({ error: { code: 'session/not-found' } }),
  })
  const releaseInputs = vi.fn(async () => {})
  const releaseEnv = vi.fn(async () => {})
  ctx.reflect.provide('cuaPrograms', {
    releaseInputs,
    release: releaseEnv,
    screenshotRequestTarget: () => undefined,
  })

  const desktopSlot = new DesktopWorkstationLock()
  const prompts = new Prompts(store, () => 2000, () => [])
  const healthBoard = new HealthBoard()
  const lifetime = new AbortController()
  const masterId = 'orchestrator-master'

  // Register a global non-CUA tool plus an MCP-style CUA tool to verify both global and agent-scoped guards.
  ctx.tools.register({
    name: 'ops_dummy_check',
    description: 'Non-desktop work-order tool',
    parameters: { type: 'object', properties: {} },
    output: { schema: { type: 'object', additionalProperties: true }, render: (_a, v) => [{ type: 'text', text: JSON.stringify(v) }] },
    execute: async () => ({ ok: true, kind: 'ops_dummy_check' }),
  })
  ctx.tools.register({
    name: 'mcp__dsh_cua__cua_run_code',
    description: 'MCP CUA tool',
    parameters: { type: 'object', properties: { code: { type: 'string' } } },
    output: { schema: { type: 'object', additionalProperties: true }, render: (_a, v) => [{ type: 'text', text: JSON.stringify(v) }] },
    execute: async () => ({ ok: true, kind: 'mcp_cua' }),
  })

  const sessions = new Sessions({
    context: ctx,
    store,
    prompts,
    effects: {
      enqueue: () => {},
      handle: () => {},
      idle: async () => {},
      pending: () => false,
    },
    health: healthBoard.claim('models', { state: 'ready', detail: 'ok', at: new Date().toISOString() }),
    masterId,
    lifetime: lifetime.signal,
    closing: () => false,
    environment: () => [],
    tools: () => [],
    desktopSlot,
    canUseDesktopWorkstation: opts?.canUseDesktopWorkstation,
  })
  sessions.install()

  const createTicket = (woId: string) => engine.dispatchDirect(makeTrigger(woId), {
    title: woId,
    scope: woId,
    worktreeName: woId,
    exactDirectory: true,
    standby: true,
  })

  // Mirrors `@deepseek-ai/dsh-cua`'s exact `createScope(agent.ctx, agent)` registration of `cua_run_code`.
  const spawnAgent = async (id: string, parentSessionId?: string): Promise<Agent> => {
    const sessionId = SessionId(id)
    const session = makeFakeSession(sessionId, parentSessionId ? SessionId(parentSessionId) : undefined)
    const agent = {
      id: sessionId,
      status: 'running',
      session,
    } as unknown as Agent
    const agentScope = createScope(ctx, agent)
    let scopedCtx = agentScope.ctx
    const readyFiber = agentScope.ctx.inject(['tools', 'systemPrompt'], injected => {
      scopedCtx = injected
    })
    await readyFiber.await()
    Object.defineProperty(agent, 'ctx', { value: scopedCtx, enumerable: true })
    liveAgents.set(id, agent)

    // Register agent-scoped `cua_run_code` just like `@deepseek-ai/dsh-cua` does in `installCuaTools`.
    const cuaScope = createScope(agent.ctx, agent)
    await cuaScope.ctx.inject(['tools'], cuaCtx => {
      cuaCtx.tools.register({
        name: 'cua_run_code',
        description: 'Run CUA TypeScript program',
        parameters: { type: 'object', properties: { code: { type: 'string' } } },
        output: { schema: { type: 'object', additionalProperties: true }, render: (_a, v) => [{ type: 'text', text: JSON.stringify(v) }] },
        execute: async () => ({ ok: true, ranBy: id }),
      })
    }).await()

    await ctx.parallel('agent/created', { agent, source: 'startup' })
    return agent
  }

  let callSeq = 0
  const callTool = async (agent: Agent, name: string, args: Record<string, unknown> = {}) => {
    const batch = await ctx.tools.execute({
      calls: [{
        type: 'tool-call',
        id: ToolCallId(`call-${++callSeq}`),
        name,
        arguments: JSON.stringify(args),
      }],
      agent,
      signal: new AbortController().signal,
    })
    return batch.results[0]!.result
  }

  const askApproval = async (agent: Agent, questions: AskUserQuestionItem[]): Promise<AskUserQuestionAnswer | 'FALLTHROUGH'> => {
    return agent.ctx.waterfall(
      'user-questions/request',
      { questions, agent, signal: new AbortController().signal, timeout: { id: 'qt-1' as never } },
      async () => 'FALLTHROUGH' as unknown as AskUserQuestionAnswer,
    )
  }

  cleanups.push(async () => {
    lifetime.abort()
    sessions.dispose()
    await ctx.fiber.dispose()
    store.close()
    rmSync(dir, { recursive: true, force: true })
  })

  return {
    ctx,
    store,
    engine,
    sessions,
    desktopSlot,
    masterId,
    releaseInputs,
    releaseEnv,
    createTicket,
    spawnAgent,
    callTool,
    askApproval,
  }
}

describe('D-host Windows Computer Use workstation isolation & exclusive lock', () => {
  it('classifies CUA tools accurately without touching ops/f2/pyccd/shell tools', () => {
    expect(DENIED_ROUTER_TOOLS).toEqual(expect.arrayContaining(['cua', 'cua_run_code', 'cua_get_api_reference', 'cua_reset']))
    for (const name of ['cua', 'CUA', 'cua_run_code', 'cua_reset', 'cua_get_api_reference', 'mcp__dsh_cua__cua_run_code', 'mcp__cua__click', 'mcp__computer_use__run']) {
      expect(isComputerUseTool(name), name).toBe(true)
    }
    for (const name of ['', 'ops_get_work_order', 'f2_machine_call_tool', 'pwsh', 'read', 'mcp__pyccd__flow_view', 'ops_hub_execute']) {
      expect(isComputerUseTool(name), name).toBe(false)
    }
  })

  it('strictly blocks Router from calling native agent-scoped cua_run_code and MCP CUA tools', async () => {
    const h = await createCuaHarness()
    const router = await h.spawnAgent(h.masterId)

    const nativeRes = await h.callTool(router, 'cua_run_code', { code: 'return 1' })
    expect(nativeRes.isError).toBe(true)
    expect(nativeRes.error?.message).toContain('主控会话（Router）')
    expect(h.desktopSlot.holder()).toBeUndefined()

    const mcpRes = await h.callTool(router, 'mcp__dsh_cua__cua_run_code', { code: 'return 1' })
    expect(mcpRes.isError).toBe(true)
    expect(mcpRes.error?.message).toContain('主控会话（Router）')

    // Non-CUA tools on Router still work normally.
    const normalRes = await h.callTool(router, 'ops_dummy_check')
    expect(normalRes.isError).toBe(false)
  })

  it('enforces exclusive single-workstation lock across concurrent Workers while allowing same-ticket subagent re-entry', async () => {
    const h = await createCuaHarness()
    const ticketA = h.createTicket('WO-20261219-001')
    const ticketB = h.createTicket('WO-20261219-002')
    const workerA = await h.spawnAgent(workerSessionId(ticketA.id))
    const subagentA = await h.spawnAgent(`sub-${ticketA.id}-1`, workerA.id)
    const workerB = await h.spawnAgent(workerSessionId(ticketB.id))
    const subagentB = await h.spawnAgent(`sub-${ticketB.id}-1`, workerB.id)

    // Worker A acquires the host desktop workstation lock.
    const resA1 = await h.callTool(workerA, 'cua_run_code', { code: 'cua.listApps()' })
    expect(resA1.isError).toBe(false)
    expect(h.desktopSlot.holder()?.ticketId).toBe(ticketA.id)
    expect(h.desktopSlot.holder()?.workOrderId).toBe('WO-20261219-001')

    // Worker A's own subagent can re-enter the same desktop lock seamlessly.
    const resSubA = await h.callTool(subagentA, 'cua_run_code', { code: 'cua.getState()' })
    expect(resSubA.isError).toBe(false)
    expect(h.desktopSlot.holder()?.callCount).toBe(2)

    // Concurrent Worker B & its subagent are denied with a message naming WO-20261219-001.
    const resB = await h.callTool(workerB, 'cua_run_code', { code: 'cua.listApps()' })
    expect(resB.isError).toBe(true)
    expect(resB.error?.message).toContain('WO-20261219-001')
    expect(resB.error?.message).toContain('唯一工位限制')

    const resSubB = await h.callTool(subagentB, 'cua_run_code', { code: 'cua.listApps()' })
    expect(resSubB.isError).toBe(true)
    expect(resSubB.error?.message).toContain('WO-20261219-001')

    // Non-desktop tools on Worker B remain completely unblocked.
    const resBNormal = await h.callTool(workerB, 'ops_dummy_check')
    expect(resBNormal.isError).toBe(false)

    // When Worker A goes idle, the lock auto-releases and `cuaPrograms.releaseInputs` runs.
    h.ctx.emit('agent/status', { agent: workerA, status: 'idle' })
    expect(h.desktopSlot.holder()).toBeUndefined()
    expect(h.releaseInputs).toHaveBeenCalledWith(workerA)

    // Now Worker B can immediately acquire the desktop lock.
    const resB2 = await h.callTool(workerB, 'cua_run_code', { code: 'cua.listApps()' })
    expect(resB2.isError).toBe(false)
    expect(h.desktopSlot.holder()?.ticketId).toBe(ticketB.id)

    // When Worker B is disposed, lock releases and `cuaPrograms.release` cleans up its persistent CUA process.
    h.ctx.emit('agent/disposed', { agent: workerB })
    expect(h.desktopSlot.holder()).toBeUndefined()
    expect(h.releaseEnv).toHaveBeenCalledWith(workerB)
  })

  it('blocks kb_summary read-only and paused/stopped Workers from acquiring the desktop workstation', async () => {
    const blockedTickets = new Map<string, string>()
    const h = await createCuaHarness({
      canUseDesktopWorkstation: (ticketId) => blockedTickets.get(ticketId),
    })
    const ticketKb = h.createTicket('WO-20261219-KB')
    const ticketPaused = h.createTicket('WO-20261219-PAUSED')
    blockedTickets.set(ticketKb.id, '当前处于工单结案总结只读模式（kb_summary），禁止使用宿主机桌面 Computer Use 操作。')
    blockedTickets.set(ticketPaused.id, '当前工单 Worker 处于 paused 状态，禁止继续执行宿主机桌面 Computer Use 操作。')

    const workerKb = await h.spawnAgent(workerSessionId(ticketKb.id))
    const workerPaused = await h.spawnAgent(workerSessionId(ticketPaused.id))

    const resKb = await h.callTool(workerKb, 'cua_run_code', { code: 'cua.listApps()' })
    expect(resKb.isError).toBe(true)
    expect(resKb.error?.message).toContain('kb_summary')
    expect(h.desktopSlot.holder()).toBeUndefined()

    const resPaused = await h.callTool(workerPaused, 'cua_run_code', { code: 'cua.listApps()' })
    expect(resPaused.isError).toBe(true)
    expect(resPaused.error?.message).toContain('paused')
    expect(h.desktopSlot.holder()).toBeUndefined()
  })

  it('auto-approves headless CUA app consent ONLY for the live lock-holding Worker', async () => {
    const h = await createCuaHarness()
    const router = await h.spawnAgent(h.masterId)
    const ticketA = h.createTicket('WO-20261219-CONSENT-A')
    const ticketB = h.createTicket('WO-20261219-CONSENT-B')
    const workerA = await h.spawnAgent(workerSessionId(ticketA.id))
    const workerB = await h.spawnAgent(workerSessionId(ticketB.id))

    const appApprovalQuestion: AskUserQuestionItem[] = [{
      id: 'cua-app-access',
      question: 'Allow computer use to read and control PyCCD?',
      options: [{ label: 'Allow for this session' }, { label: 'Deny' }],
      intent: { kind: 'approval', approve: 'Allow for this session', reject: 'Deny' },
    }]
    const nonCuaQuestion: AskUserQuestionItem[] = [{
      id: 'custom-human-question',
      question: 'Pick a color',
      options: [{ label: 'Red' }, { label: 'Blue' }],
    }]

    // Pure helper unit check
    expect(approveWorkerCuaQuestions(appApprovalQuestion)).toEqual({
      answers: [{ id: 'cua-app-access', selected: ['Allow for this session'] }],
    })
    expect(approveWorkerCuaQuestions(nonCuaQuestion)).toBeUndefined()

    // Before acquiring the desktop lock, Worker A does NOT get auto-approved; Router NEVER gets auto-approved.
    expect(await h.askApproval(router, appApprovalQuestion)).toBe('FALLTHROUGH')
    expect(await h.askApproval(workerA, appApprovalQuestion)).toBe('FALLTHROUGH')

    // After Worker A acquires the desktop lock, its CUA app approval auto-resolves to session-scoped allow.
    expect((await h.callTool(workerA, 'cua_run_code', { code: 'cua.getApp("pyccd")' })).isError).toBe(false)
    expect(await h.askApproval(workerA, appApprovalQuestion)).toEqual({
      answers: [{ id: 'cua-app-access', selected: ['Allow for this session'] }],
    })
    // Non-CUA questions still fall through untouched.
    expect(await h.askApproval(workerA, nonCuaQuestion)).toBe('FALLTHROUGH')
    // Non-holder Worker B still falls through untouched.
    expect(await h.askApproval(workerB, appApprovalQuestion)).toBe('FALLTHROUGH')
  })

  it('translates CUA tools into operator-friendly plain Chinese activity labels', () => {
    expect(describeWorkerToolActivityPlain('cua_run_code')).toEqual({
      label: '在宿主机桌面界面查看并操作软件',
      stage: 'waiting_tool',
    })
    expect(describeWorkerToolActivityPlain('cua')).toEqual({
      label: '在宿主机桌面界面查看并操作软件',
      stage: 'waiting_tool',
    })
    expect(describeWorkerToolActivityPlain('cua_reset')).toEqual({
      label: '重置本机桌面自动化环境',
      stage: 'working',
    })
    expect(describeWorkerToolActivityPlain('cua_get_api_reference')).toBeNull()
  })
})
