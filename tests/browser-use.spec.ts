/**
 * Regression suite for official DSH browser-use integration (`dsh-ops-superagent/browser-use`):
 * 1. Local Chromium/Chrome/Edge auto-discovery (`detectLocalChromiumExecutable` / `resolveBrowserMcpConfig`)
 *    across Windows, macOS, Linux, env override, explicit `executablePath`, and `mode: 'attach'`.
 * 2. Browser tool classification (`isBrowserUseTool`) cleanly separated from desktop CUA (`isComputerUseTool`),
 *    plus plain-Chinese activity labels (`describeWorkerToolActivityPlain`).
 * 3. Session guards allow concurrent isolated browser execution alongside another Worker holding the
 *    exclusive desktop CUA lock, while strictly blocking `kb_summary` and `paused`/`stopped` Workers.
 * 4. Real Cordis + `@deepseek-ai/dsh-browser-use` + `dsh-ops-superagent/browser-use` + `@playwright/mcp`
 *    end-to-end loopback navigation smoke test using the host's installed Chrome/Edge.
 */
import { mkdtempSync, rmSync } from 'node:fs'
import { createServer } from 'node:http'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import BrowserUseRegistry from '@deepseek-ai/dsh-browser-use'
import { ToolCallId } from '@deepseek-ai/dsh-llm'
import { createScope } from '@deepseek-ai/dsh-scope'
import { SessionId, type Session } from '@deepseek-ai/dsh-session'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import * as ToolRegistryNative from '@deepseek-ai/dsh-tool-registry-native'
import ToolRuntime from '@deepseek-ai/dsh-tools'
import { afterEach, describe, expect, it } from 'vitest'
import * as browserUsePlugin from '../src/browser-use.ts'
import {
  detectLocalChromiumExecutable,
  resolveBrowserMcpConfig,
} from '../src/browser-use.ts'
import {
  DesktopWorkstationLock,
  isBrowserUseTool,
  isComputerUseTool,
} from '../src/app/desktop-slot.ts'
import { Prompts } from '../src/app/prompts.ts'
import { Sessions } from '../src/app/sessions.ts'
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

function makeFakeSession(id: SessionId): Session {
  return {
    id,
    header: {
      version: 2,
      id,
      createdAt: Date.now(),
      isSeeded: false,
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

describe('DSH browser-use integration (Playwright MCP)', () => {
  it('auto-detects Chrome/Edge/Chromium across OSes and respects overrides and attach mode', () => {
    const winChrome = 'C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe'
    const winEdge = 'C:\\Program Files (x86)\\Microsoft\\Edge\\Application\\msedge.exe'

    expect(detectLocalChromiumExecutable({
      platform: 'win32',
      env: { ProgramFiles: 'C:\\Program Files', 'ProgramFiles(x86)': 'C:\\Program Files (x86)' },
      exists: p => p === winChrome || p === winEdge,
    })).toBe(winChrome)

    // Falls back seamlessly to Windows built-in Edge when Chrome is absent.
    expect(detectLocalChromiumExecutable({
      platform: 'win32',
      env: { ProgramFiles: 'C:\\Program Files', 'ProgramFiles(x86)': 'C:\\Program Files (x86)' },
      exists: p => p === winEdge,
    })).toBe(winEdge)

    // Explicit env override wins over default browser paths.
    expect(detectLocalChromiumExecutable({
      platform: 'win32',
      env: { DSH_OPS_BROWSER_EXECUTABLE: 'D:\\Portable\\chrome.exe', ProgramFiles: 'C:\\Program Files' },
      exists: p => p === 'D:\\Portable\\chrome.exe' || p === winChrome,
    })).toBe('D:\\Portable\\chrome.exe')

    // Linux & macOS discovery
    expect(detectLocalChromiumExecutable({
      platform: 'linux',
      env: {},
      exists: p => p === '/usr/bin/chromium',
    })).toBe('/usr/bin/chromium')
    expect(detectLocalChromiumExecutable({
      platform: 'darwin',
      env: {},
      exists: p => p === '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
    })).toBe('/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge')

    // Returns undefined when nothing exists so Playwright uses its own bundled Chromium discovery.
    expect(detectLocalChromiumExecutable({ platform: 'linux', env: {}, exists: () => false })).toBeUndefined()

    // resolveBrowserMcpConfig fills executablePath in launch mode, preserves explicit executablePath & attach mode.
    expect(resolveBrowserMcpConfig(
      { mode: 'launch', headless: true, toolCallTimeoutMs: 60000 },
      { platform: 'win32', env: { 'ProgramFiles(x86)': 'C:\\Program Files (x86)' }, exists: p => p === winEdge },
    )).toEqual({ mode: 'launch', headless: true, toolCallTimeoutMs: 60000, executablePath: winEdge })

    expect(resolveBrowserMcpConfig(
      { mode: 'launch', headless: false, executablePath: 'D:\\custom\\browser.exe' },
      { platform: 'win32', env: {}, exists: () => true },
    )).toEqual({ mode: 'launch', headless: false, executablePath: 'D:\\custom\\browser.exe', toolCallTimeoutMs: 90000 })

    expect(resolveBrowserMcpConfig(
      { mode: 'attach', endpoint: 'http://127.0.0.1:9222' },
      { platform: 'win32', env: {}, exists: () => true },
    )).toEqual({ mode: 'attach', endpoint: 'http://127.0.0.1:9222', toolCallTimeoutMs: 90000 })
  })

  it('classifies browser-use tools separately from desktop CUA and maps plain-Chinese activity labels', () => {
    for (const name of [
      'mcp__playwright-mcp__browser_navigate',
      'mcp__playwright-mcp__browser_snapshot',
      'mcp__playwright-mcp__browser_take_screenshot',
      'mcp__chrome-devtools-mcp__navigate_page',
      'mcp__browser-use__open',
    ]) {
      expect(isBrowserUseTool(name), name).toBe(true)
      expect(isComputerUseTool(name), name).toBe(false)
    }
    for (const name of ['', 'cua_run_code', 'ops_get_work_order', 'f2_machine_call_tool', 'pwsh', 'mcp__pyccd__flow_view', 'web_search']) {
      expect(isBrowserUseTool(name), name).toBe(false)
    }

    expect(describeWorkerToolActivityPlain('mcp__playwright-mcp__browser_navigate')).toEqual({
      label: '通过云端浏览器打开网页核查信息',
      stage: 'waiting_tool',
    })
    expect(describeWorkerToolActivityPlain('mcp__playwright-mcp__browser_take_screenshot')).toEqual({
      label: '通过云端浏览器截取网页画面',
      stage: 'waiting_tool',
    })
    expect(describeWorkerToolActivityPlain('mcp__playwright-mcp__browser_click')).toEqual({
      label: '通过云端浏览器查阅与操作网页',
      stage: 'waiting_tool',
    })
    expect(describeWorkerToolActivityPlain('ops_hub_execute', { tool: 'browser.open' })).toEqual({
      label: '通过目标机台无头浏览器核查网页',
      stage: 'waiting_tool',
    })
    expect(describeWorkerToolActivityPlain('ops_hub_execute', { tool: 'browser.capture' })).toEqual({
      label: '采集目标机台网页截图',
      stage: 'waiting_tool',
    })
    expect(describeWorkerToolActivityPlain('ops_hub_execute', { tool: 'cua.start' })).toEqual({
      label: '等待目标机台现场确认高级桌面协助',
      stage: 'waiting_tool',
    })
    expect(describeWorkerToolActivityPlain('ops_hub_execute', { tool: 'cua.mouse' })).toEqual({
      label: '在目标机台执行高级桌面协助操作',
      stage: 'waiting_tool',
    })
  })

  it('allows concurrent browser execution alongside an active CUA desktop holder while blocking kb_summary and paused Workers', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-browser-guard-'))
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
    ctx.reflect.provide('sessionProjections', { register: async () => ({ read: () => new Map(), dispose: () => {} }) })
    await ctx.plugin(SystemPrompt).await()
    await ctx.plugin(ToolRuntime).await()
    await ctx.plugin(ToolRegistryNative).await()

    const liveAgents = new Map<string, Agent>()
    ctx.reflect.provide('agents', { get: (id: string) => liveAgents.get(id), list: () => [...liveAgents.values()] })
    ctx.reflect.provide('sessionController', { resolveAgent: async () => ({ error: { code: 'session/not-found' } }) })

    ctx.tools.register({
      name: 'cua_run_code',
      description: 'CUA desktop tool',
      parameters: { type: 'object', properties: { code: { type: 'string' } } },
      output: { schema: { type: 'object', additionalProperties: true }, render: (_a, v) => [{ type: 'text', text: JSON.stringify(v) }] },
      execute: async () => ({ ok: true, kind: 'cua' }),
    })
    ctx.tools.register({
      name: 'mcp__playwright-mcp__browser_navigate',
      description: 'Navigate Chromium page',
      parameters: { type: 'object', properties: { url: { type: 'string' } } },
      output: { schema: { type: 'object', additionalProperties: true }, render: (_a, v) => [{ type: 'text', text: JSON.stringify(v) }] },
      execute: async () => ({ ok: true, kind: 'browser' }),
    })

    const desktopSlot = new DesktopWorkstationLock()
    const blockedBrowser = new Map<string, string>()
    const lifetime = new AbortController()
    const masterId = 'orchestrator-master'
    const sessions = new Sessions({
      context: ctx,
      store,
      prompts: new Prompts(store, () => 2000, () => []),
      effects: { enqueue: () => {}, handle: () => {}, idle: async () => {}, pending: () => false },
      health: new HealthBoard().claim('models', { state: 'ready', detail: 'ok', at: new Date().toISOString() }),
      masterId,
      lifetime: lifetime.signal,
      closing: () => false,
      environment: () => [],
      tools: () => [],
      desktopSlot,
      canUseBrowser: ticketId => blockedBrowser.get(ticketId),
    })
    sessions.install()

    cleanups.push(async () => {
      lifetime.abort()
      sessions.dispose()
      await ctx.fiber.dispose()
      store.close()
      rmSync(dir, { recursive: true, force: true })
    })

    const spawnAgent = async (id: string): Promise<Agent> => {
      const sessionId = SessionId(id)
      const agent = { id: sessionId, status: 'running', session: makeFakeSession(sessionId) } as unknown as Agent
      const agentScope = createScope(ctx, agent)
      let scopedCtx = agentScope.ctx
      await agentScope.ctx.inject(['tools', 'systemPrompt'], injected => { scopedCtx = injected }).await()
      Object.defineProperty(agent, 'ctx', { value: scopedCtx, enumerable: true })
      liveAgents.set(id, agent)
      await ctx.parallel('agent/created', { agent, source: 'startup' })
      return agent
    }

    let seq = 0
    const callTool = async (agent: Agent, name: string, args: Record<string, unknown> = {}) => {
      const batch = await ctx.tools.execute({
        calls: [{ type: 'tool-call', id: ToolCallId(`bcall-${++seq}`), name, arguments: JSON.stringify(args) }],
        agent,
        signal: new AbortController().signal,
      })
      return batch.results[0]!.result
    }

    const createTicket = (woId: string) => engine.dispatchDirect(makeTrigger(woId), {
      title: woId,
      scope: woId,
      worktreeName: woId,
      exactDirectory: true,
      standby: true,
    })

    const router = await spawnAgent(masterId)
    const ticketA = createTicket('WO-20261219-BR-A')
    const ticketB = createTicket('WO-20261219-BR-B')
    const ticketKb = createTicket('WO-20261219-BR-KB')
    const ticketPaused = createTicket('WO-20261219-BR-PAUSED')
    blockedBrowser.set(ticketKb.id, '当前处于工单结案总结只读模式（kb_summary），禁止使用宿主机浏览器工具。')
    blockedBrowser.set(ticketPaused.id, '当前工单 Worker 处于 paused 状态，禁止继续执行宿主机浏览器操作。')

    const workerA = await spawnAgent(workerSessionId(ticketA.id))
    const workerB = await spawnAgent(workerSessionId(ticketB.id))
    const workerKb = await spawnAgent(workerSessionId(ticketKb.id))
    const workerPaused = await spawnAgent(workerSessionId(ticketPaused.id))

    // Worker A acquires the exclusive desktop CUA workstation lock.
    expect((await callTool(workerA, 'cua_run_code', { code: 'cua.listApps()' })).isError).toBe(false)
    expect(desktopSlot.holder()?.ticketId).toBe(ticketA.id)

    // Worker B AND Router run isolated headless browser concurrently without contending with Worker A's desktop lock!
    expect((await callTool(workerB, 'mcp__playwright-mcp__browser_navigate', { url: 'https://example.com' })).isError).toBe(false)
    expect((await callTool(router, 'mcp__playwright-mcp__browser_navigate', { url: 'https://example.com' })).isError).toBe(false)
    expect(desktopSlot.holder()?.ticketId).toBe(ticketA.id)

    // Meanwhile Router is STILL blocked from desktop CUA, and kb_summary / paused Workers are blocked from browser tools.
    expect((await callTool(router, 'cua_run_code', { code: 'return 1' })).isError).toBe(true)
    const kbRes = await callTool(workerKb, 'mcp__playwright-mcp__browser_navigate', { url: 'https://example.com' })
    expect(kbRes.isError).toBe(true)
    expect(kbRes.error?.message).toContain('kb_summary')

    const pausedRes = await callTool(workerPaused, 'mcp__playwright-mcp__browser_navigate', { url: 'https://example.com' })
    expect(pausedRes.isError).toBe(true)
    expect(pausedRes.error?.message).toContain('paused')
  })

  it.runIf(Boolean(detectLocalChromiumExecutable()))(
    'mounts official dsh-browser-use + dsh-ops-superagent/browser-use in Cordis and navigates a real local page via headless Chromium',
    async () => {
      const workDir = mkdtempSync(join(tmpdir(), 'dsh-browser-e2e-'))
      const server = createServer((_req, res) => {
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' })
        res.end('<!doctype html><html><head><title>DSH Browser Smoke</title></head><body><h1>PyCCD Browser Ready</h1></body></html>')
      })
      await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()))
      const addr = server.address()
      if (!addr || typeof addr === 'string') throw new Error('failed to bind loopback HTTP server')
      const url = `http://127.0.0.1:${addr.port}/`

      const ctx = new Context()
      ctx.reflect.provide('sessionProjections', { register: async () => ({ read: () => new Map(), dispose: () => {} }) })
      await ctx.plugin(SystemPrompt).await()
      await ctx.plugin(ToolRuntime).await()
      await ctx.plugin(ToolRegistryNative).await()
      await ctx.plugin(BrowserUseRegistry).await()

      const liveAgents = new Map<string, Agent>()
      ctx.reflect.provide('agents', { get: (id: string) => liveAgents.get(id), list: () => [...liveAgents.values()] })
      ctx.reflect.provide('workingDirectory', {
        ensure: async () => workDir,
      })

      await ctx.plugin(browserUsePlugin, { mode: 'launch', headless: true, toolCallTimeoutMs: 30_000 }).await()

      cleanups.push(async () => {
        await ctx.fiber.dispose()
        await new Promise<void>(resolve => server.close(() => resolve()))
        rmSync(workDir, { recursive: true, force: true })
      })

      expect(ctx.browserUse.providerName).toBe('playwright-mcp')

      const sessionId = SessionId('browser-smoke-agent')
      const agent = { id: sessionId, status: 'running', session: makeFakeSession(sessionId) } as unknown as Agent
      const agentScope = createScope(ctx, agent)
      let scopedCtx = agentScope.ctx
      await agentScope.ctx.inject(['tools', 'systemPrompt'], injected => { scopedCtx = injected }).await()
      Object.defineProperty(agent, 'ctx', { value: scopedCtx, enumerable: true })
      liveAgents.set(sessionId, agent)

      // Mounting Playwright MCP starts the per-Session stdio server on agent/created.
      await ctx.parallel('agent/created', { agent, source: 'startup' })

      const available = ctx.tools.getAll(agent).map(t => t.name)
      expect(available).toContain('mcp__playwright-mcp__browser_navigate')
      expect(available).toContain('mcp__playwright-mcp__browser_snapshot')

      // Navigate real headless Chrome/Edge to the local loopback page and verify real rendered text.
      const navBatch = await ctx.tools.execute({
        calls: [{
          type: 'tool-call',
          id: ToolCallId('real-nav-1'),
          name: 'mcp__playwright-mcp__browser_navigate',
          arguments: JSON.stringify({ url }),
        }],
        agent,
        signal: new AbortController().signal,
      })
      const navResult = navBatch.results[0]!.result
      expect(navResult.isError).toBe(false)
      expect(JSON.stringify(navResult)).toContain('DSH Browser Smoke')

      // Verify live DOM content via browser_evaluate inside the same isolated Session browser.
      const evalBatch = await ctx.tools.execute({
        calls: [{
          type: 'tool-call',
          id: ToolCallId('real-eval-1'),
          name: 'mcp__playwright-mcp__browser_evaluate',
          arguments: JSON.stringify({ function: '() => document.querySelector("h1")?.textContent ?? ""' }),
        }],
        agent,
        signal: new AbortController().signal,
      })
      const evalResult = evalBatch.results[0]!.result
      expect(evalResult.isError).toBe(false)
      expect(JSON.stringify(evalResult)).toContain('PyCCD Browser Ready')

      // Disposing the agent scope cleanly terminates the per-Session MCP server & headless Chromium.
      await agentScope.dispose()
    },
    60_000,
  )
})
