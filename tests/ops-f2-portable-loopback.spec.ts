/**
 * CM-014 Scheme A: Real F2 Portable Runtime / `skill_router` Isolated Loopback E2E Suite.
 *
 * Driven via `scripts/verify-f2-worker-loopback.mjs` or explicit env vars (`DSH_OPS_F2_TEST_BIN`, or
 * `DSH_OPS_F2_TEST_PYTHON` + `DSH_OPS_F2_TEST_ROOT`, plus optional `DSH_OPS_F2_TEST_NATIVE_CLI`).
 * Skips cleanly during default `pnpm check` when no external F2 runtime env var is provided, so CI and
 * package tests NEVER depend on workstation dev paths.
 *
 * Strictly uses temporary directories (`os.tmpdir()`), isolated `LOCALAPPDATA`, synthetic local loopback
 * HTTP providers (`127.0.0.1`), and a synthetic local loopback Agent Center T server.
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { ToolCallId } from '@deepseek-ai/dsh-llm'
import { createScope } from '@deepseek-ai/dsh-scope'
import { SessionId, type Session } from '@deepseek-ai/dsh-session'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import * as ToolRegistryNative from '@deepseek-ai/dsh-tool-registry-native'
import ToolRuntime from '@deepseek-ai/dsh-tools'
import { afterEach, describe, expect, it } from 'vitest'
import { Prompts } from '../src/app/prompts.ts'
import { Sessions } from '../src/app/sessions.ts'
import { Store } from '../src/app/store.ts'
import { executorTools } from '../src/app/tools/executor.ts'
import { mainTools } from '../src/app/tools/main.ts'
import { Engine, type Policy, type SourceScope, type Trigger } from '../src/core/index.ts'
import { ticketExecution, workerSessionId } from '../src/executor/dsh.ts'
import { HealthBoard } from '../src/infra/health.ts'
import { OpsApiClient } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import {
  F2_LOCAL_CONFIG_SCHEMA,
  LocalF2Router,
  buildF2LocalChildEnv,
  resolveTrustedF2LocalEntry,
} from '../src/ops/f2-local.ts'
import { WorkerLeaseManager, leaseKeyOf } from '../src/ops/leases.ts'
import { WorkerMcpSessionManager } from '../src/ops/worker-mcp.ts'

const F2_TEST_BIN = (process.env.DSH_OPS_F2_TEST_BIN ?? '').trim()
const F2_TEST_PYTHON = (process.env.DSH_OPS_F2_TEST_PYTHON ?? '').trim()
const F2_TEST_ROOT = (process.env.DSH_OPS_F2_TEST_ROOT ?? '').trim()
const F2_TEST_NATIVE_CLI = (process.env.DSH_OPS_F2_TEST_NATIVE_CLI ?? '').trim()
const HAS_REAL_F2 = Boolean(F2_TEST_BIN || (F2_TEST_PYTHON && F2_TEST_ROOT))

const SAMPLE_PNG_BASE64 = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=='
const CHINESE_SKILL_BODY = '云端本机PyCCD操作手册：第一步核对流程实例与代次，第二步按需分页读取技能说明，第三步确认结果并避免重复执行。'.repeat(3)
const CHINESE_RESOURCE_BODY = '合成资料正文：中文分页完整性校验，确保字节切片与拼接后与原文一字不差。'

function sendJson(res: ServerResponse, status: number, payload: unknown): void {
  res.statusCode = status
  res.setHeader('Content-Type', 'application/json; charset=utf-8')
  res.end(JSON.stringify(payload))
}

function makeFakeSession(id: SessionId): Session {
  return {
    id,
    header: { version: 2, id, createdAt: Date.now(), isSeeded: false },
    seq: 0,
    snapshotEvents: () => [],
    requestHeader: () => undefined,
  } as unknown as Session
}

function createSyntheticProvider(appId: string, instanceId: string) {
  const state = {
    generation: 'gen-1',
    revision: 'rev-1',
    mutated: false,
    calls: [] as Array<Record<string, unknown>>,
    hangCount: 0,
    slowDelayMs: 650,
  }
  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    const chunks: Buffer[] = []
    req.on('data', c => chunks.push(c))
    req.on('end', () => {
      const q = chunks.length ? JSON.parse(Buffer.concat(chunks).toString('utf8')) as Record<string, unknown> : {}
      const target = q.target as Record<string, unknown> | undefined
      if (q.op !== 'catalog' && target) {
        if (target.app_id !== appId || target.instance_id !== instanceId || target.generation !== state.generation) {
          sendJson(res, 200, { ok: false, error: { code: 'target_changed', message: `generation mismatch (${state.generation})` } })
          return
        }
      }
      if (q.op === 'catalog') {
        const actions = state.mutated
          ? [
            { id: 'app.status', title: '运行状态', cli: ['app', 'status'], mcp: ['app_status'] },
            { id: 'demo.count', title: '动态新增计数', cli: ['demo', 'count'] },
            { id: 'ui.snap', title: '原生截图', mcp: ['ui_snap'] },
          ]
          : [
            { id: 'app.status', title: '运行状态', cli: ['app', 'status'], mcp: ['app_status'] },
            { id: 'batch.summary', title: '批次汇总', cli: ['batch', 'summary'] },
            { id: 'ui.snap', title: '原生截图', mcp: ['ui_snap'] },
            { id: 'denied.op', title: '拒绝测试', cli: ['denied', 'op'] },
            { id: 'slow.wait', title: '慢调用测试', cli: ['slow', 'wait'] },
            { id: 'hang.drop', title: '断线超时测试', cli: ['hang', 'drop'] },
          ]
        sendJson(res, 200, {
          ok: true,
          data: {
            schema: 'f2.catalog/1',
            app_id: appId,
            instance_id: instanceId,
            generation: state.generation,
            revision: state.revision,
            actions,
            skills: [{ id: 'demo.guide', title: '中文操作手册' }],
            resources: [{ id: 'demo.doc', title: '中文参考资料' }],
          },
        })
        return
      }
      if (q.op === 'describe') {
        sendJson(res, 200, {
          ok: true,
          data: {
            id: q.id,
            usage: `cli ${String(q.id)}`,
            parameters: { type: 'object', properties: { count: { type: 'integer' } } },
          },
        })
        return
      }
      if (q.op === 'skill.read' || q.op === 'resource.read') {
        const raw = Buffer.from(q.op === 'skill.read' ? CHINESE_SKILL_BODY : CHINESE_RESOURCE_BODY, 'utf8')
        const offset = Number(q.offset ?? 0)
        const length = Number(q.length ?? 64)
        const slice = raw.subarray(offset, offset + length)
        const next = offset + slice.length < raw.length ? offset + slice.length : null
        sendJson(res, 200, {
          ok: true,
          data: { id: q.id, data_base64: slice.toString('base64'), offset, next_offset: next },
        })
        return
      }
      if (q.op === 'invoke') {
        state.calls.push({ channel: q.channel, argv: q.argv, name: q.name, stdin: q.stdin, arguments: q.arguments })
        if (q.channel === 'cli') {
          const argv = Array.isArray(q.argv) ? q.argv.map(String) : []
          const cmd = argv.join(' ')
          if (cmd === 'denied op') {
            sendJson(res, 403, { ok: false, error: { code: 'forbidden', message: '拒绝操作' } })
            return
          }
          if (cmd === 'hang drop') {
            state.hangCount++
            // Hold open beyond LocalF2Router callTimeoutMs to assert result_unknown & zero replay
            return
          }
          if (cmd === 'slow wait') {
            setTimeout(() => {
              sendJson(res, 200, { ok: true, data: { instance_id: instanceId, cmd, ok: true } })
            }, state.slowDelayMs)
            return
          }
          sendJson(res, 200, {
            ok: true,
            data: { instance_id: instanceId, generation: state.generation, argv, stdin: q.stdin ?? null },
          })
          return
        }
        if (q.channel === 'mcp') {
          if (q.name === 'ui_snap') {
            sendJson(res, 200, {
              ok: true,
              data: {
                isError: false,
                content: [
                  { type: 'text', text: `截图来自:${instanceId}` },
                  { type: 'image', data: SAMPLE_PNG_BASE64, mimeType: 'image/png' },
                ],
              },
            })
            return
          }
          sendJson(res, 200, {
            ok: true,
            data: {
              isError: false,
              content: [{ type: 'text', text: JSON.stringify({ instance_id: instanceId, tool: q.name, arguments: q.arguments ?? {} }) }],
            },
          })
          return
        }
      }
      sendJson(res, 200, { ok: false, error: { code: 'unsupported', message: 'unknown op' } })
    })
  })
  return { server, state }
}

function createSyntheticTServer() {
  const log: Array<{ tool: string; args: Record<string, unknown> }> = []
  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    const chunks: Buffer[] = []
    req.on('data', c => chunks.push(c))
    req.on('end', () => {
      const body = chunks.length ? JSON.parse(Buffer.concat(chunks).toString('utf8')) as Record<string, unknown> : {}
      const url = req.url ?? '/'
      if (url.includes('/dispatch-worker')) {
        const isKb = body.worker_role === 'kb_summary'
        sendJson(res, 200, {
          ok: true,
          lease_id: isKb ? 'wl-kb' : 'wl-w1',
          instance_id: isKb ? 'ins-kb' : 'ins-w1',
          agent_id: isKb ? 'ag-kb' : 'ag-w1',
          work_order_id: 'WO-20261224-CM014',
          run_id: isKb ? '' : 'run-cm014',
          worker_actor_id: 'worker:WO-20261224-CM014:W1',
          worker_suffix: 'W1',
          worker_display_name: 'DSH Worker #W1',
          worker_role: isKb ? 'kb_summary' : 'worker',
          status: 'active',
          expires_at: new Date(Date.now() + 3600_000).toISOString(),
          worker_token: isKb ? 't_wrk_kb_synthetic_secret' : 't_wrk_w1_synthetic_secret',
          division_version: 1,
          run: isKb ? null : { run_id: 'run-cm014', division_version: 1 },
        })
        return
      }
      if (url.endsWith('/mcp')) {
        const params = (body.params ?? {}) as { name?: string; arguments?: Record<string, unknown> }
        const name = String(params.name ?? '')
        const args = params.arguments ?? {}
        log.push({ tool: name, args })
        const reply = (obj: Record<string, unknown>) =>
          sendJson(res, 200, { jsonrpc: '2.0', id: body.id ?? 1, result: { structuredContent: obj } })
        if (name === 'get_context') {
          reply({
            ok: true,
            grant_snapshot: { grant_id: 'gr-cm014', state: 'authorized', grant_revision: 3, machine_key: 'site-mach-01', machine_label: '测试机台-01' },
            machine_readiness: 'ready',
          })
          return
        }
        if (name === 'hub_catalog') {
          reply({
            revision: 'remote-cat-1',
            items: [{ release_id: 'rel:site-mach-01:pyccd', name: 'PyCCD 远端机台', source: 'machine', machine_label: '测试机台-01', app_id: 'pyccd', tools: ['app.status', 'cli.run'] }],
          })
          return
        }
        if (name === 'hub_describe') {
          reply({ ok: true, release_id: args.release_id, tool: args.tool, catalog_revision: 'remote-cat-1', effect: 'read' })
          return
        }
        if (name === 'hub_execute') {
          reply({ ok: true, status: 'succeeded', result: { ok: true, remote_machine: 'site-mach-01', tool: args.tool, arguments: args.arguments } })
          return
        }
        if (name === 'finish_task') {
          reply({ ok: true, state: 'done', task_ref: args.task_ref })
          return
        }
        reply({ ok: true })
        return
      }
      sendJson(res, 200, { ok: true })
    })
  })
  return { server, log }
}

describe.runIf(HAS_REAL_F2)('CM-014 Scheme A: real F2 portable runtime isolated loopback E2E', () => {
  const cleanups: Array<() => Promise<void>> = []

  afterEach(async () => {
    while (cleanups.length) {
      await cleanups.pop()!().catch(() => {})
    }
  })

  it('verifies real portable F2 f2_discover/f2_call, multi-instance routing, dynamic updates, errors, no-replay, busy reload, and dual-track T Worker', async () => {
    const root = mkdtempSync(join(tmpdir(), 'dsh-cm014-real-f2-'))
    cleanups.push(async () => { rmSync(root, { recursive: true, force: true }) })
    const stateDir = join(root, 'state')
    const appDataDir = join(root, 'appdata')
    const providersDir = join(appDataDir, 'F2', 'providers.d')
    mkdirSync(stateDir, { recursive: true })
    mkdirSync(providersDir, { recursive: true })

    const providerA = createSyntheticProvider('demo', 'inst-a')
    const providerB = createSyntheticProvider('demo', 'inst-b')
    const tPeer = createSyntheticTServer()
    await new Promise<void>(r => providerA.server.listen(0, '127.0.0.1', () => r()))
    await new Promise<void>(r => providerB.server.listen(0, '127.0.0.1', () => r()))
    await new Promise<void>(r => tPeer.server.listen(0, '127.0.0.1', () => r()))
    cleanups.push(async () => {
      await Promise.allSettled([
        new Promise<void>(r => providerA.server.close(() => r())),
        new Promise<void>(r => providerB.server.close(() => r())),
        new Promise<void>(r => tPeer.server.close(() => r())),
      ])
    })

    const portA = (providerA.server.address() as { port: number }).port
    const portB = (providerB.server.address() as { port: number }).port
    const portT = (tPeer.server.address() as { port: number }).port

    writeFileSync(join(providersDir, 'demo-a.json'), JSON.stringify({
      schema: 'f2.source/1',
      alias: 'demo-a',
      app_id: 'demo',
      instance_id: 'inst-a',
      url: `http://127.0.0.1:${portA}/f2`,
      transport: 'catalog_http',
    }), 'utf8')
    writeFileSync(join(providersDir, 'demo-b.json'), JSON.stringify({
      schema: 'f2.source/1',
      alias: 'demo-b',
      app_id: 'demo',
      instance_id: 'inst-b',
      url: `http://127.0.0.1:${portB}/f2`,
      transport: 'catalog_http',
    }), 'utf8')

    // 1. Five startup config modes + clean env check
    expect(resolveTrustedF2LocalEntry({ stateDir, packageRootDir: root, env: {} }).mode).toBe('unconfigured')
    expect(resolveTrustedF2LocalEntry({ stateDir, packageRootDir: root, env: { DSH_OPS_F2_MODE: 'required' } }).reason).toBe('f2_not_configured')
    expect(resolveTrustedF2LocalEntry({ stateDir, packageRootDir: root, env: { DSH_OPS_F2_COMMAND: join(root, 'missing.exe') } }).reason).toBe('f2_runtime_missing')
    expect(resolveTrustedF2LocalEntry({ stateDir, packageRootDir: root, env: { DSH_OPS_F2_DISABLED: '1' } }).mode).toBe('disabled')

    const cfgPath = join(stateDir, 'f2-router.json')
    const writeActiveCfg = (nativeCliPath: string, onlineKb = false) => {
      const cfg = F2_TEST_BIN
        ? {
          schema: F2_LOCAL_CONFIG_SCHEMA,
          enabled: true,
          command: resolve(F2_TEST_BIN),
          cwd: dirname(resolve(F2_TEST_BIN)),
          args: [],
          mcpArgs: ['mcp'],
          providersRoot: appDataDir,
          onlineKnowledgeViaF2: onlineKb,
          ...(nativeCliPath ? { nativeBindings: { pyccdCli: resolve(nativeCliPath) } } : {}),
        }
        : {
          schema: F2_LOCAL_CONFIG_SCHEMA,
          enabled: true,
          pythonPath: resolve(F2_TEST_PYTHON),
          routerRoot: resolve(F2_TEST_ROOT),
          providersRoot: appDataDir,
          onlineKnowledgeViaF2: onlineKb,
          ...(nativeCliPath ? { nativeBindings: { pyccdCli: resolve(nativeCliPath) } } : {}),
        }
      writeFileSync(cfgPath, JSON.stringify(cfg, null, 2), 'utf8')
    }
    writeActiveCfg(F2_TEST_NATIVE_CLI, false)

    const active = resolveTrustedF2LocalEntry({ stateDir, packageRootDir: root, env: {} })
    expect(active.active).toBe(true)
    expect(active.mode).toBe('f2')
    const childEnv = buildF2LocalChildEnv(active, {
      ...process.env,
      DEEPSEEK_API_KEY: 'sk-must-not-leak',
      OPS_BOT_TOKEN: 't_ctrl_must_not_leak',
      WORKER_TOKEN: 't_wrk_must_not_leak',
    })
    expect(childEnv.DEEPSEEK_API_KEY).toBeUndefined()
    expect(childEnv.OPS_BOT_TOKEN).toBeUndefined()
    expect(childEnv.WORKER_TOKEN).toBeUndefined()
    expect(childEnv.LOCALAPPDATA).toBe(appDataDir)

    const board = new HealthBoard()
    const router = new LocalF2Router({
      resolveEntry: () => resolveTrustedF2LocalEntry({ stateDir, packageRootDir: root, env: {} }),
      health: board.claim('f2-local'),
      callTimeoutMs: 2500,
    })
    cleanups.push(async () => { await router.dispose() })

    const store = new Store(join(stateDir, 'orchestrator.sqlite'))
    cleanups.push(async () => { store.close() })

    const masterClient = new OpsApiClient({
      baseUrl: `http://127.0.0.1:${portT}/personal-assistant/center/v1`,
      token: 't_ctrl_synthetic_secret',
      envScope: 'demo',
      analysisHost: 'CLOUD-D-LOOPBACK',
      timeoutMs: 5000,
    })
    const leases = new WorkerLeaseManager(store, () => masterClient)
    const workerMcp = new WorkerMcpSessionManager(store, leases)
    const archiver = new ContextArchiver(
      { agents: { get: () => undefined }, sessionController: { inspect: async () => ({ events: [] }) } } as never,
      leases,
    )

    const ctx = new Context()
    cleanups.push(async () => { await ctx.fiber.dispose() })
    ctx.reflect.provide('sessionProjections', { register: async () => ({ read: () => new Map(), dispose: () => {} }) })
    await ctx.plugin(SystemPrompt).await()
    await ctx.plugin(ToolRuntime).await()
    await ctx.plugin(ToolRegistryNative).await()

    const savedImages: Array<{ mediaType: string; bytes: number }> = []
    const fakeAgents = new Map<string, Agent>()
    ctx.reflect.provide('agents', { get: (id: string) => fakeAgents.get(id), list: () => [...fakeAgents.values()] })
    ctx.reflect.provide('sessionController', { resolveAgent: async () => ({ error: { code: 'session/not-found' } }) })
    ctx.reflect.provide('attachments', {
      saveImage: async (inp: { data: Uint8Array; mediaType: string }) => {
        savedImages.push({ mediaType: inp.mediaType, bytes: inp.data.length })
        return { attachmentId: `att-${savedImages.length}`, mediaType: inp.mediaType, bytes: inp.data.length, width: 1, height: 1 }
      },
    })

    ctx.tools.register({
      name: 'mcp__pyccd-flow-debugger__flow_view',
      description: 'legacy local pyccd mcp',
      parameters: { type: 'object', properties: {} },
      output: { schema: { type: 'object', additionalProperties: true }, render: (_a, v) => [{ type: 'text', text: JSON.stringify(v) }] },
      execute: async () => ({ legacy: true }),
    })
    ctx.tools.register({
      name: 'mcp__pyccd-online-knowledge__skill_search',
      description: 'independent online knowledge mcp',
      parameters: { type: 'object', properties: {} },
      output: { schema: { type: 'object', additionalProperties: true }, render: (_a, v) => [{ type: 'text', text: JSON.stringify(v) }] },
      execute: async () => ({ kb: 'online-ok' }),
    })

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
      executor: { start: () => {}, deliver: () => {}, stop: () => {} },
      prepareTicket: (t, outcome) => ({ ...t, execution: ticketExecution(t, outcome, store.settings(), stateDir) }),
      outbox: { send: () => ({ id: 'o1', status: 'queued', reused: false }), withdraw: () => {}, status: () => undefined },
    })

    const trig: Trigger = {
      id: 'trig-cm014-real',
      source: 'ops',
      threads: [{ source: 'ops', id: 'WO-20261224-CM014' }],
      actor: { source: 'ops', id: 'eng' },
      human: true,
      addressed: 'direct',
      at: new Date().toISOString(),
      text: '@agent 核对云端本机和远端机台',
      channel: { source: 'ops', thread: 'ops:WO-20261224-CM014', address: { workOrderId: 'WO-20261224-CM014' } },
      meta: { workOrderId: 'WO-20261224-CM014' },
    }
    const ticket = engine.dispatchDirect(trig, {
      title: 'WO-20261224-CM014',
      scope: 'WO-20261224-CM014',
      worktreeName: 'wo-cm014-real',
      exactDirectory: true,
      standby: true,
    })
    const freshTicket = store.tickets.get(ticket.id)!
    if (freshTicket.execution?.directory) mkdirSync(freshTicket.execution.directory, { recursive: true })

    const w1Lease = await leases.ensureWorkLease('WO-20261224-CM014', freshTicket.id)
    leases.updateControlStateByKey(leaseKeyOf(w1Lease), { activeTaskRef: 'task-cm014', activeTaskRevision: 1, activeTaskState: 'claimed' })

    const sessions = new Sessions({
      context: ctx,
      store,
      prompts: new Prompts(store, () => 100_000, () => undefined),
      effects: { enqueue: () => {}, handle: () => {}, idle: async () => {}, pending: () => false },
      health: board.claim('models'),
      masterId: 'orch-master',
      lifetime: new AbortController().signal,
      closing: () => false,
      environment: () => [],
      suppressLegacyLocalPyccdMcp: () => router.isSuppressingLegacyPyccdMcp(),
      suppressLegacyOnlineKnowledgeMcp: () => router.isSuppressingLegacyOnlineKnowledgeMcp(),
      canUseLocalF2: ticketId => {
        const lease = leases.getByTicket(ticketId)
        if (!lease) return undefined
        if (lease.workerRole === 'kb_summary') return 'kb_summary_f2_local_blocked'
        if (lease.status === 'paused' || lease.status === 'stopped' || lease.status === 'revoked') return `lease_${lease.status}_f2_local_blocked`
        return undefined
      },
      tools: (agent, t) => t
        ? executorTools({
          engine,
          store,
          sessions: {} as never,
          resources: {} as never,
          f2Local: router,
          opsWorker: { leases, workerMcp, archiver, stateDir, cleanupWorkspaceOnClose: () => false },
          sendReplies: async () => {},
        }, t, agent)
        : mainTools({
          context: ctx,
          engine: engine as never,
          store,
          prompts: {} as never,
          sessions: {} as never,
          settings: {} as never,
          assessor: {} as never,
          resources: {} as never,
          f2Local: router,
          requestPass: () => {},
          sendReplies: async () => {},
          quietly: fn => fn(),
        }, agent),
    })
    cleanups.push(async () => { sessions.dispose() })
    sessions.install()

    const w1Id = workerSessionId(freshTicket.id)
    const w1Agent = { id: SessionId(w1Id), status: 'running', session: makeFakeSession(SessionId(w1Id)) } as unknown as Agent
    const w1Scope = createScope(ctx, w1Agent)
    let scopedCtx = w1Scope.ctx
    await w1Scope.ctx.inject(['tools', 'systemPrompt'], injected => { scopedCtx = injected }).await()
    Object.defineProperty(w1Agent, 'ctx', { value: scopedCtx, enumerable: true })
    fakeAgents.set(w1Id, w1Agent)
    await ctx.parallel('agent/created', { agent: w1Agent, source: 'startup' })

    let callSeq = 0
    const dispatchW1 = async (name: string, args: Record<string, unknown>) => {
      const batch = await ctx.tools.execute({
        calls: [{ type: 'tool-call', id: ToolCallId(`real-f2-${++callSeq}`), name, arguments: JSON.stringify(args) }],
        agent: w1Agent,
        signal: new AbortController().signal,
      })
      const res = batch.results[0]!.result
      const textPart = res.content.find(p => p.type === 'text')
      let parsed: Record<string, unknown> | null = null
      if (textPart && 'text' in textPart) {
        try { parsed = JSON.parse(textPart.text) as Record<string, unknown> } catch { parsed = { _rawText: textPart.text } }
      }
      return { res, parsed }
    }

    // 2. Worker tool surface & legacy PyCCD MCP suppression
    const w1Names = ctx.tools.getAll(w1Agent).map(t => t.name)
    expect(w1Names).toContain('f2_discover')
    expect(w1Names).toContain('f2_call')
    expect(w1Names).toContain('ops_hub_catalog')
    expect(w1Names).toContain('ops_hub_execute')
    expect(w1Names).toContain('mcp__pyccd-online-knowledge__skill_search')
    expect(w1Names).not.toContain('mcp__pyccd-flow-debugger__flow_view')

    // 3. Multi-instance discovery, describe, and Chinese UTF-8 pagination
    const listOut = await dispatchW1('f2_discover', { op: 'catalog' })
    expect(listOut.parsed?.ok).toBe(true)
    const aliases = ((listOut.parsed?.data as { sources: Array<{ target: string }> }).sources).map(s => s.target)
    expect(aliases).toContain('demo-a')
    expect(aliases).toContain('demo-b')

    const catA = await dispatchW1('f2_discover', { target: 'demo-a', op: 'catalog' })
    expect(catA.parsed?.ok).toBe(true)
    expect((catA.parsed?.data as { instance_id: string }).instance_id).toBe('inst-a')
    expect(providerA.state.calls).toHaveLength(0)
    expect(providerB.state.calls).toHaveLength(0)

    const descA = await dispatchW1('f2_discover', { target: 'demo-a', op: 'describe', id: 'batch.summary' })
    expect(descA.parsed?.ok).toBe(true)
    expect((descA.parsed?.data as { id: string }).id).toBe('batch.summary')

    const skillChunks: Buffer[] = []
    let off: number | null = 0
    while (off !== null) {
      const page = await dispatchW1('f2_discover', { target: 'demo-a', op: 'skill.read', id: 'demo.guide', offset: off, length: 64 })
      expect(page.parsed?.ok).toBe(true)
      const data = page.parsed?.data as { data_base64: string; next_offset: number | null }
      skillChunks.push(Buffer.from(data.data_base64, 'base64'))
      off = data.next_offset
    }
    expect(Buffer.concat(skillChunks).toString('utf8')).toBe(CHINESE_SKILL_BODY)

    const resPage = await dispatchW1('f2_discover', { target: 'demo-a', op: 'resource.read', id: 'demo.doc', offset: 0, length: 512 })
    expect(resPage.parsed?.ok).toBe(true)
    expect(Buffer.from((resPage.parsed?.data as { data_base64: string }).data_base64, 'base64').toString('utf8')).toBe(CHINESE_RESOURCE_BODY)

    // 4. Multi-instance CLI + stdin + MCP + visual PNG attachment
    const callA = await dispatchW1('f2_call', { target: 'demo-a', channel: 'cli', argv: ['batch', 'summary'], stdin: { count: 7 } })
    expect(callA.parsed?.ok).toBe(true)
    expect((callA.parsed?.data as { instance_id: string; stdin: { count: number } }).instance_id).toBe('inst-a')
    expect((callA.parsed?.data as { stdin: { count: number } }).stdin).toEqual({ count: 7 })
    expect(providerA.state.calls).toHaveLength(1)
    expect(providerB.state.calls).toHaveLength(0)

    const callB = await dispatchW1('f2_call', { target: 'demo-b', channel: 'cli', argv: ['app', 'status'] })
    expect(callB.parsed?.ok).toBe(true)
    expect((callB.parsed?.data as { instance_id: string }).instance_id).toBe('inst-b')
    expect(providerB.state.calls).toHaveLength(1)

    const snapA = await dispatchW1('f2_call', { target: 'demo-a', channel: 'mcp', name: 'ui_snap', arguments: {} })
    expect(snapA.res.isError).toBe(false)
    expect(savedImages).toHaveLength(1)
    expect(snapA.res.content.some(p => p.type === 'image')).toBe(true)
    const snapText = snapA.res.content.find(p => p.type === 'text')
    expect(snapText && 'text' in snapText ? snapText.text : '').not.toContain(SAMPLE_PNG_BASE64)

    // 4b. Optional native CLI (`pyccd-local time`) when DSH_OPS_F2_TEST_NATIVE_CLI is supplied
    if (F2_TEST_NATIVE_CLI) {
      const nativeTime = await dispatchW1('f2_call', { target: 'pyccd-local', channel: 'cli', argv: ['time'] })
      expect(nativeTime.parsed?.ok).toBe(true)
    }

    // 5. Dynamic catalog update without restarting or modifying D
    providerA.state.mutated = true
    providerA.state.revision = 'rev-2'
    const catA2 = await dispatchW1('f2_discover', { target: 'demo-a', op: 'catalog' })
    expect(catA2.parsed?.ok).toBe(true)
    const actionIds2 = ((catA2.parsed?.data as { actions: Array<{ id: string }> }).actions).map(a => a.id)
    expect(actionIds2).toContain('demo.count')
    expect(actionIds2).not.toContain('batch.summary')
    const callDyn = await dispatchW1('f2_call', { target: 'demo-a', channel: 'cli', argv: ['demo', 'count'] })
    expect(callDyn.parsed?.ok).toBe(true)
    providerA.state.mutated = false
    providerA.state.revision = 'rev-3'
    await dispatchW1('f2_discover', { target: 'demo-a', op: 'catalog' })

    // 6. Generation swap (`target_changed`), 403 rejection (`forbidden`), and timeout (`result_unknown`, ZERO replay!)
    providerA.state.generation = 'gen-2'
    const staleCall = await dispatchW1('f2_call', { target: 'demo-a', channel: 'cli', argv: ['app', 'status'] })
    expect(staleCall.parsed?.ok).toBe(false)
    expect((staleCall.parsed?.error as { code: string }).code).toBe('target_changed')
    await dispatchW1('f2_discover', { target: 'demo-a', op: 'catalog' })

    const deniedCall = await dispatchW1('f2_call', { target: 'demo-a', channel: 'cli', argv: ['denied', 'op'] })
    expect(deniedCall.parsed?.ok).toBe(false)
    expect((deniedCall.parsed?.error as { code: string }).code).toBe('forbidden')
    expect(providerB.state.calls).toHaveLength(1)

    const hangCall = await dispatchW1('f2_call', { target: 'demo-a', channel: 'cli', argv: ['hang', 'drop'] })
    expect(hangCall.parsed?.ok).toBe(false)
    expect(hangCall.parsed?.error).toMatchObject({ code: 'result_unknown', outcome: 'unknown', automatic_retry: false })
    expect(providerA.state.hangCount).toBe(1)

    const afterHang = await dispatchW1('f2_call', { target: 'demo-a', channel: 'cli', argv: ['app', 'status'] })
    expect(afterHang.parsed?.ok).toBe(true)
    expect(providerA.state.hangCount).toBe(1)

    // 7. Busy reload guard -> automatic idle rebuild (removing native binding cleanly)
    const pidBefore = router.status().pid
    const slowPromise = dispatchW1('f2_call', { target: 'demo-a', channel: 'cli', argv: ['slow', 'wait'] })
    await new Promise(r => setTimeout(r, 120))
    if (F2_TEST_NATIVE_CLI) {
      writeActiveCfg('', false)
    } else {
      const cfgRaw = JSON.parse(readFileSync(cfgPath, 'utf8')) as Record<string, unknown>
      cfgRaw.onlineKnowledgeViaF2 = true
      writeFileSync(cfgPath, JSON.stringify(cfgRaw, null, 2), 'utf8')
    }
    const busyRec = router.reconcileConfig()
    expect(busyRec.changed).toBe(true)
    expect(busyRec.action).toBe('deferred_busy')
    const slowOut = await slowPromise
    expect(slowOut.parsed?.ok).toBe(true)
    expect(router.status().pendingReload).toBe(false)

    const afterRebuild = await dispatchW1('f2_call', { target: 'demo-a', channel: 'cli', argv: ['app', 'status'] })
    expect(afterRebuild.parsed?.ok).toBe(true)
    expect(router.status().pid).not.toBe(pidBefore)
    if (F2_TEST_NATIVE_CLI) {
      expect(router.entry().nativePyccdCli).toBe('')
      const afterNativeRemoved = await dispatchW1('f2_discover', { op: 'catalog' })
      const aliasesAfter = ((afterNativeRemoved.parsed?.data as { sources: Array<{ target: string }> }).sources).map(s => s.target)
      expect(aliasesAfter).not.toContain('pyccd-local')
    }

    // 8. Dual-track same-Worker remote T ops_hub_* (including remote cli.run) + paused/kb_summary guards
    const hubCat = await dispatchW1('ops_hub_catalog', { refresh: true })
    expect(hubCat.parsed?.ok).toBe(true)
    expect(((hubCat.parsed?.items as Array<{ release_id: string }>)[0]!).release_id).toBe('rel:site-mach-01:pyccd')
    const hubDesc = await dispatchW1('ops_hub_describe', { release_id: 'rel:site-mach-01:pyccd', tool: 'cli.run' })
    expect(hubDesc.parsed?.ok).toBe(true)
    const hubExec = await dispatchW1('ops_hub_execute', {
      release_id: 'rel:site-mach-01:pyccd',
      tool: 'cli.run',
      arguments: { argv: ['app', 'status'] },
    })
    expect(hubExec.parsed?.ok).toBe(true)
    expect(tPeer.log.some(e => e.tool === 'hub_execute' && e.args.tool === 'cli.run')).toBe(true)

    leases.updateControlStateByKey(leaseKeyOf(w1Lease), { status: 'paused' })
    const pausedRes = await dispatchW1('f2_call', { target: 'demo-a', channel: 'cli', argv: ['app', 'status'] })
    expect(pausedRes.res.isError).toBe(true)
    expect(JSON.stringify(pausedRes.res.content)).toContain('lease_paused_f2_local_blocked')

    await leases.ensureKbSummaryLease('WO-20261224-CM014', freshTicket.id)
    const kbTools = executorTools({
      engine,
      store,
      sessions: {} as never,
      resources: {} as never,
      f2Local: router,
      opsWorker: { leases, workerMcp, archiver, stateDir, cleanupWorkspaceOnClose: () => false },
      sendReplies: async () => {},
    }, freshTicket)
    expect(kbTools.some(t => t.name === 'f2_discover' || t.name === 'f2_call')).toBe(false)
  }, 45_000)
})
