/**
 * Real application tool registration & return-path regression suite for `ops_get_run_state`
 * (and `ops_get_work_order` key-preservation check):
 *
 * Exercises the ACTUAL runtime pipeline:
 *   `Sessions.decorate(agent)` -> `Sessions.registerTool` -> `agent.ctx.tools.register`
 *   -> real `@deepseek-ai/dsh-tools` `ToolRuntime.execute()`
 *   -> `snapshotToolValue` (strict lossless JSON) + schema check + `output.render` (`JSON.stringify`)
 *
 * Covers:
 * 1. All 5 lease states (`legacy`, `pending_bind`, `bound` missing `hold_revision`, `bound` with `0`, `bound` with `3`).
 * 2. Active machine hold (`持有中`), including `holdRevision = 0`, empty `permissions = []`, and `undefined` optional fields.
 * 3. After machine hold revocation & after worker lease revocation (`撤权后`).
 * 4. Explicit remote failure (`远端明确失败`): both `{ ok: false, ... }` JSON payloads and HTTP 503 `OpsApiError`.
 * 5. `ops_get_work_order` key-set equality between `OpsApiClient` parsed JSON and model-facing rendered text (no drop/truncation).
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { Session, SessionId } from '@deepseek-ai/dsh-session'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import ToolRuntime from '@deepseek-ai/dsh-tools'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { Prompts } from '../src/app/prompts.ts'
import { Sessions } from '../src/app/sessions.ts'
import { Store } from '../src/app/store.ts'
import { opsWorkerTools } from '../src/app/tools/ops-worker.ts'
import { Engine, type Policy, type SourceScope, type Trigger } from '../src/core/index.ts'
import { ticketExecution, workerSessionId } from '../src/executor/dsh.ts'
import { HealthBoard } from '../src/infra/health.ts'
import type { PersistedMachineHold } from '../src/kv.ts'
import { OpsApiClient } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager, leaseKeyOf, parseDispatchLease } from '../src/ops/leases.ts'
import { WorkerMcpSessionManager } from '../src/ops/worker-mcp.ts'

function sendJson(res: ServerResponse, status: number, body: unknown): void {
  const payload = JSON.stringify(body)
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(payload),
  })
  res.end(payload)
}

interface Harness {
  dir: string
  ctx: Context
  store: Store
  leases: WorkerLeaseManager
  workerMcp: WorkerMcpSessionManager
  sessions: Sessions
  agent: Agent
  ticketId: string
  baseUrl: string
  executeTool: (name: string, args?: Record<string, unknown>) => Promise<{
    isError: boolean
    value?: Record<string, unknown>
    error?: { message: string; info?: Record<string, unknown> }
    content: Array<{ type: string; text?: string }>
  }>
  dispose: () => Promise<void>
}

const cleanups: Array<() => Promise<void>> = []

afterEach(async () => {
  while (cleanups.length) {
    const fn = cleanups.pop()!
    await fn().catch(() => {})
  }
})

async function createRealToolRuntimeHarness(
  handler: (req: IncomingMessage, url: URL, res: ServerResponse) => void,
  opts: {
    woId?: string
    dispatchRow: Record<string, unknown>
    mutateLease?: (lease: ReturnType<typeof parseDispatchLease>) => void
  },
): Promise<Harness> {
  const dir = mkdtempSync(join(tmpdir(), 'dsh-runstate-rt-'))
  const woId = opts.woId ?? 'WO-SYN-RT-001'
  const server = createServer((req, res) => {
    const url = new URL(req.url || '/', 'http://127.0.0.1')
    handler(req, url, res)
  })
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()))
  const addr = server.address()
  if (!addr || typeof addr === 'string') throw new Error('failed to bind loopback server')
  const baseUrl = `http://127.0.0.1:${addr.port}/machine-hub/v2`

  const store = new Store(join(dir, 'state.sqlite'))
  const masterClient = () => new OpsApiClient({
    baseUrl,
    token: 'opsbot_master_fixture',
    envScope: 'demo',
    analysisHost: 'DSH-RT-TEST',
    timeoutMs: 5000,
  })
  const leases = new WorkerLeaseManager(store, masterClient)
  const workerMcp = new WorkerMcpSessionManager(store, leases)
  const archiver = new ContextArchiver(
    { agents: { get: () => undefined }, sessionController: { inspect: async () => ({ events: [] }) } } as never,
    leases,
  )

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

  const trigger: Trigger = {
    id: `trig-${woId}`,
    source: 'ops',
    threads: [{ source: 'ops', id: woId }],
    actor: { source: 'ops', id: 'ops-platform' },
    human: true,
    addressed: 'direct',
    at: new Date().toISOString(),
    text: 'diagnostic run state test',
    channel: { source: 'ops', thread: `ops:${woId}`, address: { workOrderId: woId } },
    meta: { workOrderId: woId },
  }
  const ticket = engine.dispatchDirect(trigger, {
    title: woId,
    scope: woId,
    worktreeName: woId,
    exactDirectory: true,
    standby: true,
  })

  const lease = parseDispatchLease(woId, ticket.id, 'worker', {
    lease_id: 'wl-syn-rt-1',
    run_id: 'run-syn-rt-1',
    worker_token_once: 'opsworker_secret_never_leak_token_999',
    worker_suffix: 'W1',
    env_scope: 'demo',
    ...opts.dispatchRow,
  }, { envScope: 'demo' })
  opts.mutateLease?.(lease)
  leases.save(lease)

  // Real Cordis + SystemPrompt + ToolRuntime + Sessions registration pipeline
  const ctx = new Context()
  await ctx.plugin(SystemPrompt)
  await ctx.plugin(ToolRuntime)
  ctx.reflect.provide('agents', { get: () => undefined })
  ctx.reflect.provide('sessionController', {
    resolveAgent: async () => ({ error: { code: 'session/not-found' } }),
  })
  const prompts = new Prompts(store, () => 2000, () => [])
  const healthBoard = new HealthBoard()
  const lifetime = new AbortController()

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
    masterId: 'master-syn',
    lifetime: lifetime.signal,
    closing: () => false,
    environment: () => [],
    tools: (_agent, tk) => (tk
      ? opsWorkerTools({
        leases,
        archiver,
        workerMcp,
        stateDir: dir,
        cleanupWorkspaceOnClose: () => false,
      }, tk)
      : []),
  })
  sessions.install()

  const agentCtx = ctx.extend()
  const sessionId = SessionId(workerSessionId(ticket.id))
  const session = Session.create(sessionId)
  const agent = {
    id: sessionId,
    status: 'idle',
    ctx: agentCtx,
    session,
  } as unknown as Agent

  // Trigger the real `Sessions.decorate(agent)` -> `Sessions.registerTool` -> `agent.ctx.tools.register`
  await ctx.parallel('agent/created', { agent, source: 'startup' })

  const toolsService = (ctx as unknown as {
    tools: {
      execute: (exec: {
        callId: string
        name: string
        arguments: Record<string, unknown>
        agent: Agent
        signal: AbortSignal
      }) => Promise<{
        isError: boolean
        value?: Record<string, unknown>
        error?: { message: string; info?: Record<string, unknown> }
        content: Array<{ type: string; text?: string }>
      }>
    }
  }).tools

  let callSeq = 0
  const executeTool = (name: string, args: Record<string, unknown> = {}) =>
    toolsService.execute({
      callId: `call-${++callSeq}`,
      name,
      arguments: args,
      agent,
      signal: new AbortController().signal,
    })

  const dispose = async () => {
    lifetime.abort()
    sessions.dispose()
    await ctx.fiber.dispose()
    store.close()
    await new Promise<void>(resolve => server.close(() => resolve()))
    rmSync(dir, { recursive: true, force: true })
  }
  cleanups.push(dispose)

  return { dir, ctx, store, leases, workerMcp, sessions, agent, ticketId: ticket.id, baseUrl, executeTool, dispose }
}

describe('Real Sessions + ToolRuntime output contract for ops_get_run_state and ops_get_work_order', () => {
  it('1. passes strict dsh-tools lossless JSON check across all 5 lease states (preserving 0 and separating protocol_mode/center_bind_status)', async () => {
    const meta = {
      protocol_version: 'v1.1',
      lease_revision: 2,
      binding_revision: 1,
      run_revision: 1,
      template_revision: 1,
      instance_id: 'ins_syn_rt_1',
      center_bind_status: 'bound',
    }
    const cases: Array<{
      label: string
      attrs: Record<string, unknown>
      holdRevision?: number
      expectProtocol: string
      expectCenterBind: string
      expectBinding: string
      expectHoldRev: number | null
      expectLeaseRev: number | null
    }> = [
      { label: 'legacy', attrs: {}, expectProtocol: 'legacy', expectCenterBind: '', expectBinding: 'legacy', expectHoldRev: null, expectLeaseRev: null },
      { label: 'pending', attrs: { protocol_version: 'v1.1', center_bind_status: 'pending_bind' }, expectProtocol: 'v1.1', expectCenterBind: 'pending_bind', expectBinding: 'pending_binding', expectHoldRev: null, expectLeaseRev: null },
      { label: 'bound-missing-hold-revision', attrs: meta, expectProtocol: 'v1.1', expectCenterBind: 'bound', expectBinding: 'bound', expectHoldRev: null, expectLeaseRev: 2 },
      { label: 'bound-zero-hold-revision', attrs: meta, holdRevision: 0, expectProtocol: 'v1.1', expectCenterBind: 'bound', expectBinding: 'bound', expectHoldRev: 0, expectLeaseRev: 2 },
      { label: 'bound-nonzero-hold-revision', attrs: meta, holdRevision: 3, expectProtocol: 'v1.1', expectCenterBind: 'bound', expectBinding: 'bound', expectHoldRev: 3, expectLeaseRev: 2 },
    ]

    for (const c of cases) {
      const h = await createRealToolRuntimeHarness(
        (_req, url, res) => {
          if (url.pathname.includes('/v3/agent/runs/')) {
            return sendJson(res, 200, { ok: true, env_scope: 'demo', run: { run_id: 'run-syn-rt-1', status: 'running', admin_override_stop: false } })
          }
          return sendJson(res, 404, { detail: 'not_found' })
        },
        {
          dispatchRow: c.attrs,
          mutateLease: lease => {
            if (c.holdRevision !== undefined) lease.holdRevision = c.holdRevision
          },
        },
      )

      const res = await h.executeTool('ops_get_run_state', {})
      expect(res.isError, `${c.label} should not fail ToolRuntime`).toBe(false)
      expect(res.content[0]?.type).toBe('text')
      const rendered = JSON.parse(res.content[0]!.text!) as { local_lease: Record<string, unknown>; remote: Record<string, unknown> }
      expect(rendered).toEqual(res.value)
      expect(rendered.local_lease.protocol_mode).toBe(c.expectProtocol)
      expect(rendered.local_lease.center_bind_status).toBe(c.expectCenterBind)
      expect(rendered.local_lease.binding_status).toBe(c.expectBinding)
      expect(rendered.local_lease.hold_revision).toBe(c.expectHoldRev)
      expect(rendered.local_lease.lease_revision).toBe(c.expectLeaseRev)
      expect(rendered.local_lease.division_version).toBe(1)
      expect(rendered.local_lease.current_hold).toBeNull()
      expect(rendered.remote.ok).toBe(true)
      expect((rendered.remote.run as Record<string, unknown>).admin_override_stop).toBe(false)
      // Never leak worker token
      expect(res.content[0]!.text!).not.toContain('opsworker_secret_never_leak_token_999')
    }
  })

  it('2. 持有中 (active hold): projects nested current_hold losslessly through ToolRuntime, preserving 0, empty permissions[], and stripping undefined/unprojected props', async () => {
    const h = await createRealToolRuntimeHarness(
      (_req, url, res) => {
        if (url.pathname.includes('/v3/agent/runs/')) {
          return sendJson(res, 200, { ok: true, env_scope: 'demo', run: { run_id: 'run-syn-rt-1', status: 'running' } })
        }
        return sendJson(res, 404, { detail: 'not_found' })
      },
      {
        dispatchRow: {
          protocol_version: 'v1.1',
          lease_revision: 2,
          binding_revision: 1,
          run_revision: 1,
          template_revision: 1,
          instance_id: 'ins_hold_rt_1',
          center_bind_status: 'bound',
        },
        mutateLease: lease => {
          // Simulate an in-memory hold carrying explicit `undefined` optional fields, 0 revision, empty permissions[], and an unprojected secret field
          const dirtyHold = {
            holdId: 'hold_zero_1',
            holdRevision: 0,
            requestId: undefined,
            machineKey: 'demo_A',
            machine: 'demo_A',
            machineLabel: undefined,
            appId: undefined,
            permissions: [],
            status: 'active',
            activationState: undefined,
            machineInstanceRevision: undefined,
            machineCatalogRevision: undefined,
            secretTokenShouldNotLeak: 'DO_NOT_EXPOSURE_TOKEN',
          } as unknown as PersistedMachineHold
          lease.activeHold = dirtyHold
          lease.holdRevision = 0
        },
      },
    )

    // 2a. Raw in-memory lease whose activeHold has explicit `undefined` optional fields, 0 revision, empty permissions[], and an unprojected field
    const persistedBase = h.leases.getByTicket(h.ticketId)!
    const dirtyInMemoryLease = {
      ...persistedBase,
      holdRevision: 0,
      activeHold: {
        holdId: 'hold_zero_1',
        holdRevision: 0,
        requestId: undefined,
        machineKey: 'demo_A',
        machine: 'demo_A',
        machineLabel: undefined,
        appId: undefined,
        permissions: [],
        status: 'active',
        activationState: undefined,
        machineInstanceRevision: undefined,
        machineCatalogRevision: undefined,
        secretTokenShouldNotLeak: 'DO_NOT_EXPOSURE_TOKEN',
      } as unknown as PersistedMachineHold,
    }
    const spy = vi.spyOn(h.leases, 'getByTicket').mockReturnValueOnce(dirtyInMemoryLease)
    const res1 = await h.executeTool('ops_get_run_state', {})
    spy.mockRestore()
    expect(res1.isError).toBe(false)
    const out1 = JSON.parse(res1.content[0]!.text!) as { local_lease: Record<string, unknown> }
    expect(out1.local_lease.hold_revision).toBe(0)
    expect(out1.local_lease.current_hold).toEqual({
      holdId: 'hold_zero_1',
      holdRevision: 0,
      requestId: null,
      machineKey: 'demo_A',
      machine: 'demo_A',
      machineLabel: null,
      appId: null,
      permissions: [],
      status: 'active',
      activationState: null,
      machineInstanceRevision: null,
      machineCatalogRevision: null,
    })
    expect(res1.content[0]!.text!).not.toContain('DO_NOT_EXPOSURE_TOKEN')
    expect(res1.content[0]!.text!).not.toContain('opsworker_secret_never_leak_token_999')

    // Now test active hold with populated fields & non-zero revision
    const instKey = leaseKeyOf(h.leases.getByTicket(h.ticketId)!)
    h.leases.updateMachineHoldByKey(instKey, {
      holdId: 'hold_active_3',
      holdRevision: 3,
      requestId: 'req_99',
      machineKey: 'demo_B',
      machine: 'demo_B',
      machineLabel: '卷绕测试007',
      appId: 'pyccd',
      permissions: ['READ'],
      status: 'active',
      activationState: 'active',
      machineInstanceRevision: 'mir_3',
      machineCatalogRevision: 'mcr_3',
    }, 3)

    const res2 = await h.executeTool('ops_get_run_state', {})
    expect(res2.isError).toBe(false)
    const out2 = JSON.parse(res2.content[0]!.text!) as { local_lease: Record<string, unknown> }
    expect(out2.local_lease.hold_revision).toBe(3)
    expect(out2.local_lease.current_hold).toEqual({
      holdId: 'hold_active_3',
      holdRevision: 3,
      requestId: 'req_99',
      machineKey: 'demo_B',
      machine: 'demo_B',
      machineLabel: '卷绕测试007',
      appId: 'pyccd',
      permissions: ['READ'],
      status: 'active',
      activationState: 'active',
      machineInstanceRevision: 'mir_3',
      machineCatalogRevision: 'mcr_3',
    })
  })

  it('3. 撤权后 (after machine hold revoked & after worker lease revoked): returns clean null hold or structured error without lossless JSON crash or token leak', async () => {
    const h = await createRealToolRuntimeHarness(
      (_req, url, res) => {
        if (url.pathname.includes('/v3/agent/runs/')) {
          return sendJson(res, 200, { ok: true, env_scope: 'demo', run: { run_id: 'run-syn-rt-1', status: 'running' } })
        }
        return sendJson(res, 404, { detail: 'not_found' })
      },
      {
        dispatchRow: {
          protocol_version: 'v1.1',
          lease_revision: 2,
          binding_revision: 1,
          run_revision: 1,
          template_revision: 1,
          instance_id: 'ins_revoke_rt_1',
          center_bind_status: 'bound',
        },
      },
    )

    const instKey = leaseKeyOf(h.leases.getByTicket(h.ticketId)!)
    // First grant hold rev 3, then revoke hold to rev 4 (null hold)
    h.leases.updateMachineHoldByKey(instKey, {
      holdId: 'hold_rev_3',
      holdRevision: 3,
      machineKey: 'demo_A',
      machine: 'demo_A',
      permissions: ['READ'],
      status: 'active',
    }, 3)
    h.leases.updateMachineHoldByKey(instKey, null, 4)

    const afterHoldRevoke = await h.executeTool('ops_get_run_state', {})
    expect(afterHoldRevoke.isError).toBe(false)
    const parsed = JSON.parse(afterHoldRevoke.content[0]!.text!) as { local_lease: Record<string, unknown> }
    expect(parsed.local_lease.current_hold).toBeNull()
    expect(parsed.local_lease.hold_revision).toBe(4)
    expect(parsed.local_lease.binding_status).toBe('bound')
    expect(afterHoldRevoke.content[0]!.text!).not.toContain('opsworker_secret_never_leak_token_999')

    // Now revoke the Worker lease itself (token cleared + status revoked)
    h.leases.updateControlStateByKey(instKey, { status: 'revoked', removedFromOrder: true, workerToken: '' })
    const afterLeaseRevoke = await h.executeTool('ops_get_run_state', {})
    expect(afterLeaseRevoke.isError).toBe(true)
    expect(afterLeaseRevoke.content[0]!.text!).toContain('lease_not_found')
    expect(afterLeaseRevoke.content[0]!.text!).not.toContain('value is not lossless JSON')
    expect(afterLeaseRevoke.content[0]!.text!).not.toContain('opsworker_secret_never_leak_token_999')
  })

  it('4. 远端明确失败 (explicit remote failure): preserves ok=false payload and surfaces HTTP 503 error cleanly without masking or mutating local lease', async () => {
    let remoteMode: 'json_false' | 'http_503' = 'json_false'
    const h = await createRealToolRuntimeHarness(
      (_req, url, res) => {
        if (url.pathname.includes('/v3/agent/runs/')) {
          if (remoteMode === 'json_false') {
            return sendJson(res, 200, {
              ok: false,
              env_scope: 'demo',
              error: 'run_state_unavailable',
              run: null,
              retry_count: 0,
              pending_commands: [],
            })
          }
          return sendJson(res, 503, {
            detail: { code: 'center_unreachable', message: 'remote run state unavailable' },
          })
        }
        return sendJson(res, 404, { detail: 'not_found' })
      },
      {
        dispatchRow: {
          protocol_version: 'v1.1',
          center_bind_status: 'pending_bind',
        },
      },
    )

    // 4a. Remote returns HTTP 200 with explicit `ok: false` -> lossless JSON preserved (false, 0, [])
    const resFalse = await h.executeTool('ops_get_run_state', {})
    expect(resFalse.isError).toBe(false)
    const parsedFalse = JSON.parse(resFalse.content[0]!.text!) as { local_lease: Record<string, unknown>; remote: Record<string, unknown> }
    expect(parsedFalse.remote).toEqual({
      ok: false,
      env_scope: 'demo',
      error: 'run_state_unavailable',
      run: null,
      retry_count: 0,
      pending_commands: [],
    })
    expect(parsedFalse.local_lease.binding_status).toBe('pending_binding')
    expect(parsedFalse.local_lease.center_bind_status).toBe('pending_bind')
    expect(parsedFalse.local_lease.template_revision).toBeNull()
    expect(resFalse.content[0]!.text!).not.toContain('opsworker_secret_never_leak_token_999')

    // 4b. Remote returns HTTP 503 -> ToolRuntime surfaces explicit isError=true, does NOT mutate lease, does NOT leak token
    remoteMode = 'http_503'
    const res503 = await h.executeTool('ops_get_run_state', {})
    expect(res503.isError).toBe(true)
    expect(res503.content[0]!.text!).toContain('center_unreachable')
    expect(res503.content[0]!.text!).not.toContain('value is not lossless JSON')
    expect(res503.content[0]!.text!).not.toContain('opsworker_secret_never_leak_token_999')
    // Local lease state must remain untouched
    const persisted = h.leases.getByTicket(h.ticketId)!
    expect(persisted.bindingStatus).toBe('pending_binding')
    expect(persisted.status).toBe('active')
  })

  it('5. ops_get_work_order preserves exact key sets (including dispatched_workers binding metadata) from OpsApiClient parse to model-facing rendered JSON without truncation', async () => {
    const serverPayload = {
      ok: true,
      env_scope: 'demo',
      work_order: { work_order_id: 'WO-SYN-RT-001', status: 'in_progress' },
      messages: [],
      dispatched_workers: [
        {
          lease_id: 'wl-syn-rt-1',
          run_id: 'run-syn-rt-1',
          worker_actor_id: 'worker:WO-SYN-RT-001:W1',
          worker_suffix: 'W1',
          worker_role: 'worker',
          status: 'active',
          protocol_version: 'v1.1',
          center_bind_status: 'pending_bind',
          instance_id: null,
          lease_revision: 1,
          run_revision: 1,
          binding_revision: 0,
          bind_error_code: null,
          admin_override_stop: false,
        },
      ],
    }

    const h = await createRealToolRuntimeHarness(
      (_req, url, res) => {
        if (url.pathname.endsWith('/v3/work-orders/WO-SYN-RT-001')) {
          return sendJson(res, 200, serverPayload)
        }
        return sendJson(res, 404, { detail: 'not_found' })
      },
      {
        dispatchRow: {
          protocol_version: 'v1.1',
          center_bind_status: 'pending_bind',
        },
      },
    )

    const instKey = leaseKeyOf(h.leases.getByTicket(h.ticketId)!)
    const clientParsed = await h.leases.clientForInstance(instKey).getWorkOrder('WO-SYN-RT-001', 0)
    const toolResult = await h.executeTool('ops_get_work_order', { after_seq: 0, include_worker_context: false })
    expect(toolResult.isError).toBe(false)
    const renderedText = toolResult.content[0]!.text!
    const modelReceived = JSON.parse(renderedText) as Record<string, unknown>

    // Exact top-level and dispatched_workers[0] key-set equality (zero keys dropped or renamed, zero truncation)
    expect(Object.keys(modelReceived).sort()).toEqual(Object.keys(clientParsed).sort())
    const parsedWorker = (clientParsed.dispatched_workers as Array<Record<string, unknown>>)[0]!
    const modelWorker = (modelReceived.dispatched_workers as Array<Record<string, unknown>>)[0]!
    expect(Object.keys(modelWorker).sort()).toEqual(Object.keys(parsedWorker).sort())
    expect(modelWorker).toEqual(parsedWorker)
    expect(modelWorker.binding_revision).toBe(0)
    expect(modelWorker.admin_override_stop).toBe(false)
    expect(modelWorker.instance_id).toBeNull()
    expect(modelWorker.bind_error_code).toBeNull()
  })
})
