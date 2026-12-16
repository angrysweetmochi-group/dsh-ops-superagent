/**
 * Acceptance Criterion 03 strict mention, pause/resume, and stop non-resurrection suite:
 *
 * Verifies:
 * 1. Paused Worker (`status = 'paused'`) is NEVER woken by 1st, 2nd, 3rd, or Nth `@` mention (old 3rd-`@` pause bypass removed!).
 *    Only an explicit `work.resumed` from Agent Center T restores active standby eligibility.
 * 2. Duplicate `@` mentions (same seq/event_id via SSE + polling) NEVER execute twice.
 * 3. Stuck/un-tasked v1.1 Worker NEVER bypasses Center task gate (`task_ref`) on repeated `@`s; un-tasked writes stay blocked.
 * 4. Hard safety boundaries NEVER wake or resurrect on any `@` or old message:
 *    - offline/revoked token (`workerToken = ''`), `stopped`, `adminOverrideStopped`, `removedFromOrder`, `kb_summary`.
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { Store } from '../src/app/store.ts'
import { opsWorkerTools } from '../src/app/tools/ops-worker.ts'
import { Engine, type Policy, type SourceScope } from '../src/core/index.ts'
import { ticketExecution } from '../src/executor/dsh.ts'
import { KV, type PersistedWorkerLease } from '../src/kv.ts'
import { OpsApiClient } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager, leaseKeyOf } from '../src/ops/leases.ts'
import { WorkerMcpSessionManager } from '../src/ops/worker-mcp.ts'
import { OpsWorkOrderController, type OpsSourceConfig } from '../src/sources/ops.ts'

function sendJson(res: ServerResponse, status: number, body: unknown): void {
  const payload = JSON.stringify(body)
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(payload),
  })
  res.end(payload)
}

const cleanups: Array<() => Promise<void>> = []

afterEach(async () => {
  while (cleanups.length) {
    await cleanups.pop()!().catch(() => {})
  }
})

async function createStrictMentionHarness(
  routeHandler: (ctx: {
    req: IncomingMessage
    res: ServerResponse
    url: URL
    method: string
    body: Record<string, unknown>
  }) => void | Promise<void>,
) {
  const dir = mkdtempSync(join(tmpdir(), 'dsh-strict-mention-'))
  const store = new Store(join(dir, 'state.sqlite'))
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = []
    for await (const ch of req) chunks.push(ch as Buffer)
    const raw = Buffer.concat(chunks)
    let body: Record<string, unknown> = {}
    if (raw.length > 0 && String(req.headers['content-type'] ?? '').includes('application/json')) {
      try { body = JSON.parse(raw.toString('utf8')) as Record<string, unknown> } catch { body = {} }
    }
    const url = new URL(req.url ?? '/', 'http://127.0.0.1')
    await routeHandler({ req, res, url, method: req.method ?? 'GET', body })
  })
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()))
  const port = (server.address() as { port: number }).port
  const baseUrl = `http://127.0.0.1:${port}/personal-assistant/center/v1`

  const masterClient = new OpsApiClient({
    baseUrl,
    token: 't_ctrl_master_strict',
    envScope: 'demo',
    analysisHost: 'DSH-STRICT-TEST',
    timeoutMs: 5_000,
  })
  const leases = new WorkerLeaseManager(store, () => masterClient)
  const workerMcp = new WorkerMcpSessionManager(store, leases)
  const archiver = new ContextArchiver(
    { agents: { get: () => undefined }, sessionController: { inspect: async () => ({ events: [] }) } } as never,
    leases,
  )

  const strictPolicy: Policy = {
    version: 'v1',
    paused: false,
    evalTimeoutMs: 60_000,
    gate: () => ({ admissible: false, reason: 'not_allowed' }),
    revalidate: () => false,
    admitsInferred: () => false,
  }
  const scope: SourceScope = { scope: () => ({ listened: true, observed: true }) }
  const started: string[] = []
  const delivered: string[] = []
  let turnRunning = false
  const engine = new Engine({
    repo: store,
    scope,
    policy: () => strictPolicy,
    assessor: { request: () => {}, release: () => {} },
    executor: {
      start: t => { started.push(t.id) },
      deliver: t => { delivered.push(t.id) },
      stop: () => {},
    },
    prepareTicket: (ticket, outcome) => ({ ...ticket, execution: ticketExecution(ticket, outcome, store.settings(), dir) }),
    outbox: { send: () => ({ id: 'm', status: 'queued', reused: false }), withdraw: () => {}, status: () => undefined },
  })
  const cfg: OpsSourceConfig = {
    baseUrl,
    botToken: 't_ctrl_master_strict',
    envScope: 'demo',
    analysisHost: 'DSH-STRICT-TEST',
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
    isTurnRunning: () => turnRunning,
    haltWorkerTurn: async () => {},
    killResidualJobs: async () => {},
  })

  const mkTicket = (woId: string) => engine.dispatchDirect({
    id: `trig-init-${woId}`,
    source: 'ops',
    threads: [{ source: 'ops', id: woId }],
    actor: { source: 'ops', id: 'ops-platform' },
    human: true,
    addressed: 'direct',
    at: new Date().toISOString(),
    text: 'standby init',
    channel: { source: 'ops', thread: `ops:${woId}`, address: { workOrderId: woId } },
    meta: { workOrderId: woId },
  }, { title: woId, scope: woId, worktreeName: woId, exactDirectory: true, standby: true })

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

  cleanups.push(async () => {
    store.close()
    await new Promise<void>(resolve => server.close(() => resolve()))
    rmSync(dir, { recursive: true, force: true })
  })

  return {
    dir,
    store,
    leases,
    workerMcp,
    engine,
    controller,
    started,
    delivered,
    setTurnRunning: (v: boolean) => { turnRunning = v },
    mkTicket,
    makeTools,
  }
}

function makeBaseLease(woId: string, ticketId: string, overrides: Partial<PersistedWorkerLease> = {}): PersistedWorkerLease {
  const actorId = `worker:${woId}:W1`
  const leaseId = `wl-${woId}`
  const instId = overrides.instanceId
  const bindingStatus = overrides.bindingStatus ?? (instId ? 'bound' : 'legacy')
  const instanceKey = overrides.instanceKey ?? (
    instId
      ? `demo|${woId}|${actorId}|${instId}`
      : `demo|${woId}|${actorId}|${bindingStatus === 'legacy' ? `legacy:${leaseId}` : `pending:${leaseId}`}`
  )
  return {
    instanceKey,
    envScope: 'demo',
    woId,
    ticketId,
    leaseId,
    workerActorId: actorId,
    workerSuffix: 'W1',
    workerDisplayName: 'DSH SuperAgent (主控智能体) #W1',
    runId: `run-${woId}-r1`,
    workerToken: `t_wrk_tok_${woId}`,
    workerRole: 'worker',
    divisionVersion: 1,
    protocolMode: instId ? 'v1.1' : 'legacy',
    ...(instId ? { instanceId: instId, centerBindStatus: 'bound' as const } : {}),
    bindingStatus,
    tAdopted: true,
    activeHold: null,
    activeTaskState: 'idle',
    status: 'active',
    adminOverrideStopped: false,
    removedFromOrder: false,
    expiresAt: '2026-12-17T00:00:00Z',
    updatedAt: '2026-12-16T00:00:00Z',
    ...overrides,
  }
}

describe('Criterion 03: Strict @-mention dedup, pause/resume compliance & stop non-resurrection (no 3rd-@ bypass)', () => {
  it('1. paused worker stays paused across 3+ consecutive @ mentions and ONLY resumes on explicit T work.resumed', async () => {
    let pollMessages: Array<Record<string, unknown>> = []
    const h = await createStrictMentionHarness(({ url, res }) => {
      if (url.pathname.endsWith('/org/control-state')) {
        return sendJson(res, 200, {
          ok: true,
          env_scope: 'demo',
          controller_id: 'bot:resolver',
          hub_instance_id: 'agent-center:demo',
          runs: [],
          pending_commands: [],
          pending_worker_tasks: [],
          pending_worker_tasks_has_more: false,
          worker_holds: [],
        })
      }
      if (url.pathname.endsWith('/org/work-orders/WO-STRICT-PAUSE')) {
        return sendJson(res, 200, {
          ok: true,
          work_order: { work_order_id: 'WO-STRICT-PAUSE', status: 'in_progress', messages: pollMessages },
          messages: pollMessages,
        })
      }
      return sendJson(res, 200, { ok: true, env_scope: 'demo' })
    })

    const tk = h.mkTicket('WO-STRICT-PAUSE')
    const lease = makeBaseLease('WO-STRICT-PAUSE', tk.id, { status: 'paused' })
    const instKey = leaseKeyOf(lease)
    h.leases.save(lease)
    h.store.set(KV.ops.lastSeqByInstance(instKey), 19)

    // 1st, 2nd, 3rd, and 4th `@` on paused worker -> ZERO wakes, stays strictly `paused`!
    pollMessages = [
      { seq: 20, sender_id: 'user:eng', sender_type: 'engineer', sender_name: '程庆宇', text: '@DSH SuperAgent #W1 1', mentions: [{ kind: 'worker', id: lease.workerActorId }] },
      { seq: 21, sender_id: 'user:eng', sender_type: 'engineer', sender_name: '程庆宇', text: '@DSH SuperAgent #W1 2', mentions: [{ kind: 'worker', id: lease.workerActorId }] },
      { seq: 22, sender_id: 'user:eng', sender_type: 'engineer', sender_name: '程庆宇', text: '@DSH SuperAgent #W1 3', mentions: [{ kind: 'worker', id: lease.workerActorId }] },
      { seq: 23, sender_id: 'user:eng', sender_type: 'engineer', sender_name: '程庆宇', text: '@DSH SuperAgent #W1 4', mentions: [{ kind: 'worker', id: lease.workerActorId }] },
    ]
    await h.controller.syncOnce()
    for (const seq of [20, 21, 22, 23]) {
      await h.controller.handleControlEvent({
        seqId: seq,
        event: 'agent.mentioned',
        hubInstanceId: 'agent-center:demo',
        envScope: 'demo',
        runId: lease.runId,
        workOrderId: 'WO-STRICT-PAUSE',
        commandId: '',
        action: 'mentioned',
        actorId: lease.workerActorId,
        data: { seq, sender_id: 'user:eng', sender_type: 'engineer', sender_name: '程庆宇', text: `@DSH SuperAgent #W1 ${seq}` },
      })
    }
    expect(h.started).toHaveLength(0)
    expect(h.delivered).toHaveLength(0)
    expect(h.leases.getByInstanceKey(instKey)?.status).toBe('paused')

    // Explicit T `work.resumed` restores `active` standby without spurious model wake
    await h.controller.handleControlEvent({
      seqId: 24,
      event: 'work.resumed',
      hubInstanceId: 'agent-center:demo',
      envScope: 'demo',
      runId: lease.runId,
      workOrderId: 'WO-STRICT-PAUSE',
      commandId: '',
      action: 'resume',
      actorId: lease.workerActorId,
      divisionVersion: 2,
      data: { division_version: 2 },
    })
    expect(h.leases.getByInstanceKey(instKey)?.status).toBe('active')
    expect(h.started).toHaveLength(0)
  })

  it('2. v1.1 bound worker never bypasses Center task gate on repeated un-tasked @ mentions and keeps strict tool guards', async () => {
    const h = await createStrictMentionHarness(({ url, res }) => {
      if (url.pathname.endsWith('/org/control-state')) {
        return sendJson(res, 200, {
          ok: true,
          env_scope: 'demo',
          controller_id: 'bot:resolver',
          hub_instance_id: 'agent-center:demo',
          runs: [],
          pending_commands: [],
          pending_worker_tasks: [],
          pending_worker_tasks_has_more: false,
          worker_holds: [],
        })
      }
      return sendJson(res, 200, { ok: true, env_scope: 'demo', work_order: { work_order_id: 'WO-STRICT-V11', messages: [] }, messages: [] })
    })

    const tk = h.mkTicket('WO-STRICT-V11')
    const lease = makeBaseLease('WO-STRICT-V11', tk.id, {
      protocolMode: 'v1.1',
      instanceId: 'ins_strict_v11',
      centerBindStatus: 'bound',
      bindingStatus: 'bound',
    })
    h.leases.save(lease)

    for (const seq of [10, 11, 12, 13]) {
      await h.controller.handleControlEvent({
        seqId: 100 + seq,
        event: 'agent.mentioned',
        hubInstanceId: 'agent-center:demo',
        envScope: 'demo',
        runId: lease.runId,
        workOrderId: 'WO-STRICT-V11',
        commandId: '',
        action: 'mentioned',
        actorId: lease.workerActorId,
        instanceId: 'ins_strict_v11',
        data: { seq, sender_id: 'user:eng', sender_type: 'engineer', sender_name: '程庆宇', text: `@DSH SuperAgent #W1 un-tasked ${seq}` },
      })
    }
    expect(h.started).toHaveLength(0)
    const tools = h.makeTools(tk.id)
    await expect(
      tools.get('ops_post_message')!.execute({ text: '无任务不应绕过' }, new AbortController().signal),
    ).rejects.toThrow(/no_active_task/)
  })

  it('3. duplicate @ mentions (SSE + polling on same seq) execute at most once', async () => {
    const pollMessages = [
      { seq: 30, sender_id: 'user:eng', sender_type: 'engineer', sender_name: '程庆宇', text: '@DSH SuperAgent #W1 查一下', mentions: [{ kind: 'worker', id: 'worker:WO-STRICT-DEDUP:W1' }] },
    ]
    const h = await createStrictMentionHarness(({ url, res }) => {
      if (url.pathname.endsWith('/org/control-state')) {
        return sendJson(res, 200, { ok: true, env_scope: 'demo', runs: [], pending_commands: [], pending_worker_tasks: [], worker_holds: [] })
      }
      if (url.pathname.endsWith('/org/work-orders/WO-STRICT-DEDUP')) {
        return sendJson(res, 200, { ok: true, work_order: { work_order_id: 'WO-STRICT-DEDUP', status: 'in_progress', messages: pollMessages }, messages: pollMessages })
      }
      return sendJson(res, 200, { ok: true, env_scope: 'demo' })
    })

    const tk = h.mkTicket('WO-STRICT-DEDUP')
    const lease = makeBaseLease('WO-STRICT-DEDUP', tk.id)
    const instKey = leaseKeyOf(lease)
    h.leases.save(lease)
    h.store.set(KV.ops.lastSeqByInstance(instKey), 29)

    await h.controller.handleControlEvent({
      seqId: 30,
      event: 'agent.mentioned',
      hubInstanceId: 'agent-center:demo',
      envScope: 'demo',
      runId: lease.runId,
      workOrderId: 'WO-STRICT-DEDUP',
      commandId: '',
      action: 'mentioned',
      actorId: lease.workerActorId,
      data: { seq: 30, sender_id: 'user:eng', sender_type: 'engineer', sender_name: '程庆宇', text: '@DSH SuperAgent #W1 查一下' },
    })
    // Same seq arriving again via SSE and polling MUST NOT trigger a second wake!
    await h.controller.handleControlEvent({
      seqId: 31,
      event: 'agent.mentioned',
      hubInstanceId: 'agent-center:demo',
      envScope: 'demo',
      runId: lease.runId,
      workOrderId: 'WO-STRICT-DEDUP',
      commandId: '',
      action: 'mentioned',
      actorId: lease.workerActorId,
      data: { seq: 30, sender_id: 'user:eng', sender_type: 'engineer', sender_name: '程庆宇', text: '@DSH SuperAgent #W1 查一下' },
    })
    const syncRes = await h.controller.syncOnce()
    expect(syncRes.messages).toBe(0)
    expect(h.started).toEqual([tk.id])
    expect(h.delivered).toHaveLength(0)
  })

  it('4. stopped, revoked, offline, admin-stopped, removed, and kb_summary workers NEVER wake on any @ mention', async () => {
    const h = await createStrictMentionHarness(({ res }) => sendJson(res, 200, { ok: true, env_scope: 'demo', runs: [], pending_commands: [], pending_worker_tasks: [], worker_holds: [] }))

    const cases: Array<{ woId: string; overrides: Partial<PersistedWorkerLease> }> = [
      { woId: 'WO-GUARD-OFFLINE', overrides: { workerToken: '' } },
      { woId: 'WO-GUARD-STOPPED', overrides: { status: 'stopped' } },
      { woId: 'WO-GUARD-REVOKED', overrides: { status: 'revoked' } },
      { woId: 'WO-GUARD-ADMIN', overrides: { adminOverrideStopped: true } },
      { woId: 'WO-GUARD-REMOVED', overrides: { removedFromOrder: true } },
      { woId: 'WO-GUARD-KB', overrides: { workerRole: 'kb_summary' } },
    ]

    for (const c of cases) {
      const tk = h.mkTicket(c.woId)
      const lease = makeBaseLease(c.woId, tk.id, c.overrides)
      h.leases.save(lease)
      for (const seq of [40, 41, 42, 43]) {
        await h.controller.handleControlEvent({
          seqId: seq,
          event: 'agent.mentioned',
          hubInstanceId: 'agent-center:demo',
          envScope: 'demo',
          runId: lease.runId,
          workOrderId: c.woId,
          commandId: '',
          action: 'mentioned',
          actorId: lease.workerActorId,
          data: { seq, sender_id: 'user:eng', sender_type: 'engineer', sender_name: '程庆宇', text: `@DSH SuperAgent #W1 ping ${seq}` },
        })
      }
    }
    expect(h.started).toHaveLength(0)
    expect(h.delivered).toHaveLength(0)
  })
})
