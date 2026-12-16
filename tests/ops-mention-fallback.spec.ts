/**
 * Minimal 3rd-`@` fallback wake & strategy-reset regression suite:
 *
 * Verifies:
 * 1. Stuck v1.1 Worker (missing task_ref + stale taskInbox / processedEvents / pendingApproval):
 *    - 1st & 2nd `@` stay silent under normal rules (SSE + polling deduplicate the same seq).
 *    - 3rd consecutive unanswered `@` bypasses stuck rules, clears old `@` state, wakes Worker directly,
 *      grants ONE-SHOT plain-text `ops_post_message` reply, immediately consumes the grant on reply,
 *      and restores strict normal rules (2nd un-tasked post blocked; machine tools remain blocked).
 * 2. Human-paused Worker (`status = 'paused'`):
 *    - 1st & 2nd `@` do NOT wake (normal pause behavior preserved).
 *    - 3rd consecutive unanswered `@` resumes `paused -> active`, clears old `@` state, wakes Worker,
 *      and subsequent 1st normal `@` wakes immediately under healthy `@` strategy.
 * 3. Worker reply between `@`s resets the strike counter to 0 (no premature fallback).
 * 4. Hard safety boundaries NEVER bypassed even after 3+ `@`s:
 *    - offline/revoked token (`workerToken = ''`), `stopped`, `adminOverrideStopped`, `removedFromOrder`, `kb_summary`.
 * 5. Stale-revision SSE `@` events count strikes and wake on 3rd; `handleWorkerIdle` clears any unused one-shot reply grant.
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

async function createFallbackHarness(
  routeHandler: (ctx: {
    req: IncomingMessage
    res: ServerResponse
    url: URL
    method: string
    body: Record<string, unknown>
  }) => void | Promise<void>,
) {
  const dir = mkdtempSync(join(tmpdir(), 'dsh-mention-fb-'))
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
  const baseUrl = `http://127.0.0.1:${port}/machine-hub/v2`

  const masterClient = new OpsApiClient({
    baseUrl,
    token: 'opsbot_master_fb',
    envScope: 'demo',
    analysisHost: 'DSH-FB-TEST',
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
    botToken: 'opsbot_master_fb',
    envScope: 'demo',
    analysisHost: 'DSH-FB-TEST',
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
    workerToken: `opsworker_tok_${woId}`,
    workerRole: 'worker',
    divisionVersion: 1,
    protocolMode: instId ? 'v1.1' : 'legacy',
    ...(instId ? { instanceId: instId, centerBindStatus: 'bound' as const } : {}),
    bindingStatus,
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

describe('Minimal 3rd-@-mention fallback wake & healthy strategy reset', () => {
  it('1. 3rd consecutive unanswered @ on stuck v1.1 worker clears old @ state, wakes directly, grants one-shot text reply, and restores healthy strict rules', async () => {
    const postedTexts: string[] = []
    let pollMessages: Array<Record<string, unknown>> = []

    const h = await createFallbackHarness(({ method, url, body, res }) => {
      if (url.pathname.endsWith('/v3/agent/control-state')) {
        return sendJson(res, 200, {
          ok: true,
          env_scope: 'demo',
          controller_id: 'bot:resolver',
          hub_instance_id: 'hub_fb_1',
          pending_commands: [],
          pending_worker_tasks: [],
          pending_worker_tasks_has_more: false,
          worker_holds: [],
        })
      }
      if (url.pathname.endsWith('/v3/work-orders/WO-FB-V11')) {
        return sendJson(res, 200, {
          ok: true,
          work_order: { work_order_id: 'WO-FB-V11', status: 'in_progress', messages: pollMessages },
          messages: pollMessages,
        })
      }
      if (method === 'POST' && url.pathname.endsWith('/messages')) {
        postedTexts.push(String(body.text ?? ''))
        return sendJson(res, 200, { ok: true, msg_id: `msg_fb_${postedTexts.length}` })
      }
      return sendJson(res, 200, { ok: true, env_scope: 'demo' })
    })

    const tk = h.mkTicket('WO-FB-V11')
    const lease = makeBaseLease('WO-FB-V11', tk.id, {
      protocolMode: 'v1.1',
      instanceId: 'ins_fb_v11',
      centerBindStatus: 'bound',
      bindingStatus: 'bound',
      activeTaskState: 'waiting_approval',
      pendingApprovalRequestId: 'req_stuck_99',
      pendingApprovalTaskRef: 'task_stuck_99',
    })
    const instKey = leaseKeyOf(lease)
    h.leases.save(lease)
    h.store.set(KV.ops.lastSeqByInstance(instKey), 9)
    // Seed stuck old `@` strategy state: processed events, stuck inbox item, early task
    h.store.set(KV.ops.processedEventsByInstance(instKey), ['evt_old_1', 'evt_old_2'])
    h.store.set(KV.ops.taskInboxByInstance(instKey), [{
      eventId: 'evt_stuck_1',
      taskRef: 'task_stuck_99',
      taskRevision: 1,
      triggerReason: 'direct_mention',
      actorId: lease.workerActorId,
      instanceId: 'ins_fb_v11',
      runId: lease.runId,
      workOrderId: 'WO-FB-V11',
      enqueuedAt: '2026-12-16T00:00:00Z',
      state: 'pending_verification',
    }])
    h.store.set(KV.ops.earlyTasksByWo('demo|WO-FB-V11'), [{
      eventId: 'evt_early_stuck',
      envScope: 'demo',
      workOrderId: 'WO-FB-V11',
      actorId: lease.workerActorId,
      instanceId: 'ins_fb_v11',
      runId: lease.runId,
      taskRef: 'task_early_99',
      taskRevision: 1,
      triggerReason: 'direct_mention',
      receivedAt: '2026-12-16T00:00:00Z',
    }])

    // Strike 1 via SSE `agent.mentioned` (missing task_ref -> ignored by normal v1.1 rule)
    await h.controller.handleControlEvent({
      seqId: 100,
      event: 'agent.mentioned',
      hubInstanceId: 'hub_fb_1',
      envScope: 'demo',
      runId: lease.runId,
      workOrderId: 'WO-FB-V11',
      commandId: '',
      action: 'mentioned',
      actorId: lease.workerActorId,
      instanceId: 'ins_fb_v11',
      data: { seq: 10, sender_id: 'user:eng', sender_type: 'engineer', sender_name: '程庆宇', text: '@DSH SuperAgent #W1 第一次@' },
    })
    expect(h.started).toHaveLength(0)
    expect(h.leases.getMentionFallbackState(instKey).unansweredKeys).toEqual(['seq:10'])

    // Strike 2 via 16s polling (`seq:11`, no task_ref)
    pollMessages = [{
      seq: 11,
      sender_id: 'user:eng',
      sender_type: 'engineer',
      sender_name: '程庆宇',
      text: '@DSH SuperAgent #W1 第二次@',
      mentions: [{ kind: 'worker', id: lease.workerActorId, display_name: lease.workerDisplayName }],
    }]
    await h.controller.syncOnce()
    expect(h.started).toHaveLength(0)
    expect(h.leases.getMentionFallbackState(instKey).unansweredKeys).toEqual(['seq:10', 'seq:11'])

    // Duplicate `seq:11` arriving via SSE MUST NOT double-count as strike 3!
    await h.controller.handleControlEvent({
      seqId: 101,
      event: 'agent.mentioned',
      hubInstanceId: 'hub_fb_1',
      envScope: 'demo',
      runId: lease.runId,
      workOrderId: 'WO-FB-V11',
      commandId: '',
      action: 'mentioned',
      actorId: lease.workerActorId,
      instanceId: 'ins_fb_v11',
      data: { seq: 11, sender_id: 'user:eng', sender_type: 'engineer', sender_name: '程庆宇', text: '@DSH SuperAgent #W1 第二次@' },
    })
    expect(h.started).toHaveLength(0)
    expect(h.leases.getMentionFallbackState(instKey).unansweredKeys).toEqual(['seq:10', 'seq:11'])

    // Strike 3 via SSE (`seq:12`) -> triggers minimal fallback wake & wipes old `@` strategy state!
    await h.controller.handleControlEvent({
      seqId: 102,
      event: 'agent.mentioned',
      hubInstanceId: 'hub_fb_1',
      envScope: 'demo',
      runId: lease.runId,
      workOrderId: 'WO-FB-V11',
      commandId: '',
      action: 'mentioned',
      actorId: lease.workerActorId,
      instanceId: 'ins_fb_v11',
      data: { seq: 12, sender_id: 'user:eng', sender_type: 'engineer', sender_name: '程庆宇', text: '@DSH SuperAgent #W1 第三次兜底拉起' },
    })
    expect(h.started).toEqual([tk.id])
    // Old `@` strategy state cleanly wiped
    expect(h.store.get(KV.ops.processedEventsByInstance(instKey))).toBeUndefined()
    expect(h.store.get(KV.ops.taskInboxByInstance(instKey))).toBeUndefined()
    expect(h.store.get(KV.ops.earlyTasksByWo('demo|WO-FB-V11'))).toBeUndefined()
    const freshLease = h.leases.getByInstanceKey(instKey)!
    expect(freshLease.activeTaskState).toBe('idle')
    expect(freshLease.pendingApprovalRequestId).toBeUndefined()
    expect(h.leases.getMentionFallbackState(instKey).unansweredKeys).toEqual([])
    expect(h.leases.getMentionFallbackState(instKey).lastFallbackSeq).toBe(12)
    expect(h.leases.hasFallbackReplyGrant(instKey)).toBe(true)

    // One-shot plain-text reply succeeds even without activeTaskRef, then immediately consumes the grant!
    const tools = h.makeTools(tk.id)
    await tools.get('ops_post_message')!.execute({ text: '兜底拉起成功，已恢复健康状态' }, new AbortController().signal)
    expect(postedTexts).toEqual(['兜底拉起成功，已恢复健康状态'])
    expect(h.leases.hasFallbackReplyGrant(instKey)).toBe(false)

    // Subsequent call without activeTaskRef is back under strict healthy v1.1 single-path gate!
    await expect(
      tools.get('ops_post_message')!.execute({ text: '第二次不应绕过' }, new AbortController().signal),
    ).rejects.toThrow(/no_active_task/)
    // Machine tools remain strictly guarded (never unlocked by fallback)
    await expect(
      tools.get('ops_list_order_machines')!.execute({}, new AbortController().signal),
    ).rejects.toThrow()
  })

  it('2. human-paused worker stays paused on 1st & 2nd @, wakes & resumes to active on 3rd @, and responds on 1st normal @ thereafter', async () => {
    let pollMessages: Array<Record<string, unknown>> = []
    const h = await createFallbackHarness(({ url, res }) => {
      if (url.pathname.endsWith('/v3/agent/control-state')) {
        return sendJson(res, 200, {
          ok: true,
          env_scope: 'demo',
          controller_id: 'bot:resolver',
          hub_instance_id: 'hub_fb_pause',
          pending_commands: [],
          pending_worker_tasks: [],
          pending_worker_tasks_has_more: false,
          worker_holds: [],
        })
      }
      if (url.pathname.endsWith('/v3/work-orders/WO-FB-PAUSE')) {
        return sendJson(res, 200, {
          ok: true,
          work_order: { work_order_id: 'WO-FB-PAUSE', status: 'in_progress', messages: pollMessages },
          messages: pollMessages,
        })
      }
      return sendJson(res, 200, { ok: true, env_scope: 'demo' })
    })

    const tk = h.mkTicket('WO-FB-PAUSE')
    const lease = makeBaseLease('WO-FB-PAUSE', tk.id, { status: 'paused' })
    const instKey = leaseKeyOf(lease)
    h.leases.save(lease)
    h.store.set(KV.ops.lastSeqByInstance(instKey), 19)

    // 1st & 2nd `@` on paused worker -> 0 wakes, stays paused
    pollMessages = [
      { seq: 20, sender_id: 'user:eng', sender_type: 'engineer', sender_name: '程庆宇', text: '@DSH SuperAgent #W1 还在吗1', mentions: [{ kind: 'worker', id: lease.workerActorId }] },
      { seq: 21, sender_id: 'user:eng', sender_type: 'engineer', sender_name: '程庆宇', text: '@DSH SuperAgent #W1 还在吗2', mentions: [{ kind: 'worker', id: lease.workerActorId }] },
    ]
    await h.controller.syncOnce()
    expect(h.started).toHaveLength(0)
    expect(h.leases.getByInstanceKey(instKey)?.status).toBe('paused')
    expect(h.leases.getMentionFallbackState(instKey).unansweredKeys).toEqual(['seq:20', 'seq:21'])

    // 3rd `@` -> bypasses paused, resumes to active, clears old `@` state, and wakes!
    pollMessages = [
      ...pollMessages,
      { seq: 22, sender_id: 'user:eng', sender_type: 'engineer', sender_name: '程庆宇', text: '@DSH SuperAgent #W1 还在吗3', mentions: [{ kind: 'worker', id: lease.workerActorId }] },
    ]
    const res3 = await h.controller.syncOnce()
    expect(res3.messages).toBe(1)
    expect(h.started).toEqual([tk.id])
    expect(h.leases.getByInstanceKey(instKey)?.status).toBe('active')
    expect(h.leases.getMentionFallbackState(instKey).unansweredKeys).toEqual([])

    // Worker enters healthy mode -> next 1st normal `@` (seq:23) wakes immediately on the 1st try!
    pollMessages = [
      ...pollMessages,
      { seq: 23, sender_id: 'user:eng', sender_type: 'engineer', sender_name: '程庆宇', text: '@DSH SuperAgent #W1 正常单次@', mentions: [{ kind: 'worker', id: lease.workerActorId }] },
    ]
    const resHealthy = await h.controller.syncOnce()
    expect(resHealthy.messages).toBe(1)
    expect(h.store.get(KV.ops.lastSeqByInstance(instKey))).toBe(23)
  })

  it('3. worker reply between @ mentions resets strike counter to 0 so subsequent @ does not trigger premature fallback', async () => {
    let pollMessages: Array<Record<string, unknown>> = []
    const h = await createFallbackHarness(({ url, res }) => {
      if (url.pathname.endsWith('/v3/agent/control-state')) {
        return sendJson(res, 200, { ok: true, env_scope: 'demo', pending_commands: [], pending_worker_tasks: [], worker_holds: [] })
      }
      if (url.pathname.endsWith('/v3/work-orders/WO-FB-RESET')) {
        return sendJson(res, 200, { ok: true, work_order: { work_order_id: 'WO-FB-RESET', status: 'in_progress', messages: pollMessages }, messages: pollMessages })
      }
      return sendJson(res, 200, { ok: true, env_scope: 'demo' })
    })

    const tk = h.mkTicket('WO-FB-RESET')
    const lease = makeBaseLease('WO-FB-RESET', tk.id, { status: 'paused' })
    const instKey = leaseKeyOf(lease)
    h.leases.save(lease)
    h.store.set(KV.ops.lastSeqByInstance(instKey), 29)

    pollMessages = [
      { seq: 30, sender_id: 'user:eng', sender_type: 'engineer', sender_name: '程庆宇', text: '@DSH SuperAgent #W1 第1次', mentions: [{ kind: 'worker', id: lease.workerActorId }] },
      { seq: 31, sender_id: 'user:eng', sender_type: 'engineer', sender_name: '程庆宇', text: '@DSH SuperAgent #W1 第2次', mentions: [{ kind: 'worker', id: lease.workerActorId }] },
      // Worker itself replies at seq 32 -> resets consecutive unanswered strikes!
      { seq: 32, sender_id: lease.workerActorId, sender_type: 'bot', sender_name: lease.workerDisplayName, text: '已处理' },
      { seq: 33, sender_id: 'user:eng', sender_type: 'engineer', sender_name: '程庆宇', text: '@DSH SuperAgent #W1 新一轮第1次', mentions: [{ kind: 'worker', id: lease.workerActorId }] },
    ]
    await h.controller.syncOnce()
    expect(h.started).toHaveLength(0)
    expect(h.leases.getMentionFallbackState(instKey).unansweredKeys).toEqual(['seq:33'])
    expect(h.leases.getMentionFallbackState(instKey).lastFallbackSeq).toBe(32)
  })

  it('4. hard safety boundaries NEVER wake even after 3+ consecutive @s (offline/revoked token, stopped, adminOverrideStopped, removedFromOrder, kb_summary)', async () => {
    const h = await createFallbackHarness(({ res }) => sendJson(res, 200, { ok: true, env_scope: 'demo', pending_commands: [], pending_worker_tasks: [], worker_holds: [] }))

    const cases: Array<{ woId: string; overrides: Partial<PersistedWorkerLease> }> = [
      { woId: 'WO-GUARD-OFFLINE', overrides: { workerToken: '' } },
      { woId: 'WO-GUARD-STOPPED', overrides: { status: 'stopped' } },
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
          hubInstanceId: 'hub_guard',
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

  it('5. stale-revision SSE @ events trigger 3rd-strike fallback wake, and handleWorkerIdle clears any unused one-shot reply grant', async () => {
    const h = await createFallbackHarness(({ res }) => sendJson(res, 200, { ok: true, env_scope: 'demo', pending_commands: [], pending_worker_tasks: [], worker_holds: [] }))

    const tk = h.mkTicket('WO-FB-STALE-REV')
    const lease = makeBaseLease('WO-FB-STALE-REV', tk.id, {
      protocolMode: 'v1.1',
      instanceId: 'ins_stale_rev',
      centerBindStatus: 'bound',
      bindingStatus: 'bound',
      leaseRevision: 3,
    })
    const instKey = leaseKeyOf(lease)
    h.leases.save(lease)

    // 3 consecutive SSE `@` events all carrying stale leaseRevision=1 (< persisted 3)
    for (const seq of [50, 51, 52]) {
      await h.controller.handleControlEvent({
        seqId: 200 + seq,
        event: 'agent.mentioned',
        hubInstanceId: 'hub_stale',
        envScope: 'demo',
        runId: lease.runId,
        workOrderId: 'WO-FB-STALE-REV',
        commandId: '',
        action: 'mentioned',
        actorId: lease.workerActorId,
        instanceId: 'ins_stale_rev',
        leaseRevision: 1,
        data: { seq, sender_id: 'user:eng', sender_type: 'engineer', sender_name: '程庆宇', text: `@DSH SuperAgent #W1 stale ${seq}` },
      })
      if (seq < 52) expect(h.started).toHaveLength(0)
    }

    expect(h.started).toEqual([tk.id])
    expect(h.leases.hasFallbackReplyGrant(instKey)).toBe(true)

    // If the turn finishes idle without calling ops_post_message, the one-shot grant is cleaned up automatically
    await h.controller.handleWorkerIdle(tk.id)
    expect(h.leases.hasFallbackReplyGrant(instKey)).toBe(false)
  })
})
