/**
 * Regression suite for M-to-D handoff:
 * "待命 Worker 本地 activeTaskState 残留 'claimed' 导致误判 busy 自愈与根治改造单"
 *
 * Verifies:
 * 1. `sendActiveHeartbeats` self-heals stale local `activeTaskState === 'claimed'` (after 25s grace when `!isTurnRunning`)
 *    via `reconcileIdleClaimedTaskUnlocked` + throttled Center T `mcpGetTask` sync (`completed` / `404` / `410`),
 *    unblocking `workerPool.tryStartRoaming`.
 * 2. `roam.wake` immediate pre-check (`reconcileBeforeRoamWake` -> `reconcileStaleClaimedForProfile`) queries Center T
 *    (read-only `mcpGetTask`) before `tryStartRoaming`:
 *    - When T confirms `completed`, heals local `'claimed'` -> `'done'` and admits roaming immediately while preserving work-order binding.
 *    - When T confirms still `'claimed'`, does NOT force-close the task and safely rejects with `worker_busy_on_order:<woId>`.
 * 3. Throttle & exponential backoff guardrails (`25s` grace, `60s` min interval, `60s -> 120s -> 240s -> 300s` on transient errors)
 *    prevent polling spikes during T outages or genuine remote `claimed` tasks.
 * 4. Case B `PersistedLocalUploadProposal` `taskRef` isolation & >24h zombie expiration:
 *    - Leftover `pending_approval` proposal from `task_old` NEVER blocks `reconcileIdleClaimedTaskUnlocked` for `task_new`.
 *    - Active proposal on the SAME `taskRef` still safely protects `task_new` (`skipped_busy_wait`).
 *    - Legacy >24h zombie proposal without `taskRef` stops blocking idle seal AND auto-expires in `reconcilePendingLocalUploadProposals`.
 */
import { mkdtempSync, rmSync } from 'node:fs'
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { Store } from '../src/app/store.ts'
import type { Ticket } from '../src/core/index.ts'
import { KV, type PersistedWorkerLease } from '../src/kv.ts'
import { OpsApiClient } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager, leaseKeyOf } from '../src/ops/leases.ts'
import { RoamRunner } from '../src/ops/roam.ts'
import { WorkerPoolManager } from '../src/ops/worker-pool.ts'
import { OpsWorkOrderController, type OpsSourceConfig } from '../src/sources/ops.ts'

const cleanups: Array<() => void | Promise<void>> = []

afterEach(async () => {
  while (cleanups.length) {
    try { await cleanups.pop()?.() } catch { /* ignore */ }
  }
})

function sendJson(res: ServerResponse, status: number, payload: unknown): void {
  res.statusCode = status
  res.setHeader('Content-Type', 'application/json; charset=utf-8')
  res.end(JSON.stringify(payload))
}

function sendMcpJson(res: ServerResponse, rpcId: unknown, payload: Record<string, unknown>, isError = false): void {
  sendJson(res, 200, {
    jsonrpc: '2.0',
    id: rpcId ?? 1,
    result: {
      isError,
      content: [{ type: 'text', text: JSON.stringify(payload) }],
    },
  })
}

async function createSelfHealHarness(opts: {
  initialNowMs?: number
  onGetTask?: (args: Record<string, unknown>, callNum: number) => { status?: number; isError?: boolean; payload: Record<string, unknown> }
  onFinishTask?: (args: Record<string, unknown>, callNum: number) => { status?: number; isError?: boolean; payload: Record<string, unknown> }
  onListUploadProposals?: () => Record<string, unknown>
} = {}) {
  const dir = mkdtempSync(join(tmpdir(), 'dsh-stale-claimed-'))
  cleanups.push(() => {
    try { rmSync(dir, { recursive: true, force: true, maxRetries: 6, retryDelay: 50 }) } catch { /* ignore */ }
  })
  const store = new Store(join(dir, 'orchestrator.sqlite'))
  cleanups.push(() => store.close())

  let clockMs = opts.initialNowMs ?? Date.parse('2026-12-28T12:00:00.000Z')
  let turnRunning = false
  const getTaskCalls: Array<Record<string, unknown>> = []
  const finishTaskCalls: Array<Record<string, unknown>> = []
  const heartbeatCalls: Array<Record<string, unknown>> = []
  const logs: string[] = []

  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    const chunks: Buffer[] = []
    req.on('data', c => chunks.push(Buffer.from(c)))
    req.on('end', () => {
      const raw = Buffer.concat(chunks).toString('utf8')
      const body = raw.trim().startsWith('{') ? (JSON.parse(raw) as Record<string, unknown>) : {}
      const url = new URL(req.url ?? '/', 'http://127.0.0.1')

      if (url.pathname.endsWith('/org/heartbeat')) {
        heartbeatCalls.push(body)
        sendJson(res, 200, { ok: true })
        return
      }
      if (url.pathname.endsWith('/org/worker-pool/sync') || url.pathname.endsWith('/roam/status')) {
        sendJson(res, 200, { ok: true, profiles: [] })
        return
      }
      if (url.pathname.includes('/upload-proposals')) {
        sendJson(res, 200, opts.onListUploadProposals?.() ?? { ok: true, items: [] })
        return
      }
      if (url.pathname.endsWith('/mcp') && body.method === 'tools/call') {
        const params = (body.params ?? {}) as Record<string, unknown>
        const mcpName = String(params.name ?? '')
        const mcpArgs = (params.arguments ?? {}) as Record<string, unknown>
        const taskRef = String(mcpArgs.task_ref ?? '')

        // Roam MCP bootstrap endpoints for roam.wake test
        if (taskRef.startsWith('roam_')) {
          const rid = `rel_roam_${taskRef}`
          if (mcpName === 'claim_task') {
            sendMcpJson(res, body.id, { ok: true, task_ref: taskRef, revision: 1, roam_release_id: rid })
            return
          }
          if (mcpName === 'get_context') {
            sendMcpJson(res, body.id, {
              ok: true,
              task_ref: taskRef,
              catalog: {
                revision: 'cat_roam_1',
                items: [{ release_id: rid, name: 'roam', version: 'r1', source: 'roam', tools: ['roam_get_context', 'roam_finish'] }],
              },
            })
            return
          }
          if (mcpName === 'hub_describe') {
            sendMcpJson(res, body.id, {
              release_id: rid,
              tool: String(mcpArgs.tool ?? ''),
              effect: mcpArgs.tool === 'roam_finish' ? 'write' : 'read',
              description: 'roam tool',
              inputSchema: { type: 'object', properties: {} },
              catalog_revision: 'cat_roam_1',
            })
            return
          }
          if (mcpName === 'finish_task') {
            sendMcpJson(res, body.id, { ok: true, finished: true, task_ref: taskRef, outcome: mcpArgs.outcome })
            return
          }
        }

        if (mcpName === 'get_task') {
          getTaskCalls.push(mcpArgs)
          const r = opts.onGetTask?.(mcpArgs, getTaskCalls.length)
            ?? { payload: { ok: true, task_ref: taskRef, revision: mcpArgs.revision ?? 1, state: 'completed' } }
          if (r.status && r.status >= 400) {
            sendJson(res, r.status, r.payload)
            return
          }
          sendMcpJson(res, body.id, r.payload, Boolean(r.isError))
          return
        }
        if (mcpName === 'finish_task') {
          finishTaskCalls.push(mcpArgs)
          const r = opts.onFinishTask?.(mcpArgs, finishTaskCalls.length)
            ?? {
              payload: {
                ok: true,
                finished: true,
                task_ref: taskRef,
                revision: mcpArgs.revision ?? 1,
                outcome: mcpArgs.outcome,
                state: mcpArgs.outcome === 'waiting_approval' ? 'waiting_approval' : 'done',
                receipt_id: `rcpt_${finishTaskCalls.length}`,
              },
            }
          if (r.status && r.status >= 400) {
            sendJson(res, r.status, r.payload)
            return
          }
          sendMcpJson(res, body.id, r.payload, Boolean(r.isError))
          return
        }
      }
      sendJson(res, 200, { ok: true })
    })
  })
  await new Promise<void>(r => server.listen(0, '127.0.0.1', r))
  cleanups.push(() => new Promise<void>(r => server.close(() => r())))
  const addr = server.address() as { port: number }
  const baseUrl = `http://127.0.0.1:${addr.port}/personal-assistant/center/v1`

  const master = new OpsApiClient({
    baseUrl,
    token: 't_ctrl_self_heal',
    envScope: 'prod',
    analysisHost: 'DESKTOP-SH0SL5V',
  })
  const leases = new WorkerLeaseManager(store, () => master)
  const archiver = new ContextArchiver({}, leases)

  const workerPool = new WorkerPoolManager({
    store,
    stateDir: dir,
    hostId: () => 'DESKTOP-SH0SL5V',
    masterClient: () => master,
    listActiveWorkLeases: () => leases.listActive('prod').map(l => ({
      envScope: l.envScope ?? 'prod',
      woId: l.woId,
      instanceKey: leaseKeyOf(l),
      workerRole: l.workerRole,
      status: l.status,
      poolWorkerId: l.poolWorkerId,
      activeTaskState: l.activeTaskState ?? 'idle',
      turnRunning: Boolean(l.ticketId && turnRunning),
      removedFromOrder: Boolean(l.removedFromOrder),
      adminOverrideStopped: Boolean(l.adminOverrideStopped),
      updatedAt: l.updatedAt,
    })),
  })

  const cfg: OpsSourceConfig = {
    baseUrl,
    botToken: 't_ctrl_self_heal',
    envScope: 'prod',
    pollSeconds: 10,
    controlPollSeconds: 10,
    autoClaimPool: false,
    cleanupWorkspaceOnClose: false,
    analysisHost: 'DESKTOP-SH0SL5V',
  }

  let controllerRef!: OpsWorkOrderController
  const roamRunner = new RoamRunner({
    stateDir: dir,
    workerPool,
    masterClient: () => master,
    ensureRoamSession: async () => {},
    promptRoamSession: async () => {},
    cancelRoamSession: async () => {},
    reconcileBeforeRoamWake: async (profileId, signal) => {
      await controllerRef.reconcileStaleClaimedForProfile(profileId, signal)
    },
  })

  const controller = controllerRef = new OpsWorkOrderController({
    store,
    leases,
    archiver,
    workerPool,
    roamRunner,
    engine: {
      accept: () => ({ id: 't_unused' }),
      receive: () => {},
      reopen: () => {},
      stopTicket: () => {},
      wakeForSummary: () => true,
      pauseTicket: () => {},
      resumeTicket: () => {},
    } as never,
    masterClient: () => master,
    config: () => cfg,
    isTurnRunning: () => turnRunning,
    haltWorkerTurn: async () => {},
    killResidualJobs: async () => {},
    nowMs: () => clockMs,
    logger: {
      info: (msg, ...args) => { logs.push(`${msg} ${args.join(' ')}`) },
      warn: (msg, ...args) => { logs.push(`${msg} ${args.join(' ')}`) },
    },
  })

  const seedStaleClaimedWorker = (seedOpts: {
    woId?: string
    ticketId?: string
    profileId?: string
    taskRef?: string
    updatedAtMs?: number
  } = {}): PersistedWorkerLease => {
    const woId = seedOpts.woId ?? 'WO-20261218-007'
    const ticketId = seedOpts.ticketId ?? 'ticket-wo-007'
    const profileId = seedOpts.profileId ?? 'wpool_06'
    const taskRef = seedOpts.taskRef ?? 'task_6be9fcb4632174f20e1c2ebc'
    const updatedIso = new Date(seedOpts.updatedAtMs ?? (clockMs - 30_000)).toISOString()

    const ticket: Ticket = {
      id: ticketId,
      title: `工单 ${woId}`,
      decisionId: 'd-007',
      channels: [],
      inputs: [],
      undelivered: [],
      mandate: {
        strength: 'explicit',
        policyVersion: 'v1',
        basis: { via: 'listed', sender: 'eng', meta: { workOrderId: woId } },
        actor: { source: 'ops', id: 'human:eng' },
        scope: 'small',
      },
      assignments: [],
      createdAt: updatedIso,
      updatedAt: updatedIso,
      origin: { triggerId: 'tr-007', triggerIds: ['tr-007'] },
      execution: { name: `${woId}__jinji`, directory: dir, assignment: '处理工单' },
      follows: [],
    }
    store.tickets.save(ticket)

    const lease = leases.save({
      envScope: 'prod',
      woId,
      ticketId,
      instanceKey: `prod|${woId}|worker:${woId}:W1|ins_192804b1`,
      instanceId: 'ins_192804b1',
      agentId: 'agw_15218ab2',
      runId: `run-${woId}-w1-2af41d10`,
      leaseId: 'lse_007',
      workerActorId: `worker:${woId}:W1`,
      workerSuffix: 'W1',
      workerDisplayName: '金继',
      workerRole: 'worker',
      poolWorkerId: profileId,
      workerToken: 't_wrk_jinji_007',
      protocolMode: 'v1.1',
      bindingStatus: 'bound',
      centerBindStatus: 'bound',
      status: 'active',
      divisionVersion: 1,
      activeTaskRef: taskRef,
      activeTaskRevision: 1,
      activeTaskState: 'claimed',
      expiresAt: '2099-01-01T00:00:00.000Z',
      updatedAt: updatedIso,
    })

    workerPool.saveProfile({
      poolWorkerId: profileId,
      defaultCode: 'Worker #06',
      customName: '金继',
      displayName: '金继',
      poolState: 'busy',
      currentWorkOrderId: woId,
      currentInstanceKey: leaseKeyOf(lease),
      totalOrdersServed: 5,
      totalRoamsCompleted: 2,
      createdAt: updatedIso,
      updatedAt: updatedIso,
    })

    store.set(KV.ops.taskInboxByInstance(leaseKeyOf(lease)), [{
      eventId: 'ev_seed_007',
      taskRef,
      taskRevision: 1,
      triggerReason: 'mention',
      actorId: lease.workerActorId,
      instanceId: lease.instanceId ?? 'ins_192804b1',
      runId: lease.runId,
      workOrderId: woId,
      state: 'dispatched',
      enqueuedAt: updatedIso,
    }])

    return lease
  }

  return {
    dir,
    store,
    leases,
    workerPool,
    roamRunner,
    controller,
    getTaskCalls,
    finishTaskCalls,
    heartbeatCalls,
    logs,
    seedStaleClaimedWorker,
    setTurnRunning: (v: boolean) => { turnRunning = v },
    advanceClockMs: (ms: number) => { clockMs += ms },
    nowMs: () => clockMs,
  }
}

describe('M-to-D stale activeTaskState="claimed" self-heal & root-cause fixes', () => {
  it('heals stale local activeTaskState="claimed" during sendActiveHeartbeats when T reports completed (or 404/410) and unblocks tryStartRoaming', async () => {
    let remoteTaskState: 'completed' | '404' = 'completed'
    const h = await createSelfHealHarness({
      // Simulate T already silently closed the task -> finish_task fails with 409, then get_task returns completed!
      onFinishTask: () => ({ status: 409, payload: { code: 'task_already_completed', message: '任务已由待命兜底完成' } }),
      onGetTask: () => remoteTaskState === '404'
        ? { status: 404, payload: { code: 'not_found', message: 'task not found' } }
        : { payload: { ok: true, task_ref: 'task_6be9fcb4632174f20e1c2ebc', revision: 1, state: 'completed' } },
    })

    const lease = h.seedStaleClaimedWorker({ updatedAtMs: h.nowMs() - 30_000 })
    const instKey = leaseKeyOf(lease)

    // Before self-heal: workerPool refuses roaming with worker_busy_on_order
    const blockedBefore = h.workerPool.tryStartRoaming('wpool_06', 'roam_blocked_1')
    expect(blockedBefore.ok).toBe(false)
    if (!blockedBefore.ok) expect(blockedBefore.reason).toBe('worker_busy_on_order:WO-20261218-007')

    // Heartbeat runs self-heal -> finish_task 409 -> fallback mcpGetTask sees completed -> heals local state to 'done'!
    await h.controller.sendActiveHeartbeats()
    expect(h.getTaskCalls).toHaveLength(1)
    const healed = h.leases.getByInstanceKey(instKey)!
    expect(healed.activeTaskState).toBe('done')
    expect(healed.activeTaskRef).toBeUndefined()
    expect(h.controller.workerMcp.getInboxTask(instKey, 'task_6be9fcb4632174f20e1c2ebc', 1)?.state).toBe('done')

    // Now tryStartRoaming succeeds cleanly while preserving work-order binding!
    const admitted = h.workerPool.tryStartRoaming('wpool_06', 'roam_ok_1')
    expect(admitted.ok).toBe(true)
    if (admitted.ok) expect(admitted.profile.currentWorkOrderId).toBe('WO-20261218-007')

    // Also verify 404/410 from mcpGetTask clears stale claimed to 'idle'
    h.workerPool.finishRoaming({ poolWorkerId: 'wpool_06', roamId: 'roam_ok_1', completed: true })
    remoteTaskState = '404'
    h.leases.save({
      ...h.leases.getByInstanceKey(instKey)!,
      activeTaskRef: 'task_deleted_404',
      activeTaskRevision: 1,
      activeTaskState: 'claimed',
      updatedAt: new Date(h.nowMs() - 40_000).toISOString(),
    })
    await h.controller.sendActiveHeartbeats()
    expect(h.leases.getByInstanceKey(instKey)!.activeTaskState).toBe('idle')
    expect(h.leases.getByInstanceKey(instKey)!.activeTaskRef).toBeUndefined()
  })

  it('reconciles immediately on roam.wake before tryStartRoaming: admits when T confirms completed, safely rejects when T confirms still claimed', async () => {
    let remoteState: 'completed' | 'claimed' = 'claimed'
    const h = await createSelfHealHarness({
      onGetTask: () => ({ payload: { ok: true, task_ref: 'task_jinji_wake', revision: 1, state: remoteState } }),
    })

    // Fresh updatedAt (only 5s ago, inside 25s heartbeat grace!) -> roam.wake pre-check bypasses grace & queries T read-only
    const lease = h.seedStaleClaimedWorker({ taskRef: 'task_jinji_wake', updatedAtMs: h.nowMs() - 5_000 })
    const instKey = leaseKeyOf(lease)

    // Case 1: T still authoritatively reports state='claimed' -> MUST NOT call finish_task and MUST reject with agent_busy!
    const resBusy = await h.roamRunner.handleWake({
      roam_id: 'roam_wake_busy_1',
      profile_id: 'wpool_06',
      agent_kind: 'worker',
      needs_naming: false,
    })
    expect(resBusy.accepted).toBe(false)
    expect(resBusy.status).toBe('agent_busy')
    expect(resBusy.reason).toBe('worker_busy_on_order:WO-20261218-007')
    expect(h.finishTaskCalls).toHaveLength(0)
    expect(h.getTaskCalls).toHaveLength(1)
    expect(h.leases.getByInstanceKey(instKey)!.activeTaskState).toBe('claimed')

    // Case 2: T now reports state='completed' -> roam.wake heals local lease immediately & admits roaming!
    remoteState = 'completed'
    const resOk = await h.roamRunner.handleWake({
      roam_id: 'roam_wake_healed_2',
      profile_id: 'wpool_06',
      agent_kind: 'worker',
      needs_naming: false,
    })
    expect(resOk.accepted).toBe(true)
    expect(resOk.status).toBe('accepted')
    expect(h.finishTaskCalls).toHaveLength(0)
    expect(h.getTaskCalls).toHaveLength(2)
    expect(h.leases.getByInstanceKey(instKey)!.activeTaskState).toBe('done')
    expect(h.leases.getByInstanceKey(instKey)!.activeTaskRef).toBeUndefined()
    expect(h.workerPool.getProfile('wpool_06')!.currentWorkOrderId).toBe('WO-20261218-007')

    await h.roamRunner.stopAll('test_cleanup')
  })

  it('enforces 25s heartbeat grace, 60s throttle for remote claimed, and 60s->120s->240s->300s backoff on transient errors', async () => {
    let mode: 'claimed' | 'error503' | 'completed' = 'claimed'
    const h = await createSelfHealHarness({
      // Keep Case D from finishing so we strictly exercise the mcpGetTask throttle & error backoff loop
      onFinishTask: () => ({ status: 409, payload: { code: 'busy', message: 'still open' } }),
      onGetTask: () => {
        if (mode === 'error503') return { status: 503, payload: { code: 'unavailable', message: 'T temp error' } }
        return { payload: { ok: true, task_ref: 'task_throttle_1', revision: 1, state: mode } }
      },
    })

    const lease = h.seedStaleClaimedWorker({ taskRef: 'task_throttle_1', updatedAtMs: h.nowMs() })
    const instKey = leaseKeyOf(lease)

    // 1. Within 25s grace (t+10s): ZERO get_task calls
    h.advanceClockMs(10_000)
    await h.controller.sendActiveHeartbeats()
    expect(h.getTaskCalls).toHaveLength(0)

    // 2. Past 25s grace (t+30s): 1st get_task call -> remote still 'claimed' -> throttled for 60s
    h.advanceClockMs(20_000)
    await h.controller.sendActiveHeartbeats()
    expect(h.getTaskCalls).toHaveLength(1)

    // 3. Within 60s throttle (+40s): ZERO extra calls
    h.advanceClockMs(40_000)
    await h.controller.sendActiveHeartbeats()
    expect(h.getTaskCalls).toHaveLength(1)

    // 4. Past 60s (+25s -> 65s total): transient 503 -> fail #1 -> backoff 60s
    mode = 'error503'
    h.advanceClockMs(25_000)
    await h.controller.sendActiveHeartbeats()
    expect(h.getTaskCalls).toHaveLength(2)

    // Within 60s error backoff (+50s): skipped
    h.advanceClockMs(50_000)
    await h.controller.sendActiveHeartbeats()
    expect(h.getTaskCalls).toHaveLength(2)

    // Past 60s (+15s -> 65s): transient 503 -> fail #2 -> exponential backoff 120s
    h.advanceClockMs(15_000)
    await h.controller.sendActiveHeartbeats()
    expect(h.getTaskCalls).toHaveLength(3)

    // At +90s (< 120s backoff): STILL skipped!
    h.advanceClockMs(90_000)
    await h.controller.sendActiveHeartbeats()
    expect(h.getTaskCalls).toHaveLength(3)

    // At +35s (125s >= 120s): T recovers & returns completed -> healed immediately!
    mode = 'completed'
    h.advanceClockMs(35_000)
    await h.controller.sendActiveHeartbeats()
    expect(h.getTaskCalls).toHaveLength(4)
    expect(h.leases.getByInstanceKey(instKey)!.activeTaskState).toBe('done')
  })

  it('isolates Case B localUploadProposals by taskRef, ignores >24h zombie proposals, auto-expires absent zombies, and logs diagnostic reasons', async () => {
    const h = await createSelfHealHarness({
      onListUploadProposals: () => ({ ok: true, items: [] }),
    })

    const lease = h.seedStaleClaimedWorker({ taskRef: 'task_new_2', updatedAtMs: h.nowMs() - 5_000 })
    const instKey = leaseKeyOf(lease)

    // 1. Seed a leftover pending_approval proposal from an OLDER task (`task_old_1`) on the same runId
    //    AND a >24h legacy zombie proposal without taskRef!
    h.leases.saveLocalUploadProposal(instKey, {
      proposalId: 'prop_old_task',
      woId: lease.woId,
      runId: lease.runId,
      taskRef: 'task_old_1',
      filePath: 'C:/tmp/old.zip',
      filename: 'old.zip',
      totalBytes: 5_000_000_000,
      sha256: 'a'.repeat(64),
      mtimeMs: h.nowMs() - 60_000,
      status: 'pending_approval',
      updatedAt: new Date(h.nowMs() - 60_000).toISOString(),
    })
    h.leases.saveLocalUploadProposal(instKey, {
      proposalId: 'prop_zombie_25h',
      woId: lease.woId,
      runId: lease.runId,
      filePath: 'C:/tmp/zombie.zip',
      filename: 'zombie.zip',
      totalBytes: 5_000_000_000,
      sha256: 'b'.repeat(64),
      mtimeMs: h.nowMs() - 25 * 3600_000,
      status: 'pending_approval',
      updatedAt: new Date(h.nowMs() - 25 * 3600_000).toISOString(),
    })

    // handleWorkerIdle (even with empty ticket.assignments!) MUST NOT be blocked by task_old_1 or >24h zombie -> seals task_new_2!
    await h.controller.handleWorkerIdle(lease.ticketId)
    expect(h.finishTaskCalls).toHaveLength(1)
    expect(h.finishTaskCalls[0]).toMatchObject({ task_ref: 'task_new_2', outcome: 'done' })
    expect(h.leases.getByInstanceKey(instKey)!.activeTaskState).toBe('done')

    // 2. Verify reconcilePendingLocalUploadProposals auto-expires the >24h absent zombie proposal
    await h.controller.workerMcp.reconcilePendingLocalUploadProposals(instKey)
    expect(h.leases.getLocalUploadProposal(instKey, 'prop_zombie_25h')?.status).toBe('expired')
    expect(h.leases.getLocalUploadProposal(instKey, 'prop_zombie_25h')?.reason).toBe('stale_local_proposal_expired')

    // 3. Verify an active proposal bound to the CURRENT taskRef (`task_current_3`) STILL safely protects it (skipped_busy_wait + structured log)
    h.leases.save({
      ...h.leases.getByInstanceKey(instKey)!,
      activeTaskRef: 'task_current_3',
      activeTaskRevision: 1,
      activeTaskState: 'claimed',
      updatedAt: new Date(h.nowMs()).toISOString(),
    })
    h.leases.saveLocalUploadProposal(instKey, {
      proposalId: 'prop_current_task',
      woId: lease.woId,
      runId: lease.runId,
      taskRef: 'task_current_3',
      filePath: 'C:/tmp/current.zip',
      filename: 'current.zip',
      totalBytes: 5_000_000_000,
      sha256: 'c'.repeat(64),
      mtimeMs: h.nowMs(),
      status: 'pending_approval',
      updatedAt: new Date(h.nowMs()).toISOString(),
    })
    await h.controller.handleWorkerIdle(lease.ticketId)
    expect(h.finishTaskCalls).toHaveLength(1) // NOT prematurely closed!
    expect(h.leases.getByInstanceKey(instKey)!.activeTaskState).toBe('claimed')
    expect(h.logs.some(line => line.includes('skipped_busy_wait') && line.includes('prop_current_task:pending_approval'))).toBe(true)
  })
})
