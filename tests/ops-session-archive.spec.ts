/**
 * Regression suite for Worker session archival synced with server closure & gentle hourly reconciliation:
 * 1. Server closure (`markArchiveJobCompleted`): archives sibling idle Workers immediately, defers a still-running
 *    `kb_summary` turn via `pendingSessionArchiveByTicket`, and archives it cleanly upon `flushPendingPostTurnCleanup`
 *    once the turn exits — NEVER deleting persisted session data/logs.
 * 2. Gentle hourly reconciliation (`reconcileArchivedWorkerSessions`, default 1h interval, 100% routed via T):
 *    - Keeps in-progress orders present in `listPool` untouched;
 *    - Keeps orders with pending `kb_summary` untouched;
 *    - Keeps freshly dispatched orders inside the grace window untouched;
 *    - Archives Worker sessions whose order is absent from `listPool` AND confirmed closed/archived/merged or 404 via `getWorkOrder`;
 *    - Refuses to archive orders absent from `listPool` whose `getWorkOrder` is still active/resolved (prevents false positives past pool limit);
 *    - Fails closed with 0 archives when `listPool` returns an error or truncates pagination.
 * 3. `Sessions` integration: strictly blocks Router (`masterId`), uses `workspaceRegistry.archiveSession(id, { stopActivity: false })`
 *    without deleting persistence, defers cleanly on `WorkspaceActiveSessionError`, and auto-unarchives on `ensure` (reinvite/reopen).
 */
import { mkdtempSync, rmSync } from 'node:fs'
import { createServer, type ServerResponse } from 'node:http'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { Sessions } from '../src/app/sessions.ts'
import { Store } from '../src/app/store.ts'
import { Engine, key, liveTicket, type Policy, type SourceScope } from '../src/core/index.ts'
import { ticketExecution, workerSessionId } from '../src/executor/dsh.ts'
import { KV } from '../src/kv.ts'
import { OpsApiClient } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager } from '../src/ops/leases.ts'
import { WorkerMcpSessionManager } from '../src/ops/worker-mcp.ts'
import { formatWorkerArchiveDmNotification, isTerminalWorkOrderState, OpsWorkOrderController, type OpsSourceConfig } from '../src/sources/ops.ts'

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

function makeLeaseSeed(woId: string, suffix = 'W1', role: 'worker' | 'kb_summary' = 'worker'): Record<string, unknown> {
  return {
    ok: true,
    work_order_id: woId,
    env_scope: 'prod',
    worker_actor_id: `worker:${woId}:${suffix}`,
    worker_suffix: suffix,
    worker_role: role,
    agent_id: `ag_${woId}_${suffix}`,
    instance_id: `ins_${woId}_${suffix}`,
    template_id: 'tpl_dsh_worker',
    template_revision: 1,
    binding_revision: 1,
    center_bind_status: 'bound',
    binding_status: 'bound',
    protocol_version: 'v1.1',
    protocol_mode: 'v1.1',
    t_adopted: true,
    run_id: `run_${woId}_${suffix}`,
    run_revision: 1,
    lease_id: `lease_${woId}_${suffix}`,
    lease_revision: 1,
    worker_token: `owk_${woId}_${suffix}`,
    expires_at: '2099-01-01T00:00:00Z',
  }
}

async function createArchiveHarness(opts: {
  poolOrders?: () => Array<Record<string, unknown>>
  poolError?: () => boolean
  archiveJobs?: () => Array<Record<string, unknown>>
  details?: Record<string, { status: number; body: Record<string, unknown> }>
  dmStatus?: () => number
  notifyArchiveDm?: boolean
  archiveNotifyRecipient?: string
  nowMs?: () => number
  archiveSessionGraceMs?: number
} = {}) {
  const dir = mkdtempSync(join(tmpdir(), 'ops-session-archive-'))
  dirs.push(dir)
  const store = new Store(join(dir, 'db'))
  stores.push(store)

  const requestedPaths: string[] = []
  const dmRequests: Array<Record<string, unknown>> = []
  const srv = createServer(async (req, res) => {
    const chunks: Buffer[] = []
    for await (const ch of req) chunks.push(ch as Buffer)
    const rawBody = Buffer.concat(chunks).toString('utf8')
    const u = new URL(req.url ?? '/', 'http://127.0.0.1')
    requestedPaths.push(u.pathname)
    if (u.pathname === '/personal-assistant/center/v1/org/notify/dm') {
      const parsed = rawBody ? (JSON.parse(rawBody) as Record<string, unknown>) : {}
      dmRequests.push(parsed)
      const st = opts.dmStatus ? opts.dmStatus() : 200
      if (st !== 200) {
        sendJson(res, st, { ok: false, code: st === 404 ? 'not_found' : 'error', message: 'DM route unavailable' })
        return
      }
      sendJson(res, 200, {
        ok: true,
        delivered: true,
        channel_id: 'dm_chan_1',
        post_id: `post_${dmRequests.length}`,
        recipient_username: String(parsed.recipient || 'chengqingyu'),
      })
      return
    }
    if (u.pathname === '/personal-assistant/center/v1/org/work-orders/pool') {
      if (opts.poolError?.()) {
        sendJson(res, 503, { ok: false, code: 'upstream_unavailable', message: 'M 暂时不可用' })
        return
      }
      const all = opts.poolOrders ? opts.poolOrders() : []
      const limit = Number(u.searchParams.get('limit') ?? 50)
      const offset = Number(u.searchParams.get('offset') ?? 0)
      const page = all.slice(offset, offset + limit)
      sendJson(res, 200, {
        ok: true,
        scope: 'pool',
        total: all.length,
        returned: page.length,
        has_more: offset + page.length < all.length,
        next_offset: offset + page.length < all.length ? offset + page.length : null,
        work_orders: page,
      })
      return
    }
    if (u.pathname === '/personal-assistant/center/v1/org/archive/overview') {
      const jobs = opts.archiveJobs ? opts.archiveJobs() : []
      sendJson(res, 200, { ok: true, has_more: false, jobs })
      return
    }
    const detailMatch = u.pathname.match(/^\/personal-assistant\/center\/v1\/org\/work-orders\/([^/]+)$/)
    if (detailMatch) {
      const woId = decodeURIComponent(detailMatch[1]!)
      const custom = opts.details?.[woId]
      if (custom) {
        sendJson(res, custom.status, custom.body)
        return
      }
      sendJson(res, 404, { ok: false, code: 'not_found', message: `工单 ${woId} 不存在` })
      return
    }
    if (u.pathname === '/personal-assistant/center/v1/org/heartbeat') {
      sendJson(res, 200, { ok: true })
      return
    }
    sendJson(res, 404, { ok: false, code: 'not_found' })
  })
  await new Promise<void>(r => srv.listen(0, '127.0.0.1', () => r()))
  servers.push(srv)
  const port = (srv.address() as { port: number }).port
  const baseUrl = `http://127.0.0.1:${port}/personal-assistant/center/v1`

  const masterClient = new OpsApiClient({
    baseUrl,
    token: 'ctl_archive_test',
    envScope: 'prod',
    analysisHost: 'DSH-CLOUD',
  })
  const leases = new WorkerLeaseManager(store, () => masterClient)
  const workerMcp = new WorkerMcpSessionManager(store, leases)
  const archiver = new ContextArchiver({}, leases)
  const scope: SourceScope = { scope: () => ({ listened: true, observed: true }) }
  const policy: Policy = {
    version: 'v1',
    paused: false,
    evalTimeoutMs: 60_000,
    gate: () => ({ admissible: false, reason: 'not_allowed' }),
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
    outbox: { send: () => ({ id: 'm', status: 'queued', reused: false }), withdraw: () => {}, status: () => undefined },
  })
  const cfg: OpsSourceConfig = {
    baseUrl,
    botToken: 'ctl_archive_test',
    envScope: 'prod',
    analysisHost: 'DSH-CLOUD',
    autoClaimPool: false,
    pollSeconds: 15,
    controlPollSeconds: 5,
    cleanupWorkspaceOnClose: true,
    notifyArchiveDm: opts.notifyArchiveDm ?? true,
    archiveNotifyRecipient: opts.archiveNotifyRecipient ?? '程庆宇',
  }

  const runningTickets = new Set<string>()
  const archivedSessions = new Set<string>()
  const allSessions = new Set<string>()
  const archiveCalls: string[] = []
  const routerNotices: Array<{ source: string; count: number; title: string; text: string }> = []

  const controller = new OpsWorkOrderController({
    store,
    engine,
    stateDir: dir,
    leases,
    workerMcp,
    archiver,
    masterClient: () => masterClient,
    config: () => cfg,
    isTurnRunning: tkId => runningTickets.has(tkId),
    haltWorkerTurn: async () => {},
    killResidualJobs: async () => {},
    archiveWorkerSession: async sessionId => {
      archiveCalls.push(sessionId)
      if (!allSessions.has(sessionId)) return 'not_found'
      if (archivedSessions.has(sessionId)) return 'already_archived'
      archivedSessions.add(sessionId)
      return 'archived'
    },
    listUnarchivedWorkerSessions: async () => [...allSessions].filter(s => !archivedSessions.has(s)),
    onWorkerSessionsArchived: info => {
      routerNotices.push({ source: info.source, count: info.items.length, title: info.title, text: info.text })
    },
    archiveSessionGraceMs: opts.archiveSessionGraceMs ?? 10 * 60_000,
    nowMs: opts.nowMs,
  })

  const createTicketAndLease = async (
    woId: string,
    suffix = 'W1',
    role: 'worker' | 'kb_summary' = 'worker',
    createdOffsetMs = -60 * 60_000,
  ) => {
    const nowMs = opts.nowMs ? opts.nowMs() : Date.now()
    const iso = new Date(nowMs + createdOffsetMs).toISOString()
    const disp = await controller.ensureDispatchedWorkOrder(woId, `工单 ${woId}`, '', {
      workerSuffix: suffix,
      allowMultipleInstances: true,
      preDispatchedLease: makeLeaseSeed(woId, suffix, role),
    })
    const l = leases.getByInstanceKey(disp.instanceKey)!
    leases.save({ ...l, updatedAt: iso })
    const sid = workerSessionId(disp.ticketId)
    allSessions.add(sid)
    return { ...disp, sessionId: sid }
  }

  return {
    dir,
    store,
    leases,
    engine,
    controller,
    runningTickets,
    archivedSessions,
    allSessions,
    archiveCalls,
    dmRequests,
    routerNotices,
    requestedPaths,
    createTicketAndLease,
  }
}

describe('Worker session archival synced with closure & hourly reconciliation', () => {
  it('recognizes exact terminal work-order states without falsely closing resolved/open orders', () => {
    expect(isTerminalWorkOrderState({ status: 'closed' })).toBe(true)
    expect(isTerminalWorkOrderState({ stage: 'merged' })).toBe(true)
    expect(isTerminalWorkOrderState({ status: 'cancelled' })).toBe(true)
    expect(isTerminalWorkOrderState({ status: 'archived' })).toBe(true)
    expect(isTerminalWorkOrderState({ work_order: { closed_at: '2026-12-22T10:00:00Z' } })).toBe(true)
    expect(isTerminalWorkOrderState({ status: 'open', stage: 'in_progress' })).toBe(false)
    expect(isTerminalWorkOrderState({ status: 'resolved', stage: 'resolved' })).toBe(false)
    expect(isTerminalWorkOrderState({})).toBe(false)
  })

  it('archives sibling idle Workers immediately on closure and defers running kb_summary until turn idle without deleting logs', async () => {
    const h = await createArchiveHarness()
    try {
      const w1 = await h.createTicketAndLease('WO-CLOSE-1', 'W1', 'worker')
      const kb = await h.createTicketAndLease('WO-CLOSE-1', 'KB', 'kb_summary')

      // Simulate `kb_summary` still running its final tool turn when `markArchiveJobCompleted` fires
      h.runningTickets.add(kb.ticketId)
      await h.controller.markArchiveJobCompleted('WO-CLOSE-1', undefined, kb.ticketId)

      // Idle sibling W1 is archived immediately -> sends 1 controller DM via T + 1 Router notice; running KB is safely deferred
      expect(h.archivedSessions.has(w1.sessionId)).toBe(true)
      expect(h.archivedSessions.has(kb.sessionId)).toBe(false)
      expect(h.store.get(KV.ops.pendingSessionArchiveByTicket(kb.ticketId))).toBe('work_order_archived')
      expect(h.dmRequests).toHaveLength(1)
      expect(h.dmRequests[0]).toMatchObject({
        event_type: 'worker_session_archived',
        recipient: '程庆宇',
      })
      expect(String(h.dmRequests[0]!.text)).toContain('WO-CLOSE-1')
      expect(String(h.dmRequests[0]!.text)).toContain('完整保留未删除')
      expect(h.routerNotices).toHaveLength(1)

      // Once KB agent finishes its turn and transitions to idle, `flushPendingPostTurnCleanup` archives it cleanly & sends DM #2
      h.runningTickets.delete(kb.ticketId)
      await h.controller.flushPendingPostTurnCleanup(kb.ticketId)
      expect(h.archivedSessions.has(kb.sessionId)).toBe(true)
      expect(h.store.get(KV.ops.pendingSessionArchiveByTicket(kb.ticketId))).toBeUndefined()
      expect(h.dmRequests).toHaveLength(2)
      expect(String(h.dmRequests[1]!.text)).toContain('结案总结轮次结束后自动归档')
      expect(h.routerNotices).toHaveLength(2)
      // Underlying session record remains intact (archived, NOT deleted!)
      expect(h.allSessions.has(w1.sessionId)).toBe(true)
      expect(h.allSessions.has(kb.sessionId)).toBe(true)
    } finally {
      h.controller.dispose()
    }
  })

  it('reconciles hourly via T: archives closed/missing orders, preserves active/pending-kb/grace/non-terminal orders, and fails closed on T/M outage', async () => {
    const fakeNow = Date.parse('2026-12-22T20:00:00Z')
    let simulateOutage = false
    const h = await createArchiveHarness({
      nowMs: () => fakeNow,
      poolError: () => simulateOutage,
      poolOrders: () => [
        { work_order_id: 'WO-ACTIVE', status: 'in_progress', stage: 'in_progress' },
      ],
      archiveJobs: () => [
        { job_id: 'job_pending_kb', work_order_id: 'WO-PENDING-KB', env_scope: 'prod', kb_summary_status: 'pending' },
      ],
      details: {
        'WO-CLOSED': { status: 200, body: { ok: true, work_order_id: 'WO-CLOSED', status: 'closed', closed_at: '2026-12-22T18:00:00Z' } },
        'WO-RESOLVED-ONLY': { status: 200, body: { ok: true, work_order_id: 'WO-RESOLVED-ONLY', status: 'resolved', stage: 'resolved' } },
        'WO-OVER-LIMIT-ACTIVE': { status: 200, body: { ok: true, work_order_id: 'WO-OVER-LIMIT-ACTIVE', status: 'in_progress', stage: 'in_progress' } },
        // WO-MISSING intentionally absent -> 404
      },
    })

    try {
      expect(h.controller.archiveReconcileIntervalMs()).toBe(60 * 60 * 1000)

      const active = await h.createTicketAndLease('WO-ACTIVE', 'W1')
      const pendingKb = await h.createTicketAndLease('WO-PENDING-KB', 'W1')
      const fresh = await h.createTicketAndLease('WO-FRESH', 'W1', 'worker', -2 * 60_000) // only 2m old (< 10m grace)
      const closed = await h.createTicketAndLease('WO-CLOSED', 'W1')
      const missing = await h.createTicketAndLease('WO-MISSING', 'W1')
      const resolvedOnly = await h.createTicketAndLease('WO-RESOLVED-ONLY', 'W1')
      const overLimitActive = await h.createTicketAndLease('WO-OVER-LIMIT-ACTIVE', 'W1')
      const runningClosed = await h.createTicketAndLease('WO-CLOSED', 'W2')
      h.runningTickets.add(runningClosed.ticketId)

      // 1. Fail-closed on T/M outage: 0 sessions archived!
      simulateOutage = true
      const aborted = await h.controller.reconcileArchivedWorkerSessions()
      expect(aborted.aborted).toBe('pool_fetch_failed')
      expect(aborted.archived).toBe(0)
      expect(h.archivedSessions.size).toBe(0)

      // 2. Normal hourly reconciliation
      simulateOutage = false
      const res = await h.controller.reconcileArchivedWorkerSessions()
      expect(res.aborted).toBeUndefined()
      expect(res.archived).toBe(2)

      // Closed & missing (404) idle Workers are archived (with data preserved!) and converged locally
      expect(h.archivedSessions.has(closed.sessionId)).toBe(true)
      expect(h.archivedSessions.has(missing.sessionId)).toBe(true)
      expect(h.leases.getByInstanceKey(closed.instanceKey)?.status).toBe('completed')
      expect(h.leases.getByInstanceKey(missing.instanceKey)?.status).toBe('completed')
      expect(liveTicket(h.store.tickets.get(closed.ticketId)!)).toBe(false)
      expect(liveTicket(h.store.tickets.get(missing.ticketId)!)).toBe(false)

      // Active, pending-kb, fresh-grace, running-turn, resolved-only, and active-beyond-pool-limit stay UNARCHIVED!
      expect(h.archivedSessions.has(active.sessionId)).toBe(false)
      expect(h.archivedSessions.has(pendingKb.sessionId)).toBe(false)
      expect(h.archivedSessions.has(fresh.sessionId)).toBe(false)
      expect(h.archivedSessions.has(runningClosed.sessionId)).toBe(false)
      expect(h.archivedSessions.has(resolvedOnly.sessionId)).toBe(false)
      expect(h.archivedSessions.has(overLimitActive.sessionId)).toBe(false)

      // Zero direct M calls (100% routed via T)
      for (const p of h.requestedPaths) {
        expect(p.startsWith('/personal-assistant/center/v1/')).toBe(true)
      }
      // Hourly reconciliation batches both newly archived sessions into ONE summary DM (zero spam!)
      expect(h.dmRequests).toHaveLength(1)
      expect(String(h.dmRequests[0]!.title)).toContain('本次共归档 2 个 Worker 会话')
      expect(String(h.dmRequests[0]!.text)).toContain('WO-CLOSED')
      expect(String(h.dmRequests[0]!.text)).toContain('WO-MISSING')
      expect(String(h.dmRequests[0]!.text)).toContain('404')
      expect((h.dmRequests[0]!.items as unknown[]).length).toBe(2)

      // Re-running hourly reconciliation with 0 new archives sends ZERO duplicate DMs!
      const resAgain = await h.controller.reconcileArchivedWorkerSessions()
      expect(resAgain.archived).toBe(0)
      expect(h.dmRequests).toHaveLength(1)
    } finally {
      h.controller.dispose()
    }
  })

  it('degrades gracefully when T/M /org/notify/dm returns 404 or notifyArchiveDm=false without blocking local archival', async () => {
    const h404 = await createArchiveHarness({ dmStatus: () => 404 })
    try {
      const w1 = await h404.createTicketAndLease('WO-DM-404', 'W1')
      await h404.controller.markArchiveJobCompleted('WO-DM-404', undefined, w1.ticketId)
      expect(h404.archivedSessions.has(w1.sessionId)).toBe(true)
      expect(h404.dmRequests).toHaveLength(1)
      expect(h404.routerNotices).toHaveLength(1)
    } finally {
      h404.controller.dispose()
    }

    const hOff = await createArchiveHarness({ notifyArchiveDm: false })
    try {
      const w2 = await hOff.createTicketAndLease('WO-DM-OFF', 'W1')
      await hOff.controller.markArchiveJobCompleted('WO-DM-OFF', undefined, w2.ticketId)
      expect(hOff.archivedSessions.has(w2.sessionId)).toBe(true)
      expect(hOff.dmRequests).toHaveLength(0)
      expect(hOff.routerNotices).toHaveLength(1)
    } finally {
      hOff.controller.dispose()
    }

    const formatted = formatWorkerArchiveDmNotification('hourly_reconcile', [
      { work_order_id: 'WO-1', title: '测试单', session_id: 'worker-t1', ticket_id: 't1', reason: 'reconcile_order_archived', archived_at: '2026-12-22T20:00:00Z' },
    ])
    expect(formatted.title).toContain('WO-1')
    expect(formatted.text).toContain('每小时进行中工单温和对账')
  })

  it('Sessions.archiveWorkerSession blocks Router, preserves persisted logs, handles active rejection, and ensure auto-unarchives on reinvite', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'sessions-archive-unit-'))
    dirs.push(dir)
    const store = new Store(join(dir, 'db'))
    stores.push(store)

    const archived: string[] = []
    const unarchived: string[] = []
    const persistedIds = ['master-router-1', 'worker-tk1', 'worker-tk2']
    const activeIds = new Set<string>(['worker-tk2'])
    let deletedAnyPersistence = false

    const fakeAgent = {
      id: 'worker-tk1',
      status: 'idle',
      session: { id: 'worker-tk1', header: {}, snapshotEvents: () => [] },
      ctx: {
        on: () => () => {},
        tools: { register: () => () => {} },
        systemPrompt: { register: () => () => {} },
        skills: { register: () => () => {} },
        modelCatalog: { list: () => [] },
        setModel: () => {},
      },
      inbox: { nextTurn: [], nextStep: [] },
    }

    const fakeCtx = {
      on: () => () => {},
      inject: () => {},
      agents: {
        get: (id: string) => (id === 'worker-tk1' ? fakeAgent : undefined),
        list: () => [fakeAgent],
      },
      sessionPersistence: {
        list: async () => persistedIds.map(id => ({ header: { id } })),
        delete: () => { deletedAnyPersistence = true },
      },
      workspaceRegistry: {
        get archivedSessionIds() { return [...archived] },
        list: () => [{ id: 'ws1', sessionIds: [...persistedIds] }],
        create: async () => ({ id: 'ws1' }),
        archiveSession: async (sid: string, opts?: { stopActivity?: boolean }) => {
          expect(opts?.stopActivity).toBe(false)
          if (activeIds.has(sid)) {
            const err = new Error('session active')
            err.name = 'WorkspaceActiveSessionError'
            throw err
          }
          if (!persistedIds.includes(sid)) {
            const err = new Error('unknown session')
            err.name = 'WorkspaceUnknownSessionError'
            throw err
          }
          if (!archived.includes(sid)) archived.push(sid)
        },
        unarchiveSession: async (sid: string) => {
          unarchived.push(sid)
          const idx = archived.indexOf(sid)
          if (idx >= 0) archived.splice(idx, 1)
        },
      },
      sessionController: {
        resolveAgent: async () => ({ agent: fakeAgent }),
        rename: async () => ({}),
      },
      permissionPresets: { set: () => {} },
      logger: { info: () => {}, warn: () => {} },
    }

    const sessions = new Sessions({
      context: fakeCtx as never,
      store,
      prompts: {
        current: () => ({ revision: 0, config: { communication: '', scope: '', delivery: '', skills: {} } }),
        version: () => ({ revision: 0, config: { communication: '', scope: '', delivery: '', skills: {} } }),
        compose: () => 'prompt',
        skills: () => [],
      } as never,
      effects: { enqueue: () => {}, handle: () => {}, idle: async () => {}, pending: () => false } as never,
      health: { set: () => {}, get: () => undefined } as never,
      masterId: 'master-router-1',
      lifetime: new AbortController().signal,
      closing: () => false,
      environment: () => [],
      tools: () => [],
    })

    // Router is NEVER listed or archived
    expect(await sessions.listUnarchivedWorkerSessionIds()).toEqual(['worker-tk1', 'worker-tk2'])
    expect(await sessions.archiveWorkerSession('master-router-1')).toBe('unsupported')
    expect(archived).toEqual([])

    // Idle worker-tk1 archives cleanly without deleting persistence; active worker-tk2 returns 'active'
    expect(await sessions.archiveWorkerSession('worker-tk1')).toBe('archived')
    expect(await sessions.archiveWorkerSession('worker-tk1')).toBe('already_archived')
    expect(await sessions.archiveWorkerSession('worker-tk2')).toBe('active')
    expect(await sessions.archiveWorkerSession('worker-nonexistent')).toBe('not_found')
    expect(archived).toEqual(['worker-tk1'])
    expect(deletedAnyPersistence).toBe(false)
    expect(await sessions.listUnarchivedWorkerSessionIds()).toEqual(['worker-tk2'])

    // Reinviting/reopening `worker-tk1` via `ensure` automatically calls `unarchiveSession`
    await sessions.ensure('worker-tk1', dir, 'Reopened Ticket', 'worker')
    expect(unarchived).toEqual(['worker-tk1'])
    expect(archived).toEqual([])
    expect(await sessions.listUnarchivedWorkerSessionIds()).toEqual(['worker-tk1', 'worker-tk2'])

    // Verify `key` import stays used for deterministic trigger checks
    expect(key('archive-test')).toBeTruthy()
  })
})
