/**
 * U2-to-D #21 Unified Agent Cross-End Contract v1.2 Verification Suite (21-01..21-05, 21-07).
 *
 * Directly loads the authoritative machine-readable contract fixture
 * (`21-统一Agent跨端契约样例v1.2.json`, falling back to identical bundled `tests/fixtures/21-contract-v1.2.json`)
 * and exercises REAL `OpsApiClient`, `WorkerLeaseManager`, `WorkerMcpSessionManager`, `OpsWorkOrderController`,
 * `Engine`, and `Store` over loopback HTTP transport with isolated demo data.
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { Store } from '../src/app/store.ts'
import { opsWorkerTools } from '../src/app/tools/ops-worker.ts'
import { Engine, type Policy, type SourceScope } from '../src/core/index.ts'
import { ticketExecution } from '../src/executor/dsh.ts'
import { KV } from '../src/kv.ts'
import { extractControlEvent, OpsApiClient, OpsApiError } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { leaseKeyOf, WorkerLeaseManager } from '../src/ops/leases.ts'
import { normalizeContextCursor, WorkerMcpSessionManager } from '../src/ops/worker-mcp.ts'
import { OpsWorkOrderController, type OpsSourceConfig } from '../src/sources/ops.ts'

const WORKSPACE_FIXTURE_PATH = resolve(import.meta.dirname, '../../设计稿/Dot个人助手/21-统一Agent跨端契约样例v1.2.json')
const BUNDLED_FIXTURE_PATH = resolve(import.meta.dirname, 'fixtures/21-contract-v1.2.json')
const ACTIVE_FIXTURE_PATH = existsSync(WORKSPACE_FIXTURE_PATH) ? WORKSPACE_FIXTURE_PATH : BUNDLED_FIXTURE_PATH

const CONTRACT = JSON.parse(readFileSync(ACTIVE_FIXTURE_PATH, 'utf8')) as Record<string, any>

function countOccurrences(haystack: string, needle: string): number {
  if (!needle) return 0
  let count = 0
  let pos = 0
  while (true) {
    const idx = haystack.indexOf(needle, pos)
    if (idx < 0) break
    count++
    pos = idx + needle.length
  }
  return count
}

function makeOrderRelease(id = 'rel_order_21') {
  return {
    release_id: id,
    name: '工单协作固定能力',
    version: '1.2',
    source: 'order' as const,
    tools: [
      'ops_list_order_machines',
      'ops_request_machine_access',
      'ops_release_machine_access',
      'ops_report_progress',
    ],
  }
}

describe('U2-to-D #21 Unified Agent v1.2 Contract Acceptance (21-01..21-05, 21-07)', () => {
  const dirs: string[] = []
  const stores: Store[] = []
  const servers: Array<ReturnType<typeof createServer>> = []

  afterEach(async () => {
    for (const s of stores.splice(0)) s.close()
    for (const srv of servers.splice(0)) await new Promise<void>(r => srv.close(() => r()))
    for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true })
  })

  async function createContractHarness(routeHandler: (ctx: {
    method: string
    url: URL
    token: string
    body: Record<string, unknown>
    rawBody: string
    req: IncomingMessage
    res: ServerResponse
  }) => void | Promise<void>) {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-ops-v12-21-'))
    dirs.push(dir)
    const store = new Store(join(dir, 'orchestrator.sqlite'))
    stores.push(store)

    const srv = createServer(async (req, res) => {
      const chunks: Buffer[] = []
      for await (const c of req) chunks.push(c as Buffer)
      const rawBody = Buffer.concat(chunks).toString('utf8')
      let body: Record<string, unknown> = {}
      if (rawBody.trim()) {
        try { body = JSON.parse(rawBody) as Record<string, unknown> } catch { body = {} }
      }
      const url = new URL(req.url ?? '/', 'http://127.0.0.1')
      const token = String(req.headers['authorization'] ?? '').replace(/^Bearer\s+/i, '').trim() || String(req.headers['x-bot-token'] ?? '')
      await routeHandler({ method: req.method ?? 'GET', url, token, body, rawBody, req, res })
    })
    servers.push(srv)
    await new Promise<void>(resolveReady => srv.listen(0, '127.0.0.1', resolveReady))
    const port = (srv.address() as { port: number }).port
    const baseUrl = `http://127.0.0.1:${port}/personal-assistant/center/v1`

    const masterClient = new OpsApiClient({
      baseUrl,
      token: 'opsbot_demo_master_21',
      envScope: 'demo',
      analysisHost: 'DSH-DEMO-21',
      timeoutMs: 5_000,
    })
    const leases = new WorkerLeaseManager(store, () => masterClient)
    const workerMcp = new WorkerMcpSessionManager(store, leases)
    const archiver = new ContextArchiver({ agents: { get: () => undefined }, sessionController: { inspect: async () => ({ events: [] }) } } as never, leases)

    const started: string[] = []
    const delivered: Array<{ ticketId: string; triggerId: string; text: string }> = []
    const activeTurns = new Set<string>()
    const halted: Array<{ ticketId: string; reason: string }> = []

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
        start: t => {
          started.push(t.id)
          const latest = t.inputs.at(-1)
          const triggerId = latest?.kind === 'trigger' ? latest.triggerId : ''
          const text = triggerId ? (store.triggers.get(triggerId)?.text ?? '') : ''
          delivered.push({ ticketId: t.id, triggerId, text })
          activeTurns.add(t.id)
        },
        deliver: t => {
          const latest = t.inputs.at(-1)
          const triggerId = latest?.kind === 'trigger' ? latest.triggerId : ''
          const text = triggerId ? (store.triggers.get(triggerId)?.text ?? '') : ''
          delivered.push({ ticketId: t.id, triggerId, text })
          activeTurns.add(t.id)
        },
        stop: () => {},
      },
      prepareTicket: (ticket, outcome) => ({ ...ticket, execution: ticketExecution(ticket, outcome, store.settings(), dir) }),
      outbox: { send: () => ({ id: 'm', status: 'queued', reused: false }), withdraw: () => {}, status: () => undefined },
    })

    const cfg: OpsSourceConfig = {
      baseUrl,
      botToken: 'opsbot_demo_master_21',
      envScope: 'demo',
      analysisHost: 'DSH-DEMO-21',
      autoClaimPool: false,
      pollSeconds: 15,
      controlPollSeconds: 5,
      cleanupWorkspaceOnClose: true,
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
      isTurnRunning: id => activeTurns.has(id),
      haltWorkerTurn: async (ticketId, reason) => { halted.push({ ticketId, reason }); activeTurns.delete(ticketId) },
      killResidualJobs: async () => {},
    })

    const makeTools = (ticketId: string) => {
      const ticket = store.tickets.get(ticketId)!
      const list = opsWorkerTools({
        leases,
        workerMcp,
        archiver,
        stateDir: dir,
        cleanupWorkspaceOnClose: () => true,
        onKnowledgeSummarySubmitted: (woId, tid, cleanupDir) => controller.markArchiveJobCompleted(woId, cleanupDir, tid),
      }, ticket)
      return new Map(list.map(t => [t.name, t]))
    }

    return { dir, store, baseUrl, masterClient, leases, workerMcp, archiver, engine, controller, started, delivered, activeTurns, halted, makeTools }
  }

  function sendJson(res: ServerResponse, status: number, payload: unknown): void {
    res.writeHead(status, { 'Content-Type': 'application/json' })
    res.end(JSON.stringify(payload))
  }

  function mcpTextOk(id: unknown, payload: Record<string, unknown>) {
    return {
      jsonrpc: '2.0',
      id,
      result: {
        content: [{ type: 'text', text: JSON.stringify(payload) }],
      },
    }
  }

  function mcpTextErr(id: unknown, code: string, message: string, extra: Record<string, unknown> = {}) {
    return {
      jsonrpc: '2.0',
      id,
      result: {
        isError: true,
        content: [{ type: 'text', text: JSON.stringify({ ok: false, code, message, ...extra }) }],
      },
    }
  }

  it('21-01: matches 21-01.pages query strictly (tasks_after_id=0->50, 2 requests, 65 unique tasks, SSE overlap dedup, 0 claims before workspace, stalled detection, invariant identity guard)', async () => {
    expect(CONTRACT.document).toBe('21')
    expect(CONTRACT.version).toBe('1.2')
    const f2101 = CONTRACT['21-01']
    const recordedQueries: Array<Record<string, string>> = []
    const claimCalls: Array<Record<string, unknown>> = []
    let mode: 'pages' | 'stalled' | 'http503' | 'stale_hold_page' = 'pages'

    const h = await createContractHarness(({ url, body, res }) => {
      if (url.pathname.endsWith('/org/control-state')) {
        const queryObj: Record<string, string> = {}
        for (const [k, v] of url.searchParams.entries()) queryObj[k] = v
        recordedQueries.push(queryObj)

        // Strictly forbid deprecated query parameter names
        expect(url.searchParams.has('tasks_cursor')).toBe(false)
        expect(url.searchParams.has('after_delivery_id')).toBe(false)
        expect(url.searchParams.has('tasks_offset')).toBe(false)
        expect(Object.keys(queryObj).sort()).toEqual(['env_scope', 'tasks_after_id', 'tasks_limit'])

        if (mode === 'http503') {
          res.writeHead(503, { 'Content-Type': 'text/plain' })
          res.end('service unavailable')
          return
        }
        if (mode === 'stalled') {
          return sendJson(res, 200, {
            ok: true,
            env_scope: 'demo',
            hub_instance_id: 'hub_demo',
            controller_id: 'bot:resolver',
            runs: [],
            pending_commands: [],
            worker_holds: [],
            pending_worker_tasks: [],
            pending_worker_tasks_next_cursor: 0,
            pending_worker_tasks_has_more: true,
            pending_worker_tasks_total: 65,
          })
        }
        if (mode === 'stale_hold_page') {
          // Older page belonging to run_7 / ins_1 / lease_7 MUST NOT overwrite run_8 / ins_2 / lease_8!
          return sendJson(res, 200, {
            ...f2101.pages[0].response,
            pending_worker_tasks: [],
            pending_worker_tasks_next_cursor: 65,
            pending_worker_tasks_has_more: false,
          })
        }

        const afterId = Number(url.searchParams.get('tasks_after_id'))
        const page = f2101.pages.find((p: any) => p.request.query.tasks_after_id === afterId)
        expect(page).toBeDefined()
        expect(Number(url.searchParams.get('tasks_limit'))).toBe(page.request.query.tasks_limit)
        expect(url.searchParams.get('env_scope')).toBe(page.request.query.env_scope)
        return sendJson(res, 200, page.response)
      }

      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const toolName = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        if (toolName === 'get_task') {
          return sendJson(res, 200, mcpTextOk(body.id, { task_ref: args.task_ref, revision: args.revision, state: 'queued', trigger_reason: 'direct_mention' }))
        }
        if (toolName === 'claim_task') {
          claimCalls.push(args)
          return sendJson(res, 200, mcpTextOk(body.id, { claimed: true, task_ref: args.task_ref }))
        }
        if (toolName === 'get_context') {
          return sendJson(res, 200, mcpTextOk(body.id, {
            work_order_id: 'WO-DEMO-101',
            run_id: 'run_7',
            messages: [],
            next_cursor: '1',
            has_more: false,
            current_hold: null,
            catalog: { revision: 'cat_1', unchanged: false, items: [makeOrderRelease()] },
          }))
        }
      }
      return sendJson(res, 200, { ok: true })
    })

    // Register W1 from 21-01.pages[0].response.worker_holds[0]
    const w1Snap = f2101.pages[0].response.worker_holds[0]
    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', '21-01 分页对账', 'W1', {
      workerSuffix: 'W1',
      instanceId: w1Snap.instance_id,
      preDispatchedLease: { ...w1Snap, worker_token_once: 'opsworker_demo_2101_w1' },
    })

    // Remove real disk workspace directory (ticketId STILL exists!) -> MUST NOT claim (`claims_before_workspace: 0`)!
    const w1Dir = h.store.tickets.get(d1.ticketId)!.execution!.directory!
    rmSync(w1Dir, { recursive: true, force: true })

    // 1) SSE overlap (`WO_TASK_51` / `evt_at_51`) arrives BEFORE paginated catch-up
    const sseOverlapEnv = extractControlEvent({
      id: '51',
      event: f2101.sse_overlap.event,
      payload: f2101.sse_overlap.data,
    })
    await h.controller.handleControlEvent(sseOverlapEnv)
    expect(claimCalls).toHaveLength(0)

    // 2) Master catch-up reads EXACT 2 pages (`tasks_after_id=0` -> `tasks_after_id=50`, stops at `has_more=false` even with `next_cursor=65`!)
    const catchup = await h.controller.reconcileMasterPendingTasks()
    expect(recordedQueries).toEqual([
      { env_scope: 'demo', tasks_after_id: '0', tasks_limit: '50' },
      { env_scope: 'demo', tasks_after_id: '50', tasks_limit: '50' },
    ])
    expect(catchup.pages).toBe(f2101.expected.request_count)
    expect(claimCalls).toHaveLength(f2101.expected.claims_before_workspace)
    expect(h.started).toHaveLength(0)

    const inbox = h.workerMcp.getTaskInbox(d1.instanceKey)
    expect(inbox).toHaveLength(f2101.expected.unique_tasks)
    // Verify WO_TASK_51 deduplicated cleanly across SSE + pagination (appears strictly ONCE!)
    expect(inbox.filter(i => i.taskRef === 'WO_TASK_51')).toHaveLength(1)
    expect(h.store.get(KV.ops.masterTasksCursorByEnv('demo|bot:resolver'))).toBe(65)

    // 3) Create real workspace directory -> now claims & hands off WO_TASK_1 ONCE (no duplicate handoffs!)
    mkdirSync(w1Dir, { recursive: true })
    await h.controller.processPendingInboxTasks(d1.instanceKey)
    expect(claimCalls).toHaveLength(1)
    expect(claimCalls[0]!.task_ref).toBe('WO_TASK_1')
    expect(h.started).toHaveLength(1)
    expect(h.workerMcp.getInboxTask(d1.instanceKey, 'WO_TASK_1', 1)).toMatchObject({
      state: 'dispatched',
      executorTriggerId: expect.any(String),
    })

    // 4) Stalled pagination (`has_more=true` with empty/non-advancing page) reports `pagination_stalled` and keeps prior cursor 65!
    mode = 'stalled'
    const stalledRes = await h.controller.reconcileMasterPendingTasks()
    expect(stalledRes.stalled).toBe(true)
    expect(stalledRes.error).toBe('pagination_stalled')
    expect(stalledRes.pages).toBe(1)
    expect(h.store.get(KV.ops.masterTasksCursorByEnv('demo|bot:resolver'))).toBe(65)

    // 5) HTTP failure MUST propagate explicitly (never swallowed as empty success!)
    mode = 'http503'
    await expect(h.controller.reconcileMasterPendingTasks()).rejects.toThrow(OpsApiError)

    // 6) Invariant identity guard: older page (`run_7 / ins_1 / lease_7`) MUST NOT overwrite newer instance (`run_8 / ins_2 / lease_8`)!
    const newerLease = h.leases.registerDispatchedLease('WO-DEMO-101', d1.ticketId, 'worker', {
      ...CONTRACT['21-04'].dispatch_response_subset,
      lease_revision: 3,
      run_revision: 9,
      worker_token_once: 'opsworker_demo_2101_run8',
    })
    mode = 'stale_hold_page'
    await h.controller.reconcileMasterPendingTasks()
    const afterStale = h.leases.getByInstanceKey(leaseKeyOf(newerLease))!
    expect(afterStale.runId).toBe('run_8')
    expect(afterStale.instanceId).toBe('ins_2')
    expect(afterStale.leaseId).toBe('lease_8')
    expect(afterStale.leaseRevision).toBe(3)
    expect(afterStale.runRevision).toBe(9)
  })

  it('21-02: processes raw 21-02 control events through real dispatcher (pause ACK fail->retry, work.paused 0 ACK, work.resumed/agent.resumed idle 0 wakes, next @ 1 wake, previous_hold_id isolated release)', async () => {
    const f2102 = CONTRACT['21-02']
    const ackRequests: Array<{ runId: string; body: Record<string, unknown> }> = []
    let failNextAck = true

    const h = await createContractHarness(({ url, body, res }) => {
      if (url.pathname.endsWith('/org/control-state')) {
        return sendJson(res, 200, {
          ok: true, env_scope: 'demo', hub_instance_id: 'hub_demo', controller_id: 'bot:resolver',
          runs: [], pending_commands: [], worker_holds: [],
          pending_worker_tasks: [], pending_worker_tasks_next_cursor: 0, pending_worker_tasks_has_more: false, pending_worker_tasks_total: 0,
        })
      }
      if (url.pathname.endsWith('/org/ack-control')) {
        ackRequests.push({ runId: String(body.run_id ?? 'run_7'), body })
        if (failNextAck) {
          failNextAck = false
          return sendJson(res, 503, { ok: false, code: 'upstream_timeout', message: 'ack failed transiently' })
        }
        return sendJson(res, 200, { ok: true, confirmed: true, command_id: body.command_id })
      }
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const toolName = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        if (toolName === 'get_task') {
          return sendJson(res, 200, mcpTextOk(body.id, { task_ref: args.task_ref, revision: args.revision, state: 'queued', trigger_reason: 'direct_mention' }))
        }
        if (toolName === 'claim_task') {
          return sendJson(res, 200, mcpTextOk(body.id, { claimed: true, task_ref: args.task_ref }))
        }
        if (toolName === 'get_context') {
          return sendJson(res, 200, mcpTextOk(body.id, {
            work_order_id: 'WO-DEMO-101', run_id: 'run_7', messages: [], next_cursor: '18', has_more: false,
            current_hold: null, catalog: { revision: 'cat_2', unchanged: false, items: [makeOrderRelease()] },
          }))
        }
      }
      return sendJson(res, 200, { ok: true })
    })

    const w1Orig = { ...CONTRACT['21-04'].original, worker_token_once: 'opsworker_demo_2102_w1' }
    const w2Orig = {
      ...CONTRACT['21-04'].original,
      actor_id: 'worker:WO-DEMO-101:W2',
      agent_id: 'ag_w2',
      instance_id: 'ins_w2',
      run_id: 'run_w2',
      lease_id: 'lease_w2',
      worker_suffix: 'W2',
      worker_token_once: 'opsworker_demo_2102_w2',
    }
    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', '21-02 控制流', 'W1', {
      workerSuffix: 'W1', instanceId: 'ins_1', allowMultipleInstances: true, preDispatchedLease: w1Orig,
    })
    const d2 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', '21-02 控制流', 'W2', {
      workerSuffix: 'W2', instanceId: 'ins_w2', allowMultipleInstances: true, preDispatchedLease: w2Orig,
    })
    h.leases.updateMachineHoldByKey(d1.instanceKey, {
      holdId: 'hold_A', holdRevision: 1, machineKey: 'demo_A', machine: 'demo_A', appId: 'pyccd', permissions: ['READ'], status: 'active', activationState: 'active',
    }, 1)
    h.leases.updateMachineHoldByKey(d2.instanceKey, {
      holdId: 'hold_B', holdRevision: 1, machineKey: 'demo_B', machine: 'demo_B', appId: 'pyccd', permissions: ['READ'], status: 'active', activationState: 'active',
    }, 1)

    // 1) Pause command (`agent.pause`, `cmd_5`) with first ACK failing (HTTP 503):
    const pauseCmdEnv = extractControlEvent({ id: '1', event: f2102.command.event, payload: f2102.command.data })
    await h.controller.handleControlEvent(pauseCmdEnv)
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.status).toBe('paused')
    expect(ackRequests).toHaveLength(1)
    expect(ackRequests[0]!.body).toMatchObject({
      status: 'paused',
      command_id: 'cmd_5',
      ask_division: true,
    })
    expect(String(ackRequests[0]!.body.done_summary ?? '').length).toBeGreaterThan(0)
    expect(String(ackRequests[0]!.body.current_progress ?? '').length).toBeGreaterThan(0)
    expect(String(ackRequests[0]!.body.remaining_items ?? '').length).toBeGreaterThan(0)
    expect(String(ackRequests[0]!.body.blockers ?? '').length).toBeGreaterThan(0)
    expect(String(ackRequests[0]!.body.suggestion ?? '').length).toBeGreaterThan(0)
    // MUST NOT commit ack on error (`ack_committed_on_error: false`)!
    expect(h.controller.isCommandAcked(d1.instanceKey, 'cmd_5')).toBe(f2102.expected.ack_committed_on_error)
    expect(h.controller.getPendingControlAcks(d1.instanceKey)).toHaveLength(1)
    expect(h.controller.getPendingControlAcks(d1.instanceKey)[0]!.commandId).toBe('cmd_5')

    // Retry ACK -> succeeds and commits!
    const confirmed = await h.controller.retryPendingControlAcks(d1.instanceKey)
    expect(confirmed).toBe(1)
    expect(ackRequests).toHaveLength(2)
    expect(h.controller.isCommandAcked(d1.instanceKey, 'cmd_5')).toBe(true)
    expect(h.controller.getPendingControlAcks(d1.instanceKey)).toHaveLength(0)

    // 2) Control fact `work.paused` (`control_only: true, wake_allowed: false`): 0 extra ACKs, 0 wakes!
    const acksBeforeFact = ackRequests.length
    await h.controller.handleControlEvent(extractControlEvent({ id: '2', event: f2102.paused.event, payload: f2102.paused.data }))
    expect(ackRequests).toHaveLength(acksBeforeFact)
    expect(h.started).toHaveLength(f2102.expected.wake_on_control)

    // 3) Control fact `work.resumed` (idle) AND compat `agent.resumed` mapping: 0 wakes!
    await h.controller.handleControlEvent(extractControlEvent({ id: '3', event: f2102.resumed.event, payload: f2102.resumed.data }))
    expect(h.leases.getByInstanceKey(d1.instanceKey)).toMatchObject({ status: 'active', runRevision: 6 })
    expect(h.started).toHaveLength(f2102.expected.wake_on_control)
    expect(h.delivered).toHaveLength(f2102.expected.wake_on_control)

    // Also verify legacy `agent.resumed` maps to `work.resumed` with 0 wakes!
    await h.controller.handleControlEvent(extractControlEvent({
      id: '3b',
      event: 'agent.resumed',
      payload: { ...f2102.resumed.data, run_revision: 6 },
    }))
    expect(h.started).toHaveLength(0)

    // 4) Next precise @ task (`WO_TASK_18`) -> claims and wakes strictly ONCE!
    await h.controller.handleControlEvent(extractControlEvent({ id: '4', event: f2102.next_task.event, payload: f2102.next_task.data }))
    expect(h.started).toHaveLength(f2102.expected.wake_after_claim_of_next_task)
    expect(h.delivered).toHaveLength(f2102.expected.wake_after_claim_of_next_task)

    // 5) Manual release (`machine.hold_changed` with `previous_hold_id: "hold_A", hold_id: null, hold_revision: 2`):
    // clears ONLY W1 (`hold_A`), leaves sibling W2 (`hold_B`) intact!
    await h.controller.handleControlEvent(extractControlEvent({ id: '5', event: f2102.release.event, payload: f2102.release.data }))
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.activeHold).toBeNull()
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.holdRevision).toBe(2)
    expect(h.leases.getByInstanceKey(d2.instanceKey)!.activeHold?.holdId).toBe('hold_B')
  })

  it('21-03: preserves pre-pause tasks on run_revision bump, leaves active task unsealed on early approval, parses already_granted from result.hold, blocks revoke-after-pause wakes, and enforces waiting_approval ownership/idempotency', async () => {
    const f2103 = CONTRACT['21-03']
    const taskStates = new Map<string, string>([
      ['WO_TASK_17', 'queued'],
      ['WO_TASK_66', 'queued'],
      ['WO_TASK_REV', 'queued'],
      ['WO_TASK_REJ', 'queued'],
    ])
    const finishCalls: Array<Record<string, unknown>> = []
    const claimCalls: string[] = []
    let nextRequestReturn: 'pending' | 'already_granted' = 'pending'
    let serverHold: Record<string, unknown> | null = null

    const h = await createContractHarness(({ url, body, res }) => {
      if (url.pathname.endsWith('/org/control-state')) {
        return sendJson(res, 200, {
          ok: true, env_scope: 'demo', hub_instance_id: 'hub_demo', controller_id: 'bot:resolver',
          runs: [], pending_commands: [], worker_holds: [],
          pending_worker_tasks: [], pending_worker_tasks_next_cursor: 0, pending_worker_tasks_has_more: false, pending_worker_tasks_total: 0,
        })
      }
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const toolName = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        if (toolName === 'get_task') {
          const ref = String(args.task_ref)
          const extra = ref === 'WO_TASK_66' ? f2103.resume_task_subset : {}
          return sendJson(res, 200, mcpTextOk(body.id, {
            task_ref: ref,
            revision: args.revision,
            state: taskStates.get(ref) ?? 'queued',
            trigger_reason: ref === 'WO_TASK_66' ? 'machine_auth_approved' : ref === 'WO_TASK_REJ' ? 'machine_auth_rejected' : 'direct_mention',
            ...extra,
          }))
        }
        if (toolName === 'claim_task') {
          const ref = String(args.task_ref)
          claimCalls.push(ref)
          taskStates.set(ref, 'claimed')
          return sendJson(res, 200, mcpTextOk(body.id, { claimed: true, task_ref: ref }))
        }
        if (toolName === 'get_context') {
          const ref = String(args.task_ref)
          return sendJson(res, 200, mcpTextOk(body.id, {
            work_order_id: 'WO-DEMO-101',
            run_id: 'run_7',
            ...(ref === 'WO_TASK_66' ? { parent_task_ref: 'WO_TASK_17', machine_auth: f2103.approved_event_data.machine_auth } : {}),
            ...(ref === 'WO_TASK_REJ' ? { parent_task_ref: 'WO_TASK_17', machine_auth: f2103.rejected_alternative.machine_auth } : {}),
            messages: [],
            next_cursor: '17',
            has_more: false,
            current_hold: serverHold,
            catalog: {
              revision: serverHold ? 'cat_hold_A' : 'cat_base',
              unchanged: false,
              items: [
                makeOrderRelease(),
                ...(serverHold
                  ? [{ release_id: 'rel_machine_A', name: 'PyCCD A', version: '1.0', source: 'machine', machine_label: 'demo_A', app_id: 'pyccd', permissions: ['READ'], tools: ['app.status'] }]
                  : []),
              ],
            },
          }))
        }
        if (toolName === 'hub_describe') {
          return sendJson(res, 200, mcpTextOk(body.id, {
            name: args.tool,
            description: 'demo',
            inputSchema: {},
            catalog_revision: serverHold ? 'cat_hold_A' : 'cat_base',
            effect: 'write',
            operation_id: nextRequestReturn === 'pending' ? f2103.approval_operation_subset.operation_id : f2103.already_granted_subset.operation_id,
          }))
        }
        if (toolName === 'hub_execute') {
          if (args.tool === 'ops_request_machine_access') {
            if (nextRequestReturn === 'pending') {
              return sendJson(res, 200, mcpTextOk(body.id, f2103.approval_operation_subset))
            }
            return sendJson(res, 200, mcpTextOk(body.id, f2103.already_granted_subset))
          }
          return sendJson(res, 200, mcpTextOk(body.id, { status: 'succeeded', result: { ok: true } }))
        }
        if (toolName === 'finish_task') {
          finishCalls.push(args)
          taskStates.set(String(args.task_ref), String(args.outcome))
          return sendJson(res, 200, mcpTextOk(body.id, { ok: true, task_ref: args.task_ref, outcome: args.outcome, request_id: args.request_id }))
        }
      }
      return sendJson(res, 200, { ok: true })
    })

    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', '21-03 审批与续办', 'W1', {
      workerSuffix: 'W1',
      instanceId: 'ins_1',
      preDispatchedLease: { ...CONTRACT['21-04'].original, worker_token_once: 'opsworker_demo_2103_w1' },
    })

    // 1) Start parent task WO_TASK_17 & request machine access -> pending_approval (`req_17`, `hold_revision: 0`)
    await h.controller.handleControlEvent({
      seqId: 1, event: 'agent.mentioned', eventId: 'evt_t17', hubInstanceId: 'hub_demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', instanceId: 'ins_1', runId: 'run_7', bindingRevision: 3, runRevision: 4,
      commandId: '', action: 'mentioned', taskRef: 'WO_TASK_17', taskRevision: 1, triggerReason: 'direct_mention', data: { text: '查机台A' },
    })
    const signal = new AbortController().signal
    const tools = h.makeTools(d1.ticketId)
    const reqResp = await tools.get('ops_request_machine_access')!.execute({
      machine: 'demo_A',
      reason: '读取状态',
      access_level: 'read_only',
    }, signal) as Record<string, unknown>
    expect(reqResp.status).toBe('pending_approval')
    expect(reqResp.request_id).toBe('req_17')
    expect(h.workerMcp.getOperationRecord(d1.instanceKey, 'op_apply_17')).toMatchObject({
      status: 'pending_approval',
      requestId: 'req_17',
      holdRevision: 0,
      stopPolling: true,
      inProgress: false,
    })

    // Duplicate ops_request_machine_access while pending_approval MUST be refused!
    await expect(tools.get('ops_request_machine_access')!.execute({
      machine: 'demo_A',
      reason: '重复申请',
      access_level: 'read_only',
    }, signal)).rejects.toThrow(/pending_conflict/)

    // 2) Early approval arrives BEFORE WO_TASK_17 calls finish_task!
    // MUST NOT proxy-seal WO_TASK_17 (removed early_decision path)!
    serverHold = f2103.already_granted_subset.result.hold
    const approvedReady = extractControlEvent({
      id: '2',
      event: 'agent.mentioned',
      payload: {
        ...f2103.approved_event_data,
        task_ref: f2103.worker_ready_data.task_ref,
        revision: f2103.worker_ready_data.revision,
      },
    })
    await h.controller.handleControlEvent(approvedReady)
    expect(finishCalls).toHaveLength(0)
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.activeTaskRef).toBe('WO_TASK_17')
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.activeTaskState).toBe('claimed')
    expect(h.workerMcp.getInboxTask(d1.instanceKey, 'WO_TASK_17', 1)?.state).toBe('dispatched')
    expect(h.workerMcp.getInboxTask(d1.instanceKey, 'WO_TASK_66', 1)?.state).toBe('inbox')

    // Cross-task waiting_approval mismatch MUST throw 409 version_conflict!
    await expect(h.workerMcp.finishTask(d1.instanceKey, {
      taskRef: 'WO_TASK_OTHER',
      taskRevision: 1,
      outcome: 'waiting_approval',
      requestId: 'req_17',
      summary: '错误代封存',
    })).rejects.toThrow(/version_conflict/)

    // 3) Parent WO_TASK_17 explicitly seals with `finish_arguments`, then pauses BEFORE WO_TASK_66 claims, then resumes with higher run_revision=6!
    const finArgs = f2103.finish_arguments
    const finReceipt1 = await h.workerMcp.finishTask(d1.instanceKey, {
      taskRef: finArgs.task_ref,
      taskRevision: finArgs.revision,
      outcome: finArgs.outcome,
      requestId: finArgs.request_id,
      summary: finArgs.summary,
    })
    // Same (outcome, request_id) repeat -> idempotent; conflicting outcome or request_id -> 409 version_conflict!
    const finReceipt2 = await h.workerMcp.finishTask(d1.instanceKey, {
      taskRef: finArgs.task_ref,
      taskRevision: finArgs.revision,
      outcome: finArgs.outcome,
      requestId: finArgs.request_id,
      summary: finArgs.summary,
    })
    expect(finReceipt2).toEqual(finReceipt1)
    await expect(h.workerMcp.finishTask(d1.instanceKey, {
      taskRef: finArgs.task_ref,
      taskRevision: finArgs.revision,
      outcome: 'done',
      summary: '冲突结果',
    })).rejects.toThrow(/version_conflict/)

    // Pause (run_revision=5) -> Resume (run_revision=6):
    // WO_TASK_66 had run_revision=4 (< 6) and MUST NOT be bulk-expired on resume — claimed strictly ONCE!
    await h.controller.handleControlEvent(extractControlEvent({ id: '3', event: 'work.paused', payload: CONTRACT['21-02'].paused.data }))
    await h.controller.handleControlEvent(extractControlEvent({ id: '4', event: 'work.resumed', payload: CONTRACT['21-02'].resumed.data }))
    expect(claimCalls.filter(c => c === 'WO_TASK_66')).toHaveLength(1)
    expect(h.workerMcp.getInboxTask(d1.instanceKey, 'WO_TASK_66', 1)?.state).toBe('dispatched')
    expect(h.delivered.at(-1)!.text).toContain('parent_task_ref=WO_TASK_17')
    expect(h.delivered.at(-1)!.text).toContain('machine_key=demo_A')

    // 4) `succeeded + result.status="already_granted"` parses hold from `result.hold`!
    // Clear pendingApprovalRequestId by completing WO_TASK_66 first, then start a new task to invoke already_granted
    await h.workerMcp.finishTask(d1.instanceKey, { taskRef: 'WO_TASK_66', taskRevision: 1, outcome: 'done', summary: '完成续办' })
    h.activeTurns.delete(d1.ticketId)
    taskStates.set('WO_TASK_AG', 'queued')
    await h.controller.handleControlEvent({
      seqId: 5, event: 'agent.mentioned', eventId: 'evt_ag', hubInstanceId: 'hub_demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', instanceId: 'ins_1', runId: 'run_7', bindingRevision: 3, runRevision: 6,
      commandId: '', action: 'mentioned', taskRef: 'WO_TASK_AG', taskRevision: 1, triggerReason: 'direct_mention', data: { text: '再次请求已持有' },
    })
    nextRequestReturn = 'already_granted'
    const agRes = await tools.get('ops_request_machine_access')!.execute({
      machine: 'demo_A',
      reason: '核对已持有',
      access_level: 'read_only',
    }, signal) as Record<string, unknown>
    expect(agRes.status).toBe('succeeded')
    expect(agRes.stop_polling).toBe(true)
    expect(agRes.in_progress).toBe(false)
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.activeHold).toMatchObject({
      holdId: 'hold_A',
      holdRevision: 1,
      requestId: 'req_17',
      machineKey: 'demo_A',
      appId: 'pyccd',
      permissions: ['READ'],
      activationState: 'active',
    })
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.pendingApprovalRequestId).toBeUndefined()

    // Non-active `activation_state: 'provisioning'` MUST block machine tool execution!
    h.leases.updateMachineHoldByKey(d1.instanceKey, {
      ...h.leases.getByInstanceKey(d1.instanceKey)!.activeHold!,
      activationState: 'provisioning',
    }, 1)
    await expect(h.workerMcp.executeTool(d1.instanceKey, {
      releaseId: 'rel_machine_A',
      toolName: 'app.status',
      arguments: {},
    })).rejects.toThrow(/hold_not_active/)

    // 5) Case 3: Pause -> approval during pause -> revoke (`hold_revision=2, hold_id=null`) -> resume => 0 wakes!
    await h.workerMcp.finishTask(d1.instanceKey, { taskRef: 'WO_TASK_AG', taskRevision: 1, outcome: 'done', summary: '完成' })
    h.activeTurns.delete(d1.ticketId)
    const wakesBeforeRevCase = h.delivered.length
    await h.controller.handleControlEvent(extractControlEvent({ id: '6', event: 'work.paused', payload: { ...CONTRACT['21-02'].paused.data, run_revision: 7 } }))
    await h.controller.handleControlEvent(extractControlEvent({
      id: '7',
      event: 'agent.mentioned',
      payload: {
        ...f2103.approved_event_data,
        event_id: 'evt_paused_rev_1',
        run_revision: 7,
        task_ref: 'WO_TASK_REV',
        revision: 1,
      },
    }))
    await h.controller.handleControlEvent(extractControlEvent({ id: '8', event: 'machine.hold_changed', payload: { ...CONTRACT['21-02'].release.data, run_revision: 7 } }))
    await h.controller.handleControlEvent(extractControlEvent({ id: '9', event: 'work.resumed', payload: { ...CONTRACT['21-02'].resumed.data, run_revision: 8 } }))
    expect(claimCalls.filter(c => c === 'WO_TASK_REV')).toHaveLength(0)
    expect(h.delivered.length - wakesBeforeRevCase).toBe(f2103.expected.wake_if_hold_revoked)

    // 6) Rejected alternative (`21-03.rejected_alternative`): preserves existing hold (no machine switch) and delivers continuation once!
    serverHold = f2103.already_granted_subset.result.hold
    h.leases.updateMachineHoldByKey(d1.instanceKey, {
      holdId: 'hold_A', holdRevision: 3, machineKey: 'demo_A', machine: 'demo_A', appId: 'pyccd', permissions: ['READ'], status: 'active', activationState: 'active',
    }, 3)
    const wakesBeforeRej = h.delivered.length
    await h.controller.handleControlEvent(extractControlEvent({
      id: '10',
      event: 'agent.mentioned',
      payload: {
        ...f2103.rejected_alternative,
        run_revision: 8,
        task_ref: 'WO_TASK_REJ',
        revision: 1,
      },
    }))
    expect(h.delivered.length - wakesBeforeRej).toBe(1)
    expect(h.delivered.at(-1)!.text).toContain('parent_task_ref=WO_TASK_17')
    expect(h.delivered.at(-1)!.text).toContain('request_id=req_17')
    // Existing hold_A preserved untouched when another request is rejected
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.activeHold?.holdId).toBe('hold_A')
  })

  it('21-04: same-round renew preserves identity & honors pending_bind priority; cross-round restart sends target_run_id/reuse_existing=false/initial_task=false/operation_id, rotates 3 IDs, preserves old ops/inbox, idempotently handles duplicate receipt, and fails closed on 409 bind_failed', async () => {
    const f2104 = CONTRACT['21-04']
    const renewCalls: Array<Record<string, unknown>> = []
    const dispatchCalls: Array<Record<string, unknown>> = []
    let renewMode: 'bound' | 'pending' = 'bound'
    let dispatchMode: 'fresh' | 'duplicate_no_token' | 'conflict_409' = 'fresh'

    const h = await createContractHarness(({ url, body, res }) => {
      if (url.pathname.endsWith('/dispatch-worker') && body.reuse_existing === true) {
        renewCalls.push(body)
        return sendJson(res, 200, renewMode === 'bound' ? f2104.renew_response : f2104.pending_renew_subset)
      }
      if (url.pathname.endsWith('/dispatch-worker')) {
        dispatchCalls.push(body)
        if (dispatchMode === 'conflict_409') {
          return sendJson(res, 409, f2104.conflict_subset)
        }
        if (dispatchMode === 'duplicate_no_token') {
          return sendJson(res, 200, f2104.dispatch_response_subset)
        }
        return sendJson(res, 200, {
          ...f2104.dispatch_response_subset,
          worker_token_once: 'opsworker_demo_run8_fresh_token',
        })
      }
      return sendJson(res, 200, { ok: true })
    })

    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', '21-04 续租与重拉', 'W1', {
      workerSuffix: 'W1',
      instanceId: 'ins_1',
      preDispatchedLease: { ...f2104.original, worker_token_once: 'opsworker_demo_run7_token' },
    })
    const before = h.leases.getByInstanceKey(d1.instanceKey)!
    expect([before.runId, before.leaseId, before.instanceId]).toEqual(['run_7', 'lease_7', 'ins_1'])

    // 1) Same-round renew -> reads `worker`, sends `operation_id`, keeps all 3 IDs, bumps only `lease_revision: 1 -> 2`
    const renewedSame = await h.leases.renewLeaseInPlace(d1.instanceKey, {
      ttlMinutes: f2104.renew_request.extend_minutes,
      operationId: f2104.renew_request.operation_id,
    })
    expect(renewCalls[0]).toMatchObject({
      operation_id: 'op_ren_7',
      reuse_existing: true,
      target_instance_id: 'ins_1',
      target_run_id: 'run_7',
      legacy_lease_id: 'lease_7',
    })
    expect([renewedSame.runId, renewedSame.leaseId, renewedSame.instanceId]).toEqual(['run_7', 'lease_7', 'ins_1'])
    expect(renewedSame.leaseRevision).toBe(2)
    expect(renewedSame.expiresAt).toBe('2026-12-15T17:00:00Z')
    expect(renewedSame.centerBindStatus).toBe('bound')
    expect(renewedSame.bindingStatus).toBe('bound')

    // 2) Renew returning `center_bind_status: "pending_bind"` WITH residual `instance_id: "ins_1"` ->
    // MUST stay `pending_bind` / `pending_binding` and refuse claim (`may_claim_when_pending: false`)!
    renewMode = 'pending'
    const pendingLease = await h.leases.renewLeaseInPlace(d1.instanceKey, { ttlMinutes: 120 })
    expect(pendingLease.instanceId).toBe('ins_1')
    expect(pendingLease.centerBindStatus).toBe('pending_bind')
    expect(pendingLease.bindingStatus).toBe('pending_binding')
    await expect(h.workerMcp.beginTask(d1.instanceKey, { taskRef: 'WO_TASK_PENDING', taskRevision: 1 })).rejects.toThrow(/pending_binding/)

    // Restore bound before restart & seed pending unknown op + inbox item on old ins_1 to verify preservation!
    h.leases.updateControlStateByKey(d1.instanceKey, { centerBindStatus: 'bound', bindingStatus: 'bound' })
    h.store.set(KV.ops.operationsByInstance(d1.instanceKey), {
      op_old_run7: {
        operationId: 'op_old_run7',
        taskRef: 'WO_TASK_OLD',
        taskRevision: 1,
        releaseId: 'rel_machine_A',
        tool: 'ui.capture',
        source: 'machine',
        catalogRevision: 'cat_old',
        argsDigest: 'abc',
        status: 'unknown',
        updatedAt: '2026-12-15T12:00:00Z',
      },
    })
    h.workerMcp.enqueueTaskEvent(d1.instanceKey, {
      eventId: 'evt_old_inbox',
      taskRef: 'WO_TASK_OLD_INBOX',
      taskRevision: 1,
      triggerReason: 'direct_mention',
      actorId: 'worker:WO-DEMO-101:W1',
      instanceId: 'ins_1',
      runId: 'run_7',
      workOrderId: 'WO-DEMO-101',
    })

    // 3) Cross-round restart (`agent.worker_restart_requested` prev_run_id=run_7 -> run_id=run_8)
    const restartEnv = extractControlEvent({
      id: '10',
      event: f2104.restart_event.event,
      payload: { ...f2104.restart_event.data, operation_id: f2104.dispatch_body.operation_id },
    })
    await h.controller.handleControlEvent(restartEnv)

    expect(dispatchCalls).toHaveLength(1)
    expect(dispatchCalls[0]).toMatchObject({
      operation_id: 'op_restart_8',
      target_run_id: 'run_8',
      worker_suffix: 'W1',
      worker_role: 'worker',
      reuse_existing: false,
      initial_task: false,
      task_scope: '',
    })

    const activeList = h.leases.listActive('demo')
    expect(activeList).toHaveLength(1)
    const afterRestart = activeList[0]!
    expect([afterRestart.runId, afterRestart.leaseId, afterRestart.instanceId]).toEqual(['run_8', 'lease_8', 'ins_2'])
    expect(afterRestart.agentId).toBe('ag_w1_new')
    expect(afterRestart.bindingRevision).toBe(4)
    expect(afterRestart.leaseRevision).toBe(1)
    expect(h.started).toHaveLength(f2104.expected.wake_on_restart)
    // Old pending operations & old inbox MUST NOT be wiped before/during restart!
    expect(h.workerMcp.getOperationRecord(d1.instanceKey, 'op_old_run7')?.status).toBe('unknown')
    expect(h.workerMcp.getInboxTask(d1.instanceKey, 'WO_TASK_OLD_INBOX', 1)).toBeDefined()

    // 4) Duplicate restart event for already-bound run_8 -> 0 rotations (`lease_rotations_on_duplicate: 0`), 0 extra dispatches!
    const dispatchesBeforeDup = dispatchCalls.length
    await h.controller.handleControlEvent(restartEnv)
    expect(dispatchCalls.length - dispatchesBeforeDup).toBe(f2104.expected.lease_rotations_on_duplicate)

    // Duplicate receipt when M returns 200 without `worker_token_once` & local matching new creds exist -> reuses local run_8 creds!
    dispatchMode = 'duplicate_no_token'
    h.leases.updateControlStateByKey(leaseKeyOf(afterRestart), { centerBindStatus: 'pending_bind', bindingStatus: 'pending_binding' })
    const dupReused = await h.leases.renewForRestart('WO-DEMO-101', d1.ticketId, 'W1', 'run_8', { prevRunId: 'run_8' })
    expect(dupReused.workerToken).toBe('opsworker_demo_run8_fresh_token')
    expect(dupReused.runId).toBe('run_8')

    // Missing local creds on duplicate receipt -> refuses to copy old token, surfaces `需工程师重新派驻`!
    h.leases.updateControlStateByKey(leaseKeyOf(afterRestart), { workerToken: '' })
    await expect(h.leases.renewForRestart('WO-DEMO-101', d1.ticketId, 'W1', 'run_8', { prevRunId: 'run_8' })).rejects.toThrow(/需工程师重新派驻/)

    // 5) 409 `bind_failed` (`conflict_subset`) -> fail-closed with 1 dispatch call (NEVER strips target_run_id!)
    h.leases.updateControlStateByKey(leaseKeyOf(afterRestart), { workerToken: 'opsworker_demo_run8_fresh_token', centerBindStatus: 'bound', bindingStatus: 'bound' })
    dispatchMode = 'conflict_409'
    const callsBeforeConflict = dispatchCalls.length
    await expect(h.leases.renewForRestart('WO-DEMO-101', d1.ticketId, 'W1', 'run_9', { prevRunId: 'run_8' })).rejects.toMatchObject({
      status: f2104.expected.bind_conflict_http,
      code: 'stale_binding',
    })
    expect(dispatchCalls.length - callsBeforeConflict).toBe(1)
    expect(dispatchCalls.at(-1)!.target_run_id).toBe('run_9')
  })

  it('21-05: maps empty 202, empty 502, and 200 {"ok":true} to unknown preserving original op_cap_17; recovers succeeded via lookup_operation with 1 execute; keeps upload without receipt_id as unknown; recovers pending_approval via lookup', async () => {
    const f2105 = CONTRACT['21-05']
    const executeCalls: Array<Record<string, unknown>> = []
    const lookupCalls: Array<Record<string, unknown>> = []
    let nextOpId = f2105.write_operation_id
    let execBehavior: 'empty_202' | 'empty_502' | 'bare_ok_200' | 'rpc_bare_ok' | 'upload_no_receipt' | 'pending_approval_lost' = 'empty_202'
    let lookupBehavior: 'succeeded' | 'late_running' | 'pending_approval' = 'succeeded'

    const h = await createContractHarness(({ url, body, res }) => {
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const toolName = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        if (toolName === 'get_task') {
          return sendJson(res, 200, mcpTextOk(body.id, { task_ref: args.task_ref, revision: args.revision, state: 'queued', trigger_reason: 'direct_mention' }))
        }
        if (toolName === 'claim_task') {
          return sendJson(res, 200, mcpTextOk(body.id, { claimed: true, task_ref: args.task_ref }))
        }
        if (toolName === 'get_context') {
          return sendJson(res, 200, mcpTextOk(body.id, {
            work_order_id: 'WO-DEMO-101',
            run_id: 'run_7',
            messages: [],
            next_cursor: '1',
            has_more: false,
            current_hold: {
              hold_id: 'hold_A', hold_revision: 1, request_id: 'req_17',
              machine_key: 'demo_A', app_id: 'pyccd', permissions: ['READ', 'CAPTURE', 'UPLOAD'], status: 'active', activation_state: 'active',
            },
            catalog: {
              revision: 'cat_2105',
              unchanged: false,
              items: [
                makeOrderRelease(),
                { release_id: 'rel_machine_A', name: 'PyCCD A', version: '1.0', source: 'machine', machine_label: 'demo_A', app_id: 'pyccd', permissions: ['READ', 'CAPTURE', 'UPLOAD'], tools: ['ui.capture', 'upload.files'] },
              ],
            },
          }))
        }
        if (toolName === 'hub_describe') {
          return sendJson(res, 200, mcpTextOk(body.id, {
            name: args.tool,
            description: 'write tool',
            inputSchema: {},
            catalog_revision: 'cat_2105',
            effect: 'job',
            operation_id: nextOpId,
          }))
        }
        if (toolName === 'hub_execute') {
          executeCalls.push(args)
          if (execBehavior === 'empty_202' || execBehavior === 'pending_approval_lost') {
            res.writeHead(f2105.ambiguous_examples[0].http_status)
            res.end(f2105.ambiguous_examples[0].body)
            return
          }
          if (execBehavior === 'empty_502') {
            res.writeHead(f2105.ambiguous_examples[1].http_status)
            res.end(f2105.ambiguous_examples[1].body)
            return
          }
          if (execBehavior === 'bare_ok_200') {
            res.writeHead(f2105.ambiguous_examples[2].http_status, { 'Content-Type': 'application/json' })
            res.end(f2105.ambiguous_examples[2].body)
            return
          }
          if (execBehavior === 'rpc_bare_ok') {
            return sendJson(res, 200, mcpTextOk(body.id, { ok: true }))
          }
          if (execBehavior === 'upload_no_receipt') {
            return sendJson(res, 200, mcpTextOk(body.id, { status: 'succeeded', operation_id: args.operation_id }))
          }
        }
        if (toolName === 'lookup_operation') {
          lookupCalls.push(args)
          if (lookupBehavior === 'late_running') {
            return sendJson(res, 200, mcpTextOk(body.id, { operation_id: args.operation_id, status: 'running', job_id: 'job_17', stop_polling: false, in_progress: true }))
          }
          if (lookupBehavior === 'pending_approval') {
            return sendJson(res, 200, mcpTextOk(body.id, CONTRACT['21-03'].approval_operation_subset))
          }
          return sendJson(res, 200, mcpTextOk(body.id, f2105.final_tool_result))
        }
        if (toolName === 'finish_task') {
          return sendJson(res, 200, mcpTextOk(body.id, { ok: true, task_ref: args.task_ref, outcome: args.outcome, request_id: args.request_id }))
        }
      }
      return sendJson(res, 200, { ok: true })
    })

    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', '21-05 不明响应与回执', 'W1', {
      workerSuffix: 'W1',
      instanceId: 'ins_1',
      preDispatchedLease: { ...CONTRACT['21-04'].original, worker_token_once: 'opsworker_demo_2105_w1' },
    })
    await h.workerMcp.beginTask(d1.instanceKey, { taskRef: 'WO_TASK_17', taskRevision: 1 })

    // 1) Ambiguous example #1: HTTP 202 empty body -> `unknown`, preserves `op_cap_17`, 1 execute only!
    execBehavior = 'empty_202'
    nextOpId = f2105.write_operation_id
    await h.workerMcp.describeTool(d1.instanceKey, 'rel_machine_A', 'ui.capture', { forceFreshOperation: true })
    await expect(h.workerMcp.executeTool(d1.instanceKey, {
      releaseId: 'rel_machine_A',
      toolName: 'ui.capture',
      arguments: { mode: 'full' },
    })).rejects.toMatchObject({
      code: 'unknown',
      detail: expect.objectContaining({
        operation_id: 'op_cap_17',
        status: 'unknown',
        retryable: false,
        stop_polling: false,
        in_progress: true,
        reason: 'unconfirmed_response',
      }),
    })
    expect(executeCalls.filter(c => c.operation_id === 'op_cap_17')).toHaveLength(f2105.expected.execute_count)
    expect(h.workerMcp.getOperationRecord(d1.instanceKey, 'op_cap_17')).toMatchObject({
      operationId: 'op_cap_17',
      status: 'unknown',
      stopPolling: false,
      inProgress: true,
    })

    // Query ONLY `lookup_operation` with exact original `op_cap_17` -> converges to `succeeded`!
    const lookedUp = await h.workerMcp.lookupOperation(d1.instanceKey, 'op_cap_17')
    expect(lookupCalls[0]).toEqual(f2105.lookup_arguments)
    expect(lookupCalls.length).toBeGreaterThanOrEqual(f2105.expected.minimum_lookup_count)
    expect(lookedUp).toMatchObject({
      operation_id: 'op_cap_17',
      status: 'succeeded',
      job_id: 'job_17',
      result_ref: 'artifact_demo_17',
      stop_polling: true,
      in_progress: false,
    })
    // Terminal state is read-only: subsequent lookup without forceRemote does 0 remote polls, and forced late `running` NEVER overwrites terminal `succeeded`!
    const cachedTerminal = await h.workerMcp.lookupOperation(d1.instanceKey, 'op_cap_17')
    expect(lookupCalls).toHaveLength(1)
    expect(cachedTerminal.status).toBe('succeeded')
    lookupBehavior = 'late_running'
    const afterLate = await h.workerMcp.lookupOperation(d1.instanceKey, 'op_cap_17', { forceRemote: true })
    expect(afterLate.status).toBe('succeeded')
    expect(h.workerMcp.getOperationRecord(d1.instanceKey, 'op_cap_17')?.status).toBe('succeeded')

    // 2) Ambiguous example #2: HTTP 502 empty body -> `unknown`
    execBehavior = 'empty_502'
    nextOpId = 'op_cap_502'
    await h.workerMcp.describeTool(d1.instanceKey, 'rel_machine_A', 'ui.capture', { forceFreshOperation: true })
    await expect(h.workerMcp.executeTool(d1.instanceKey, {
      releaseId: 'rel_machine_A',
      toolName: 'ui.capture',
      arguments: { mode: '502' },
    })).rejects.toMatchObject({ code: 'unknown' })
    expect(h.workerMcp.getOperationRecord(d1.instanceKey, 'op_cap_502')).toMatchObject({ status: 'unknown', stopPolling: false, inProgress: true })

    // 3) Ambiguous example #3: HTTP 200 `{"ok":true}` (both raw proxy body and JSON-RPC body without status) -> `unknown`
    execBehavior = 'bare_ok_200'
    nextOpId = 'op_cap_200_raw'
    await h.workerMcp.describeTool(d1.instanceKey, 'rel_machine_A', 'ui.capture', { forceFreshOperation: true })
    await expect(h.workerMcp.executeTool(d1.instanceKey, {
      releaseId: 'rel_machine_A',
      toolName: 'ui.capture',
      arguments: { mode: 'bare200' },
    })).rejects.toMatchObject({ code: 'unknown' })
    expect(h.workerMcp.getOperationRecord(d1.instanceKey, 'op_cap_200_raw')).toMatchObject({ status: 'unknown', stopPolling: false, inProgress: true })

    execBehavior = 'rpc_bare_ok'
    nextOpId = 'op_cap_200_rpc'
    await h.workerMcp.describeTool(d1.instanceKey, 'rel_machine_A', 'ui.capture', { forceFreshOperation: true })
    const rpcBareRes = await h.workerMcp.executeTool(d1.instanceKey, {
      releaseId: 'rel_machine_A',
      toolName: 'ui.capture',
      arguments: { mode: 'rpcbare200' },
    })
    expect(rpcBareRes).toMatchObject({
      operation_id: 'op_cap_200_rpc',
      status: 'unknown',
      retryable: false,
      stop_polling: false,
      in_progress: true,
    })

    // 4) Upload without real `receipt_id` MUST remain `unknown` (`upload_without_receipt_status: "unknown"`)!
    execBehavior = 'upload_no_receipt'
    nextOpId = 'op_upload_no_rcpt'
    await h.workerMcp.describeTool(d1.instanceKey, 'rel_machine_A', 'upload.files', { forceFreshOperation: true })
    const uploadRes = await h.workerMcp.executeTool(d1.instanceKey, {
      releaseId: 'rel_machine_A',
      toolName: 'upload.files',
      arguments: { filename: 'frame1.png' },
    })
    expect(uploadRes.status).toBe(f2105.expected.upload_without_receipt_status)
    expect(h.workerMcp.getOperationRecord(d1.instanceKey, 'op_upload_no_rcpt')?.status).toBe('unknown')

    // 5) Approval request drops response (empty 202 -> unknown), then lookup recovers `pending_approval` (`req_17`, `hold_revision: 0`) ->
    // saves `request_id, hold_revision`, blocks duplicate request, and seals `waiting_approval` cleanly!
    execBehavior = 'pending_approval_lost'
    nextOpId = 'op_apply_17'
    await expect(h.workerMcp.executeOrderAlias(d1.instanceKey, 'ops_request_machine_access', {
      machine: 'demo_A', reason: '丢回包查回审批', access_level: 'read_only',
    })).rejects.toMatchObject({ code: 'unknown' })

    lookupBehavior = 'pending_approval'
    const recoveredApproval = await h.workerMcp.lookupOperation(d1.instanceKey, 'op_apply_17')
    expect(recoveredApproval).toMatchObject({
      operation_id: 'op_apply_17',
      status: 'pending_approval',
      request_id: 'req_17',
      hold_revision: 0,
      stop_polling: true,
      in_progress: false,
    })
    expect(h.workerMcp.getOperationRecord(d1.instanceKey, 'op_apply_17')).toMatchObject({
      status: 'pending_approval',
      requestId: 'req_17',
      holdRevision: 0,
    })
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.pendingApprovalRequestId).toBe('req_17')
    // Duplicate request blocked!
    await expect(h.workerMcp.executeOrderAlias(d1.instanceKey, 'ops_request_machine_access', {
      machine: 'demo_A', reason: '不能重复申请', access_level: 'read_only',
    })).rejects.toThrow(/pending_conflict/)
    // Sealing original task WO_TASK_17 with recovered req_17 succeeds!
    const sealed = await h.workerMcp.finishTask(d1.instanceKey, {
      taskRef: 'WO_TASK_17',
      taskRevision: 1,
      outcome: 'waiting_approval',
      requestId: 'req_17',
      summary: '查回待审批并封存',
    })
    expect(sealed.ok).toBe(true)

    // 6) Stopped instance stops client polling while preserving pending unknown records (never resubmits!)
    const lookupsBeforeStop = lookupCalls.length
    h.leases.updateControlStateByKey(d1.instanceKey, { status: 'stopped', workerToken: '' })
    const recAfterStop = await h.workerMcp.reconcilePendingOperations(d1.instanceKey)
    expect(recAfterStop.checked).toBe(0)
    expect(lookupCalls).toHaveLength(lookupsBeforeStop)
    expect(h.workerMcp.getOperationRecord(d1.instanceKey, 'op_cap_502')?.status).toBe('unknown')
  })

  it('21-07: normalizes cursors, injects full anchor_message question strictly ONCE into final executor input despite 10 follow-up messages & passed cursor, holds trigger_message_unavailable without guessing or advancing cursor, and verifies order progress tool reachability', async () => {
    const f2107 = CONTRACT['21-07']
    expect(normalizeContextCursor(51)).toBe('51')
    expect(normalizeContextCursor('51')).toBe('51')
    expect(normalizeContextCursor('seq_51')).toBe('51')
    expect(normalizeContextCursor('seq:51')).toBe('51')
    expect(normalizeContextCursor(0)).toBeUndefined()

    const contextCalls: Array<Record<string, unknown>> = []
    let contextMode: 'normal_anchor' | 'dup_anchor_in_messages' | 'missing_anchor' = 'normal_anchor'
    const progressReports: Array<Record<string, unknown>> = []

    const h = await createContractHarness(({ url, body, res }) => {
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const toolName = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        if (toolName === 'get_task') {
          const ref = String(args.task_ref)
          if (ref === 'WO_TASK_MISSING') {
            return sendJson(res, 200, mcpTextOk(body.id, {
              task_ref: 'WO_TASK_MISSING', revision: 1, state: 'queued', kind: 'work_order',
              trigger_reason: 'direct_mention', trigger_message_id: 'msg_99',
            }))
          }
          return sendJson(res, 200, mcpTextOk(body.id, {
            ...f2107.get_task_subset,
            task_ref: ref,
            revision: args.revision,
          }))
        }
        if (toolName === 'claim_task') {
          return sendJson(res, 200, mcpTextOk(body.id, { claimed: true, task_ref: args.task_ref }))
        }
        if (toolName === 'get_context') {
          contextCalls.push(args)
          if (contextMode === 'missing_anchor') {
            return sendJson(res, 200, mcpTextOk(body.id, {
              work_order_id: 'WO-DEMO-101',
              run_id: 'run_7',
              trigger_message_id: 'msg_99',
              anchor_message: null,
              messages: [{ msg_id: 'msg_100', seq: 100, sender_id: 'machine:demo_A', sender_type: 'machine', sender_name: '演示机台 A', text: '不相关最新消息，严禁猜成原问题' }],
              next_cursor: '100',
              has_more: false,
              current_hold: null,
              catalog: { revision: 'cat_2107', unchanged: false, items: [makeOrderRelease()] },
            }))
          }
          const baseCtx = {
            ...f2107.get_context_subset,
            current_hold: null,
            catalog: { revision: 'cat_2107', unchanged: false, items: [makeOrderRelease()] },
          }
          if (contextMode === 'dup_anchor_in_messages') {
            // Even when `msg_51` is ALSO duplicated inside `messages[]`, final executor input MUST contain it strictly ONCE!
            return sendJson(res, 200, mcpTextOk(body.id, {
              ...baseCtx,
              messages: [f2107.get_context_subset.anchor_message, ...f2107.get_context_subset.messages],
            }))
          }
          return sendJson(res, 200, mcpTextOk(body.id, baseCtx))
        }
        if (toolName === 'hub_describe') {
          return sendJson(res, 200, mcpTextOk(body.id, {
            name: args.tool,
            description: 'report progress',
            inputSchema: {},
            catalog_revision: 'cat_2107',
            effect: 'write',
            operation_id: 'op_prog_1',
          }))
        }
        if (toolName === 'hub_execute') {
          progressReports.push(args)
          return sendJson(res, 200, mcpTextOk(body.id, { status: 'succeeded', operation_id: args.operation_id, result: { recorded: true } }))
        }
        if (toolName === 'finish_task') {
          return sendJson(res, 200, mcpTextOk(body.id, { ok: true, task_ref: args.task_ref, outcome: args.outcome }))
        }
      }
      return sendJson(res, 200, { ok: true })
    })

    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', '21-07 原问题与增量上下文', 'W1', {
      workerSuffix: 'W1',
      instanceId: 'ins_1',
      preDispatchedLease: { ...CONTRACT['21-04'].original, worker_token_once: 'opsworker_demo_2107_w1' },
    })

    // Pre-advance cursor past anchor (`55 > 51`) to prove `anchor_message` still delivers original question verbatim!
    h.workerMcp.setContextCursor(d1.instanceKey, 'seq_55')
    expect(h.workerMcp.getContextCursor(d1.instanceKey)).toBe('55')

    // 1) Deliver 21-07 task (`WO_TASK_17`, `msg_51` + 10 follow-up messages `msg_52..msg_61`) -> assert FINAL EXECUTOR INPUT!
    await h.controller.handleControlEvent(extractControlEvent({
      id: '17',
      event: 'agent.mentioned',
      payload: {
        ...f2107.work_event_data,
        task_ref: f2107.worker_ready_data.task_ref,
        revision: f2107.worker_ready_data.revision,
      },
    }))

    expect(h.delivered).toHaveLength(1)
    const executorInput1 = h.delivered[0]!.text
    expect(executorInput1).toContain('msg_51')
    expect(executorInput1).toContain(f2107.expected.executor_question)
    expect(countOccurrences(executorInput1, f2107.expected.executor_question)).toBe(f2107.expected.occurrences)
    // Persisted cursor committed AFTER executor confirmed receipt (`"61"`)
    expect(h.workerMcp.getContextCursor(d1.instanceKey)).toBe('61')
    expect(h.store.get(KV.ops.contextCursorByInstance(d1.instanceKey))).toBe('61')

    // Verify order progress tool (`ops_report_progress`) is reachable via unified L2 hub!
    const progRes = await h.workerMcp.executeOrderAlias(d1.instanceKey, 'ops_report_progress', {
      action_text: '已核对 A 机台第一张图片批次号',
      step: 1,
      total: 2,
    })
    expect(progRes.status).toBe('succeeded')
    expect(progressReports).toHaveLength(1)

    // 2) Duplicate anchor ALSO appearing in `messages[]` -> STILL appears strictly ONCE (`occurrences === 1`)!
    await h.workerMcp.finishTask(d1.instanceKey, { taskRef: 'WO_TASK_17', taskRevision: 1, outcome: 'done', summary: 'done' })
    h.activeTurns.delete(d1.ticketId)
    contextMode = 'dup_anchor_in_messages'
    await h.controller.handleControlEvent(extractControlEvent({
      id: '18',
      event: 'agent.mentioned',
      payload: {
        ...f2107.work_event_data,
        event_id: 'evt_at_17_dup_check',
        task_ref: 'WO_TASK_17_DUP',
        revision: 1,
      },
    }))
    expect(h.delivered).toHaveLength(2)
    const executorInput2 = h.delivered[1]!.text
    expect(countOccurrences(executorInput2, f2107.expected.executor_question)).toBe(1)

    // 3) Missing `anchor_message` AND missing matching `msg_id` -> retries once, records `trigger_message_unavailable`,
    // does NOT advance cursor (`61` stays `61`!), does NOT guess latest message `msg_100`, 0 executor starts!
    await h.workerMcp.finishTask(d1.instanceKey, { taskRef: 'WO_TASK_17_DUP', taskRevision: 1, outcome: 'done', summary: 'done' })
    h.activeTurns.delete(d1.ticketId)
    contextMode = 'missing_anchor'
    const ctxCallsBeforeMissing = contextCalls.length
    const deliveredBeforeMissing = h.delivered.length
    await h.controller.handleControlEvent({
      seqId: 19, event: 'agent.mentioned', eventId: 'evt_missing_99', hubInstanceId: 'hub_demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', instanceId: 'ins_1', runId: 'run_7', bindingRevision: 3, runRevision: 4,
      commandId: '', action: 'mentioned', taskRef: 'WO_TASK_MISSING', taskRevision: 1, triggerReason: 'direct_mention',
      data: { message_id: 'msg_99' },
    })
    expect(contextCalls.length - ctxCallsBeforeMissing).toBe(2) // initial + 1 retry
    expect(h.delivered).toHaveLength(deliveredBeforeMissing) // 0 wakes!
    expect(h.workerMcp.getContextCursor(d1.instanceKey)).toBe('61') // cursor NOT advanced to 100!
    expect(h.workerMcp.getInboxTask(d1.instanceKey, 'WO_TASK_MISSING', 1)).toMatchObject({
      state: 'pending_verification',
      unavailableReason: f2107.expected.missing_anchor_and_matching_message,
      lastError: f2107.expected.missing_anchor_and_matching_message,
    })
  })

  it('Step 5 error classification & crash-recovery handoff: 401/403/409/429 retain inbox task (never expire), only 410 task_expired exits queue, and post-deliverDirect crash recovers cursor with 0 duplicate starts', async () => {
    let claimErrorCode: 'auth_expired' | 'denied' | 'stale_run' | 'busy' | 'task_expired' | null = 'auth_expired'

    const h = await createContractHarness(({ url, body, res }) => {
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const toolName = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        if (toolName === 'get_task') {
          return sendJson(res, 200, mcpTextOk(body.id, { task_ref: args.task_ref, revision: args.revision, state: 'queued', trigger_reason: 'direct_mention' }))
        }
        if (toolName === 'claim_task') {
          if (claimErrorCode) {
            return sendJson(res, 200, mcpTextErr(body.id, claimErrorCode, `simulated ${claimErrorCode}`))
          }
          return sendJson(res, 200, mcpTextOk(body.id, { claimed: true, task_ref: args.task_ref }))
        }
        if (toolName === 'get_context') {
          return sendJson(res, 200, mcpTextOk(body.id, {
            work_order_id: 'WO-DEMO-101', run_id: 'run_7', messages: [], next_cursor: '77', has_more: false,
            current_hold: null, catalog: { revision: 'cat_err', unchanged: false, items: [makeOrderRelease()] },
          }))
        }
      }
      return sendJson(res, 200, { ok: true })
    })

    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', 'Step 5 错误分类与交接恢复', 'W1', {
      workerSuffix: 'W1',
      instanceId: 'ins_1',
      preDispatchedLease: { ...CONTRACT['21-04'].original, worker_token_once: 'opsworker_demo_step5_w1' },
    })

    h.workerMcp.enqueueTaskEvent(d1.instanceKey, {
      eventId: 'evt_err_cls', taskRef: 'WO_TASK_ERR', taskRevision: 1, triggerReason: 'direct_mention',
      actorId: 'worker:WO-DEMO-101:W1', instanceId: 'ins_1', runId: 'run_7', workOrderId: 'WO-DEMO-101',
    })

    // 401, 403, 409, 429 MUST NOT mark inbox task `expired`!
    for (const code of ['auth_expired', 'denied', 'stale_run', 'busy'] as const) {
      claimErrorCode = code
      await h.controller.processPendingInboxTasks(d1.instanceKey)
      expect(h.workerMcp.getInboxTask(d1.instanceKey, 'WO_TASK_ERR', 1)?.state).toBe('inbox')
    }

    // ONLY explicit `410 task_expired` exits the queue as `expired`!
    claimErrorCode = 'task_expired'
    await h.controller.processPendingInboxTasks(d1.instanceKey)
    expect(h.workerMcp.getInboxTask(d1.instanceKey, 'WO_TASK_ERR', 1)?.state).toBe('expired')

    // Simulate crash right AFTER `deliverDirect` persisted trigger into ticket.inputs, BEFORE `dispatched` + cursor commit:
    claimErrorCode = null
    h.workerMcp.enqueueTaskEvent(d1.instanceKey, {
      eventId: 'evt_crash_post_deliver', taskRef: 'WO_TASK_RECOVER', taskRevision: 1, triggerReason: 'direct_mention',
      actorId: 'worker:WO-DEMO-101:W1', instanceId: 'ins_1', runId: 'run_7', workOrderId: 'WO-DEMO-101',
    })
    await h.controller.processPendingInboxTasks(d1.instanceKey)
    expect(h.started).toHaveLength(1)
    const dispatchedItem = h.workerMcp.getInboxTask(d1.instanceKey, 'WO_TASK_RECOVER', 1)!
    // Rewind inbox item to pre-commit `claimed` with `executorTriggerId` & `pendingContextCursor='88'` (simulating crash before commit)
    h.workerMcp.updateInboxTask(d1.instanceKey, 'WO_TASK_RECOVER', 1, {
      state: 'claimed',
      dispatchedAt: undefined,
      executorTriggerId: dispatchedItem.executorTriggerId,
      pendingContextCursor: '88',
    })
    const startsBeforeRecovery = h.started.length
    await h.controller.processPendingInboxTasks(d1.instanceKey)
    expect(h.started).toHaveLength(startsBeforeRecovery) // 0 duplicate starts!
    expect(h.workerMcp.getInboxTask(d1.instanceKey, 'WO_TASK_RECOVER', 1)?.state).toBe('dispatched')
    expect(h.workerMcp.getContextCursor(d1.instanceKey)).toBe('88')
  })
})
