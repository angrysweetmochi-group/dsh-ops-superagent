/**
 * F2-1216-03-D local isolated normal-business regression suite:
 * 1. Legacy lease parsing & migration consistency (`parseDispatchLease`, `migrateLegacyCache`,
 *    `getByTicket` multi-instance guard, `ops_get_run_state` protocol/center status separation).
 * 2. In-place renewal (`renewLeaseInPlace`) protocol & atomic instanceKey re-indexing consistency
 *    (upgrades `protocolMode`, `bindingStatus`, and migrates all per-instance KV + MCP state without
 *    dropping proposals/ops/cursors or relaxing same-binding guards).
 * 3. Async binding recovery via `reconcileAfterReconnect` (`control-state.worker_holds[]`) and
 *    `work.binding_changed` SSE for BOTH pre-v1.1 legacy leases and HTTP 202 `pending_bind`
 *    placeholders — strictly accepting authoritative server `instance_id` only, idempotent standby
 *    workspace creation, and rejecting missing/mismatched/conflicting bindings without guessing.
 */
import { existsSync, mkdtempSync, rmSync } from 'node:fs'
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { Store } from '../src/app/store.ts'
import { opsWorkerTools } from '../src/app/tools/ops-worker.ts'
import { Engine, type Policy, type SourceScope } from '../src/core/index.ts'
import { ticketExecution } from '../src/executor/dsh.ts'
import { KV } from '../src/kv.ts'
import { OpsApiClient, OpsApiError, type AgentMcpCatalogRelease } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import {
  WorkerLeaseManager,
  isLeaseBindingReady,
  leaseKeyOf,
  parseDispatchLease,
} from '../src/ops/leases.ts'
import { WorkerMcpSessionManager } from '../src/ops/worker-mcp.ts'
import { OpsWorkOrderController, type OpsSourceConfig } from '../src/sources/ops.ts'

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

function mcpTextOk(id: number | string, data: Record<string, unknown>, operationId?: string) {
  return {
    jsonrpc: '2.0',
    id,
    result: {
      content: [{ type: 'text', text: JSON.stringify({ ok: true, ...(operationId ? { operation_id: operationId } : {}), data }) }],
      isError: false,
    },
  }
}

function makeOrderRelease(): AgentMcpCatalogRelease {
  return {
    release_id: 'rel_order_1216',
    name: '工单固定能力',
    version: '1.4.6',
    source: 'order',
    tools: [
      'ops_get_work_order',
      'ops_get_run_state',
      'ops_post_message',
      'ops_report_progress',
      'ops_list_order_machines',
      'ops_request_machine_access',
      'ops_release_machine_access',
    ],
  }
}

async function createIsolatedHarness(
  routeHandler: (ctx: {
    req: IncomingMessage
    res: ServerResponse
    url: URL
    method: string
    body: Record<string, unknown>
    token: string
  }) => void | Promise<void>,
) {
  const dir = mkdtempSync(join(tmpdir(), 'dsh-1216-binding-'))
  dirs.push(dir)
  const store = new Store(join(dir, 'orchestrator.sqlite'))
  stores.push(store)

  const srv = createServer(async (req, res) => {
    const chunks: Buffer[] = []
    for await (const ch of req) chunks.push(ch as Buffer)
    const rawBuf = Buffer.concat(chunks)
    let body: Record<string, unknown> = {}
    if (rawBuf.length > 0 && String(req.headers['content-type'] ?? '').includes('application/json')) {
      try { body = JSON.parse(rawBuf.toString('utf8')) as Record<string, unknown> } catch { body = {} }
    }
    const url = new URL(req.url ?? '/', 'http://127.0.0.1')
    const token = String(req.headers['authorization'] ?? '').replace(/^Bearer\s+/i, '').trim() || String(req.headers['x-bot-token'] ?? '')
    await routeHandler({ req, res, url, method: req.method ?? 'GET', body, token })
  })
  servers.push(srv)
  await new Promise<void>(resolveReady => srv.listen(0, '127.0.0.1', resolveReady))
  const port = (srv.address() as { port: number }).port
  const baseUrl = `http://127.0.0.1:${port}/personal-assistant/center/v1`

  const masterClient = new OpsApiClient({
    baseUrl,
    token: 'opsbot_demo_master_1216',
    envScope: 'demo',
    analysisHost: 'DSH-1216-TEST',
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
    botToken: 'opsbot_demo_master_1216',
    envScope: 'demo',
    analysisHost: 'DSH-1216-TEST',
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
    isTurnRunning: () => false,
    haltWorkerTurn: async () => {},
    killResidualJobs: async () => {},
  })

  const makeTools = (ticketId: string) => {
    const ticket = store.tickets.get(ticketId)!
    const list = opsWorkerTools({
      leases,
      workerMcp,
      archiver,
      stateDir: dir,
      cleanupWorkspaceOnClose: () => false,
    }, ticket)
    return new Map(list.map(t => [t.name, t]))
  }

  return { dir, store, baseUrl, masterClient, leases, workerMcp, controller, engine, started, delivered, makeTools }
}

describe('F2-1216-03-D — Legacy Migration, Async Binding Recovery & Renewal Index Consistency', () => {
  it('1. parses v1.x/wrapped payloads accurately, preserves pending_bind on legacy migration, isolates getByTicket, and keeps protocol_mode separate from center_bind_status', async () => {
    const basePreV11 = {
      ok: true,
      lease_id: 'wl-parse-1',
      work_order_id: 'WO-DEMO-PARSE',
      run_id: 'run-parse-1',
      worker_actor_id: 'worker:WO-DEMO-PARSE:W1',
      worker_suffix: 'W1',
      worker_role: 'worker',
      status: 'active',
      expires_at: '2026-12-30T00:00:00Z',
      worker_token_once: 'opsworker_parse_tok_1',
      division_version: 1,
      run: { run_id: 'run-parse-1', division_version: 1 },
    }

    // Pure pre-v1.1 stays legacy without synthesizing instance_id
    const parsedLegacy = parseDispatchLease('WO-DEMO-PARSE', 't-leg', 'worker', basePreV11, { envScope: 'demo' })
    expect(parsedLegacy.protocolMode).toBe('legacy')
    expect(parsedLegacy.bindingStatus).toBe('legacy')
    expect(parsedLegacy.centerBindStatus).toBeUndefined()
    expect(parsedLegacy.instanceId).toBeUndefined()
    expect(parsedLegacy.instanceKey).toBe('demo|WO-DEMO-PARSE|worker:WO-DEMO-PARSE:W1|legacy:wl-parse-1')

    // v1.2 protocol version without instance_id -> v1.1 unified pending_binding (NEVER legacy, NEVER synthesized instance_id!)
    const parsedV12Pending = parseDispatchLease('WO-DEMO-PARSE', 't-v12', 'worker', {
      ...basePreV11,
      protocol_version: 'v1.2',
    }, { envScope: 'demo' })
    expect(parsedV12Pending.protocolMode).toBe('v1.1')
    expect(parsedV12Pending.centerBindStatus).toBe('pending_bind')
    expect(parsedV12Pending.bindingStatus).toBe('pending_binding')
    expect(parsedV12Pending.instanceId).toBeUndefined()
    expect(isLeaseBindingReady(parsedV12Pending)).toBe(false)

    // Wrapped `{ ok: true, data: { ... } }` payload -> cleanly unwrapped
    const parsedWrapped = parseDispatchLease('WO-DEMO-PARSE', 't-wrap', 'worker', {
      ok: true,
      worker_token_once: 'opsworker_wrap_tok',
      data: {
        ...basePreV11,
        protocol_version: 'v1.1',
        center_bind_status: 'bound',
        instance_id: 'ins_wrapped_1',
        agent_id: 'ag_wrapped_1',
      },
    }, { envScope: 'demo' })
    expect(parsedWrapped.protocolMode).toBe('v1.1')
    expect(parsedWrapped.centerBindStatus).toBe('bound')
    expect(parsedWrapped.bindingStatus).toBe('bound')
    expect(parsedWrapped.instanceId).toBe('ins_wrapped_1')
    expect(parsedWrapped.instanceKey).toBe('demo|WO-DEMO-PARSE|worker:WO-DEMO-PARSE:W1|ins_wrapped_1')

    // Explicit `template_required` -> bind_failed (not ready)
    const parsedTplReq = parseDispatchLease('WO-DEMO-PARSE', 't-tpl', 'worker', {
      ...basePreV11,
      protocol_version: 'v1.1',
      center_bind_status: 'template_required',
    }, { envScope: 'demo' })
    expect(parsedTplReq.protocolMode).toBe('v1.1')
    expect(parsedTplReq.centerBindStatus).toBe('bind_failed')
    expect(parsedTplReq.bindingStatus).toBe('bind_failed')
    expect(isLeaseBindingReady(parsedTplReq)).toBe(false)

    // Legacy cache migration & getByTicket multi-instance guard
    const h = await createIsolatedHarness(({ url, res }) => {
      if (url.pathname.includes('/agent/runs/')) {
        return sendJson(res, 200, { ok: true, run: { run_id: 'run-leg-state', status: 'running' } })
      }
      return sendJson(res, 200, { ok: true })
    })

    // Case A: legacy record with residual instanceId + explicit pending_bind MUST stay pending_binding (never forced bound!)
    h.store.set(KV.ops.leaseByWo('WO-MIG-PEND'), {
      envScope: 'demo',
      woId: 'WO-MIG-PEND',
      ticketId: 'ticket-mig-pend',
      leaseId: 'wl-mig-pend',
      workerActorId: 'worker:WO-MIG-PEND:W1',
      workerSuffix: 'W1',
      workerDisplayName: 'DSH #W1',
      runId: 'run-mig-pend',
      workerToken: 'opsworker_mig_pend',
      workerRole: 'worker',
      divisionVersion: 1,
      instanceId: 'ins_residual_1',
      centerBindStatus: 'pending_bind',
      status: 'active',
      expiresAt: '2026-12-30T00:00:00Z',
      updatedAt: '2026-12-15T00:00:00Z',
    })
    // Case B: legacy record with server-issued instanceId and no non-bound status -> v1.1 bound
    h.store.set(KV.ops.leaseByWo('WO-MIG-BOUND'), {
      envScope: 'demo',
      woId: 'WO-MIG-BOUND',
      ticketId: 'ticket-mig-bound',
      leaseId: 'wl-mig-bound',
      workerActorId: 'worker:WO-MIG-BOUND:W1',
      workerSuffix: 'W1',
      workerDisplayName: 'DSH #W1',
      runId: 'run-mig-bound',
      workerToken: 'opsworker_mig_bound',
      workerRole: 'worker',
      divisionVersion: 1,
      instanceId: 'ins_already_bound',
      status: 'active',
      expiresAt: '2026-12-30T00:00:00Z',
      updatedAt: '2026-12-15T00:00:00Z',
    })
    // Case C: pure pre-v1.1 record for ops_get_run_state + getByTicket isolation
    h.store.set(KV.ops.leaseByWo('WO-MIG-PURE'), {
      envScope: 'demo',
      woId: 'WO-MIG-PURE',
      ticketId: 'ticket-mig-a',
      leaseId: 'wl-mig-pure',
      workerActorId: 'worker:WO-MIG-PURE:W1',
      workerSuffix: 'W1',
      workerDisplayName: 'DSH #W1',
      runId: 'run-leg-state',
      workerToken: 'opsworker_mig_pure',
      workerRole: 'worker',
      divisionVersion: 1,
      status: 'active',
      expiresAt: '2026-12-30T00:00:00Z',
      updatedAt: '2026-12-15T00:00:00Z',
    })
    // Ticket B maps to same woId but has NO lease of its own -> getByTicket('ticket-mig-b') MUST NOT inherit ticket-mig-a's legacy lease!
    h.store.set(KV.ops.woByTicket('ticket-mig-b'), 'WO-MIG-PURE')

    const mig = h.leases.migrateLegacyCache('demo')
    expect(mig.conflicts).toHaveLength(0)

    const migPend = h.leases.getByTicket('ticket-mig-pend')!
    expect(migPend.protocolMode).toBe('v1.1')
    expect(migPend.centerBindStatus).toBe('pending_bind')
    expect(migPend.bindingStatus).toBe('pending_binding')
    expect(isLeaseBindingReady(migPend)).toBe(false)

    const migBound = h.leases.getByTicket('ticket-mig-bound')!
    expect(migBound.protocolMode).toBe('v1.1')
    expect(migBound.centerBindStatus).toBe('bound')
    expect(migBound.bindingStatus).toBe('bound')
    expect(isLeaseBindingReady(migBound)).toBe(true)

    expect(h.leases.getByTicket('ticket-mig-a')?.leaseId).toBe('wl-mig-pure')
    expect(h.leases.getByTicket('ticket-mig-b')).toBeUndefined()

    // Verify `ops_get_run_state` separates `protocol_mode` from `center_bind_status` (never puts 'legacy' into center_bind_status)
    const trig = {
      id: 'trig-leg-state',
      source: 'ops',
      threads: [{ source: 'ops', id: 'WO-MIG-PURE' }],
      actor: { source: 'ops', id: 'ops-platform' },
      human: true,
      addressed: 'direct' as const,
      at: new Date().toISOString(),
      text: 'init',
      channel: { source: 'ops', thread: 'ops:WO-MIG-PURE', address: { workOrderId: 'WO-MIG-PURE' } },
      meta: { workOrderId: 'WO-MIG-PURE' },
    }
    const tk = h.engine.dispatchDirect(trig, { title: 'WO-MIG-PURE', scope: 'WO-MIG-PURE', worktreeName: 'WO-MIG-PURE', exactDirectory: true, standby: true })
    const pureLease = h.leases.getByTicket('ticket-mig-a')!
    h.leases.save({ ...pureLease, ticketId: tk.id })
    const tools = h.makeTools(tk.id)
    const stateOut = (await tools.get('ops_get_run_state')!.execute({}, new AbortController().signal)) as Record<string, unknown>
    expect(stateOut.protocol_mode).toBe('legacy')
    expect(stateOut.binding_status).toBe('legacy')
    expect(stateOut.center_bind_status).toBeUndefined()
    expect(stateOut.local_lease).toBeUndefined()
  })

  it('2. renewLeaseInPlace upgrades legacy lease to v1.1 bound, atomically re-indexes all per-instance KV + MCP state, and enforces same-binding guards', async () => {
    let renewVariant: 'full_bound' | 'instance_only' | 'pending_residual' | 'wrong_run' = 'full_bound'
    const h = await createIsolatedHarness(({ url, body, res }) => {
      if (url.pathname.endsWith('/dispatch-worker') && body.legacy_lease_id === 'wl-ren-1') {
        if (renewVariant === 'full_bound') {
          return sendJson(res, 200, {
            ok: true,
            protocol_version: 'v1.1',
            lease_id: 'wl-ren-1',
            lease_revision: 2,
            run_id: 'run-ren-1',
            run_revision: 2,
            binding_revision: 3,
            policy_revision: 4,
            template_id: 'tpl_dsh_worker',
            template_revision: 5,
            controller_id: 'bot:resolver',
            agent_id: 'ag_ren_1',
            instance_id: 'ins_ren_1',
            center_bind_status: 'bound',
            expires_at: '2026-12-31T00:00:00Z',
          })
        }
        if (renewVariant === 'pending_residual') {
          return sendJson(res, 200, {
            ok: true,
            protocol_version: 'v1.1',
            lease_id: 'wl-ren-1',
            lease_revision: 3,
            run_id: 'run-ren-1',
            instance_id: 'ins_ren_1',
            center_bind_status: 'pending_bind',
            expires_at: '2026-12-31T02:00:00Z',
          })
        }
        return sendJson(res, 200, {
          ok: true,
          lease_id: 'wl-ren-1',
          run_id: 'run-OTHER-999',
          instance_id: 'ins_ren_1',
          center_bind_status: 'bound',
          expires_at: '2026-12-31T03:00:00Z',
        })
      }
      if (url.pathname.endsWith('/dispatch-worker') && body.legacy_lease_id === 'wl-ren-2') {
        // Explicit server-issued instance_id without center_bind_status field
        return sendJson(res, 200, {
          ok: true,
          lease_id: 'wl-ren-2',
          lease_revision: 2,
          run_id: 'run-ren-2',
          instance_id: 'ins_ren_2',
          expires_at: '2026-12-31T00:00:00Z',
        })
      }
      return sendJson(res, 200, { ok: true })
    })

    // Seed pre-v1.1 legacy lease + rich per-instance state under old placeholder key
    h.store.set(KV.ops.leaseByWo('WO-REN-1'), {
      envScope: 'demo',
      woId: 'WO-REN-1',
      ticketId: 'ticket-ren-1',
      leaseId: 'wl-ren-1',
      workerActorId: 'worker:WO-REN-1:W1',
      workerSuffix: 'W1',
      workerDisplayName: 'DSH #W1',
      runId: 'run-ren-1',
      workerToken: 'opsworker_ren_tok_1',
      workerRole: 'worker',
      divisionVersion: 1,
      status: 'active',
      expiresAt: '2026-12-16T00:00:00Z',
      updatedAt: '2026-12-15T00:00:00Z',
    })
    h.leases.migrateLegacyCache('demo')
    const oldLease = h.leases.getByTicket('ticket-ren-1')!
    const oldKey = leaseKeyOf(oldLease)
    expect(oldKey).toBe('demo|WO-REN-1|worker:WO-REN-1:W1|legacy:wl-ren-1')

    // Populate per-instance KV records under oldKey
    h.store.set(KV.ops.lastSeqByInstance(oldKey), 42)
    h.store.set(KV.ops.contextCursorByInstance(oldKey), '42')
    h.workerMcp.setContextCursor(oldKey, '42')
    h.store.set(KV.ops.ackedCommandsByInstance(oldKey), ['cmd_prev_1'])
    h.store.set(KV.ops.operationsByInstance(oldKey), {
      op_prev_1: {
        operationId: 'op_prev_1',
        taskRef: 'WO_TASK_OLD',
        taskRevision: 1,
        releaseId: 'rel_m',
        tool: 'upload.files',
        source: 'machine',
        catalogRevision: 'cat_1',
        argsDigest: 'dig1',
        status: 'pending_approval',
        proposalId: 'prop_prev_1',
        updatedAt: '2026-12-15T10:00:00Z',
      },
    })
    h.leases.saveLocalUploadProposal(oldKey, {
      proposalId: 'prop_local_ren_1',
      woId: 'WO-REN-1',
      runId: 'run-ren-1',
      filePath: 'C:/tmp/big.bin',
      filename: 'big.bin',
      totalBytes: 5_000_000_000,
      sha256: 'a'.repeat(64),
      mtimeMs: 12345,
      postToChat: true,
      status: 'pending_approval',
      updatedAt: '2026-12-15T10:00:00Z',
    })

    // Renew -> receives full v1.1 bound payload
    const upgraded = await h.leases.renewLeaseInPlace(oldKey, { ttlMinutes: 120 })
    const newKey = 'demo|WO-REN-1|worker:WO-REN-1:W1|ins_ren_1'
    expect(upgraded.protocolMode).toBe('v1.1')
    expect(upgraded.centerBindStatus).toBe('bound')
    expect(upgraded.bindingStatus).toBe('bound')
    expect(upgraded.instanceId).toBe('ins_ren_1')
    expect(upgraded.agentId).toBe('ag_ren_1')
    expect(upgraded.templateId).toBe('tpl_dsh_worker')
    expect(upgraded.templateRevision).toBe(5)
    expect(upgraded.bindingRevision).toBe(3)
    expect(upgraded.policyRevision).toBe(4)
    expect(upgraded.leaseRevision).toBe(2)
    expect(upgraded.instanceKey).toBe(newKey)
    expect(isLeaseBindingReady(upgraded)).toBe(true)

    // Old placeholder key & per-instance records deleted; ALL state atomically present under newKey!
    expect(h.leases.getByInstanceKey(oldKey)).toBeUndefined()
    expect(h.leases.listActive('demo')).toHaveLength(1)
    expect(h.store.get(KV.ops.instanceKeyByTicket('ticket-ren-1'))).toBe(newKey)
    expect(h.leases.getByTicket('ticket-ren-1')?.instanceKey).toBe(newKey)
    expect(h.store.get(KV.ops.lastSeqByInstance(oldKey))).toBeUndefined()
    expect(h.store.get(KV.ops.lastSeqByInstance(newKey))).toBe(42)
    expect(h.store.get(KV.ops.contextCursorByInstance(oldKey))).toBeUndefined()
    expect(h.workerMcp.getContextCursor(newKey)).toBe('42')
    expect(h.store.get(KV.ops.ackedCommandsByInstance(newKey))).toEqual(['cmd_prev_1'])
    expect(h.store.get(KV.ops.operationsByInstance(oldKey))).toBeUndefined()
    expect(h.store.get(KV.ops.operationsByInstance(newKey))?.op_prev_1?.proposalId).toBe('prop_prev_1')
    expect(h.leases.getLocalUploadProposal(oldKey, 'prop_local_ren_1')).toBeUndefined()
    expect(h.leases.getLocalUploadProposal(newKey, 'prop_local_ren_1')?.status).toBe('pending_approval')

    // Explicit `pending_bind` with residual `instance_id` MUST downgrade to pending_binding
    renewVariant = 'pending_residual'
    const pendingAgain = await h.leases.renewLeaseInPlace(newKey, { ttlMinutes: 120 })
    expect(pendingAgain.centerBindStatus).toBe('pending_bind')
    expect(pendingAgain.bindingStatus).toBe('pending_binding')
    expect(isLeaseBindingReady(pendingAgain)).toBe(false)

    // Mismatched run_id on renew MUST throw 409 stale_binding
    renewVariant = 'wrong_run'
    await expect(h.leases.renewLeaseInPlace(newKey, { ttlMinutes: 120 })).rejects.toMatchObject({
      status: 409,
      code: 'stale_binding',
    })

    // Renew with server-issued instance_id alone (no center_bind_status) upgrades legacy -> v1.1 bound cleanly
    h.store.set(KV.ops.leaseByWo('WO-REN-2'), {
      envScope: 'demo',
      woId: 'WO-REN-2',
      ticketId: 'ticket-ren-2',
      leaseId: 'wl-ren-2',
      workerActorId: 'worker:WO-REN-2:W1',
      workerSuffix: 'W1',
      workerDisplayName: 'DSH #W1',
      runId: 'run-ren-2',
      workerToken: 'opsworker_ren_tok_2',
      workerRole: 'worker',
      divisionVersion: 1,
      status: 'active',
      expiresAt: '2026-12-16T00:00:00Z',
      updatedAt: '2026-12-15T00:00:00Z',
    })
    h.leases.migrateLegacyCache('demo')
    const oldKey2 = leaseKeyOf(h.leases.getByTicket('ticket-ren-2')!)
    const upgraded2 = await h.leases.renewLeaseInPlace(oldKey2, { ttlMinutes: 120 })
    expect(upgraded2.protocolMode).toBe('v1.1')
    expect(upgraded2.bindingStatus).toBe('bound')
    expect(upgraded2.centerBindStatus).toBe('bound')
    expect(upgraded2.instanceKey).toBe('demo|WO-REN-2|worker:WO-REN-2:W1|ins_ren_2')
  })

  it('3. reconcileAfterReconnect upgrades legacy lease AND HTTP 202 pending_bind placeholder via authoritative worker_holds[], provisions standby workspace idempotently, and routes tools to unified v1.1 MCP', async () => {
    const claimedTasks: string[] = []
    const unifiedMcpExecutes: string[] = []
    const legacyRestHits: string[] = []
    let workerHoldsPhase: 'pending_only' | 'bound_both' = 'bound_both'

    const h = await createIsolatedHarness(({ url, method, body, token, res }) => {
      // Initial HTTP 202 pending_bind dispatch for WO-ASYNC-202
      if (url.pathname.includes('/work-orders/WO-ASYNC-202/dispatch-worker')) {
        return sendJson(res, 202, {
          ok: true,
          env_scope: 'demo',
          protocol_version: 'v1.1',
          work_order_id: 'WO-ASYNC-202',
          lease_id: 'wl-202',
          lease_revision: 1,
          run_id: 'run-202',
          run_revision: 1,
          binding_revision: 1,
          controller_id: 'bot:resolver',
          actor_id: 'worker:WO-ASYNC-202:W1',
          worker_actor_id: 'worker:WO-ASYNC-202:W1',
          worker_suffix: 'W1',
          worker_display_name: 'DSH #W1',
          worker_role: 'worker',
          center_bind_status: 'pending_bind',
          instance_id: '',
          expires_at: '2026-12-30T00:00:00Z',
          worker_token_once: 'opsworker_async_202_tok',
          division_version: 1,
        })
      }
      if (url.pathname.includes('/org/control-state')) {
        // Worker token poll vs Master controller catch-up
        if (token.startsWith('opsworker_')) {
          const is202 = token === 'opsworker_async_202_tok'
          return sendJson(res, 200, {
            ok: true,
            env_scope: 'demo',
            hub_instance_id: 'hub-1216',
            runs: [{ run_id: is202 ? 'run-202' : 'run-rec-1', status: 'running', division_version: 1, run_revision: 1 }],
            pending_commands: [],
            worker_holds: [],
          })
        }
        return sendJson(res, 200, {
          ok: true,
          env_scope: 'demo',
          hub_instance_id: 'hub-1216',
          controller_id: 'bot:resolver',
          runs: [],
          pending_commands: [],
          worker_holds: workerHoldsPhase === 'bound_both'
            ? [
              {
                env_scope: 'demo',
                work_order_id: 'WO-REC-LEGACY',
                actor_id: 'worker:WO-REC-LEGACY:W1',
                controller_id: 'bot:resolver',
                agent_id: 'ag_rec_1',
                binding_revision: 1,
                run_id: 'run-rec-1',
                run_revision: 1,
                instance_id: 'ins_rec_1',
                lease_id: 'wl-rec-1',
                lease_revision: 2,
                protocol_version: 'v1.1',
                center_bind_status: 'bound',
                worker_suffix: 'W1',
                worker_role: 'worker',
                run_status: 'running',
                hold_revision: 0,
                hold_id: null,
                activation_state: 'none',
              },
              {
                env_scope: 'demo',
                work_order_id: 'WO-ASYNC-202',
                actor_id: 'worker:WO-ASYNC-202:W1',
                controller_id: 'bot:resolver',
                agent_id: 'ag_202',
                binding_revision: 1,
                run_id: 'run-202',
                run_revision: 1,
                instance_id: 'ins_async_202',
                lease_id: 'wl-202',
                lease_revision: 1,
                protocol_version: 'v1.1',
                center_bind_status: 'bound',
                worker_suffix: 'W1',
                worker_role: 'worker',
                run_status: 'running',
                hold_revision: 0,
                hold_id: null,
                activation_state: 'none',
              },
            ]
            : [],
          pending_worker_tasks: [
            {
              env_scope: 'demo',
              work_order_id: 'WO-REC-LEGACY',
              actor_id: 'worker:WO-REC-LEGACY:W1',
              controller_id: 'bot:resolver',
              agent_id: 'ag_rec_1',
              binding_revision: 1,
              run_id: 'run-rec-1',
              run_revision: 1,
              instance_id: 'ins_rec_1',
              lease_id: 'wl-rec-1',
              lease_revision: 2,
              event_id: 'evt_rec_1',
              delivery_id: 'del_rec_1',
              delivery_seq: 11,
              task_ref: 'WO_TASK_REC_1',
              revision: 1,
              trigger_reason: 'direct_mention',
              text: '@W1 请核对状态',
            },
            {
              env_scope: 'demo',
              work_order_id: 'WO-ASYNC-202',
              actor_id: 'worker:WO-ASYNC-202:W1',
              controller_id: 'bot:resolver',
              agent_id: 'ag_202',
              binding_revision: 1,
              run_id: 'run-202',
              run_revision: 1,
              instance_id: 'ins_async_202',
              lease_id: 'wl-202',
              lease_revision: 1,
              event_id: 'evt_202_1',
              delivery_id: 'del_202_1',
              delivery_seq: 12,
              task_ref: 'WO_TASK_202_1',
              revision: 1,
              trigger_reason: 'worker_dispatch',
              text: '首派异步绑定完成后任务',
            },
          ],
          pending_worker_tasks_has_more: false,
          pending_worker_tasks_next_cursor: 12,
        })
      }
      if (url.pathname.endsWith('/mcp') && method === 'POST') {
        const rpcId = (body.id as number | string) ?? 1
        const params = (body.params && typeof body.params === 'object' ? body.params : {}) as Record<string, unknown>
        const name = String(params.name ?? '')
        const rpcArgs = (params.arguments && typeof params.arguments === 'object' ? params.arguments : {}) as Record<string, unknown>
        if (name === 'get_task') {
          return sendJson(res, 200, mcpTextOk(rpcId, { task_ref: rpcArgs.task_ref, revision: 1, state: 'queued', trigger_reason: 'direct_mention' }))
        }
        if (name === 'claim_task') {
          claimedTasks.push(String(rpcArgs.task_ref ?? ''))
          return sendJson(res, 200, mcpTextOk(rpcId, { task_ref: rpcArgs.task_ref, revision: 1, state: 'claimed', claimed: true }))
        }
        if (name === 'get_context') {
          return sendJson(res, 200, mcpTextOk(rpcId, { messages: [], next_cursor: '1', has_more: false, current_hold: null }))
        }
        if (name === 'hub_catalog') {
          return sendJson(res, 200, mcpTextOk(rpcId, { catalog_revision: 'cat_1216_v1', items: [makeOrderRelease()] }))
        }
        if (name === 'hub_execute') {
          const toolName = String(rpcArgs.tool ?? '')
          unifiedMcpExecutes.push(toolName)
          return sendJson(res, 200, mcpTextOk(rpcId, { ok: true, status: 'succeeded', tool: toolName }, String(rpcArgs.operation_id ?? 'op_1')))
        }
        return sendJson(res, 200, mcpTextOk(rpcId, { ok: true }))
      }
      if (url.pathname.includes('/work-orders/WO-ASYNC-202') && method === 'GET') {
        return sendJson(res, 200, { ok: true, work_order: { work_order_id: 'WO-ASYNC-202', issue_title: '异步绑定工单', folder_key: 'WO-ASYNC-202__DEMO', messages: [] } })
      }
      if (url.pathname.includes('/messages') && method === 'POST') {
        legacyRestHits.push(url.pathname)
        return sendJson(res, 200, { ok: true, legacy: true })
      }
      if (url.pathname.includes('/progress') && method === 'POST') {
        legacyRestHits.push(url.pathname)
        return sendJson(res, 200, { ok: true, legacy: true })
      }
      if (url.pathname.includes('/upload-proposals')) {
        return sendJson(res, 200, { ok: true, proposals: [] })
      }
      return sendJson(res, 200, { ok: true })
    })

    // 3A) Seed pre-v1.1 legacy lease WITH an existing Ticket + workspace on disk
    const existingTrig = {
      id: 'trig-rec-legacy-init',
      source: 'ops',
      threads: [{ source: 'ops', id: 'WO-REC-LEGACY' }],
      actor: { source: 'ops', id: 'ops-platform' },
      human: true,
      addressed: 'direct' as const,
      at: new Date().toISOString(),
      text: 'legacy init',
      channel: { source: 'ops', thread: 'ops:WO-REC-LEGACY', address: { workOrderId: 'WO-REC-LEGACY' } },
      meta: { workOrderId: 'WO-REC-LEGACY', standby: true },
    }
    const existingTicket = h.engine.dispatchDirect(existingTrig, {
      title: 'WO-REC-LEGACY',
      scope: 'WO-REC-LEGACY',
      worktreeName: 'WO-REC-LEGACY',
      exactDirectory: true,
      standby: true,
    })
    const { mkdirSync } = await import('node:fs')
    mkdirSync(existingTicket.execution!.directory, { recursive: true })
    h.store.set(KV.ops.leaseByWo('WO-REC-LEGACY'), {
      envScope: 'demo',
      woId: 'WO-REC-LEGACY',
      ticketId: existingTicket.id,
      leaseId: 'wl-rec-1',
      workerActorId: 'worker:WO-REC-LEGACY:W1',
      workerSuffix: 'W1',
      workerDisplayName: 'DSH #W1',
      runId: 'run-rec-1',
      workerToken: 'opsworker_rec_legacy_tok',
      workerRole: 'worker',
      divisionVersion: 1,
      status: 'active',
      expiresAt: '2026-12-30T00:00:00Z',
      updatedAt: '2026-12-15T00:00:00Z',
    })

    // 3B) Initial HTTP 202 pending_bind dispatch for WO-ASYNC-202 (holds creation without Ticket/workspace)
    const pending202 = await h.controller.ensureDispatchedWorkOrder('WO-ASYNC-202', '异步绑定工单', '首派')
    expect(pending202.created).toBe(false)
    expect(pending202.bindingStatus).toBe('pending_binding')
    expect(pending202.instanceId).toBe('')
    expect(pending202.ticketId).toBe('')
    expect(h.store.tickets.list().filter(t => t.mandate.scope === 'WO-ASYNC-202')).toHaveLength(0)

    // Reconnect: recovers BOTH WO-REC-LEGACY (legacy -> v1.1 bound) AND WO-ASYNC-202 (pending_bind -> v1.1 bound + standby workspace)
    await h.controller.reconcileAfterReconnect()

    const recLease = h.leases.getByTicket(existingTicket.id)!
    expect(recLease.protocolMode).toBe('v1.1')
    expect(recLease.centerBindStatus).toBe('bound')
    expect(recLease.bindingStatus).toBe('bound')
    expect(recLease.instanceId).toBe('ins_rec_1')
    expect(recLease.instanceKey).toBe('demo|WO-REC-LEGACY|worker:WO-REC-LEGACY:W1|ins_rec_1')
    expect(h.leases.getByInstanceKey('demo|WO-REC-LEGACY|worker:WO-REC-LEGACY:W1|legacy:wl-rec-1')).toBeUndefined()
    // Zero duplicate Tickets for legacy order
    expect(h.store.tickets.list().filter(t => t.mandate.scope === 'WO-REC-LEGACY')).toHaveLength(1)

    const asyncLease = h.leases.findInstance({ envScope: 'demo', woId: 'WO-ASYNC-202', instanceId: 'ins_async_202' })!
    expect(asyncLease).toBeDefined()
    expect(asyncLease.protocolMode).toBe('v1.1')
    expect(asyncLease.centerBindStatus).toBe('bound')
    expect(asyncLease.bindingStatus).toBe('bound')
    expect(asyncLease.instanceKey).toBe('demo|WO-ASYNC-202|worker:WO-ASYNC-202:W1|ins_async_202')
    expect(h.leases.getByInstanceKey('demo|WO-ASYNC-202|worker:WO-ASYNC-202:W1|pending:wl-202')).toBeUndefined()
    const asyncTicket = h.store.tickets.get(asyncLease.ticketId)!
    expect(asyncTicket).toBeDefined()
    expect(existsSync(asyncTicket.execution!.directory)).toBe(true)

    // Both tasks claimed strictly ONCE
    expect(claimedTasks).toHaveLength(2)
    expect([...claimedTasks].sort()).toEqual(['WO_TASK_202_1', 'WO_TASK_REC_1'])

    // Re-entering reconcileAfterReconnect + identical work.binding_changed -> idempotent (still 1 workspace, 1 Ticket, 1 claim each!)
    await h.controller.reconcileAfterReconnect()
    await h.controller.handleControlEvent({
      seqId: 20,
      event: 'work.binding_changed',
      eventId: 'evt_bind_dup_202',
      hubInstanceId: 'hub-1216',
      envScope: 'demo',
      workOrderId: 'WO-ASYNC-202',
      actorId: 'worker:WO-ASYNC-202:W1',
      controllerId: 'bot:resolver',
      agentId: 'ag_202',
      instanceId: 'ins_async_202',
      runId: 'run-202',
      leaseId: 'wl-202',
      bindingRevision: 1,
      commandId: '',
      action: 'binding_changed',
      data: { center_bind_status: 'bound', protocol_version: 'v1.1' },
    })
    expect(h.store.tickets.list().filter(t => t.mandate.scope === 'WO-ASYNC-202')).toHaveLength(1)
    expect(claimedTasks).toHaveLength(2)
    expect([...claimedTasks].sort()).toEqual(['WO_TASK_202_1', 'WO_TASK_REC_1'])

    // Verify upgraded legacy lease now routes real opsWorkerTools strictly through unified v1.1 MCP (ZERO legacy REST hits!)
    const recTools = h.makeTools(existingTicket.id)
    await recTools.get('ops_post_message')!.execute({ text: '已切至统一模式回报' }, new AbortController().signal)
    await recTools.get('ops_report_progress')!.execute({ action_text: '统一进度检查', step: 1, total: 2 }, new AbortController().signal)
    expect(unifiedMcpExecutes).toEqual(['ops_post_message', 'ops_report_progress'])
    expect(legacyRestHits).toHaveLength(0)
  })

  it('4. recovers legacy lease via work.binding_changed SSE and strictly rejects forged/missing instance_id, identity mismatches, multi-candidate ambiguity, and already-bound hijack attempts', async () => {
    const claimedTasks: string[] = []
    const h = await createIsolatedHarness(({ url, method, body, res }) => {
      if (url.pathname.includes('/org/control-state')) {
        return sendJson(res, 200, {
          ok: true,
          env_scope: 'demo',
          hub_instance_id: 'hub-1216',
          controller_id: 'bot:resolver',
          runs: [],
          pending_commands: [],
          worker_holds: [
            // Invalid 1: claims bound WITHOUT server-issued instance_id -> MUST stay pending_binding, NEVER synthesize!
            {
              env_scope: 'demo',
              work_order_id: 'WO-GUARD-EMPTY',
              actor_id: 'worker:WO-GUARD-EMPTY:W1',
              controller_id: 'bot:resolver',
              binding_revision: 1,
              run_id: 'run-empty',
              run_revision: 1,
              instance_id: '',
              lease_id: 'wl-empty',
              lease_revision: 1,
              protocol_version: 'v1.1',
              center_bind_status: 'bound',
              run_status: 'running',
            },
            // Invalid 2: mismatched lease_id -> MUST NOT match!
            {
              env_scope: 'demo',
              work_order_id: 'WO-GUARD-MISMATCH',
              actor_id: 'worker:WO-GUARD-MISMATCH:W1',
              controller_id: 'bot:resolver',
              binding_revision: 1,
              run_id: 'run-mm',
              run_revision: 1,
              instance_id: 'ins_mm_wrong',
              lease_id: 'wl-DIFFERENT',
              lease_revision: 1,
              protocol_version: 'v1.1',
              center_bind_status: 'bound',
              run_status: 'running',
            },
            // Invalid 3: already-bound instance receiving a different instance_id in worker_holds -> MUST NOT hijack!
            {
              env_scope: 'demo',
              work_order_id: 'WO-GUARD-HIJACK',
              actor_id: 'worker:WO-GUARD-HIJACK:W1',
              controller_id: 'bot:resolver',
              binding_revision: 1,
              run_id: 'run-hj',
              run_revision: 1,
              instance_id: 'ins_other_hijack',
              lease_id: 'wl-hj',
              lease_revision: 2,
              protocol_version: 'v1.1',
              center_bind_status: 'bound',
              run_status: 'running',
            },
          ],
          pending_worker_tasks: [],
          pending_worker_tasks_has_more: false,
          pending_worker_tasks_next_cursor: 0,
        })
      }
      if (url.pathname.endsWith('/mcp') && method === 'POST') {
        const rpcId = (body.id as number | string) ?? 1
        const params = (body.params && typeof body.params === 'object' ? body.params : {}) as Record<string, unknown>
        const name = String(params.name ?? '')
        const rpcArgs = (params.arguments && typeof params.arguments === 'object' ? params.arguments : {}) as Record<string, unknown>
        if (name === 'get_task') return sendJson(res, 200, mcpTextOk(rpcId, { task_ref: rpcArgs.task_ref, revision: 1, state: 'queued' }))
        if (name === 'claim_task') {
          claimedTasks.push(String(rpcArgs.task_ref ?? ''))
          return sendJson(res, 200, mcpTextOk(rpcId, { task_ref: rpcArgs.task_ref, revision: 1, state: 'claimed', claimed: true }))
        }
        if (name === 'get_context') return sendJson(res, 200, mcpTextOk(rpcId, { messages: [], next_cursor: '1', has_more: false, current_hold: null }))
        if (name === 'hub_catalog') return sendJson(res, 200, mcpTextOk(rpcId, { catalog_revision: 'cat_evt_1', items: [makeOrderRelease()] }))
      }
      return sendJson(res, 200, { ok: true })
    })

    // 4A) Legacy lease + buffered early structured task -> recovered via authoritative `work.binding_changed`
    const evtTrig = {
      id: 'trig-evt-init',
      source: 'ops',
      threads: [{ source: 'ops', id: 'WO-EVT-LEG' }],
      actor: { source: 'ops', id: 'ops-platform' },
      human: true,
      addressed: 'direct' as const,
      at: new Date().toISOString(),
      text: 'init',
      channel: { source: 'ops', thread: 'ops:WO-EVT-LEG', address: { workOrderId: 'WO-EVT-LEG' } },
      meta: { workOrderId: 'WO-EVT-LEG', standby: true },
    }
    const evtTicket = h.engine.dispatchDirect(evtTrig, { title: 'WO-EVT-LEG', scope: 'WO-EVT-LEG', worktreeName: 'WO-EVT-LEG', exactDirectory: true, standby: true })
    const { mkdirSync } = await import('node:fs')
    mkdirSync(evtTicket.execution!.directory, { recursive: true })
    h.store.set(KV.ops.leaseByWo('WO-EVT-LEG'), {
      envScope: 'demo',
      woId: 'WO-EVT-LEG',
      ticketId: evtTicket.id,
      leaseId: 'wl-evt-1',
      workerActorId: 'worker:WO-EVT-LEG:W1',
      workerSuffix: 'W1',
      workerDisplayName: 'DSH #W1',
      runId: 'run-evt-1',
      workerToken: 'opsworker_evt_1',
      workerRole: 'worker',
      divisionVersion: 1,
      status: 'active',
      expiresAt: '2026-12-30T00:00:00Z',
      updatedAt: '2026-12-15T00:00:00Z',
    })

    // Early structured task arrives BEFORE binding completes -> held safely (0 claims!)
    await h.controller.handleControlEvent({
      seqId: 5,
      event: 'agent.mentioned',
      eventId: 'evt_early_leg_1',
      hubInstanceId: 'hub-1216',
      envScope: 'demo',
      workOrderId: 'WO-EVT-LEG',
      actorId: 'worker:WO-EVT-LEG:W1',
      instanceId: 'ins_evt_1',
      runId: 'run-evt-1',
      taskRef: 'WO_TASK_EVT_1',
      taskRevision: 1,
      triggerReason: 'direct_mention',
      commandId: '',
      action: 'mentioned',
      data: { text: '@W1 等待绑定后执行' },
    })
    expect(claimedTasks).toHaveLength(0)

    // Authoritative `work.binding_changed` arrives -> upgrades legacy lease even before migrateLegacyCache ran, drains early task!
    await h.controller.handleControlEvent({
      seqId: 6,
      event: 'work.binding_changed',
      eventId: 'evt_bind_leg_1',
      hubInstanceId: 'hub-1216',
      envScope: 'demo',
      workOrderId: 'WO-EVT-LEG',
      actorId: 'worker:WO-EVT-LEG:W1',
      controllerId: 'bot:resolver',
      agentId: 'ag_evt_1',
      instanceId: 'ins_evt_1',
      runId: 'run-evt-1',
      leaseId: 'wl-evt-1',
      bindingRevision: 1,
      commandId: '',
      action: 'binding_changed',
      data: { center_bind_status: 'bound', protocol_version: 'v1.1' },
    })
    const upgradedEvt = h.leases.getByTicket(evtTicket.id)!
    expect(upgradedEvt.protocolMode).toBe('v1.1')
    expect(upgradedEvt.centerBindStatus).toBe('bound')
    expect(upgradedEvt.bindingStatus).toBe('bound')
    expect(upgradedEvt.instanceId).toBe('ins_evt_1')
    expect(upgradedEvt.instanceKey).toBe('demo|WO-EVT-LEG|worker:WO-EVT-LEG:W1|ins_evt_1')
    expect(claimedTasks).toEqual(['WO_TASK_EVT_1'])

    // 4B) Guard cases against forging, mismatch, ambiguity, and hijacking
    h.leases.save({
      envScope: 'demo',
      woId: 'WO-GUARD-EMPTY',
      ticketId: 't-empty',
      leaseId: 'wl-empty',
      workerActorId: 'worker:WO-GUARD-EMPTY:W1',
      workerSuffix: 'W1',
      workerDisplayName: 'DSH #W1',
      runId: 'run-empty',
      workerToken: 'opsworker_empty',
      workerRole: 'worker',
      divisionVersion: 1,
      protocolMode: 'legacy',
      bindingStatus: 'legacy',
      status: 'active',
      expiresAt: '2026-12-30T00:00:00Z',
      updatedAt: '2026-12-15T00:00:00Z',
    })
    h.leases.save({
      envScope: 'demo',
      woId: 'WO-GUARD-MISMATCH',
      ticketId: 't-mm',
      leaseId: 'wl-mm-real',
      workerActorId: 'worker:WO-GUARD-MISMATCH:W1',
      workerSuffix: 'W1',
      workerDisplayName: 'DSH #W1',
      runId: 'run-mm',
      workerToken: 'opsworker_mm',
      workerRole: 'worker',
      divisionVersion: 1,
      protocolMode: 'legacy',
      bindingStatus: 'legacy',
      status: 'active',
      expiresAt: '2026-12-30T00:00:00Z',
      updatedAt: '2026-12-15T00:00:00Z',
    })
    h.leases.save({
      envScope: 'demo',
      woId: 'WO-GUARD-HIJACK',
      ticketId: 't-hj',
      leaseId: 'wl-hj',
      workerActorId: 'worker:WO-GUARD-HIJACK:W1',
      workerSuffix: 'W1',
      workerDisplayName: 'DSH #W1',
      runId: 'run-hj',
      workerToken: 'opsworker_hj',
      workerRole: 'worker',
      divisionVersion: 1,
      protocolMode: 'v1.1',
      controllerId: 'bot:resolver',
      agentId: 'ag_hj_real',
      instanceId: 'ins_hj_real',
      centerBindStatus: 'bound',
      bindingStatus: 'bound',
      bindingRevision: 1,
      status: 'active',
      expiresAt: '2026-12-30T00:00:00Z',
      updatedAt: '2026-12-15T00:00:00Z',
    })

    await h.controller.reconcileMasterPendingTasks(undefined, { fromZero: true })

    // Empty instance_id -> upgraded to pending_binding, NEVER bound, NEVER synthesized instanceId!
    const emptyAfter = h.leases.getByTicket('t-empty')!
    expect(emptyAfter.instanceId).toBeUndefined()
    expect(emptyAfter.bindingStatus).toBe('pending_binding')
    expect(isLeaseBindingReady(emptyAfter)).toBe(false)

    // Mismatched lease_id -> untouched!
    const mmAfter = h.leases.getByTicket('t-mm')!
    expect(mmAfter.protocolMode).toBe('legacy')
    expect(mmAfter.bindingStatus).toBe('legacy')
    expect(mmAfter.instanceId).toBeUndefined()

    // Already-bound instance -> ownership preserved (`ins_hj_real`), NOT hijacked to `ins_other_hijack`!
    const hjAfter = h.leases.getByTicket('t-hj')!
    expect(hjAfter.instanceId).toBe('ins_hj_real')
    expect(hjAfter.instanceKey).toBe('demo|WO-GUARD-HIJACK|worker:WO-GUARD-HIJACK:W1|ins_hj_real')

    // Ambiguous duplicate unbound placeholders on same (woId, actorId, runId, leaseId) -> findUniqueUnboundMatch refuses!
    h.store.set(KV.ops.leaseByKey('demo|WO-AMBIG|worker:WO-AMBIG:W1|legacy:wl-amb'), {
      instanceKey: 'demo|WO-AMBIG|worker:WO-AMBIG:W1|legacy:wl-amb',
      envScope: 'demo', woId: 'WO-AMBIG', ticketId: 't-amb-1', leaseId: 'wl-amb',
      workerActorId: 'worker:WO-AMBIG:W1', workerSuffix: 'W1', workerDisplayName: 'DSH #W1',
      runId: 'run-amb', workerToken: 'tok1', workerRole: 'worker', divisionVersion: 1,
      protocolMode: 'legacy', bindingStatus: 'legacy', status: 'active',
      expiresAt: '2026-12-30T00:00:00Z', updatedAt: '2026-12-15T00:00:00Z',
    })
    h.store.set(KV.ops.leaseByKey('demo|WO-AMBIG|worker:WO-AMBIG:W1|pending:wl-amb'), {
      instanceKey: 'demo|WO-AMBIG|worker:WO-AMBIG:W1|pending:wl-amb',
      envScope: 'demo', woId: 'WO-AMBIG', ticketId: 't-amb-2', leaseId: 'wl-amb',
      workerActorId: 'worker:WO-AMBIG:W1', workerSuffix: 'W1', workerDisplayName: 'DSH #W1',
      runId: 'run-amb', workerToken: 'tok2', workerRole: 'worker', divisionVersion: 1,
      protocolMode: 'v1.1', bindingStatus: 'pending_binding', centerBindStatus: 'pending_bind', status: 'active',
      expiresAt: '2026-12-30T00:00:00Z', updatedAt: '2026-12-15T00:00:00Z',
    })
    expect(h.leases.findUniqueUnboundMatch({
      envScope: 'demo',
      woId: 'WO-AMBIG',
      actorId: 'worker:WO-AMBIG:W1',
      runId: 'run-amb',
      leaseId: 'wl-amb',
    })).toBeUndefined()

    // Collision guard in rekeyAndSaveLease refuses overwriting a distinct existing bound instance
    expect(() => h.leases.rekeyAndSaveLease(
      'demo|WO-GUARD-MISMATCH|worker:WO-GUARD-MISMATCH:W1|legacy:wl-mm-real',
      {
        ...mmAfter,
        instanceKey: 'demo|WO-GUARD-HIJACK|worker:WO-GUARD-HIJACK:W1|ins_hj_real',
        instanceId: 'ins_hj_real',
      },
    )).toThrow(OpsApiError)
  })

  it('5. F2-1216-04-D P1: upgrades pre-renewed leases (legacy: & pending: placeholder keys already holding instance_id) via BOTH worker_holds[] reconnect and direct renewLeaseInPlace, with clean canonical re-indexing and 0 duplicate claims', async () => {
    const claimedTasks: string[] = []
    const unifiedMcpExecutes: string[] = []
    const legacyRestHits: string[] = []

    const h = await createIsolatedHarness(({ url, method, body, token, res }) => {
      if (url.pathname.includes('/org/control-state')) {
        if (token.startsWith('opsworker_')) {
          const runId = token === 'opsworker_snap_pend_tok'
            ? 'run-snap-pend'
            : token === 'opsworker_snap_leg_tok'
              ? 'run-snap-leg'
              : 'run-still-pend'
          return sendJson(res, 200, {
            ok: true,
            env_scope: 'demo',
            hub_instance_id: 'hub-1216-p1',
            runs: [{ run_id: runId, status: 'running', division_version: 1, run_revision: 1 }],
            pending_commands: [],
            worker_holds: [],
          })
        }
        return sendJson(res, 200, {
          ok: true,
          env_scope: 'demo',
          hub_instance_id: 'hub-1216-p1',
          controller_id: 'bot:resolver',
          runs: [],
          pending_commands: [],
          worker_holds: [
            // Path A1: old-version renewed `legacy:` key already carrying ins_snap_leg -> authoritative bound snapshot
            {
              env_scope: 'demo',
              work_order_id: 'WO-UPG-SNAP-LEG',
              actor_id: 'worker:WO-UPG-SNAP-LEG:W1',
              controller_id: 'bot:resolver',
              agent_id: 'ag_snap_leg',
              binding_revision: 1,
              run_id: 'run-snap-leg',
              run_revision: 1,
              instance_id: 'ins_snap_leg',
              lease_id: 'wl-snap-leg',
              lease_revision: 2,
              protocol_version: 'v1.1',
              center_bind_status: 'bound',
              worker_suffix: 'W1',
              worker_role: 'worker',
              run_status: 'running',
              hold_revision: 0,
              hold_id: null,
              activation_state: 'none',
            },
            // Path A2: old-version renewed `pending:` key already carrying ins_snap_pend -> authoritative bound snapshot
            {
              env_scope: 'demo',
              work_order_id: 'WO-UPG-SNAP-PEND',
              actor_id: 'worker:WO-UPG-SNAP-PEND:W1',
              controller_id: 'bot:resolver',
              agent_id: 'ag_snap_pend',
              binding_revision: 1,
              run_id: 'run-snap-pend',
              run_revision: 1,
              instance_id: 'ins_snap_pend',
              lease_id: 'wl-snap-pend',
              lease_revision: 2,
              protocol_version: 'v1.1',
              center_bind_status: 'bound',
              worker_suffix: 'W1',
              worker_role: 'worker',
              run_status: 'running',
              hold_revision: 0,
              hold_id: null,
              activation_state: 'none',
            },
            // Control: residual instance_id still reported as `pending_bind` MUST stay under `pending:` (NOT promoted!)
            {
              env_scope: 'demo',
              work_order_id: 'WO-UPG-STILL-PEND',
              actor_id: 'worker:WO-UPG-STILL-PEND:W1',
              controller_id: 'bot:resolver',
              agent_id: 'ag_still_pend',
              binding_revision: 1,
              run_id: 'run-still-pend',
              run_revision: 1,
              instance_id: 'ins_still_pend',
              lease_id: 'wl-still-pend',
              lease_revision: 2,
              protocol_version: 'v1.1',
              center_bind_status: 'pending_bind',
              worker_suffix: 'W1',
              worker_role: 'worker',
              run_status: 'running',
              hold_revision: 0,
              hold_id: null,
              activation_state: 'none',
            },
          ],
          pending_worker_tasks: [
            {
              env_scope: 'demo',
              work_order_id: 'WO-UPG-SNAP-LEG',
              actor_id: 'worker:WO-UPG-SNAP-LEG:W1',
              controller_id: 'bot:resolver',
              agent_id: 'ag_snap_leg',
              binding_revision: 1,
              run_id: 'run-snap-leg',
              run_revision: 1,
              instance_id: 'ins_snap_leg',
              lease_id: 'wl-snap-leg',
              lease_revision: 2,
              event_id: 'evt_upg_leg_1',
              delivery_id: 'del_upg_leg_1',
              delivery_seq: 91,
              task_ref: 'WO_TASK_UPG_LEG_1',
              revision: 1,
              trigger_reason: 'direct_mention',
              text: '@W1 核对升级后旧续租索引',
            },
            {
              env_scope: 'demo',
              work_order_id: 'WO-UPG-SNAP-PEND',
              actor_id: 'worker:WO-UPG-SNAP-PEND:W1',
              controller_id: 'bot:resolver',
              agent_id: 'ag_snap_pend',
              binding_revision: 1,
              run_id: 'run-snap-pend',
              run_revision: 1,
              instance_id: 'ins_snap_pend',
              lease_id: 'wl-snap-pend',
              lease_revision: 2,
              event_id: 'evt_upg_pend_1',
              delivery_id: 'del_upg_pend_1',
              delivery_seq: 92,
              task_ref: 'WO_TASK_UPG_PEND_1',
              revision: 1,
              trigger_reason: 'direct_mention',
              text: '@W1 核对升级后 pending 续租索引',
            },
          ],
          pending_worker_tasks_has_more: false,
          pending_worker_tasks_next_cursor: 92,
        })
      }
      if (url.pathname.endsWith('/dispatch-worker') && body.legacy_lease_id === 'wl-ren-leg') {
        return sendJson(res, 200, {
          ok: true,
          protocol_version: 'v1.1',
          lease_id: 'wl-ren-leg',
          lease_revision: 3,
          run_id: 'run-ren-leg',
          run_revision: 1,
          binding_revision: 1,
          controller_id: 'bot:resolver',
          agent_id: 'ag_ren_leg',
          instance_id: 'ins_ren_leg',
          center_bind_status: 'bound',
          expires_at: '2026-12-31T00:00:00Z',
        })
      }
      if (url.pathname.endsWith('/dispatch-worker') && body.legacy_lease_id === 'wl-ren-pend') {
        return sendJson(res, 200, {
          ok: true,
          protocol_version: 'v1.1',
          lease_id: 'wl-ren-pend',
          lease_revision: 3,
          run_id: 'run-ren-pend',
          run_revision: 1,
          binding_revision: 1,
          controller_id: 'bot:resolver',
          agent_id: 'ag_ren_pend',
          instance_id: 'ins_ren_pend',
          center_bind_status: 'bound',
          expires_at: '2026-12-31T00:00:00Z',
        })
      }
      if (url.pathname.endsWith('/mcp') && method === 'POST') {
        const rpcId = (body.id as number | string) ?? 1
        const params = (body.params && typeof body.params === 'object' ? body.params : {}) as Record<string, unknown>
        const name = String(params.name ?? '')
        const rpcArgs = (params.arguments && typeof params.arguments === 'object' ? params.arguments : {}) as Record<string, unknown>
        if (name === 'get_task') {
          return sendJson(res, 200, mcpTextOk(rpcId, { task_ref: rpcArgs.task_ref, revision: 1, state: 'queued', trigger_reason: 'direct_mention' }))
        }
        if (name === 'claim_task') {
          claimedTasks.push(String(rpcArgs.task_ref ?? ''))
          return sendJson(res, 200, mcpTextOk(rpcId, { task_ref: rpcArgs.task_ref, revision: 1, state: 'claimed', claimed: true }))
        }
        if (name === 'get_context') {
          return sendJson(res, 200, mcpTextOk(rpcId, { messages: [], next_cursor: '92', has_more: false, current_hold: null }))
        }
        if (name === 'hub_catalog') {
          return sendJson(res, 200, mcpTextOk(rpcId, { catalog_revision: 'cat_p1_v1', items: [makeOrderRelease()] }))
        }
        if (name === 'hub_execute') {
          const toolName = String(rpcArgs.tool ?? '')
          unifiedMcpExecutes.push(toolName)
          return sendJson(res, 200, mcpTextOk(rpcId, { ok: true, status: 'succeeded', tool: toolName }, String(rpcArgs.operation_id ?? 'op_p1')))
        }
        return sendJson(res, 200, mcpTextOk(rpcId, { ok: true }))
      }
      if (url.pathname.includes('/messages') && method === 'POST') {
        legacyRestHits.push(url.pathname)
        return sendJson(res, 200, { ok: true, legacy: true })
      }
      if (url.pathname.includes('/upload-proposals')) {
        return sendJson(res, 200, { ok: true, proposals: [] })
      }
      return sendJson(res, 200, { ok: true })
    })

    const { mkdirSync } = await import('node:fs')
    const makeReadyTicket = (woId: string) => {
      const tk = h.engine.dispatchDirect({
        id: `trig-${woId}`,
        source: 'ops',
        threads: [{ source: 'ops', id: woId }],
        actor: { source: 'ops', id: 'ops-platform' },
        human: true,
        addressed: 'direct' as const,
        at: new Date().toISOString(),
        text: 'init',
        channel: { source: 'ops', thread: `ops:${woId}`, address: { workOrderId: woId } },
        meta: { workOrderId: woId, standby: true },
      }, { title: woId, scope: woId, worktreeName: woId, exactDirectory: true, standby: true })
      mkdirSync(tk.execution!.directory, { recursive: true })
      return tk
    }

    // Seed Path A1: old b666e3d renewed `legacy:` lease (instanceId already written, protocolMode still 'legacy', key still 'legacy:...')
    const tkSnapLeg = makeReadyTicket('WO-UPG-SNAP-LEG')
    const oldSnapLegKey = 'demo|WO-UPG-SNAP-LEG|worker:WO-UPG-SNAP-LEG:W1|legacy:wl-snap-leg'
    const snapLegLease = {
      instanceKey: oldSnapLegKey,
      envScope: 'demo' as const,
      woId: 'WO-UPG-SNAP-LEG',
      ticketId: tkSnapLeg.id,
      leaseId: 'wl-snap-leg',
      leaseRevision: 2,
      workerActorId: 'worker:WO-UPG-SNAP-LEG:W1',
      workerSuffix: 'W1',
      workerDisplayName: 'DSH #W1',
      runId: 'run-snap-leg',
      runRevision: 1,
      bindingRevision: 1,
      workerToken: 'opsworker_snap_leg_tok',
      workerRole: 'worker' as const,
      divisionVersion: 1,
      protocolMode: 'legacy' as const,
      agentId: 'ag_snap_leg',
      instanceId: 'ins_snap_leg',
      centerBindStatus: 'bound' as const,
      bindingStatus: 'bound' as const,
      status: 'active' as const,
      expiresAt: '2026-12-30T00:00:00Z',
      updatedAt: '2026-12-15T12:00:00Z',
    }
    h.store.set(KV.ops.leaseByKey(oldSnapLegKey), snapLegLease)
    h.store.set(KV.ops.leaseByWo('WO-UPG-SNAP-LEG'), snapLegLease)
    h.store.set(KV.ops.instanceKeyByTicket(tkSnapLeg.id), oldSnapLegKey)
    h.store.set(KV.ops.lastSeqByInstance(oldSnapLegKey), 92)
    h.workerMcp.setContextCursor(oldSnapLegKey, '92')
    h.leases.saveLocalUploadProposal(oldSnapLegKey, {
      proposalId: 'prop_snap_leg_1',
      woId: 'WO-UPG-SNAP-LEG',
      runId: 'run-snap-leg',
      filePath: 'C:/tmp/snap_leg.bin',
      filename: 'snap_leg.bin',
      totalBytes: 5_000_000_000,
      sha256: 'b'.repeat(64),
      mtimeMs: 111,
      postToChat: true,
      status: 'pending_approval',
      updatedAt: new Date().toISOString(),
    })

    // Seed Path A2: old b666e3d renewed `pending:` lease (instanceId already written, key still 'pending:...')
    const tkSnapPend = makeReadyTicket('WO-UPG-SNAP-PEND')
    const oldSnapPendKey = 'demo|WO-UPG-SNAP-PEND|worker:WO-UPG-SNAP-PEND:W1|pending:wl-snap-pend'
    const snapPendLease = {
      instanceKey: oldSnapPendKey,
      envScope: 'demo' as const,
      woId: 'WO-UPG-SNAP-PEND',
      ticketId: tkSnapPend.id,
      leaseId: 'wl-snap-pend',
      leaseRevision: 2,
      workerActorId: 'worker:WO-UPG-SNAP-PEND:W1',
      workerSuffix: 'W1',
      workerDisplayName: 'DSH #W1',
      runId: 'run-snap-pend',
      runRevision: 1,
      bindingRevision: 1,
      workerToken: 'opsworker_snap_pend_tok',
      workerRole: 'worker' as const,
      divisionVersion: 1,
      protocolMode: 'v1.1' as const,
      agentId: 'ag_snap_pend',
      instanceId: 'ins_snap_pend',
      centerBindStatus: 'bound' as const,
      bindingStatus: 'bound' as const,
      status: 'active' as const,
      expiresAt: '2026-12-30T00:00:00Z',
      updatedAt: '2026-12-15T12:00:00Z',
    }
    h.store.set(KV.ops.leaseByKey(oldSnapPendKey), snapPendLease)
    h.store.set(KV.ops.leaseByWo('WO-UPG-SNAP-PEND'), snapPendLease)
    h.store.set(KV.ops.instanceKeyByTicket(tkSnapPend.id), oldSnapPendKey)
    h.store.set(KV.ops.lastSeqByInstance(oldSnapPendKey), 92)
    h.workerMcp.setContextCursor(oldSnapPendKey, '92')

    // Seed Control: `pending:` key with residual instanceId still `pending_bind` -> MUST NOT promote to bound key!
    const oldStillPendKey = 'demo|WO-UPG-STILL-PEND|worker:WO-UPG-STILL-PEND:W1|pending:wl-still-pend'
    h.store.set(KV.ops.leaseByKey(oldStillPendKey), {
      instanceKey: oldStillPendKey,
      envScope: 'demo' as const,
      woId: 'WO-UPG-STILL-PEND',
      ticketId: 't-still-pend',
      leaseId: 'wl-still-pend',
      leaseRevision: 2,
      workerActorId: 'worker:WO-UPG-STILL-PEND:W1',
      workerSuffix: 'W1',
      workerDisplayName: 'DSH #W1',
      runId: 'run-still-pend',
      runRevision: 1,
      bindingRevision: 1,
      workerToken: 'opsworker_still_pend_tok',
      workerRole: 'worker' as const,
      divisionVersion: 1,
      protocolMode: 'v1.1' as const,
      agentId: 'ag_still_pend',
      instanceId: 'ins_still_pend',
      centerBindStatus: 'pending_bind' as const,
      bindingStatus: 'pending_binding' as const,
      status: 'active' as const,
      expiresAt: '2026-12-30T00:00:00Z',
      updatedAt: '2026-12-15T12:00:00Z',
    })

    // Run TWO consecutive reconnects: both legacy: and pending: must re-key to canonical key, preserve seq=92/cursor/ticket, and claim each task ONCE!
    await h.controller.reconcileAfterReconnect()
    await h.controller.reconcileAfterReconnect()

    const canonSnapLegKey = 'demo|WO-UPG-SNAP-LEG|worker:WO-UPG-SNAP-LEG:W1|ins_snap_leg'
    const canonSnapPendKey = 'demo|WO-UPG-SNAP-PEND|worker:WO-UPG-SNAP-PEND:W1|ins_snap_pend'

    // Verify Path A1 (legacy: -> canonical via worker_holds[])
    expect(h.leases.getByInstanceKey(oldSnapLegKey)).toBeUndefined()
    expect(h.leases.listByWo('WO-UPG-SNAP-LEG', 'demo')).toHaveLength(1)
    const upgSnapLeg = h.leases.getByInstanceKey(canonSnapLegKey)!
    expect(upgSnapLeg).toBeDefined()
    expect(upgSnapLeg.protocolMode).toBe('v1.1')
    expect(upgSnapLeg.centerBindStatus).toBe('bound')
    expect(upgSnapLeg.bindingStatus).toBe('bound')
    expect(upgSnapLeg.instanceId).toBe('ins_snap_leg')
    expect(h.store.get(KV.ops.instanceKeyByTicket(tkSnapLeg.id))).toBe(canonSnapLegKey)
    expect(h.leases.getByTicket(tkSnapLeg.id)?.instanceKey).toBe(canonSnapLegKey)
    expect(h.store.get(KV.ops.lastSeqByInstance(oldSnapLegKey))).toBeUndefined()
    expect(h.store.get(KV.ops.lastSeqByInstance(canonSnapLegKey))).toBe(92)
    expect(h.workerMcp.getContextCursor(canonSnapLegKey)).toBe('92')
    expect(h.leases.getLocalUploadProposal(oldSnapLegKey, 'prop_snap_leg_1')).toBeUndefined()
    expect(h.leases.getLocalUploadProposal(canonSnapLegKey, 'prop_snap_leg_1')?.status).toBe('pending_approval')

    // Verify Path A2 (pending: -> canonical via worker_holds[])
    expect(h.leases.getByInstanceKey(oldSnapPendKey)).toBeUndefined()
    expect(h.leases.listByWo('WO-UPG-SNAP-PEND', 'demo')).toHaveLength(1)
    const upgSnapPend = h.leases.getByInstanceKey(canonSnapPendKey)!
    expect(upgSnapPend).toBeDefined()
    expect(upgSnapPend.protocolMode).toBe('v1.1')
    expect(upgSnapPend.centerBindStatus).toBe('bound')
    expect(upgSnapPend.bindingStatus).toBe('bound')
    expect(h.store.get(KV.ops.instanceKeyByTicket(tkSnapPend.id))).toBe(canonSnapPendKey)
    expect(h.store.get(KV.ops.lastSeqByInstance(oldSnapPendKey))).toBeUndefined()
    expect(h.store.get(KV.ops.lastSeqByInstance(canonSnapPendKey))).toBe(92)
    expect(h.workerMcp.getContextCursor(canonSnapPendKey)).toBe('92')

    // Verify Control: pending_bind with residual instanceId stays under pending: key (never promoted!)
    expect(h.leases.getByInstanceKey(oldStillPendKey)?.bindingStatus).toBe('pending_binding')
    expect(h.leases.getByInstanceKey('demo|WO-UPG-STILL-PEND|worker:WO-UPG-STILL-PEND:W1|ins_still_pend')).toBeUndefined()

    // Verify strict once-only claims across 2 reconnects + unified MCP execution (0 legacy REST hits)
    expect(claimedTasks).toHaveLength(2)
    expect([...claimedTasks].sort()).toEqual(['WO_TASK_UPG_LEG_1', 'WO_TASK_UPG_PEND_1'])
    const legTools = h.makeTools(tkSnapLeg.id)
    await legTools.get('ops_post_message')!.execute({ text: '升级旧续租索引后统一回报' }, new AbortController().signal)
    expect(unifiedMcpExecutes).toEqual(['ops_post_message'])
    expect(legacyRestHits).toHaveLength(0)

    // Seed Path B1 & B2: direct `renewLeaseInPlace` on pre-renewed `legacy:` and `pending:` keys already carrying instanceId
    const oldRenLegKey = 'demo|WO-UPG-REN-LEG|worker:WO-UPG-REN-LEG:W1|legacy:wl-ren-leg'
    const renLegLease = {
      instanceKey: oldRenLegKey,
      envScope: 'demo' as const,
      woId: 'WO-UPG-REN-LEG',
      ticketId: 'tk-ren-leg',
      leaseId: 'wl-ren-leg',
      leaseRevision: 2,
      workerActorId: 'worker:WO-UPG-REN-LEG:W1',
      workerSuffix: 'W1',
      workerDisplayName: 'DSH #W1',
      runId: 'run-ren-leg',
      runRevision: 1,
      bindingRevision: 1,
      workerToken: 'opsworker_ren_leg_tok',
      workerRole: 'worker' as const,
      divisionVersion: 1,
      protocolMode: 'legacy' as const,
      agentId: 'ag_ren_leg',
      instanceId: 'ins_ren_leg',
      centerBindStatus: 'bound' as const,
      bindingStatus: 'bound' as const,
      status: 'active' as const,
      expiresAt: '2026-12-16T00:00:00Z',
      updatedAt: '2026-12-15T12:00:00Z',
    }
    h.store.set(KV.ops.leaseByKey(oldRenLegKey), renLegLease)
    h.store.set(KV.ops.leaseByWo('WO-UPG-REN-LEG'), renLegLease)
    h.store.set(KV.ops.instanceKeyByTicket('tk-ren-leg'), oldRenLegKey)
    h.store.set(KV.ops.lastSeqByInstance(oldRenLegKey), 92)
    h.workerMcp.setContextCursor(oldRenLegKey, '92')

    const oldRenPendKey = 'demo|WO-UPG-REN-PEND|worker:WO-UPG-REN-PEND:W1|pending:wl-ren-pend'
    const renPendLease = {
      instanceKey: oldRenPendKey,
      envScope: 'demo' as const,
      woId: 'WO-UPG-REN-PEND',
      ticketId: 'tk-ren-pend',
      leaseId: 'wl-ren-pend',
      leaseRevision: 2,
      workerActorId: 'worker:WO-UPG-REN-PEND:W1',
      workerSuffix: 'W1',
      workerDisplayName: 'DSH #W1',
      runId: 'run-ren-pend',
      runRevision: 1,
      bindingRevision: 1,
      workerToken: 'opsworker_ren_pend_tok',
      workerRole: 'worker' as const,
      divisionVersion: 1,
      protocolMode: 'v1.1' as const,
      agentId: 'ag_ren_pend',
      instanceId: 'ins_ren_pend',
      centerBindStatus: 'bound' as const,
      bindingStatus: 'bound' as const,
      status: 'active' as const,
      expiresAt: '2026-12-16T00:00:00Z',
      updatedAt: '2026-12-15T12:00:00Z',
    }
    h.store.set(KV.ops.leaseByKey(oldRenPendKey), renPendLease)
    h.store.set(KV.ops.leaseByWo('WO-UPG-REN-PEND'), renPendLease)
    h.store.set(KV.ops.instanceKeyByTicket('tk-ren-pend'), oldRenPendKey)
    h.store.set(KV.ops.lastSeqByInstance(oldRenPendKey), 92)
    h.workerMcp.setContextCursor(oldRenPendKey, '92')

    const upgRenLeg = await h.leases.renewLeaseInPlace(oldRenLegKey, { ttlMinutes: 120 })
    const canonRenLegKey = 'demo|WO-UPG-REN-LEG|worker:WO-UPG-REN-LEG:W1|ins_ren_leg'
    expect(upgRenLeg.instanceKey).toBe(canonRenLegKey)
    expect(upgRenLeg.protocolMode).toBe('v1.1')
    expect(upgRenLeg.leaseRevision).toBe(3)
    expect(h.leases.getByInstanceKey(oldRenLegKey)).toBeUndefined()
    expect(h.leases.getByInstanceKey(canonRenLegKey)?.instanceId).toBe('ins_ren_leg')
    expect(h.leases.listByWo('WO-UPG-REN-LEG', 'demo')).toHaveLength(1)
    expect(h.store.get(KV.ops.instanceKeyByTicket('tk-ren-leg'))).toBe(canonRenLegKey)
    expect(h.store.get(KV.ops.lastSeqByInstance(oldRenLegKey))).toBeUndefined()
    expect(h.store.get(KV.ops.lastSeqByInstance(canonRenLegKey))).toBe(92)
    expect(h.workerMcp.getContextCursor(canonRenLegKey)).toBe('92')

    const upgRenPend = await h.leases.renewLeaseInPlace(oldRenPendKey, { ttlMinutes: 120 })
    const canonRenPendKey = 'demo|WO-UPG-REN-PEND|worker:WO-UPG-REN-PEND:W1|ins_ren_pend'
    expect(upgRenPend.instanceKey).toBe(canonRenPendKey)
    expect(upgRenPend.protocolMode).toBe('v1.1')
    expect(upgRenPend.leaseRevision).toBe(3)
    expect(h.leases.getByInstanceKey(oldRenPendKey)).toBeUndefined()
    expect(h.leases.getByInstanceKey(canonRenPendKey)?.instanceId).toBe('ins_ren_pend')
    expect(h.leases.listByWo('WO-UPG-REN-PEND', 'demo')).toHaveLength(1)
    expect(h.store.get(KV.ops.instanceKeyByTicket('tk-ren-pend'))).toBe(canonRenPendKey)
    expect(h.store.get(KV.ops.lastSeqByInstance(oldRenPendKey))).toBeUndefined()
    expect(h.store.get(KV.ops.lastSeqByInstance(canonRenPendKey))).toBe(92)
    expect(h.workerMcp.getContextCursor(canonRenPendKey)).toBe('92')
  })

  it('6. preserves & self-heals unbound legacy workers against M SQL defaults (protocol_version=v1.1 + center_bind_status=unbound) so @-mentions keep waking W1 without weakening real pending_bind or explicit unbind', async () => {
    const legacyPosted: string[] = []
    let pollMessagesForLegacy: Array<Record<string, unknown>> = []
    let pollMessagesForHealed: Array<Record<string, unknown>> = []

    const h = await createIsolatedHarness(({ method, url, body, res }) => {
      if (url.pathname.endsWith('/org/control-state')) {
        return sendJson(res, 200, {
          ok: true,
          env_scope: 'demo',
          controller_id: 'bot:resolver',
          hub_instance_id: 'hub_live_unbound_1',
          pending_commands: [],
          pending_worker_tasks: [],
          pending_worker_tasks_has_more: false,
          worker_holds: [
            // M SQL defaults on an existing unbound legacy lease (v3_routes.py:5055-5124)
            {
              env_scope: 'demo',
              work_order_id: 'WO-LIVE-LEG-1',
              actor_id: 'worker:WO-LIVE-LEG-1:W1',
              controller_id: 'bot:resolver',
              agent_id: '',
              instance_id: '',
              template_id: '',
              template_revision: 0,
              policy_revision: 0,
              lease_id: 'wl-live-leg-1',
              lease_revision: 1,
              run_id: 'run-live-leg-1',
              run_revision: 1,
              binding_revision: 1,
              protocol_version: 'v1.1',
              center_bind_status: 'unbound',
              run_status: 'running',
              hold_revision: 0,
              hold_id: null,
            },
            // M SQL defaults on an already-corrupted live lease (previously flipped to pending: by 2bb2fb5)
            {
              env_scope: 'demo',
              work_order_id: 'WO-LIVE-HEAL-1',
              actor_id: 'worker:WO-LIVE-HEAL-1:W1',
              controller_id: 'bot:resolver',
              agent_id: '',
              instance_id: '',
              template_id: '',
              template_revision: 0,
              policy_revision: 0,
              lease_id: 'wl-live-heal-1',
              lease_revision: 1,
              run_id: 'run-live-heal-1',
              run_revision: 1,
              binding_revision: 1,
              protocol_version: 'v1.1',
              center_bind_status: 'unbound',
              run_status: 'running',
              hold_revision: 0,
              hold_id: null,
            },
            // Genuine HTTP 202 pending_bind lease — MUST stay v1.1 pending_binding!
            {
              env_scope: 'demo',
              work_order_id: 'WO-REAL-PEND-1',
              actor_id: 'worker:WO-REAL-PEND-1:W1',
              controller_id: 'bot:resolver',
              agent_id: '',
              instance_id: '',
              template_id: 'tpl_worker_std',
              template_revision: 1,
              policy_revision: 0,
              lease_id: 'wl-real-pend-1',
              lease_revision: 1,
              run_id: 'run-real-pend-1',
              run_revision: 1,
              binding_revision: 1,
              protocol_version: 'v1.1',
              center_bind_status: 'pending_bind',
              run_status: 'running',
              hold_revision: 0,
              hold_id: null,
            },
          ],
        })
      }
      if (url.pathname.endsWith('/org/heartbeat')) {
        return sendJson(res, 200, { ok: true, env_scope: 'demo' })
      }
      if (url.pathname.includes('/org/runs/')) {
        return sendJson(res, 200, { ok: true, env_scope: 'demo', run: { status: 'running', admin_override_stop: 0 } })
      }
      if (url.pathname.endsWith('/org/work-orders/WO-LIVE-LEG-1')) {
        return sendJson(res, 200, {
          ok: true,
          work_order: { work_order_id: 'WO-LIVE-LEG-1', status: 'in_progress', messages: pollMessagesForLegacy },
          messages: pollMessagesForLegacy,
        })
      }
      if (url.pathname.endsWith('/org/work-orders/WO-LIVE-HEAL-1')) {
        return sendJson(res, 200, {
          ok: true,
          work_order: { work_order_id: 'WO-LIVE-HEAL-1', status: 'in_progress', messages: pollMessagesForHealed },
          messages: pollMessagesForHealed,
        })
      }
      if (method === 'POST' && url.pathname.endsWith('/messages')) {
        legacyPosted.push(String(body.text ?? ''))
        return sendJson(res, 200, { ok: true, msg_id: `msg_${legacyPosted.length}` })
      }
      if (url.pathname.endsWith('/dispatch-worker') && body.legacy_lease_id === 'wl-live-leg-1') {
        return sendJson(res, 200, {
          ok: true,
          env_scope: 'demo',
          lease_id: 'wl-live-leg-1',
          lease_revision: 2,
          run_id: 'run-live-leg-1',
          run_revision: 1,
          binding_revision: 1,
          actor_id: 'worker:WO-LIVE-LEG-1:W1',
          protocol_version: 'v1.1',
          center_bind_status: 'unbound',
          instance_id: '',
          agent_id: '',
          template_id: '',
          expires_at: '2026-12-17T00:00:00Z',
        })
      }
      return sendJson(res, 200, { ok: true, env_scope: 'demo' })
    })

    const mkTicket = (woId: string) => h.engine.dispatchDirect({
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

    // A. Existing clean legacy lease (never bound to Center)
    const tkLeg = mkTicket('WO-LIVE-LEG-1')
    const legKey = 'demo|WO-LIVE-LEG-1|worker:WO-LIVE-LEG-1:W1|legacy:wl-live-leg-1'
    h.leases.save({
      instanceKey: legKey,
      envScope: 'demo',
      woId: 'WO-LIVE-LEG-1',
      ticketId: tkLeg.id,
      leaseId: 'wl-live-leg-1',
      workerActorId: 'worker:WO-LIVE-LEG-1:W1',
      workerSuffix: 'W1',
      workerDisplayName: 'DSH SuperAgent (主控智能体) #W1',
      runId: 'run-live-leg-1',
      workerToken: 'opsworker_live_leg_tok',
      workerRole: 'worker',
      divisionVersion: 1,
      protocolMode: 'legacy',
      bindingStatus: 'legacy',
      activeHold: null,
      status: 'active',
      expiresAt: '2026-12-16T21:30:58Z',
      updatedAt: '2026-12-16T10:30:58Z',
    })
    h.store.set(KV.ops.lastSeqByInstance(legKey), 109)

    // B. Already-corrupted live lease (previously mis-promoted by 2bb2fb5 to v1.1 + unbound + pending: key)
    const tkHeal = mkTicket('WO-LIVE-HEAL-1')
    const corruptedPendingKey = 'demo|WO-LIVE-HEAL-1|worker:WO-LIVE-HEAL-1:W1|pending:wl-live-heal-1'
    const healedLegKey = 'demo|WO-LIVE-HEAL-1|worker:WO-LIVE-HEAL-1:W1|legacy:wl-live-heal-1'
    h.leases.save({
      instanceKey: corruptedPendingKey,
      envScope: 'demo',
      woId: 'WO-LIVE-HEAL-1',
      ticketId: tkHeal.id,
      leaseId: 'wl-live-heal-1',
      leaseRevision: 1,
      runRevision: 1,
      bindingRevision: 1,
      workerActorId: 'worker:WO-LIVE-HEAL-1:W1',
      workerSuffix: 'W1',
      workerDisplayName: 'DSH SuperAgent (主控智能体) #W1',
      runId: 'run-live-heal-1',
      workerToken: 'opsworker_live_heal_tok',
      workerRole: 'worker',
      divisionVersion: 1,
      protocolMode: 'v1.1',
      centerBindStatus: 'unbound',
      bindingStatus: 'unbound',
      activeHold: null,
      status: 'active',
      expiresAt: '2026-12-16T21:30:58Z',
      updatedAt: '2026-12-16T10:30:58Z',
    })
    h.store.set(KV.ops.lastSeqByInstance(corruptedPendingKey), 109)

    // C. Genuine HTTP 202 pending_bind lease (control — must remain blocked in v1.1 pending_binding!)
    const realPendKey = 'demo|WO-REAL-PEND-1|worker:WO-REAL-PEND-1:W1|pending:wl-real-pend-1'
    h.leases.save({
      instanceKey: realPendKey,
      envScope: 'demo',
      woId: 'WO-REAL-PEND-1',
      ticketId: '',
      leaseId: 'wl-real-pend-1',
      workerActorId: 'worker:WO-REAL-PEND-1:W1',
      workerSuffix: 'W1',
      workerDisplayName: 'DSH SuperAgent (主控智能体) #W1',
      runId: 'run-real-pend-1',
      workerToken: 'opsworker_real_pend_tok',
      workerRole: 'worker',
      divisionVersion: 1,
      protocolMode: 'v1.1',
      templateId: 'tpl_worker_std',
      centerBindStatus: 'pending_bind',
      bindingStatus: 'pending_binding',
      activeHold: null,
      status: 'active',
      expiresAt: '2026-12-16T21:30:58Z',
      updatedAt: '2026-12-16T10:30:58Z',
    })

    // D. Genuine bound v1.1 lease that later receives explicit `work.binding_changed` -> `unbound` (must NOT downgrade to legacy!)
    const tkExplicitUnbind = mkTicket('WO-EXPLICIT-UNBIND')
    const boundKey = 'demo|WO-EXPLICIT-UNBIND|worker:WO-EXPLICIT-UNBIND:W1|ins_exp_1'
    h.leases.save({
      instanceKey: boundKey,
      envScope: 'demo',
      woId: 'WO-EXPLICIT-UNBIND',
      ticketId: tkExplicitUnbind.id,
      leaseId: 'wl-exp-1',
      leaseRevision: 1,
      runRevision: 1,
      bindingRevision: 1,
      workerActorId: 'worker:WO-EXPLICIT-UNBIND:W1',
      workerSuffix: 'W1',
      workerDisplayName: 'DSH SuperAgent (主控智能体) #W1',
      runId: 'run-exp-1',
      workerToken: 'opsworker_exp_tok',
      workerRole: 'worker',
      divisionVersion: 1,
      protocolMode: 'v1.1',
      agentId: 'ag_exp_1',
      instanceId: 'ins_exp_1',
      templateId: 'tpl_worker_std',
      centerBindStatus: 'bound',
      bindingStatus: 'bound',
      activeHold: null,
      status: 'active',
      expiresAt: '2026-12-16T21:30:58Z',
      updatedAt: '2026-12-16T10:30:58Z',
    })

    // Run reconnect against M's `worker_holds[]` carrying SQL defaults
    await h.controller.reconcileAfterReconnect()

    // A: Clean legacy lease MUST stay legacy (NOT flipped to v1.1/unbound or rekeyed to pending:)
    const legAfter = h.leases.getByInstanceKey(legKey)
    expect(legAfter?.protocolMode).toBe('legacy')
    expect(legAfter?.bindingStatus).toBe('legacy')
    expect(legAfter?.centerBindStatus).toBeUndefined()
    expect(h.leases.listByWo('WO-LIVE-LEG-1', 'demo')).toHaveLength(1)

    // B: Already-corrupted lease MUST self-heal back to legacy: key with centerBindStatus cleared & seq=109 preserved
    expect(h.leases.getByInstanceKey(corruptedPendingKey)).toBeUndefined()
    const healedAfter = h.leases.getByInstanceKey(healedLegKey)
    expect(healedAfter?.protocolMode).toBe('legacy')
    expect(healedAfter?.bindingStatus).toBe('legacy')
    expect(healedAfter?.centerBindStatus).toBeUndefined()
    expect(h.leases.getByTicket(tkHeal.id)?.instanceKey).toBe(healedLegKey)
    expect(h.store.get(KV.ops.lastSeqByInstance(healedLegKey))).toBe(109)

    // C: Genuine pending_bind lease MUST remain v1.1 + pending_binding
    const realPendAfter = h.leases.getByInstanceKey(realPendKey)
    expect(realPendAfter?.protocolMode).toBe('v1.1')
    expect(realPendAfter?.centerBindStatus).toBe('pending_bind')
    expect(realPendAfter?.bindingStatus).toBe('pending_binding')

    // Verify SSE `agent.mentioned` (without task_ref) wakes BOTH A and self-healed B from standby!
    h.started.length = 0
    h.delivered.length = 0
    await h.controller.handleControlEvent({
      seqId: 501,
      event: 'agent.mentioned',
      hubInstanceId: 'hub_live_unbound_1',
      envScope: 'demo',
      runId: 'run-live-leg-1',
      workOrderId: 'WO-LIVE-LEG-1',
      commandId: '',
      action: 'mentioned',
      actorId: 'worker:WO-LIVE-LEG-1:W1',
      targetWorkerId: 'worker:WO-LIVE-LEG-1:W1',
      data: {
        seq: 110,
        msg_id: 'msg-110-leg',
        sender_id: 'user:cheng',
        sender_type: 'engineer',
        sender_name: '程庆宇',
        text: '@DSH SuperAgent (主控智能体) #W1 重新执行一次 ops_get_run_state',
      },
    })
    await h.controller.handleControlEvent({
      seqId: 502,
      event: 'agent.mentioned',
      hubInstanceId: 'hub_live_unbound_1',
      envScope: 'demo',
      runId: 'run-live-heal-1',
      workOrderId: 'WO-LIVE-HEAL-1',
      commandId: '',
      action: 'mentioned',
      actorId: 'worker:WO-LIVE-HEAL-1:W1',
      targetWorkerId: 'worker:WO-LIVE-HEAL-1:W1',
      data: {
        seq: 110,
        msg_id: 'msg-110-heal',
        sender_id: 'user:cheng',
        sender_type: 'engineer',
        sender_name: '程庆宇',
        text: '@DSH SuperAgent (主控智能体) #W1 重新执行一次 ops_get_run_state',
      },
    })
    expect([...h.started, ...h.delivered]).toEqual([tkLeg.id, tkHeal.id])

    // Verify 16s polling `syncOnce()` ALSO wakes BOTH A and self-healed B on seq=111!
    pollMessagesForLegacy = [{
      seq: 111,
      sender_id: 'user:cheng',
      sender_type: 'engineer',
      sender_name: '程庆宇',
      text: '@DSH SuperAgent (主控智能体) #W1 轮询兜底验证',
      mentions: [{ kind: 'worker', id: 'worker:WO-LIVE-LEG-1:W1', display_name: 'DSH SuperAgent (主控智能体) #W1' }],
    }]
    pollMessagesForHealed = [{
      seq: 111,
      sender_id: 'user:cheng',
      sender_type: 'engineer',
      sender_name: '程庆宇',
      text: '@DSH SuperAgent (主控智能体) #W1 自愈后轮询兜底验证',
      mentions: [{ kind: 'worker', id: 'worker:WO-LIVE-HEAL-1:W1', display_name: 'DSH SuperAgent (主控智能体) #W1' }],
    }]
    const pollRes = await h.controller.syncOnce()
    expect(pollRes.messages).toBe(2)
    expect(h.store.get(KV.ops.lastSeqByInstance(legKey))).toBe(111)
    expect(h.store.get(KV.ops.lastSeqByInstance(healedLegKey))).toBe(111)
    expect(h.store.tickets.get(tkLeg.id)?.inputs.length).toBeGreaterThanOrEqual(2)
    expect(h.store.tickets.get(tkHeal.id)?.inputs.length).toBeGreaterThanOrEqual(2)

    // Verify `ops_post_message` works on BOTH A and self-healed B (not blocked by pending_binding!)
    const legTools = h.makeTools(tkLeg.id)
    const healTools = h.makeTools(tkHeal.id)
    await legTools.get('ops_post_message')!.execute({ text: 'legacy reply ok' }, new AbortController().signal)
    await healTools.get('ops_post_message')!.execute({ text: 'healed reply ok' }, new AbortController().signal)
    expect(legacyPosted).toEqual(['legacy reply ok', 'healed reply ok'])

    // Verify renewal returning M SQL defaults (`protocol_version=v1.1`, `center_bind_status=unbound`, empty instance_id) keeps legacy mode!
    const renewedLeg = await h.leases.renewLeaseInPlace(legKey, { ttlMinutes: 120 })
    expect(renewedLeg.instanceKey).toBe(legKey)
    expect(renewedLeg.protocolMode).toBe('legacy')
    expect(renewedLeg.bindingStatus).toBe('legacy')
    expect(renewedLeg.centerBindStatus).toBeUndefined()
    expect(renewedLeg.leaseRevision).toBe(2)

    // Verify explicit `work.binding_changed` -> `unbound` on previously bound v1.1 lease stays v1.1 + unbound (NEVER downgrades to legacy!)
    await h.controller.handleControlEvent({
      seqId: 503,
      event: 'work.binding_changed',
      hubInstanceId: 'hub_live_unbound_1',
      envScope: 'demo',
      runId: 'run-exp-1',
      workOrderId: 'WO-EXPLICIT-UNBIND',
      commandId: '',
      action: 'binding_changed',
      actorId: 'worker:WO-EXPLICIT-UNBIND:W1',
      instanceId: 'ins_exp_1',
      bindingRevision: 2,
      data: {
        lease_id: 'wl-exp-1',
        center_bind_status: 'unbound',
        protocol_version: 'v1.1',
      },
    })
    const explicitUnbound = h.leases.getByInstanceKey(boundKey)
    expect(explicitUnbound?.protocolMode).toBe('v1.1')
    expect(explicitUnbound?.centerBindStatus).toBe('unbound')
    expect(explicitUnbound?.bindingStatus).toBe('unbound')
  })
})
