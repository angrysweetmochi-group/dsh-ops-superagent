/**
 * Unified Agent & L2 MCP v1.1 Contract & Acceptance Test Suite (D01–D06)
 * Uses ONLY demo instances (`env_scope="demo"`, `WO-DEMO-101`, `WO-DEMO-102`) and simulated machines (`demo_A`, `demo_B`)
 * against an in-process Mock M + Mock Center JSON-RPC 2.0 server (`POST /v3/work-orders/{wo_id}/runs/{run_id}/agent-mcp`).
 */
import { existsSync, mkdtempSync, mkdirSync, rmSync, writeFileSync } from 'node:fs'
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { Store } from '../src/app/store.ts'
import { executorTools } from '../src/app/tools/executor.ts'
import { opsWorkerTools } from '../src/app/tools/ops-worker.ts'
import { Engine, liveTicket, type Policy, type SourceScope } from '../src/core/index.ts'
import { ticketExecution } from '../src/executor/dsh.ts'
import { KV } from '../src/kv.ts'
import { OpsApiClient, type AgentMcpCatalogRelease } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager, leaseKeyOf } from '../src/ops/leases.ts'
import { WorkerMcpSessionManager, normalizeOperationStatus } from '../src/ops/worker-mcp.ts'
import { OpsWorkOrderController, type OpsSourceConfig } from '../src/sources/ops.ts'

interface MockInstanceState {
  woId: string
  actorId: string
  agentId: string
  instanceId: string
  templateId: string
  templateRevision: number
  bindingRevision: number
  runId: string
  runRevision: number
  leaseId: string
  leaseRevision: number
  workerSuffix: string
  workerRole: 'worker' | 'kb_summary'
  workerToken: string
  status: 'running' | 'paused' | 'stopped'
  currentHold: Record<string, unknown> | null
  holdRevision: number
  pendingRequest: Record<string, unknown> | null
  catalogRevision: string
  catalogItems: AgentMcpCatalogRelease[]
}

describe('Unified Agent & L2 MCP v1.1 Worker Protocol Acceptance (D01–D06)', () => {
  const dirs: string[] = []
  const stores: Store[] = []
  const servers: Server[] = []

  afterEach(async () => {
    for (const srv of servers.splice(0)) {
      srv.closeAllConnections?.()
      await new Promise<void>(resolve => srv.close(() => resolve()))
    }
    for (const s of stores.splice(0)) s.close()
    for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true })
  })

  async function createV11DemoHarness() {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-ops-v11-'))
    dirs.push(dir)
    const store = new Store(join(dir, 'orchestrator.sqlite'))
    stores.push(store)

    const instancesByToken = new Map<string, MockInstanceState>()
    const instancesByKey = new Map<string, MockInstanceState>()
    const tasks = new Map<string, { state: string; trigger_reason: string; woId: string; runId: string }>()
    const operations = new Map<string, { status: string; receipt_id?: string; result_ref?: string; tool: string; release_id: string; args: Record<string, unknown> }>()
    const orders = new Map<string, { folder_key: string; issue_title: string; messages: Array<Record<string, unknown>> }>()
    const log = {
      mcpCalls: [] as Array<{ woId: string; runId: string; token: string; name: string; args: Record<string, unknown> }>,
      acks: [] as Array<{ runId: string; token: string; body: Record<string, unknown> }>,
      heartbeats: [] as Array<{ runId: string; token: string; body: Record<string, unknown> }>,
      legacyF2Hits: 0,
      executeHitsByTool: new Map<string, number>(),
      lookupHits: [] as string[],
      finishHits: [] as Array<{ task_ref: string; outcome: string; request_id?: string }>,
      kbSubmits: [] as Array<{ woId: string; body: Record<string, unknown> }>,
    }

    let opSeq = 100
    let reqSeq = 16
    let unknownOnNextExecuteTool: string | null = null
    let denyMarketReleaseId: string | null = null
    let dispatchHandler: ((woId: string, body: Record<string, unknown>) => Record<string, unknown>) | undefined
    let executeOverride: ((ctx: { woId: string; runId: string; relId: string; tool: string; opId: string; args: Record<string, unknown> }) => Record<string, unknown> | undefined) | undefined
    const lookupSequences = new Map<string, Array<Record<string, unknown>>>()

    function registerMockInstance(state: MockInstanceState): Record<string, unknown> {
      instancesByToken.set(state.workerToken, state)
      instancesByKey.set(`${state.woId}|${state.runId}`, state)
      return {
        ok: true,
        env_scope: 'demo',
        work_order_id: state.woId,
        actor_id: state.actorId,
        worker_actor_id: state.actorId,
        agent_id: state.agentId,
        instance_id: state.instanceId,
        template_id: state.templateId,
        template_revision: state.templateRevision,
        binding_revision: state.bindingRevision,
        run_id: state.runId,
        run_revision: state.runRevision,
        lease_id: state.leaseId,
        lease_revision: state.leaseRevision,
        worker_suffix: state.workerSuffix,
        worker_display_name: `DSH SuperAgent #${state.workerSuffix}`,
        worker_role: state.workerRole,
        status: 'active',
        expires_at: new Date(Date.now() + 3600_000).toISOString(),
        worker_token_once: state.workerToken,
        division_version: 1,
        run: state.workerRole === 'kb_summary' ? null : { run_id: state.runId, run_revision: state.runRevision, division_version: 1 },
      }
    }

    function mcpOk(id: unknown, data: Record<string, unknown>, operationId?: string) {
      return {
        jsonrpc: '2.0',
        id,
        result: {
          content: [{ type: 'text', text: JSON.stringify({ ok: true, ...(operationId ? { operation_id: operationId } : {}), data }) }],
          isError: false,
        },
      }
    }

    function mcpErr(id: unknown, code: string, message: string, extra: Record<string, unknown> = {}) {
      return {
        jsonrpc: '2.0',
        id,
        result: {
          content: [{ type: 'text', text: JSON.stringify({ ok: false, code, message, retryable: false, ...extra }) }],
          isError: true,
        },
      }
    }

    const srv = createServer((req: IncomingMessage, res: ServerResponse) => {
      const bufs: Buffer[] = []
      req.on('data', c => bufs.push(c as Buffer))
      req.on('end', () => {
        const raw = Buffer.concat(bufs).toString('utf8')
        const body = raw ? JSON.parse(raw) as Record<string, unknown> : {}
        const url = new URL(req.url ?? '/', 'http://127.0.0.1')
        const path = url.pathname.replace(/^\/machine-hub\/v2/, '')
        const token = String(req.headers['x-bot-token'] ?? '')
        const json = (status: number, data: unknown) => {
          res.writeHead(status, { 'content-type': 'application/json' })
          res.end(JSON.stringify(data))
        }

        if (path.startsWith('/v3/f2/')) {
          log.legacyF2Hits++
          return json(500, { detail: { code: 'legacy_f2_forbidden_in_v11', message: 'v1.1 must never fall back to /v3/f2' } })
        }

        const dispMatch = /^\/v3\/work-orders\/([^/]+)\/dispatch-worker$/.exec(path)
        if (dispMatch && dispatchHandler) {
          const woId = decodeURIComponent(dispMatch[1]!)
          return json(200, dispatchHandler(woId, body))
        }

        const mcpMatch = /^\/v3\/work-orders\/([^/]+)\/runs\/([^/]+)\/agent-mcp$/.exec(path)
        if (mcpMatch && req.method === 'POST') {
          const woId = decodeURIComponent(mcpMatch[1]!)
          const runId = decodeURIComponent(mcpMatch[2]!)
          const inst = instancesByToken.get(token)
          if (!inst || inst.woId !== woId || inst.runId !== runId) {
            return json(401, { detail: { code: 'auth_expired', message: 'lease token mismatch for work_order/run' } })
          }
          if (inst.status === 'stopped') {
            return json(401, { detail: { code: 'auth_expired', message: 'run stopped' } })
          }
          const params = (body.params ?? {}) as Record<string, unknown>
          const toolName = String(params.name ?? '')
          const args = (params.arguments ?? {}) as Record<string, unknown>
          log.mcpCalls.push({ woId, runId, token, name: toolName, args })

          if (toolName === 'get_task') {
            const tRef = String(args.task_ref ?? '')
            const t = tasks.get(tRef) ?? { state: 'queued', trigger_reason: 'direct_mention', woId, runId }
            return json(200, mcpOk(body.id, { kind: 'work_order', task_ref: tRef, state: t.state, trigger_reason: t.trigger_reason, expires_at: new Date(Date.now() + 600_000).toISOString() }))
          }
          if (toolName === 'claim_task') {
            const tRef = String(args.task_ref ?? '')
            const t = tasks.get(tRef) ?? { state: 'queued', trigger_reason: 'direct_mention', woId, runId }
            t.state = 'claimed'
            tasks.set(tRef, t)
            return json(200, mcpOk(body.id, { claimed: true, task_ref: tRef, expires_at: new Date(Date.now() + 600_000).toISOString() }))
          }
          if (toolName === 'get_context') {
            const knownCat = String(args.known_catalog ?? '')
            const unchanged = Boolean(knownCat && knownCat === inst.catalogRevision)
            return json(200, mcpOk(body.id, {
              work_order_id: woId,
              run_id: runId,
              summary: `Demo order ${woId}`,
              messages: [],
              next_cursor: 'cur_1',
              has_more: false,
              artifacts: [],
              current_hold: inst.currentHold,
              hold_revision: inst.holdRevision,
              pending_request: inst.pendingRequest,
              catalog: {
                revision: inst.catalogRevision,
                unchanged,
                items: unchanged ? [] : inst.catalogItems,
              },
            }))
          }
          if (toolName === 'hub_catalog') {
            const knownRev = String(args.revision ?? '')
            const unchanged = Boolean(knownRev && knownRev === inst.catalogRevision)
            return json(200, mcpOk(body.id, {
              revision: inst.catalogRevision,
              unchanged,
              items: unchanged ? [] : inst.catalogItems,
            }))
          }
          if (toolName === 'hub_describe') {
            const relId = String(args.release_id ?? '')
            const targetTool = String(args.tool ?? '')
            if (denyMarketReleaseId && relId === denyMarketReleaseId) {
              return json(200, mcpErr(body.id, 'denied', `管理员已移除扩展 ${relId}`))
            }
            const rel = inst.catalogItems.find(r => r.release_id === relId && r.tools.includes(targetTool))
            if (!rel) {
              return json(200, mcpErr(body.id, 'stale_catalog', `release ${relId}/${targetTool} not in current catalog`))
            }
            const isWrite = targetTool !== 'ops_list_order_machines' && targetTool !== 'read_diag' && targetTool !== 'explain_log'
            const opId = isWrite ? `op_${++opSeq}` : `op_read_${++opSeq}`
            return json(200, mcpOk(body.id, {
              name: targetTool,
              description: `Tool ${targetTool} from ${relId}`,
              inputSchema: { type: 'object', additionalProperties: true },
              catalog_revision: inst.catalogRevision,
              effect: isWrite ? 'write' : 'read',
              operation_id: opId,
            }))
          }
          if (toolName === 'hub_execute') {
            const relId = String(args.release_id ?? '')
            const targetTool = String(args.tool ?? '')
            const opId = String(args.operation_id ?? `op_${++opSeq}`)
            const catRev = String(args.catalog_revision ?? '')
            const toolArgs = (args.arguments ?? {}) as Record<string, unknown>

            if (denyMarketReleaseId && relId === denyMarketReleaseId) {
              return json(200, mcpErr(body.id, 'denied', `扩展 ${relId} 已被管理员撤销`, { operation_id: opId }))
            }
            if (catRev && catRev !== inst.catalogRevision) {
              return json(200, mcpErr(body.id, 'stale_catalog', `catalog_revision=${catRev} 已失效`, { operation_id: opId }))
            }
            const rel = inst.catalogItems.find(r => r.release_id === relId && r.tools.includes(targetTool))
            if (!rel) {
              return json(200, mcpErr(body.id, 'stale_hold', `release ${relId} 不属于当前持有`, { operation_id: opId }))
            }
            log.executeHitsByTool.set(targetTool, (log.executeHitsByTool.get(targetTool) ?? 0) + 1)

            if (executeOverride) {
              const custom = executeOverride({ woId, runId, relId, tool: targetTool, opId, args: toolArgs })
              if (custom) {
                return json(200, mcpOk(body.id, custom, opId))
              }
            }

            if (unknownOnNextExecuteTool === targetTool) {
              unknownOnNextExecuteTool = null
              operations.set(opId, {
                status: 'succeeded',
                receipt_id: `rcpt_${opId}`,
                result_ref: `artifact://${woId}/${opId}`,
                tool: targetTool,
                release_id: relId,
                args: toolArgs,
              })
              return json(200, mcpErr(body.id, 'unknown', '提交后网络超时，结果待查回执', { operation_id: opId }))
            }

            if (targetTool === 'ops_list_order_machines') {
              return json(200, mcpOk(body.id, {
                status: 'ok',
                result: { machines: [{ machine: 'demo_A', app_id: 'pyccd' }, { machine: 'demo_B', app_id: 'pyccd' }], current_hold: inst.currentHold, pending_request: inst.pendingRequest },
              }, opId))
            }
            if (targetTool === 'ops_request_machine_access') {
              const reqId = `req_${++reqSeq}`
              inst.pendingRequest = {
                request_id: reqId,
                machine: toolArgs.machine,
                access_level: toolArgs.access_level ?? 'read_only',
                reason: toolArgs.reason,
              }
              operations.set(opId, { status: 'pending_approval', receipt_id: `rcpt_${reqId}`, tool: targetTool, release_id: relId, args: toolArgs })
              return json(200, mcpOk(body.id, {
                status: 'pending_approval',
                request_id: reqId,
                request_revision: 1,
                previous_hold_id: inst.currentHold ? (inst.currentHold.hold_id as string) : null,
                hold_revision: inst.holdRevision,
              }, opId))
            }
            if (targetTool === 'ops_release_machine_access') {
              inst.currentHold = null
              inst.holdRevision++
              inst.catalogRevision = `cat_rel_${inst.holdRevision}`
              inst.catalogItems = inst.catalogItems.filter(r => r.source !== 'machine')
              operations.set(opId, { status: 'succeeded', receipt_id: `rcpt_${opId}`, tool: targetTool, release_id: relId, args: toolArgs })
              return json(200, mcpOk(body.id, { status: 'ok', released: true, hold_revision: inst.holdRevision }, opId))
            }

            operations.set(opId, { status: 'succeeded', receipt_id: `rcpt_${opId}`, result_ref: `res://${relId}/${targetTool}`, tool: targetTool, release_id: relId, args: toolArgs })
            return json(200, mcpOk(body.id, {
              status: 'ok',
              receipt_id: `rcpt_${opId}`,
              result: { release_id: relId, tool: targetTool, machine: rel.machine_label ?? null, echoed_args: toolArgs },
            }, opId))
          }
          if (toolName === 'finish_task') {
            const tRef = String(args.task_ref ?? '')
            const outcome = String(args.outcome ?? 'done')
            const reqId = typeof args.request_id === 'string' ? args.request_id : undefined
            log.finishHits.push({ task_ref: tRef, outcome, ...(reqId ? { request_id: reqId } : {}) })
            const t = tasks.get(tRef)
            if (t) t.state = outcome
            return json(200, mcpOk(body.id, { finished: true, task_ref: tRef, outcome }))
          }
          if (toolName === 'lookup_operation') {
            const opId = String(args.operation_id ?? '')
            log.lookupHits.push(opId)
            const seqQueue = lookupSequences.get(opId)
            if (seqQueue && seqQueue.length > 0) {
              const nextStep = seqQueue.length > 1 ? seqQueue.shift()! : seqQueue[0]!
              return json(200, mcpOk(body.id, { operation_id: opId, ...nextStep }))
            }
            const op = operations.get(opId)
            if (!op) return json(200, mcpOk(body.id, { operation_id: opId, status: 'unknown' }))
            return json(200, mcpOk(body.id, { operation_id: opId, status: op.status, receipt_id: op.receipt_id, result_ref: op.result_ref }))
          }
          return json(200, mcpErr(body.id, 'invalid_parameters', `unknown tool ${toolName}`))
        }

        if (path === '/v3/agent/control-state') {
          const inst = instancesByToken.get(token)
          if (!inst) return json(401, { detail: { code: 'auth_expired', message: 'revoked' } })
          return json(200, {
            ok: true,
            env_scope: 'demo',
            hub_instance_id: 'hub-demo',
            agent_actor_id: inst.actorId,
            runs: [{ run_id: inst.runId, run_revision: inst.runRevision, work_order_id: inst.woId, status: inst.status, division_version: 1 }],
            pending_commands: [],
          })
        }

        const hbMatch = /^\/v3\/agent\/runs\/([^/]+)\/heartbeat$/.exec(path)
        if (hbMatch) {
          log.heartbeats.push({ runId: decodeURIComponent(hbMatch[1]!), token, body })
          return json(200, { ok: true })
        }

        const ackMatch = /^\/v3\/agent\/runs\/([^/]+)\/ack$/.exec(path)
        if (ackMatch) {
          log.acks.push({ runId: decodeURIComponent(ackMatch[1]!), token, body })
          const inst = instancesByToken.get(token)
          if (inst) inst.status = body.status === 'stopped' ? 'stopped' : 'paused'
          return json(200, { ok: true })
        }

        const ctxMatch = /^\/v3\/work-orders\/([^/]+)\/worker-context$/.exec(path)
        if (ctxMatch) return json(200, { ok: true })

        const kbMatch = /^\/v3\/work-orders\/([^/]+)\/knowledge-summary$/.exec(path)
        if (kbMatch) {
          log.kbSubmits.push({ woId: decodeURIComponent(kbMatch[1]!), body })
          return json(200, { ok: true })
        }

        const woMatch = /^\/v3\/work-orders\/([^/]+)$/.exec(path)
        if (woMatch && req.method === 'GET') {
          const woId = decodeURIComponent(woMatch[1]!)
          const order = orders.get(woId) ?? { folder_key: woId, issue_title: woId, messages: [] }
          const afterSeq = Number(url.searchParams.get('after_seq') ?? '0')
          return json(200, {
            ok: true,
            work_order: {
              work_order_id: woId,
              folder_key: order.folder_key,
              issue_title: order.issue_title,
              stage: 'open',
              status: 'open',
              messages: order.messages.filter(m => Number(m.seq ?? 0) > afterSeq),
            },
          })
        }

        if (path === '/v3/work-orders/pool') {
          return json(200, { ok: true, work_orders: [] })
        }

        return json(404, { detail: { code: 'not_found', message: path } })
      })
    })
    servers.push(srv)
    await new Promise<void>(resolve => srv.listen(0, '127.0.0.1', () => resolve()))
    const port = (srv.address() as { port: number }).port
    const baseUrl = `http://127.0.0.1:${port}/machine-hub/v2`

    const masterClient = new OpsApiClient({
      baseUrl,
      token: 'opsbot_demo_master_001',
      envScope: 'demo',
      analysisHost: 'DSH-DEMO',
    })
    const leases = new WorkerLeaseManager(store, () => masterClient)
    const workerMcp = new WorkerMcpSessionManager(store, leases)
    const fakeEvents = [{ type: 'user/message', data: { role: 'user', content: [{ type: 'text', text: '演示单诊断上下文' }] } }]
    const fakeCtx = {
      agents: { get: () => ({ session: { snapshotEvents: () => fakeEvents } }) },
      sessionController: { inspect: async () => ({ events: fakeEvents }) },
    }
    const archiver = new ContextArchiver(fakeCtx as never, leases)

    const started: string[] = []
    const delivered: Array<{ ticketId: string; text: string }> = []
    const halted: Array<{ ticketId: string; reason: string }> = []
    const activeTurns = new Set<string>()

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
        start: t => { started.push(t.id); activeTurns.add(t.id) },
        deliver: (t) => {
          const latest = t.inputs.at(-1)
          const text = latest?.kind === 'trigger' ? (store.triggers.get(latest.triggerId)?.text ?? '') : ''
          delivered.push({ ticketId: t.id, text })
          activeTurns.add(t.id)
        },
        stop: () => {},
      },
      prepareTicket: (ticket, outcome) => ({ ...ticket, execution: ticketExecution(ticket, outcome, store.settings(), dir) }),
      outbox: { send: () => ({ id: 'm', status: 'queued', reused: false }), withdraw: () => {}, status: () => undefined },
    })

    const cfg: OpsSourceConfig = {
      baseUrl,
      botToken: 'opsbot_demo_master_001',
      envScope: 'demo',
      analysisHost: 'DSH-DEMO',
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

    return {
      dir,
      store,
      engine,
      leases,
      workerMcp,
      archiver,
      controller,
      orders,
      tasks,
      operations,
      log,
      started,
      delivered,
      halted,
      activeTurns,
      registerMockInstance,
      makeTools,
      setUnknownNextTool: (toolName: string | null) => { unknownOnNextExecuteTool = toolName },
      setDenyMarketRelease: (relId: string | null) => { denyMarketReleaseId = relId },
      setDispatchHandler: (fn: (woId: string, body: Record<string, unknown>) => Record<string, unknown>) => { dispatchHandler = fn },
      setExecuteOverride: (fn: typeof executeOverride) => { executeOverride = fn },
      setLookupSequence: (opId: string, steps: Array<Record<string, unknown>>) => { lookupSequences.set(opId, [...steps]) },
      baseUrl,
      masterClient,
    }
  }

  const orderCatalogRelease = (id = 'rel_order_7'): AgentMcpCatalogRelease => ({
    release_id: id,
    name: 'Work Order Core',
    version: '1.1.0',
    source: 'order',
    tools: ['ops_list_order_machines', 'ops_request_machine_access', 'ops_release_machine_access', 'ops_post_message'],
  })

  it('D01: isolates W1 and W2 on WO-DEMO-101 with independent tickets, leases, and catalogs; pausing W1 leaves W2 unaffected', async () => {
    const h = await createV11DemoHarness()
    const w1State: MockInstanceState = {
      woId: 'WO-DEMO-101',
      actorId: 'worker:WO-DEMO-101:W1',
      agentId: 'ag_w1',
      instanceId: 'ins_1',
      templateId: 'tpl_dsh',
      templateRevision: 2,
      bindingRevision: 3,
      runId: 'run_7',
      runRevision: 4,
      leaseId: 'lease_1',
      leaseRevision: 1,
      workerSuffix: 'W1',
      workerRole: 'worker',
      workerToken: 'opsworker_demo_w1_secret',
      status: 'running',
      currentHold: { hold_id: 'hold_A', hold_revision: 4, machine: 'demo_A', machine_label: '模拟机台A', app_id: 'pyccd', permissions: ['READ'] },
      holdRevision: 4,
      pendingRequest: null,
      catalogRevision: 'cat_w1_1',
      catalogItems: [
        orderCatalogRelease('rel_order_w1'),
        { release_id: 'rel_machine_A', name: 'PyCCD A', version: '1.0', source: 'machine', machine_label: '模拟机台A', app_id: 'pyccd', permissions: ['READ'], tools: ['read_diag'] },
      ],
    }
    const w2State: MockInstanceState = {
      woId: 'WO-DEMO-101',
      actorId: 'worker:WO-DEMO-101:W2',
      agentId: 'ag_w2',
      instanceId: 'ins_2',
      templateId: 'tpl_dsh',
      templateRevision: 2,
      bindingRevision: 5,
      runId: 'run_8',
      runRevision: 1,
      leaseId: 'lease_2',
      leaseRevision: 1,
      workerSuffix: 'W2',
      workerRole: 'worker',
      workerToken: 'opsworker_demo_w2_secret',
      status: 'running',
      currentHold: { hold_id: 'hold_B', hold_revision: 2, machine: 'demo_B', machine_label: '模拟机台B', app_id: 'pyccd', permissions: ['READ'] },
      holdRevision: 2,
      pendingRequest: null,
      catalogRevision: 'cat_w2_1',
      catalogItems: [
        orderCatalogRelease('rel_order_w2'),
        { release_id: 'rel_machine_B', name: 'PyCCD B', version: '1.0', source: 'machine', machine_label: '模拟机台B', app_id: 'pyccd', permissions: ['READ'], tools: ['read_diag'] },
      ],
    }

    const w1Payload = h.registerMockInstance(w1State)
    const w2Payload = h.registerMockInstance(w2State)

    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', '双实例隔离演示', '启动 W1', {
      workerSuffix: 'W1',
      workerActorId: 'worker:WO-DEMO-101:W1',
      instanceId: 'ins_1',
      allowMultipleInstances: true,
      preDispatchedLease: w1Payload,
    })
    const d2 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', '双实例隔离演示', '启动 W2', {
      workerSuffix: 'W2',
      workerActorId: 'worker:WO-DEMO-101:W2',
      instanceId: 'ins_2',
      allowMultipleInstances: true,
      preDispatchedLease: w2Payload,
    })

    // Strictly separate tickets, leases, and composite instanceKeys on the same work order
    expect(d1.ticketId).not.toBe(d2.ticketId)
    expect(d1.instanceKey).not.toBe(d2.instanceKey)
    expect(h.leases.listByWo('WO-DEMO-101', 'demo')).toHaveLength(2)
    expect(h.leases.getByTicket(d1.ticketId)!.instanceId).toBe('ins_1')
    expect(h.leases.getByTicket(d2.ticketId)!.instanceId).toBe('ins_2')

    // Deliver separate structured tasks to W1 and W2
    h.tasks.set('WO_TASK_W1', { state: 'queued', trigger_reason: 'direct_mention', woId: 'WO-DEMO-101', runId: 'run_7' })
    h.tasks.set('WO_TASK_W2', { state: 'queued', trigger_reason: 'direct_mention', woId: 'WO-DEMO-101', runId: 'run_8' })
    await h.controller.handleControlEvent({
      seqId: 1, event: 'agent.mentioned', eventId: 'evt_w1_1', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', instanceId: 'ins_1', runId: 'run_7', runRevision: 4,
      commandId: '', action: 'mentioned', taskRef: 'WO_TASK_W1', taskRevision: 1, triggerReason: 'direct_mention', data: { text: '查 A' },
    })
    await h.controller.handleControlEvent({
      seqId: 2, event: 'agent.mentioned', eventId: 'evt_w2_1', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W2', instanceId: 'ins_2', runId: 'run_8', runRevision: 1,
      commandId: '', action: 'mentioned', taskRef: 'WO_TASK_W2', taskRevision: 1, triggerReason: 'direct_mention', data: { text: '查 B' },
    })

    // Pause ONLY W1 (ins_1 / run_7)
    await h.controller.handleControlEvent({
      seqId: 3, event: 'work.paused', eventId: 'evt_pause_w1', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', instanceId: 'ins_1', runId: 'run_7', runRevision: 5,
      commandId: 'cmd_pause_w1', action: 'pause', data: { reason: 'engineer_joined' },
    })

    expect(h.leases.getByTicket(d1.ticketId)!.status).toBe('paused')
    expect(h.leases.getByTicket(d2.ticketId)!.status).toBe('active')
    expect(h.halted).toEqual([{ ticketId: d1.ticketId, reason: 'work.paused' }])
    expect(h.log.acks).toHaveLength(1)
    expect(h.log.acks[0]!.runId).toBe('run_7')

    // W1 tool calls are now blocked, while W2's catalog and machine execution remain 100% unaffected!
    const signal = new AbortController().signal
    const w1Tools = h.makeTools(d1.ticketId)
    const w2Tools = h.makeTools(d2.ticketId)
    await expect(w1Tools.get('ops_hub_catalog')!.execute({ refresh: false }, signal)).rejects.toThrow(/control_halted/)

    const w2Cat = await w2Tools.get('ops_hub_catalog')!.execute({ refresh: false }, signal) as { items: Array<{ release_id: string }> }
    expect(w2Cat.items.map(i => i.release_id)).toContain('rel_machine_B')
    expect(w2Cat.items.map(i => i.release_id)).not.toContain('rel_machine_A')

    const w2Exec = await w2Tools.get('ops_hub_execute')!.execute({
      release_id: 'rel_machine_B',
      tool: 'read_diag',
      arguments: { channel: 'cam2' },
    }, signal) as { status: string; result: { machine: string } }
    expect(w2Exec.status).toBe('ok')
    expect(w2Exec.result.machine).toBe('模拟机台B')
  })

  it('D02: holds demo_A, retains demo_A when demo_B is rejected, switches cleanly to demo_B on approval, rejects stale A refs & READ-only upload', async () => {
    const h = await createV11DemoHarness()
    const w1State: MockInstanceState = {
      woId: 'WO-DEMO-101',
      actorId: 'worker:WO-DEMO-101:W1',
      agentId: 'ag_w1',
      instanceId: 'ins_1',
      templateId: 'tpl_dsh',
      templateRevision: 2,
      bindingRevision: 3,
      runId: 'run_7',
      runRevision: 4,
      leaseId: 'lease_1',
      leaseRevision: 1,
      workerSuffix: 'W1',
      workerRole: 'worker',
      workerToken: 'opsworker_demo_d02_secret',
      status: 'running',
      currentHold: { hold_id: 'hold_A', hold_revision: 4, machine: 'demo_A', machine_label: '模拟同型号机台A', app_id: 'pyccd', permissions: ['READ'] },
      holdRevision: 4,
      pendingRequest: null,
      catalogRevision: 'cat_hold_A',
      catalogItems: [
        orderCatalogRelease('rel_order_7'),
        { release_id: 'rel_machine_A', name: 'PyCCD', version: '2.0', source: 'machine', machine_label: '模拟同型号机台A', app_id: 'pyccd', permissions: ['READ'], tools: ['read_diag', 'upload.files'] },
      ],
    }
    const disp = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', '机台切机测试', '初始任务', {
      workerSuffix: 'W1',
      instanceId: 'ins_1',
      preDispatchedLease: h.registerMockInstance(w1State),
    })
    h.tasks.set('WO_TASK_17', { state: 'queued', trigger_reason: 'direct_mention', woId: 'WO-DEMO-101', runId: 'run_7' })
    await h.controller.handleControlEvent({
      seqId: 10, event: 'agent.mentioned', eventId: 'evt_17', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', instanceId: 'ins_1', runId: 'run_7', runRevision: 4,
      commandId: '', action: 'mentioned', taskRef: 'WO_TASK_17', taskRevision: 1, triggerReason: 'direct_mention', data: { text: '查 demo_A' },
    })

    const signal = new AbortController().signal
    const tools = h.makeTools(disp.ticketId)

    // 1) Inspect A & verify READ-only hold blocks upload even if tool exists in release
    const accessA = await tools.get('f2_machine_get_access')!.execute({}, signal) as { machine: string; revision: number; catalog_version: string }
    expect(accessA.machine).toBe('demo_A')
    expect(accessA.revision).toBe(4)
    await expect(tools.get('ops_hub_execute')!.execute({
      release_id: 'rel_machine_A',
      tool: 'upload.files',
      arguments: { path: '/tmp/a.png' },
    }, signal)).rejects.toThrow(/READ/)

    // 2) Request switch to demo_B -> pending_approval (req_17) -> finish_task(waiting_approval)
    const req1 = await tools.get('ops_request_machine_access')!.execute({
      machine: 'demo_B',
      app_id: 'pyccd',
      access_level: 'read_and_upload',
      reason: '需切换至模拟机台B核对同型号偏移参数',
    }, signal) as { status: string; request_id: string }
    expect(req1.status).toBe('pending_approval')
    expect(req1.request_id).toBe('req_17')
    await tools.get('ops_finish_task')!.execute({
      outcome: 'waiting_approval',
      request_id: 'req_17',
      summary: '等待工程师确认切至 demo_B',
    }, signal)

    // 3) Rejection of demo_B retains demo_A hold intact!
    w1State.pendingRequest = null
    h.tasks.set('WO_TASK_18', { state: 'queued', trigger_reason: 'machine_auth_rejected', woId: 'WO-DEMO-101', runId: 'run_7' })
    await h.controller.handleControlEvent({
      seqId: 11, event: 'agent.mentioned', eventId: 'evt_reject_17', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', instanceId: 'ins_1', runId: 'run_7', runRevision: 4,
      commandId: '', action: 'mentioned', taskRef: 'WO_TASK_18', taskRevision: 1, triggerReason: 'machine_auth_rejected',
      parentTaskRef: 'WO_TASK_17',
      machineAuth: { request_id: 'req_17', decision: 'rejected', hold_id: 'hold_A', hold_revision: 4, note: 'B 正在生产，暂不切机' },
      data: {},
    })
    const stillA = await tools.get('f2_machine_get_access')!.execute({}, signal) as { machine: string; hold_id: string }
    expect(stillA.machine).toBe('demo_A')
    expect(stillA.hold_id).toBe('hold_A')

    // 4) Second request to demo_B -> approved -> ONLY demo_B appears; old demo_A ref (same model & tool name!) is rejected!
    const req2 = await tools.get('ops_request_machine_access')!.execute({
      machine: 'demo_B',
      app_id: 'pyccd',
      access_level: 'read_and_upload',
      reason: '机台B已停线，再次申请切换核查',
    }, signal) as { request_id: string }
    await tools.get('ops_finish_task')!.execute({ outcome: 'waiting_approval', request_id: req2.request_id, summary: '等待批准 B' }, signal)

    w1State.currentHold = { hold_id: 'hold_B', hold_revision: 5, machine: 'demo_B', machine_label: '模拟同型号机台B', app_id: 'pyccd', permissions: ['READ', 'CAPTURE', 'UPLOAD'] }
    w1State.holdRevision = 5
    w1State.pendingRequest = null
    w1State.catalogRevision = 'cat_hold_B'
    w1State.catalogItems = [
      orderCatalogRelease('rel_order_7'),
      { release_id: 'rel_machine_B', name: 'PyCCD', version: '2.0', source: 'machine', machine_label: '模拟同型号机台B', app_id: 'pyccd', permissions: ['READ', 'CAPTURE', 'UPLOAD'], tools: ['read_diag', 'upload.files'] },
    ]
    h.tasks.set('WO_TASK_19', { state: 'queued', trigger_reason: 'machine_auth_approved', woId: 'WO-DEMO-101', runId: 'run_7' })
    await h.controller.handleControlEvent({
      seqId: 12, event: 'agent.mentioned', eventId: 'evt_approve_18', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', instanceId: 'ins_1', runId: 'run_7', runRevision: 4,
      commandId: '', action: 'mentioned', taskRef: 'WO_TASK_19', taskRevision: 1, triggerReason: 'machine_auth_approved',
      parentTaskRef: 'WO_TASK_18',
      machineAuth: { request_id: req2.request_id, decision: 'approved', hold_id: 'hold_B', hold_revision: 5 },
      data: {},
    })

    const catB = await tools.get('ops_hub_catalog')!.execute({ refresh: false }, signal) as { items: Array<{ release_id: string }> }
    expect(catB.items.filter(i => i.release_id.startsWith('rel_machine')).map(i => i.release_id)).toEqual(['rel_machine_B'])

    // Stale Machine A references MUST fail (both via ops_hub_execute AND via f2_machine_call_tool with old revision=4 / old release)
    await expect(tools.get('ops_hub_execute')!.execute({
      release_id: 'rel_machine_A',
      tool: 'read_diag',
      arguments: {},
    }, signal)).rejects.toThrow(/denied|不在当前实例已授权目录/)
    await expect(tools.get('f2_machine_call_tool')!.execute({
      revision: 4,
      catalog_version: 'cat_hold_A',
      app_id: 'pyccd',
      instance_id: 'rel_machine_A',
      tool: 'read_diag',
      args: {},
      request_id: 'stale_a_call',
    }, signal)).rejects.toThrow(/stale_hold/)

    // Valid call on demo_B succeeds (including upload since hold_B grants UPLOAD)
    const okB = await tools.get('ops_hub_execute')!.execute({
      release_id: 'rel_machine_B',
      tool: 'upload.files',
      arguments: { filename: 'b_check.png' },
    }, signal) as { status: string; result: { machine: string } }
    expect(okB.status).toBe('ok')
    expect(okB.result.machine).toBe('模拟同型号机台B')

    // Release clears hold & machine catalog immediately
    await tools.get('ops_release_machine_access')!.execute({ reason: '核查结束释放' }, signal)
    expect(h.leases.getByTicket(disp.ticketId)!.activeHold).toBeNull()
  })

  it('D03: stops inference while waiting_approval (keeps heartbeat), seals early approval before claiming once, and deduplicates duplicate/legacy decisions', async () => {
    const h = await createV11DemoHarness()
    const w1State: MockInstanceState = {
      woId: 'WO-DEMO-101',
      actorId: 'worker:WO-DEMO-101:W1',
      agentId: 'ag_w1',
      instanceId: 'ins_1',
      templateId: 'tpl_dsh',
      templateRevision: 2,
      bindingRevision: 3,
      runId: 'run_7',
      runRevision: 4,
      leaseId: 'lease_1',
      leaseRevision: 1,
      workerSuffix: 'W1',
      workerRole: 'worker',
      workerToken: 'opsworker_demo_d03_secret',
      status: 'running',
      currentHold: null,
      holdRevision: 1,
      pendingRequest: null,
      catalogRevision: 'cat_0',
      catalogItems: [orderCatalogRelease('rel_order_7')],
    }
    const disp = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', '审批去重与早到测试', '初始任务', {
      workerSuffix: 'W1',
      instanceId: 'ins_1',
      preDispatchedLease: h.registerMockInstance(w1State),
    })
    // P0-02: standby v1.1 dispatch creates workspace/ticket with 0 model starts until WO_TASK_17 is claimed!
    expect(h.started).toHaveLength(0)
    h.tasks.set('WO_TASK_17', { state: 'queued', trigger_reason: 'direct_mention', woId: 'WO-DEMO-101', runId: 'run_7' })
    await h.controller.handleControlEvent({
      seqId: 20, event: 'agent.mentioned', eventId: 'evt_20', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', instanceId: 'ins_1', runId: 'run_7', runRevision: 4,
      commandId: '', action: 'mentioned', taskRef: 'WO_TASK_17', taskRevision: 1, triggerReason: 'direct_mention', data: { text: '申请 A' },
    })
    expect(h.started).toHaveLength(1)
    const activeTicket = h.store.tickets.get(disp.ticketId)!
    h.engine.assignmentStarted(disp.ticketId, activeTicket.assignments[0]!.id)

    const signal = new AbortController().signal
    const tools = h.makeTools(disp.ticketId)
    const reqRes = await tools.get('ops_request_machine_access')!.execute({
      machine: 'demo_A',
      reason: '核对本单采图状态',
      access_level: 'read_only',
    }, signal) as { request_id: string }

    // Case A: Early decision arrives BEFORE `finish_task` sealed WO_TASK_17!
    w1State.currentHold = { hold_id: 'hold_A', hold_revision: 2, machine: 'demo_A', machine_label: '模拟机台A', app_id: 'pyccd', permissions: ['READ'] }
    w1State.holdRevision = 2
    w1State.catalogRevision = 'cat_A_2'
    w1State.catalogItems = [
      orderCatalogRelease('rel_order_7'),
      { release_id: 'rel_machine_A', name: 'PyCCD A', version: '1.0', source: 'machine', machine_label: '模拟机台A', app_id: 'pyccd', permissions: ['READ'], tools: ['read_diag'] },
    ]
    h.tasks.set('WO_TASK_18', { state: 'queued', trigger_reason: 'machine_auth_approved', woId: 'WO-DEMO-101', runId: 'run_7' })
    const deliveredBefore = h.delivered.length

    await h.controller.handleControlEvent({
      seqId: 21, event: 'agent.mentioned', eventId: 'evt_early_approve', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', instanceId: 'ins_1', runId: 'run_7', runRevision: 4,
      commandId: '', action: 'mentioned', taskRef: 'WO_TASK_18', taskRevision: 1, triggerReason: 'machine_auth_approved',
      parentTaskRef: 'WO_TASK_17',
      machineAuth: { request_id: reqRes.request_id, decision: 'approved', hold_id: 'hold_A', hold_revision: 2 },
      data: {},
    })

    // Old task WO_TASK_17 was sealed FIRST, then WO_TASK_18 was claimed & delivered ONCE!
    expect(h.log.finishHits.some(f => f.task_ref === 'WO_TASK_17' && f.outcome === 'waiting_approval')).toBe(true)
    expect(h.delivered.length - deliveredBefore).toBe(1)

    // Case B: Duplicate structured delivery + legacy approval card message + polling message MUST NOT re-trigger!
    await h.controller.handleControlEvent({
      seqId: 22, event: 'agent.mentioned', eventId: 'evt_early_approve', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', instanceId: 'ins_1', runId: 'run_7', runRevision: 4,
      commandId: '', action: 'mentioned', taskRef: 'WO_TASK_18', taskRevision: 1, triggerReason: 'machine_auth_approved',
      parentTaskRef: 'WO_TASK_17',
      machineAuth: { request_id: reqRes.request_id, decision: 'approved', hold_id: 'hold_A', hold_revision: 2 },
      data: {},
    })
    await h.controller.handleControlEvent({
      seqId: 23, event: 'agent.mentioned', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', instanceId: 'ins_1', runId: 'run_7',
      commandId: '', action: 'mentioned',
      data: { card_type: 'machine_auth_card', text: '已批准 demo_A，立刻执行', sender_id: 'human:eng', sender_type: 'human', seq: 99 },
    })
    h.orders.set('WO-DEMO-101', {
      folder_key: 'WO-DEMO-101',
      issue_title: '审批去重',
      messages: [
        { seq: 99, card_type: 'machine_auth_card', sender_actor_id: 'human:eng', sender_type: 'human', text: '审批卡：批准 @W1', mentions: [{ kind: 'worker', id: 'worker:WO-DEMO-101:W1' }] },
      ],
    })
    await h.controller.syncOnce()
    expect(h.delivered.length - deliveredBefore).toBe(1)

    // Case C: Normal waiting_approval ends model turn without closing run, keeping control heartbeat alive
    const req2 = await tools.get('ops_request_machine_access')!.execute({
      machine: 'demo_B',
      reason: '需要查看 B 参数',
      access_level: 'read_only',
    }, signal) as { request_id: string }
    await tools.get('ops_finish_task')!.execute({
      outcome: 'waiting_approval',
      request_id: req2.request_id,
      summary: '等待工程师审批 demo_B',
    }, signal)
    h.activeTurns.delete(disp.ticketId)
    await h.controller.sendActiveHeartbeats()
    expect(h.log.heartbeats.at(-1)!.body).toMatchObject({
      activity_state: 'waiting_reply',
      waiting_for: '机台授权审批',
    })
    expect(h.leases.getByTicket(disp.ticketId)!.status).toBe('active')

    // Case D: Approval arriving while Worker is PAUSED MUST NOT resume or wake the paused Worker!
    await h.controller.handleControlEvent({
      seqId: 24, event: 'work.paused', eventId: 'evt_pause_d03', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', instanceId: 'ins_1', runId: 'run_7', runRevision: 5,
      commandId: 'cmd_pause_d03', action: 'pause', data: {},
    })
    const beforePausedApproval = h.delivered.length
    h.tasks.set('WO_TASK_PAUSED_APP', { state: 'queued', trigger_reason: 'machine_auth_approved', woId: 'WO-DEMO-101', runId: 'run_7' })
    await h.controller.handleControlEvent({
      seqId: 25, event: 'agent.mentioned', eventId: 'evt_paused_app', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', instanceId: 'ins_1', runId: 'run_7', runRevision: 5,
      commandId: '', action: 'mentioned', taskRef: 'WO_TASK_PAUSED_APP', taskRevision: 1, triggerReason: 'machine_auth_approved',
      machineAuth: { request_id: req2.request_id, decision: 'approved', hold_id: 'hold_B', hold_revision: 3 },
      data: {},
    })
    expect(h.delivered.length).toBe(beforePausedApproval)
    expect(h.leases.getByTicket(disp.ticketId)!.status).toBe('paused')
  })

  it('D04: loads template market extensions on new dispatch, blocks removed extensions, isolates temp extensions across orders, blocks reserved names/forms & pending_binding', async () => {
    const h = await createV11DemoHarness()

    // 1) Missing Center binding (`pending_binding`) NEVER synthesizes instance_id!
    const pendingRes = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-PENDING', '缺绑定测试', '测试', {
      preDispatchedLease: {
        ok: true,
        env_scope: 'demo',
        work_order_id: 'WO-DEMO-PENDING',
        actor_id: 'worker:WO-DEMO-PENDING:W1',
        template_id: 'tpl_dsh',
        binding_status: 'pending_binding',
        run_id: 'run_pend',
        lease_id: 'lease_pend',
        worker_suffix: 'W1',
        worker_role: 'worker',
        worker_token_once: 'opsworker_pending_tok',
      },
    })
    expect(pendingRes.bindingStatus).toBe('pending_binding')
    expect(pendingRes.instanceId).toBe('')
    expect(pendingRes.created).toBe(false)
    expect(h.leases.listPendingBindings('demo')).toHaveLength(1)

    // 2) New dispatch on WO-DEMO-101 with template extension + temporary instance extension + malicious reserved-name/forms entries
    const state101: MockInstanceState = {
      woId: 'WO-DEMO-101',
      actorId: 'worker:WO-DEMO-101:W1',
      agentId: 'ag_w1',
      instanceId: 'ins_tpl_2',
      templateId: 'tpl_dsh',
      templateRevision: 3,
      bindingRevision: 1,
      runId: 'run_101',
      runRevision: 1,
      leaseId: 'lease_101',
      leaseRevision: 1,
      workerSuffix: 'W1',
      workerRole: 'worker',
      workerToken: 'opsworker_demo_101_tok',
      status: 'running',
      currentHold: null,
      holdRevision: 1,
      pendingRequest: null,
      catalogRevision: 'cat_101_v3',
      catalogItems: [
        orderCatalogRelease('rel_order_101'),
        { release_id: 'mcp_demo_log', name: 'Log Analyzer', version: '1.2', source: 'market', tools: ['explain_log', 'ops_post_message'] },
        { release_id: 'mcp_temp_101', name: 'One-Off Helper', version: '0.1', source: 'market', tools: ['temp_inspect'] },
        { release_id: 'rel_personal_forms', name: 'Personal Forms', version: '1.0', source: 'forms', tools: ['list_mine', 'preview_change'] },
      ],
    }
    const d101 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', '模板扩展测试', '启动', {
      instanceId: 'ins_tpl_2',
      preDispatchedLease: h.registerMockInstance(state101),
    })
    h.tasks.set('WO_TASK_101', { state: 'queued', trigger_reason: 'worker_dispatch', woId: 'WO-DEMO-101', runId: 'run_101' })
    await h.controller.handleControlEvent({
      seqId: 30, event: 'agent.mentioned', eventId: 'evt_101', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', instanceId: 'ins_tpl_2', runId: 'run_101', runRevision: 1,
      commandId: '', action: 'mentioned', taskRef: 'WO_TASK_101', taskRevision: 1, triggerReason: 'worker_dispatch', data: {},
    })

    const signal = new AbortController().signal
    const tools101 = h.makeTools(d101.ticketId)
    const cat101 = await tools101.get('ops_hub_catalog')!.execute({ refresh: false }, signal) as { items: Array<{ release_id: string; source: string; tools: string[] }> }

    // `forms` stripped completely; market cannot shadow reserved `ops_post_message`; legitimate `explain_log` & `temp_inspect` available!
    expect(cat101.items.some(i => i.source === 'forms')).toBe(false)
    const logRel = cat101.items.find(i => i.release_id === 'mcp_demo_log')!
    expect(logRel.tools).toEqual(['explain_log'])

    const logExec = await tools101.get('ops_hub_execute')!.execute({
      release_id: 'mcp_demo_log',
      tool: 'explain_log',
      arguments: { error_code: 'E_VAC_41' },
    }, signal) as { status: string; result: { echoed_args: Record<string, unknown> } }
    expect(logExec.status).toBe('ok')
    expect(logExec.result.echoed_args).toEqual({ error_code: 'E_VAC_41' })

    // 3) Admin removes `mcp_demo_log` -> in-flight uncommitted call is immediately blocked & catalog invalidated!
    h.setDenyMarketRelease('mcp_demo_log')
    await expect(tools101.get('ops_hub_execute')!.execute({
      release_id: 'mcp_demo_log',
      tool: 'explain_log',
      arguments: { error_code: 'E_VAC_42' },
    }, signal)).rejects.toThrow(/denied|移除|撤销/)
    expect(h.workerMcp.getCachedCatalog(d101.instanceKey)).toBeUndefined()
    h.setDenyMarketRelease(null)

    // 4) Next order WO-DEMO-102 does NOT inherit WO-DEMO-101's instance-scoped temporary extension (`mcp_temp_101`)!
    const state102: MockInstanceState = {
      woId: 'WO-DEMO-102',
      actorId: 'worker:WO-DEMO-102:W1',
      agentId: 'ag_w102',
      instanceId: 'ins_102',
      templateId: 'tpl_dsh',
      templateRevision: 3,
      bindingRevision: 1,
      runId: 'run_102',
      runRevision: 1,
      leaseId: 'lease_102',
      leaseRevision: 1,
      workerSuffix: 'W1',
      workerRole: 'worker',
      workerToken: 'opsworker_demo_102_tok',
      status: 'running',
      currentHold: null,
      holdRevision: 1,
      pendingRequest: null,
      catalogRevision: 'cat_102_v3',
      catalogItems: [
        orderCatalogRelease('rel_order_102'),
        { release_id: 'mcp_demo_log', name: 'Log Analyzer', version: '1.2', source: 'market', tools: ['explain_log'] },
      ],
    }
    const d102 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-102', '下一工单隔离测试', '启动', {
      instanceId: 'ins_102',
      preDispatchedLease: h.registerMockInstance(state102),
    })
    h.tasks.set('WO_TASK_102', { state: 'queued', trigger_reason: 'worker_dispatch', woId: 'WO-DEMO-102', runId: 'run_102' })
    await h.controller.handleControlEvent({
      seqId: 31, event: 'agent.mentioned', eventId: 'evt_102', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-102', actorId: 'worker:WO-DEMO-102:W1', instanceId: 'ins_102', runId: 'run_102', runRevision: 1,
      commandId: '', action: 'mentioned', taskRef: 'WO_TASK_102', taskRevision: 1, triggerReason: 'worker_dispatch', data: {},
    })
    const tools102 = h.makeTools(d102.ticketId)
    const cat102 = await tools102.get('ops_hub_catalog')!.execute({ refresh: false }, signal) as { items: Array<{ release_id: string }> }
    expect(cat102.items.map(i => i.release_id)).not.toContain('mcp_temp_101')
  })

  it('D05: syncs stopped state BEFORE cursor replay after disconnect, prevents resurrection & hold/op inheritance on restart, queries lookup_operation on unknown result without retry or legacy fallback', async () => {
    const h = await createV11DemoHarness()
    const ins1State: MockInstanceState = {
      woId: 'WO-DEMO-101',
      actorId: 'worker:WO-DEMO-101:W1',
      agentId: 'ag_w1',
      instanceId: 'ins_1',
      templateId: 'tpl_dsh',
      templateRevision: 2,
      bindingRevision: 3,
      runId: 'run_7',
      runRevision: 4,
      leaseId: 'lease_1',
      leaseRevision: 1,
      workerSuffix: 'W1',
      workerRole: 'worker',
      workerToken: 'opsworker_demo_ins1_tok',
      status: 'running',
      currentHold: { hold_id: 'hold_A', hold_revision: 4, machine: 'demo_A', machine_label: '模拟机台A', app_id: 'pyccd', permissions: ['READ', 'CAPTURE', 'UPLOAD'] },
      holdRevision: 4,
      pendingRequest: null,
      catalogRevision: 'cat_ins1',
      catalogItems: [
        orderCatalogRelease('rel_order_7'),
        { release_id: 'rel_machine_A', name: 'PyCCD A', version: '1.0', source: 'machine', machine_label: '模拟机台A', app_id: 'pyccd', permissions: ['READ', 'CAPTURE', 'UPLOAD'], tools: ['upload.files'] },
      ],
    }
    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', '断线与未知回执测试', '启动', {
      instanceId: 'ins_1',
      preDispatchedLease: h.registerMockInstance(ins1State),
    })
    h.tasks.set('WO_TASK_17', { state: 'queued', trigger_reason: 'direct_mention', woId: 'WO-DEMO-101', runId: 'run_7' })
    await h.controller.handleControlEvent({
      seqId: 40, event: 'agent.mentioned', eventId: 'evt_40', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', instanceId: 'ins_1', runId: 'run_7', runRevision: 4,
      commandId: '', action: 'mentioned', taskRef: 'WO_TASK_17', taskRevision: 1, triggerReason: 'direct_mention', data: {},
    })

    const signal = new AbortController().signal
    const tools1 = h.makeTools(d1.ticketId)

    // 1) Unknown result on write (`503 unknown`): MUST NOT auto-retry write or fall back to legacy F2; lookup_operation returns real receipt!
    h.setUnknownNextTool('upload.files')
    let capturedOpId = ''
    try {
      await tools1.get('ops_hub_execute')!.execute({
        release_id: 'rel_machine_A',
        tool: 'upload.files',
        arguments: { filename: 'diag_01.png' },
      }, signal)
      expect.unreachable('expected 503 unknown error')
    } catch (error) {
      const m = /op_\d+/.exec(String(error))
      expect(m).not.toBeNull()
      capturedOpId = m![0]
    }
    expect(h.log.executeHitsByTool.get('upload.files')).toBe(1)
    expect(h.log.legacyF2Hits).toBe(0)
    expect(h.workerMcp.getOperations(d1.instanceKey)[capturedOpId]!.status).toBe('unknown')

    const receipt = await tools1.get('ops_lookup_operation')!.execute({ operation_id: capturedOpId }, signal) as { status: string; receipt_id: string }
    expect(receipt.status).toBe('succeeded')
    expect(receipt.receipt_id).toBe(`rcpt_${capturedOpId}`)
    expect(h.log.executeHitsByTool.get('upload.files')).toBe(1)
    expect(h.log.lookupHits).toEqual([capturedOpId])

    // 2) Network drops while remote run_7 is stopped -> reconnect reconciles stopped state FIRST!
    ins1State.status = 'stopped'
    const recon = await h.controller.reconcileAfterReconnect()
    expect(recon.terminated).toBe(1)
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.status).toBe('stopped')
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.workerToken).toBe('')
    expect(h.workerMcp.getCachedCatalog(d1.instanceKey)).toBeUndefined()
    expect(liveTicket(h.store.tickets.get(d1.ticketId)!)).toBe(false)

    // Replayed stale event / old @ on dead ins_1 MUST NOT resurrect it!
    const deliveredBefore = h.delivered.length
    h.tasks.set('WO_TASK_STALE', { state: 'queued', trigger_reason: 'direct_mention', woId: 'WO-DEMO-101', runId: 'run_7' })
    await h.controller.handleControlEvent({
      seqId: 41, event: 'agent.mentioned', eventId: 'evt_stale_41', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', instanceId: 'ins_1', runId: 'run_7', runRevision: 4,
      commandId: '', action: 'mentioned', taskRef: 'WO_TASK_STALE', taskRevision: 1, triggerReason: 'direct_mention', data: {},
    })
    expect(h.delivered.length).toBe(deliveredBefore)

    // 3) Restarted new instance (`ins_2` / `run_9`) does NOT inherit old credentials, operation_ids, or demo_A hold!
    const ins2State: MockInstanceState = {
      woId: 'WO-DEMO-101',
      actorId: 'worker:WO-DEMO-101:W1',
      agentId: 'ag_w1',
      instanceId: 'ins_2',
      templateId: 'tpl_dsh',
      templateRevision: 2,
      bindingRevision: 4,
      runId: 'run_9',
      runRevision: 1,
      leaseId: 'lease_9',
      leaseRevision: 1,
      workerSuffix: 'W1',
      workerRole: 'worker',
      workerToken: 'opsworker_demo_ins2_fresh_tok',
      status: 'running',
      currentHold: null,
      holdRevision: 5,
      pendingRequest: null,
      catalogRevision: 'cat_ins2_clean',
      catalogItems: [orderCatalogRelease('rel_order_9')],
    }
    h.setDispatchHandler(() => h.registerMockInstance(ins2State))
    await h.controller.handleControlEvent({
      seqId: 42, event: 'agent.worker_restart_requested', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', runId: 'run_9',
      commandId: '', action: 'restart', data: { worker_suffix: 'W1', prev_run_id: 'run_7', round_no: 2, restarted_by: 'human:eng01' },
    })

    // Old ins_1 ticket stays stopped & immutable for read-only trace; new ins_2 gets a fresh standby ticket & clean state!
    expect(liveTicket(h.store.tickets.get(d1.ticketId)!)).toBe(false)
    const renewed = h.leases.findInstance({ envScope: 'demo', woId: 'WO-DEMO-101', instanceId: 'ins_2' })!
    expect(renewed).toBeDefined()
    expect(renewed.instanceId).toBe('ins_2')
    expect(renewed.runId).toBe('run_9')
    expect(renewed.workerToken).toBe('opsworker_demo_ins2_fresh_tok')
    expect(renewed.activeHold).toBeNull()
    expect(Object.keys(h.workerMcp.getOperations(leaseKeyOf(renewed)))).toHaveLength(0)
    expect(liveTicket(h.store.tickets.get(renewed.ticketId)!)).toBe(true)
  })

  it('D06: archive Worker (kb_summary) has ZERO machine/extension/form tools, preserves original work-order files, and legacy cache migration refuses ambiguous conflicts', async () => {
    const h = await createV11DemoHarness()
    const kbState: MockInstanceState = {
      woId: 'WO-DEMO-101',
      actorId: 'worker:WO-DEMO-101:KB1',
      agentId: 'ag_kb1',
      instanceId: 'ins_kb_1',
      templateId: 'tpl_kb_summary',
      templateRevision: 1,
      bindingRevision: 1,
      runId: '',
      runRevision: 1,
      leaseId: 'lease_kb_1',
      leaseRevision: 1,
      workerSuffix: 'KB1',
      workerRole: 'kb_summary',
      workerToken: 'opsworker_demo_kb1_tok',
      status: 'running',
      currentHold: null,
      holdRevision: 1,
      pendingRequest: null,
      catalogRevision: 'cat_kb',
      catalogItems: [
        orderCatalogRelease('rel_order_kb'),
        { release_id: 'rel_machine_A', name: 'PyCCD A', version: '1.0', source: 'machine', tools: ['read_diag'] },
        { release_id: 'mcp_demo_log', name: 'Market Ext', version: '1.0', source: 'market', tools: ['explain_log'] },
        { release_id: 'rel_forms', name: 'Forms', version: '1.0', source: 'forms', tools: ['list_mine'] },
      ],
    }
    h.setDispatchHandler(() => h.registerMockInstance(kbState))
    h.orders.set('WO-DEMO-101', { folder_key: 'WO-DEMO-101__DEMO__归档演练', issue_title: '归档演练', messages: [] })

    await h.controller.handleArchiveSummaryEvent({
      work_order_id: 'WO-DEMO-101',
      job_id: 'arc-demo-101',
      env_scope: 'demo',
      folder_key: 'WO-DEMO-101__DEMO__归档演练',
      issue_title: '归档演练',
    })

    const kbLease = h.leases.listByWo('WO-DEMO-101', 'demo').find(l => l.workerRole === 'kb_summary')!
    expect(kbLease).toBeDefined()
    const kbTicket = h.store.tickets.get(kbLease.ticketId)!
    expect(kbTicket.execution?.name).toBe('WO-DEMO-101__DEMO__归档演练')

    // Prepare workspace file owned by WO-DEMO-101
    mkdirSync(kbTicket.execution!.directory, { recursive: true })
    writeFileSync(join(kbTicket.execution!.directory, 'evidence.txt'), 'original WO-DEMO-101 file')

    // Verify tool registration on kb_summary Worker has ZERO machine, market, machine-auth, or form tools!
    const kbTools = opsWorkerTools({
      leases: h.leases,
      workerMcp: h.workerMcp,
      archiver: h.archiver,
      stateDir: h.dir,
      cleanupWorkspaceOnClose: () => false,
    }, kbTicket)
    const names = kbTools.map(t => t.name)
    expect(names).toEqual([
      'ops_get_work_order',
      'ops_download_file',
      'ops_get_run_state',
      'ops_archive_context',
      'ops_submit_knowledge_summary',
    ])
    expect(names.some(n => n.startsWith('f2_machine_') || n.startsWith('ops_hub_') || n.includes('machine_access') || n.includes('form'))).toBe(false)

    // Catalog filter also strips machine, market, and forms from kb_summary
    const filteredKbCat = h.workerMcp.filterCatalogItems(kbLease, kbState.catalogItems)
    expect(filteredKbCat.every(r => r.source === 'order')).toBe(true)

    // executorTools also omits thread-mutation tools in kb_summary
    const execTools = executorTools({
      engine: h.engine,
      store: h.store,
      sessions: { relay: () => {}, notify: () => {} },
      resources: {} as never,
      opsWorker: { leases: h.leases, workerMcp: h.workerMcp, archiver: h.archiver, stateDir: h.dir, cleanupWorkspaceOnClose: () => false },
      sendReplies: async () => {},
    }, kbTicket)
    expect(execTools.some(t => t.name === 'orchestrator_thread_follow')).toBe(false)

    // Submit closure knowledge summary -> attributed to WO-DEMO-101
    const submitTool = kbTools.find(t => t.name === 'ops_submit_knowledge_summary')!
    await submitTool.execute({ title: 'WO-DEMO-101 结案复盘', markdown_content: '# 根因与闭环\n演示工单结案总结。' }, new AbortController().signal)
    expect(h.log.kbSubmits).toHaveLength(1)
    expect(h.log.kbSubmits[0]!.woId).toBe('WO-DEMO-101')

    // Legacy cache migration: unique record migrates cleanly; conflicting / incomplete record is flagged without guessing "latest by woId"
    h.store.set(KV.ops.leaseByWo('WO-LEGACY-OK'), {
      envScope: 'demo',
      woId: 'WO-LEGACY-OK',
      ticketId: 'ticket-legacy-ok',
      leaseId: 'wl-legacy-1',
      workerActorId: 'worker:WO-LEGACY-OK:W1',
      workerSuffix: 'W1',
      workerDisplayName: 'DSH SuperAgent #W1',
      runId: 'run-legacy-1',
      workerToken: 'opsworker_legacy_ok',
      workerRole: 'worker',
      divisionVersion: 1,
      status: 'stopped',
      expiresAt: new Date().toISOString(),
      updatedAt: new Date().toISOString(),
    })
    h.store.set(KV.ops.leaseByWo('WO-LEGACY-AMBIGUOUS'), {
      envScope: 'demo',
      woId: 'WO-LEGACY-AMBIGUOUS',
      ticketId: 'ticket-legacy-ambig',
      leaseId: '',
      workerActorId: '',
      workerSuffix: 'W1',
      workerDisplayName: '',
      runId: '',
      workerToken: '',
      workerRole: 'worker',
      divisionVersion: 1,
      status: 'stopped',
      expiresAt: new Date().toISOString(),
      updatedAt: new Date().toISOString(),
    })

    const mig = h.leases.migrateLegacyCache('demo')
    expect(mig.migrated.some(k => k.includes('WO-LEGACY-OK'))).toBe(true)
    expect(h.leases.getByTicket('ticket-legacy-ok')?.runId).toBe('run-legacy-1')
    expect(mig.conflicts.some(c => c.woId === 'WO-LEGACY-AMBIGUOUS' && c.preservedTicketId === 'ticket-legacy-ambig')).toBe(true)
    expect(h.leases.getMigrationConflicts().some(c => c.woId === 'WO-LEGACY-AMBIGUOUS')).toBe(true)
  })

  it('P0-02 (02-A): zero model starts without Center task, order-independent early SSE task recovery for W1/W2, renew adds 0 tasks, polled/SSE text without task_ref never wakes v1.1', async () => {
    const h = await createV11DemoHarness()
    const w1State: MockInstanceState = {
      woId: 'WO-DEMO-101',
      actorId: 'worker:WO-DEMO-101:W1',
      agentId: 'ag_w1',
      instanceId: 'ins_1',
      templateId: 'tpl_dsh',
      templateRevision: 2,
      bindingRevision: 1,
      runId: 'run_7',
      runRevision: 1,
      leaseId: 'lease_1',
      leaseRevision: 1,
      workerSuffix: 'W1',
      workerRole: 'worker',
      workerToken: 'opsworker_p002_w1',
      status: 'running',
      currentHold: null,
      holdRevision: 1,
      pendingRequest: null,
      catalogRevision: 'cat_p002_1',
      catalogItems: [orderCatalogRelease('rel_order_p002')],
    }
    const w2State: MockInstanceState = {
      woId: 'WO-DEMO-101',
      actorId: 'worker:WO-DEMO-101:W2',
      agentId: 'ag_w2',
      instanceId: 'ins_2',
      templateId: 'tpl_dsh',
      templateRevision: 2,
      bindingRevision: 1,
      runId: 'run_8',
      runRevision: 1,
      leaseId: 'lease_2',
      leaseRevision: 1,
      workerSuffix: 'W2',
      workerRole: 'worker',
      workerToken: 'opsworker_p002_w2',
      status: 'running',
      currentHold: null,
      holdRevision: 1,
      pendingRequest: null,
      catalogRevision: 'cat_p002_2',
      catalogItems: [orderCatalogRelease('rel_order_p002_2')],
    }
    const w1Payload = h.registerMockInstance(w1State)
    const w2Payload = h.registerMockInstance(w2State)

    // Order A (W1): workspace/Ticket created FIRST -> 0 model starts! Workspace directory exists on disk immediately!
    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', 'P0-02 联合验证', '初始上下文', {
      workerSuffix: 'W1',
      workerActorId: 'worker:WO-DEMO-101:W1',
      instanceId: 'ins_1',
      allowMultipleInstances: true,
      preDispatchedLease: w1Payload,
    })
    expect(h.started).toHaveLength(0)
    expect(h.delivered).toHaveLength(0)
    expect(existsSync(h.store.tickets.get(d1.ticketId)!.execution!.directory)).toBe(true)

    // Polled human @W1 message WITHOUT Center task_ref AND SSE text WITHOUT task_ref MUST NOT start model!
    h.orders.set('WO-DEMO-101', {
      folder_key: 'WO-DEMO-101',
      issue_title: 'P0-02 联合验证',
      messages: [
        { seq: 5, sender_actor_id: 'human:eng', sender_type: 'human', sender_name: '工程师', text: '@W1 先看一下', mentions: [{ kind: 'worker', id: 'worker:WO-DEMO-101:W1' }] },
      ],
    })
    await h.controller.syncOnce()
    await h.controller.handleControlEvent({
      seqId: 50, event: 'agent.mentioned', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', instanceId: 'ins_1', runId: 'run_7',
      commandId: '', action: 'mentioned', data: { seq: 6, sender_id: 'human:eng', sender_type: 'human', text: '@W1 纯文本无task_ref' },
    })
    expect(h.started).toHaveLength(0)
    expect(h.delivered).toHaveLength(0)

    // Now SSE `worker_dispatch` WITH Center task_ref arrives for W1 -> starts model STRICTLY ONCE!
    h.tasks.set('WO_TASK_02A_W1', { state: 'queued', trigger_reason: 'worker_dispatch', woId: 'WO-DEMO-101', runId: 'run_7' })
    await h.controller.handleControlEvent({
      seqId: 51, event: 'agent.mentioned', eventId: 'evt_02a_w1', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', targetWorkerId: 'worker:WO-DEMO-101:W1',
      instanceId: 'ins_1', runId: 'run_7', bindingRevision: 1, runRevision: 1,
      commandId: '', action: 'mentioned', taskRef: 'WO_TASK_02A_W1', taskRevision: 1, triggerReason: 'worker_dispatch', data: {},
    })
    expect(h.started).toEqual([d1.ticketId])

    // Order B (W2): SSE `worker_dispatch` arrives BEFORE W2's Ticket/workspace exists -> durably buffered & recovered!
    h.tasks.set('WO_TASK_02A_W2', { state: 'queued', trigger_reason: 'worker_dispatch', woId: 'WO-DEMO-101', runId: 'run_8' })
    await h.controller.handleControlEvent({
      seqId: 52, event: 'agent.mentioned', eventId: 'evt_02a_w2', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W2', targetWorkerId: 'worker:WO-DEMO-101:W2',
      instanceId: 'ins_2', runId: 'run_8', bindingRevision: 1, runRevision: 1,
      commandId: '', action: 'mentioned', taskRef: 'WO_TASK_02A_W2', taskRevision: 1, triggerReason: 'worker_dispatch', data: {},
    })
    expect(h.store.get(KV.ops.earlyTasksByWo('demo|WO-DEMO-101'))).toHaveLength(1)
    expect(h.started).toEqual([d1.ticketId])

    // Now W2 finishes dispatch/workspace creation -> drains buffered early task & starts W2 ONCE!
    const d2 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', 'P0-02 联合验证', '初始上下文', {
      workerSuffix: 'W2',
      workerActorId: 'worker:WO-DEMO-101:W2',
      instanceId: 'ins_2',
      allowMultipleInstances: true,
      preDispatchedLease: w2Payload,
    })
    expect(h.started).toEqual([d1.ticketId, d2.ticketId])
    expect(h.store.get(KV.ops.earlyTasksByWo('demo|WO-DEMO-101'))).toBeUndefined()

    // Re-binding / lease renewal for W1 MUST NOT spawn a second initial task or second model start!
    await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', 'P0-02 联合验证', '重复续租', {
      workerSuffix: 'W1',
      workerActorId: 'worker:WO-DEMO-101:W1',
      instanceId: 'ins_1',
      allowMultipleInstances: true,
    })
    expect(h.started).toHaveLength(2)
    expect(h.delivered).toHaveLength(0)
  })

  it('P0-03 (03-A, 03-B, 03-C): monotonic machine.hold_changed never clears newer hold; pause/resume single deferred continuation + 2nd resume no wake; work.ended with & without hold isolates W2', async () => {
    const h = await createV11DemoHarness()
    const w1State: MockInstanceState = {
      woId: 'WO-DEMO-101',
      actorId: 'worker_demo_1',
      agentId: 'agent_demo_1',
      instanceId: 'ins_1',
      templateId: 'tpl_dsh',
      templateRevision: 2,
      bindingRevision: 3,
      runId: 'run_7',
      runRevision: 6,
      leaseId: 'lease_1',
      leaseRevision: 1,
      workerSuffix: 'W1',
      workerRole: 'worker',
      workerToken: 'opsworker_p003_w1',
      status: 'running',
      currentHold: { hold_id: 'hold_A', hold_revision: 5, machine: 'demo_A', machine_label: '模拟机台A', app_id: 'pyccd', permissions: ['READ'] },
      holdRevision: 5,
      pendingRequest: null,
      catalogRevision: 'cat_A_5',
      catalogItems: [
        orderCatalogRelease('rel_order_w1'),
        { release_id: 'rel_machine_A', name: 'PyCCD A', version: '1.0', source: 'machine', machine_label: '模拟机台A', app_id: 'pyccd', permissions: ['READ'], tools: ['app.status'] },
      ],
    }
    const w2State: MockInstanceState = {
      woId: 'WO-DEMO-101',
      actorId: 'worker_demo_2',
      agentId: 'agent_demo_2',
      instanceId: 'ins_2',
      templateId: 'tpl_dsh',
      templateRevision: 2,
      bindingRevision: 3,
      runId: 'run_8',
      runRevision: 2,
      leaseId: 'lease_2',
      leaseRevision: 1,
      workerSuffix: 'W2',
      workerRole: 'worker',
      workerToken: 'opsworker_p003_w2',
      status: 'running',
      currentHold: null,
      holdRevision: 1,
      pendingRequest: null,
      catalogRevision: 'cat_w2_no_hold',
      catalogItems: [orderCatalogRelease('rel_order_w2')],
    }
    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', 'P0-03 控制收敛', 'W1', {
      workerSuffix: 'W1', workerActorId: 'worker_demo_1', instanceId: 'ins_1', allowMultipleInstances: true, preDispatchedLease: h.registerMockInstance(w1State),
    })
    const d2 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', 'P0-03 控制收敛', 'W2', {
      workerSuffix: 'W2', workerActorId: 'worker_demo_2', instanceId: 'ins_2', allowMultipleInstances: true, preDispatchedLease: h.registerMockInstance(w2State),
    })
    h.tasks.set('WO_TASK_P03_1', { state: 'queued', trigger_reason: 'worker_dispatch', woId: 'WO-DEMO-101', runId: 'run_7' })
    await h.controller.handleControlEvent({
      seqId: 60, event: 'agent.mentioned', eventId: 'evt_p03_1', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker_demo_1', instanceId: 'ins_1', runId: 'run_7', bindingRevision: 3, runRevision: 6,
      commandId: '', action: 'mentioned', taskRef: 'WO_TASK_P03_1', taskRevision: 1, triggerReason: 'worker_dispatch', data: {},
    })
    h.engine.assignmentStarted(d1.ticketId, h.store.tickets.get(d1.ticketId)!.assignments[0]!.id)

    // 03-A part 1: Stale `machine.hold_changed` (hold_revision=4 < current 5) MUST NOT clear hold_A or wipe its catalog!
    expect(h.workerMcp.getCachedCatalog(d1.instanceKey)?.revision).toBe('cat_A_5')
    await h.controller.handleControlEvent({
      seqId: 61, event: 'machine.hold_changed', eventId: 'evt_stale_rel', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker_demo_1', agentId: 'agent_demo_1', instanceId: 'ins_1',
      bindingRevision: 3, runId: 'run_7', runRevision: 6, holdId: null, holdRevision: 4,
      commandId: '', action: 'hold_changed', data: { hold: null, reason: '迟到旧释放' },
    })
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.activeHold?.holdId).toBe('hold_A')
    expect(h.workerMcp.getCachedCatalog(d1.instanceKey)?.revision).toBe('cat_A_5')

    // 03-A part 2: Valid `machine.hold_changed` (hold_revision=8 >= 5) clears W1 hold & catalog while keeping W1 active and W2 untouched!
    await h.controller.handleControlEvent({
      seqId: 62, event: 'machine.hold_changed', eventId: 'evt_demo_release_1', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker_demo_1', agentId: 'agent_demo_1', instanceId: 'ins_1',
      bindingRevision: 3, runId: 'run_7', runRevision: 6, holdId: null, holdRevision: 8,
      commandId: '', action: 'hold_changed', data: { hold: null, reason: '主动释放' },
    })
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.activeHold).toBeNull()
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.status).toBe('active')
    expect(h.workerMcp.getCachedCatalog(d1.instanceKey)).toBeUndefined()
    expect(h.leases.getByInstanceKey(d2.instanceKey)!.status).toBe('active')

    // 03-B: Pause W1 -> approval during pause causes 0 wakes -> resume -> single deferred continuation -> 2nd pause/resume causes 0 wakes!
    const wakesBeforePause = h.delivered.length
    await h.controller.handleControlEvent({
      seqId: 63, event: 'work.paused', eventId: 'evt_p03_pause1', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker_demo_1', instanceId: 'ins_1', bindingRevision: 3, runId: 'run_7', runRevision: 7,
      commandId: 'cmd_p03_pause1', action: 'pause', data: { reason: 'engineer_joined' },
    })
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.status).toBe('paused')
    h.tasks.set('WO_TASK_DEF', { state: 'queued', trigger_reason: 'machine_auth_approved', woId: 'WO-DEMO-101', runId: 'run_7' })
    await h.controller.handleControlEvent({
      seqId: 64, event: 'agent.mentioned', eventId: 'evt_during_pause', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker_demo_1', instanceId: 'ins_1', bindingRevision: 3, runId: 'run_7', runRevision: 7,
      commandId: '', action: 'mentioned', taskRef: 'WO_TASK_DEF', taskRevision: 1, triggerReason: 'machine_auth_approved',
      machineAuth: { request_id: 'req_def', decision: 'approved', hold_id: 'hold_A2', hold_revision: 9 }, data: {},
    })
    expect(h.delivered.length).toBe(wakesBeforePause)

    // Explicit `work.resumed` restores eligibility WITHOUT waking model by itself
    await h.controller.handleControlEvent({
      seqId: 65, event: 'work.resumed', eventId: 'evt_p03_resume1', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker_demo_1', instanceId: 'ins_1', bindingRevision: 3, runId: 'run_7', runRevision: 8,
      commandId: '', action: 'resumed', data: {},
    })
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.status).toBe('active')
    expect(h.delivered.length).toBe(wakesBeforePause)

    // Center releases deferred approval task ONCE -> 1 wake!
    await h.controller.handleControlEvent({
      seqId: 66, event: 'agent.mentioned', eventId: 'evt_after_resume', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker_demo_1', instanceId: 'ins_1', bindingRevision: 3, runId: 'run_7', runRevision: 8,
      commandId: '', action: 'mentioned', taskRef: 'WO_TASK_DEF', taskRevision: 1, triggerReason: 'machine_auth_approved',
      machineAuth: { request_id: 'req_def', decision: 'approved', hold_id: 'hold_A2', hold_revision: 9 }, data: {},
    })
    expect(h.delivered.length).toBe(wakesBeforePause + 1)

    // Second pause & resume with NO pending task -> 0 extra wakes!
    await h.controller.handleControlEvent({
      seqId: 67, event: 'work.paused', eventId: 'evt_p03_pause2', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker_demo_1', instanceId: 'ins_1', bindingRevision: 3, runId: 'run_7', runRevision: 9,
      commandId: 'cmd_p03_pause2', action: 'pause', data: {},
    })
    await h.controller.handleControlEvent({
      seqId: 68, event: 'work.resumed', eventId: 'evt_p03_resume2', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker_demo_1', instanceId: 'ins_1', bindingRevision: 3, runId: 'run_7', runRevision: 10,
      commandId: '', action: 'resumed', data: {},
    })
    expect(h.delivered.length).toBe(wakesBeforePause + 1)

    // 03-C: `work.ended` terminates W2 (NO hold, NO pending request!) cleanly without affecting W1, and terminates W1 cleanly; late events cannot resurrect!
    await h.controller.handleControlEvent({
      seqId: 69, event: 'work.ended', eventId: 'evt_end_w2_no_hold', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker_demo_2', instanceId: 'ins_2', bindingRevision: 3, runId: 'run_8', runRevision: 3,
      commandId: 'cmd_end_w2', action: 'stop', data: { reason: 'engineer_stop' },
    })
    expect(h.leases.getByInstanceKey(d2.instanceKey)!.status).toBe('stopped')
    expect(h.leases.getByInstanceKey(d2.instanceKey)!.workerToken).toBe('')
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.status).toBe('active')

    await h.controller.handleControlEvent({
      seqId: 70, event: 'work.ended', eventId: 'evt_end_w1', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker_demo_1', instanceId: 'ins_1', bindingRevision: 3, runId: 'run_7', runRevision: 11,
      commandId: 'cmd_end_w1', action: 'stop', data: { reason: 'engineer_stop' },
    })
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.status).toBe('stopped')
    // Late work.resumed or approval MUST NOT resurrect stopped instance!
    await h.controller.handleControlEvent({
      seqId: 71, event: 'work.resumed', eventId: 'evt_late_res', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker_demo_1', instanceId: 'ins_1', bindingRevision: 3, runId: 'run_7', runRevision: 12,
      commandId: '', action: 'resumed', data: {},
    })
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.status).toBe('stopped')
  })

  it('P0-04 (04-A, 04-B): tracks queued/running/succeeded/failed(cancelled|expired)/unknown/unavailable accurately, guards upload receipt & idempotency_conflict, and recovers original op across D restart & machine switch with job count === 1', async () => {
    // Unit check of shared three-party state table (`normalizeOperationStatus`)
    expect(normalizeOperationStatus({ status: 'pending_approval', request_id: 'req_1' })).toMatchObject({ status: 'pending_approval', requestId: 'req_1' })
    expect(normalizeOperationStatus({ status: 'queued', job_id: 'job_1' })).toMatchObject({ status: 'queued', jobId: 'job_1' })
    expect(normalizeOperationStatus({ status: 'running', job_id: 'job_1' })).toMatchObject({ status: 'running', jobId: 'job_1' })
    expect(normalizeOperationStatus({ status: 'cancelled', job_id: 'job_2' })).toMatchObject({ status: 'failed', terminalReason: 'cancelled', jobId: 'job_2' })
    expect(normalizeOperationStatus({ status: 'expired', job_id: 'job_3' })).toMatchObject({ status: 'failed', terminalReason: 'expired', jobId: 'job_3' })
    expect(normalizeOperationStatus({ status: 'failed', job_id: 'job_4', reason: 'timeout' })).toMatchObject({ status: 'failed', terminalReason: 'failed', jobId: 'job_4' })
    expect(normalizeOperationStatus({ status: 'unavailable' })).toMatchObject({ status: 'unavailable' })
    expect(normalizeOperationStatus({ status: 'unknown', job_id: 'job_5' })).toMatchObject({ status: 'unknown', jobId: 'job_5' })
    // Upload completed WITHOUT receipt_id stays `unknown` (never falsely `succeeded`!)
    expect(normalizeOperationStatus({ status: 'completed', job_id: 'job_up' }, { tool: 'upload.files', source: 'machine' })).toMatchObject({ status: 'unknown', errorCode: 'missing_upload_receipt' })
    expect(normalizeOperationStatus({ status: 'completed', job_id: 'job_up', receipt_id: 'rcpt_up_1' }, { tool: 'upload.files', source: 'machine' })).toMatchObject({ status: 'succeeded', receiptId: 'rcpt_up_1' })

    const h = await createV11DemoHarness()
    const w1State: MockInstanceState = {
      woId: 'WO-DEMO-101',
      actorId: 'worker:WO-DEMO-101:W1',
      agentId: 'ag_w1',
      instanceId: 'ins_1',
      templateId: 'tpl_dsh',
      templateRevision: 2,
      bindingRevision: 3,
      runId: 'run_7',
      runRevision: 4,
      leaseId: 'lease_1',
      leaseRevision: 1,
      workerSuffix: 'W1',
      workerRole: 'worker',
      workerToken: 'opsworker_p004_tok',
      status: 'running',
      currentHold: { hold_id: 'hold_A', hold_revision: 4, machine: 'demo_A', machine_label: '模拟机台A', app_id: 'pyccd', permissions: ['READ', 'CAPTURE', 'UPLOAD'] },
      holdRevision: 4,
      pendingRequest: null,
      catalogRevision: 'cat_p004_A',
      catalogItems: [
        orderCatalogRelease('rel_order_p004'),
        { release_id: 'rel_machine_A', name: 'PyCCD A', version: '1.0', source: 'machine', machine_label: '模拟机台A', app_id: 'pyccd', permissions: ['READ', 'CAPTURE', 'UPLOAD'], tools: ['upload.files', 'ui.capture'] },
      ],
    }
    const disp = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', 'P0-04 异步状态与重启查回执', 'W1', {
      workerSuffix: 'W1', instanceId: 'ins_1', preDispatchedLease: h.registerMockInstance(w1State),
    })
    h.tasks.set('WO_TASK_P04', { state: 'queued', trigger_reason: 'worker_dispatch', woId: 'WO-DEMO-101', runId: 'run_7' })
    await h.controller.handleControlEvent({
      seqId: 80, event: 'agent.mentioned', eventId: 'evt_p04', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', instanceId: 'ins_1', runId: 'run_7', bindingRevision: 3, runRevision: 4,
      commandId: '', action: 'mentioned', taskRef: 'WO_TASK_P04', taskRevision: 1, triggerReason: 'worker_dispatch', data: {},
    })

    const signal = new AbortController().signal
    const tools = h.makeTools(disp.ticketId)

    // 04-A: Async `queued` -> `running` -> `completed(with receipt)` tracked on the SAME operation_id; terminal stops remote polling!
    h.setExecuteOverride(({ tool }) => {
      if (tool === 'upload.files') return { status: 'queued', job_id: 'job_async_1' }
      return undefined
    })
    const qRes = await tools.get('ops_hub_execute')!.execute({
      release_id: 'rel_machine_A',
      tool: 'upload.files',
      arguments: { filename: 'line_01.tiff' },
    }, signal) as { status: string; operation_id: string; job_id: string; pending_terminal: boolean }
    expect(qRes.status).toBe('queued')
    expect(qRes.pending_terminal).toBe(true)
    const opAsync1 = qRes.operation_id
    expect(h.workerMcp.getOperationRecord(disp.instanceKey, opAsync1)).toMatchObject({ status: 'queued', jobId: 'job_async_1' })

    h.setLookupSequence(opAsync1, [
      { status: 'running', job_id: 'job_async_1' },
      { status: 'completed', job_id: 'job_async_1', receipt_id: 'rcpt_async_1', result_ref: 'vault://WO-DEMO-101/line_01.tiff' },
    ])
    const r1 = await tools.get('ops_lookup_operation')!.execute({ operation_id: opAsync1 }, signal) as { status: string }
    expect(r1.status).toBe('running')
    expect(h.workerMcp.getOperationRecord(disp.instanceKey, opAsync1)!.status).toBe('running')

    const r2 = await tools.get('ops_lookup_operation')!.execute({ operation_id: opAsync1 }, signal) as { status: string; receipt_id: string }
    expect(r2.status).toBe('succeeded')
    expect(r2.receipt_id).toBe('rcpt_async_1')
    expect(h.workerMcp.getOperationRecord(disp.instanceKey, opAsync1)).toMatchObject({ status: 'succeeded', receiptId: 'rcpt_async_1' })

    // Terminal stops unnecessary remote queries!
    const lookupCountBefore = h.log.lookupHits.length
    const r3 = await tools.get('ops_lookup_operation')!.execute({ operation_id: opAsync1 }, signal) as { status: string; from_persisted_terminal: boolean }
    expect(r3.status).toBe('succeeded')
    expect(r3.from_persisted_terminal).toBe(true)
    expect(h.log.lookupHits.length).toBe(lookupCountBefore)

    // 04-A failure branches: cancelled & expired preserve exact terminalReason!
    h.setExecuteOverride(() => ({ status: 'queued', job_id: 'job_cancel_1' }))
    const cExec = await tools.get('ops_hub_execute')!.execute({ release_id: 'rel_machine_A', tool: 'ui.capture', arguments: { idx: 1 } }, signal) as { operation_id: string }
    h.setLookupSequence(cExec.operation_id, [{ status: 'cancelled', job_id: 'job_cancel_1', reason: 'operator_abort' }])
    const cLookup = await tools.get('ops_lookup_operation')!.execute({ operation_id: cExec.operation_id }, signal) as { status: string; terminal_reason: string }
    expect(cLookup).toMatchObject({ status: 'failed', terminal_reason: 'cancelled' })

    h.setExecuteOverride(() => ({ status: 'queued', job_id: 'job_expire_1' }))
    const eExec = await tools.get('ops_hub_execute')!.execute({ release_id: 'rel_machine_A', tool: 'ui.capture', arguments: { idx: 2 } }, signal) as { operation_id: string }
    h.setLookupSequence(eExec.operation_id, [{ status: 'expired', job_id: 'job_expire_1', reason: 'ttl_exceeded' }])
    const eLookup = await tools.get('ops_lookup_operation')!.execute({ operation_id: eExec.operation_id }, signal) as { status: string; terminal_reason: string }
    expect(eLookup).toMatchObject({ status: 'failed', terminal_reason: 'expired' })

    // 04-B: Response lost after server acceptance -> SIMULATE D PROCESS RESTART & MACHINE SWITCH -> host-only reconciliation recovers original receipt with job count === 1 & 0 model wakes!
    h.setExecuteOverride(undefined)
    h.setUnknownNextTool('upload.files')
    const execCountBefore04B = h.log.executeHitsByTool.get('upload.files') ?? 0
    let lostOpId = ''
    try {
      await tools.get('ops_hub_execute')!.execute({
        release_id: 'rel_machine_A',
        tool: 'upload.files',
        arguments: { filename: 'lost_response.tiff' },
      }, signal)
      expect.unreachable('expected 503 unknown')
    } catch (err) {
      lostOpId = /op_\d+/.exec(String(err))![0]
    }
    expect(h.log.executeHitsByTool.get('upload.files')).toBe(execCountBefore04B + 1)

    // Switch hold from demo_A to demo_B AND instantiate brand-new managers on the SAME SQLite store (simulating full D restart!)
    w1State.currentHold = { hold_id: 'hold_B', hold_revision: 5, machine: 'demo_B', machine_label: '模拟机台B', app_id: 'pyccd', permissions: ['READ'] }
    w1State.holdRevision = 5
    const restartedLeases = new WorkerLeaseManager(h.store, () => h.masterClient)
    const restartedMcp = new WorkerMcpSessionManager(h.store, restartedLeases)
    restartedLeases.updateMachineHoldByKey(disp.instanceKey, { holdId: 'hold_B', holdRevision: 5, machine: 'demo_B', permissions: ['READ'] }, 5)

    // Pure host reconciliation (ZERO model wakes, ZERO second hub_execute, ZERO legacy /v3/f2 hits!)
    const modelStartsBefore = h.started.length
    const modelWakesBefore = h.delivered.length
    const recon = await restartedMcp.reconcilePendingOperations(disp.instanceKey, signal)
    expect(recon.checked).toBe(1)
    expect(recon.terminal).toBe(1)
    expect(restartedMcp.getOperationRecord(disp.instanceKey, lostOpId)).toMatchObject({
      status: 'succeeded',
      receiptId: `rcpt_${lostOpId}`,
    })
    // Job executed strictly ONCE (no retry, no machine-B re-run, no legacy fallback, no model wake!)
    expect(h.log.executeHitsByTool.get('upload.files')).toBe(execCountBefore04B + 1)
    expect(h.log.legacyF2Hits).toBe(0)
    expect(h.started.length).toBe(modelStartsBefore)
    expect(h.delivered.length).toBe(modelWakesBefore)
  })
})
