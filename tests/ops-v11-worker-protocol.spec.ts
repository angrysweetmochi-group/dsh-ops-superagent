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
import { OpsApiClient, OpsApiError, type AgentMcpCatalogRelease } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager, leaseKeyOf } from '../src/ops/leases.ts'
import { WorkerMcpSessionManager, classifySideEffectError, normalizeContextCursor, normalizeOperationStatus } from '../src/ops/worker-mcp.ts'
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
  divisionVersion?: number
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
    let renewHandler: ((woId: string, leaseId: string, body: Record<string, unknown>) => Record<string, unknown>) | undefined
    let masterControlStateHandler: ((url: URL) => Record<string, unknown>) | undefined
    let sseStreamHandler: ((url: URL, res: ServerResponse) => void) | undefined
    let machineAuthStatusHandler: ((woId: string, token: string) => Record<string, unknown> | undefined) | undefined
    let rawMcpIntercept: ((ctx: { woId: string; runId: string; toolName: string; args: Record<string, unknown>; id: unknown }, res: ServerResponse) => boolean) | undefined
    let executeOverride: ((ctx: { woId: string; runId: string; relId: string; tool: string; opId: string; args: Record<string, unknown> }) => Record<string, unknown> | undefined) | undefined
    const lookupSequences = new Map<string, Array<Record<string, unknown>>>()
    const contextMessagesByWo = new Map<string, Array<Record<string, unknown>>>()
    const taskMetaByRef = new Map<string, Record<string, unknown>>()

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
        const path = url.pathname.replace(/^\/personal-assistant\/center\/v1/, '')
        const token = String(req.headers['authorization'] ?? '').replace(/^Bearer\s+/i, '').trim() || String(req.headers['x-bot-token'] ?? '')
        const json = (status: number, data: unknown) => {
          res.writeHead(status, { 'content-type': 'application/json' })
          res.end(JSON.stringify(data))
        }

        if (path.startsWith('/v3/f2/')) {
          log.legacyF2Hits++
          return json(500, { detail: { code: 'legacy_f2_forbidden_in_v11', message: 'v1.1 must never fall back to /v3/f2' } })
        }

        const dispMatch = /^\/org\/work-orders\/([^/]+)\/dispatch-worker$/.exec(path)
        if (dispMatch) {
          const woId = decodeURIComponent(dispMatch[1]!)
          if (body.reuse_existing === true && renewHandler && (body.legacy_lease_id || body.target_instance_id || body.target_run_id)) {
            const leaseId = String(body.legacy_lease_id ?? body.target_instance_id ?? body.target_run_id ?? '')
            return json(200, renewHandler(woId, leaseId, body))
          }
          if (dispatchHandler) {
            return json(200, dispatchHandler(woId, body))
          }
          if (body.reuse_existing === true) {
            const matched = [...instancesByToken.values()].find(
              i => i.woId === woId && (
                (body.target_instance_id && i.instanceId === body.target_instance_id)
                || (body.target_run_id && i.runId === body.target_run_id)
                || (body.legacy_lease_id && i.leaseId === body.legacy_lease_id)
              ),
            )
            if (matched) {
              return json(200, registerMockInstance(matched))
            }
          }
        }

        const runGetMatch = /^\/org\/runs\/([^/]+)$/.exec(path)
        if (runGetMatch && req.method === 'GET') {
          const inst = instancesByToken.get(token)
          if (!inst) return json(401, { error: 'auth', message: 'revoked' })
          if (machineAuthStatusHandler) {
            const custom = machineAuthStatusHandler(inst.woId, token)
            if (custom) {
              const dataObj = (custom.data && typeof custom.data === 'object' ? custom.data : custom) as Record<string, unknown>
              const holds = Array.isArray(dataObj.holds) ? (dataObj.holds as Array<Record<string, unknown>>) : []
              const activeRow = holds.find(h => String(h.status ?? '').toLowerCase() === 'active')
              return json(200, {
                ok: true,
                env_scope: 'demo',
                work_order_id: inst.woId,
                run_id: inst.runId,
                instance_id: inst.instanceId,
                status: inst.status === 'stopped' ? 'stopped' : inst.status === 'paused' ? 'paused' : 'active',
                hold_revision: Number(dataObj.revision ?? inst.holdRevision),
                current_machine: activeRow ?? {},
              })
            }
          }
          return json(200, {
            ok: true,
            env_scope: 'demo',
            work_order_id: inst.woId,
            run_id: inst.runId,
            instance_id: inst.instanceId,
            status: inst.status === 'stopped' ? 'stopped' : inst.status === 'paused' ? 'paused' : 'active',
            hold_revision: inst.holdRevision,
            current_machine: inst.currentHold ?? {},
          })
        }

        if (path === '/mcp' && req.method === 'POST') {
          const inst = instancesByToken.get(token)
          if (!inst) {
            return json(401, { detail: { code: 'auth_expired', message: 'lease token mismatch for work_order/run' } })
          }
          const woId = inst.woId
          const runId = inst.runId
          if (inst.status === 'stopped') {
            return json(401, { detail: { code: 'auth_expired', message: 'run stopped' } })
          }
          const params = (body.params ?? {}) as Record<string, unknown>
          const toolName = String(params.name ?? '')
          const args = (params.arguments ?? {}) as Record<string, unknown>
          log.mcpCalls.push({ woId, runId, token, name: toolName, args })

          if (rawMcpIntercept && rawMcpIntercept({ woId, runId, toolName, args, id: body.id }, res)) {
            return
          }

          if (toolName === 'get_task') {
            const tRef = String(args.task_ref ?? '')
            const t = tasks.get(tRef) ?? { state: 'queued', trigger_reason: 'direct_mention', woId, runId }
            const extra = taskMetaByRef.get(tRef) ?? {}
            return json(200, mcpOk(body.id, { kind: 'work_order', task_ref: tRef, state: t.state, trigger_reason: t.trigger_reason, expires_at: new Date(Date.now() + 600_000).toISOString(), ...extra }))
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
            const allMsgs = contextMessagesByWo.get(woId)
            if (allMsgs) {
              const knownNum = Number(args.known_cursor ?? 0) || 0
              const limit = Math.max(1, Math.min(Number(args.limit ?? 20) || 20, 50))
              const filtered = allMsgs.filter(m => (Number(m.seq ?? 0) || 0) > knownNum)
              const page = filtered.slice(0, limit)
              const hasMore = filtered.length > limit
              const nextCursorInt = page.length ? (Number(page.at(-1)!.seq ?? knownNum) || knownNum) : knownNum
              return json(200, mcpOk(body.id, {
                work_order_id: woId,
                run_id: runId,
                summary: `Demo order ${woId}`,
                messages: page,
                next_cursor: nextCursorInt,
                has_more: hasMore,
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

        if (path === '/events/stream' && req.method === 'GET' && sseStreamHandler) {
          sseStreamHandler(url, res)
          return
        }

        if (path === '/org/control-state') {
          if (token === 'opsbot_demo_master_001') {
            if (masterControlStateHandler) return json(200, masterControlStateHandler(url))
            return json(200, {
              ok: true,
              env_scope: 'demo',
              hub_instance_id: 'hub-demo',
              agent_actor_id: 'bot:resolver',
              runs: [],
              pending_commands: [],
              pending_worker_tasks: [],
            })
          }
          const inst = instancesByToken.get(token)
          if (!inst) return json(401, { detail: { code: 'auth_expired', message: 'revoked' } })
          return json(200, {
            ok: true,
            env_scope: 'demo',
            hub_instance_id: 'hub-demo',
            agent_actor_id: inst.actorId,
            runs: [{
              run_id: inst.runId,
              run_revision: inst.runRevision,
              binding_revision: inst.bindingRevision,
              work_order_id: inst.woId,
              status: inst.status,
              division_version: inst.divisionVersion ?? 1,
            }],
            pending_commands: [],
          })
        }

        if (path === '/org/heartbeat') {
          const inst = instancesByToken.get(token)
          if (inst) log.heartbeats.push({ runId: inst.runId, token, body })
          return json(200, { ok: true })
        }

        if (path === '/org/ack-control') {
          const inst = instancesByToken.get(token)
          const runId = String(body.run_id ?? inst?.runId ?? '')
          log.acks.push({ runId, token, body })
          if (inst) inst.status = body.status === 'stopped' ? 'stopped' : 'paused'
          return json(200, { ok: true })
        }

        const ctxMatch = /^\/org\/work-orders\/([^/]+)\/worker-context$/.exec(path)
        if (ctxMatch) return json(200, { ok: true })

        const kbMatch = /^\/org\/work-orders\/([^/]+)\/knowledge-summary$/.exec(path)
        if (kbMatch) {
          log.kbSubmits.push({ woId: decodeURIComponent(kbMatch[1]!), body })
          return json(200, { ok: true })
        }

        const woMatch = /^\/org\/work-orders\/([^/]+)$/.exec(path)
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

        if (path === '/org/work-orders/pool') {
          return json(200, { ok: true, work_orders: [] })
        }

        return json(404, { detail: { code: 'not_found', message: path } })
      })
    })
    servers.push(srv)
    await new Promise<void>(resolve => srv.listen(0, '127.0.0.1', () => resolve()))
    const port = (srv.address() as { port: number }).port
    const baseUrl = `http://127.0.0.1:${port}/personal-assistant/center/v1`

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
      setRenewHandler: (fn: typeof renewHandler) => { renewHandler = fn },
      setMasterControlStateHandler: (fn: typeof masterControlStateHandler) => { masterControlStateHandler = fn },
      setSseStreamHandler: (fn: typeof sseStreamHandler) => { sseStreamHandler = fn },
      setMachineAuthStatusHandler: (fn: typeof machineAuthStatusHandler) => { machineAuthStatusHandler = fn },
      setRawMcpIntercept: (fn: typeof rawMcpIntercept) => { rawMcpIntercept = fn },
      setExecuteOverride: (fn: typeof executeOverride) => { executeOverride = fn },
      setLookupSequence: (opId: string, steps: Array<Record<string, unknown>>) => { lookupSequences.set(opId, [...steps]) },
      contextMessagesByWo,
      taskMetaByRef,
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

    // Pause ONLY W1 (ins_1 / run_7) via command `agent.pause` (only commands ACK per v1.2 §4.1!)
    await h.controller.handleControlEvent({
      seqId: 3, event: 'agent.pause', eventId: 'evt_pause_w1', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', instanceId: 'ins_1', runId: 'run_7', runRevision: 5,
      commandId: 'cmd_pause_w1', action: 'pause', data: { reason: 'engineer_joined' },
    })

    expect(h.leases.getByTicket(d1.ticketId)!.status).toBe('paused')
    expect(h.leases.getByTicket(d2.ticketId)!.status).toBe('active')
    expect(h.halted).toEqual([{ ticketId: d1.ticketId, reason: 'agent.pause' }])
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

  it('D03: stops inference while waiting_approval (keeps heartbeat), leaves active task unsealed on early approval until explicit finish, and deduplicates duplicate/legacy decisions', async () => {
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

    // Case A (v1.2 Step 6): Early approval arrives BEFORE `finish_task` sealed WO_TASK_17!
    // MUST NOT proxy-seal WO_TASK_17 (removed `early_decision` path); WO_TASK_17 stays `claimed` until explicitly finished,
    // and only AFTER WO_TASK_17 finishes with `waiting_approval` does WO_TASK_18 claim & deliver ONCE!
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

    // WO_TASK_17 MUST NOT be proxy-sealed; WO_TASK_18 waits in inbox until WO_TASK_17 explicitly seals!
    expect(h.log.finishHits.some(f => f.task_ref === 'WO_TASK_17')).toBe(false)
    expect(h.leases.getByTicket(disp.ticketId)!.activeTaskRef).toBe('WO_TASK_17')
    expect(h.leases.getByTicket(disp.ticketId)!.activeTaskState).toBe('claimed')
    expect(h.delivered.length - deliveredBefore).toBe(0)

    // Now WO_TASK_17 explicitly seals via `ops_finish_task(outcome="waiting_approval", request_id)` and goes idle -> WO_TASK_18 delivers ONCE!
    await tools.get('ops_finish_task')!.execute({
      outcome: 'waiting_approval',
      request_id: reqRes.request_id,
      summary: '等待本次机台授权',
    }, signal)
    h.activeTurns.delete(disp.ticketId)
    await h.controller.handleWorkerIdle(disp.ticketId)
    expect(h.log.finishHits.some(f => f.task_ref === 'WO_TASK_17' && f.outcome === 'waiting_approval' && f.request_id === reqRes.request_id)).toBe(true)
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
      'ops_list_messages',
      'ops_list_files',
      'ops_checklist_items_list',
      'ops_plan_items_list',
      'ops_get_worker_context',
      'ops_download_file',
      'ops_transfer_status',
      'ops_transfer_list',
      'ops_transfer_cancel',
      'ops_get_run_state',
      'ops_archive_context',
      'ops_submit_knowledge_summary',
    ])
    expect(names.some(n => n.startsWith('f2_machine_') || n.startsWith('ops_hub_') || n.includes('machine_access') || n.includes('form') || n === 'ops_post_message' || n.includes('_create') || n.includes('_update') || n.includes('_delete'))).toBe(false)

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

    // 03-B: Seal WO_TASK_P03_1 with waiting_approval -> Pause W1 -> approval during pause causes 0 wakes -> resume while deferred causes 0 wakes -> Center releases single continuation -> 2nd pause/resume causes 0 wakes!
    await h.workerMcp.finishTask(d1.instanceKey, { taskRef: 'WO_TASK_P03_1', taskRevision: 1, outcome: 'waiting_approval', requestId: 'req_def', summary: '等待审批' })
    h.activeTurns.delete(d1.ticketId)
    const wakesBeforePause = h.delivered.length
    await h.controller.handleControlEvent({
      seqId: 63, event: 'work.paused', eventId: 'evt_p03_pause1', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker_demo_1', instanceId: 'ins_1', bindingRevision: 3, runId: 'run_7', runRevision: 7,
      commandId: '', action: 'pause', controlOnly: true, wakeAllowed: false, data: { reason: 'engineer_joined' },
    })
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.status).toBe('paused')
    h.tasks.set('WO_TASK_DEF', { state: 'deferred', trigger_reason: 'machine_auth_approved', woId: 'WO-DEMO-101', runId: 'run_7' })
    await h.controller.handleControlEvent({
      seqId: 64, event: 'agent.mentioned', eventId: 'evt_during_pause', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker_demo_1', instanceId: 'ins_1', bindingRevision: 3, runId: 'run_7', runRevision: 7,
      commandId: '', action: 'mentioned', taskRef: 'WO_TASK_DEF', taskRevision: 1, triggerReason: 'machine_auth_approved',
      machineAuth: { request_id: 'req_def', decision: 'approved', hold_id: 'hold_A2', hold_revision: 9 }, data: {},
    })
    expect(h.delivered.length).toBe(wakesBeforePause)

    // Explicit `work.resumed` restores eligibility WITHOUT waking model while Center task is still `deferred`
    await h.controller.handleControlEvent({
      seqId: 65, event: 'work.resumed', eventId: 'evt_p03_resume1', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker_demo_1', instanceId: 'ins_1', bindingRevision: 3, runId: 'run_7', runRevision: 8,
      commandId: '', action: 'resumed', controlOnly: true, wakeAllowed: false, data: {},
    })
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.status).toBe('active')
    expect(h.delivered.length).toBe(wakesBeforePause)

    // Center verifies & releases deferred approval task (`deferred -> queued`) ONCE -> 1 wake!
    h.tasks.set('WO_TASK_DEF', { state: 'queued', trigger_reason: 'machine_auth_approved', woId: 'WO-DEMO-101', runId: 'run_7' })
    h.workerMcp.requeueDeferredTasks(d1.instanceKey, 'run_7')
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

  it('R2-02: parses M renew `worker` object (plus `lease`/flat compat), persists expires_at & lease_revision across queued/claimed/waiting_approval, isolates W2, and rejects changed run/instance with stale_binding', async () => {
    const h = await createV11DemoHarness()
    const w1State: MockInstanceState = {
      woId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', agentId: 'ag_w1', instanceId: 'ins_r202_1',
      templateId: 'tpl_dsh', templateRevision: 2, bindingRevision: 1, runId: 'run_r202_1', runRevision: 1,
      leaseId: 'lease_r202_1', leaseRevision: 1, workerSuffix: 'W1', workerRole: 'worker', workerToken: 'opsworker_r202_w1',
      status: 'running', currentHold: null, holdRevision: 0, pendingRequest: null, catalogRevision: 'cat_r202_1',
      catalogItems: [orderCatalogRelease('rel_order_r202')],
    }
    const w2State: MockInstanceState = {
      woId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W2', agentId: 'ag_w2', instanceId: 'ins_r202_2',
      templateId: 'tpl_dsh', templateRevision: 2, bindingRevision: 1, runId: 'run_r202_2', runRevision: 1,
      leaseId: 'lease_r202_2', leaseRevision: 1, workerSuffix: 'W2', workerRole: 'worker', workerToken: 'opsworker_r202_w2',
      status: 'running', currentHold: { hold_id: 'hold_B_r202', hold_revision: 2, machine: 'demo_B', permissions: ['READ'] },
      holdRevision: 2, pendingRequest: null, catalogRevision: 'cat_r202_2', catalogItems: [orderCatalogRelease('rel_order_r202')],
    }
    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', 'R2-02 续租', 'W1', {
      workerSuffix: 'W1', instanceId: 'ins_r202_1', allowMultipleInstances: true, preDispatchedLease: h.registerMockInstance(w1State),
    })
    const d2 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', 'R2-02 续租', 'W2', {
      workerSuffix: 'W2', instanceId: 'ins_r202_2', allowMultipleInstances: true, preDispatchedLease: h.registerMockInstance(w2State),
    })
    h.leases.updateMachineHoldByKey(d2.instanceKey, { holdId: 'hold_B_r202', holdRevision: 2, machine: 'demo_B', permissions: ['READ'] }, 2)

    let renewCount = 0
    h.setRenewHandler((_woId, leaseId) => {
      renewCount++
      w1State.leaseRevision = renewCount + 1
      const nextExp = new Date(Date.now() + (renewCount + 2) * 3600_000).toISOString()
      if (renewCount === 1) {
        // M current exact format: `{ ok: true, worker: { ... } }`
        return {
          ok: true,
          worker: {
            lease_id: leaseId,
            lease_revision: w1State.leaseRevision,
            binding_revision: 2,
            run_revision: 2,
            run_id: w1State.runId,
            instance_id: w1State.instanceId,
            agent_id: w1State.agentId,
            expires_at: nextExp,
          },
        }
      }
      if (renewCount === 2) {
        // Compatible nested `lease` format
        return { ok: true, lease: { lease_id: leaseId, lease_revision: w1State.leaseRevision, run_id: w1State.runId, instance_id: w1State.instanceId, expires_at: nextExp } }
      }
      // Compatible flat format
      return { ok: true, lease_id: leaseId, lease_revision: w1State.leaseRevision, run_id: w1State.runId, instance_id: w1State.instanceId, expires_at: nextExp }
    })

    // Stage 1: Renew while task is queued (before claim) -> lease_revision 1 -> 2, original task still claims & runs once
    h.tasks.set('WO_TASK_R202_1', { state: 'queued', trigger_reason: 'worker_dispatch', woId: 'WO-DEMO-101', runId: 'run_r202_1' })
    const r1 = await h.leases.renewLeaseInPlace(d1.instanceKey)
    expect(r1.leaseRevision).toBe(2)
    expect(r1.bindingRevision).toBe(2)
    expect(r1.runRevision).toBe(2)
    expect(r1.expiresAt).not.toBe('')
    expect(h.started.length).toBe(0)

    await h.controller.handleControlEvent({
      seqId: 101, event: 'agent.mentioned', eventId: 'evt_r202_1', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: w1State.actorId, instanceId: w1State.instanceId, runId: w1State.runId,
      bindingRevision: 2, runRevision: 2, leaseRevision: 2, commandId: '', action: 'mentioned',
      taskRef: 'WO_TASK_R202_1', taskRevision: 1, triggerReason: 'worker_dispatch', data: {},
    })
    expect(h.started.filter(id => id === d1.ticketId)).toHaveLength(1)

    // Stage 2: Renew while task is claimed -> lease_revision 2 -> 3, task continues & finishes waiting_approval
    const r2 = await h.leases.renewLeaseInPlace(d1.instanceKey)
    expect(r2.leaseRevision).toBe(3)
    const tools = h.makeTools(d1.ticketId)
    const reqRes = await tools.get('ops_request_machine_access')!.execute({
      machine: 'demo_A', reason: '续租期读取模拟机台 A 状态', access_level: 'read_only',
    }, new AbortController().signal) as { request_id: string }
    await tools.get('ops_finish_task')!.execute({
      outcome: 'waiting_approval', request_id: reqRes.request_id, summary: '等待批准',
    }, new AbortController().signal)

    // Stage 3: Renew while task is waiting_approval -> lease_revision 3 -> 4, W2 completely untouched!
    const r3 = await h.leases.renewLeaseInPlace(d1.instanceKey)
    expect(r3.leaseRevision).toBe(4)
    expect(h.leases.getByInstanceKey(d2.instanceKey)!.leaseRevision).toBe(1)
    expect(h.leases.getByInstanceKey(d2.instanceKey)!.activeHold?.holdId).toBe('hold_B_r202')

    // Changed run_id or instance_id during renew MUST fail-closed with 409 stale_binding (never inherit old holds!)
    h.setRenewHandler((_woId, leaseId) => ({
      ok: true,
      worker: { lease_id: leaseId, lease_revision: 5, run_id: 'run_brand_new', instance_id: 'ins_brand_new', expires_at: new Date(Date.now() + 7200_000).toISOString() },
    }))
    await expect(h.leases.renewLeaseInPlace(d1.instanceKey)).rejects.toThrow(/stale_binding/)
  })

  it('R2-05 & R2-10: master catches up multi-page (>50) pending_worker_tasks after offline, enforces disk workspace readiness + 3-stage inbox/claimed/dispatched accounting across restarts, and keeps terminated tasks at 0 starts', async () => {
    const h = await createV11DemoHarness()
    const w1State: MockInstanceState = {
      woId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', agentId: 'ag_w1', instanceId: 'ins_r205_1',
      templateId: 'tpl_dsh', templateRevision: 2, bindingRevision: 2, runId: 'run_r205_1', runRevision: 2,
      leaseId: 'lease_r205_1', leaseRevision: 1, workerSuffix: 'W1', workerRole: 'worker', workerToken: 'opsworker_r205_w1',
      status: 'running', currentHold: null, holdRevision: 0, pendingRequest: null, catalogRevision: 'cat_r205_1',
      catalogItems: [orderCatalogRelease('rel_order_r205')],
    }
    const w2State: MockInstanceState = {
      woId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W2', agentId: 'ag_w2', instanceId: 'ins_r205_2',
      templateId: 'tpl_dsh', templateRevision: 2, bindingRevision: 2, runId: 'run_r205_2', runRevision: 2,
      leaseId: 'lease_r205_2', leaseRevision: 1, workerSuffix: 'W2', workerRole: 'worker', workerToken: 'opsworker_r205_w2',
      status: 'running', currentHold: null, holdRevision: 0, pendingRequest: null, catalogRevision: 'cat_r205_2',
      catalogItems: [orderCatalogRelease('rel_order_r205')],
    }
    const w3StoppedState: MockInstanceState = {
      woId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W3', agentId: 'ag_w3', instanceId: 'ins_r205_3',
      templateId: 'tpl_dsh', templateRevision: 2, bindingRevision: 2, runId: 'run_r205_3', runRevision: 2,
      leaseId: 'lease_r205_3', leaseRevision: 1, workerSuffix: 'W3', workerRole: 'worker', workerToken: 'opsworker_r205_w3',
      status: 'stopped', currentHold: null, holdRevision: 0, pendingRequest: null, catalogRevision: 'cat_r205_3',
      catalogItems: [orderCatalogRelease('rel_order_r205')],
    }

    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', 'R2-05 W1', 'W1', {
      workerSuffix: 'W1', instanceId: 'ins_r205_1', allowMultipleInstances: true, preDispatchedLease: h.registerMockInstance(w1State),
    })
    const d2 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', 'R2-05 W2', 'W2', {
      workerSuffix: 'W2', instanceId: 'ins_r205_2', allowMultipleInstances: true, preDispatchedLease: h.registerMockInstance(w2State),
    })
    const d3 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', 'R2-05 W3', 'W3', {
      workerSuffix: 'W3', instanceId: 'ins_r205_3', allowMultipleInstances: true, preDispatchedLease: h.registerMockInstance(w3StoppedState),
    })
    // Stop W3 locally & remotely
    h.leases.updateControlStateByKey(d3.instanceKey, { status: 'stopped', workerToken: '' })

    // Simulate R2-10: W2 has a pre-allocated ticketId, but its actual disk workspace directory is NOT created yet!
    const w2Dir = h.store.tickets.get(d2.ticketId)!.execution!.directory!
    rmSync(w2Dir, { recursive: true, force: true })
    expect(existsSync(w2Dir)).toBe(false)

    // Seed 65 pending_worker_tasks across 2 pages (50 on page 1 + 15 on page 2) while D was offline:
    // - 60 historical/other-order tasks for future unbound instances (must NOT be truncated by 50-item cap!)
    // - W1's valid task on page 1, W3's terminated task on page 1 (0 starts), W2's valid task on PAGE 2 (>50th item!)
    h.tasks.set('WO_TASK_R205_W1', { state: 'queued', trigger_reason: 'worker_dispatch', woId: 'WO-DEMO-101', runId: 'run_r205_1' })
    h.tasks.set('WO_TASK_R205_W2', { state: 'queued', trigger_reason: 'worker_dispatch', woId: 'WO-DEMO-101', runId: 'run_r205_2' })
    h.tasks.set('WO_TASK_R205_W3_DEAD', { state: 'cancelled', trigger_reason: 'worker_dispatch', woId: 'WO-DEMO-101', runId: 'run_r205_3' })

    const page1Tasks: Array<Record<string, unknown>> = [
      {
        delivery_id: 'del_1', event_id: 'evt_r205_w1', env_scope: 'demo', work_order_id: 'WO-DEMO-101',
        actor_id: w1State.actorId, target_worker_id: w1State.actorId, instance_id: w1State.instanceId, run_id: w1State.runId,
        task_ref: 'WO_TASK_R205_W1', revision: 1, trigger_reason: 'worker_dispatch',
      },
      {
        delivery_id: 'del_2', event_id: 'evt_r205_w3_dead', env_scope: 'demo', work_order_id: 'WO-DEMO-101',
        actor_id: w3StoppedState.actorId, target_worker_id: w3StoppedState.actorId, instance_id: w3StoppedState.instanceId, run_id: w3StoppedState.runId,
        task_ref: 'WO_TASK_R205_W3_DEAD', revision: 1, trigger_reason: 'worker_dispatch',
      },
    ]
    for (let i = 3; i <= 50; i++) {
      page1Tasks.push({
        delivery_id: `del_${i}`, event_id: `evt_backlog_${i}`, env_scope: 'demo', work_order_id: 'WO-DEMO-102',
        actor_id: 'worker:WO-DEMO-102:W1', instance_id: 'ins_future_102', run_id: 'run_future_102',
        task_ref: `WO_TASK_BG_${i}`, revision: 1, trigger_reason: 'worker_dispatch',
      })
    }
    const page2Tasks: Array<Record<string, unknown>> = []
    for (let i = 51; i <= 64; i++) {
      page2Tasks.push({
        delivery_id: `del_${i}`, event_id: `evt_backlog_${i}`, env_scope: 'demo', work_order_id: 'WO-DEMO-102',
        actor_id: 'worker:WO-DEMO-102:W1', instance_id: 'ins_future_102', run_id: 'run_future_102',
        task_ref: `WO_TASK_BG_${i}`, revision: 1, trigger_reason: 'worker_dispatch',
      })
    }
    // Item #65 on Page 2 is W2's valid task!
    page2Tasks.push({
      delivery_id: 'del_65', event_id: 'evt_r205_w2', env_scope: 'demo', work_order_id: 'WO-DEMO-101',
      actor_id: w2State.actorId, target_worker_id: w2State.actorId, instance_id: w2State.instanceId, run_id: w2State.runId,
      task_ref: 'WO_TASK_R205_W2', revision: 1, trigger_reason: 'worker_dispatch',
    })

    const requestedCursors: string[] = []
    h.setMasterControlStateHandler(url => {
      expect(url.searchParams.has('tasks_cursor')).toBe(false)
      expect(url.searchParams.has('after_delivery_id')).toBe(false)
      expect(url.searchParams.has('tasks_offset')).toBe(false)
      const c = url.searchParams.get('tasks_after_id') ?? ''
      requestedCursors.push(c)
      if (c === '0') {
        return {
          ok: true, env_scope: 'demo', hub_instance_id: 'hub-demo-2', controller_id: 'bot:resolver', agent_actor_id: 'bot:resolver',
          runs: [], pending_commands: [], worker_holds: [], pending_worker_tasks: page1Tasks,
          pending_worker_tasks_has_more: true, pending_worker_tasks_next_cursor: 50, pending_worker_tasks_total: 65,
        }
      }
      return {
        ok: true, env_scope: 'demo', hub_instance_id: 'hub-demo-2', controller_id: 'bot:resolver', agent_actor_id: 'bot:resolver',
        runs: [], pending_commands: [], worker_holds: [], pending_worker_tasks: page2Tasks,
        pending_worker_tasks_has_more: false, pending_worker_tasks_next_cursor: 65, pending_worker_tasks_total: 65,
      }
    })

    // D reconnects WITHOUT any new messages arriving!
    const recon1 = await h.controller.reconcileAfterReconnect()
    expect(requestedCursors).toEqual(['0', '50'])
    expect(recon1.caughtUp).toBeGreaterThanOrEqual(64)

    // W1 (ready workspace): claimed & dispatched strictly ONCE!
    expect(h.started.filter(id => id === d1.ticketId)).toHaveLength(1)
    expect(h.workerMcp.getInboxTask(d1.instanceKey, 'WO_TASK_R205_W1', 1)).toMatchObject({
      state: 'dispatched',
      executorTriggerId: expect.any(String),
    })
    // W3 (stopped): 0 starts!
    expect(h.started.filter(id => id === d3.ticketId)).toHaveLength(0)
    // W2 (ticketId exists, but disk workspace directory NOT created yet -> R2-10!):
    // Durably persisted in `inbox`, 0 claim_task calls, 0 model starts!
    expect(h.started.filter(id => id === d2.ticketId)).toHaveLength(0)
    expect(h.workerMcp.getInboxTask(d2.instanceKey, 'WO_TASK_R205_W2', 1)).toMatchObject({ state: 'inbox' })
    expect(h.log.mcpCalls.some(c => c.name === 'claim_task' && c.args.task_ref === 'WO_TASK_R205_W2')).toBe(false)
    // Multi-page >50 early tasks for WO-DEMO-102 all preserved (62 items > 50)!
    const early102 = h.store.get(KV.ops.earlyTasksByWo('demo|WO-DEMO-102')) ?? []
    expect(early102).toHaveLength(62)

    // Simulate FULL D RESTART between receiving W2's task and W2's workspace directory becoming ready!
    const restartedLeases = new WorkerLeaseManager(h.store, () => h.masterClient)
    const restartedMcp = new WorkerMcpSessionManager(h.store, restartedLeases)
    const restartedController = new OpsWorkOrderController({
      store: h.store, engine: h.engine, stateDir: h.dir, leases: restartedLeases, workerMcp: restartedMcp,
      archiver: h.archiver, masterClient: () => h.masterClient,
      config: () => ({ baseUrl: h.baseUrl, botToken: 'opsbot_demo_master_001', envScope: 'demo', analysisHost: 'DSH-DEMO', autoClaimPool: false, pollSeconds: 15, controlPollSeconds: 5, cleanupWorkspaceOnClose: true }),
      isTurnRunning: id => h.activeTurns.has(id),
      haltWorkerTurn: async (tid, reason) => { h.halted.push({ ticketId: tid, reason }); h.activeTurns.delete(tid) },
      killResidualJobs: async () => {},
    })

    // Now create W2's disk workspace directory and reconnect -> W2 claims ONCE & starts ONCE, W1 stays at 1 (no duplicate!)
    mkdirSync(w2Dir, { recursive: true })
    await restartedController.reconcileAfterReconnect()
    expect(h.started.filter(id => id === d1.ticketId)).toHaveLength(1)
    expect(h.started.filter(id => id === d2.ticketId)).toHaveLength(1)
    expect(restartedMcp.getInboxTask(d2.instanceKey, 'WO_TASK_R205_W2', 1)).toMatchObject({ state: 'dispatched' })

    // Mark W1's first assignment running (matching real DshExecutor.launch) and verify busy-worker deferral + post-claim crash recovery
    const firstAssign = h.store.tickets.get(d1.ticketId)!.assignments[0]!
    h.engine.assignmentStarted(d1.ticketId, firstAssign.id)

    // Busy-worker deferral (R2-05): while W1 is running active claimed task, new task stays in `inbox` until idle!
    h.tasks.set('WO_TASK_BUSY_NEXT', { state: 'queued', trigger_reason: 'direct_mention', woId: 'WO-DEMO-101', runId: 'run_r205_1' })
    await restartedController.handleControlEvent({
      seqId: 199, event: 'agent.mentioned', eventId: 'evt_busy_next', hubInstanceId: 'hub-demo-2', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: w1State.actorId, instanceId: w1State.instanceId, runId: w1State.runId,
      bindingRevision: 2, runRevision: 2, commandId: '', action: 'mentioned',
      taskRef: 'WO_TASK_BUSY_NEXT', taskRevision: 1, triggerReason: 'direct_mention', data: { text: '忙碌期间到达的任务' },
    })
    expect(restartedMcp.getInboxTask(d1.instanceKey, 'WO_TASK_BUSY_NEXT', 1)?.state).toBe('inbox')

    // Finish W1's first task & go idle -> deferred `WO_TASK_BUSY_NEXT` automatically claims & delivers ONCE!
    await restartedMcp.finishTask(d1.instanceKey, { taskRef: 'WO_TASK_R205_W1', taskRevision: 1, outcome: 'done', summary: '完成首任务' })
    h.activeTurns.delete(d1.ticketId)
    const deliveredBeforeIdle = h.delivered.filter(d => d.ticketId === d1.ticketId).length
    await restartedController.handleWorkerIdle(d1.ticketId)
    expect(restartedMcp.getInboxTask(d1.instanceKey, 'WO_TASK_BUSY_NEXT', 1)?.state).toBe('dispatched')
    expect(h.delivered.filter(d => d.ticketId === d1.ticketId)).toHaveLength(deliveredBeforeIdle + 1)

    // Simulate crash right AFTER `claim_task` (`state='claimed'`) BEFORE `deliverDirect` -> recovers on restart with 0 duplicate claims & 1 executor handoff!
    await restartedMcp.finishTask(d1.instanceKey, { taskRef: 'WO_TASK_BUSY_NEXT', taskRevision: 1, outcome: 'done', summary: '完成忙碌任务' })
    h.activeTurns.delete(d1.ticketId)
    h.tasks.set('WO_TASK_CRASH_AFTER_CLAIM', { state: 'claimed', trigger_reason: 'direct_mention', woId: 'WO-DEMO-101', runId: 'run_r205_1' })
    restartedMcp.enqueueTaskEvent(d1.instanceKey, {
      eventId: 'evt_crash_claim', taskRef: 'WO_TASK_CRASH_AFTER_CLAIM', taskRevision: 1, triggerReason: 'direct_mention',
      actorId: w1State.actorId, instanceId: w1State.instanceId, runId: w1State.runId, workOrderId: 'WO-DEMO-101',
    })
    restartedMcp.updateInboxTask(d1.instanceKey, 'WO_TASK_CRASH_AFTER_CLAIM', 1, { state: 'claimed', claimedAt: new Date().toISOString() })
    const claimCallsBefore = h.log.mcpCalls.filter(c => c.name === 'claim_task' && c.args.task_ref === 'WO_TASK_CRASH_AFTER_CLAIM').length
    const deliveredBeforeCrashRecovery = h.delivered.filter(d => d.ticketId === d1.ticketId).length
    await restartedController.processPendingInboxTasks(d1.instanceKey)
    // v1.2 Step 6: Even when `get_task.state === 'claimed'`, D MUST call `claim_task` idempotently to verify same execution session!
    expect(h.log.mcpCalls.filter(c => c.name === 'claim_task' && c.args.task_ref === 'WO_TASK_CRASH_AFTER_CLAIM')).toHaveLength(claimCallsBefore + 1)
    expect(h.delivered.filter(d => d.ticketId === d1.ticketId)).toHaveLength(deliveredBeforeCrashRecovery + 1)
    expect(restartedMcp.getInboxTask(d1.instanceKey, 'WO_TASK_CRASH_AFTER_CLAIM', 1)?.state).toBe('dispatched')
  })

  it('R2-06: v1.1 `agent.division_confirmed` (both real-time SSE and disconnected polling) shares `work.resumed` standby handler with 0 executor wakes when idle and 1 wake on valid deferred approval', async () => {
    const h = await createV11DemoHarness()
    const w1State: MockInstanceState = {
      woId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', agentId: 'ag_w1', instanceId: 'ins_r206_1',
      templateId: 'tpl_dsh', templateRevision: 2, bindingRevision: 2, runId: 'run_r206_1', runRevision: 3,
      leaseId: 'lease_r206_1', leaseRevision: 1, workerSuffix: 'W1', workerRole: 'worker', workerToken: 'opsworker_r206_w1',
      status: 'running', divisionVersion: 1, currentHold: null, holdRevision: 0, pendingRequest: null,
      catalogRevision: 'cat_r206_1', catalogItems: [orderCatalogRelease('rel_order_r206')],
    }
    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', 'R2-06 兼容恢复收敛', 'W1', {
      workerSuffix: 'W1', instanceId: 'ins_r206_1', preDispatchedLease: h.registerMockInstance(w1State),
    })

    // 1. Engineer joins -> command `agent.pause` -> Worker acks paused with ask_division=true (only commands ACK per v1.2 §4.1!)
    await h.controller.handleControlEvent({
      seqId: 201, event: 'agent.pause', eventId: 'evt_r206_pause1', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: w1State.actorId, instanceId: w1State.instanceId, runId: w1State.runId,
      bindingRevision: 2, runRevision: 4, commandId: 'cmd_r206_p1', action: 'pause', data: { reason: 'engineer_joined' },
    })
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.status).toBe('paused')
    expect(h.log.acks.some(a => a.body.status === 'paused' && a.body.ask_division === true)).toBe(true)

    // 2. Real-time compatibility `agent.division_confirmed` with NO pending task -> restores active/standby with 0 executor starts!
    await h.controller.handleControlEvent({
      seqId: 202, event: 'agent.division_confirmed', eventId: 'evt_r206_div1', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: w1State.actorId, instanceId: w1State.instanceId, runId: w1State.runId,
      bindingRevision: 2, runRevision: 5, divisionVersion: 2, commandId: '', action: 'resume', data: { division_version: 2, mode: 'chat_driven_mention_only' },
    })
    expect(h.leases.getByInstanceKey(d1.instanceKey)).toMatchObject({ status: 'active', divisionVersion: 2, runRevision: 5 })
    expect(h.started).toHaveLength(0)
    expect(h.delivered).toHaveLength(0)

    // 3. Disconnected polling resume: pause again, M transitions remote status='running', division_version=3 -> pollActiveLeaseControls restores standby with 0 executor starts!
    await h.controller.handleControlEvent({
      seqId: 203, event: 'work.paused', eventId: 'evt_r206_pause2', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: w1State.actorId, instanceId: w1State.instanceId, runId: w1State.runId,
      bindingRevision: 2, runRevision: 6, commandId: 'cmd_r206_p2', action: 'pause', data: { reason: 'engineer_joined' },
    })
    w1State.status = 'running'
    w1State.divisionVersion = 3
    w1State.runRevision = 7
    await h.controller.pollActiveLeaseControls()
    expect(h.leases.getByInstanceKey(d1.instanceKey)).toMatchObject({ status: 'active', divisionVersion: 3, runRevision: 7 })
    expect(h.started).toHaveLength(0)
    expect(h.delivered).toHaveLength(0)

    // 4. Valid deferred approval continuation task arrives -> starts strictly 1 time!
    h.tasks.set('WO_TASK_R206_APP', { state: 'queued', trigger_reason: 'machine_auth_approved', woId: 'WO-DEMO-101', runId: w1State.runId })
    await h.controller.handleControlEvent({
      seqId: 204, event: 'agent.mentioned', eventId: 'evt_r206_app', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: w1State.actorId, instanceId: w1State.instanceId, runId: w1State.runId,
      bindingRevision: 2, runRevision: 7, commandId: '', action: 'mentioned',
      taskRef: 'WO_TASK_R206_APP', taskRevision: 1, triggerReason: 'machine_auth_approved',
      machineAuth: { request_id: 'req_r206', decision: 'approved', hold_id: 'hold_r206', hold_revision: 2 }, data: {},
    })
    expect(h.started.filter(id => id === d1.ticketId)).toHaveLength(1)
  })

  it('R2-07: classifies post-send proxy drops/truncated JSON/502/503 as `unknown` (preserving original business operation_id, never op_rpc_*) and reconciles across D & T restarts with job count === 1', async () => {
    // Unit verification of R2-07 error classifier
    expect(classifySideEffectError(new OpsApiError(502, 'http_error', 'Bad Gateway'))).toMatchObject({ status: 'unknown', isUnknownAmbiguous: true })
    expect(classifySideEffectError(new OpsApiError(502, 'invalid_json_response', 'truncated JSON'))).toMatchObject({ status: 'unknown', isUnknownAmbiguous: true })
    expect(classifySideEffectError(new OpsApiError(503, 'unavailable', 'non_json_502'))).toMatchObject({ status: 'unknown', isUnknownAmbiguous: true })
    expect(classifySideEffectError(new OpsApiError(503, 'unavailable', '未配置 Agent Center 内部地址'))).toMatchObject({ status: 'unavailable', isUnknownAmbiguous: false })
    expect(classifySideEffectError(new OpsApiError(403, 'denied', 'forbidden'))).toMatchObject({ status: 'failed', terminalReason: 'failed', isUnknownAmbiguous: false })
    expect(classifySideEffectError(new TypeError('terminated'))).toMatchObject({ status: 'unknown', isUnknownAmbiguous: true })

    const h = await createV11DemoHarness()
    const w1State: MockInstanceState = {
      woId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', agentId: 'ag_w1', instanceId: 'ins_r207_1',
      templateId: 'tpl_dsh', templateRevision: 2, bindingRevision: 3, runId: 'run_r207_1', runRevision: 4,
      leaseId: 'lease_r207_1', leaseRevision: 1, workerSuffix: 'W1', workerRole: 'worker', workerToken: 'opsworker_r207_w1',
      status: 'running',
      currentHold: { hold_id: 'hold_A_r207', hold_revision: 4, machine: 'demo_A', machine_label: '模拟机台A', app_id: 'pyccd', permissions: ['READ', 'CAPTURE', 'UPLOAD'] },
      holdRevision: 4, pendingRequest: null, catalogRevision: 'cat_r207_A',
      catalogItems: [
        orderCatalogRelease('rel_order_r207'),
        { release_id: 'rel_machine_A', name: 'PyCCD A', version: '1.0', source: 'machine', machine_label: '模拟机台A', app_id: 'pyccd', permissions: ['READ', 'CAPTURE', 'UPLOAD'], tools: ['upload.files', 'ui.capture'] },
      ],
    }
    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', 'R2-07 回包丢失对账', 'W1', {
      workerSuffix: 'W1', instanceId: 'ins_r207_1', preDispatchedLease: h.registerMockInstance(w1State),
    })
    h.tasks.set('WO_TASK_R207', { state: 'queued', trigger_reason: 'worker_dispatch', woId: 'WO-DEMO-101', runId: 'run_r207_1' })
    await h.controller.handleControlEvent({
      seqId: 301, event: 'agent.mentioned', eventId: 'evt_r207', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: w1State.actorId, instanceId: w1State.instanceId, runId: w1State.runId,
      bindingRevision: 3, runRevision: 4, commandId: '', action: 'mentioned',
      taskRef: 'WO_TASK_R207', taskRevision: 1, triggerReason: 'worker_dispatch', data: {},
    })

    const signal = new AbortController().signal
    const tools = h.makeTools(d1.ticketId)

    // Independent Demo 1: Server ACCEPTS upload job (count=1), then proxy truncates response / returns 502 with proxy `op_rpc_proxy_1`
    let demo1Jobs = 0
    let demo1OpId = ''
    h.setRawMcpIntercept((ctx, res) => {
      if (ctx.toolName === 'hub_execute' && ctx.args.tool === 'upload.files') {
        demo1Jobs++
        demo1OpId = String(ctx.args.operation_id)
        h.operations.set(demo1OpId, { status: 'succeeded', receipt_id: 'rcpt_r207_demo1', result_ref: 'vault://demo1', tool: 'upload.files', release_id: 'rel_machine_A', args: {} })
        // Simulate M worker proxy returning 502 with proxy-scoped op_rpc_* (MUST NOT replace original business operation_id!)
        res.writeHead(502, { 'content-type': 'application/json' })
        res.end(JSON.stringify({ detail: { code: 'http_error', message: 'proxy stream truncated', operation_id: 'op_rpc_proxy_999' } }))
        return true
      }
      return false
    })

    await expect(tools.get('ops_hub_execute')!.execute({
      release_id: 'rel_machine_A', tool: 'upload.files', arguments: { filename: 'r207_demo1.tiff' },
    }, signal)).rejects.toThrow(/unknown/)
    expect(demo1Jobs).toBe(1)
    const rec1 = h.workerMcp.getOperationRecord(d1.instanceKey, demo1OpId)!
    expect(rec1).toMatchObject({
      operationId: demo1OpId,
      taskRef: 'WO_TASK_R207',
      machine: 'demo_A',
      status: 'unknown',
    })
    expect(rec1.requestSummary).toContain('upload.files')
    expect(h.workerMcp.getOperationRecord(d1.instanceKey, 'op_rpc_proxy_999')).toBeUndefined()

    // Restart D -> pure host reconciliation recovers `rcpt_r207_demo1` with job count === 1 and 0 model wakes!
    h.setRawMcpIntercept(undefined)
    const startsBefore = h.started.length
    const wakesBefore = h.delivered.length
    const restartedLeases1 = new WorkerLeaseManager(h.store, () => h.masterClient)
    const restartedMcp1 = new WorkerMcpSessionManager(h.store, restartedLeases1)
    const recon1 = await restartedMcp1.reconcilePendingOperations(d1.instanceKey, signal)
    expect(recon1.checked).toBe(1)
    expect(recon1.terminal).toBe(1)
    expect(restartedMcp1.getOperationRecord(d1.instanceKey, demo1OpId)).toMatchObject({ status: 'succeeded', receiptId: 'rcpt_r207_demo1' })
    expect(demo1Jobs).toBe(1)
    expect(h.started.length).toBe(startsBefore)
    expect(h.delivered.length).toBe(wakesBefore)

    // Independent Demo 2: M accepted `ui.capture` (count=1), T crashed before writeback (truncated non-JSON HTTP 200 -> unknown),
    // first lookup while T is restarting returns 503 (keeps `unknown`!), second lookup after T recovers returns `succeeded`!
    let demo2Jobs = 0
    let demo2OpId = ''
    let tRestarting = true
    h.setRawMcpIntercept((ctx, res) => {
      if (ctx.toolName === 'hub_execute' && ctx.args.tool === 'ui.capture') {
        demo2Jobs++
        demo2OpId = String(ctx.args.operation_id)
        h.operations.set(demo2OpId, { status: 'succeeded', receipt_id: 'rcpt_r207_demo2', result_ref: 'vault://demo2', tool: 'ui.capture', release_id: 'rel_machine_A', args: {} })
        res.writeHead(200, { 'content-type': 'application/json' })
        res.end('{"jsonrpc":"2.0","result":{"content":[{"type":"text","text":"{truncated')
        return true
      }
      if (ctx.toolName === 'lookup_operation' && ctx.args.operation_id === demo2OpId && tRestarting) {
        res.writeHead(503, { 'content-type': 'application/json' })
        res.end(JSON.stringify({ detail: { code: 'unavailable', message: 'Center restarting' } }))
        return true
      }
      return false
    })

    await expect(tools.get('ops_hub_execute')!.execute({
      release_id: 'rel_machine_A', tool: 'ui.capture', arguments: { idx: 9 },
    }, signal)).rejects.toThrow(/unknown/)
    expect(demo2Jobs).toBe(1)
    expect(h.workerMcp.getOperationRecord(d1.instanceKey, demo2OpId)?.status).toBe('unknown')

    // Restart D while T is still restarting -> lookup fails transiently, status MUST STAY `unknown` (never downgraded to `failed`!)
    const restartedLeases2 = new WorkerLeaseManager(h.store, () => h.masterClient)
    const restartedMcp2 = new WorkerMcpSessionManager(h.store, restartedLeases2)
    const reconDuringRestart = await restartedMcp2.reconcilePendingOperations(d1.instanceKey, signal)
    expect(reconDuringRestart.pending).toBe(1)
    expect(restartedMcp2.getOperationRecord(d1.instanceKey, demo2OpId)?.status).toBe('unknown')

    // T recovers -> next host reconcile converges cleanly to `succeeded` with job count STILL === 1!
    tRestarting = false
    const reconAfterTRecover = await restartedMcp2.reconcilePendingOperations(d1.instanceKey, signal)
    expect(reconAfterTRecover.terminal).toBe(1)
    expect(restartedMcp2.getOperationRecord(d1.instanceKey, demo2OpId)).toMatchObject({ status: 'succeeded', receiptId: 'rcpt_r207_demo2' })
    expect(demo2Jobs).toBe(1)
  })

  it('R2-03, R2-08 & R2-11: paused approve-then-revoke yields 0 wakes on resume, removing A preserves W2 hold B, and offline engineer manual revoke reconciles hold_revision on reconnect', async () => {
    const h = await createV11DemoHarness()
    const w1State: MockInstanceState = {
      woId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', agentId: 'ag_w1', instanceId: 'ins_r211_1',
      templateId: 'tpl_dsh', templateRevision: 2, bindingRevision: 2, runId: 'run_r211_1', runRevision: 3,
      leaseId: 'lease_r211_1', leaseRevision: 1, workerSuffix: 'W1', workerRole: 'worker', workerToken: 'opsworker_r211_w1',
      status: 'running',
      currentHold: { hold_id: 'hold_A_1', hold_revision: 5, machine: 'demo_A', machine_label: '模拟机台A', app_id: 'pyccd', permissions: ['READ'] },
      holdRevision: 5, pendingRequest: null, catalogRevision: 'cat_A_5',
      catalogItems: [
        orderCatalogRelease('rel_order_r211'),
        { release_id: 'rel_machine_A', name: 'PyCCD A', version: '1.0', source: 'machine', machine_label: '模拟机台A', app_id: 'pyccd', permissions: ['READ'], tools: ['app.status'] },
      ],
    }
    const w2State: MockInstanceState = {
      woId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W2', agentId: 'ag_w2', instanceId: 'ins_r211_2',
      templateId: 'tpl_dsh', templateRevision: 2, bindingRevision: 2, runId: 'run_r211_2', runRevision: 3,
      leaseId: 'lease_r211_2', leaseRevision: 1, workerSuffix: 'W2', workerRole: 'worker', workerToken: 'opsworker_r211_w2',
      status: 'running',
      currentHold: { hold_id: 'hold_B_1', hold_revision: 5, machine: 'demo_B', machine_label: '模拟机台B', app_id: 'pyccd', permissions: ['READ'] },
      holdRevision: 5, pendingRequest: null, catalogRevision: 'cat_B_5',
      catalogItems: [
        orderCatalogRelease('rel_order_r211'),
        { release_id: 'rel_machine_B', name: 'PyCCD B', version: '1.0', source: 'machine', machine_label: '模拟机台B', app_id: 'pyccd', permissions: ['READ'], tools: ['app.status'] },
      ],
    }
    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', 'R2-11 W1', 'W1', {
      workerSuffix: 'W1', instanceId: 'ins_r211_1', allowMultipleInstances: true, preDispatchedLease: h.registerMockInstance(w1State),
    })
    const d2 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', 'R2-11 W2', 'W2', {
      workerSuffix: 'W2', instanceId: 'ins_r211_2', allowMultipleInstances: true, preDispatchedLease: h.registerMockInstance(w2State),
    })
    h.leases.updateMachineHoldByKey(d1.instanceKey, { holdId: 'hold_A_1', holdRevision: 5, machine: 'demo_A', permissions: ['READ'] }, 5)
    h.leases.updateMachineHoldByKey(d2.instanceKey, { holdId: 'hold_B_1', holdRevision: 5, machine: 'demo_B', permissions: ['READ'] }, 5)

    // Populate W1 & W2 catalogs so we can verify exact invalidation
    h.tasks.set('WO_TASK_INIT_1', { state: 'queued', trigger_reason: 'worker_dispatch', woId: 'WO-DEMO-101', runId: w1State.runId })
    h.tasks.set('WO_TASK_INIT_2', { state: 'queued', trigger_reason: 'worker_dispatch', woId: 'WO-DEMO-101', runId: w2State.runId })
    await h.workerMcp.beginTask(d1.instanceKey, { taskRef: 'WO_TASK_INIT_1', taskRevision: 1 })
    await h.workerMcp.beginTask(d2.instanceKey, { taskRef: 'WO_TASK_INIT_2', taskRevision: 1 })
    expect(h.workerMcp.getCachedCatalog(d1.instanceKey)?.revision).toBe('cat_A_5')
    expect(h.workerMcp.getCachedCatalog(d2.instanceKey)?.revision).toBe('cat_B_5')

    // R2-03 + R2-08: Pause both W1 and W2 -> W1 approved during pause -> engineer revokes/removes A (`status='revoked'`) -> resume both!
    await h.controller.handleControlEvent({
      seqId: 401, event: 'work.paused', eventId: 'evt_r211_p1', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: w1State.actorId, instanceId: w1State.instanceId, runId: w1State.runId,
      bindingRevision: 2, runRevision: 4, commandId: 'cmd_r211_p1', action: 'pause', data: { reason: 'engineer_joined' },
    })
    await h.controller.handleControlEvent({
      seqId: 402, event: 'work.paused', eventId: 'evt_r211_p2', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: w2State.actorId, instanceId: w2State.instanceId, runId: w2State.runId,
      bindingRevision: 2, runRevision: 4, commandId: 'cmd_r211_p2', action: 'pause', data: { reason: 'engineer_joined' },
    })
    // Paused approval on W1 arrives then engineer revokes A (with non-active hold object `status: 'revoked'`)
    await h.controller.handleControlEvent({
      seqId: 403, event: 'agent.mentioned', eventId: 'evt_r211_paused_app', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: w1State.actorId, instanceId: w1State.instanceId, runId: w1State.runId,
      bindingRevision: 2, runRevision: 4, commandId: '', action: 'mentioned',
      taskRef: 'WO_TASK_REVOKED_A', taskRevision: 1, triggerReason: 'machine_auth_approved',
      machineAuth: { request_id: 'req_A_rev', decision: 'approved', hold_id: 'hold_A_1', hold_revision: 5 }, data: {},
    })
    await h.controller.handleControlEvent({
      seqId: 404, event: 'machine.hold_changed', eventId: 'evt_r211_revoke_A', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: w1State.actorId, instanceId: w1State.instanceId, runId: w1State.runId,
      bindingRevision: 2, runRevision: 4, holdId: null, holdRevision: 6, commandId: '', action: 'hold_changed',
      data: { hold: { hold_id: 'hold_A_1', status: 'revoked' }, reason: 'engineer_manual_revoke' },
    })
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.activeHold).toBeNull()
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.holdRevision).toBe(6)
    expect(h.workerMcp.getCachedCatalog(d1.instanceKey)).toBeUndefined()
    // W2 hold B completely unaffected by removing A!
    expect(h.leases.getByInstanceKey(d2.instanceKey)!.activeHold?.holdId).toBe('hold_B_1')

    // Resume both -> W1 gets 0 wakes; W2 gets 1 valid B continuation wake and keeps hold B!
    await h.controller.handleControlEvent({
      seqId: 405, event: 'work.resumed', eventId: 'evt_r211_res1', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: w1State.actorId, instanceId: w1State.instanceId, runId: w1State.runId,
      bindingRevision: 2, runRevision: 5, commandId: '', action: 'resumed', data: {},
    })
    await h.controller.handleControlEvent({
      seqId: 406, event: 'work.resumed', eventId: 'evt_r211_res2', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: w2State.actorId, instanceId: w2State.instanceId, runId: w2State.runId,
      bindingRevision: 2, runRevision: 5, commandId: '', action: 'resumed', data: {},
    })
    expect(h.started.filter(id => id === d1.ticketId)).toHaveLength(0)

    h.leases.updateControlStateByKey(d2.instanceKey, { activeTaskState: 'waiting_approval' })
    h.tasks.set('WO_TASK_B_CONT', { state: 'queued', trigger_reason: 'machine_auth_approved', woId: 'WO-DEMO-101', runId: w2State.runId })
    await h.controller.handleControlEvent({
      seqId: 407, event: 'agent.mentioned', eventId: 'evt_r211_b_cont', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: w2State.actorId, instanceId: w2State.instanceId, runId: w2State.runId,
      bindingRevision: 2, runRevision: 5, commandId: '', action: 'mentioned',
      taskRef: 'WO_TASK_B_CONT', taskRevision: 1, triggerReason: 'machine_auth_approved',
      machineAuth: { request_id: 'req_B_cont', decision: 'approved', hold_id: 'hold_B_1', hold_revision: 5 }, data: {},
    })
    expect(h.started.filter(id => id === d2.ticketId)).toHaveLength(1)
    expect(h.workerMcp.getCachedCatalog(d2.instanceKey)?.items.some(i => i.release_id === 'rel_machine_B')).toBe(true)

    // R2-11 Offline manual revoke on W2: engineer revokes hold_B_1 while D is offline -> reconnect syncs `/machine-auth/status` -> clears B hold & catalog with 0 wakes!
    w2State.status = 'running'
    w2State.currentHold = null
    w2State.holdRevision = 7
    h.setMachineAuthStatusHandler((_woId, tok) => {
      if (tok === w2State.workerToken) {
        return {
          ok: true,
          data: {
            revision: 7,
            holds: [{ hold_id: 'hold_B_1', run_id: w2State.runId, actor_id: w2State.actorId, status: 'revoked', hold_revision: 7 }],
            requests: [],
          },
        }
      }
      return { ok: true, data: { revision: 6, holds: [], requests: [] } }
    })
    const startsBeforeReconnect = h.started.length
    const wakesBeforeReconnect = h.delivered.length
    await h.controller.reconcileAfterReconnect()
    expect(h.leases.getByInstanceKey(d2.instanceKey)!.activeHold).toBeNull()
    expect(h.leases.getByInstanceKey(d2.instanceKey)!.holdRevision).toBe(7)
    expect(h.workerMcp.getCachedCatalog(d2.instanceKey)).toBeUndefined()
    expect(h.started.length).toBe(startsBeforeReconnect)
    expect(h.delivered.length).toBe(wakesBeforeReconnect)
  })

  it('R2-12 & R2-13: sends explicit `initial_task` (invite with title -> false/0 tasks, explicit task -> true/1 task), normalizes int/str cursors, pages >20 messages to locate trigger #25, and loads only delta #26 on consecutive @', async () => {
    expect(normalizeContextCursor(20)).toBe('20')
    expect(normalizeContextCursor('20')).toBe('20')
    expect(normalizeContextCursor(0)).toBeUndefined()
    expect(normalizeContextCursor('')).toBeUndefined()

    const h = await createV11DemoHarness()
    const dispatchedBodies: Array<Record<string, unknown>> = []
    let dispSeq = 0
    const createdStates = new Map<string, MockInstanceState>()
    h.setDispatchHandler((woId, body) => {
      dispatchedBodies.push(body)
      dispSeq++
      const suffix = String(body.worker_suffix || `W${dispSeq}`)
      const st: MockInstanceState = {
        woId, actorId: `worker:${woId}:${suffix}`, agentId: `ag_${dispSeq}`, instanceId: `ins_r212_${dispSeq}`,
        templateId: 'tpl_dsh', templateRevision: 1, bindingRevision: 1, runId: `run_r212_${dispSeq}`, runRevision: 1,
        leaseId: `lease_r212_${dispSeq}`, leaseRevision: 1, workerSuffix: suffix, workerRole: 'worker',
        workerToken: `opsworker_r212_${dispSeq}`, status: 'running', currentHold: null, holdRevision: 0,
        pendingRequest: null, catalogRevision: `cat_r212_${dispSeq}`, catalogItems: [orderCatalogRelease(`rel_order_${dispSeq}`)],
      }
      createdStates.set(st.instanceId, st)
      return h.registerMockInstance(st)
    })

    // R2-12 case 1: `agent.invited` carrying a non-empty `issue_title` MUST send `initial_task: false, task_scope: ""` -> 0 tasks!
    await h.controller.handleControlEvent({
      seqId: 501, event: 'agent.invited', eventId: 'evt_r212_inv', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', runId: '', commandId: '', action: 'invited',
      data: { issue_title: '卷绕机 007 图像误报（仅邀请待命）', worker_suffix: 'W1' },
    })
    expect(dispatchedBodies[0]).toMatchObject({ initial_task: false, task_scope: '' })
    expect(h.started).toHaveLength(0)

    // R2-12 case 2: Explicit dispatch WITH task_scope & initialTask: true sends `initial_task: true`!
    const d2 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-102', '模切机 012 异常', '排查', {
      workerSuffix: 'W1', taskScope: '拉取模切机 012 最新日志并定位误判原因', initialTask: true,
    })
    expect(dispatchedBodies[1]).toMatchObject({ initial_task: true, task_scope: '拉取模切机 012 最新日志并定位误判原因' })

    // R2-13: Seed 25 messages (`seq=1..25`) on WO-DEMO-102; M returns integer `next_cursor=20` (has_more=true) then `next_cursor=25` (has_more=false)
    const msgs: Array<Record<string, unknown>> = []
    for (let i = 1; i <= 24; i++) {
      msgs.push({ msg_id: `msg-${i}`, seq: i, sender_type: 'human', sender_id: 'human:eng1', sender_name: '张工', text: `历史讨论消息 #${i}` })
    }
    msgs.push({ msg_id: 'msg-25', seq: 25, sender_type: 'human', sender_id: 'human:eng1', sender_name: '张工', text: '@Worker 请重点核查第 25 条提问：极耳左偏 0.8mm 根因' })
    h.contextMessagesByWo.set('WO-DEMO-102', msgs)

    const st2 = createdStates.get(d2.instanceId)!
    h.tasks.set('WO_TASK_R213_1', { state: 'queued', trigger_reason: 'direct_mention', woId: 'WO-DEMO-102', runId: st2.runId })
    h.taskMetaByRef.set('WO_TASK_R213_1', { trigger_message_id: 'msg-25', trigger_seq: 25 })

    // Event intentionally carries NO `data.text` (like real `worker.ready` notification!) -> D MUST page `get_context` to find `msg-25`!
    await h.controller.handleControlEvent({
      seqId: 502, event: 'agent.mentioned', eventId: 'evt_r213_1', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-102', actorId: st2.actorId, instanceId: st2.instanceId, runId: st2.runId,
      bindingRevision: 1, runRevision: 1, commandId: '', action: 'mentioned',
      taskRef: 'WO_TASK_R213_1', taskRevision: 1, triggerReason: 'direct_mention', data: { message_id: 'msg-25' },
    })

    const ctxCallsTurn1 = h.log.mcpCalls.filter(c => c.name === 'get_context' && c.args.task_ref === 'WO_TASK_R213_1')
    expect(ctxCallsTurn1).toHaveLength(2)
    expect(ctxCallsTurn1[0]!.args.known_cursor).toBeUndefined()
    expect(ctxCallsTurn1[1]!.args.known_cursor).toBe('20')
    expect(h.workerMcp.getContextCursor(d2.instanceKey)).toBe('25')
    expect(h.store.get(KV.ops.contextCursorByInstance(d2.instanceKey))).toBe('25')

    // Model trigger prompt MUST contain question #25!
    const t2Triggers = h.store.tickets.get(d2.ticketId)!.inputs
      .filter(i => i.kind === 'trigger')
      .map(i => h.store.triggers.get(i.triggerId)?.text ?? '')
    expect(t2Triggers.at(-1)).toContain('msg-25')
    expect(t2Triggers.at(-1)).toContain('极耳左偏 0.8mm 根因')

    // Consecutive @ on #26 (even across a simulated D restart!): MUST send `known_cursor='25'` and load ONLY 1 page (#26), NOT full 1..25 history!
    await h.workerMcp.finishTask(d2.instanceKey, { taskRef: 'WO_TASK_R213_1', taskRevision: 1, outcome: 'done', summary: '已答复 #25' })
    h.activeTurns.delete(d2.ticketId)
    msgs.push({ msg_id: 'msg-26', seq: 26, sender_type: 'human', sender_id: 'human:eng1', sender_name: '张工', text: '@Worker 第 26 条追问：确认补偿阈值是否改为 0.5mm' })
    h.tasks.set('WO_TASK_R213_2', { state: 'queued', trigger_reason: 'direct_mention', woId: 'WO-DEMO-102', runId: st2.runId })
    h.taskMetaByRef.set('WO_TASK_R213_2', { trigger_message_id: 'msg-26', trigger_seq: 26 })

    // Fresh managers on same SQLite store (simulating restart) reload persisted cursor `'25'`!
    const restartedLeases = new WorkerLeaseManager(h.store, () => h.masterClient)
    const restartedMcp = new WorkerMcpSessionManager(h.store, restartedLeases)
    const restartedController = new OpsWorkOrderController({
      store: h.store, engine: h.engine, stateDir: h.dir, leases: restartedLeases, workerMcp: restartedMcp,
      archiver: h.archiver, masterClient: () => h.masterClient,
      config: () => ({ baseUrl: h.baseUrl, botToken: 'opsbot_demo_master_001', envScope: 'demo', analysisHost: 'DSH-DEMO', autoClaimPool: false, pollSeconds: 15, controlPollSeconds: 5, cleanupWorkspaceOnClose: true }),
      isTurnRunning: id => h.activeTurns.has(id),
      haltWorkerTurn: async (tid, reason) => { h.halted.push({ ticketId: tid, reason }); h.activeTurns.delete(tid) },
      killResidualJobs: async () => {},
    })

    await restartedController.handleControlEvent({
      seqId: 503, event: 'agent.mentioned', eventId: 'evt_r213_2', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-102', actorId: st2.actorId, instanceId: st2.instanceId, runId: st2.runId,
      bindingRevision: 1, runRevision: 1, commandId: '', action: 'mentioned',
      taskRef: 'WO_TASK_R213_2', taskRevision: 1, triggerReason: 'direct_mention', data: { message_id: 'msg-26' },
    })

    const ctxCallsTurn2 = h.log.mcpCalls.filter(c => c.name === 'get_context' && c.args.task_ref === 'WO_TASK_R213_2')
    expect(ctxCallsTurn2).toHaveLength(1)
    expect(ctxCallsTurn2[0]!.args.known_cursor).toBe('25')
    expect(restartedMcp.getContextCursor(d2.instanceKey)).toBe('26')
    const latestPrompt = h.store.tickets.get(d2.ticketId)!.inputs
      .filter(i => i.kind === 'trigger')
      .map(i => h.store.triggers.get(i.triggerId)?.text ?? '')
      .at(-1)!
    expect(latestPrompt).toContain('msg-26')
    expect(latestPrompt).toContain('补偿阈值是否改为 0.5mm')
    expect(latestPrompt).not.toContain('历史讨论消息 #1')
  })

  it('R2-05 & R2-06 real HTTP SSE transport: master receives real SSE frames over loopback TCP, persists inbox before advancing lastEventId, and catches up pending_worker_tasks on reconnect/hub reset', async () => {
    const h = await createV11DemoHarness()
    const w1State: MockInstanceState = {
      woId: 'WO-DEMO-101', actorId: 'worker:WO-DEMO-101:W1', agentId: 'ag_w1', instanceId: 'ins_sse_1',
      templateId: 'tpl_dsh', templateRevision: 2, bindingRevision: 2, runId: 'run_sse_1', runRevision: 2,
      leaseId: 'lease_sse_1', leaseRevision: 1, workerSuffix: 'W1', workerRole: 'worker', workerToken: 'opsworker_sse_w1',
      status: 'running', currentHold: null, holdRevision: 0, pendingRequest: null, catalogRevision: 'cat_sse_1',
      catalogItems: [orderCatalogRelease('rel_order_sse')],
    }
    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-101', 'R2 SSE 真收件链路', 'W1', {
      workerSuffix: 'W1', instanceId: 'ins_sse_1', preDispatchedLease: h.registerMockInstance(w1State),
    })

    h.tasks.set('WO_TASK_SSE_1', { state: 'queued', trigger_reason: 'worker_dispatch', woId: 'WO-DEMO-101', runId: 'run_sse_1' })
    h.tasks.set('WO_TASK_SSE_CATCHUP', { state: 'queued', trigger_reason: 'direct_mention', woId: 'WO-DEMO-101', runId: 'run_sse_1' })

    const orderTrace: string[] = []
    let sseConnCount = 0
    h.setSseStreamHandler((_url, res) => {
      sseConnCount++
      res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache' })
      if (sseConnCount === 1) {
        // Real SSE stream 1: connected -> agent.mentioned(WO_TASK_SSE_1) -> work.paused -> compatibility agent.division_confirmed(no task!)
        res.write(`event: connected\ndata: ${JSON.stringify({ env_scope: 'demo', hub_instance_id: 'hub-sse-1' })}\n\n`)
        res.write(`id: 10\nevent: agent.mentioned\ndata: ${JSON.stringify({
          env_scope: 'demo', hub_instance_id: 'hub-sse-1', event_id: 'evt_sse_1', work_order_id: 'WO-DEMO-101',
          actor_id: w1State.actorId, target_worker_id: w1State.actorId, instance_id: w1State.instanceId, run_id: w1State.runId,
          binding_revision: 2, run_revision: 2, task_ref: 'WO_TASK_SSE_1', revision: 1, trigger_reason: 'worker_dispatch',
        })}\n\n`)
        res.write(`id: 11\nevent: work.paused\ndata: ${JSON.stringify({
          env_scope: 'demo', hub_instance_id: 'hub-sse-1', event_id: 'evt_sse_pause', work_order_id: 'WO-DEMO-101',
          actor_id: w1State.actorId, instance_id: w1State.instanceId, run_id: w1State.runId, binding_revision: 2, run_revision: 3, command_id: 'cmd_sse_p',
        })}\n\n`)
        res.write(`id: 12\nevent: agent.division_confirmed\ndata: ${JSON.stringify({
          env_scope: 'demo', hub_instance_id: 'hub-sse-1', event_id: 'evt_sse_div', work_order_id: 'WO-DEMO-101',
          actor_id: w1State.actorId, instance_id: w1State.instanceId, run_id: w1State.runId, binding_revision: 2, run_revision: 4, division_version: 2, action: 'resume',
        })}\n\n`)
        res.end()
        return
      }
      // Real SSE stream 2 after M hub restart (`hub_instance_id` changed -> triggers catch-up!)
      res.write(`event: connected\ndata: ${JSON.stringify({ env_scope: 'demo', hub_instance_id: 'hub-sse-2' })}\n\n`)
      res.end()
    })

    const ac = new AbortController()
    await h.masterClient.streamAgentEvents(0, ac.signal, async ev => {
      if (ev.event === 'connected') {
        h.store.set(KV.ops.lastHubInstanceId, ev.hubInstanceId)
        return
      }
      await h.controller.handleControlEvent(ev, ac.signal)
      if (ev.event === 'agent.mentioned') {
        const inboxRow = h.workerMcp.getInboxTask(d1.instanceKey, 'WO_TASK_SSE_1', 1)
        orderTrace.push(`inbox:${inboxRow?.state ?? 'missing'}:before_cursor:${h.store.get(KV.ops.lastEventId) ?? 0}`)
      }
      if (ev.seqId > 0) h.store.set(KV.ops.lastEventId, ev.seqId)
    })

    // Inbox persisted & dispatched BEFORE lastEventId advanced; paused + compatibility agent.division_confirmed caused 0 extra wakes!
    expect(orderTrace).toEqual(['inbox:dispatched:before_cursor:0'])
    expect(h.store.get(KV.ops.lastEventId)).toBe(12)
    expect(h.started.filter(id => id === d1.ticketId)).toHaveLength(1)
    expect(h.delivered).toHaveLength(0)
    expect(h.leases.getByInstanceKey(d1.instanceKey)).toMatchObject({ status: 'active', divisionVersion: 2, runRevision: 4 })

    // Simulate M restart + offline task queued in `pending_worker_tasks` -> SSE stream 2 sees new `hub_instance_id` and catches up!
    await h.workerMcp.finishTask(d1.instanceKey, { taskRef: 'WO_TASK_SSE_1', taskRevision: 1, outcome: 'done', summary: 'done' })
    const assign1 = h.store.tickets.get(d1.ticketId)!.assignments[0]!
    h.engine.assignmentStarted(d1.ticketId, assign1.id)
    const undel1 = [...(h.store.tickets.get(d1.ticketId)?.undelivered ?? [])]
    if (undel1.length) h.engine.inputsDelivered(d1.ticketId, assign1.id, undel1)
    h.activeTurns.delete(d1.ticketId)
    const deliveredBeforeCatchup = h.delivered.filter(d => d.ticketId === d1.ticketId).length
    w1State.status = 'running'
    w1State.divisionVersion = 2
    w1State.runRevision = 4
    h.setMasterControlStateHandler(() => ({
      ok: true, env_scope: 'demo', hub_instance_id: 'hub-sse-2', agent_actor_id: 'bot:resolver',
      runs: [], pending_commands: [],
      pending_worker_tasks: [{
        delivery_id: 'del_sse_2', event_id: 'evt_sse_catchup', env_scope: 'demo', work_order_id: 'WO-DEMO-101',
        actor_id: w1State.actorId, target_worker_id: w1State.actorId, instance_id: w1State.instanceId, run_id: w1State.runId,
        binding_revision: 2, run_revision: 4, task_ref: 'WO_TASK_SSE_CATCHUP', revision: 1, trigger_reason: 'direct_mention',
      }],
    }))

    await h.masterClient.streamAgentEvents(12, ac.signal, async ev => {
      if (ev.event === 'connected') {
        const prevHub = h.store.get(KV.ops.lastHubInstanceId)
        if (ev.hubInstanceId && prevHub && prevHub !== ev.hubInstanceId) {
          h.store.set(KV.ops.lastEventId, 0)
          h.store.set(KV.ops.lastHubInstanceId, ev.hubInstanceId)
          await h.controller.reconcileAfterReconnect(ac.signal)
        }
      }
    })

    expect(h.store.get(KV.ops.lastEventId)).toBe(0)
    expect(h.workerMcp.getInboxTask(d1.instanceKey, 'WO_TASK_SSE_CATCHUP', 1)?.state).toBe('dispatched')
    expect(h.delivered.filter(d => d.ticketId === d1.ticketId)).toHaveLength(deliveredBeforeCatchup + 1)
  })
})
