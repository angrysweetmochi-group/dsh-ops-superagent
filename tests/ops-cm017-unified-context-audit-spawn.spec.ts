/**
 * CM-017 Regression Suite:
 * 1. Single persistent continuous DSH Session per cloud Worker (`pool-worker-<pool_worker_id>`):
 *    - Seamless continuity across `WO-A -> live_dm -> roam -> order_stale_audit -> WO-A -> WO-B`
 *    - One-time lossless legacy `worker-*` + `memory.md` seed migration (never duplicated)
 *    - `[SCENE_SWITCH: from -> to]` headers on scene/order transitions (never spammed within same order)
 *    - Lifecycle invariant: closing a work order or finishing DM/roam/audit NEVER archives or destroys `pool-worker-*`
 *    - Cross-order archive isolation via `seqRanges`: `ContextArchiver` exports ONLY target order's turns
 * 2. Dynamic hot-swap tool sandbox enforcement across all 4 scenes + idle unarmed lock:
 *    - `work_order`: scoped order tools + Shell/FS/CUA/F2/Browser
 *    - `admin_dm`: ONLY T `rel_roam_*` DM tools (ZERO order write, Shell, FS, CUA, F2, web_search, browser, DesktopWorkstationLock)
 *    - `roam`: T `rel_roam_*` + `web_search` + isolated headless browser (ZERO Shell, FS, CUA, F2, order write, file_upload)
 *    - `order_stale_audit`: strictly `[roam_get_context, roam_read_order, roam_send_dm, roam_finish]` (ZERO web_search, browser, Tieba post/reply/naming, Shell/FS/CUA/F2)
 * 3. Per-Worker serial mutex & STCP live-stream strict routing:
 *    - Rejects concurrent `roam.wake` while mid-turn (`agent_busy`)
 *    - Rejects concurrent `work_order` scene switch while DM/roam/audit active (`PoolWorkerSceneBusyError`)
 *    - Zero STCP cross-stream leakage between `wo:{wo_id}:worker:{actor_id}` and `roam:{roam_id}`
 * 4. Mechanism 3 Silent Order Stale Audit (`order_stale_audit` / `roam_audit_*`):
 *    - Dedicated audit System Prompt / Wake Prompt / Remind Prompt (zero Tieba templates)
 *    - Full 4-step read -> judge -> `roam_send_dm` -> `roam_finish` loop & natural idle fallback
 * 5. `worker_pool.spawn_idle` auto-scale:
 *    - Spawns 1 new `idle` Worker + immediate `worker_pool.sync` + returns `{ ok: true, status: 'spawning', pool_worker_id }`
 *    - Deduplicates replay & ignores stale backlog
 *    - Enforces configurable soft cap returning `{ ok: false, code: 'pool_cap_reached' }`
 */
import { existsSync, mkdirSync, mkdtempSync, rmSync } from 'node:fs'
import { createServer, type ServerResponse } from 'node:http'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { z } from 'zod'
import { PoolWorkerSceneBusyError, Sessions } from '../src/app/sessions.ts'
import { Store } from '../src/app/store.ts'
import { roamSessionTools } from '../src/app/tools/roam.ts'
import { tool } from '../src/app/tools/tool.ts'
import { Engine, key, type Policy, type SourceScope, type Ticket } from '../src/core/index.ts'
import { ticketExecution, workerSessionId } from '../src/executor/dsh.ts'
import { KV } from '../src/kv.ts'
import { OpsApiClient } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager } from '../src/ops/leases.ts'
import {
  DshLiveStreamService,
  makeAgentStreamKey,
  makeRoamStreamKey,
  makeWorkerStreamKey,
  parseAgentStreamKey,
} from '../src/ops/live-stream.ts'
import { AUDIT_ALLOWED_ROAM_TOOLS, resolveRoamSceneKind, RoamRunner } from '../src/ops/roam.ts'
import { WorkerMemoryExtractor } from '../src/ops/worker-memory.ts'
import { poolWorkerIdOfSession, poolWorkerSessionId, WorkerPoolManager } from '../src/ops/worker-pool.ts'
import { OpsWorkOrderController, type OpsSourceConfig } from '../src/sources/ops.ts'

const cleanups: Array<() => Promise<void> | void> = []

afterEach(async () => {
  for (const fn of cleanups.splice(0).reverse()) {
    await fn()
  }
})

function sendJson(res: ServerResponse, status: number, body: unknown) {
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8' })
  res.end(JSON.stringify(body))
}

interface FakeAgentHandle {
  readonly id: string
  status: 'idle' | 'running'
  readonly session: {
    id: string
    header: { agentPreset: string; parentSession?: string }
    snapshotEvents: () => Array<Record<string, unknown>>
  }
  readonly inbox: {
    nextTurn: unknown[]
    nextStep: unknown[]
    remove: () => boolean
  }
  readonly events: Array<Record<string, unknown>>
  readonly deliveredPrompts: Array<{ mode: string; text: string; injectSummary?: string }>
  readonly registeredTools: Map<string, { name: string; execute: (args: unknown, exec: { signal: AbortSignal }) => Promise<unknown> }>
  readonly restrictedSets: Set<string>[]
  readonly guards: Array<(exec: { name: string; arguments: unknown }) => string | undefined>
  readonly promptSections: Map<string, () => string>
  readonly registeredSkills: Map<string, string>
  permissionPreset: string
  cancelledCount: number
  readonly ctx: Record<string, unknown>
  cancel: () => void
  whenIdle: () => Promise<void>
  send: (msg: { content: Array<{ type: string; text?: string }> }, target: string, wakeup: boolean) => void
  followup: (msg: { content: Array<{ type: string; text?: string }> }) => void
  steer: (msg: { content: Array<{ type: string; text?: string }> }) => void
  inject: (msg: { content: Array<{ type: string; text?: string }> }) => void
}

function createFakeDshContext(parentTools: readonly string[]) {
  const agents = new Map<string, FakeAgentHandle>()
  const workspaces = new Map<string, { id: string; path: string; sessionIds: string[] }>()
  const archivedSessions = new Set<string>()
  const listeners = new Map<string, Array<(...args: unknown[]) => unknown>>()
  const createCalls: Array<{ sessionId: string; cwd: string }> = []
  let seqCounter = 0

  const emit = (event: string, ...args: unknown[]) => {
    for (const fn of listeners.get(event) ?? []) {
      fn(...args)
    }
  }

  const makeAgent = (sessionId: string): FakeAgentHandle => {
    const events: Array<Record<string, unknown>> = []
    const deliveredPrompts: Array<{ mode: string; text: string; injectSummary?: string }> = []
    const registeredTools = new Map<string, { name: string; execute: (args: unknown, exec: { signal: AbortSignal }) => Promise<unknown> }>()
    const restrictedSets: Set<string>[] = []
    const guards: Array<(exec: { name: string; arguments: unknown }) => string | undefined> = []
    const promptSections = new Map<string, () => string>()
    const registeredSkills = new Map<string, string>()

    const recordMessage = (mode: string, msg: { content?: Array<{ type: string; text?: string }>; id?: string; source?: unknown }) => {
      const text = (msg.content ?? []).map(b => b.text ?? '').join('\n')
      deliveredPrompts.push({ mode, text })
      seqCounter += 1
      events.push({
        type: 'user/message',
        seq: seqCounter,
        time: Date.now(),
        data: { id: msg.id ?? `msg_${seqCounter}`, role: 'user', content: [{ type: 'text', text }], source: msg.source },
      })
    }

    const agent: FakeAgentHandle = {
      id: sessionId,
      status: 'idle',
      events,
      deliveredPrompts,
      registeredTools,
      restrictedSets,
      guards,
      promptSections,
      registeredSkills,
      permissionPreset: 'default',
      cancelledCount: 0,
      session: {
        id: sessionId,
        header: { agentPreset: 'dsh-ops-superagent-worker' },
        snapshotEvents: () => events,
      },
      inbox: {
        nextTurn: [],
        nextStep: [],
        remove: () => false,
      },
      cancel: () => {
        agent.cancelledCount += 1
        agent.status = 'idle'
      },
      whenIdle: async () => {},
      send: (msg, target, wakeup) => {
        recordMessage(wakeup ? target : 'inject', msg)
      },
      followup: msg => recordMessage('followup', msg),
      steer: msg => recordMessage('steer', msg),
      inject: msg => recordMessage('inject', msg),
      ctx: {
        systemPrompt: {
          section: (def: { name: string; text: (ctx: { signal?: AbortSignal }) => string }) => {
            promptSections.set(def.name, () => def.text({}))
            return () => { promptSections.delete(def.name) }
          },
        },
        inject: (_deps: string[], fn: (scope: unknown) => void) => {
          const scope = {
            skills: {
              register: (sk: { name: string; content: string }) => {
                registeredSkills.set(sk.name, sk.content)
                return () => { registeredSkills.delete(sk.name) }
              },
            },
          }
          fn(scope)
          return {
            await: async () => {},
            dispose: async () => { registeredSkills.clear() },
          }
        },
        tools: {
          getAll: () => parentTools.map(name => ({ name })),
          get: (name: string) => (parentTools.includes(name) ? { name } : undefined),
          restrict: ({ deny }: { deny?: string[] }) => {
            const set = new Set(deny ?? [])
            restrictedSets.push(set)
            return () => {
              const idx = restrictedSets.indexOf(set)
              if (idx >= 0) restrictedSets.splice(idx, 1)
            }
          },
          register: (def: { name: string; execute: (args: unknown, exec: { signal: AbortSignal }) => Promise<unknown> }) => {
            if (registeredTools.has(def.name)) {
              throw new Error(`Duplicate tool registration on same agent: ${def.name}`)
            }
            registeredTools.set(def.name, def)
            return () => { registeredTools.delete(def.name) }
          },
          guard: (fn: (exec: { name: string; arguments: unknown }) => string | undefined) => {
            guards.push(fn)
            return () => {
              const idx = guards.indexOf(fn)
              if (idx >= 0) guards.splice(idx, 1)
            }
          },
        },
        on: () => () => {},
      },
    }
    return agent
  }

  const ctx = {
    logger: { info: () => {}, warn: () => {} },
    get: () => undefined,
    on: (ev: string, fn: (...args: unknown[]) => unknown) => {
      const list = listeners.get(ev) ?? []
      list.push(fn)
      listeners.set(ev, list)
      return () => {
        const idx = list.indexOf(fn)
        if (idx >= 0) list.splice(idx, 1)
      }
    },
    inject: () => ({ dispose: async () => {} }),
    agents: {
      get: (id: string) => agents.get(id),
      list: () => [...agents.values()],
    },
    workspaceRegistry: {
      get archivedSessionIds() { return [...archivedSessions] },
      create: async (cwd: string) => {
        const id = `ws_${workspaces.size + 1}`
        const ws = { id, path: cwd, sessionIds: [] as string[] }
        workspaces.set(id, ws)
        return ws
      },
      archiveSession: async (sid: string) => {
        archivedSessions.add(sid)
      },
      unarchiveSession: async (sid: string) => {
        archivedSessions.delete(sid)
      },
      list: () => [...workspaces.values()],
    },
    sessionController: {
      resolveAgent: async (id: string) => {
        const found = agents.get(id)
        return found ? { agent: found } : { error: { code: 'session/not-found' } }
      },
      create: async ({ sessionId, workspaceId }: { sessionId: string; workspaceId: string }) => {
        const ws = workspaces.get(workspaceId)
        createCalls.push({ sessionId, cwd: ws?.path ?? '' })
        const ag = makeAgent(sessionId)
        agents.set(sessionId, ag)
        ws?.sessionIds.push(sessionId)
        await Promise.all((listeners.get('agent/created') ?? []).map(fn => fn({ agent: ag })))
      },
      rename: async () => {},
    },
    permissionPresets: {
      set: (session: { id: string }, preset: string) => {
        const ag = agents.get(session.id)
        if (ag) ag.permissionPreset = preset
      },
    },
    sessionPersistence: {
      list: async () => [...agents.values()].map(a => ({ header: { id: a.id } })),
      flush: async () => {},
      open: async (id: string) => ({
        read: async (offset: number, limit: number) => ({
          events: (agents.get(id)?.events ?? []).slice(offset, offset + limit),
        }),
        [Symbol.asyncDispose]: async () => {},
      }),
    },
  }

  const isToolDenied = (agent: FakeAgentHandle, name: string): boolean => {
    if (agent.restrictedSets.some(set => set.has(name))) return true
    return agent.guards.some(g => g({ name, arguments: {} }) !== undefined)
  }

  const guardReason = (agent: FakeAgentHandle, name: string): string | undefined => {
    for (const g of agent.guards) {
      const r = g({ name, arguments: {} })
      if (r !== undefined) return r
    }
    return undefined
  }

  const appendAssistantTurn = (agent: FakeAgentHandle, text: string) => {
    seqCounter += 1
    const ev = {
      type: 'assistant/message',
      seq: seqCounter,
      time: Date.now(),
      data: { message: { role: 'assistant', content: [{ type: 'text', text }] } },
    }
    agent.events.push(ev)
    emit('session/event', agent.session, ev)
    return ev
  }

  return {
    ctx,
    agents,
    archivedSessions,
    createCalls,
    emit,
    isToolDenied,
    guardReason,
    appendAssistantTurn,
    nextSeq: () => ++seqCounter,
  }
}

const ALL_PARENT_HOST_TOOLS = [
  'pwsh',
  'bash',
  'read_file',
  'write_file',
  'edit_file',
  'cua_run_code',
  'f2_discover',
  'f2_call',
  'subagent',
  'web_search',
  'web_fetch',
  'mcp__playwright-mcp__browser_navigate',
  'mcp__playwright-mcp__browser_snapshot',
  'mcp__playwright-mcp__browser_file_upload',
] as const

async function createMockTServer(opts: {
  roamToolsByTask?: (taskRef: string) => string[]
  roamContextByTask?: (taskRef: string) => Record<string, unknown>
  onExecute?: (tool: string, args: Record<string, unknown>, taskRef: string) => Record<string, unknown> | undefined
  onFinish?: (taskRef: string, outcome: string) => void
  onSyncPool?: (body: Record<string, unknown>) => void
  onSpawnAck?: (body: Record<string, unknown>) => void
} = {}) {
  const syncPayloads: Array<Record<string, unknown>> = []
  const spawnAcks: Array<Record<string, unknown>> = []
  const executedTools: Array<{ taskRef: string; tool: string; args: Record<string, unknown> }> = []
  const finishedTasks: Array<{ taskRef: string; outcome: string }> = []
  const statusReports: Array<Record<string, unknown>> = []

  const srv = createServer(async (req, res) => {
    const chunks: Buffer[] = []
    for await (const ch of req) chunks.push(ch as Buffer)
    const raw = Buffer.concat(chunks).toString('utf8')
    const body = raw ? (JSON.parse(raw) as Record<string, unknown>) : {}
    const u = new URL(req.url ?? '/', 'http://127.0.0.1')

    if (u.pathname.endsWith('/org/worker-pool/sync')) {
      syncPayloads.push(body)
      opts.onSyncPool?.(body)
      const workers = Array.isArray(body.workers) ? (body.workers as Array<Record<string, unknown>>) : []
      return sendJson(res, 200, {
        ok: true,
        profiles: workers.map(w => ({
          profile_id: w.pool_worker_id,
          default_code: w.default_code,
          pool_state: w.status,
          current_work_order_id: w.current_work_order_id ?? '',
        })),
      })
    }

    if (
      u.pathname === '/personal-assistant/center/v1/org/worker-pool/spawn-idle-result'
      || u.pathname === '/personal-assistant/center/v1/org/worker-pool/spawn-result'
      || u.pathname === '/personal-assistant/center/v1/org/worker-pool/spawn_idle_result'
    ) {
      spawnAcks.push({ ...body, _path: u.pathname })
      opts.onSpawnAck?.(body)
      return sendJson(res, 200, { ok: true })
    }

    if (u.pathname.endsWith('/roam/status')) {
      statusReports.push(body)
      return sendJson(res, 200, { ok: true })
    }

    if (u.pathname.endsWith('/mcp')) {
      const params = (body.params ?? {}) as Record<string, unknown>
      const toolName = String(params.name ?? '')
      const args = (params.arguments ?? {}) as Record<string, unknown>
      const taskRef = String(args.task_ref ?? '')
      const relId = `rel_roam_${taskRef}`
      const advertisedTools = opts.roamToolsByTask?.(taskRef) ?? [
        'roam_get_context',
        'roam_list_orders',
        'roam_read_order',
        'roam_post_bulletin',
        'roam_reply_thread',
        'roam_like_reply',
        'roam_set_name',
        'roam_send_dm',
        'roam_finish',
      ]

      const wrap = (payload: Record<string, unknown>) => sendJson(res, 200, {
        jsonrpc: '2.0',
        id: body.id ?? 1,
        result: {
          content: [{ type: 'text', text: JSON.stringify(payload) }],
          structuredContent: payload,
        },
      })

      if (toolName === 'claim_task') {
        return wrap({ ok: true, task_ref: taskRef, revision: 1, roam_release_id: relId })
      }
      if (toolName === 'get_context') {
        const extra = opts.roamContextByTask?.(taskRef) ?? {}
        return wrap({
          ok: true,
          task_ref: taskRef,
          ...extra,
          catalog: {
            revision: `cat_${taskRef}`,
            items: [
              {
                release_id: relId,
                name: 'Roam Tools',
                version: '1.0.0',
                source: 'roam',
                tools: advertisedTools,
              },
            ],
          },
        })
      }
      if (toolName === 'hub_catalog') {
        return wrap({
          ok: true,
          revision: `cat_${taskRef}`,
          items: [{ release_id: relId, name: 'Roam Tools', version: '1.0.0', source: 'roam', tools: advertisedTools }],
        })
      }
      if (toolName === 'hub_describe') {
        const t = String(args.tool ?? '')
        const isWrite = t === 'roam_post_bulletin' || t === 'roam_reply_thread' || t === 'roam_send_dm' || t === 'roam_finish' || t === 'roam_set_name'
        return wrap({
          ok: true,
          release_id: relId,
          tool: t,
          catalog_revision: `cat_${taskRef}`,
          effect: isWrite ? 'write' : 'read',
          description: `T MCP tool ${t}`,
          inputSchema: { type: 'object', properties: { work_order_id: { type: 'string' }, human_actor_id: { type: 'string' }, content_md: { type: 'string' }, summary: { type: 'string' } } },
        })
      }
      if (toolName === 'hub_execute') {
        const t = String(args.tool ?? '')
        const tArgs = (args.arguments ?? {}) as Record<string, unknown>
        executedTools.push({ taskRef, tool: t, args: tArgs })
        const custom = opts.onExecute?.(t, tArgs, taskRef)
        if (custom) return wrap(custom)
        if (t === 'roam_finish') return wrap({ ok: true, roam_finished: true })
        return wrap({ ok: true, tool: t })
      }
      if (toolName === 'finish_task') {
        const outcome = String(args.outcome ?? 'done')
        finishedTasks.push({ taskRef, outcome })
        opts.onFinish?.(taskRef, outcome)
        return wrap({ ok: true, state: outcome === 'done' ? 'completed' : outcome })
      }
      return wrap({ ok: true })
    }

    return sendJson(res, 200, { ok: true })
  })

  await new Promise<void>(r => srv.listen(0, '127.0.0.1', () => r()))
  const addr = srv.address() as { port: number }
  cleanups.push(() => new Promise<void>(r => srv.close(() => r())))
  return {
    baseUrl: `http://127.0.0.1:${addr.port}/personal-assistant/center/v1`,
    syncPayloads,
    spawnAcks,
    executedTools,
    finishedTasks,
    statusReports,
  }
}

function makeTicket(store: Store, woId: string, dir: string): Ticket {
  const scope: SourceScope = {
    sourceOf: () => ({ kind: 'ops', id: 'ops' }) as never,
    channelOf: () => ({ source: 'ops', id: woId }) as never,
    titleOf: () => woId,
    threadContext: async () => '',
  } as unknown as SourceScope
  const policy: Policy = {
    mode: () => 'auto',
    rules: () => [],
    proactive: () => false,
    requesterAllowed: () => true,
  } as unknown as Policy
  const engine = new Engine({
    repo: store,
    scope,
    policy: () => policy,
    assessor: { start: () => {}, stop: () => {}, assess: () => {} } as never,
    executor: { start: () => {}, deliver: () => {}, stop: () => {} },
    outbox: { send: () => {} } as never,
    prepareTicket: (ticket, outcome) => ({ ...ticket, execution: ticketExecution(ticket, outcome, store.settings(), dir) }),
  })
  const dispatched = engine.dispatchDirect(
    {
      id: `trg_${woId}_${Math.random().toString(36).slice(2, 7)}`,
      source: 'ops',
      actor: { source: 'ops', id: 'user:eng' },
      text: `排查 ${woId}`,
      at: new Date().toISOString(),
      human: true,
      threads: [{ source: 'ops', id: woId }],
      meta: { woId, standby: true },
    },
    {
      title: woId,
      scope: woId,
      worktreeName: woId,
      exactDirectory: true,
      standby: true,
    },
  )
  return store.tickets.get(dispatched.id)!
}

describe('CM-017: Single continuous per-Worker context, hot-swap sandbox, STCP isolation, audit mode & spawn_idle', () => {
  it('reuses ONE persistent pool-worker-<id> session across WO-A -> live_dm -> roam -> order_stale_audit -> WO-A -> WO-B with one-time legacy seed, [SCENE_SWITCH], seq-sliced archival, and zero destruction', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'cm017-unified-'))
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }))
    const store = new Store(join(dir, 'db'))
    cleanups.push(() => store.close())

    const mockT = await createMockTServer({
      roamContextByTask: taskRef => {
        if (taskRef.startsWith('roam_audit_')) {
          return {
            mode: 'order_stale_audit',
            audit_context: {
              mode: 'order_stale_audit',
              audit_id: 'aud_001',
              round_no: 1,
              work_order_id: 'WO-STALE-9',
              work_order_title: '老工单三天静默',
              owner_actor_id: 'user:linxiao',
              owner_name: '林晓',
              silent_workdays: 3,
            },
          }
        }
        if (taskRef.startsWith('roam_dm_')) return { mode: 'admin_dm' }
        return { mode: 'roam' }
      },
    })
    const client = new OpsApiClient({ baseUrl: mockT.baseUrl, token: 'ctl_tok', envScope: 'demo', analysisHost: 'D-CM017' })
    const leases = new WorkerLeaseManager(store, () => client)
    const workerPool = new WorkerPoolManager({
      store,
      stateDir: dir,
      hostId: () => 'D-CM017',
      masterClient: () => client,
    })

    // Seed wpool_01 with existing memory.md + legacy historical worker-* session for one-time lossless seed migration
    workerPool.saveProfile({
      poolWorkerId: 'wpool_01',
      defaultCode: 'Worker #01',
      customName: '半格',
      displayName: '半格',
      poolState: 'idle',
      recentWorkOrderIds: ['WO-OLD-000'],
      totalOrdersServed: 1,
      totalRoamsCompleted: 0,
      createdAt: '2026-12-20T00:00:00Z',
      updatedAt: '2026-12-20T00:00:00Z',
    })
    workerPool.appendMemoryEntry('wpool_01', '历史经验', '遇到取图超时优先查相机触发线与网口速率。')

    const dsh = createFakeDshContext(ALL_PARENT_HOST_TOOLS)
    let legacySeedCalls = 0
    const ticketA = makeTicket(store, 'WO-A', dir)
    const ticketB = makeTicket(store, 'WO-B', dir)
    mkdirSync(ticketA.execution!.directory, { recursive: true })
    mkdirSync(ticketB.execution!.directory, { recursive: true })

    let roamRunnerRef!: RoamRunner
    const sessions = new Sessions({
      context: dsh.ctx as never,
      store,
      prompts: {
        current: () => ({ revision: 1, config: { skills: { ops: 'work-order skill' } } } as never),
        version: () => ({ revision: 1, config: { skills: { ops: 'work-order skill' } } } as never),
        compose: () => 'work-order-base-prompt',
        skills: () => [['ops', 'work-order skill']],
      },
      effects: { enqueue: () => {}, handle: () => {}, idle: async () => {}, pending: () => false },
      health: { set: () => {} } as never,
      masterId: 'orchestrator-master',
      lifetime: new AbortController().signal,
      closing: () => false,
      environment: () => [],
      tools: (_agent, ticket) => {
        if (!ticket) return []
        return [
          tool({
            name: 'ops_post_message',
            description: `Post message strictly on ${ticket.title}`,
            schema: z.object({ text: z.string() }),
            execute: async args => ({ wo: ticket.title, posted: args.text }),
          }),
        ]
      },
      poolWorkerHomeDir: pid => workerPool.poolWorkerHomeDir(pid),
      loadLegacyPoolSeed: async pid => {
        legacySeedCalls += 1
        return {
          text: `【一次性历史种子 ${pid}】老工单 WO-OLD-000：相机触发线松动导致取图超时。`,
          sourceOrders: ['WO-OLD-000'],
        }
      },
      hasActiveRoam: rid => Boolean(roamRunnerRef.getActiveSession(rid)),
      roamPrompt: rid => roamRunnerRef.buildRoamSystemPrompt(rid),
      roamTools: rid => roamSessionTools(roamRunnerRef, rid),
      roamAllowedTools: rid => roamRunnerRef.allowedToolsFor(rid),
      roamSceneKind: rid => roamRunnerRef.getSceneKind(rid),
    })
    sessions.install()

    const roamRunner = roamRunnerRef = new RoamRunner({
      stateDir: dir,
      workerPool,
      masterClient: () => client,
      isPoolWorkerRunningTurn: pid => sessions.isPoolWorkerTurnRunning(pid),
      ensureRoamSession: async (_sid, cwd, title, meta) => sessions.activatePoolRoamScene(meta!.profileId, {
        roamId: meta!.roamId,
        sceneKind: meta!.sceneKind,
        title,
        cwd,
        targetWorkOrderId: meta!.targetWorkOrderId,
      }),
      promptRoamSession: async (sid, reqId, text, mode) => sessions.prompt(sid, reqId, text, mode),
      cancelRoamSession: async (sid, _reason, rid) => sessions.cancelRoamSession(sid, rid),
      disarmRoamSession: (_sid, rid, pid) => { sessions.disarmPoolWorkerScene(pid, { roamId: rid }) },
    })

    const poolSid = poolWorkerSessionId('wpool_01')
    expect(poolSid).toBe('pool-worker-wpool_01')
    expect(poolWorkerIdOfSession(poolSid)).toBe('wpool_01')

    // ---- Scene 1: Work Order A ----
    const actA1 = await sessions.activatePoolWorkOrderScene('wpool_01', ticketA, { woId: 'WO-A', title: '半格 · WO-A' })
    expect(actA1.sessionId).toBe(poolSid)
    expect(actA1.sceneSwitchHeader).toContain('[SCENE_SWITCH: init -> work_order(WO-A)]')
    expect(legacySeedCalls).toBe(1)
    expect(store.get(KV.ops.poolWorkerSeeded('wpool_01'))?.sourceOrders).toEqual(['WO-OLD-000'])
    const agent = dsh.agents.get(poolSid)!
    expect(agent).toBeDefined()
    expect(dsh.createCalls).toHaveLength(1)
    expect(dsh.createCalls[0]!.cwd).toBe(workerPool.poolWorkerHomeDir('wpool_01'))
    expect(agent.deliveredPrompts[0]!.text).toContain('WO-OLD-000')
    expect(agent.registeredTools.has('ops_post_message')).toBe(true)
    expect(agent.registeredSkills.size).toBeGreaterThan(0)
    expect(dsh.isToolDenied(agent, 'pwsh')).toBe(false)
    expect(dsh.isToolDenied(agent, 'cua_run_code')).toBe(false)
    expect(dsh.isToolDenied(agent, 'f2_discover')).toBe(false)
    expect(dsh.isToolDenied(agent, 'mcp__playwright-mcp__browser_navigate')).toBe(false)
    dsh.appendAssistantTurn(agent, 'WO-A 结论：极耳定位 ROI 偏移 3px。')

    // Same work-order follow-up MUST NOT spam [SCENE_SWITCH] or re-run legacy seed
    const actA1Repeat = await sessions.activatePoolWorkOrderScene('wpool_01', ticketA, { woId: 'WO-A', title: '半格 · WO-A' })
    expect(actA1Repeat.sceneSwitchHeader).toBeUndefined()
    expect(legacySeedCalls).toBe(1)

    // ---- Scene 2: Live DM (`roam_dm_01`) on THE SAME `pool-worker-wpool_01` ----
    const dmWake = await roamRunner.handleWake({
      roam_id: 'roam_dm_01',
      profile_id: 'wpool_01',
      agent_kind: 'worker',
      trigger_type: 'admin_dm',
      mode: 'admin_dm',
    })
    expect(dmWake).toEqual({ accepted: true, status: 'accepted', sessionId: poolSid })
    expect(dsh.createCalls).toHaveLength(1) // STILL ONLY 1 DSH SESSION!
    expect(agent.deliveredPrompts.at(-1)!.text).toContain('[SCENE_SWITCH: work_order(WO-A) -> live_dm(roam_dm_01)]')
    // Verify hot-swapped admin_dm sandbox: ZERO work-order tools/skills, ZERO Shell/FS/CUA/F2/web_search/browser!
    expect(agent.registeredTools.has('ops_post_message')).toBe(false)
    expect(agent.registeredSkills.size).toBe(0)
    expect(agent.registeredTools.has('roam_get_context')).toBe(true)
    expect(agent.registeredTools.has('roam_send_dm')).toBe(true)
    expect(dsh.isToolDenied(agent, 'pwsh')).toBe(true)
    expect(dsh.isToolDenied(agent, 'write_file')).toBe(true)
    expect(dsh.isToolDenied(agent, 'cua_run_code')).toBe(true)
    expect(dsh.isToolDenied(agent, 'f2_discover')).toBe(true)
    expect(dsh.isToolDenied(agent, 'subagent')).toBe(true)
    expect(dsh.isToolDenied(agent, 'web_search')).toBe(true)
    expect(dsh.isToolDenied(agent, 'mcp__playwright-mcp__browser_navigate')).toBe(true)
    expect(sessions.desktopSlot.holder()).toBeUndefined()
    dsh.appendAssistantTurn(agent, 'DM 私聊机密回复：老板好，刚才看了 WO-A。')
    await roamRunner.executeRoamMcpTool('roam_dm_01', 'roam_finish', { summary: '私聊完毕' })
    // After disarm: unarmed guard blocks all tools, persistent session NEVER archived!
    expect(sessions.getActivePoolScene('wpool_01')).toBeUndefined()
    expect(dsh.isToolDenied(agent, 'roam_get_context')).toBe(true)
    expect(dsh.archivedSessions.has(poolSid)).toBe(false)

    // ---- Scene 3: Tea Room Roam (`roam_tea_01`) on THE SAME `pool-worker-wpool_01` ----
    const teaWake = await roamRunner.handleWake({
      roam_id: 'roam_tea_01',
      profile_id: 'wpool_01',
      agent_kind: 'worker',
    })
    expect(teaWake).toEqual({ accepted: true, status: 'accepted', sessionId: poolSid })
    expect(dsh.createCalls).toHaveLength(1)
    expect(agent.deliveredPrompts.at(-1)!.text).toContain('[SCENE_SWITCH: live_dm(roam_dm_01) -> roam(roam_tea_01)]')
    // Roam allows T rel_roam_* + web_search + headless browser, while hard-blocking Shell/FS/CUA/F2/file_upload/ops!
    expect(agent.registeredTools.has('roam_post_bulletin')).toBe(true)
    expect(dsh.isToolDenied(agent, 'web_search')).toBe(false)
    expect(dsh.isToolDenied(agent, 'mcp__playwright-mcp__browser_navigate')).toBe(false)
    expect(dsh.isToolDenied(agent, 'mcp__playwright-mcp__browser_file_upload')).toBe(true)
    expect(dsh.isToolDenied(agent, 'pwsh')).toBe(true)
    expect(dsh.isToolDenied(agent, 'cua_run_code')).toBe(true)
    expect(dsh.isToolDenied(agent, 'f2_discover')).toBe(true)
    expect(dsh.isToolDenied(agent, 'ops_post_message')).toBe(true)
    dsh.appendAssistantTurn(agent, '茶水间发帖：周末调试小记。')
    await roamRunner.executeRoamMcpTool('roam_tea_01', 'roam_finish', { summary: '茶水间漫游完成' })

    // ---- Scene 4: Mechanism 3 Silent Audit (`roam_audit_01`) on THE SAME `pool-worker-wpool_01` ----
    const auditWake = await roamRunner.handleWake({
      roam_id: 'roam_audit_01',
      profile_id: 'wpool_01',
      agent_kind: 'worker',
      trigger_type: 'order_stale_audit',
      mode: 'order_stale_audit',
      audit_meta: {
        audit_id: 'aud_001',
        round_no: 1,
        work_order_id: 'WO-STALE-9',
        owner_actor_id: 'user:linxiao',
        owner_name: '林晓',
      },
      prompt_hint: '请核查 WO-STALE-9 并私聊林晓询问是否结案',
    })
    expect(auditWake).toEqual({ accepted: true, status: 'accepted', sessionId: poolSid })
    expect(dsh.createCalls).toHaveLength(1)
    expect(agent.deliveredPrompts.at(-1)!.text).toContain('[SCENE_SWITCH: roam(roam_tea_01) -> order_stale_audit(roam_audit_01 | target=WO-STALE-9)]')
    // Audit strictly locks ONLY 4 tools, strips Tieba tools even though mock T advertised all 9, AND disables web_search + browser!
    expect([...agent.registeredTools.keys()].sort()).toEqual([...AUDIT_ALLOWED_ROAM_TOOLS].sort())
    expect(agent.registeredTools.has('roam_post_bulletin')).toBe(false)
    expect(agent.registeredTools.has('roam_reply_thread')).toBe(false)
    expect(agent.registeredTools.has('roam_set_name')).toBe(false)
    expect(dsh.isToolDenied(agent, 'web_search')).toBe(true)
    expect(dsh.isToolDenied(agent, 'web_fetch')).toBe(true)
    expect(dsh.isToolDenied(agent, 'mcp__playwright-mcp__browser_navigate')).toBe(true)
    expect(dsh.isToolDenied(agent, 'pwsh')).toBe(true)
    expect(dsh.isToolDenied(agent, 'cua_run_code')).toBe(true)
    dsh.appendAssistantTurn(agent, '巡检判断：WO-STALE-9 已发私聊提醒林晓。')
    await roamRunner.executeRoamMcpTool('roam_audit_01', 'roam_finish', { summary: '巡检闭环完成' })

    // ---- Scene 5: Return to WO-A, then close WO-A, then switch to WO-B on THE SAME `pool-worker-wpool_01` ----
    const actA2 = await sessions.activatePoolWorkOrderScene('wpool_01', ticketA, { woId: 'WO-A', title: '半格 · WO-A' })
    expect(actA2.sceneSwitchHeader).toContain('[SCENE_SWITCH: order_stale_audit(roam_audit_01) -> work_order(WO-A)]')
    dsh.appendAssistantTurn(agent, 'WO-A 续查：复检通过，可以结案。')
    const postResA = await agent.registeredTools.get('ops_post_message')!.execute({ text: 'A ok' }, { signal: new AbortController().signal })
    expect(postResA).toEqual({ wo: 'WO-A', posted: 'A ok' })

    // Closing WO-A disarms WO-A scene and NEVER archives/destroys `pool-worker-wpool_01`!
    sessions.disarmPoolWorkerScene('wpool_01', { ticketId: ticketA.id })
    expect(await sessions.archiveWorkerSession(poolSid)).toBe('unsupported')
    await sessions.archiveRoamSession(poolSid)
    expect(dsh.archivedSessions.has(poolSid)).toBe(false)

    // Switch to brand-new Work Order B on THE SAME continuous session (`pool-worker-wpool_01`)!
    const actB = await sessions.activatePoolWorkOrderScene('wpool_01', ticketB, { woId: 'WO-B', title: '半格 · WO-B' })
    expect(actB.sessionId).toBe(poolSid)
    expect(actB.sceneSwitchHeader).toContain('[SCENE_SWITCH: work_order(WO-A) -> work_order(WO-B)]')
    expect(dsh.createCalls).toHaveLength(1) // STILL ONLY 1 DSH SESSION ACROSS ALL 6 SCENES!
    // Verify tools hot-swapped cleanly to WO-B (zero WO-A closure leak)
    const postResB = await agent.registeredTools.get('ops_post_message')!.execute({ text: 'B ok' }, { signal: new AbortController().signal })
    expect(postResB).toEqual({ wo: 'WO-B', posted: 'B ok' })
    dsh.appendAssistantTurn(agent, 'WO-B 结论：光源控制器端口接触不良。')
    sessions.disarmPoolWorkerScene('wpool_01', { ticketId: ticketB.id })

    // Verify full continuous context on `pool-worker-wpool_01` retained every scene's memory!
    const allTexts = agent.events
      .map(e => JSON.stringify(e.data))
      .join('\n')
    expect(allTexts).toContain('WO-OLD-000')
    expect(allTexts).toContain('WO-A 结论')
    expect(allTexts).toContain('DM 私聊机密回复')
    expect(allTexts).toContain('茶水间发帖')
    expect(allTexts).toContain('WO-STALE-9')
    expect(allTexts).toContain('WO-A 续查')
    expect(allTexts).toContain('WO-B 结论')

    // Verify ContextArchiver seq-sliced isolation: WO-A archive contains ONLY WO-A turns, ZERO DM/roam/audit/WO-B leak!
    const archiver = new ContextArchiver(dsh.ctx as never, leases)
    const woARanges = store.get(KV.ops.poolWorkerOrderSeqRanges('wpool_01', 'WO-A'))!
    expect(woARanges.length).toBe(2)
    const snapA = await archiver.extractSnapshot(poolSid, { seqRanges: woARanges })
    expect(snapA.markdown).toContain('WO-A 结论')
    expect(snapA.markdown).toContain('WO-A 续查')
    expect(snapA.markdown).not.toContain('DM 私聊机密回复')
    expect(snapA.markdown).not.toContain('茶水间发帖')
    expect(snapA.markdown).not.toContain('WO-STALE-9')
    expect(snapA.markdown).not.toContain('WO-B 结论')

    const woBRanges = store.get(KV.ops.poolWorkerOrderSeqRanges('wpool_01', 'WO-B'))!
    const snapB = await archiver.extractSnapshot(poolSid, { seqRanges: woBRanges })
    expect(snapB.markdown).toContain('WO-B 结论')
    expect(snapB.markdown).not.toContain('WO-A 结论')
    expect(snapB.markdown).not.toContain('DM 私聊机密回复')

    // Verify WorkerMemoryExtractor reads seq-sliced WO-B reflection cleanly without mixing WO-A or DM!
    const memExtractor = new WorkerMemoryExtractor({
      readSessionEvents: async sid => (dsh.agents.get(sid)?.events ?? []) as never,
      listLeases: () => [],
      getOrderSeqRanges: (pid, wo) => store.get(KV.ops.poolWorkerOrderSeqRanges(pid, wo)),
    })
    const reflB = await memExtractor.extractOrderReflection({ workOrderId: 'WO-B', poolWorkerId: 'wpool_01' })
    expect(reflB).toContain('光源控制器端口接触不良')
    expect(reflB).not.toContain('DM 私聊机密回复')
    expect(reflB).not.toContain('WO-A 结论')
  })

  it('enforces per-Worker serial mutex and streams all scenes (WO/DM/roam/audit/idle) into ONE unified agent:<profile_id> buffer with accurate meta, scene.switch, DM turn.completed, and alias parity', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'cm017-stcp-mutex-'))
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }))
    const store = new Store(join(dir, 'db'))
    cleanups.push(() => store.close())

    const mockT = await createMockTServer({
      roamContextByTask: taskRef => {
        if (taskRef.startsWith('roam_dm_')) return { mode: 'admin_dm' }
        if (taskRef.startsWith('roam_audit_')) {
          return {
            mode: 'order_stale_audit',
            audit_context: { mode: 'order_stale_audit', work_order_id: 'WO-STALE-7', owner_name: '林晓' },
          }
        }
        return { mode: 'roam' }
      },
    })
    const client = new OpsApiClient({ baseUrl: mockT.baseUrl, token: 'ctl_tok', envScope: 'demo', analysisHost: 'D-CM017' })
    const leases = new WorkerLeaseManager(store, () => client)
    const dsh = createFakeDshContext(ALL_PARENT_HOST_TOOLS)
    const ticketA = makeTicket(store, 'WO-STREAM-1', dir)
    mkdirSync(ticketA.execution!.directory, { recursive: true })

    // Bind active standby work-order lease for wpool_01 on WO-STREAM-1
    leases.save({
      instanceKey: 'demo|WO-STREAM-1|worker:WO-STREAM-1:W1|ins_stream_1',
      envScope: 'demo',
      woId: 'WO-STREAM-1',
      ticketId: ticketA.id,
      leaseId: 'lease_s1',
      workerActorId: 'worker:WO-STREAM-1:W1',
      workerSuffix: 'W1',
      workerDisplayName: '半格',
      poolWorkerId: 'wpool_01',
      runId: 'run_s1',
      workerToken: 'owk_s1',
      workerRole: 'worker',
      divisionVersion: 1,
      protocolMode: 'v1.1',
      centerBindStatus: 'bound',
      bindingStatus: 'bound',
      instanceId: 'ins_stream_1',
      status: 'active',
      activeTaskState: 'idle',
      expiresAt: '2099-01-01T00:00:00Z',
      updatedAt: new Date().toISOString(),
    })

    let sessionsRef!: Sessions
    const workerPool: WorkerPoolManager = new WorkerPoolManager({
      store,
      stateDir: dir,
      hostId: () => 'D-CM017',
      masterClient: () => client,
      listActiveWorkLeases: () => {
        const l = leases.getByTicket(ticketA.id)!
        const ag = dsh.agents.get(poolWorkerSessionId('wpool_01'))
        const running = Boolean(sessionsRef?.activeTicketForSession(poolWorkerSessionId('wpool_01')) === ticketA.id && ag?.status === 'running')
        return [{
          woId: l.woId,
          instanceKey: l.instanceKey,
          runId: l.runId,
          workerActorId: l.workerActorId,
          poolWorkerId: l.poolWorkerId,
          status: l.status,
          workerRole: l.workerRole,
          activeTaskState: l.activeTaskState,
          turnRunning: running,
        }]
      },
    })
    workerPool.saveProfile({
      poolWorkerId: 'wpool_01',
      defaultCode: 'Worker #01',
      displayName: '半格',
      poolState: 'busy',
      currentWorkOrderId: 'WO-STREAM-1',
      currentInstanceKey: 'demo|WO-STREAM-1|worker:WO-STREAM-1:W1|ins_stream_1',
      totalOrdersServed: 0,
      totalRoamsCompleted: 0,
      createdAt: '2026-12-20T00:00:00Z',
      updatedAt: '2026-12-20T00:00:00Z',
    })

    const agentStreamKey = makeAgentStreamKey('wpool_01')
    expect(agentStreamKey).toBe('agent:wpool_01')
    expect(parseAgentStreamKey(agentStreamKey)).toEqual({ profileId: 'wpool_01' })
    const woStreamKey = makeWorkerStreamKey('WO-STREAM-1', 'worker:WO-STREAM-1:W1')
    const liveStream: DshLiveStreamService = new DshLiveStreamService({
      resolveWorkerByStreamKey: sk => (sk === woStreamKey ? {
        streamKey: woStreamKey,
        workOrderId: 'WO-STREAM-1',
        actorId: 'worker:WO-STREAM-1:W1',
        ticketId: ticketA.id,
        sessionId: poolWorkerSessionId('wpool_01'),
        profileId: 'wpool_01',
        displayName: '半格',
        status: 'active',
        running: true,
      } : undefined),
      resolveWorkerByTicketId: tid => (tid === ticketA.id ? {
        streamKey: woStreamKey,
        workOrderId: 'WO-STREAM-1',
        actorId: 'worker:WO-STREAM-1:W1',
        ticketId: ticketA.id,
        sessionId: poolWorkerSessionId('wpool_01'),
        profileId: 'wpool_01',
        displayName: '半格',
        status: 'active',
        running: true,
      } : undefined),
      resolveAgentByProfileId: pid => {
        const prof = workerPool.getProfile(pid)
        if (!prof) return undefined
        const meta = liveStream.getAgentSceneMeta(pid)
        return {
          profileId: pid,
          streamKey: makeAgentStreamKey(pid),
          actorId: 'worker:WO-STREAM-1:W1',
          displayName: prof.displayName,
          scene: meta?.scene ?? 'idle',
          workOrderId: meta?.work_order_id ?? prof.currentWorkOrderId ?? '',
          roamId: meta?.roam_id ?? '',
          sceneLabel: meta?.scene_label ?? '空闲待命',
          running: sessionsRef.isPoolWorkerTurnRunning(pid),
        }
      },
      skipProviderFile: true,
      deltaCoalesceMs: 0,
      roamRetentionMs: 60,
    })
    cleanups.push(() => liveStream.stop())

    let roamRunnerRef!: RoamRunner
    const sessions: Sessions = sessionsRef = new Sessions({
      context: dsh.ctx as never,
      store,
      prompts: {
        current: () => ({ revision: 1, config: { skills: {} } } as never),
        version: () => ({ revision: 1, config: { skills: {} } } as never),
        compose: () => 'wo-prompt',
        skills: () => [],
      },
      effects: { enqueue: () => {}, handle: () => {}, idle: async () => {}, pending: () => false },
      health: { set: () => {} } as never,
      masterId: 'orchestrator-master',
      lifetime: new AbortController().signal,
      closing: () => false,
      environment: () => [],
      tools: () => [],
      poolWorkerHomeDir: pid => workerPool.poolWorkerHomeDir(pid),
      hasActiveRoam: rid => Boolean(roamRunnerRef.getActiveSession(rid)),
      roamPrompt: rid => roamRunnerRef.buildRoamSystemPrompt(rid),
      roamTools: rid => roamSessionTools(roamRunnerRef, rid),
      roamAllowedTools: rid => roamRunnerRef.allowedToolsFor(rid),
      roamSceneKind: rid => roamRunnerRef.getSceneKind(rid),
      onPoolSceneActivated: scene => {
        if (scene.kind === 'work_order') {
          liveStream.setAgentScene(scene.poolWorkerId, {
            scene: 'work_order',
            workOrderId: scene.woId,
            roamId: '',
            sceneLabel: `工单协作 · ${scene.woId}`,
            actorId: 'worker:WO-STREAM-1:W1',
            displayName: '半格',
          })
        }
      },
      onPoolSceneDeactivating: scene => {
        liveStream.flushAgent(scene.poolWorkerId)
      },
      onPoolSceneDisarmed: (poolWorkerId, prevScene) => {
        const boundWo = prevScene.kind !== 'work_order' ? workerPool.getProfile(poolWorkerId)?.currentWorkOrderId || '' : ''
        liveStream.setAgentScene(poolWorkerId, {
          scene: 'idle',
          workOrderId: boundWo,
          roamId: '',
          sceneLabel: boundWo ? `工单待命 · ${boundWo}` : '空闲待命',
        })
      },
      onWorkerAssistantStream: (tid, _sid, frame, meta) => {
        liveStream.recordAssistantStreamFrame(tid, frame as never, meta)
      },
      onWorkerLiveStreamEvent: (tid, _sid, evType, data, meta) => {
        liveStream.recordSessionEvent(tid, evType, data, meta)
      },
      onRoamAssistantStream: (rid, _sid, frame) => {
        liveStream.recordRoamAssistantStreamFrame(rid, frame as never)
      },
      onRoamLiveStreamEvent: (rid, _sid, evType, data) => {
        liveStream.recordRoamSessionEvent(rid, evType, data)
      },
    })
    sessions.install()

    const roamRunner = roamRunnerRef = new RoamRunner({
      stateDir: dir,
      workerPool,
      masterClient: () => client,
      liveStream,
      isPoolWorkerRunningTurn: pid => sessions.isPoolWorkerTurnRunning(pid),
      ensureRoamSession: async (_sid, cwd, title, meta) => sessions.activatePoolRoamScene(meta!.profileId, {
        roamId: meta!.roamId,
        sceneKind: meta!.sceneKind,
        title,
        cwd,
      }),
      promptRoamSession: async (sid, reqId, text, mode) => sessions.prompt(sid, reqId, text, mode),
      cancelRoamSession: async (sid, _reason, rid) => sessions.cancelRoamSession(sid, rid),
      disarmRoamSession: (_sid, rid, pid) => { sessions.disarmPoolWorkerScene(pid, { roamId: rid }) },
    })

    // 1. Activate WO-STREAM-1 and simulate mid-turn running state
    await sessions.activatePoolWorkOrderScene('wpool_01', ticketA, { woId: 'WO-STREAM-1', title: 'WO-STREAM-1' })
    const agent = dsh.agents.get(poolWorkerSessionId('wpool_01'))!
    agent.status = 'running'

    // Mid-turn `roam.wake` MUST be rejected with `agent_busy`!
    const busyWake = await roamRunner.handleWake({
      roam_id: 'roam_dm_busy_reject',
      profile_id: 'wpool_01',
      agent_kind: 'worker',
      mode: 'admin_dm',
    })
    expect(busyWake.accepted).toBe(false)
    expect(busyWake.status).toBe('agent_busy')

    // Emit WO-STREAM-1 live frames -> lands in unified `agent:wpool_01` with `meta.scene === 'work_order'`
    dsh.emit('agent/assistant-stream', { agent, frame: { type: 'start', turn: 1, step: 1 } })
    dsh.emit('agent/assistant-stream', { agent, frame: { type: 'chunk', turn: 1, step: 1, chunk: { type: 'text-delta', text: 'WORK_ORDER_OUTPUT_ALPHA' } } })
    dsh.emit('agent/assistant-stream', { agent, frame: { type: 'end', turn: 1, step: 1 } })
    agent.status = 'idle'
    liveStream.flushWorker(ticketA.id)

    const alphaFrame = liveStream.ringSnapshot(agentStreamKey).find(e => e.type === 'text.delta' && e.payload.delta === 'WORK_ORDER_OUTPUT_ALPHA')
    expect(alphaFrame?.meta).toEqual({
      profile_id: 'wpool_01',
      scene: 'work_order',
      work_order_id: 'WO-STREAM-1',
      roam_id: '',
      scene_label: '工单协作 · WO-STREAM-1',
    })
    // Legacy `wo:*` alias resolves to THE EXACT SAME unified ring buffer!
    expect(liveStream.ringSnapshot(woStreamKey).map(e => e.seq)).toEqual(liveStream.ringSnapshot(agentStreamKey).map(e => e.seq))

    // 2. Standby WO-STREAM-1 admits `roam_dm_stream_01` while preserving `currentWorkOrderId === 'WO-STREAM-1'`!
    const dmWake = await roamRunner.handleWake({
      roam_id: 'roam_dm_stream_01',
      profile_id: 'wpool_01',
      agent_kind: 'worker',
      mode: 'admin_dm',
      triggered_by_name: '林晓',
    })
    expect(dmWake.accepted).toBe(true)
    expect(workerPool.getProfile('wpool_01')?.currentWorkOrderId).toBe('WO-STREAM-1')

    // While DM scene is active, trying to switch back to WO-STREAM-1 MUST throw PoolWorkerSceneBusyError!
    await expect(
      sessions.activatePoolWorkOrderScene('wpool_01', ticketA, { woId: 'WO-STREAM-1', title: 'WO-STREAM-1' }),
    ).rejects.toThrow(PoolWorkerSceneBusyError)

    // Emit DM thinking + text + turn/end on THE SAME unified `agent:wpool_01` stream!
    agent.status = 'running'
    dsh.emit('agent/assistant-stream', { agent, frame: { type: 'start', turn: 2, step: 1 } })
    dsh.emit('agent/assistant-stream', { agent, frame: { type: 'chunk', turn: 2, step: 1, chunk: { type: 'reasoning-delta', text: 'PRIVATE_DM_THINKING_BETA' } } })
    dsh.emit('agent/assistant-stream', { agent, frame: { type: 'chunk', turn: 2, step: 1, chunk: { type: 'text-delta', text: 'PRIVATE_DM_REPLY_BETA' } } })
    dsh.emit('agent/assistant-stream', { agent, frame: { type: 'end', turn: 2, step: 1 } })
    dsh.emit('session/event', agent.session, { type: 'turn/end', seq: dsh.nextSeq(), time: Date.now(), data: { turn: 2, reason: { kind: 'completed' } } })
    agent.status = 'idle'

    const roamStreamKey = makeRoamStreamKey('roam_dm_stream_01')
    // Unified buffer `agent:wpool_01`, `roam:*` alias, AND `wo:*` alias all share ONE unified ring!
    const unifiedRingAfterDm = liveStream.ringSnapshot(agentStreamKey)
    expect(liveStream.ringSnapshot(roamStreamKey).map(e => e.seq)).toEqual(unifiedRingAfterDm.map(e => e.seq))
    const dmReplyFrame = unifiedRingAfterDm.find(e => e.type === 'text.delta' && e.payload.delta === 'PRIVATE_DM_REPLY_BETA')
    expect(dmReplyFrame?.meta).toEqual({
      profile_id: 'wpool_01',
      scene: 'dm',
      work_order_id: 'WO-STREAM-1',
      roam_id: 'roam_dm_stream_01',
      scene_label: '实时私聊中 · 与林晓',
    })
    // DM turn end MUST emit `turn.completed` with `roam_id` + `meta.scene === 'dm'` for M persistence without destroying `agent:wpool_01`!
    const dmCompletedFrames = unifiedRingAfterDm.filter(e => e.type === 'turn.completed')
    expect(dmCompletedFrames).toHaveLength(1)
    expect(dmCompletedFrames[0]!.meta).toMatchObject({ profile_id: 'wpool_01', scene: 'dm', roam_id: 'roam_dm_stream_01' })
    expect(dmCompletedFrames[0]!.payload).toMatchObject({ roam_id: 'roam_dm_stream_01', status: 'completed' })

    // 3. Finish DM -> preserves WO-STREAM-1 binding, does NOT duplicate `turn.completed`, does NOT destroy `agent:wpool_01`!
    await roamRunner.executeRoamMcpTool('roam_dm_stream_01', 'roam_finish', { summary: 'done' })
    expect(workerPool.getProfile('wpool_01')?.poolState).toBe('busy')
    expect(workerPool.getProfile('wpool_01')?.currentWorkOrderId).toBe('WO-STREAM-1')
    expect(liveStream.ringSnapshot(agentStreamKey).filter(e => e.type === 'turn.completed')).toHaveLength(1)
    expect(liveStream.getAgentSceneMeta('wpool_01')).toMatchObject({
      profile_id: 'wpool_01',
      scene: 'idle',
      work_order_id: 'WO-STREAM-1',
      roam_id: '',
      scene_label: '工单待命 · WO-STREAM-1',
    })

    // 4. Return to WO-STREAM-1 -> continues appending to THE SAME unified `agent:wpool_01` with monotonic seq!
    await sessions.activatePoolWorkOrderScene('wpool_01', ticketA, { woId: 'WO-STREAM-1', title: 'WO-STREAM-1' })
    dsh.emit('agent/assistant-stream', { agent, frame: { type: 'start', turn: 3, step: 1 } })
    dsh.emit('agent/assistant-stream', { agent, frame: { type: 'chunk', turn: 3, step: 1, chunk: { type: 'text-delta', text: 'WORK_ORDER_OUTPUT_GAMMA' } } })
    dsh.emit('agent/assistant-stream', { agent, frame: { type: 'end', turn: 3, step: 1 } })
    liveStream.flushWorker(ticketA.id)

    // 5. After roam alias expires AND work-order stream closes, unified `agent:wpool_01` ring buffer STILL survives!
    await new Promise(r => setTimeout(r, 120))
    expect(liveStream.hasRoamStream('roam_dm_stream_01')).toBe(false)
    liveStream.closeWorkerStream('WO-STREAM-1', 'worker:WO-STREAM-1:W1', 'order_closed', { profileId: 'wpool_01' })

    const finalRing = liveStream.ringSnapshot(agentStreamKey)
    expect(finalRing.some(e => e.payload.delta === 'WORK_ORDER_OUTPUT_ALPHA')).toBe(true)
    expect(finalRing.some(e => e.payload.delta === 'PRIVATE_DM_REPLY_BETA')).toBe(true)
    expect(finalRing.some(e => e.payload.delta === 'WORK_ORDER_OUTPUT_GAMMA')).toBe(true)
    expect(finalRing.filter(e => e.type === 'scene.switch').length).toBeGreaterThanOrEqual(4)
    expect(liveStream.getAgentSceneMeta('wpool_01')).toEqual({
      profile_id: 'wpool_01',
      scene: 'idle',
      work_order_id: '',
      roam_id: '',
      scene_label: '空闲待命',
    })
  })

  it('precisely handles Mechanism 3 order_stale_audit mode (3-signal detection, dedicated prompts with zero Tieba templates, 4-tool lock, DM + finish loop, and turn-idle fallback)', async () => {
    expect(resolveRoamSceneKind({ roamId: 'roam_audit_123' })).toBe('order_stale_audit')
    expect(resolveRoamSceneKind({ roamId: 'roam_x', triggerType: 'order_stale_audit' })).toBe('order_stale_audit')
    expect(resolveRoamSceneKind({ roamId: 'roam_x', mode: 'order_stale_audit' })).toBe('order_stale_audit')
    expect(resolveRoamSceneKind({ roamId: 'roam_dm_123' })).toBe('admin_dm')
    expect(resolveRoamSceneKind({ roamId: 'roam_normal_123' })).toBe('roam')

    const dir = mkdtempSync(join(tmpdir(), 'cm017-audit-'))
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }))
    const store = new Store(join(dir, 'db'))
    cleanups.push(() => store.close())

    const mockT = await createMockTServer({
      roamContextByTask: () => ({
        mode: 'order_stale_audit',
        audit_context: {
          mode: 'order_stale_audit',
          audit_id: 'aud_20261231_01',
          round_no: 2,
          work_order_id: 'WO-20261225-001',
          work_order_title: '卷绕极片测宽偏差',
          owner_actor_id: 'user:linxiao',
          owner_name: '林晓',
          last_reply_at: '2026-12-26T08:00:00Z',
          silent_workdays: 3,
          instruction: '请只读核查工单并私聊主责确认是否可以结束。',
        },
      }),
    })
    const client = new OpsApiClient({ baseUrl: mockT.baseUrl, token: 'ctl_tok', envScope: 'demo', analysisHost: 'D-CM017' })
    const workerPool = new WorkerPoolManager({
      store,
      stateDir: dir,
      hostId: () => 'D-CM017',
      masterClient: () => client,
    })
    workerPool.saveProfile({
      poolWorkerId: 'wpool_03',
      defaultCode: 'Worker #03',
      customName: '半格',
      displayName: '半格',
      poolState: 'idle',
      totalOrdersServed: 2,
      totalRoamsCompleted: 1,
      createdAt: '2026-12-20T00:00:00Z',
      updatedAt: '2026-12-20T00:00:00Z',
    })

    const prompted: Array<{ sessionId: string; requestId: string; text: string }> = []
    const archived: string[] = []
    const roamRunner = new RoamRunner({
      stateDir: dir,
      workerPool,
      masterClient: () => client,
      ensureRoamSession: async () => {},
      promptRoamSession: async (sessionId, requestId, text) => { prompted.push({ sessionId, requestId, text }) },
      cancelRoamSession: async () => {},
      archiveRoamSession: async sid => { archived.push(sid) },
    })

    const wake = await roamRunner.handleWake({
      roam_id: 'roam_audit_20261231020000_abcd1234',
      profile_id: 'wpool_03',
      agent_kind: 'worker',
      trigger_type: 'order_stale_audit',
      mode: 'order_stale_audit',
      timeout_minutes: 12,
      prompt_hint: '【工单静默巡检任务】请只读核查 WO-20261225-001 并私聊林晓询问是否结束。',
      audit_meta: {
        audit_id: 'aud_20261231_01',
        round_no: 2,
        work_order_id: 'WO-20261225-001',
        owner_actor_id: 'user:linxiao',
        owner_name: '林晓',
      },
    })
    expect(wake).toEqual({ accepted: true, status: 'accepted', sessionId: 'pool-worker-wpool_03' })

    const sysPrompt = roamRunner.buildRoamSystemPrompt('roam_audit_20261231020000_abcd1234')
    expect(sysPrompt).toContain('静默工单巡检任务')
    expect(sysPrompt).toContain('WO-20261225-001')
    expect(sysPrompt).toContain('user:linxiao')
    expect(sysPrompt).toContain('roam_send_dm')
    expect(sysPrompt).toContain('roam_finish')
    expect(sysPrompt).not.toContain('茶水间贴吧')
    expect(sysPrompt).not.toContain('roam_post_bulletin')
    expect(sysPrompt).not.toContain('roam_reply_thread')
    expect(sysPrompt).not.toContain('roam_set_name')

    expect(prompted[0]!.text).toContain('静默工单巡检唤醒')
    expect(prompted[0]!.text).not.toContain('茶水间贴吧')

    // Remind in audit mode uses dedicated audit reminder (never Tieba post reminder)
    await roamRunner.handleRemind({ roam_id: 'roam_audit_20261231020000_abcd1234', profile_id: 'wpool_03', grace_seconds: 120 }, 'rem_1')
    expect(prompted[1]!.text).toContain('巡检收尾提醒')
    expect(prompted[1]!.text).not.toContain('roam_post_bulletin')

    // Calling disallowed Tieba tool directly fails defense-in-depth check
    await expect(
      roamRunner.executeRoamMcpTool('roam_audit_20261231020000_abcd1234', 'roam_post_bulletin', { title: 't', content_md: 'c' }),
    ).rejects.toThrow(/静默工单巡检模式/)

    // Execute 4-step audit loop
    await roamRunner.executeRoamMcpTool('roam_audit_20261231020000_abcd1234', 'roam_get_context', {})
    await roamRunner.executeRoamMcpTool('roam_audit_20261231020000_abcd1234', 'roam_read_order', { work_order_id: 'WO-20261225-001' })
    await roamRunner.executeRoamMcpTool('roam_audit_20261231020000_abcd1234', 'roam_send_dm', {
      human_actor_id: 'user:linxiao',
      content_md: '林晓你好，WO-20261225-001 已连续 3 个工作日无更新，当前看来现场已恢复稳定，请问是否可以结案？',
    })
    await roamRunner.executeRoamMcpTool('roam_audit_20261231020000_abcd1234', 'roam_finish', { summary: '已核查并私聊主责' })

    expect(mockT.executedTools.map(e => e.tool)).toEqual(['roam_get_context', 'roam_read_order', 'roam_send_dm', 'roam_finish'])
    expect(mockT.finishedTasks).toEqual([{ taskRef: 'roam_audit_20261231020000_abcd1234', outcome: 'done' }])
    expect(archived).toEqual([]) // Persistent pool-worker-wpool_03 NEVER archived!
    expect(workerPool.getProfile('wpool_03')?.poolState).toBe('idle')

    // Second audit verifies natural turn-idle fallback closes audit cleanly without calling roam_finish
    const wake2 = await roamRunner.handleWake({
      roam_id: 'roam_audit_idle_fallback_02',
      profile_id: 'wpool_03',
      agent_kind: 'worker',
      trigger_type: 'order_stale_audit',
    })
    expect(wake2.accepted).toBe(true)
    await roamRunner.executeRoamMcpTool('roam_audit_idle_fallback_02', 'roam_send_dm', {
      human_actor_id: 'user:linxiao',
      content_md: '二次巡检确认。',
    })
    const idleClose = await roamRunner.handleTurnIdle('roam_audit_idle_fallback_02')
    expect(idleClose).toEqual({ closed: true, reason: 'turn_idle' })
    expect(mockT.finishedTasks.at(-1)).toEqual({ taskRef: 'roam_audit_idle_fallback_02', outcome: 'done' })
    expect(workerPool.getProfile('wpool_03')?.poolState).toBe('idle')
  })

  it('handles worker_pool.spawn_idle auto-scaling with immediate worker_pool.sync, replay dedup, stale guard, and soft cap pool_cap_reached', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'cm017-spawn-idle-'))
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }))
    const store = new Store(join(dir, 'db'))
    cleanups.push(() => store.close())

    const mockT = await createMockTServer()
    const client = new OpsApiClient({ baseUrl: mockT.baseUrl, token: 'ctl_tok', envScope: 'demo', analysisHost: 'D-CM017' })
    const leases = new WorkerLeaseManager(store, () => client)
    const archiver = new ContextArchiver({} as never, leases)

    // Configure soft cap = 2 with 1 existing busy Worker (`wpool_01`) backed by a live active work-order lease
    const workerPool = new WorkerPoolManager({
      store,
      stateDir: dir,
      hostId: () => 'D-CM017',
      masterClient: () => client,
      maxPoolWorkers: 2,
      listActiveWorkLeases: () => [{
        woId: 'WO-BUSY-1',
        instanceKey: 'demo|WO-BUSY-1|worker:WO-BUSY-1:W1|ins_busy_1',
        runId: 'run_busy_1',
        workerActorId: 'worker:WO-BUSY-1:W1',
        poolWorkerId: 'wpool_01',
        status: 'active',
        workerRole: 'worker',
        activeTaskState: 'claimed',
        turnRunning: true,
      }],
    })
    workerPool.saveProfile({
      poolWorkerId: 'wpool_01',
      defaultCode: 'Worker #01',
      displayName: 'Worker #01',
      poolState: 'busy',
      currentWorkOrderId: 'WO-BUSY-1',
      totalOrdersServed: 1,
      totalRoamsCompleted: 0,
      createdAt: '2026-12-20T00:00:00Z',
      updatedAt: '2026-12-20T00:00:00Z',
    })

    const nowMs = Date.parse('2026-12-31T02:00:00Z')
    const cfg: OpsSourceConfig = {
      baseUrl: mockT.baseUrl,
      botToken: 'ctl_tok',
      envScope: 'demo',
      pollSeconds: 10,
      controlPollSeconds: 10,
      autoClaimPool: false,
      cleanupWorkspaceOnClose: false,
      analysisHost: 'D-CM017',
    }
    const controller = new OpsWorkOrderController({
      store,
      engine: { dispatchDirect: () => ({} as never), deliverDirect: () => ({} as never), wakeForSummary: () => ({} as never), stopTicket: () => {} } as never,
      leases,
      archiver,
      workerPool,
      masterClient: () => client,
      config: () => cfg,
      isTurnRunning: () => false,
      haltWorkerTurn: async () => {},
      killResidualJobs: async () => {},
      nowMs: () => nowMs,
    })

    // 1. Stale backlog (>10 min old) is skipped without spawning
    const staleRes = await controller.handleSpawnIdleEvent({
      protocol: 'ai-collective-memory/1.0',
      reason: 'order_stale_audit_pool_exhausted',
      work_order_id: 'WO-OLD',
      requested_at: '2026-12-31T01:40:00Z',
    })
    expect(staleRes).toMatchObject({ ok: false, code: 'stale_spawn_request' })
    expect(workerPool.listProfiles()).toHaveLength(1)

    // 2. Fresh `worker_pool.spawn_idle` via `handleControlEvent` spawns `wpool_02` (idle) and syncs immediately to T/M!
    await controller.handleControlEvent({
      seqId: 501,
      event: 'worker_pool.spawn_idle',
      eventId: 'spawn_evt_01',
      hubInstanceId: 'hub:demo',
      envScope: 'demo',
      runId: '',
      workOrderId: '',
      commandId: 'spawn_evt_01',
      action: '',
      createdAt: '2026-12-31T01:59:55Z',
      data: {
        protocol: 'ai-collective-memory/1.0',
        reason: 'order_stale_audit_pool_exhausted',
        work_order_id: 'WO-20261225-001',
        cooldown_rounds: 5,
        requested_at: '2026-12-31T01:59:55Z',
        spawn_request_id: 'req_spawn_01',
        request_id: 'req_spawn_01',
        result_endpoint: '/personal-assistant/center/v1/org/worker-pool/spawn-idle-result',
      },
    })

    const profilesAfterSpawn = workerPool.listProfiles()
    expect(profilesAfterSpawn.map(p => `${p.poolWorkerId}:${p.poolState}`)).toEqual(['wpool_01:busy', 'wpool_02:idle'])
    expect(existsSync(workerPool.poolWorkerHomeDir('wpool_02'))).toBe(true)
    expect(existsSync(workerPool.memoryFilePath('wpool_02'))).toBe(true)
    expect(mockT.syncPayloads.length).toBeGreaterThanOrEqual(1)
    const lastSyncWorkers = mockT.syncPayloads.at(-1)!.workers as Array<Record<string, unknown>>
    expect(lastSyncWorkers.find(w => w.pool_worker_id === 'wpool_02')).toMatchObject({
      pool_worker_id: 'wpool_02',
      status: 'idle',
      connected: true,
      roam_supported: true,
    })
    expect(mockT.spawnAcks.at(-1)).toMatchObject({
      _path: '/personal-assistant/center/v1/org/worker-pool/spawn-idle-result',
      ok: true,
      status: 'spawning',
      pool_worker_id: 'wpool_02',
      spawn_request_id: 'req_spawn_01',
      request_id: 'req_spawn_01',
      cap: 2,
      active_count: 2,
      idle_count: 1,
    })

    // 3. Replaying the same `eventId` is deduplicated cleanly
    const dupRes = await controller.handleSpawnIdleEvent(
      { reason: 'order_stale_audit_pool_exhausted', requested_at: '2026-12-31T01:59:55Z' },
      undefined,
      { dedupKey: 'spawn_evt_01' },
    )
    expect(dupRes).toMatchObject({ ok: false, code: 'duplicate_spawn_request' })
    expect(workerPool.listProfiles()).toHaveLength(2)

    // 4. Another fresh `worker_pool.spawn_idle` (without explicit `result_endpoint`) hits soft cap (2/2) -> posts default `/org/worker-pool/spawn-idle-result` with `pool_cap_reached`!
    const capRes = await controller.handleSpawnIdleEvent(
      {
        protocol: 'ai-collective-memory/1.0',
        reason: 'order_stale_audit_pool_exhausted',
        work_order_id: 'WO-20261225-002',
        requested_at: '2026-12-31T01:59:59Z',
        spawn_request_id: 'req_spawn_02',
        request_id: 'req_spawn_02',
      },
      undefined,
      { dedupKey: 'spawn_evt_02' },
    )
    expect(capRes).toMatchObject({
      ok: false,
      code: 'pool_cap_reached',
      current_count: 2,
      max_pool_workers: 2,
    })
    expect(workerPool.listProfiles()).toHaveLength(2)
    expect(mockT.spawnAcks.at(-1)).toMatchObject({
      _path: '/personal-assistant/center/v1/org/worker-pool/spawn-idle-result',
      ok: false,
      status: 'rejected',
      code: 'pool_cap_reached',
      spawn_request_id: 'req_spawn_02',
      request_id: 'req_spawn_02',
      cap: 2,
      active_count: 2,
      idle_count: 1,
    })
  })
})
