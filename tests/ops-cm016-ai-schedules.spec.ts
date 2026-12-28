/**
 * Verification suite for CM-016 supplement ("Agent 自设工单定时器" — Role D `dsh-ops-superagent`):
 * 1. Zero hardcoded interception on regular work-order Workers: `ops_hub_catalog` -> `ops_hub_describe` ->
 *    `ops_hub_execute` dynamically discovers and executes all 4 `ops_ai_schedule*` tools from T's `order`/`boundary_order`
 *    catalog, preserving `operation_id` / `receipt_id` and propagating `403 self_only_schedule` / `403 order_ended` / `422 invalid_schedule`.
 * 2. Strict role & security isolation matrix:
 *    - `kb_summary`: `filterCatalogItems` allows read-only `ops_ai_schedules_list` and strips all 3 write tools;
 *      `opsWorkerTools` exposes ZERO `ops_hub_execute` / write schedule tools.
 *    - `roam_*`: `isForbiddenRoamHostTool` & `roamSessionTools` strictly block all 4 `ops_ai_schedule*` tools.
 *    - `market`: `isReservedToolName` blocks any `market` release from spoofing `ops_ai_schedule*`.
 *    - `DENIED_WORKER_TOOLS`: blocks host-local `schedule`/`create_schedule` without blocking `ops_ai_schedule*`.
 * 3. Plain-language progress labels (`describeWorkerToolActivityPlain`) & dynamic Hub tool descriptions.
 * 4. Real end-to-end HTTP `/mcp` interop against real Python Agent Center T (`personal-assistant/agent_hub/web.py:Center`
 *    + `mcp_boundary.py` + `org_gateway.py`) covering regular Worker, `kb_summary`, and `roam_*`.
 */
import { spawn } from 'node:child_process'
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { DENIED_WORKER_TOOLS } from '../src/app/sessions.ts'
import { Store } from '../src/app/store.ts'
import { opsWorkerTools } from '../src/app/tools/ops-worker.ts'
import type { Ticket } from '../src/core/index.ts'
import { OpsApiClient } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager, leaseKeyOf } from '../src/ops/leases.ts'
import { isForbiddenRoamHostTool } from '../src/ops/roam.ts'
import { WorkerMcpSessionManager } from '../src/ops/worker-mcp.ts'
import { describeWorkerToolActivityPlain } from '../src/sources/ops.ts'

const SCHEDULE_TOOLS = [
  'ops_ai_schedules_list',
  'ops_ai_schedule_create',
  'ops_ai_schedule_update',
  'ops_ai_schedule_delete',
] as const

const SCHEDULE_SCHEMAS: Record<(typeof SCHEDULE_TOOLS)[number], {
  effect: 'read' | 'write'
  description: string
  inputSchema: Record<string, unknown>
}> = {
  ops_ai_schedules_list: {
    effect: 'read',
    description: '查询当前工单的 AI 定时任务列表',
    inputSchema: {
      type: 'object',
      properties: { only_mine: { type: 'boolean', default: false } },
      additionalProperties: false,
    },
  },
  ops_ai_schedule_create: {
    effect: 'write',
    description: '为自己挂载一条工单 AI 定时任务',
    inputSchema: {
      type: 'object',
      properties: {
        name: { type: 'string', minLength: 1, maxLength: 80 },
        prompt: { type: 'string', minLength: 1, maxLength: 4000 },
        schedule_type: { type: 'string', enum: ['once', 'interval_minutes', 'daily', 'weekly', 'interval_days'] },
        after_minutes: { type: 'integer', minimum: 1, maximum: 43200 },
        run_at: { type: 'string', maxLength: 40 },
        time_of_day: { type: 'string', maxLength: 10 },
        weekdays: { type: 'array', items: { type: 'integer', minimum: 1, maximum: 7 } },
        interval_minutes: { type: 'integer', minimum: 5, maximum: 1440 },
        interval_days: { type: 'integer', minimum: 1, maximum: 30 },
        anchor_date: { type: 'string', maxLength: 20 },
        max_runs: { type: 'integer', minimum: 0, maximum: 100 },
        enabled: { type: 'boolean' },
        target_actor_id: { type: 'string', maxLength: 160 },
      },
      required: ['name', 'prompt', 'schedule_type'],
      additionalProperties: false,
    },
  },
  ops_ai_schedule_update: {
    effect: 'write',
    description: '修改、暂停或恢复自己名下的 AI 定时任务',
    inputSchema: {
      type: 'object',
      properties: {
        schedule_id: { type: 'string', minLength: 1, maxLength: 80 },
        name: { type: 'string', minLength: 1, maxLength: 80 },
        prompt: { type: 'string', minLength: 1, maxLength: 4000 },
        enabled: { type: 'boolean' },
        max_runs: { type: 'integer', minimum: 0, maximum: 100 },
      },
      required: ['schedule_id'],
      additionalProperties: false,
    },
  },
  ops_ai_schedule_delete: {
    effect: 'write',
    description: '删除自己名下不再需要的 AI 定时任务',
    inputSchema: {
      type: 'object',
      properties: { schedule_id: { type: 'string', minLength: 1, maxLength: 80 } },
      required: ['schedule_id'],
      additionalProperties: false,
    },
  },
}

const cleanups: Array<() => void> = []

afterEach(() => {
  while (cleanups.length) {
    try { cleanups.pop()?.() } catch { /* ignore cleanup error */ }
  }
})

function makeTicket(ticketId: string, woId: string, dir: string): Ticket {
  return {
    id: ticketId,
    title: `工单 ${woId}`,
    decisionId: `d-${ticketId}`,
    channels: [],
    inputs: [],
    undelivered: [],
    mandate: {
      strength: 'explicit',
      policyVersion: 'v1',
      basis: { via: 'listed', sender: 'engineer', meta: { workOrderId: woId } },
      actor: { source: 'ops', id: 'human:eng1' },
      scope: 'small',
    },
    assignments: [],
    createdAt: new Date().toISOString(),
    updatedAt: new Date().toISOString(),
    origin: { triggerId: `tr-${ticketId}`, triggerIds: [`tr-${ticketId}`] },
    execution: { name: `${woId}__test`, directory: dir, assignment: '处理工单' },
    follows: [],
  }
}

describe('CM-016 supplement: Agent self-service work-order AI schedules on Role D', () => {
  it('dynamically discovers, describes, and executes all 4 ops_ai_schedule* tools via ops_hub_* with zero interception and preserves M business errors', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-cm016-sched-'))
    cleanups.push(() => {
      try { rmSync(dir, { recursive: true, force: true, maxRetries: 6, retryDelay: 50 }) } catch { /* ignore */ }
    })
    const store = new Store(join(dir, 'orchestrator.sqlite'))
    cleanups.push(() => store.close())

    const woId = 'WO-20261227-001'
    let opCounter = 0
    const executedCalls: Array<{ release_id: string; tool: string; arguments: Record<string, unknown>; operation_id?: string }> = []

    const master = new OpsApiClient({
      baseUrl: 'https://110.42.211.132:8080/personal-assistant/center/v1',
      token: 't_ctrl_sched_test',
      envScope: 'prod',
      analysisHost: 'AG-07',
      fetchImpl: async (url, init) => {
        const u = String(url)
        const body = typeof init?.body === 'string' && init.body.trim().startsWith('{')
          ? (JSON.parse(init.body) as Record<string, unknown>)
          : {}
        if (u.includes('/dispatch-worker')) {
          return new Response(JSON.stringify({
            ok: true,
            lease_id: 'wl-sched-w1',
            instance_id: 'ins-sched-w1',
            agent_id: 'ag-sched-w1',
            work_order_id: woId,
            run_id: 'run-sched-w1',
            worker_actor_id: `worker:${woId}:W1`,
            worker_suffix: 'W1',
            worker_display_name: 'DSH SuperAgent #W1',
            worker_role: 'worker',
            status: 'active',
            expires_at: new Date(Date.now() + 3600_000).toISOString(),
            worker_token: 't_wrk_sched_w1_tok',
            division_version: 1,
            run: { run_id: 'run-sched-w1', division_version: 1 },
          }), { status: 200 })
        }
        if (u.endsWith('/mcp')) {
          const params = (body.params ?? {}) as Record<string, unknown>
          const mcpName = String(params.name ?? '')
          const mcpArgs = (params.arguments ?? {}) as Record<string, unknown>
          const reply = (payload: Record<string, unknown>, isError = false) => new Response(JSON.stringify({
            jsonrpc: '2.0',
            id: body.id ?? 1,
            result: {
              isError,
              content: [{ type: 'text', text: JSON.stringify(payload) }],
            },
          }), { status: 200 })

          if (mcpName === 'hub_catalog') {
            return reply({
              revision: 'cat_sched_v1',
              items: [
                {
                  release_id: 'boundary_order',
                  name: 'Work Order Builtin Tools',
                  version: '1.0',
                  source: 'boundary_order',
                  tools: [
                    'ops_get_work_order',
                    'ops_post_message',
                    ...SCHEDULE_TOOLS,
                    'ops_list_stickers',
                    'ops_agent_feedback_submit',
                  ],
                },
                {
                  release_id: 'mkt_ext_1',
                  name: 'Market Ext',
                  version: '1.0',
                  source: 'market',
                  tools: ['ext_helper', ...SCHEDULE_TOOLS],
                },
              ],
            })
          }
          if (mcpName === 'hub_describe') {
            const rawTool = String(mcpArgs.tool ?? '')
            if (rawTool === 'ops_list_stickers') {
              return reply({
                release_id: String(mcpArgs.release_id ?? ''),
                tool: rawTool,
                effect: 'read',
                description: '查询平台实时可用图片/GIF 表情包目录',
                inputSchema: {
                  type: 'object',
                  properties: {
                    q: { type: 'string', maxLength: 64 },
                    pack_id: { type: 'string', maxLength: 32 },
                  },
                  additionalProperties: false,
                },
                catalog_revision: 'cat_sched_v1',
              })
            }
            const tool = rawTool as (typeof SCHEDULE_TOOLS)[number]
            const def = SCHEDULE_SCHEMAS[tool]
            if (!def) return reply({ code: 'unknown_tool', message: `unknown ${tool}` }, true)
            opCounter += 1
            return reply({
              release_id: String(mcpArgs.release_id ?? ''),
              tool,
              effect: def.effect,
              description: def.description,
              inputSchema: def.inputSchema,
              catalog_revision: 'cat_sched_v1',
              ...(def.effect === 'write' ? { operation_id: `op_sched_${opCounter}` } : {}),
            })
          }
          if (mcpName === 'hub_execute') {
            const tool = String(mcpArgs.tool ?? '')
            const toolArgs = (mcpArgs.arguments ?? {}) as Record<string, unknown>
            const opId = typeof mcpArgs.operation_id === 'string' ? mcpArgs.operation_id : undefined
            executedCalls.push({
              release_id: String(mcpArgs.release_id ?? ''),
              tool,
              arguments: toolArgs,
              ...(opId ? { operation_id: opId } : {}),
            })
            if (tool === 'ops_list_stickers') {
              return reply({
                status: 'succeeded',
                result: {
                  syntax: '[表情:名称]',
                  total_available: 54,
                  matched: 1,
                  stickers: [{ name: '开心吐舌', token: '[表情:开心吐舌]', pack: 'shiro3', animated: false }],
                },
              })
            }
            if (tool === 'ops_ai_schedules_list') {
              return reply({
                status: 'succeeded',
                result: {
                  work_order_id: woId,
                  caller_actor_id: `worker:${woId}:W1`,
                  my_schedules: [],
                  schedules: [],
                  limits: { max_enabled_per_order: 20, max_runs_limit: 100 },
                },
              })
            }
            if (tool === 'ops_ai_schedule_create') {
              if (toolArgs.target_actor_id && toolArgs.target_actor_id !== `worker:${woId}:W1`) {
                return reply({ status: 403, code: 'self_only_schedule', message: 'Agent 仅允许给自己挂载定时任务' }, true)
              }
              if (toolArgs.name === '__ORDER_ENDED__') {
                return reply({ status: 403, code: 'order_ended', message: '已结案工单禁止创建定时任务' }, true)
              }
              if (toolArgs.schedule_type === 'interval_minutes' && Number(toolArgs.interval_minutes ?? 0) < 5) {
                return reply({ status: 422, code: 'invalid_schedule', message: 'interval_minutes 必须在 5..1440 之间' }, true)
              }
              return reply({
                status: 'succeeded',
                receipt_id: 'aisch_001',
                operation_id: opId,
                result: {
                  schedule: {
                    schedule_id: 'aisch_001',
                    name: toolArgs.name,
                    schedule_type: toolArgs.schedule_type,
                    after_minutes: toolArgs.after_minutes,
                    enabled: true,
                  },
                },
              })
            }
            if (tool === 'ops_ai_schedule_update') {
              return reply({
                status: 'succeeded',
                receipt_id: String(toolArgs.schedule_id ?? ''),
                operation_id: opId,
                result: {
                  schedule: {
                    schedule_id: toolArgs.schedule_id,
                    enabled: toolArgs.enabled ?? true,
                  },
                },
              })
            }
            if (tool === 'ops_ai_schedule_delete') {
              return reply({
                status: 'succeeded',
                receipt_id: String(toolArgs.schedule_id ?? ''),
                operation_id: opId,
                result: { deleted: true, schedule_id: toolArgs.schedule_id },
              })
            }
            return reply({ status: 'succeeded' })
          }
          return reply({ ok: true })
        }
        return new Response(JSON.stringify({ ok: true }), { status: 200 })
      },
    })

    const leases = new WorkerLeaseManager(store, () => master)
    const workerMcp = new WorkerMcpSessionManager(store, leases)
    const archiver = new ContextArchiver({}, leases)

    const ticket = makeTicket('t-sched-w1', woId, dir)
    const dispatchResp = await master.dispatchWorker(woId, { workerRole: 'worker', workerSuffix: 'W1', reuseExisting: false })
    const lease = leases.registerDispatchedLease(woId, ticket.id, 'worker', dispatchResp)
    const instKey = leaseKeyOf(lease)
    leases.updateControlStateByKey(instKey, {
      protocolMode: 'v1.1',
      bindingStatus: 'bound',
      centerBindStatus: 'bound',
      activeTaskRef: 'tsk_sched_1',
      activeTaskRevision: 1,
      activeTaskState: 'claimed',
    })

    const tools = opsWorkerTools({
      leases,
      workerMcp,
      archiver,
      stateDir: dir,
      cleanupWorkspaceOnClose: () => false,
    }, ticket)
    const byName = new Map(tools.map(t => [t.name, t]))
    const sig = new AbortController().signal

    // 0. Dynamic Hub & messaging tool descriptions explicitly guide the model toward ops_ai_schedule* and ops_list_stickers / [表情:名称]
    expect(byName.get('ops_post_message')!.description).toContain('[表情:名称]')
    expect(byName.get('ops_post_message')!.description).toContain('ops_list_stickers')
    expect(byName.get('ops_reply_progress')!.description).toContain('[表情:名称]')
    expect(byName.get('ops_hub_catalog')!.description).toContain('ops_list_stickers')
    expect(byName.get('ops_hub_catalog')!.description).toContain('ops_ai_schedules_list')
    expect(byName.get('ops_hub_catalog')!.description).toContain('ops_ai_schedule_create')
    expect(byName.get('ops_hub_describe')!.description).toContain('ops_list_stickers')
    expect(byName.get('ops_hub_describe')!.description).toContain('ops_ai_schedule*')
    expect(byName.get('ops_hub_execute')!.description).toContain('ops_list_stickers')
    expect(byName.get('ops_hub_execute')!.description).toContain('ops_ai_schedule_delete')
    // Architecture contract: ops_list_stickers MUST NOT be registered as a static native tool
    expect(byName.has('ops_list_stickers')).toBe(false)

    // 1. ops_hub_catalog exposes all 4 ops_ai_schedule* tools and ops_list_stickers under boundary_order (deduplicating native ops_*),
    //    while stripping any spoofed ops_ai_schedule* names from untrusted market releases!
    const cat = (await byName.get('ops_hub_catalog')!.execute({ refresh: true }, sig)) as {
      ok: boolean
      catalog_revision: string
      items: Array<{ release_id: string; source: string; tools: string[] }>
    }
    expect(cat.ok).toBe(true)
    const orderRel = cat.items.find(i => i.release_id === 'boundary_order')
    expect(orderRel).toBeDefined()
    for (const toolName of SCHEDULE_TOOLS) {
      expect(orderRel!.tools).toContain(toolName)
    }
    expect(orderRel!.tools).toContain('ops_list_stickers')
    expect(orderRel!.tools).not.toContain('ops_get_work_order')
    expect(orderRel!.tools).not.toContain('ops_post_message')
    const marketRel = cat.items.find(i => i.release_id === 'mkt_ext_1')
    expect(marketRel?.tools).toEqual(['ext_helper'])

    // 1b. Dynamic discovery & execution of ops_list_stickers via ops_hub_describe -> ops_hub_execute
    const descStickers = (await byName.get('ops_hub_describe')!.execute({ release_id: 'boundary_order', tool: 'ops_list_stickers' }, sig)) as Record<string, unknown>
    expect(descStickers.ok).toBe(true)
    expect(descStickers.effect).toBe('read')
    const stickersRes = (await byName.get('ops_hub_execute')!.execute({
      release_id: 'boundary_order',
      tool: 'ops_list_stickers',
      arguments: { q: '开心' },
    }, sig)) as Record<string, unknown>
    expect(stickersRes.status).toBe('succeeded')
    expect((stickersRes.result as Record<string, unknown>).syntax).toBe('[表情:名称]')

    // 2. ops_hub_describe works cleanly for read & write schedule tools
    const descList = (await byName.get('ops_hub_describe')!.execute({ release_id: 'boundary_order', tool: 'ops_ai_schedules_list' }, sig)) as Record<string, unknown>
    expect(descList.ok).toBe(true)
    expect(descList.effect).toBe('read')
    const descCreate = (await byName.get('ops_hub_describe')!.execute({ release_id: 'boundary_order', tool: 'ops_ai_schedule_create' }, sig)) as Record<string, unknown>
    expect(descCreate.ok).toBe(true)
    expect(descCreate.effect).toBe('write')
    expect(String(descCreate.operation_id ?? '')).toMatch(/^op_sched_/)

    // 3. ops_hub_execute executes list -> create -> update -> delete cleanly
    const listRes = (await byName.get('ops_hub_execute')!.execute({
      release_id: 'boundary_order',
      tool: 'ops_ai_schedules_list',
      arguments: { only_mine: true },
    }, sig)) as Record<string, unknown>
    expect(listRes.status).toBe('succeeded')
    expect(listRes.stop_polling).toBe(true)

    const createRes = (await byName.get('ops_hub_execute')!.execute({
      release_id: 'boundary_order',
      tool: 'ops_ai_schedule_create',
      arguments: {
        name: '30分钟后复查NG趋势',
        prompt: '复查近30分钟相机掉线次数；若为0则汇总闭环并删除本定时器。',
        schedule_type: 'once',
        after_minutes: 30,
      },
    }, sig)) as Record<string, unknown>
    expect(createRes.status).toBe('succeeded')
    expect(createRes.stop_polling).toBe(true)
    expect(createRes.receipt_id).toBe('aisch_001')
    expect(String(createRes.operation_id ?? '')).toMatch(/^op_sched_/)

    const updateRes = (await byName.get('ops_hub_execute')!.execute({
      release_id: 'boundary_order',
      tool: 'ops_ai_schedule_update',
      arguments: { schedule_id: 'aisch_001', enabled: false },
    }, sig)) as Record<string, unknown>
    expect(updateRes.status).toBe('succeeded')
    expect(updateRes.receipt_id).toBe('aisch_001')

    const deleteRes = (await byName.get('ops_hub_execute')!.execute({
      release_id: 'boundary_order',
      tool: 'ops_ai_schedule_delete',
      arguments: { schedule_id: 'aisch_001' },
    }, sig)) as Record<string, unknown>
    expect(deleteRes.status).toBe('succeeded')
    expect(deleteRes.receipt_id).toBe('aisch_001')

    expect(executedCalls.map(c => c.tool)).toEqual(['ops_list_stickers', ...SCHEDULE_TOOLS])
    // All 3 write calls received distinct host-injected operation_id from hub_describe
    expect(executedCalls[2]!.operation_id).toMatch(/^op_sched_/)
    expect(executedCalls[3]!.operation_id).toMatch(/^op_sched_/)
    expect(executedCalls[4]!.operation_id).toMatch(/^op_sched_/)

    // 4. Business guard errors from M/T propagate cleanly without fallback
    await expect(byName.get('ops_hub_execute')!.execute({
      release_id: 'boundary_order',
      tool: 'ops_ai_schedule_create',
      arguments: {
        name: '代别人挂定时',
        prompt: '越权测试',
        schedule_type: 'once',
        after_minutes: 10,
        target_actor_id: `worker:${woId}:W2`,
      },
    }, sig)).rejects.toThrow(/self_only_schedule|仅允许给自己/)

    await expect(byName.get('ops_hub_execute')!.execute({
      release_id: 'boundary_order',
      tool: 'ops_ai_schedule_create',
      arguments: {
        name: '__ORDER_ENDED__',
        prompt: '已结案测试',
        schedule_type: 'once',
        after_minutes: 10,
      },
    }, sig)).rejects.toThrow(/order_ended|已结案/)

    await expect(byName.get('ops_hub_execute')!.execute({
      release_id: 'boundary_order',
      tool: 'ops_ai_schedule_create',
      arguments: {
        name: '非法短周期',
        prompt: '测试',
        schedule_type: 'interval_minutes',
        interval_minutes: 2,
      },
    }, sig)).rejects.toThrow(/invalid_schedule|5\.\.1440/)
  })

  it('enforces strict role isolation for kb_summary, roam_*, DENIED_WORKER_TOOLS, and plain-language activity labels', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-cm016-sched-iso-'))
    cleanups.push(() => {
      try { rmSync(dir, { recursive: true, force: true, maxRetries: 6, retryDelay: 50 }) } catch { /* ignore */ }
    })
    const store = new Store(join(dir, 'orchestrator.sqlite'))
    cleanups.push(() => store.close())

    const woId = 'WO-20261227-002'
    const master = new OpsApiClient({
      baseUrl: 'https://110.42.211.132:8080/personal-assistant/center/v1',
      token: 't_ctrl_sched_iso',
      envScope: 'prod',
      analysisHost: 'AG-07',
      fetchImpl: async (url) => {
        if (String(url).includes('/dispatch-worker')) {
          return new Response(JSON.stringify({
            ok: true,
            lease_id: 'wl-kb-iso',
            instance_id: 'ins-kb-iso',
            agent_id: 'ag-kb-iso',
            work_order_id: woId,
            run_id: '',
            worker_actor_id: `worker:${woId}:KB1`,
            worker_suffix: 'KB1',
            worker_display_name: 'DSH SuperAgent #KB1',
            worker_role: 'kb_summary',
            status: 'active',
            expires_at: new Date(Date.now() + 1800_000).toISOString(),
            worker_token: 't_wrk_kb_iso_tok',
            division_version: 1,
            run: null,
          }), { status: 200 })
        }
        return new Response(JSON.stringify({ ok: true }), { status: 200 })
      },
    })

    const leases = new WorkerLeaseManager(store, () => master)
    const workerMcp = new WorkerMcpSessionManager(store, leases)
    const archiver = new ContextArchiver({}, leases)

    const kbTicket = makeTicket('t-sched-kb', woId, dir)
    const kbLease = await leases.ensureKbSummaryLease(woId, kbTicket.id)

    // 1. kb_summary catalog filter allows read-only ops_ai_schedules_list and strictly strips all 3 write tools + market/machine/forms
    const filteredKb = workerMcp.filterCatalogItems(kbLease, [
      {
        release_id: 'boundary_order',
        name: 'Order Tools',
        version: '1.0',
        source: 'boundary_order',
        tools: [
          'ops_get_work_order',
          'ops_submit_knowledge_summary',
          'ops_list_stickers',
          ...SCHEDULE_TOOLS,
        ],
      },
      { release_id: 'mkt_1', name: 'Market', version: '1.0', source: 'market', tools: ['ops_ai_schedules_list', 'helper'] },
      { release_id: 'mach_1', name: 'Machine', version: '1.0', source: 'machine', tools: ['read_status'] },
      { release_id: 'forms_1', name: 'Forms', version: '1.0', source: 'forms', tools: ['my_form'] },
    ])
    expect(filteredKb).toHaveLength(1)
    expect(filteredKb[0]!.tools).toEqual([
      'ops_get_work_order',
      'ops_submit_knowledge_summary',
      'ops_ai_schedules_list',
    ])
    expect(filteredKb[0]!.tools).not.toContain('ops_ai_schedule_create')
    expect(filteredKb[0]!.tools).not.toContain('ops_ai_schedule_update')
    expect(filteredKb[0]!.tools).not.toContain('ops_ai_schedule_delete')
    expect(filteredKb[0]!.tools).not.toContain('ops_list_stickers')

    // kb_summary native tools expose ZERO hub_execute / write schedule tools
    const kbTools = opsWorkerTools({
      leases,
      workerMcp,
      archiver,
      stateDir: dir,
      cleanupWorkspaceOnClose: () => false,
    }, kbTicket)
    expect(kbTools.some(t => t.name.startsWith('ops_hub_') || t.name.includes('schedule_create') || t.name.includes('schedule_update') || t.name.includes('schedule_delete'))).toBe(false)

    // 2. roam_* strictly forbids ALL 4 ops_ai_schedule* tools (including read-only ops_ai_schedules_list!)
    for (const toolName of SCHEDULE_TOOLS) {
      expect(isForbiddenRoamHostTool(toolName)).toBe(true)
    }
    expect(isForbiddenRoamHostTool('roam_get_context')).toBe(false)

    // 3. DENIED_WORKER_TOOLS blocks host-local DSH schedule tools, NOT ops_ai_schedule*
    expect(DENIED_WORKER_TOOLS).toContain('schedule')
    expect(DENIED_WORKER_TOOLS).toContain('create_schedule')
    for (const toolName of SCHEDULE_TOOLS) {
      expect(DENIED_WORKER_TOOLS).not.toContain(toolName)
    }

    // 4. Plain-language progress labels distinguish ops_list_stickers & ops_ai_schedule* cleanly from machine checks
    expect(describeWorkerToolActivityPlain('ops_list_stickers')).toEqual({
      label: '查看可用表情包目录',
      stage: 'working',
    })
    expect(describeWorkerToolActivityPlain('ops_hub_execute', { tool: 'ops_list_stickers' })).toEqual({
      label: '查看可用表情包目录',
      stage: 'working',
    })
    expect(describeWorkerToolActivityPlain('ops_hub_execute', { tool: 'ops_ai_schedules_list' })).toEqual({
      label: '查看本工单定时提醒任务',
      stage: 'working',
    })
    expect(describeWorkerToolActivityPlain('ops_hub_execute', { tool: 'ops_ai_schedule_create' })).toEqual({
      label: '设置或更新本工单定时提醒任务',
      stage: 'working',
    })
    expect(describeWorkerToolActivityPlain('ops_hub_execute', { tool: 'ops_ai_schedule_update' })).toEqual({
      label: '设置或更新本工单定时提醒任务',
      stage: 'working',
    })
    expect(describeWorkerToolActivityPlain('ops_hub_execute', { tool: 'ops_ai_schedule_delete' })).toEqual({
      label: '清理本工单定时提醒任务',
      stage: 'working',
    })
    expect(describeWorkerToolActivityPlain('ops_ai_schedules_list')).toEqual({
      label: '查看本工单定时提醒任务',
      stage: 'working',
    })
    expect(describeWorkerToolActivityPlain('ops_ai_schedule_delete')).toEqual({
      label: '清理本工单定时提醒任务',
      stage: 'working',
    })
  })

  it('interoperates end-to-end over real HTTP /mcp with real Python Agent Center T (mcp_boundary.py + org_gateway.py)', async () => {
    const tRepoDir = resolve(process.cwd(), '..', 'personal-assistant')
    const mcpBoundaryPy = join(tRepoDir, 'agent_hub', 'mcp_boundary.py')
    if (!existsSync(mcpBoundaryPy)) return
    const boundarySrc = readFileSync(mcpBoundaryPy, 'utf8')
    if (!boundarySrc.includes('ops_ai_schedules_list')) return

    const dir = mkdtempSync(join(tmpdir(), 'dsh-real-t-sched-mcp-'))
    cleanups.push(() => {
      try { rmSync(dir, { recursive: true, force: true, maxRetries: 10, retryDelay: 50 }) } catch { /* Windows file lock best-effort */ }
    })

    const pyServerCode = `
import json, secrets, sqlite3, sys, time
from io import BytesIO
from pathlib import Path
from socketserver import ThreadingMixIn
from urllib.parse import urlsplit
from wsgiref.simple_server import make_server, WSGIRequestHandler, WSGIServer

class ThreadedWSGIServer(ThreadingMixIn, WSGIServer):
    daemon_threads = True

class QuietHandler(WSGIRequestHandler):
    def log_message(self, fmt, *args):
        pass

sys.path.insert(0, ${JSON.stringify(tRepoDir)})
from agent_hub.internal_auth import KeyRing, NonceStore, verify_signed_request
from agent_hub.mcp_boundary import McpBoundaryHttpClient
from agent_hub.roam_pool import ROAM_TOOL_NAMES
from agent_hub.service_clients import MServiceClient
from agent_hub.web import Center

ORIGIN = "http://127.0.0.1"
ADMIN_COOKIE = "MMAUTHTOKEN=admin_tok_sched_123"
now_ts = int(time.time())
m_secret = b"m_prod_secret_sched_interop_01234"
mb_secret = b"mb_prod_secret_sched_interop_0123"
nonce_db = sqlite3.connect(":memory:", check_same_thread=False)
nonces = NonceStore(nonce_db)
recorded = []

def m_transport(method, url, headers, body):
    parsed = urlsplit(url)
    path = parsed.path
    target = f"{path}?{parsed.query}" if parsed.query else path
    ring = KeyRing()
    ring.add("prod", "agent-center", "ops-api", "m_prod_v1", m_secret)
    lh = {k.lower(): v for k, v in headers.items()}
    claims = verify_signed_request(
        claims_header=lh.get("x-agent-claims", ""),
        signature_header=lh.get("x-agent-signature", ""),
        method=method,
        target=target,
        raw_body=body,
        key_resolver=ring.resolve,
        expected_aud="ops-api",
        allowed_iss=frozenset(("agent-center",)),
        expected_env_scope="prod",
        expected_capability=path.rsplit("/", 1)[-1],
        nonce_store=nonces,
        clock=lambda: float(now_ts),
    )
    op_id = claims["operation_id"]
    payload = json.loads(body.decode("utf-8")) if body else {}
    data = payload.get("data", payload)
    cap = path.rsplit("/", 1)[-1]
    def ok(d):
        return 200, json.dumps({"ok": True, "operation_id": op_id, "data": d}, ensure_ascii=False).encode("utf-8")
    if cap == "worker.dispatch":
        suf = data.get("worker_suffix") or "W1"
        wo = data["work_order_id"]
        role = data.get("worker_role") or "worker"
        return ok({
            "work_order_id": wo,
            "worker_actor_id": f"worker:{wo}:{suf}",
            "run_id": "" if role == "kb_summary" else f"run_{wo}_{suf}",
            "lease_id": f"lse_{wo}_{suf}",
            "binding_revision": 1,
            "run_revision": 1,
            "lease_revision": 1,
            "expires_at": "2099-01-01T00:00:00Z",
            "display_name": f"DSH Worker {suf}",
        })
    if cap == "work.execute":
        tool = data.get("tool")
        args = data.get("arguments") or {}
        recorded.append({"tool": tool, "arguments": args, "operation_id": op_id, "wo": claims.get("work_order_id")})
        if tool == "ops_ai_schedules_list":
            return ok({"status": "succeeded", "result": {"work_order_id": claims.get("work_order_id"), "my_schedules": [], "schedules": []}})
        if tool == "ops_ai_schedule_create":
            return ok({"status": "succeeded", "receipt_id": "aisch_real_01", "result": {"schedule": {"schedule_id": "aisch_real_01", "name": args.get("name"), "schedule_type": args.get("schedule_type")}}})
        if tool == "ops_ai_schedule_update":
            sid = str(args.get("schedule_id") or "")
            return ok({"status": "succeeded", "receipt_id": sid, "result": {"schedule": {"schedule_id": sid, "enabled": args.get("enabled", True)}}})
        if tool == "ops_ai_schedule_delete":
            sid = str(args.get("schedule_id") or "")
            return ok({"status": "succeeded", "receipt_id": sid, "result": {"deleted": True, "schedule_id": sid}})
        return ok({"status": "succeeded"})
    return ok({})

def mb_transport(method, url, headers, body):
    payload = json.loads(body.decode("utf-8")) if body else {}
    return 200, json.dumps({"request_id": payload.get("request_id", "req"), "ok": True, "code": "ok", "retryable": False, "data": {}}, ensure_ascii=False).encode("utf-8")

m_cli = MServiceClient(base_url="http://127.0.0.1:8791", kid="m_prod_v1", secret=m_secret, env_scope="prod", transport=m_transport, clock=lambda: float(now_ts))
mb_cli = McpBoundaryHttpClient(base_url="http://127.0.0.1:8791", aud="ops-api", kid="mb_prod_v1", secret=mb_secret, env_scope="prod", transport=mb_transport, clock=lambda: float(now_ts))

def identity(tok):
    if tok == "admin_tok_sched_123":
        return {"id": "u_admin", "username": "geshifu", "admin": True}
    raise KeyError("bad")

center = Center(str(Path(${JSON.stringify(dir)}) / "t_sched.sqlite"), ORIGIN, identity, clock=lambda: float(now_ts), env_scope="prod", m_client=m_cli, m_boundary_client=mb_cli)

def wsgi_call(method, path, headers=None, json_body=None):
    hdrs = dict(headers or {})
    body = b""
    if json_body is not None:
        body = json.dumps(json_body, ensure_ascii=False).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    env = {
        "REQUEST_METHOD": method,
        "PATH_INFO": path,
        "QUERY_STRING": "",
        "HTTP_HOST": "127.0.0.1",
        "REMOTE_ADDR": "127.0.0.1",
        "CONTENT_LENGTH": str(len(body)),
        "wsgi.input": BytesIO(body),
    }
    if "Content-Type" in hdrs:
        env["CONTENT_TYPE"] = hdrs.pop("Content-Type")
    for k, v in hdrs.items():
        env["HTTP_" + k.upper().replace("-", "_")] = v
    box = {}
    chunks = list(center(env, lambda st, rh: box.update(status=int(st.split()[0]))))
    return box["status"], json.loads(b"".join(chunks).decode("utf-8"))

_, m_info = wsgi_call("GET", "/personal-assistant/center/v1/manage", headers={"Cookie": ADMIN_COOKIE})
_, ctl = wsgi_call("POST", "/personal-assistant/center/v1/manage", headers={"Cookie": ADMIN_COOKIE, "Origin": ORIGIN, "X-CSRF-Token": m_info["csrf"]}, json_body={"action": "create_org_controller", "controller_id": "bot:resolver", "display_name": "DSH"})
ctl_tok = ctl["token"]

wo_id = "WO-REAL-T-SCHED-01"
_, w1 = wsgi_call("POST", f"/personal-assistant/center/v1/org/work-orders/{wo_id}/dispatch-worker", headers={"Authorization": f"Bearer {ctl_tok}"}, json_body={"reuse_existing": False, "worker_suffix": "W1"})
_, wkb = wsgi_call("POST", f"/personal-assistant/center/v1/org/work-orders/{wo_id}/dispatch-worker", headers={"Authorization": f"Bearer {ctl_tok}"}, json_body={"reuse_existing": False, "worker_role": "kb_summary", "worker_suffix": "KB1"})

_, trig_w1 = center.hub.boundary.handle_trigger(
    {"iss": "ops-api", "env_scope": "prod", "work_order_id": wo_id, "agent_id": w1["agent_id"], "role": "engineer"},
    {"request_id": "req_" + secrets.token_hex(6), "environment": "prod", "work_order_id": wo_id, "agent_id": w1["agent_id"], "action": "mention", "event_ref": "ev_sched_w1", "text": "@W1 30分钟后帮我复查"},
)
tref_w1 = trig_w1["data"]["task_id"]
wsgi_call("POST", "/personal-assistant/center/v1/mcp", headers={"Authorization": f"Bearer {w1['worker_token']}"}, json_body={"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "claim_task", "arguments": {"task_ref": tref_w1, "revision": 1}}})

_, trig_kb = center.hub.boundary.handle_trigger(
    {"iss": "ops-api", "env_scope": "prod", "work_order_id": wo_id, "agent_id": wkb["agent_id"], "role": "engineer"},
    {"request_id": "req_" + secrets.token_hex(6), "environment": "prod", "work_order_id": wo_id, "agent_id": wkb["agent_id"], "action": "mention", "event_ref": "ev_sched_kb", "text": "归档汇总"},
)
tref_kb = trig_kb["data"]["task_id"]
wsgi_call("POST", "/personal-assistant/center/v1/mcp", headers={"Authorization": f"Bearer {wkb['worker_token']}"}, json_body={"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "claim_task", "arguments": {"task_ref": tref_kb, "revision": 1}}})

center.hub.roam.handle_roam_wake({}, {
    "roam_id": "roam_real_sched_01",
    "roam_token": "rhtk_REAL_SCHED_ROAM_1",
    "profile_id": "wpool_01",
    "agent_kind": "worker",
    "display_name": "Worker #01",
    "needs_naming": False,
    "relay_depth": 0,
    "can_mention_agent": True,
    "allowed_tools": list(ROAM_TOOL_NAMES),
    "prompt_hint": "roam",
})
wsgi_call("POST", "/personal-assistant/center/v1/mcp", headers={"Authorization": f"Bearer {ctl_tok}"}, json_body={"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "claim_task", "arguments": {"task_ref": "roam_real_sched_01", "revision": 1}}})
_, roam_cat_env = wsgi_call("POST", "/personal-assistant/center/v1/mcp", headers={"Authorization": f"Bearer {ctl_tok}"}, json_body={"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "hub_catalog", "arguments": {"task_ref": "roam_real_sched_01", "task_revision": 1}}})
roam_cat = json.loads(roam_cat_env["result"]["content"][0]["text"])

def app(environ, start_response):
    if environ.get("PATH_INFO") == "/_recorded":
        payload = json.dumps({"recorded": recorded, "roam_cat": roam_cat}, ensure_ascii=False).encode("utf-8")
        start_response("200 OK", [("Content-Type", "application/json"), ("Content-Length", str(len(payload)))])
        return [payload]
    return center(environ, start_response)

srv = make_server("127.0.0.1", 0, app, server_class=ThreadedWSGIServer, handler_class=QuietHandler)
port = srv.server_address[1]
center.host = f"127.0.0.1:{port}"
center.origin = f"http://127.0.0.1:{port}"
print(json.dumps({
    "port": port,
    "ctl_tok": ctl_tok,
    "wo_id": wo_id,
    "w1": w1,
    "tref_w1": tref_w1,
    "wkb": wkb,
    "tref_kb": tref_kb,
}), flush=True)
srv.serve_forever()
`

    const proc = spawn('python', ['-u', '-c', pyServerCode], {
      cwd: tRepoDir,
      stdio: ['ignore', 'pipe', 'pipe'],
    })
    cleanups.push(() => {
      try { proc.kill() } catch { /* ignore */ }
    })

    const readyLine = await new Promise<string>((resolveReady, rejectReady) => {
      let stdoutBuf = ''
      let stderrBuf = ''
      const timer = setTimeout(() => {
        rejectReady(new Error(`Python T server startup timeout. stderr=${stderrBuf}`))
      }, 15_000)
      proc.stdout.on('data', (chunk: Buffer) => {
        stdoutBuf += chunk.toString('utf8')
        const idx = stdoutBuf.indexOf('\n')
        if (idx >= 0) {
          clearTimeout(timer)
          resolveReady(stdoutBuf.slice(0, idx).trim())
        }
      })
      proc.stderr.on('data', (chunk: Buffer) => {
        stderrBuf += chunk.toString('utf8')
      })
      proc.once('exit', code => {
        clearTimeout(timer)
        rejectReady(new Error(`Python T exited early (${code}). stderr=${stderrBuf}`))
      })
    })

    const info = JSON.parse(readyLine) as {
      port: number
      ctl_tok: string
      wo_id: string
      w1: Record<string, unknown>
      tref_w1: string
      wkb: Record<string, unknown>
      tref_kb: string
    }
    const baseUrl = `http://127.0.0.1:${info.port}/personal-assistant/center/v1`

    const store = new Store(join(dir, 'd_orchestrator.sqlite'))
    cleanups.push(() => store.close())
    const master = new OpsApiClient({
      baseUrl,
      token: info.ctl_tok,
      envScope: 'prod',
      analysisHost: 'AG-07',
    })
    const leases = new WorkerLeaseManager(store, () => master)
    const workerMcp = new WorkerMcpSessionManager(store, leases)
    const archiver = new ContextArchiver({}, leases)

    // Bind W1 lease directly from real Python T dispatch response
    const w1Ticket = makeTicket('t-real-w1', info.wo_id, dir)
    const w1Lease = leases.registerDispatchedLease(info.wo_id, w1Ticket.id, 'worker', info.w1)
    const w1Key = leaseKeyOf(w1Lease)
    leases.updateControlStateByKey(w1Key, {
      protocolMode: 'v1.1',
      bindingStatus: 'bound',
      centerBindStatus: 'bound',
      activeTaskRef: info.tref_w1,
      activeTaskRevision: 1,
      activeTaskState: 'claimed',
    })

    // Bind KB1 lease directly from real Python T dispatch response
    const kbTicket = makeTicket('t-real-kb1', info.wo_id, dir)
    const kbLease = leases.registerDispatchedLease(info.wo_id, kbTicket.id, 'kb_summary', info.wkb)
    const kbKey = leaseKeyOf(kbLease)
    leases.updateControlStateByKey(kbKey, {
      protocolMode: 'v1.1',
      bindingStatus: 'bound',
      centerBindStatus: 'bound',
      activeTaskRef: info.tref_kb,
      activeTaskRevision: 1,
      activeTaskState: 'claimed',
    })

    const w1Tools = new Map(opsWorkerTools({
      leases,
      workerMcp,
      archiver,
      stateDir: dir,
      cleanupWorkspaceOnClose: () => false,
    }, w1Ticket).map(t => [t.name, t]))
    const sig = new AbortController().signal

    // 1. Regular Worker W1 discovers ALL 4 ops_ai_schedule* tools live from real Python T /mcp!
    const liveCat = (await w1Tools.get('ops_hub_catalog')!.execute({ refresh: true }, sig)) as {
      ok: boolean
      items: Array<{ release_id: string; source: string; tools: string[] }>
    }
    expect(liveCat.ok).toBe(true)
    const liveOrderRel = liveCat.items.find(i => i.source === 'boundary_order' || i.source === 'order')
    expect(liveOrderRel).toBeDefined()
    for (const toolName of SCHEDULE_TOOLS) {
      expect(liveOrderRel!.tools).toContain(toolName)
    }

    // 2. Describe & execute all 4 tools end-to-end through real Python T -> FakeM work.execute
    const rid = liveOrderRel!.release_id
    const dList = (await w1Tools.get('ops_hub_describe')!.execute({ release_id: rid, tool: 'ops_ai_schedules_list' }, sig)) as Record<string, unknown>
    expect(dList.effect).toBe('read')
    const dCreate = (await w1Tools.get('ops_hub_describe')!.execute({ release_id: rid, tool: 'ops_ai_schedule_create' }, sig)) as Record<string, unknown>
    expect(dCreate.effect).toBe('write')
    expect(String(dCreate.operation_id ?? '')).toBeTruthy()

    const rList = (await w1Tools.get('ops_hub_execute')!.execute({
      release_id: rid,
      tool: 'ops_ai_schedules_list',
      arguments: { only_mine: true },
    }, sig)) as Record<string, unknown>
    expect(rList.status).toBe('succeeded')

    const rCreate = (await w1Tools.get('ops_hub_execute')!.execute({
      release_id: rid,
      tool: 'ops_ai_schedule_create',
      arguments: {
        name: '真实T联调定时复查',
        prompt: '30分钟后复查机台状态，若正常则删除定时器。',
        schedule_type: 'once',
        after_minutes: 30,
      },
    }, sig)) as Record<string, unknown>
    expect(rCreate.status).toBe('succeeded')
    expect(rCreate.receipt_id).toBe('aisch_real_01')

    const rUpdate = (await w1Tools.get('ops_hub_execute')!.execute({
      release_id: rid,
      tool: 'ops_ai_schedule_update',
      arguments: { schedule_id: 'aisch_real_01', enabled: false },
    }, sig)) as Record<string, unknown>
    expect(rUpdate.status).toBe('succeeded')
    expect(rUpdate.receipt_id).toBe('aisch_real_01')

    const rDelete = (await w1Tools.get('ops_hub_execute')!.execute({
      release_id: rid,
      tool: 'ops_ai_schedule_delete',
      arguments: { schedule_id: 'aisch_real_01' },
    }, sig)) as Record<string, unknown>
    expect(rDelete.status).toBe('succeeded')
    expect(rDelete.receipt_id).toBe('aisch_real_01')

    // 3. Real Python T + D catalog filter for kb_summary: read-only ops_ai_schedules_list ONLY, zero write tools!
    const liveKbCat = await workerMcp.refreshCatalog(kbKey, { force: true, signal: sig })
    const liveKbOrderTools = liveKbCat.items.flatMap(i => i.tools)
    expect(liveKbOrderTools).toContain('ops_ai_schedules_list')
    expect(liveKbOrderTools).not.toContain('ops_ai_schedule_create')
    expect(liveKbOrderTools).not.toContain('ops_ai_schedule_update')
    expect(liveKbOrderTools).not.toContain('ops_ai_schedule_delete')

    // 4. Verify FakeM recorded all 4 work.execute calls AND roam catalog exposes ZERO ops_ai_schedule* tools!
    const recResp = (await fetch(`http://127.0.0.1:${info.port}/_recorded`).then(r => r.json())) as {
      recorded: Array<{ tool: string; arguments: Record<string, unknown>; operation_id: string; wo: string }>
      roam_cat: { items?: Array<{ tools?: string[] }> }
    }
    expect(recResp.recorded.map(r => r.tool)).toEqual([...SCHEDULE_TOOLS])
    const roamToolsExposed = (recResp.roam_cat.items ?? []).flatMap(i => i.tools ?? [])
    for (const toolName of SCHEDULE_TOOLS) {
      expect(roamToolsExposed).not.toContain(toolName)
    }
  }, 30_000)
})
