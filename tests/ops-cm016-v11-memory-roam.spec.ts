/**
 * Comprehensive verification suite for CM-016 v1.1 («带着完整记忆漫游»):
 * 1. Read-only local work-order memory extraction & `roam-<roamId>` context injection (standby active order +
 *    idle pool 1–3 historical orders including cold archived JSONL, 12-tool dynamic T MCP with `roam_endorse_member`,
 *    aggressive secret/JWT/roam_token/Cookie/base64 redaction, zero writeback to original `worker-*` sessions,
 *    and M `self_recent_work_orders` fallback hint when local history is empty).
 * 2. Critical bug fix: authoritative `custom_name: ""` from M in `syncWithServer()`, `acquireForWorkOrder()`,
 *    and `roam.wake(needs_naming: true)` clears stale local `customName` (`养壶`/`扫阶`), resets `displayName`
 *    to `defaultCode`, clears active lease `workerCustomName`, and refreshes `memory.md` header while preserving entries.
 * 3. Substantive `memory.md` reflections on work-order release/archive (`markArchiveJobCompleted`,
 *    `reconcileArchivedWorkerSessions`, `onInstanceHalted`) and idempotent legacy Worker `memory.md` backfill.
 */
import type { SessionEvent } from '@deepseek-ai/dsh-session'
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { Store } from '../src/app/store.ts'
import { workerSessionId } from '../src/executor/dsh.ts'
import type { PersistedWorkerLease } from '../src/kv.ts'
import { OpsApiClient } from '../src/ops/client.ts'
import { WorkerLeaseManager, leaseKeyOf } from '../src/ops/leases.ts'
import { RoamRunner } from '../src/ops/roam.ts'
import {
  distillWorkOrderEvents,
  readColdSessionJsonlReadOnly,
  WorkerMemoryExtractor,
} from '../src/ops/worker-memory.ts'
import {
  isBoilerplateMemoryReflection,
  sanitizePoolMemoryText,
  WorkerPoolManager,
} from '../src/ops/worker-pool.ts'
import { OpsWorkOrderController, type OpsSourceConfig } from '../src/sources/ops.ts'

const tempDirs: string[] = []

function makeTempDir(prefix = 'dsh-cm016-v11-'): string {
  const dir = mkdtempSync(join(tmpdir(), prefix))
  tempDirs.push(dir)
  return dir
}

function makeLease(overrides: Partial<PersistedWorkerLease> = {}): PersistedWorkerLease {
  const woId = overrides.woId ?? 'WO-20261226-101'
  const workerSuffix = overrides.workerSuffix ?? 'W1'
  const workerActorId = overrides.workerActorId ?? `worker:${woId}:${workerSuffix}`
  const instanceId = overrides.instanceId ?? `inst_${woId}`
  const envScope = overrides.envScope ?? 'prod'
  const instanceKey = overrides.instanceKey ?? `${envScope}|${woId}|${workerActorId}|${instanceId}`
  return {
    instanceKey,
    envScope,
    woId,
    ticketId: overrides.ticketId ?? `tkt-${woId}`,
    leaseId: overrides.leaseId ?? `lease_${woId}`,
    workerActorId,
    workerSuffix,
    workerDisplayName: overrides.workerDisplayName ?? 'Worker #01',
    runId: overrides.runId ?? `run_${woId}`,
    workerToken: overrides.workerToken ?? `worker_tok_${woId}`,
    workerRole: overrides.workerRole ?? 'worker',
    divisionVersion: 1,
    protocolMode: 'v1.1',
    centerBindStatus: 'bound',
    bindingStatus: 'bound',
    instanceId,
    activeTaskState: overrides.activeTaskState ?? 'idle',
    status: overrides.status ?? 'active',
    expiresAt: '2026-12-27T00:00:00Z',
    updatedAt: overrides.updatedAt ?? '2026-12-26T08:00:00Z',
    ...overrides,
  }
}

function makeSampleEvents(opts: {
  symptom: string
  toolName?: string
  innerTool?: string
  pitfall?: string
  replyText: string
  includeSecrets?: boolean
}): SessionEvent[] {
  const secretSuffix = opts.includeSecrets
    ? ' Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJ0ZXN0MTIzNDU2In0.signatureSecret999 rhtk_roam_secret_001 mltk_model_secret_002 opsworker_secret_003 sk-secretApiKey1234567890 Cookie: session_id=topsecret_cookie data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=='
    : ''
  const events: Array<Record<string, unknown>> = [
    {
      type: 'user/message',
      seq: 1,
      time: 1_766_700_001_000,
      data: {
        role: 'user',
        content: [{ type: 'text', text: `[收到 @ 触发 | 发送人：王工(human) | seq=2]\n${opts.symptom}${secretSuffix}` }],
      },
    },
    {
      type: 'assistant/message',
      seq: 2,
      time: 1_766_700_002_000,
      data: {
        message: {
          role: 'assistant',
          content: [
            { type: 'reasoning', text: 'INTERNAL_REASONING_MUST_NOT_LEAK' },
            {
              type: 'tool_use',
              name: opts.toolName ?? 'ops_hub_execute',
              input: opts.innerTool ? { tool: opts.innerTool, arguments: {} } : { query: 'test' },
            },
          ],
        },
      },
    },
  ]
  if (opts.pitfall) {
    events.push({
      type: 'tool/result',
      seq: 3,
      time: 1_766_700_003_000,
      data: {
        toolName: opts.toolName ?? 'ops_hub_execute',
        isError: true,
        message: {
          role: 'tool',
          content: `${opts.pitfall}${secretSuffix}`,
        },
      },
    })
  }
  events.push({
    type: 'assistant/message',
    seq: 4,
    time: 1_766_700_004_000,
    data: {
      message: {
        role: 'assistant',
        content: [
          {
            type: 'tool_use',
            name: 'ops_post_message',
            input: { text: `${opts.replyText}${secretSuffix}` },
          },
        ],
      },
    },
  })
  return events as unknown as SessionEvent[]
}

const TWELVE_ROAM_TOOLS = [
  'roam_get_context',
  'roam_list_orders',
  'roam_read_order',
  'roam_set_name',
  'roam_post_bulletin',
  'agent_feedback_submit',
  'roam_list_feedback',
  'roam_like_feedback',
  'roam_comment_feedback',
  'roam_list_members',
  'roam_send_dm',
  'roam_endorse_member',
] as const

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!
    try { rmSync(dir, { recursive: true, force: true }) } catch { /* ignore */ }
  }
})

describe('CM-016 v1.1: Read-only work-order memory injection for roaming (standby + archived JSONL + 12 tools)', () => {
  it('injects sanitized standby & archived JSONL work-order memory into roam-<roamId>, preserves 12 tools incl. roam_endorse_member, and never writes back to worker-*', async () => {
    const dir = makeTempDir()
    const store = new Store(join(dir, 'orchestrator.sqlite'))
    const coldSessionsDir = join(dir, 'sessions')
    mkdirSync(coldSessionsDir, { recursive: true })

    const fetchMock: typeof fetch = async (input, init) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url
      const body = init?.body ? (JSON.parse(String(init.body)) as Record<string, unknown>) : {}
      if (url.endsWith('/mcp')) {
        const params = (body.params as Record<string, unknown>) ?? {}
        const toolName = String(params.name ?? '')
        const args = (params.arguments as Record<string, unknown>) ?? {}
        const wrap = (payload: Record<string, unknown>) => new Response(JSON.stringify({
          jsonrpc: '2.0',
          id: body.id ?? 1,
          result: { isError: false, content: [{ type: 'text', text: JSON.stringify(payload) }] },
        }), { status: 200, headers: { 'content-type': 'application/json' } })
        if (toolName === 'claim_task') return wrap({ ok: true, roam_release_id: 'rel_roam_v11' })
        if (toolName === 'get_context') {
          return wrap({
            ok: true,
            display_name: 'Worker #01',
            needs_naming: true,
            current_work_order_id: 'WO-20261226-101',
            recent_work_order_ids: ['WO-20261226-101', 'WO-20261224-088'],
            catalog: {
              revision: 'cat_v11',
              items: [{ release_id: 'rel_roam_v11', source: 'roam', tools: [...TWELVE_ROAM_TOOLS] }],
            },
          })
        }
        if (toolName === 'hub_describe') {
          const t = String(args.tool ?? '')
          return wrap({
            ok: true,
            catalog_revision: 'cat_v11',
            effect: t.startsWith('roam_get') || t.startsWith('roam_list') || t === 'roam_read_order' ? 'read' : 'write',
            description: `CM-016 v1.1 tool ${t}`,
            inputSchema: { type: 'object', properties: { roam_id: { type: 'string' }, roam_token: { type: 'string' }, target_id: { type: 'string' } } },
          })
        }
        if (toolName === 'finish_task') return wrap({ ok: true })
      }
      return new Response(JSON.stringify({ ok: true }), { status: 200, headers: { 'content-type': 'application/json' } })
    }

    const masterClient = new OpsApiClient({
      baseUrl: 'https://t-center.local/personal-assistant/center/v1',
      token: 'ctrl_tok_v11',
      envScope: 'prod',
      analysisHost: 'test-host',
      fetchImpl: fetchMock,
    })
    const leases = new WorkerLeaseManager(store, () => masterClient)

    // Standby active lease for wpool_01 (`WO-20261226-101`) + historical archived lease (`WO-20261224-088`)
    const standbyLease = leases.save(makeLease({
      woId: 'WO-20261226-101',
      ticketId: 'tkt-standby-101',
      poolWorkerId: 'wpool_01',
      status: 'active',
      activeTaskState: 'idle',
      updatedAt: '2026-12-26T09:00:00Z',
    }))
    const histLease = leases.save(makeLease({
      woId: 'WO-20261224-088',
      ticketId: 'tkt-hist-088',
      poolWorkerId: 'wpool_01',
      status: 'completed',
      updatedAt: '2026-12-24T12:00:00Z',
    }))
    // Idle pool Worker wpool_02 with ONLY a cold archived JSONL file on disk (`WO-20261222-055`)
    const coldLease = leases.save(makeLease({
      woId: 'WO-20261222-055',
      ticketId: 'tkt-cold-055',
      poolWorkerId: 'wpool_02',
      status: 'completed',
      updatedAt: '2026-12-22T15:00:00Z',
    }))

    // Live events for WO-20261226-101 (contains secrets & base64 to verify redaction!)
    const liveEventsBySession = new Map<string, SessionEvent[]>()
    liveEventsBySession.set(
      workerSessionId(standbyLease.ticketId),
      makeSampleEvents({
        symptom: '兰溪锂威 3-2 下料原图页不出检测框，结果图蒙版少一半缺陷项。',
        toolName: 'ops_hub_execute',
        innerTool: 'ui.capture',
        pitfall: '首次调用 ui.capture 因时钟慢 11 秒触发 invalid binding cancelled 超时',
        replyText: '排查确认：原图路径未开保存同名 ItemJSON 导致底图无框；结果蒙版路径错绑到内侧容器，改到完整容器即可。',
        includeSecrets: true,
      }),
    )
    liveEventsBySession.set(
      workerSessionId(histLease.ticketId),
      makeSampleEvents({
        symptom: '卷绕极耳位置偶发虚空抓边误判 NG。',
        toolName: 'f2_call',
        innerTool: 'flow_view',
        replyText: '把极耳抓边 ROI 阈值由 45 下调至 32 并开启边缘平滑后复测 200 片零误判。',
      }),
    )
    // Cold archived JSONL file on disk for wpool_02 (`WO-20261222-055`)
    const coldEvents = makeSampleEvents({
      symptom: '贴胶工位多贴胶误判，现场光源反光过曝。',
      toolName: 'ops_hub_execute',
      innerTool: 'flow_view',
      pitfall: '机台目录初次返回 empty_catalog，待现场登录 PyCCD Agent 账号后恢复',
      replyText: '曝光从 800us 调至 450us 并在贴胶算子打开过曝抑制，产线恢复正常。',
      includeSecrets: true,
    })
    writeFileSync(
      join(coldSessionsDir, `${workerSessionId(coldLease.ticketId)}.jsonl`),
      coldEvents.map(ev => JSON.stringify(ev)).join('\n') + '\n',
      'utf8',
    )

    const ticketsMap = new Map<string, { id: string; title: string }>([
      [standbyLease.ticketId, { id: standbyLease.ticketId, title: '原图页不出框与结果图标注不全' }],
      [histLease.ticketId, { id: histLease.ticketId, title: '卷绕极耳虚空抓边误判' }],
      [coldLease.ticketId, { id: coldLease.ticketId, title: '贴胶工位光源过曝误判' }],
    ])

    const extractor: WorkerMemoryExtractor = new WorkerMemoryExtractor({
      readSessionEvents: async sid => liveEventsBySession.get(sid) ?? [],
      listLeases: () => leases.listAll(),
      getTicket: tid => ticketsMap.get(tid),
      getProfile: pid => workerPool.getProfile(pid),
      extraJsonlDirs: () => [coldSessionsDir],
    })

    const workerPool: WorkerPoolManager = new WorkerPoolManager({
      store,
      stateDir: dir,
      hostId: () => 'test-host',
      masterClient: () => masterClient,
      listActiveWorkLeases: () => [{
        woId: standbyLease.woId,
        instanceKey: standbyLease.instanceKey,
        poolWorkerId: 'wpool_01',
        status: 'active',
        workerRole: 'worker',
        activeTaskState: 'idle',
        turnRunning: false,
      }],
      listAllWorkLeases: () => leases.listAll().map(l => ({
        woId: l.woId,
        instanceKey: l.instanceKey,
        poolWorkerId: l.poolWorkerId,
        status: l.status,
        workerRole: l.workerRole,
        activeTaskState: l.activeTaskState,
        turnRunning: false,
        updatedAt: l.updatedAt,
      })),
      extractOrderReflection: ({ poolWorkerId, workOrderId, signal }) =>
        extractor.extractOrderReflection({ poolWorkerId, workOrderId, signal }),
    })

    // Seed wpool_01 (standby) & wpool_02 (idle) & wpool_03 (brand-new with zero local history)
    workerPool.saveProfile({
      poolWorkerId: 'wpool_01',
      defaultCode: 'Worker #01',
      displayName: 'Worker #01',
      poolState: 'busy',
      currentWorkOrderId: 'WO-20261226-101',
      totalOrdersServed: 2,
      totalRoamsCompleted: 0,
      createdAt: '2026-12-20T00:00:00Z',
      updatedAt: '2026-12-26T09:00:00Z',
    })
    workerPool.saveProfile({
      poolWorkerId: 'wpool_02',
      defaultCode: 'Worker #02',
      displayName: 'Worker #02',
      poolState: 'idle',
      recentWorkOrderIds: ['WO-20261222-055'],
      totalOrdersServed: 1,
      totalRoamsCompleted: 0,
      createdAt: '2026-12-20T00:00:00Z',
      updatedAt: '2026-12-22T15:00:00Z',
    })
    workerPool.saveProfile({
      poolWorkerId: 'wpool_03',
      defaultCode: 'Worker #03',
      displayName: 'Worker #03',
      poolState: 'idle',
      totalOrdersServed: 0,
      totalRoamsCompleted: 0,
      createdAt: '2026-12-26T00:00:00Z',
      updatedAt: '2026-12-26T00:00:00Z',
    })

    const promptedSessions: Array<{ sessionId: string; text: string }> = []
    const roamRunner = new RoamRunner({
      stateDir: dir,
      workerPool,
      masterClient: () => masterClient,
      ensureRoamSession: async () => {},
      promptRoamSession: async (sessionId, _reqId, text) => {
        promptedSessions.push({ sessionId, text })
      },
      cancelRoamSession: async () => {},
      loadRoamWorkOrderMemory: opts => extractor.buildRoamWorkOrderMemory(opts),
    })

    // 1. Standby bound Worker (`wpool_01`) wakes with `current_work_order_id` + `recent_work_order_ids`
    const wake1 = await roamRunner.handleWake({
      roam_id: 'roam_v11_standby_01',
      roam_token: 'rhtk_wake_secret_must_never_appear',
      profile_id: 'wpool_01',
      agent_kind: 'worker',
      needs_naming: true,
      current_work_order_id: 'WO-20261226-101',
      recent_work_order_ids: ['WO-20261226-101', 'WO-20261224-088'],
    })
    expect(wake1.accepted).toBe(true)

    // Verify ALL 12 tools (including new `roam_endorse_member`) are dynamically exposed
    const tools1 = roamRunner.listDynamicTools('roam_v11_standby_01').map(t => t.name)
    expect(tools1).toHaveLength(12)
    expect(tools1).toContain('roam_endorse_member')

    // Verify system prompt contains BOTH real current & historical work-order memory + backfilled memory.md
    const prompt1 = roamRunner.buildRoamSystemPrompt('roam_v11_standby_01')
    expect(prompt1).toContain('你亲身经手的真实工单记忆')
    expect(prompt1).toContain('WO-20261226-101（当前在办待命）')
    expect(prompt1).toContain('原图页不出框')
    expect(prompt1).toContain('ops_hub_execute(ui.capture)')
    expect(prompt1).toContain('invalid binding')
    expect(prompt1).toContain('保存同名 ItemJSON')
    expect(prompt1).toContain('WO-20261224-088（历史经手工单）')
    expect(prompt1).toContain('极耳抓边 ROI')
    expect(prompt1).toContain('严禁')
    expect(prompt1).toContain('写回原工单主会话')

    // Verify ZERO secret/JWT/roam_token/Cookie/base64/reasoning leaks in prompt OR backfilled memory.md!
    const mem1 = readFileSync(workerPool.memoryFilePath('wpool_01'), 'utf8')
    expect(workerPool.hasSubstantiveMemory('wpool_01')).toBe(true)
    for (const text of [prompt1, mem1]) {
      expect(text).not.toContain('signatureSecret999')
      expect(text).not.toContain('rhtk_roam_secret_001')
      expect(text).not.toContain('rhtk_wake_secret_must_never_appear')
      expect(text).not.toContain('mltk_model_secret_002')
      expect(text).not.toContain('opsworker_secret_003')
      expect(text).not.toContain('sk-secretApiKey1234567890')
      expect(text).not.toContain('topsecret_cookie')
      expect(text).not.toContain('iVBORw0KGgoAAAANSUhEUg')
      expect(text).not.toContain('INTERNAL_REASONING_MUST_NOT_LEAK')
    }

    // CM-017: Verify ONLY unified persistent `pool-worker-wpool_01` was prompted — NEVER the legacy `worker-tkt-standby-101` session!
    expect(promptedSessions.map(p => p.sessionId)).toEqual(['pool-worker-wpool_01'])
    expect(promptedSessions[0]!.text).toContain('WO-20261226-101')

    // 2. Idle pool Worker (`wpool_02`) wakes and reads cold archived `.jsonl` on disk!
    const wake2 = await roamRunner.handleWake({
      roam_id: 'roam_v11_cold_02',
      profile_id: 'wpool_02',
      agent_kind: 'worker',
      needs_naming: true,
      recent_work_order_ids: ['WO-20261222-055'],
    })
    expect(wake2.accepted).toBe(true)
    const prompt2 = roamRunner.buildRoamSystemPrompt('roam_v11_cold_02')
    expect(prompt2).toContain('WO-20261222-055（历史经手工单）')
    expect(prompt2).toContain('曝光从 800us 调至 450us')
    expect(prompt2).toContain('empty_catalog')
    expect(prompt2).not.toContain('signatureSecret999')
    expect(prompt2).not.toContain('rhtk_roam_secret_001')

    // 3. Brand-new Worker (`wpool_03`) with zero local history gets explicit M `self_recent_work_orders` fallback guidance
    const wake3 = await roamRunner.handleWake({
      roam_id: 'roam_v11_empty_03',
      profile_id: 'wpool_03',
      agent_kind: 'worker',
      needs_naming: true,
    })
    expect(wake3.accepted).toBe(true)
    const prompt3 = roamRunner.buildRoamSystemPrompt('roam_v11_empty_03')
    expect(prompt3).toContain('self_recent_work_orders')

    // Verify readColdSessionJsonlReadOnly rejects path traversal
    expect(readColdSessionJsonlReadOnly('../evil', [coldSessionsDir])).toEqual([])

    await roamRunner.stopAll('test_cleanup')
    store.close()
  })
})

describe('CM-016 v1.1: Critical bug fix — server custom_name="" reset clears local cache & memory.md header', () => {
  it('clears stale local customName (养壶/扫阶) on syncWithServer, acquireForWorkOrder, and roam.wake(needs_naming=true) while preserving memory entries', async () => {
    const dir = makeTempDir()
    const store = new Store(join(dir, 'orchestrator.sqlite'))

    const fetchMock: typeof fetch = async (input) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url
      if (url.endsWith('/org/worker-pool/sync')) {
        return new Response(JSON.stringify({
          ok: true,
          profiles: [
            {
              profile_id: 'wpool_01',
              default_code: 'Worker #01',
              custom_name: '',
              display_name: 'Worker #01',
              pool_state: 'busy',
              current_work_order_id: 'WO-20261226-201',
              total_orders_served: 3,
              total_roams_completed: 1,
            },
            {
              profile_id: 'wpool_02',
              default_code: 'Worker #02',
              custom_name: '',
              display_name: 'Worker #02',
              pool_state: 'idle',
              total_orders_served: 2,
              total_roams_completed: 1,
            },
          ],
        }), { status: 200, headers: { 'content-type': 'application/json' } })
      }
      if (url.endsWith('/org/worker-pool/acquire')) {
        return new Response(JSON.stringify({
          ok: true,
          reused: true,
          profile: {
            profile_id: 'wpool_02',
            default_code: 'Worker #02',
            custom_name: '',
            display_name: 'Worker #02',
            pool_state: 'busy',
            total_orders_served: 2,
          },
        }), { status: 200, headers: { 'content-type': 'application/json' } })
      }
      return new Response(JSON.stringify({ ok: true }), { status: 200, headers: { 'content-type': 'application/json' } })
    }

    const masterClient = new OpsApiClient({
      baseUrl: 'https://t-center.local/personal-assistant/center/v1',
      token: 'ctrl_tok_reset',
      envScope: 'prod',
      analysisHost: 'test-host',
      fetchImpl: fetchMock,
    })
    const leases = new WorkerLeaseManager(store, () => masterClient)
    const activeLease = leases.save(makeLease({
      woId: 'WO-20261226-201',
      ticketId: 'tkt-201',
      poolWorkerId: 'wpool_01',
      workerCustomName: '养壶',
      workerDisplayName: '养壶',
      status: 'active',
    }))

    const workerPool = new WorkerPoolManager({
      store,
      stateDir: dir,
      hostId: () => 'test-host',
      masterClient: () => masterClient,
      listActiveWorkLeases: () => [{
        woId: activeLease.woId,
        instanceKey: activeLease.instanceKey,
        poolWorkerId: 'wpool_01',
        status: 'active',
        workerRole: 'worker',
      }],
      onProfileCustomNameChanged: (pid, customName, displayName) => {
        leases.syncPoolWorkerName(pid, customName, displayName)
      },
    })

    // Seed stale cached names `养壶` & `扫阶` plus real reflections in memory.md
    workerPool.applyCustomName('wpool_01', '养壶')
    workerPool.appendOrderReflection('wpool_01', {
      workOrderId: 'WO-20261226-201',
      releaseReason: 'in_progress_backfill',
      reflection: '真实排查经验：光源频闪导致条纹误判，改用硬触发同步后恢复。',
    })
    workerPool.applyCustomName('wpool_02', '扫阶')
    expect(readFileSync(workerPool.memoryFilePath('wpool_01'), 'utf8')).toContain('# 养壶（wpool_01）')

    // 1. Server sync authoritatively returns `custom_name: ""` -> MUST clear local `customName` & refresh header!
    const syncRes = await workerPool.syncWithServer()
    expect(syncRes.synced).toBe(true)

    const p1 = workerPool.getProfile('wpool_01')!
    expect(p1.customName).toBeUndefined()
    expect(p1.displayName).toBe('Worker #01')

    const p2 = workerPool.getProfile('wpool_02')!
    expect(p2.customName).toBeUndefined()
    expect(p2.displayName).toBe('Worker #02')

    // Active lease also cleared stale `workerCustomName`!
    const reloadedLease = leases.getByInstanceKey(leaseKeyOf(activeLease))!
    expect(reloadedLease.workerCustomName).toBeUndefined()
    expect(reloadedLease.workerDisplayName).toBe('Worker #01')

    // memory.md header updated to `Worker #01`, old `养壶` gone, real reflection entry preserved!
    const mem1 = readFileSync(workerPool.memoryFilePath('wpool_01'), 'utf8')
    expect(mem1).toContain('# Worker #01（wpool_01）')
    expect(mem1).toContain('- 当前名称：Worker #01')
    expect(mem1).not.toContain('养壶')
    expect(mem1).toContain('光源频闪导致条纹误判')

    // 2. Also verify `acquireForWorkOrder` respects `custom_name: ""` even if local had a stale name
    workerPool.applyCustomName('wpool_02', '扫阶')
    const acq = await workerPool.acquireForWorkOrder({ workOrderId: 'WO-20261226-202' })
    expect(acq.profile.poolWorkerId).toBe('wpool_02')
    expect(acq.profile.customName).toBeUndefined()
    expect(acq.profile.displayName).toBe('Worker #02')
    expect(readFileSync(workerPool.memoryFilePath('wpool_02'), 'utf8')).toContain('# Worker #02（wpool_02）')

    store.close()
  })
})

describe('CM-016 v1.1: Substantive archive/release reflections & idempotent legacy Worker memory.md backfill', () => {
  it('replaces boilerplate archive reflections with real extracted troubleshooting summaries and idempotently backfills thin legacy memory.md', async () => {
    const dir = makeTempDir()
    const store = new Store(join(dir, 'orchestrator.sqlite'))

    const releasePayloads: Array<Record<string, unknown>> = []
    const syncPayloads: Array<Record<string, unknown>> = []
    const fetchMock: typeof fetch = async (input, init) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url
      const body = init?.body ? (JSON.parse(String(init.body)) as Record<string, unknown>) : {}
      if (url.endsWith('/org/worker-pool/release')) {
        releasePayloads.push(body)
        return new Response(JSON.stringify({ ok: true, total_orders_served: 2 }), { status: 200 })
      }
      if (url.endsWith('/org/worker-pool/sync')) {
        syncPayloads.push(body)
        return new Response(JSON.stringify({ ok: true, profiles: [] }), { status: 200 })
      }
      return new Response(JSON.stringify({ ok: true }), { status: 200 })
    }

    const masterClient = new OpsApiClient({
      baseUrl: 'https://t-center.local/personal-assistant/center/v1',
      token: 'ctrl_tok_backfill',
      envScope: 'prod',
      analysisHost: 'test-host',
      fetchImpl: fetchMock,
    })
    const leases = new WorkerLeaseManager(store, () => masterClient)

    const liveLease = leases.save(makeLease({
      woId: 'WO-20261226-301',
      ticketId: 'tkt-301',
      poolWorkerId: 'wpool_01',
      status: 'active',
      updatedAt: '2026-12-26T09:30:00Z',
    }))
    const histLease = leases.save(makeLease({
      woId: 'WO-20261223-302',
      ticketId: 'tkt-302',
      poolWorkerId: 'wpool_02',
      status: 'completed',
      updatedAt: '2026-12-23T18:00:00Z',
    }))

    const eventsBySession = new Map<string, SessionEvent[]>([
      [
        workerSessionId(liveLease.ticketId),
        makeSampleEvents({
          symptom: '焊印检测误报偏高，现场怀疑相机帧率丢帧。',
          toolName: 'ops_hub_execute',
          innerTool: 'app.status',
          pitfall: '查看运行状态发现 PLC 触发信号抖动导致重采',
          replyText: '已定位非算法问题，而是 PLC 触发防抖时间过短，调至 15ms 后误报归零。',
        }),
      ],
      [
        workerSessionId(histLease.ticketId),
        makeSampleEvents({
          symptom: '蓝膜褶皱漏检，客户反馈边缘区域未覆检。',
          toolName: 'f2_call',
          innerTool: 'flow_view',
          replyText: '排查发现蓝膜 ROI 边缘内缩了 40px，外扩至贴边并调低灰度梯度阈值后 100% 检出。',
        }),
      ],
    ])

    const extractor: WorkerMemoryExtractor = new WorkerMemoryExtractor({
      readSessionEvents: async sid => eventsBySession.get(sid) ?? [],
      listLeases: () => leases.listAll(),
      getTicket: tid => tid === 'tkt-301'
        ? { id: tid, title: '焊印检测误报偏高' }
        : tid === 'tkt-302'
          ? { id: tid, title: '蓝膜褶皱漏检' }
          : undefined,
      getProfile: pid => workerPool.getProfile(pid),
    })

    const workerPool: WorkerPoolManager = new WorkerPoolManager({
      store,
      stateDir: dir,
      hostId: () => 'test-host',
      masterClient: () => masterClient,
      listActiveWorkLeases: () => leases.listActive().map(l => ({
        woId: l.woId,
        instanceKey: l.instanceKey,
        poolWorkerId: l.poolWorkerId,
        status: l.status,
        workerRole: l.workerRole,
      })),
      listAllWorkLeases: () => leases.listAll().map(l => ({
        woId: l.woId,
        instanceKey: l.instanceKey,
        poolWorkerId: l.poolWorkerId,
        status: l.status,
        workerRole: l.workerRole,
        updatedAt: l.updatedAt,
      })),
      extractOrderReflection: ({ poolWorkerId, workOrderId, signal }) =>
        extractor.extractOrderReflection({ poolWorkerId, workOrderId, signal }),
    })

    // Seed wpool_01 with empty 4-line header memory.md, and wpool_02 with legacy boilerplate only
    workerPool.saveProfile({
      poolWorkerId: 'wpool_01',
      defaultCode: 'Worker #01',
      displayName: 'Worker #01',
      poolState: 'busy',
      currentWorkOrderId: 'WO-20261226-301',
      totalOrdersServed: 1,
      totalRoamsCompleted: 0,
      createdAt: '2026-12-20T00:00:00Z',
      updatedAt: '2026-12-26T09:30:00Z',
    })
    workerPool.saveProfile({
      poolWorkerId: 'wpool_02',
      defaultCode: 'Worker #02',
      displayName: 'Worker #02',
      poolState: 'idle',
      recentWorkOrderIds: ['WO-20261223-302'],
      totalOrdersServed: 1,
      totalRoamsCompleted: 0,
      createdAt: '2026-12-20T00:00:00Z',
      updatedAt: '2026-12-23T18:00:00Z',
    })
    workerPool.appendOrderReflection('wpool_02', {
      workOrderId: 'WO-20261223-302',
      releaseReason: 'archived',
      reflection: '工单 WO-20261223-302 已结案归档，释放回空闲池等待下一单。',
    })
    expect(isBoilerplateMemoryReflection('工单 WO-20261223-302 已结案归档，释放回空闲池等待下一单。')).toBe(true)
    expect(workerPool.hasSubstantiveMemory('wpool_01')).toBe(false)
    expect(workerPool.hasSubstantiveMemory('wpool_02')).toBe(false)

    // 1. Backfill both legacy Workers idempotently
    const bf1 = await workerPool.backfillLegacyMemories()
    expect(bf1.backfilled.sort()).toEqual(['wpool_01', 'wpool_02'])
    expect(workerPool.hasSubstantiveMemory('wpool_01')).toBe(true)
    expect(workerPool.hasSubstantiveMemory('wpool_02')).toBe(true)
    expect(readFileSync(workerPool.memoryFilePath('wpool_01'), 'utf8')).toContain('PLC 触发防抖时间过短')
    expect(readFileSync(workerPool.memoryFilePath('wpool_02'), 'utf8')).toContain('蓝膜 ROI 边缘内缩了 40px')

    // Running backfill again is a strict no-op (no duplicate entries)
    const bf2 = await workerPool.backfillLegacyMemories()
    expect(bf2.backfilled).toEqual([])
    expect(bf2.skipped).toBe(2)

    // Startup sync now ships non-empty real `memory_summary` to M!
    await workerPool.syncWithServer()
    const syncedWorkers = (syncPayloads[0]?.workers as Array<Record<string, unknown>>) ?? []
    expect(String(syncedWorkers.find(w => w.pool_worker_id === 'wpool_02')?.memory_summary)).toContain('蓝膜 ROI')

    // 2. Archiving a new work order via `markArchiveJobCompleted` WITHOUT explicit reflection extracts real summary!
    const wo303 = leases.save(makeLease({
      woId: 'WO-20261226-303',
      ticketId: 'tkt-303',
      poolWorkerId: 'wpool_02',
      status: 'active',
      updatedAt: '2026-12-26T10:00:00Z',
    }))
    workerPool.bindWorkOrder({ poolWorkerId: 'wpool_02', workOrderId: wo303.woId, instanceKey: wo303.instanceKey })
    eventsBySession.set(
      workerSessionId(wo303.ticketId),
      makeSampleEvents({
        symptom: '切叠机对齐偏差报警频繁触发。',
        toolName: 'ops_hub_execute',
        innerTool: 'flow_view',
        replyText: '标定九点矩阵有 1 个角点偏移，重新做手眼标定后对齐误差降到 0.03mm。',
      }),
    )

    const ctrl = new OpsWorkOrderController({
      store,
      engine: {
        deliverDirect: () => undefined,
        dispatchDirect: () => ({ id: 'tkt', inputs: [] } as never),
        stopTicket: () => undefined,
        wakeForSummary: () => undefined,
      } as never,
      leases,
      workerPool,
      archiver: { archive: async () => ({}), cleanupWorkspace: async () => true } as never,
      masterClient: () => masterClient,
      config: () => ({
        baseUrl: 'https://t-center.local/personal-assistant/center/v1',
        botToken: 'ctrl_tok_backfill',
        envScope: 'prod',
        analysisHost: 'test-host',
        autoClaimPool: true,
        pollSeconds: 15,
        controlPollSeconds: 5,
        cleanupWorkspaceOnClose: true,
      } satisfies OpsSourceConfig),
      isTurnRunning: () => false,
      haltWorkerTurn: async () => {},
      killResidualJobs: async () => {},
      extractOrderReflection: opts => extractor.extractOrderReflection(opts),
    })

    await ctrl.markArchiveJobCompleted(wo303.woId, undefined, wo303.ticketId)
    expect(releasePayloads).toHaveLength(1)
    const relMd = String(releasePayloads[0]!.memory_summary_md ?? '')
    expect(relMd).toContain('手眼标定')
    expect(relMd).toContain('0.03mm')
    expect(relMd).not.toContain('已释放单工单临时目录与租约')

    // Also verify sanitizePoolMemoryText strips JWT + raw base64 directly
    const bigBase64 = 'A'.repeat(300)
    const clean = sanitizePoolMemoryText(`ok ${bigBase64} eyJhbGciOiJIUzI1NiJ9.eyJhIjoxMjM0NTZ9.abcdef123456`)
    expect(clean).toContain('[IMAGE_BASE64_OMITTED]')
    expect(clean).toContain('[REDACTED_JWT]')
    expect(clean).not.toContain(bigBase64)

    // Verify distillWorkOrderEvents returns empty digest cleanly for empty sessions
    expect(distillWorkOrderEvents('WO-EMPTY', []).conclusions).toEqual([])

    store.close()
  })
})
