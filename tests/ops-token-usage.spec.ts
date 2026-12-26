/**
 * Unit & integration verification for D-side real-time LLM Token Usage collection,
 * deterministic idempotency, subagent & kb_summary attribution, durable SQLite buffering,
 * T-only reporting (`POST /org/token-usage`), and 404/405 heartbeat piggyback fallback.
 */
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { Store } from '../src/app/store.ts'
import { Sessions } from '../src/app/sessions.ts'
import { KV, type PersistedWorkerLease } from '../src/kv.ts'
import { OpsApiClient } from '../src/ops/client.ts'
import { WorkerLeaseManager, leaseKeyOf } from '../src/ops/leases.ts'
import { RoamRunner, roamSessionId } from '../src/ops/roam.ts'
import {
  buildDeterministicTokenUsageIdempotencyKey,
  buildOpsTokenUsageEvent,
  buildRoamTokenUsageEvent,
  DEDICATED_ENDPOINT_404_COOLDOWN_MS,
  normalizeTriggerAttribution,
  roamTokenUsageOutboxKey,
  SessionTokenUsageTracker,
  TokenUsageReporter,
  type OpsTokenUsageEvent,
} from '../src/ops/token-usage.ts'
import { WorkerPoolManager } from '../src/ops/worker-pool.ts'
import { OpsWorkOrderController, type OpsSourceConfig } from '../src/sources/ops.ts'

const tempDirs: string[] = []

function createTempStore(): Store {
  const dir = mkdtempSync(join(tmpdir(), 'dsh-token-usage-'))
  tempDirs.push(dir)
  return new Store(join(dir, 'orchestrator.sqlite'))
}

function makeLease(overrides: Partial<PersistedWorkerLease> = {}): PersistedWorkerLease {
  const woId = overrides.woId ?? 'WO-20261221-001'
  const workerSuffix = overrides.workerSuffix ?? 'W1'
  const workerActorId = overrides.workerActorId ?? `worker:${woId}:${workerSuffix}`
  const instanceId = overrides.instanceId ?? 'inst_w1_001'
  const envScope = overrides.envScope ?? 'prod'
  const instanceKey = overrides.instanceKey ?? `${envScope}|${woId}|${workerActorId}|${instanceId}`
  return {
    instanceKey,
    envScope,
    woId,
    ticketId: overrides.ticketId ?? 'tkt-wo-001',
    leaseId: overrides.leaseId ?? 'lease_w1_001',
    workerActorId,
    workerSuffix,
    workerDisplayName: overrides.workerDisplayName ?? 'DSH SuperAgent #W1',
    runId: overrides.runId ?? 'run_20261221_001',
    workerToken: overrides.workerToken ?? 'worker_tok_secret_001',
    workerRole: overrides.workerRole ?? 'worker',
    divisionVersion: overrides.divisionVersion ?? 1,
    protocolMode: overrides.protocolMode ?? 'v1.1',
    centerBindStatus: overrides.centerBindStatus ?? 'bound',
    bindingStatus: overrides.bindingStatus ?? 'bound',
    instanceId,
    activeTaskRef: overrides.activeTaskRef ?? 'task_abc_001',
    activeTaskRevision: overrides.activeTaskRevision ?? 1,
    activeTaskState: overrides.activeTaskState ?? 'claimed',
    lastTriggerActorId: overrides.lastTriggerActorId ?? 'human:5d9u7158jbr3zcr9ezwxbaco9w',
    lastTriggerActorName: overrides.lastTriggerActorName ?? '程庆宇',
    lastTriggerActorType: overrides.lastTriggerActorType ?? 'human',
    lastTriggerMessageId: overrides.lastTriggerMessageId ?? 'msg_trigger_001',
    status: overrides.status ?? 'active',
    expiresAt: overrides.expiresAt ?? '2026-12-22T00:00:00Z',
    updatedAt: overrides.updatedAt ?? '2026-12-21T06:00:00Z',
    ...overrides,
  }
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!
    try { rmSync(dir, { recursive: true, force: true }) } catch { /* ignore */ }
  }
})

describe('SessionTokenUsageTracker & contract normalization', () => {
  it('extracts DSH TokenUsage, provider/model, latency_ms, and deterministic idempotency_key', () => {
    const tracker = new SessionTokenUsageTracker()
    const sid = 'worker-tkt-wo-001'

    expect(tracker.observe(sid, {
      type: 'request/context',
      seq: 1,
      time: 1_766_298_000_000,
      data: { provider: 'deepseek', model: 'deepseek-v4.1-chat' },
    })).toBeUndefined()

    expect(tracker.observe(sid, {
      type: 'step/start',
      seq: 2,
      time: 1_766_298_001_000,
      data: { turn: 0, step: 0 },
    })).toBeUndefined()

    const sample = tracker.observe(sid, {
      type: 'assistant/message',
      seq: 3,
      time: 1_766_298_002_840,
      data: {
        turn: 0,
        step: 0,
        message: {
          id: 'm1',
          role: 'assistant',
          content: [{ type: 'text', text: '分析完成' }],
          source: { kind: 'model', provider: 'deepseek', model: 'deepseek-v4.1-chat' },
        },
        stream: [],
        usage: {
          inputTokens: 12480,
          outputTokens: 920,
          cacheReadTokens: 8192,
          cacheWriteTokens: 0,
          reasoningTokens: 310,
          totalTokens: 13400,
        },
      },
    })

    expect(sample).toBeDefined()
    expect(sample).toMatchObject({
      sessionId: sid,
      seq: 3,
      turn: 0,
      step: 0,
      subagent: false,
      idempotencyKey: `dsh:${sid}:3`,
      provider: 'deepseek',
      model: 'deepseek-v4.1-chat',
      inputTokens: 12480,
      outputTokens: 920,
      cacheReadTokens: 8192,
      cacheWriteTokens: 0,
      reasoningTokens: 310,
      totalTokens: 13400,
      latencyMs: 1840,
    })

    // Duplicate or lower seq is strictly ignored
    expect(tracker.observe(sid, {
      type: 'assistant/message',
      seq: 3,
      time: 1_766_298_002_840,
      data: { turn: 0, step: 0, usage: { inputTokens: 100, outputTokens: 20 } },
    })).toBeUndefined()
  })

  it('seeds historical snapshot without re-emitting past steps while preserving model/provider', () => {
    const tracker = new SessionTokenUsageTracker()
    const sid = 'worker-tkt-resume'
    tracker.seedFromSnapshot(sid, [
      {
        type: 'request/header',
        seq: 0,
        time: 1_766_298_000_000,
        data: { header: { config: { provider: 'deepseek', model: 'deepseek-reasoner' } }, reason: 'initial' },
      },
      {
        type: 'assistant/message',
        seq: 1,
        time: 1_766_298_001_000,
        data: {
          turn: 0,
          step: 0,
          message: { role: 'assistant', source: { kind: 'model', provider: 'deepseek', model: 'deepseek-reasoner' } },
          usage: { inputTokens: 500, outputTokens: 100 },
        },
      },
    ])

    // Old seq=1 will not emit again
    expect(tracker.observe(sid, {
      type: 'assistant/message',
      seq: 1,
      time: 1_766_298_001_000,
      data: { turn: 0, step: 0, usage: { inputTokens: 500, outputTokens: 100 } },
    })).toBeUndefined()

    // New seq=2 inherits seeded provider/model even if message.source is omitted
    const next = tracker.observe(sid, {
      type: 'assistant/message',
      seq: 2,
      time: 1_766_298_005_000,
      data: {
        turn: 1,
        step: 0,
        stream: [{ time: 1_766_298_003_500 }, { time: 1_766_298_004_750 }],
        usage: { inputTokens: 800, outputTokens: 200 },
      },
    })
    expect(next).toMatchObject({
      idempotencyKey: `dsh:${sid}:2`,
      provider: 'deepseek',
      model: 'deepseek-reasoner',
      inputTokens: 800,
      outputTokens: 200,
      totalTokens: 1000,
      latencyMs: 1250,
    })
  })

  it('filters out synthetic internal trigger actors and bounds long idempotency keys deterministically', () => {
    expect(normalizeTriggerAttribution({ triggerActorId: 'ops-center', triggerMessageId: 'msg_1' })).toEqual({
      triggerMessageId: 'msg_1',
    })
    expect(normalizeTriggerAttribution({ triggerActorId: 'worker:WO-1:W1', triggerActorType: 'bot' })).toEqual({})
    expect(normalizeTriggerAttribution({
      triggerActorId: 'human:5d9u7158jbr3zcr9ezwxbaco9w',
      triggerActorName: '程庆宇',
      triggerActorType: 'human',
      triggerMessageId: 'msg_9',
    })).toEqual({
      triggerActorId: 'human:5d9u7158jbr3zcr9ezwxbaco9w',
      triggerActorName: '程庆宇',
      triggerActorType: 'human',
      triggerMessageId: 'msg_9',
    })

    const longSession = 'worker-' + 'a'.repeat(240)
    const k1 = buildDeterministicTokenUsageIdempotencyKey(longSession, 42)
    const k2 = buildDeterministicTokenUsageIdempotencyKey(longSession, 42)
    expect(k1).toBe(k2)
    expect(k1.length).toBeLessThanOrEqual(200)
    expect(k1.startsWith('dsh:')).toBe(true)
    expect(k1.endsWith(':42')).toBe(true)
  })
})

describe('TokenUsageReporter & OpsWorkOrderController D -> T reporting', () => {
  it('flushes Worker + subagent + kb_summary events strictly to T /org/token-usage with zero direct M calls', async () => {
    const store = createTempStore()
    const calls: Array<{ method: string; url: string; auth: string; body: Record<string, unknown> }> = []
    const fetchMock: typeof fetch = async (input, init) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url
      const headers = new Headers(init?.headers)
      const body = init?.body ? (JSON.parse(String(init.body)) as Record<string, unknown>) : {}
      calls.push({
        method: String(init?.method ?? 'GET'),
        url,
        auth: headers.get('authorization') ?? '',
        body,
      })
      return new Response(
        JSON.stringify({ ok: true, data: { recorded: Array.isArray(body.events) ? body.events.length : 0, duplicates: 0, skipped: 0 } }),
        { status: 200, headers: { 'content-type': 'application/json' } },
      )
    }

    const masterClient = new OpsApiClient({
      baseUrl: 'https://t-center.local/personal-assistant/center/v1',
      token: 'ctrl_tok_master',
      envScope: 'prod',
      analysisHost: 'test-host',
      fetchImpl: fetchMock,
    })
    const leases = new WorkerLeaseManager(store, () => masterClient)
    const w1 = leases.save(makeLease())
    const kb = leases.save(makeLease({
      woId: 'WO-20261221-002',
      ticketId: 'tkt-kb-002',
      workerSuffix: 'KB1',
      workerActorId: 'kb:WO-20261221-002:KB1',
      workerDisplayName: 'DSH 结案总结',
      workerRole: 'kb_summary',
      instanceId: 'inst_kb_002',
      instanceKey: 'prod|WO-20261221-002|kb:WO-20261221-002:KB1|inst_kb_002',
      workerToken: 'kb_tok_secret_002',
      lastTriggerActorId: undefined,
      lastTriggerMessageId: undefined,
    }))

    const cfg: OpsSourceConfig = {
      baseUrl: 'https://t-center.local/personal-assistant/center/v1',
      botToken: 'ctrl_tok_master',
      envScope: 'prod',
      analysisHost: 'test-host',
      autoClaimPool: true,
      pollSeconds: 15,
      controlPollSeconds: 5,
      cleanupWorkspaceOnClose: true,
    }
    const fixedNowMs = Date.UTC(2026, 11, 21, 6, 20, 15)
    const ctrl = new OpsWorkOrderController({
      store,
      engine: {
        deliverDirect: () => undefined,
        dispatchDirect: () => ({ id: 'tkt', inputs: [] } as never),
        stopTicket: () => undefined,
        wakeForSummary: () => undefined,
      } as never,
      leases,
      archiver: { archive: async () => ({}), cleanupWorkspace: async () => true } as never,
      masterClient: () => masterClient,
      config: () => cfg,
      isTurnRunning: () => false,
      haltWorkerTurn: async () => {},
      killResidualJobs: async () => {},
      nowMs: () => fixedNowMs,
    })

    // 1. Primary Worker LLM step
    ctrl.recordWorkerSessionEvent(w1.ticketId, 'worker-tkt-wo-001', {
      type: 'step/start',
      seq: 1,
      time: fixedNowMs - 5_000,
      data: { turn: 0, step: 0 },
    }, { subagent: false })
    const ev1 = ctrl.recordWorkerSessionEvent(w1.ticketId, 'worker-tkt-wo-001', {
      type: 'assistant/message',
      seq: 2,
      time: fixedNowMs - 3_500,
      data: {
        turn: 0,
        step: 0,
        message: { source: { kind: 'model', provider: 'deepseek', model: 'deepseek-v4.1-chat' } },
        usage: { inputTokens: 2000, outputTokens: 300, cacheReadTokens: 1000, reasoningTokens: 80, totalTokens: 2300 },
      },
    }, { subagent: false })

    // 2. Worker Subagent LLM step -> rolls up to parent W1 ticket/work_order with its own sessionId
    const evSub = ctrl.recordWorkerSessionEvent(w1.ticketId, 'subagent-sess-99', {
      type: 'assistant/message',
      seq: 1,
      time: fixedNowMs - 2_800,
      data: {
        turn: 0,
        step: 0,
        message: { source: { kind: 'model', provider: 'deepseek', model: 'deepseek-v4.1-chat' } },
        usage: { inputTokens: 1200, outputTokens: 150 },
      },
    }, { subagent: true })

    // 3. kb_summary Worker step
    const evKb = ctrl.recordWorkerSessionEvent(kb.ticketId, 'worker-tkt-kb-002', {
      type: 'assistant/message',
      seq: 4,
      time: fixedNowMs - 2_000,
      data: {
        turn: 0,
        step: 0,
        message: { source: { kind: 'model', provider: 'deepseek', model: 'deepseek-chat' } },
        usage: { inputTokens: 4500, outputTokens: 600 },
      },
    }, { subagent: false })

    expect(ev1?.source).toBe('dsh_worker')
    expect(evSub?.source).toBe('dsh_subagent')
    expect(evSub?.work_order_id).toBe('WO-20261221-001')
    expect(evSub?.agent_actor_id).toBe('worker:WO-20261221-001:W1')
    expect(evSub?.trigger_actor_id).toBe('human:5d9u7158jbr3zcr9ezwxbaco9w')
    expect(evSub?.idempotency_key).toBe('dsh:subagent-sess-99:1')
    expect(evKb?.agent_kind).toBe('kb_summary')
    expect(evKb?.source).toBe('dsh_kb_summary')

    const flushed = await ctrl.flushAllPendingTokenUsage()
    expect(flushed).toEqual({ sent: 3, remaining: 0 })
    expect(calls).toHaveLength(2)

    // Strictly T /org/token-usage, ZERO direct M URLs
    for (const c of calls) {
      expect(c.method).toBe('POST')
      expect(c.url).toBe('https://t-center.local/personal-assistant/center/v1/org/token-usage')
      expect(c.url).not.toContain('/internal/agent/v1/')
      expect(c.url).not.toContain('/v3/agent/')
    }

    const w1Call = calls.find(c => c.auth === 'Bearer worker_tok_secret_001')
    expect(w1Call).toBeDefined()
    expect(w1Call!.body.work_order_id).toBe('WO-20261221-001')
    const w1Events = w1Call!.body.events as OpsTokenUsageEvent[]
    expect(w1Events).toHaveLength(2)
    expect(w1Events.map(e => e.idempotency_key)).toEqual(['dsh:worker-tkt-wo-001:2', 'dsh:subagent-sess-99:1'])
    expect(w1Events[0]!.latency_ms).toBe(1500)
    expect(w1Events[0]!.trigger_actor_id).toBe('human:5d9u7158jbr3zcr9ezwxbaco9w')
    expect(w1Events[0]!.trigger_message_id).toBe('msg_trigger_001')

    const kbCall = calls.find(c => c.auth === 'Bearer kb_tok_secret_002')
    expect(kbCall).toBeDefined()
    expect(kbCall!.body.work_order_id).toBe('WO-20261221-002')
    expect((kbCall!.body.events as OpsTokenUsageEvent[])[0]!.agent_kind).toBe('kb_summary')

    // Durable SQLite outbox is now completely empty
    expect(ctrl.tokenUsageReporter.listPendingInstanceKeys()).toEqual([])
    ctrl.clearTokenUsageTimers()
    store.close()
  })

  it('retries transient 503 with identical idempotency_key and falls back to controller token after worker 401', async () => {
    const store = createTempStore()
    const lease = makeLease()
    const instKey = leaseKeyOf(lease)
    const sentAttempts: Array<{ auth: string; keys: string[]; hasTopWo: boolean }> = []
    let mode: 'fail503' | 'worker401' | 'ok' = 'fail503'

    const fetchMock: typeof fetch = async (_input, init) => {
      const headers = new Headers(init?.headers)
      const auth = headers.get('authorization') ?? ''
      const body = JSON.parse(String(init?.body ?? '{}')) as { work_order_id?: string; events?: OpsTokenUsageEvent[] }
      sentAttempts.push({
        auth,
        keys: (body.events ?? []).map(e => e.idempotency_key),
        hasTopWo: typeof body.work_order_id === 'string' && body.work_order_id.length > 0,
      })
      if (mode === 'fail503') {
        return new Response(JSON.stringify({ code: 'upstream_unavailable', message: 'T restarting' }), { status: 503 })
      }
      if (mode === 'worker401' && auth === 'Bearer worker_tok_secret_001') {
        return new Response(JSON.stringify({ code: 'unauthorized', message: 'worker stopped' }), { status: 401 })
      }
      return new Response(JSON.stringify({ ok: true, data: { recorded: 1, duplicates: 0, skipped: 0 } }), { status: 200 })
    }

    const workerClient = new OpsApiClient({
      baseUrl: 'https://t-center.local/personal-assistant/center/v1',
      token: 'worker_tok_secret_001',
      envScope: 'prod',
      analysisHost: 'test-host',
      fetchImpl: fetchMock,
    })
    const masterClient = new OpsApiClient({
      baseUrl: 'https://t-center.local/personal-assistant/center/v1',
      token: 'ctrl_tok_master',
      envScope: 'prod',
      analysisHost: 'test-host',
      fetchImpl: fetchMock,
    })

    const reporter = new TokenUsageReporter({
      store,
      getLeaseByInstanceKey: k => (k === instKey ? lease : undefined),
      workerClientForInstance: k => (k === instKey ? workerClient : undefined),
      masterClient: () => masterClient,
      nowMs: () => Date.UTC(2026, 11, 21, 6, 25, 0),
    })

    const ev = buildOpsTokenUsageEvent({
      sessionId: 'worker-tkt-wo-001',
      seq: 9,
      subagent: false,
      idempotencyKey: 'dsh:worker-tkt-wo-001:9',
      provider: 'deepseek',
      model: 'deepseek-v4.1-chat',
      inputTokens: 900,
      outputTokens: 100,
      totalTokens: 1000,
      recordedAt: '2026-12-21T06:20:00Z',
    }, lease)!

    expect(reporter.enqueue(instKey, ev)).toBe(true)
    // Enqueuing same idempotency_key again is a no-op
    expect(reporter.enqueue(instKey, ev)).toBe(false)

    // 1. Transient 503 keeps outbox durable
    const r1 = await reporter.flushInstance(instKey)
    expect(r1).toMatchObject({ sent: 0, remaining: 1, status: 'deferred' })
    expect(reporter.pendingCount(instKey)).toBe(1)

    // 2. Worker token returns 401 -> immediately falls back to Controller token with exact same idempotency_key
    mode = 'worker401'
    const r2 = await reporter.flushInstance(instKey)
    expect(r2).toEqual({ sent: 1, remaining: 0, status: 'flushed' })
    expect(reporter.pendingCount(instKey)).toBe(0)

    expect(sentAttempts).toEqual([
      { auth: 'Bearer worker_tok_secret_001', keys: ['dsh:worker-tkt-wo-001:9'], hasTopWo: true },
      { auth: 'Bearer worker_tok_secret_001', keys: ['dsh:worker-tkt-wo-001:9'], hasTopWo: true },
      { auth: 'Bearer ctrl_tok_master', keys: ['dsh:worker-tkt-wo-001:9'], hasTopWo: false },
    ])
    store.close()
  })

  it('falls back to heartbeat piggyback when T returns 404 for /org/token-usage and clears upon ack or upgrade', async () => {
    const store = createTempStore()
    let nowMs = 1_766_298_000_000
    let dedicatedStatus = 404
    let heartbeatAckMode: 'silent' | 'acked' = 'silent'
    const seenRequests: Array<{ path: string; body: Record<string, unknown> }> = []

    const fetchMock: typeof fetch = async (input, init) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url
      const path = new URL(url).pathname
      const body = JSON.parse(String(init?.body ?? '{}')) as Record<string, unknown>
      seenRequests.push({ path, body })
      if (path.endsWith('/org/token-usage')) {
        if (dedicatedStatus === 404) {
          return new Response(JSON.stringify({ code: 'not_found', message: 'not implemented yet' }), { status: 404 })
        }
        return new Response(JSON.stringify({ ok: true, data: { recorded: 1, duplicates: 0, skipped: 0 } }), { status: 200 })
      }
      if (path.endsWith('/org/heartbeat')) {
        return new Response(JSON.stringify(
          heartbeatAckMode === 'acked'
            ? { ok: true, received: true, token_usage: { recorded: 1, duplicates: 0 } }
            : { ok: true, received: true },
        ), { status: 200 })
      }
      return new Response('{}', { status: 200 })
    }

    const masterClient = new OpsApiClient({
      baseUrl: 'https://t-center.local/personal-assistant/center/v1',
      token: 'ctrl_tok_master',
      envScope: 'prod',
      analysisHost: 'test-host',
      fetchImpl: fetchMock,
    })
    const leases = new WorkerLeaseManager(store, () => masterClient)
    const w1 = leases.save(makeLease())
    const instKey = leaseKeyOf(w1)

    const ctrl = new OpsWorkOrderController({
      store,
      engine: {
        deliverDirect: () => undefined,
        dispatchDirect: () => ({ id: 'tkt', inputs: [] } as never),
        stopTicket: () => undefined,
        wakeForSummary: () => undefined,
      } as never,
      leases,
      archiver: { archive: async () => ({}), cleanupWorkspace: async () => true } as never,
      masterClient: () => masterClient,
      config: () => ({
        baseUrl: 'https://t-center.local/personal-assistant/center/v1',
        botToken: 'ctrl_tok_master',
        envScope: 'prod',
        analysisHost: 'test-host',
        autoClaimPool: true,
        pollSeconds: 15,
        controlPollSeconds: 5,
        cleanupWorkspaceOnClose: true,
      }),
      isTurnRunning: () => false,
      haltWorkerTurn: async () => {},
      killResidualJobs: async () => {},
      nowMs: () => nowMs,
    })

    ctrl.recordWorkerSessionEvent(w1.ticketId, 'worker-tkt-wo-001', {
      type: 'assistant/message',
      seq: 5,
      time: nowMs,
      data: {
        turn: 0,
        step: 0,
        message: { source: { kind: 'model', provider: 'deepseek', model: 'deepseek-v4.1-chat' } },
        usage: { inputTokens: 1500, outputTokens: 250 },
      },
    })

    // Step 1: Dedicated /org/token-usage returns 404 -> enters cooldown & keeps outbox
    const res1 = await ctrl.flushTokenUsageForInstance(instKey)
    expect(res1.status).toBe('unsupported_fallback')
    expect(ctrl.tokenUsageReporter.shouldPiggybackOnHeartbeat()).toBe(true)
    expect(ctrl.tokenUsageReporter.pendingCount(instKey)).toBe(1)

    // Step 2: Heartbeat piggybacks token_usage_events; silent older T does NOT prematurely discard outbox
    const hbOk1 = await ctrl.sendHeartbeatByKey(instKey, '排查中', 'DSH-Worker', w1.woId)
    expect(hbOk1).toBe(true)
    const hbReq1 = seenRequests.find(r => r.path.endsWith('/org/heartbeat'))
    expect(Array.isArray(hbReq1?.body.token_usage_events)).toBe(true)
    expect((hbReq1!.body.token_usage_events as OpsTokenUsageEvent[])[0]!.idempotency_key).toBe('dsh:worker-tkt-wo-001:5')
    expect(ctrl.tokenUsageReporter.pendingCount(instKey)).toBe(1)

    // Step 3: Heartbeat with explicit token_usage acknowledgment clears outbox immediately
    heartbeatAckMode = 'acked'
    const hbOk2 = await ctrl.sendHeartbeatByKey(instKey, '排查中', 'DSH-Worker', w1.woId)
    expect(hbOk2).toBe(true)
    expect(ctrl.tokenUsageReporter.pendingCount(instKey)).toBe(0)

    // Step 4: After cooldown expires and T deploys /org/token-usage, new events flush directly via /org/token-usage
    ctrl.recordWorkerSessionEvent(w1.ticketId, 'worker-tkt-wo-001', {
      type: 'assistant/message',
      seq: 6,
      time: nowMs + DEDICATED_ENDPOINT_404_COOLDOWN_MS + 1000,
      data: {
        turn: 0,
        step: 1,
        message: { source: { kind: 'model', provider: 'deepseek', model: 'deepseek-v4.1-chat' } },
        usage: { inputTokens: 1800, outputTokens: 320 },
      },
    })
    nowMs += DEDICATED_ENDPOINT_404_COOLDOWN_MS + 1000
    dedicatedStatus = 200
    const res2 = await ctrl.flushTokenUsageForInstance(instKey)
    expect(res2).toEqual({ sent: 1, remaining: 0, status: 'flushed' })
    expect(ctrl.tokenUsageReporter.shouldPiggybackOnHeartbeat()).toBe(false)

    ctrl.clearTokenUsageTimers()
    store.close()
  })

  it('chunks >100 buffered events into <=100 batches and migrates outbox on lease rekey', async () => {
    const store = createTempStore()
    const batchSizes: number[] = []
    const fetchMock: typeof fetch = async (_input, init) => {
      const body = JSON.parse(String(init?.body ?? '{}')) as { events?: OpsTokenUsageEvent[] }
      batchSizes.push((body.events ?? []).length)
      return new Response(JSON.stringify({ ok: true, data: { recorded: (body.events ?? []).length, duplicates: 0, skipped: 0 } }), { status: 200 })
    }
    const client = new OpsApiClient({
      baseUrl: 'https://t-center.local/personal-assistant/center/v1',
      token: 'worker_tok_secret_001',
      envScope: 'prod',
      analysisHost: 'test-host',
      fetchImpl: fetchMock,
    })
    const lease = makeLease()
    const oldKey = 'prod|WO-20261221-001|worker:WO-20261221-001:W1|pending:lease_w1_001'
    const newKey = leaseKeyOf(lease)
    const reporter = new TokenUsageReporter({
      store,
      getLeaseByInstanceKey: k => (k === newKey ? lease : undefined),
      workerClientForInstance: k => (k === newKey ? client : undefined),
      masterClient: () => client,
      nowMs: () => Date.UTC(2026, 11, 21, 6, 25, 0),
    })

    for (let i = 1; i <= 125; i++) {
      reporter.enqueue(oldKey, buildOpsTokenUsageEvent({
        sessionId: 'worker-tkt-wo-001',
        seq: i,
        subagent: false,
        idempotencyKey: `dsh:worker-tkt-wo-001:${i}`,
        provider: 'deepseek',
        model: 'deepseek-v4.1-chat',
        inputTokens: 100 + i,
        outputTokens: 20,
        totalTokens: 120 + i,
        recordedAt: '2026-12-21T06:20:00Z',
      }, lease)!)
    }

    reporter.rekeyInstance(oldKey, newKey)
    expect(store.get(KV.ops.tokenUsageOutboxByInstance(oldKey))).toBeUndefined()
    expect(reporter.pendingCount(newKey)).toBe(125)

    const res = await reporter.flushInstance(newKey)
    expect(res).toEqual({ sent: 125, remaining: 0, status: 'flushed' })
    expect(batchSizes).toEqual([100, 25])
    store.close()
  })
})

describe('CM-016 Roaming (roam-<roamId>) Token Usage Accounting & Isolation', () => {
  it('captures multi-step roam-<roamId> events via Sessions, reports to ROAM:<roamId> via Controller token, and never cross-bills standby WO-* or leaks roam_token', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-roam-token-'))
    tempDirs.push(dir)
    const store = new Store(join(dir, 'orchestrator.sqlite'))

    const tokenCalls: Array<{ method: string; url: string; auth: string; rawBody: string; body: Record<string, unknown> }> = []
    const roamId = 'roam_20261226060119_e649e733'
    const secretRoamToken = 'rtok_super_secret_must_never_leak_9981'
    const secretBodyText = 'PRIVATE_BULLETIN_BODY_TEXT_NEVER_SEND_IN_TELEMETRY'

    const fetchMock: typeof fetch = async (input, init) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url
      const headers = new Headers(init?.headers)
      const rawBody = String(init?.body ?? '{}')
      const body = JSON.parse(rawBody) as Record<string, unknown>
      if (url.endsWith('/org/token-usage')) {
        tokenCalls.push({
          method: String(init?.method ?? 'GET'),
          url,
          auth: headers.get('authorization') ?? '',
          rawBody,
          body,
        })
        return new Response(
          JSON.stringify({ ok: true, data: { recorded: Array.isArray(body.events) ? body.events.length : 0, duplicates: 0, skipped: 0 } }),
          { status: 200, headers: { 'content-type': 'application/json' } },
        )
      }
      return new Response(JSON.stringify({ ok: true }), { status: 200, headers: { 'content-type': 'application/json' } })
    }

    const masterClient = new OpsApiClient({
      baseUrl: 'https://t-center.local/personal-assistant/center/v1',
      token: 'ctrl_tok_master_roam',
      envScope: 'prod',
      analysisHost: 'test-host',
      fetchImpl: fetchMock,
    })
    const leases = new WorkerLeaseManager(store, () => masterClient)
    // Standby Worker bound to WO-20261226-009 sharing the same persistent pool profile `wpool_29`
    const standbyLease = leases.save(makeLease({
      woId: 'WO-20261226-009',
      ticketId: 'tkt-wo-009',
      workerSuffix: 'W1',
      workerActorId: 'worker:WO-20261226-009:W1',
      workerDisplayName: '拾薪 #W1',
      poolWorkerId: 'wpool_29',
      instanceId: 'inst_wo009_w1',
      instanceKey: 'prod|WO-20261226-009|worker:WO-20261226-009:W1|inst_wo009_w1',
      workerToken: 'worker_tok_wo009_secret',
      activeTaskState: 'idle',
      lastTriggerActorId: 'human:eng_standby_009',
      lastTriggerActorName: '王工',
      lastTriggerActorType: 'human',
      lastTriggerMessageId: 'msg_wo009_001',
    }))

    const fixedNowMs = Date.UTC(2026, 11, 26, 6, 5, 0)
    const ctrl = new OpsWorkOrderController({
      store,
      engine: {
        deliverDirect: () => undefined,
        dispatchDirect: () => ({ id: 'tkt', inputs: [] } as never),
        stopTicket: () => undefined,
        wakeForSummary: () => undefined,
      } as never,
      leases,
      archiver: { archive: async () => ({}), cleanupWorkspace: async () => true } as never,
      masterClient: () => masterClient,
      config: () => ({
        baseUrl: 'https://t-center.local/personal-assistant/center/v1',
        botToken: 'ctrl_tok_master_roam',
        envScope: 'prod',
        analysisHost: 'test-host',
        autoClaimPool: true,
        pollSeconds: 15,
        controlPollSeconds: 5,
        cleanupWorkspaceOnClose: true,
      }),
      isTurnRunning: () => false,
      haltWorkerTurn: async () => {},
      killResidualJobs: async () => {},
      nowMs: () => fixedNowMs,
    })

    // Fake Cordis event bus driving real `Sessions.install()` and `decorateRoamSession()`
    const listeners = new Map<string, Array<(...args: unknown[]) => unknown>>()
    const agentsMap = new Map<string, unknown>()
    const fakeCtx = {
      on: (event: string, fn: (...args: unknown[]) => unknown) => {
        const list = listeners.get(event) ?? []
        list.push(fn)
        listeners.set(event, list)
        return () => {}
      },
      inject: () => ({ dispose: async () => {}, await: async () => {} }),
      agents: {
        get: (id: string) => agentsMap.get(id),
        list: () => [...agentsMap.values()],
      },
      sessionController: {
        resolveAgent: async (id: string) => ({ agent: agentsMap.get(id) }),
      },
      logger: { info: () => {}, warn: () => {} },
    }
    const emit = async (event: string, ...args: unknown[]) => {
      for (const fn of listeners.get(event) ?? []) {
        await fn(...args)
      }
    }

    let workerEventCalls = 0
    let roamDisposedCalls = 0
    let roamIdleCalls = 0
    const sessions = new Sessions({
      context: fakeCtx as never,
      store,
      prompts: {
        current: () => ({ revision: 1, config: { skills: {} } } as never),
        version: () => ({ revision: 1, config: { skills: {} } } as never),
        compose: () => 'work-prompt',
        skills: () => [],
      },
      effects: { enqueue: () => {}, handle: () => {}, idle: async () => {}, pending: () => false },
      health: { set: () => {} } as never,
      masterId: 'orchestrator-master',
      lifetime: new AbortController().signal,
      closing: () => false,
      environment: () => [],
      tools: () => [],
      hasActiveRoam: rid => rid === roamId,
      roamPrompt: () => 'roam-prompt',
      roamTools: () => [],
      roamAllowedTools: () => new Set<string>(),
      onWorkerSessionEvent: () => { workerEventCalls++ },
      onRoamSessionBound: (rid, sid, snap) => ctrl.seedRoamTokenUsageSession(rid, sid, snap),
      onRoamSessionEvent: (rid, sid, ev) => {
        ctrl.recordRoamSessionEvent(rid, sid, ev, {
          profileId: 'wpool_29',
          actorId: 'worker_pool:wpool_29',
          displayName: '拾薪',
        })
      },
      onRoamAgentIdle: async rid => {
        roamIdleCalls++
        await ctrl.flushRoamTokenUsage(rid)
      },
      onRoamSessionDisposed: (rid, sid) => {
        roamDisposedCalls++
        ctrl.clearRoamTokenUsageSession(sid)
        void ctrl.flushRoamTokenUsage(rid)
      },
    })
    sessions.install()

    const sid = roamSessionId(roamId)
    const fakeSession = {
      id: sid,
      header: { id: sid, agentPreset: 'standard' },
      snapshotEvents: () => [
        {
          type: 'request/header',
          seq: 0,
          time: fixedNowMs - 10_000,
          data: { header: { config: { provider: 'deepseek', model: 'deepseek-reasoner' } } },
        },
      ],
    }
    const fakeAgent = {
      id: sid,
      status: 'running',
      session: fakeSession,
      ctx: {
        systemPrompt: { section: () => () => {} },
        inject: () => ({ dispose: async () => {}, await: async () => {} }),
        tools: {
          getAll: () => [],
          get: () => undefined,
          restrict: () => () => {},
          guard: () => () => {},
          register: () => () => {},
        },
        on: () => () => {},
      },
    }
    agentsMap.set(sid, fakeAgent)
    await emit('agent/created', { agent: fakeAgent })

    // Emit request/context, step/start, and 2 assistant/message steps on `roam-<roamId>`
    await emit('session/event', fakeSession, {
      type: 'request/context',
      seq: 1,
      time: fixedNowMs - 8_000,
      data: { provider: 'deepseek', model: 'deepseek-reasoner' },
    })
    await emit('session/event', fakeSession, {
      type: 'step/start',
      seq: 2,
      time: fixedNowMs - 7_000,
      data: { turn: 0, step: 0 },
    })
    await emit('session/event', fakeSession, {
      type: 'assistant/message',
      seq: 3,
      time: fixedNowMs - 5_200,
      data: {
        turn: 0,
        step: 0,
        message: {
          role: 'assistant',
          content: [{ type: 'text', text: `${secretBodyText} ${secretRoamToken}` }],
          source: { kind: 'model', provider: 'deepseek', model: 'deepseek-reasoner' },
        },
        usage: {
          inputTokens: 3200,
          outputTokens: 480,
          cacheReadTokens: 1024,
          cacheWriteTokens: 0,
          reasoningTokens: 210,
          totalTokens: 3680,
        },
      },
    })
    await emit('session/event', fakeSession, {
      type: 'step/start',
      seq: 4,
      time: fixedNowMs - 4_000,
      data: { turn: 0, step: 1 },
    })
    await emit('session/event', fakeSession, {
      type: 'assistant/message',
      seq: 5,
      time: fixedNowMs - 2_900,
      data: {
        turn: 0,
        step: 1,
        message: {
          role: 'assistant',
          content: [{ type: 'text', text: secretBodyText }],
        },
        usage: {
          inputTokens: 4100,
          outputTokens: 620,
          cacheReadTokens: 2048,
          reasoningTokens: 180,
          totalTokens: 4720,
        },
      },
    })

    // Confirm zero worker callback invocation & zero WO-20261226-009 outbox pollution
    expect(workerEventCalls).toBe(0)
    expect(ctrl.tokenUsageReporter.pendingCount(leaseKeyOf(standbyLease))).toBe(0)
    expect(ctrl.tokenUsageReporter.pendingCount(roamTokenUsageOutboxKey(roamId))).toBe(2)

    // Going idle immediately flushes roam token usage via Controller token
    await emit('agent/status', { agent: fakeAgent, status: 'idle' })
    await new Promise(resolve => setTimeout(resolve, 20))

    expect(roamIdleCalls).toBe(1)
    expect(tokenCalls).toHaveLength(1)
    const sent = tokenCalls[0]!
    expect(sent.method).toBe('POST')
    expect(sent.url).toBe('https://t-center.local/personal-assistant/center/v1/org/token-usage')
    // Strictly Controller Bearer Token (NEVER worker_tok_wo009_secret) & NO top-level work_order_id override
    expect(sent.auth).toBe('Bearer ctrl_tok_master_roam')
    expect(sent.body.work_order_id).toBeUndefined()

    const events = sent.body.events as OpsTokenUsageEvent[]
    expect(events).toHaveLength(2)
    expect(events[0]).toMatchObject({
      idempotency_key: `dsh:roam-${roamId}:3`,
      work_order_id: `ROAM:${roamId}`,
      run_id: roamId,
      task_ref: roamId,
      agent_actor_id: 'worker_pool:wpool_29',
      agent_name: '拾薪',
      agent_kind: 'worker',
      source: 'dsh_roam',
      provider: 'deepseek',
      model: 'deepseek-reasoner',
      inputTokens: 3200,
      outputTokens: 480,
      cacheReadTokens: 1024,
      cacheWriteTokens: 0,
      reasoningTokens: 210,
      totalTokens: 3680,
      request_count: 1,
      latency_ms: 1800,
    })
    expect(events[1]).toMatchObject({
      idempotency_key: `dsh:roam-${roamId}:5`,
      work_order_id: `ROAM:${roamId}`,
      run_id: roamId,
      task_ref: roamId,
      agent_actor_id: 'worker_pool:wpool_29',
      agent_name: '拾薪',
      agent_kind: 'worker',
      source: 'dsh_roam',
      provider: 'deepseek',
      model: 'deepseek-reasoner',
      inputTokens: 4100,
      outputTokens: 620,
      cacheReadTokens: 2048,
      reasoningTokens: 180,
      totalTokens: 4720,
      request_count: 1,
      latency_ms: 1100,
    })
    // Strictly ZERO work-order cross-attribution, lease_id, trigger_actor, roam_token, or message text
    expect(events[0]!.lease_id).toBeUndefined()
    expect(events[0]!.trigger_actor_id).toBeUndefined()
    expect(sent.rawBody).not.toContain('WO-20261226-009')
    expect(sent.rawBody).not.toContain('worker_tok_wo009_secret')
    expect(sent.rawBody).not.toContain(secretRoamToken)
    expect(sent.rawBody).not.toContain(secretBodyText)
    expect(sent.rawBody).not.toContain('eng_standby_009')

    // Standby lease metadata remains completely untouched
    const reloadedLease = leases.getByInstanceKey(leaseKeyOf(standbyLease))
    expect(reloadedLease?.lastTriggerActorId).toBe('human:eng_standby_009')
    expect(reloadedLease?.lastTriggerMessageId).toBe('msg_wo009_001')

    // Defensive check: buildRoamTokenUsageEvent refuses work-order-scoped actorId and falls back to worker_pool:<profileId>
    const guardedEv = buildRoamTokenUsageEvent({
      sessionId: sid,
      seq: 9,
      subagent: false,
      idempotencyKey: `dsh:${sid}:9`,
      inputTokens: 100,
      outputTokens: 20,
      totalTokens: 120,
      recordedAt: new Date(fixedNowMs).toISOString(),
    }, {
      roamId,
      profileId: 'wpool_29',
      actorId: 'worker:WO-20261226-009:W1',
      displayName: '拾薪',
    })
    expect(guardedEv?.agent_actor_id).toBe('worker_pool:wpool_29')
    expect(guardedEv?.work_order_id).toBe(`ROAM:${roamId}`)

    await emit('agent/disposed', { agent: fakeAgent })
    expect(roamDisposedCalls).toBe(1)

    ctrl.clearTokenUsageTimers()
    store.close()
  })

  it('auto-flushes roam token usage on bulletin post, trailing post-bulletin step, cancel, stopAll, and survives 503 restart retry idempotently', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-roam-flush-'))
    tempDirs.push(dir)
    const store = new Store(join(dir, 'orchestrator.sqlite'))

    let tokenStatus = 200
    const tokenRequests: Array<{ auth: string; topWo?: string; events: OpsTokenUsageEvent[] }> = []

    const fetchMock: typeof fetch = async (input, init) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url
      const headers = new Headers(init?.headers)
      const body = init?.body ? (JSON.parse(String(init.body)) as Record<string, unknown>) : {}
      if (url.endsWith('/org/token-usage')) {
        tokenRequests.push({
          auth: headers.get('authorization') ?? '',
          topWo: typeof body.work_order_id === 'string' ? body.work_order_id : undefined,
          events: (body.events as OpsTokenUsageEvent[]) ?? [],
        })
        if (tokenStatus !== 200) {
          return new Response(JSON.stringify({ code: 'upstream_unavailable', message: 'temporary outage' }), { status: tokenStatus })
        }
        return new Response(
          JSON.stringify({ ok: true, data: { recorded: Array.isArray(body.events) ? body.events.length : 0, duplicates: 0, skipped: 0 } }),
          { status: 200, headers: { 'content-type': 'application/json' } },
        )
      }
      if (url.endsWith('/mcp')) {
        const params = (body.params as Record<string, unknown>) ?? {}
        const toolName = String(params.name ?? '')
        const args = (params.arguments as Record<string, unknown>) ?? {}
        const wrap = (payload: Record<string, unknown>) => new Response(JSON.stringify({
          jsonrpc: '2.0',
          id: body.id ?? 1,
          result: { isError: false, content: [{ type: 'text', text: JSON.stringify(payload) }] },
        }), { status: 200, headers: { 'content-type': 'application/json' } })

        if (toolName === 'claim_task') {
          return wrap({ ok: true, roam_release_id: 'rel_roam_01' })
        }
        if (toolName === 'get_context') {
          return wrap({
            ok: true,
            display_name: 'Worker #01',
            needs_naming: true,
            catalog: {
              revision: 'cat_r1',
              items: [{ release_id: 'rel_roam_01', source: 'roam', tools: ['roam_set_name', 'roam_post_bulletin'] }],
            },
          })
        }
        if (toolName === 'hub_describe') {
          const t = String(args.tool ?? '')
          return wrap({
            ok: true,
            catalog_revision: 'cat_r1',
            effect: 'write',
            description: `roam tool ${t}`,
            inputSchema: { type: 'object', properties: {} },
          })
        }
        if (toolName === 'hub_execute') {
          const t = String(args.tool ?? '')
          if (t === 'roam_set_name') {
            return wrap({ ok: true, custom_name: '听风', display_name: '听风' })
          }
          if (t === 'roam_post_bulletin') {
            return wrap({ ok: true, post_id: 'post_9001' })
          }
        }
        if (toolName === 'finish_task') {
          return wrap({ ok: true })
        }
      }
      return new Response(JSON.stringify({ ok: true }), { status: 200, headers: { 'content-type': 'application/json' } })
    }

    const masterClient = new OpsApiClient({
      baseUrl: 'https://t-center.local/personal-assistant/center/v1',
      token: 'ctrl_tok_master_flush',
      envScope: 'prod',
      analysisHost: 'test-host',
      fetchImpl: fetchMock,
    })
    const leases = new WorkerLeaseManager(store, () => masterClient)
    const workerPool = new WorkerPoolManager({
      store,
      stateDir: dir,
      hostId: () => 'test-host',
      masterClient: () => masterClient,
      listActiveWorkLeases: () => [],
    })
    const fixedNowMs = Date.UTC(2026, 11, 26, 6, 10, 0)
    const makeController = () => new OpsWorkOrderController({
      store,
      engine: {
        deliverDirect: () => undefined,
        dispatchDirect: () => ({ id: 'tkt', inputs: [] } as never),
        stopTicket: () => undefined,
        wakeForSummary: () => undefined,
      } as never,
      leases,
      archiver: { archive: async () => ({}), cleanupWorkspace: async () => true } as never,
      masterClient: () => masterClient,
      config: () => ({
        baseUrl: 'https://t-center.local/personal-assistant/center/v1',
        botToken: 'ctrl_tok_master_flush',
        envScope: 'prod',
        analysisHost: 'test-host',
        autoClaimPool: true,
        pollSeconds: 15,
        controlPollSeconds: 5,
        cleanupWorkspaceOnClose: true,
      }),
      isTurnRunning: () => false,
      haltWorkerTurn: async () => {},
      killResidualJobs: async () => {},
      nowMs: () => fixedNowMs,
    })

    const ctrl = makeController()
    const roamRunner = new RoamRunner({
      stateDir: dir,
      workerPool,
      masterClient: () => masterClient,
      ensureRoamSession: async () => {},
      promptRoamSession: async () => {},
      cancelRoamSession: async () => {},
      onRoamFinished: async rid => {
        await ctrl.flushRoamTokenUsage(rid)
      },
      nowMs: () => fixedNowMs,
    })

    // 1. Roam turn 1: rename -> record step -> post bulletin (auto-flushes!) -> trailing wrap-up step still resolves recentTokenMeta
    const r1 = 'roam_post_auto_01'
    const wake1 = await roamRunner.handleWake({
      roam_id: r1,
      roam_token: 'rtok_secret_r1',
      profile_id: 'wpool_01',
      agent_kind: 'worker',
      needs_naming: true,
    })
    expect(wake1.accepted).toBe(true)

    await roamRunner.executeRoamMcpTool(r1, 'roam_set_name', { custom_name: '听风' })
    ctrl.recordRoamSessionEvent(r1, roamSessionId(r1), {
      type: 'assistant/message',
      seq: 2,
      time: fixedNowMs + 1_000,
      data: {
        turn: 0,
        step: 0,
        message: { source: { kind: 'model', provider: 'deepseek', model: 'deepseek-chat' } },
        usage: { inputTokens: 1500, outputTokens: 200 },
      },
    }, roamRunner.getTokenUsageMeta(r1))

    // Bulletin post automatically flushes seq=2 with updated custom_name `听风`
    await roamRunner.executeRoamMcpTool(r1, 'roam_post_bulletin', { content_md: '茶水间打卡！' })
    expect(tokenRequests).toHaveLength(1)
    expect(tokenRequests[0]!.auth).toBe('Bearer ctrl_tok_master_flush')
    expect(tokenRequests[0]!.topWo).toBeUndefined()
    expect(tokenRequests[0]!.events[0]).toMatchObject({
      idempotency_key: `dsh:roam-${r1}:2`,
      work_order_id: `ROAM:${r1}`,
      agent_actor_id: 'worker_pool:wpool_01',
      agent_name: '听风',
      source: 'dsh_roam',
    })

    // Trailing post-bulletin assistant/message AFTER active session closed still finds metadata via `getTokenUsageMeta`
    expect(roamRunner.getActiveSession(r1)).toBeUndefined()
    const trailingEv = ctrl.recordRoamSessionEvent(r1, roamSessionId(r1), {
      type: 'assistant/message',
      seq: 4,
      time: fixedNowMs + 2_000,
      data: {
        turn: 0,
        step: 1,
        usage: { inputTokens: 400, outputTokens: 80 },
      },
    }, roamRunner.getTokenUsageMeta(r1))
    expect(trailingEv).toMatchObject({
      idempotency_key: `dsh:roam-${r1}:4`,
      work_order_id: `ROAM:${r1}`,
      agent_actor_id: 'worker_pool:wpool_01',
      agent_name: '听风',
      source: 'dsh_roam',
    })
    await ctrl.flushRoamTokenUsage(r1)
    expect(tokenRequests).toHaveLength(2)
    expect(tokenRequests[1]!.events[0]!.idempotency_key).toBe(`dsh:roam-${r1}:4`)

    // 2. Roam turn 2: cancelled during transient 503 outage -> survives restart in SQLite & flushes idempotently on recovery
    const r2 = 'roam_cancel_retry_02'
    const wake2 = await roamRunner.handleWake({
      roam_id: r2,
      roam_token: 'rtok_secret_r2',
      profile_id: 'wpool_01',
      agent_kind: 'worker',
    })
    expect(wake2.accepted).toBe(true)

    tokenStatus = 503
    ctrl.recordRoamSessionEvent(r2, roamSessionId(r2), {
      type: 'assistant/message',
      seq: 3,
      time: fixedNowMs + 3_000,
      data: {
        turn: 0,
        step: 0,
        message: { source: { kind: 'model', provider: 'deepseek', model: 'deepseek-reasoner' } },
        usage: { inputTokens: 900, outputTokens: 110 },
      },
    }, roamRunner.getTokenUsageMeta(r2))

    // Cancel triggers auto-flush -> 503 defers cleanly without losing outbox
    await roamRunner.handleCancel({ roam_id: r2, profile_id: 'wpool_01', reason: 'timeout' })
    expect(ctrl.tokenUsageReporter.pendingCount(roamTokenUsageOutboxKey(r2))).toBe(1)
    ctrl.clearTokenUsageTimers()

    // Simulate process restart with a fresh controller on the same SQLite store
    const restartedCtrl = makeController()
    // Seed snapshot watermark so replaying seq=3 is ignored (idempotent)
    restartedCtrl.seedRoamTokenUsageSession(r2, roamSessionId(r2), [{
      type: 'assistant/message',
      seq: 3,
      time: fixedNowMs + 3_000,
      data: { usage: { inputTokens: 900, outputTokens: 110 } },
    }])
    expect(restartedCtrl.recordRoamSessionEvent(r2, roamSessionId(r2), {
      type: 'assistant/message',
      seq: 3,
      time: fixedNowMs + 3_000,
      data: { usage: { inputTokens: 900, outputTokens: 110 } },
    }, { profileId: 'wpool_01', displayName: '听风' })).toBeUndefined()

    tokenStatus = 200
    const recovered = await restartedCtrl.flushAllPendingTokenUsage()
    expect(recovered).toEqual({ sent: 1, remaining: 0 })
    const lastReq = tokenRequests.at(-1)!
    expect(lastReq.auth).toBe('Bearer ctrl_tok_master_flush')
    expect(lastReq.topWo).toBeUndefined()
    expect(lastReq.events).toHaveLength(1)
    expect(lastReq.events[0]).toMatchObject({
      idempotency_key: `dsh:roam-${r2}:3`,
      work_order_id: `ROAM:${r2}`,
      agent_actor_id: 'worker_pool:wpool_01',
      source: 'dsh_roam',
    })

    // 3. Roam turn 3: stopAll on runtime shutdown auto-flushes buffered tokens
    const r3 = 'roam_shutdown_03'
    const wake3 = await roamRunner.handleWake({
      roam_id: r3,
      profile_id: 'wpool_01',
      agent_kind: 'worker',
    })
    expect(wake3.accepted).toBe(true)
    ctrl.recordRoamSessionEvent(r3, roamSessionId(r3), {
      type: 'assistant/message',
      seq: 6,
      time: fixedNowMs + 4_000,
      data: { turn: 0, step: 0, usage: { inputTokens: 600, outputTokens: 90 } },
    }, roamRunner.getTokenUsageMeta(r3))

    await roamRunner.stopAll('runtime_shutdown')
    expect(ctrl.tokenUsageReporter.pendingCount(roamTokenUsageOutboxKey(r3))).toBe(0)
    expect(tokenRequests.at(-1)!.events[0]).toMatchObject({
      idempotency_key: `dsh:roam-${r3}:6`,
      work_order_id: `ROAM:${r3}`,
      source: 'dsh_roam',
    })

    restartedCtrl.clearTokenUsageTimers()
    ctrl.clearTokenUsageTimers()
    store.close()
  })
})
