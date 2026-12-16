/** Task 4 tests: WorkerLeaseManager (persistence, restart degraded fallback, kb_summary) & ContextArchiver (secret redaction + safe cleanup). */
import { mkdtempSync, mkdirSync, writeFileSync, existsSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { Store } from '../src/app/store.ts'
import { OpsApiClient, OpsApiError } from '../src/ops/client.ts'
import { ContextArchiver, redactSecrets } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager } from '../src/ops/leases.ts'

describe('WorkerLeaseManager & ContextArchiver', () => {
  const dirs: string[] = []
  const stores: Store[] = []

  afterEach(() => {
    for (const s of stores.splice(0)) s.close()
    for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true })
  })

  function makeStore() {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-ops-t4-'))
    dirs.push(dir)
    const store = new Store(join(dir, 'orchestrator.sqlite'))
    stores.push(store)
    return { dir, store }
  }

  it('persists single-order T worker lease, reuses active lease, and exposes scoped Bearer clientFor(woId)', async () => {
    const { store } = makeStore()
    let dispatchCalls = 0
    const master = new OpsApiClient({
      baseUrl: 'https://127.0.0.1:8443/personal-assistant/center/v1',
      token: 't_ctrl_master_secret_999',
      envScope: 'prod',
      analysisHost: 'AG-07',
      fetchImpl: async (url, init) => {
        if (String(url).includes('/dispatch-worker')) {
          dispatchCalls++
          return new Response(JSON.stringify({
            ok: true,
            lease_id: 'wl-001',
            instance_id: 'ins-001',
            agent_id: 'agw-001',
            work_order_id: 'WO-20261214-001',
            run_id: 'run-wo1-w1',
            worker_actor_id: 'worker:WO-20261214-001:W1',
            worker_suffix: 'W1',
            worker_display_name: 'DSH SuperAgent #W1',
            worker_role: 'worker',
            status: 'active',
            expires_at: new Date(Date.now() + 3600_000).toISOString(),
            worker_token: 't_wrk_wo1_scoped_token_abc123',
            division_version: 1,
            run: { run_id: 'run-wo1-w1', division_version: 1 },
          }), { status: 200 })
        }
        expect((init?.headers as Record<string, string>)['Authorization']).toBe('Bearer t_wrk_wo1_scoped_token_abc123')
        return new Response(JSON.stringify({ ok: true, work_order_id: 'WO-20261214-001' }), { status: 200 })
      },
    })

    const leases = new WorkerLeaseManager(store, () => master)
    const first = await leases.ensureWorkLease('WO-20261214-001', 't-1')
    const second = await leases.ensureWorkLease('WO-20261214-001', 't-1')
    expect(dispatchCalls).toBe(1)
    expect(first.workerActorId).toBe('worker:WO-20261214-001:W1')
    expect(second.leaseId).toBe('wl-001')

    const woClient = leases.clientFor('WO-20261214-001')
    expect(woClient.token).toBe('t_wrk_wo1_scoped_token_abc123')
    await woClient.getWorkOrder('WO-20261214-001')
  })

  it('fails closed on 409 conflict during renewForRestart without stripping target_run_id or issuing plain dispatch (21-04 Step 3)', async () => {
    const { store } = makeStore()
    const calls: Array<Record<string, unknown>> = []
    const master = new OpsApiClient({
      baseUrl: 'https://127.0.0.1:8443/personal-assistant/center/v1',
      token: 't_ctrl_master_secret_999',
      envScope: 'prod',
      analysisHost: 'AG-07',
      fetchImpl: async (_url, init) => {
        const body = JSON.parse(String(init?.body ?? '{}')) as Record<string, unknown>
        calls.push(body)
        return new Response(JSON.stringify({ detail: { code: 'stale_binding', center_bind_status: 'bind_failed', message: 'bind conflict 409' } }), { status: 409 })
      },
    })

    const leases = new WorkerLeaseManager(store, () => master)
    await expect(leases.renewForRestart('WO-20261214-002', 't-2', 'W1', 'run-restarted-w1')).rejects.toThrow(OpsApiError)
    expect(calls).toHaveLength(1)
    expect(calls[0]!.target_run_id).toBe('run-restarted-w1')
    expect(calls[0]!.reuse_existing).toBe(false)
    expect(calls[0]!.initial_task).toBe(false)
    expect(typeof calls[0]!.operation_id).toBe('string')
  })

  it('redacts all secret tokens from snapshotEvents before uploading worker context and cleans up only inside workRoot (Review Focus #1)', async () => {
    const { dir, store } = makeStore()
    let uploadedPayload: Record<string, unknown> | undefined
    const master = new OpsApiClient({
      baseUrl: 'https://127.0.0.1:8443/personal-assistant/center/v1',
      token: 'opsbot_SUPERSECRET_MASTER_TOKEN_111',
      envScope: 'prod',
      analysisHost: 'AG-07',
      fetchImpl: async (url, init) => {
        if (String(url).includes('/dispatch-worker')) {
          return new Response(JSON.stringify({
            ok: true,
            lease_id: 'wl-003',
            work_order_id: 'WO-20261214-003',
            run_id: 'run-wo3-w1',
            worker_actor_id: 'worker:WO-20261214-003:W1',
            worker_suffix: 'W1',
            worker_display_name: 'DSH SuperAgent #W1',
            worker_role: 'worker',
            status: 'active',
            expires_at: new Date(Date.now() + 3600_000).toISOString(),
            worker_token_once: 'opsworker_SUPERSECRET_WORKER_TOKEN_222',
            division_version: 1,
            run: { run_id: 'run-wo3-w1', division_version: 1 },
          }), { status: 200 })
        }
        uploadedPayload = JSON.parse(String(init?.body ?? '{}')) as Record<string, unknown>
        return new Response(JSON.stringify({ ok: true, file_id: 'wf-ctx-1' }), { status: 200 })
      },
    })

    const leases = new WorkerLeaseManager(store, () => master)
    await leases.ensureWorkLease('WO-20261214-003', 't-3')

    const fakeEvents = [
      {
        type: 'user/message',
        data: { role: 'user', content: [{ type: 'text', text: '排查工单，误贴了令牌 opsbot_LEAKED_12345 和 Bearer eyJabc.def.ghi' }] },
      },
      {
        type: 'assistant/message',
        data: {
          message: {
            role: 'assistant',
            content: [
              { type: 'reasoning', text: 'internal thought excluded' },
              { type: 'text', text: '已分析完毕，注意 X-Bot-Token: opsworker_LEAKED_99999 不应泄露' },
            ],
          },
        },
      },
    ]

    const fakeCtx = {
      agents: {
        get: () => ({
          session: { snapshotEvents: () => fakeEvents },
        }),
      },
      sessionController: {
        inspect: async () => ({ events: fakeEvents }),
      },
    }

    const archiver = new ContextArchiver(fakeCtx as never, leases)
    const res = await archiver.archive('WO-20261214-003', 'hold', {
      sessionId: 'worker-t-3',
      contextSummary: '挂起前检查点，含 opsworker_LEAKED_99999',
    })
    expect(res.ok).toBe(true)
    expect(uploadedPayload).toBeDefined()
    const serialized = JSON.stringify(uploadedPayload)
    expect(serialized).not.toContain('opsbot_LEAKED_12345')
    expect(serialized).not.toContain('opsworker_LEAKED_99999')
    expect(serialized).not.toContain('eyJabc.def.ghi')
    expect(serialized).not.toContain('internal thought excluded')
    expect(serialized).toContain('[REDACTED]')
    expect(redactSecrets('token=opsbot_AbCdEf123456')).toBe('token=[REDACTED]')

    // Safe workspace cleanup: deletes inside <stateDir>/work, refuses outside
    const insideDir = join(dir, 'work', 'wo-20261214-003')
    mkdirSync(insideDir, { recursive: true })
    writeFileSync(join(insideDir, 'temp.txt'), 'ok')
    expect(await archiver.cleanupWorkspace(insideDir, dir)).toBe(true)
    expect(existsSync(insideDir)).toBe(false)

    const outsideDir = join(dir, 'outside-keep')
    mkdirSync(outsideDir, { recursive: true })
    expect(await archiver.cleanupWorkspace(outsideDir, dir)).toBe(false)
    expect(existsSync(outsideDir)).toBe(true)
    expect(await archiver.cleanupWorkspace(dir, dir)).toBe(false)
    expect(existsSync(dir)).toBe(true)
  })

  it('never falls back to #W2 on admin_override_stop, agent_must_reinvite, or platform_bug_bot_forbidden, and renews expiring #W1 in-place', async () => {
    const { store } = makeStore()
    let calls = 0
    let failMode: 'none' | 'admin_override_stop' | 'agent_must_reinvite' | 'platform_bug_bot_forbidden' = 'none'
    let renewedInPlace = 0
    const master = new OpsApiClient({
      baseUrl: 'https://127.0.0.1:8443/personal-assistant/center/v1',
      token: 't_ctrl_master_secret_999',
      envScope: 'prod',
      analysisHost: 'AG-07',
      fetchImpl: async (url, init) => {
        calls++
        const body = init?.body ? JSON.parse(String(init.body)) as Record<string, unknown> : {}
        if (String(url).includes('/dispatch-worker') && body.reuse_existing === true && (body.target_instance_id || body.legacy_lease_id || body.target_run_id)) {
          renewedInPlace++
          return new Response(JSON.stringify({
            ok: true,
            reused: true,
            lease_id: 'wl-exp',
            instance_id: 'ins-exp',
            agent_id: 'agw-exp',
            work_order_id: 'WO-20261214-010',
            run_id: 'run-wo10-r1',
            worker_actor_id: 'worker:WO-20261214-010:W1',
            worker_suffix: 'W1',
            worker_role: 'worker',
            worker_token: 't_wrk_renewed_w1',
            expires_at: new Date(Date.now() + 7200_000).toISOString(),
          }), { status: 200 })
        }
        if (failMode === 'admin_override_stop') {
          return new Response(JSON.stringify({ detail: { code: 'admin_override_stop', message: 'admin locked' } }), { status: 409 })
        }
        if (failMode === 'agent_must_reinvite') {
          return new Response(JSON.stringify({ detail: { code: 'agent_must_reinvite', message: 'removed' } }), { status: 409 })
        }
        if (failMode === 'platform_bug_bot_forbidden') {
          return new Response(JSON.stringify({ detail: { code: 'platform_bug_bot_forbidden', message: 'bug isolated' } }), { status: 403 })
        }
        return new Response(JSON.stringify({
          ok: true,
          lease_id: 'wl-exp',
          instance_id: 'ins-exp',
          agent_id: 'agw-exp',
          work_order_id: 'WO-20261214-010',
          run_id: 'run-wo10-r1',
          round_no: 1,
          worker_actor_id: 'worker:WO-20261214-010:W1',
          worker_suffix: 'W1',
          worker_display_name: 'DSH SuperAgent #W1',
          worker_role: 'worker',
          status: 'active',
          expires_at: new Date(Date.now() + 60_000).toISOString(), // expiring within 10 min!
          worker_token: 't_wrk_expiring_w1',
          division_version: 1,
          run: { run_id: 'run-wo10-r1', round_no: 1, division_version: 1 },
        }), { status: 200 })
      },
    })

    const leases = new WorkerLeaseManager(store, () => master)
    const first = await leases.ensureWorkLease('WO-20261214-010', 't-10')
    expect(first.roundNo).toBe(1)
    expect(first.tAdopted).toBe(true)

    // Active T-adopted #W1 is reused directly without calling legacy M renew or spawning #W2
    const reused = await leases.ensureWorkLease('WO-20261214-010', 't-10')
    expect(reused.workerSuffix).toBe('W1')
    expect(reused.instanceId).toBe('ins-exp')

    // Pre-migration legacy #W1 (tAdopted=false) is adopted in-place on T via dispatch-worker(reuse_existing=true), never spawning #W2
    leases.save({ ...first, tAdopted: false, workerToken: 'opsworker_legacy_w1' })
    const refreshed = await leases.ensureWorkLease('WO-20261214-010', 't-10')
    expect(renewedInPlace).toBe(1)
    expect(refreshed.workerSuffix).toBe('W1')
    expect(refreshed.tAdopted).toBe(true)

    // 409 admin_override_stop -> 1 call only (no #W2 fallback), records adminOverrideStopped
    calls = 0
    failMode = 'admin_override_stop'
    await expect(leases.renewForRestart('WO-20261214-010', 't-10', 'W1', 'run-r2')).rejects.toThrow(OpsApiError)
    expect(calls).toBe(1)
    expect(leases.get('WO-20261214-010')!.adminOverrideStopped).toBe(true)

    // 409 agent_must_reinvite -> 1 call only (no #W2 fallback), records removedFromOrder & excludes from listRestartEligible
    calls = 0
    failMode = 'agent_must_reinvite'
    await expect(leases.renewForRestart('WO-20261214-010', 't-10', 'W1', 'run-r2')).rejects.toThrow(OpsApiError)
    expect(calls).toBe(1)
    expect(leases.get('WO-20261214-010')!.removedFromOrder).toBe(true)
    expect(leases.listRestartEligible().some(r => r.woId === 'WO-20261214-010')).toBe(false)

    // 403 platform_bug_bot_forbidden -> 1 call only (no #W2 fallback)
    calls = 0
    failMode = 'platform_bug_bot_forbidden'
    await expect(leases.renewForRestart('WO-20261214-010', 't-10', 'W1', 'run-r2')).rejects.toThrow(OpsApiError)
    expect(calls).toBe(1)
  })
})
