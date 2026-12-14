/** Task 2 & Task 5 verification: Windows paths, 3-step Ops Setup, deterministic Engine hooks, and external Skills/MCP visibility. */
import { describe, expect, it } from 'vitest'
import { Engine, key, liveTicket, MemoryRepositories, type Policy, type SourceScope, type Trigger } from '../src/core/index.ts'
import { Config, resolveOpsDeployment, type OpsSetupProbeClient } from '../src/deployment.ts'
import { isAbsolutePath } from '../src/infra/paths.ts'
import { ExecutorConfigSchema } from '../src/policy.ts'
import { SetupError } from '../src/setup.ts'

describe('Windows & POSIX absolute path acceptance', () => {
  it('accepts both Windows drive paths and POSIX absolute paths and rejects relative paths', () => {
    expect(isAbsolutePath('D:\\dsh-ops-state')).toBe(true)
    expect(isAbsolutePath('C:/Users/ops/state')).toBe(true)
    expect(isAbsolutePath('/var/lib/dsh-ops-state')).toBe(true)
    expect(isAbsolutePath('relative/path')).toBe(false)
    expect(isAbsolutePath('.\\local')).toBe(false)
    expect(isAbsolutePath('')).toBe(false)
  })

  it('Config accepts Windows stateDir and optional skillsDir and cleanupWorkspaceOnClose', () => {
    const parsed = Config({
      stateDir: 'D:\\dsh-ops-state',
      skillsDir: 'D:\\dsh-shared-skills',
      cleanupWorkspaceOnClose: true,
    })
    expect(parsed.stateDir).toBe('D:\\dsh-ops-state')
    expect(parsed.skillsDir).toBe('D:\\dsh-shared-skills')
    expect(parsed.cleanupWorkspaceOnClose.get()).toBe(true)
    expect(() => Config({ stateDir: 'relative/state' })).toThrow()
  })

  it('ExecutorConfigSchema accepts Windows absolute directory and empty string', () => {
    expect(ExecutorConfigSchema.parse({ directory: 'D:\\dsh-ops-work' }).directory).toBe('D:\\dsh-ops-work')
    expect(ExecutorConfigSchema.parse({ directory: '/tmp/work' }).directory).toBe('/tmp/work')
    expect(ExecutorConfigSchema.parse({ directory: '' }).directory).toBe('')
    expect(() => ExecutorConfigSchema.parse({ directory: 'relative\\work' })).toThrow()
  })
})

describe('3-step Ops Setup verification (GET /me + GET /actors + GET /v3/agent/control-state)', () => {
  const machine = {
    stateDir: 'D:\\dsh-ops-state',
    skillsDir: 'D:\\dsh-ops-state\\skills',
    cleanupWorkspaceOnClose: true,
    promptMaxChars: { get: () => 100000 } as never,
    admissionContextMaxPages: { get: () => 10 } as never,
    admissionContextTimeoutMs: { get: () => 15000 } as never,
  }

  function okProbe(overrides: Partial<OpsSetupProbeClient> = {}): OpsSetupProbeClient {
    return {
      whoami: async () => ({
        ok: true,
        actor_id: 'bot:resolver',
        actor_type: 'bot',
        username: 'resolver-bot',
        display_name: 'DSH SuperAgent（主控智能体）',
        bot_role: 'resolver',
        scoped_work_order_id: '',
      }),
      listActors: async () => ({
        actors: [
          { actor_id: 'bot:resolver', enabled: true, publish_status: 'published', bot_role: 'resolver' },
        ],
      }),
      getControlState: async () => ({
        ok: true,
        env_scope: 'prod',
        hub_instance_id: 'hub-test123',
        agent_actor_id: 'bot:resolver',
      }),
      ...overrides,
    }
  }

  it('succeeds against live ops-api v3.1.0 response shapes without requiring unexposed can_execute_tools', async () => {
    const dep = await resolveOpsDeployment(
      machine,
      { baseUrl: 'https://110.42.211.132:8080/machine-hub/v2', botToken: 'opsbot_test_token_1234', envScope: 'prod', analysisHost: 'AG-07' },
      () => okProbe(),
    )
    expect(dep.ops.actorId).toBe('bot:resolver')
    expect(dep.ops.envScope).toBe('prod')
    expect(dep.ops.analysisHost).toBe('AG-07')
    expect(dep.ops.baseUrl).toBe('https://110.42.211.132:8080/machine-hub/v2')
  })

  it('rejects prod over plain HTTP, triage bots, unpublished bots, worker tokens, and env_scope mismatch', async () => {
    await expect(resolveOpsDeployment(
      machine,
      { baseUrl: 'http://110.42.211.132:8080/machine-hub/v2', botToken: 'opsbot_x', envScope: 'prod' },
      () => okProbe(),
    )).rejects.toMatchObject({ code: 'opsHttpsRequired' } satisfies Partial<SetupError>)

    await expect(resolveOpsDeployment(
      machine,
      { baseUrl: 'https://110.42.211.132:8080/machine-hub/v2', botToken: 'opsbot_x', envScope: 'prod' },
      () => okProbe({
        whoami: async () => ({ ok: true, actor_id: 'bot:triage', actor_type: 'bot', username: 'triage', display_name: 'Triage', bot_role: 'triage', scoped_work_order_id: '' }),
      }),
    )).rejects.toMatchObject({ code: 'opsTriageForbidden' })

    await expect(resolveOpsDeployment(
      machine,
      { baseUrl: 'https://110.42.211.132:8080/machine-hub/v2', botToken: 'opsworker_x', envScope: 'prod' },
      () => okProbe({
        whoami: async () => ({ ok: true, actor_id: 'worker:WO-1:W1', actor_type: 'bot', username: 'w1', display_name: 'W1', bot_role: 'worker', scoped_work_order_id: 'WO-1' }),
      }),
    )).rejects.toMatchObject({ code: 'opsScopedWorkerToken' })

    await expect(resolveOpsDeployment(
      machine,
      { baseUrl: 'https://110.42.211.132:8080/machine-hub/v2', botToken: 'opsbot_x', envScope: 'prod' },
      () => okProbe({
        listActors: async () => ({ actors: [{ actor_id: 'bot:resolver', enabled: true, publish_status: 'sandbox', bot_role: 'resolver' }] }),
      }),
    )).rejects.toMatchObject({ code: 'opsNotPublished' })

    await expect(resolveOpsDeployment(
      machine,
      { baseUrl: 'https://110.42.211.132:8080/machine-hub/v2', botToken: 'opsbot_x', envScope: 'prod' },
      () => okProbe({
        getControlState: async () => ({ ok: true, env_scope: 'demo', hub_instance_id: 'hub-1', agent_actor_id: 'bot:resolver' }),
      }),
    )).rejects.toMatchObject({ code: 'opsEnvMismatch' })
  })
})

describe('Deterministic Engine hooks (dispatchDirect & wakeForSummary)', () => {
  function buildEngine() {
    const repo = new MemoryRepositories()
    const started: string[] = []
    const delivered: string[] = []
    const stopped: string[] = []
    const strictObservePolicy: Policy = {
      version: 'test-v1',
      paused: false,
      evalTimeoutMs: 60_000,
      gate: () => ({ strength: 'ignore', reason: { code: 'not_allowed' } }),
      revalidate: () => false,
      admitsInferred: () => false,
    }
    const scope: SourceScope = {
      scope: () => ({ listened: true, observed: true }),
    }
    const engine = new Engine({
      repo,
      scope,
      policy: () => strictObservePolicy,
      assessor: { request: () => {}, release: () => {} },
      executor: {
        start: (t) => { started.push(t.id) },
        deliver: (t) => { delivered.push(t.id) },
        stop: (t) => { stopped.push(t.id) },
      },
      outbox: {
        send: () => ({ id: 'msg', status: 'queued', reused: false }),
        withdraw: () => {},
        status: () => undefined,
      },
    })
    return { engine, repo, started, delivered, stopped }
  }

  it('dispatches a machine/non-human work-order Trigger directly even when policy denies everything', () => {
    const { engine, started } = buildEngine()
    const trigger: Trigger = {
      id: key('ops', 'msg', 'WO-20261214-001', '1'),
      source: 'ops',
      threads: [{ source: 'ops', id: 'WO-20261214-001' }],
      actor: { source: 'ops', id: 'machine:019b12a8' },
      human: false,
      at: '2026-12-14T08:00:00Z',
      text: '卷绕机 007 出现定位偏移误判',
      channel: { source: 'ops', thread: 'ops:WO-20261214-001', address: { workOrderId: 'WO-20261214-001' } },
      meta: { workOrderId: 'WO-20261214-001', seq: 1 },
    }
    const ticket = engine.dispatchDirect(trigger, {
      title: 'WO-20261214-001 卷绕机定位偏移',
      scope: 'WO-20261214-001',
      worktreeName: 'wo-20261214-001',
    })
    expect(liveTicket(ticket)).toBe(true)
    expect(started).toEqual([ticket.id])

    // Even after a human stops the ticket, wakeForSummary deterministically wakes it for mandatory closure summary
    engine.stopTicket(ticket.id, 'engineer_stop')
    expect(liveTicket(engine.stopTicket(ticket.id))).toBe(false)

    const summaryTrigger: Trigger = {
      ...trigger,
      id: key('ops', 'kb', 'WO-20261214-001', 'arc-001'),
      text: '工单已结案，请生成结案知识总结并归档上下文',
      meta: { workOrderId: 'WO-20261214-001', jobId: 'arc-001', kbSummary: true },
    }
    const woken = engine.wakeForSummary(ticket.id, summaryTrigger, 'mandatory_kb_summary')
    expect(liveTicket(woken)).toBe(true)
    expect(started.length).toBe(2)
  })
})
