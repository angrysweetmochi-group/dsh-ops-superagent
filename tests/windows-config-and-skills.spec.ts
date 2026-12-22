/** Task 2 & Task 5 verification: Windows paths, 3-step Ops Setup, deterministic Engine hooks, and external Skills/MCP visibility. */
import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { Store } from '../src/app/store.ts'
import { scanExternalSkills } from '../src/app/skill-files.ts'
import { DENIED_WORKER_TOOLS, selectDeniedTools } from '../src/app/sessions.ts'
import { opsWorkerTools } from '../src/app/tools/ops-worker.ts'
import { Engine, key, liveTicket, MemoryRepositories, type Policy, type SourceScope, type Ticket, type Trigger } from '../src/core/index.ts'
import { Config, resolveOpsDeployment, type OpsSetupProbeClient } from '../src/deployment.ts'
import { isAbsolutePath } from '../src/infra/paths.ts'
import { OpsApiClient } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager, leaseKeyOf } from '../src/ops/leases.ts'
import { WorkerMcpSessionManager } from '../src/ops/worker-mcp.ts'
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

describe('3-step Ops Setup verification (T GET /org/whoami + /org/actors + /org/control-state)', () => {
  const machine = {
    stateDir: 'D:\\dsh-ops-state',
    skillsDir: 'D:\\dsh-ops-state\\skills',
    cleanupWorkspaceOnClose: true,
    promptMaxChars: { get: () => 100000 } as never,
    admissionContextMaxPages: { get: () => 10 } as never,
    admissionContextTimeoutMs: { get: () => 15000 } as never,
  }
  const T_BASE = 'https://110.42.211.132:8080/personal-assistant/center/v1'

  function okProbe(overrides: Partial<OpsSetupProbeClient> = {}): OpsSetupProbeClient {
    return {
      whoami: async () => ({
        ok: true,
        authenticated: true,
        kind: 'controller',
        enabled: true,
        env_scope: 'prod',
        actor: {
          actor_id: 'bot:resolver',
          actor_type: 'bot',
          username: 'resolver-bot',
          display_name: 'DSH SuperAgent（主控智能体）',
          bot_role: 'controller',
          scoped_work_order_id: '',
        },
      }),
      listActors: async () => ({
        actors: [
          { actor_id: 'bot:resolver', enabled: true, publish_status: 'published', bot_role: 'controller' },
        ],
      }),
      getControlState: async () => ({
        ok: true,
        env_scope: 'prod',
        hub_instance_id: 'agent-center:prod',
        agent_actor_id: 'bot:resolver',
      }),
      ...overrides,
    }
  }

  it('succeeds against Agent Center T /org/whoami { ok, authenticated, kind: controller, actor }', async () => {
    const dep = await resolveOpsDeployment(
      machine,
      { baseUrl: T_BASE, botToken: 't_ctrl_test_token_1234', envScope: 'prod', analysisHost: 'AG-07' },
      () => okProbe(),
    )
    expect(dep.ops.actorId).toBe('bot:resolver')
    expect(dep.ops.username).toBe('resolver-bot')
    expect(dep.ops.displayName).toBe('DSH SuperAgent（主控智能体）')
    expect(dep.ops.envScope).toBe('prod')
    expect(dep.ops.analysisHost).toBe('AG-07')
    expect(dep.ops.baseUrl).toBe(T_BASE)
  })

  it('rejects direct M URLs, unauthenticated whoami, prod over plain HTTP, triage bots, unpublished bots, worker tokens, and env_scope mismatch', async () => {
    await expect(resolveOpsDeployment(
      machine,
      { baseUrl: 'https://110.42.211.132:8080/machine-hub/v2', botToken: 'opsbot_x', envScope: 'prod' },
      () => okProbe(),
    )).rejects.toMatchObject({ code: 'opsDirectMForbidden' })

    await expect(resolveOpsDeployment(
      machine,
      { baseUrl: T_BASE, botToken: 't_ctrl_invalid', envScope: 'prod' },
      () => okProbe({
        whoami: async () => ({ ok: false, authenticated: false, actor: null }),
      }),
    )).rejects.toMatchObject({ code: 'opsAuthFailed' })

    await expect(resolveOpsDeployment(
      machine,
      { baseUrl: 'http://110.42.211.132:8080/personal-assistant/center/v1', botToken: 't_ctrl_x', envScope: 'prod' },
      () => okProbe(),
    )).rejects.toMatchObject({ code: 'opsHttpsRequired' } satisfies Partial<SetupError>)

    await expect(resolveOpsDeployment(
      machine,
      { baseUrl: T_BASE, botToken: 't_ctrl_x', envScope: 'prod' },
      () => okProbe({
        whoami: async () => ({ ok: true, authenticated: true, actor: { actor_id: 'bot:triage', actor_type: 'bot', username: 'triage', display_name: 'Triage', bot_role: 'triage', scoped_work_order_id: '' } }),
      }),
    )).rejects.toMatchObject({ code: 'opsTriageForbidden' })

    await expect(resolveOpsDeployment(
      machine,
      { baseUrl: T_BASE, botToken: 't_wrk_x', envScope: 'prod' },
      () => okProbe({
        whoami: async () => ({ ok: true, authenticated: true, kind: 'worker', actor: { actor_id: 'worker:WO-1:W1', actor_type: 'bot', username: 'w1', display_name: 'W1', bot_role: 'worker', scoped_work_order_id: 'WO-1' } }),
      }),
    )).rejects.toMatchObject({ code: 'opsScopedWorkerToken' })

    await expect(resolveOpsDeployment(
      machine,
      { baseUrl: T_BASE, botToken: 't_ctrl_x', envScope: 'prod' },
      () => okProbe({
        listActors: async () => ({ actors: [{ actor_id: 'bot:resolver', enabled: true, publish_status: 'sandbox', bot_role: 'resolver' }] }),
      }),
    )).rejects.toMatchObject({ code: 'opsNotPublished' })

    await expect(resolveOpsDeployment(
      machine,
      { baseUrl: T_BASE, botToken: 't_ctrl_x', envScope: 'prod' },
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
      gate: () => ({ admissible: false, reason: 'not_allowed' }),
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

describe('Task 5: 16 native ops/F2 Worker tools, external MCP/Skill pass-through & kb_summary read-only guard', () => {
  const dirs: string[] = []
  const stores: Store[] = []

  afterEach(() => {
    for (const s of stores.splice(0)) s.close()
    for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true })
  })

  it('discovers operator-installed external skills in <skillsDir> and uses denylist so third-party MCP tools pass through', () => {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-ops-skills-'))
    dirs.push(dir)
    const skillDir = join(dir, 'pyccd-debugger')
    mkdirSync(skillDir, { recursive: true })
    writeFileSync(
      join(skillDir, 'SKILL.md'),
      '---\nname: pyccd-debugger\ndescription: PyCCD 流程图调试技能\n---\n\n使用 mcp__pyccd__flow_view 查看节点。',
      'utf8',
    )
    const found = scanExternalSkills(dir)
    expect(found).toHaveLength(1)
    expect(found[0]!.name).toBe('pyccd-debugger')
    expect(found[0]!.description).toContain('PyCCD')

    const inherited = ['pwsh', 'write', 'edit', 'subagent', 'mcp__pyccd__flow_view', 'ask_user', 'plugin_manager', 'schedule']
    const denied = selectDeniedTools(inherited, DENIED_WORKER_TOOLS)
    expect(denied).toContain('ask_user')
    expect(denied).toContain('plugin_manager')
    expect(denied).toContain('schedule')
    expect(denied).not.toContain('mcp__pyccd__flow_view')
    expect(denied).not.toContain('pwsh')
    expect(denied).not.toContain('subagent')
  })

  it('registers all 30 ops/Checklist/Plan/MachineAuth/Hub/F2 tools, enforces division_version & halt guards, supports item attachments/pasted_images, and restricts kb_summary mode to read-only + submit', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-ops-tools-'))
    dirs.push(dir)
    const store = new Store(join(dir, 'orchestrator.sqlite'))
    stores.push(store)

    const submitted: Array<{ method: string; url: string; body: Record<string, unknown> }> = []
    const master = new OpsApiClient({
      baseUrl: 'https://110.42.211.132:8080/personal-assistant/center/v1',
      token: 't_ctrl_master_999',
      envScope: 'prod',
      analysisHost: 'AG-07',
      fetchImpl: async (url, init) => {
        const u = String(url)
        const method = String(init?.method ?? 'GET').toUpperCase()
        const body = typeof init?.body === 'string' && init.body.trim().startsWith('{')
          ? JSON.parse(init.body) as Record<string, unknown>
          : {}
        submitted.push({ method, url: u, body })
        if (u.includes('/dispatch-worker')) {
          const isKb = body.worker_role === 'kb_summary'
          return new Response(JSON.stringify({
            ok: true,
            lease_id: isKb ? 'wl-kb1' : 'wl-w1',
            instance_id: isKb ? 'ins-kb1' : 'ins-w1',
            agent_id: isKb ? 'agw-kb1' : 'agw-w1',
            work_order_id: 'WO-20261214-010',
            run_id: isKb ? '' : 'run-w1',
            worker_actor_id: 'worker:WO-20261214-010:W1',
            worker_suffix: 'W1',
            worker_display_name: 'DSH SuperAgent #W1',
            worker_role: isKb ? 'kb_summary' : 'worker',
            status: 'active',
            expires_at: new Date(Date.now() + 3600_000).toISOString(),
            worker_token: isKb ? 't_wrk_kb_tok_123' : 't_wrk_w1_tok_123',
            division_version: 2,
            run: isKb ? null : { run_id: 'run-w1', division_version: 2 },
          }), { status: 200 })
        }
        if (u.endsWith('/transfers/download-ticket')) {
          return new Response(JSON.stringify({
            ok: true,
            transfer_id: 'tf-dl-1',
            batch_id: body.batch_id,
            rel_path: body.rel_path,
            filename: 'ng_01.png',
            size_bytes: 4,
            download_url: 'https://110.42.211.132:8080/personal-assistant/center/v1/transfers/dl/tk_dl_00000000000000000000000000000001',
          }), { status: 200 })
        }
        if (u.includes('/transfers/dl/') || u.includes('/download')) {
          return new Response(new Uint8Array([0x89, 0x50, 0x4e, 0x47]), {
            status: 200,
            headers: { 'content-type': 'image/png', 'content-disposition': 'attachment; filename="ng_01.png"' },
          })
        }
        if (u.endsWith('/transfers/upload-ticket')) {
          return new Response(JSON.stringify({
            ok: true,
            transfer_id: `tf-up-${submitted.length}`,
            upload_id: `up-${submitted.length}`,
            status: 'open',
            upload_url: `https://110.42.211.132:8080/personal-assistant/center/v1/transfers/up/tk_up_${String(submitted.length).padStart(32, '0')}`,
          }), { status: 200 })
        }
        if (u.includes('/transfers/up/')) {
          if (init?.body && typeof (init.body as ReadableStream<Uint8Array>).getReader === 'function') {
            const reader = (init.body as ReadableStream<Uint8Array>).getReader()
            while (!(await reader.read()).done) { /* drain stream */ }
          }
          return new Response(JSON.stringify({
            ok: true,
            status: 'completed',
            batch_id: `batch-up-${submitted.length}`,
          }), { status: 200 })
        }
        if (u.endsWith('/mcp')) {
          const params = (body.params ?? {}) as Record<string, unknown>
          const toolName = String(params.name ?? '')
          const toolArgs = (params.arguments ?? {}) as Record<string, unknown>
          if (toolName === 'get_context') {
            return new Response(JSON.stringify({
              jsonrpc: '2.0',
              id: body.id ?? 1,
              result: {
                structuredContent: {
                  ok: true,
                  grant_snapshot: {
                    grant_id: 'gr-10',
                    state: 'authorized',
                    machine_key: 'm-1',
                    machine_label: 'Winder-01',
                    access_level: 'read_only',
                  },
                  machine_readiness: 'ready',
                },
              },
            }), { status: 200 })
          }
          if (toolName === 'hub_catalog') {
            return new Response(JSON.stringify({
              jsonrpc: '2.0',
              id: body.id ?? 1,
              result: {
                structuredContent: {
                  revision: 'cat-10',
                  items: [
                    { release_id: 'ord:WO-20261214-010', source: 'boundary_order', tools: ['ops_report_work', 'ops_post_message', 'ops_report_progress'] },
                    { release_id: 'mach:m-1', source: 'machine', tools: ['f2_machine_get_access', 'f2_machine_call_tool'] },
                  ],
                },
              },
            }), { status: 200 })
          }
          if (toolName === 'hub_describe') {
            return new Response(JSON.stringify({
              jsonrpc: '2.0',
              id: body.id ?? 1,
              result: {
                structuredContent: {
                  ok: true,
                  release_id: toolArgs.release_id,
                  tool: toolArgs.tool,
                  catalog_revision: 'cat-10',
                  effect: toolArgs.tool === 'f2_machine_get_access' ? 'read' : 'write',
                  operation_id: `op_${String(toolArgs.tool ?? 'x')}`,
                },
              },
            }), { status: 200 })
          }
          if (toolName === 'hub_execute') {
            if (toolArgs.tool === 'f2_machine_get_access') {
              return new Response(JSON.stringify({
                jsonrpc: '2.0',
                id: body.id ?? 1,
                result: {
                  structuredContent: {
                    ok: true,
                    status: 'succeeded',
                    result: { ok: true, revision: 5, catalog_version: 'v1', machine_uuid: 'm-1' },
                  },
                },
              }), { status: 200 })
            }
            return new Response(JSON.stringify({
              jsonrpc: '2.0',
              id: body.id ?? 1,
              result: { structuredContent: { ok: true, status: 'succeeded', result: { ok: true } } },
            }), { status: 200 })
          }
          return new Response(JSON.stringify({
            jsonrpc: '2.0',
            id: body.id ?? 1,
            result: { structuredContent: { ok: true, status: 'succeeded', result: { ok: true } } },
          }), { status: 200 })
        }
        return new Response(JSON.stringify({ ok: true, work_order_id: 'WO-20261214-010', work_order: { messages: [] } }), { status: 200 })
      },
    })

    const leases = new WorkerLeaseManager(store, () => master)
    const workerMcp = new WorkerMcpSessionManager(store, leases)
    const workLease = await leases.ensureWorkLease('WO-20261214-010', 't-10')
    leases.updateControlStateByKey(leaseKeyOf(workLease), {
      activeTaskRef: 'task-10',
      activeTaskRevision: 1,
      activeTaskState: 'claimed',
    })
    const fakeEvents = [{ type: 'user/message', data: { role: 'user', content: [{ type: 'text', text: '分析卷绕机偏移' }] } }]
    const fakeCtx = {
      agents: { get: () => ({ session: { snapshotEvents: () => fakeEvents } }) },
      sessionController: { inspect: async () => ({ events: fakeEvents }) },
    }
    const archiver = new ContextArchiver(fakeCtx as never, leases)

    const workDir = join(dir, 'work', 'wo-10')
    mkdirSync(workDir, { recursive: true })
    const sampleImg = join(workDir, 'annotated.png')
    writeFileSync(sampleImg, Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a]))
    const kbSubmittedCalls: Array<{ woId: string; ticketId: string; cleanupDir?: string }> = []

    const ticket = {
      id: 't-10',
      title: 'WO-20261214-010',
      decisionId: 'd-10',
      mandate: { policyVersion: 'v1', actor: { source: 'ops', id: 'eng' }, strength: 'explicit', scope: 'WO-20261214-010', basis: { source: 'ops', via: 'addressed', addressed: 'direct', meta: { workOrderId: 'WO-20261214-010' } } },
      channels: [],
      assignments: [],
      inputs: [],
      undelivered: [],
      createdAt: '',
      updatedAt: '',
      origin: { triggerId: 'tr-1', triggerIds: ['tr-1'] },
      execution: { name: 'wo-10', directory: workDir, assignment: '' },
    } as unknown as Ticket

    const tools = opsWorkerTools({
      leases,
      workerMcp,
      archiver,
      stateDir: dir,
      cleanupWorkspaceOnClose: () => true,
      onKnowledgeSummarySubmitted: (woId, ticketId, cleanupDir) => {
        kbSubmittedCalls.push({ woId, ticketId, cleanupDir })
      },
    }, ticket)
    expect(tools).toHaveLength(39)
    const byName = new Map(tools.map(t => [t.name, t]))
    expect(byName.has('ops_reply_progress')).toBe(true)
    for (const onDemandTool of ['ops_list_messages', 'ops_list_files', 'ops_checklist_items_list', 'ops_plan_items_list', 'ops_get_worker_context', 'ops_transfer_status', 'ops_transfer_list', 'ops_transfer_cancel']) {
      expect(byName.has(onDemandTool)).toBe(true)
    }
    const execCtx = new AbortController().signal

    // Checklist CRUD + shared-zone attachments + local image_paths -> pasted_images + remove_attachment_keys
    await byName.get('ops_checklist_item_create')!.execute({
      title: '检查真空发生器过滤棉是否堵塞',
      checker_name: '现场操作员 / 程庆宇',
      status: 'pending',
      result_note: '历史案例 70% 源于油污堵塞',
      source_ref: 'WO-20261201-003 / 真空告警知识库',
      attachments: [{ batch_id: 'batch-1', rel_path: 'cam_crop.png' }],
      image_paths: [sampleImg],
    }, execCtx)
    const chkCreate = submitted.find(s => s.method === 'POST' && s.url.endsWith('/checklist-items'))
    expect(chkCreate).toBeDefined()
    expect(chkCreate!.body).toMatchObject({
      title: '检查真空发生器过滤棉是否堵塞',
      checker_name: '现场操作员 / 程庆宇',
      source_ref: 'WO-20261201-003 / 真空告警知识库',
      attachments: [{ batch_id: 'batch-1', rel_path: 'cam_crop.png' }],
    })
    expect(Array.isArray(chkCreate!.body.pasted_images)).toBe(true)
    expect((chkCreate!.body.pasted_images as Array<Record<string, string>>)[0]!.data_url).toMatch(/^data:image\/png;base64,/)
    expect(chkCreate!.body.source_type).toBeUndefined()

    await byName.get('ops_checklist_item_update')!.execute({
      item_id: 'chk-001',
      status: 'failed',
      result_note: '峰值负压仅 -41kPa',
      remove_attachment_keys: ['batch-old:old.png'],
    }, execCtx)
    expect(submitted.some(s => s.method === 'PATCH' && s.url.endsWith('/checklist-items/chk-001') && s.body.status === 'failed')).toBe(true)

    await byName.get('ops_checklist_item_delete')!.execute({ item_id: 'chk-001' }, execCtx)
    expect(submitted.some(s => s.method === 'DELETE' && s.url.endsWith('/checklist-items/chk-001'))).toBe(true)

    // Plan-Item CRUD + attachments + local image_paths
    await byName.get('ops_plan_item_create')!.execute({
      title: '更换真空过滤棉并复测',
      owner_name: '程庆宇',
      status: 'pending',
      planned_start_at: '2026-12-15 15:00',
      planned_end_at: '2026-12-15 16:00',
      attachments: [{ batch_id: 'batch-1', rel_path: 'cam_crop.png' }],
      image_paths: [sampleImg],
    }, execCtx)
    expect(submitted.some(s => s.method === 'POST' && s.url.endsWith('/plan-items') && s.body.owner_name === '程庆宇')).toBe(true)

    await byName.get('ops_plan_item_update')!.execute({ item_id: 'plan-001', status: 'done', note: '复测通过' }, execCtx)
    expect(submitted.some(s => s.method === 'PATCH' && s.url.endsWith('/plan-items/plan-001') && s.body.status === 'done')).toBe(true)

    await byName.get('ops_plan_item_delete')!.execute({ item_id: 'plan-001' }, execCtx)
    expect(submitted.some(s => s.method === 'DELETE' && s.url.endsWith('/plan-items/plan-001'))).toBe(true)

    // ops_download_file uses unified transfer ticket with rel_path and identifies images
    const dl = await byName.get('ops_download_file')!.execute({ batch_id: 'fb-1', rel_path: 'cam1/ng_01.png' }, execCtx) as Record<string, unknown>
    expect(dl.ok).toBe(true)
    expect(dl.is_image).toBe(true)
    expect(submitted.some(s => s.url.endsWith('/transfers/download-ticket') && s.body.batch_id === 'fb-1' && s.body.rel_path === 'cam1/ng_01.png')).toBe(true)
    expect(submitted.some(s => s.method === 'GET' && s.url.includes('/transfers/dl/'))).toBe(true)

    // ops_upload_artifact & ops_report_progress & ops_update_summary & ops_archive_context
    const sampleCase = join(workDir, 'site_pack.pyccdcase')
    writeFileSync(sampleCase, Buffer.from([0x50, 0x4b, 0x03, 0x04, 0x01, 0x02]))
    await byName.get('ops_upload_artifact')!.execute({ file_path: sampleImg, artifact_role: 'compare_image', compare_label: '偏移对比' }, execCtx)
    await byName.get('ops_upload_artifact')!.execute({ file_path: sampleCase, note: 'PyCCD 现场复现包' }, execCtx)
    await byName.get('ops_upload_artifact')!.execute({ file_path: sampleCase, artifact_role: 'package', post_to_chat: false }, execCtx)
    await byName.get('ops_report_progress')!.execute({ action_text: '校验相机基准', step: 1, total: 3 }, execCtx)
    await byName.get('ops_update_summary')!.execute({ verified_facts: '基准线偏移 1.2mm', next_step: '现场校准后复测' }, execCtx)
    await byName.get('ops_archive_context')!.execute({ checkpoint_reason: 'hold', context_summary: '阶段检查点' }, execCtx)
    expect(submitted.some(s => s.url.endsWith('/transfers/upload-ticket') && s.body.artifact_role === 'compare_image' && s.body.post_to_chat === true)).toBe(true)
    expect(submitted.some(s => s.url.endsWith('/transfers/upload-ticket') && s.body.filename === 'site_pack.pyccdcase' && s.body.artifact_role === 'file' && s.body.post_to_chat === true && s.body.mime_type === 'application/octet-stream')).toBe(true)
    expect(submitted.some(s => s.url.endsWith('/transfers/upload-ticket') && s.body.filename === 'site_pack.pyccdcase' && s.body.artifact_role === 'package' && s.body.post_to_chat === false)).toBe(true)
    expect(submitted.some(s => s.method === 'PUT' && s.url.includes('/transfers/up/'))).toBe(true)
    expect(submitted.some(s => s.url.includes('/worker-context') && s.body.checkpoint_reason === 'hold')).toBe(true)

    // F2 request_id schema rejects invalid colon character before hitting broker
    expect(() => byName.get('f2_machine_call_tool')!.schema.parse({
      revision: 5,
      catalog_version: 'v1',
      app_id: 'pyccd',
      instance_id: 'cam1',
      tool: 'query_alarms',
      args: {},
      request_id: 'bad:id',
    })).toThrow()

    // F2 access succeeds with compact payload (no repeated _untrusted_diagnostic_data / _safety_notice bloat)
    const acc = await byName.get('f2_machine_get_access')!.execute({ division_version: 2 }, execCtx) as Record<string, unknown>
    expect(acc.ok).toBe(true)
    expect(acc._untrusted_diagnostic_data).toBeUndefined()
    expect(acc._safety_notice).toBeUndefined()

    // Wrong division_version is rejected locally before network call
    await expect(byName.get('f2_machine_call_tool')!.execute({
      division_version: 1,
      revision: 5,
      catalog_version: 'v1',
      app_id: 'pyccd',
      instance_id: 'cam1',
      tool: 'query_alarms',
      args: {},
      request_id: 'req-1',
    }, execCtx)).rejects.toThrow(/analysis_division_required/)

    // Halted lease blocks F2, Checklist, and Plan-Item write calls
    leases.updateControlState('WO-20261214-010', { status: 'paused' })
    await expect(byName.get('f2_machine_get_access')!.execute({ division_version: 2 }, execCtx))
      .rejects.toThrow(/control_halted/)
    await expect(byName.get('ops_checklist_item_create')!.execute({ title: 'blocked while paused' }, execCtx))
      .rejects.toThrow(/control_halted/)
    await expect(byName.get('ops_plan_item_create')!.execute({ title: 'blocked while paused' }, execCtx))
      .rejects.toThrow(/control_halted/)

    // Switch to kb_summary mode: F2, ops_post_message, Checklist & Plan writes must be blocked, while submit_knowledge_summary uploads real snapshotEvents
    // and defers workspace cleanup via callback (never deleting cwd mid-turn)
    await leases.ensureKbSummaryLease('WO-20261214-010', 't-10')
    const kbTools = opsWorkerTools({ leases, workerMcp, archiver, stateDir: dir, cleanupWorkspaceOnClose: () => true }, ticket)
    expect(kbTools.some(t => t.name === 'ops_reply_progress')).toBe(false)
    await expect(byName.get('ops_reply_progress')!.execute({ message: 'should block in kb_summary' }, execCtx))
      .rejects.toThrow(/kb_summary_readonly_mode/)
    await expect(byName.get('ops_post_message')!.execute({ text: 'should block' }, execCtx))
      .rejects.toThrow(/kb_summary_readonly_mode/)
    await expect(byName.get('f2_machine_get_access')!.execute({ division_version: 2 }, execCtx))
      .rejects.toThrow(/kb_summary_readonly_mode/)
    await expect(byName.get('ops_checklist_item_create')!.execute({ title: 'blocked in kb_summary' }, execCtx))
      .rejects.toThrow(/kb_summary_readonly_mode/)
    await expect(byName.get('ops_plan_item_update')!.execute({ item_id: 'plan-1', status: 'done' }, execCtx))
      .rejects.toThrow(/kb_summary_readonly_mode/)

    const kbRes = await byName.get('ops_submit_knowledge_summary')!.execute({
      title: '卷绕机定位偏移复盘',
      markdown_content: '# 根因与措施\n已校准基准线',
    }, execCtx) as Record<string, unknown>
    expect(kbRes.ok).toBe(true)
    const kbPost = submitted.find(s => s.url.includes('/knowledge-summary'))
    expect(kbPost).toBeDefined()
    expect((kbPost!.body.worker_context_json as Record<string, unknown>).entry_count).toBe(1)
    expect(String(kbPost!.body.worker_context_markdown)).toContain('分析卷绕机偏移')
    expect(kbSubmittedCalls).toEqual([{ woId: 'WO-20261214-010', ticketId: 't-10', cleanupDir: workDir }])
  })
})
