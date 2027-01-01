/**
 * CM-005 Dynamic Machine Authorization Compatibility & PyCCD Local Login Guidance Regression Suite.
 *
 * Verifies every requirement in `F2-CM005-W2截图403与EXE空目录排查及修改建议.md` using isolated synthetic data:
 * 1. CM-005 dynamic grant (`grant_revision=24`, no `access_level`/`permissions`/`inherited_scope`):
 *    - Preserves `grantRevision=24`, `permissions=[]`, `grantMode='cm005_dynamic'`
 *    - Allows `page.list`, `ui.capture`, and `result.upload` to reach T (`mcpHubExecute`), while retaining A06 material confirmation & independent `receipt_id` verification!
 * 2. Legacy explicit `read_only`/`read_and_upload` & CM-005 `inherited_scope='read_only'` preserve original restrictions;
 *    `confirming` / `sync_state='pending'` and unknown grant states fail closed (never auto-grant!).
 * 3. Pre-upgrade cached hold recovery (`permissions=['READ'], holdRevision=0, grantMode=undefined`) heals automatically via T re-sync
 *    without releasing grant, recreating order, redispatching Worker, or replaying in-flight/unknown uploads.
 * 4. Same-machine idempotency (`ready`, `empty_catalog`, `confirming`) produces 0 redundant `ops_request_machine_access` calls to T;
 *    new CM-005 requests strip legacy `access_level`/`app_id` when schema sets `additionalProperties: false`.
 * 5. All 5 rows of `buildMachineReadinessHint`, CM-005 `machine_auth_approved` prompt (zero fabricated `权限=READ`),
 *    and prompt/skill consistency (PyCCD login vs Mattermost login, zero legacy tier prompts).
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import { mkdirSync, mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { Store } from '../src/app/store.ts'
import { buildMachineReadinessHint, opsWorkerTools } from '../src/app/tools/ops-worker.ts'
import { Engine, type Policy, type SourceScope } from '../src/core/index.ts'
import { ticketExecution } from '../src/executor/dsh.ts'
import { KV, type PersistedMachineHold } from '../src/kv.ts'
import { OpsApiClient } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager } from '../src/ops/leases.ts'
import { parseGrantSnapshot, parseHoldObject, permissionsFromAccessLevel, WorkerMcpSessionManager } from '../src/ops/worker-mcp.ts'
import { OpsWorkOrderController, type OpsSourceConfig } from '../src/sources/ops.ts'

function sendJson(res: ServerResponse, status: number, payload: unknown): void {
  res.statusCode = status
  res.setHeader('Content-Type', 'application/json; charset=utf-8')
  res.end(JSON.stringify(payload))
}

function mcpTextOk(id: unknown, payload: Record<string, unknown>): Record<string, unknown> {
  return {
    jsonrpc: '2.0',
    id,
    result: { content: [{ type: 'text', text: JSON.stringify(payload) }] },
  }
}

describe('CM-005 dynamic machine authorization compatibility, cache healing & PyCCD login hints', () => {
  const cleanups: Array<() => Promise<void>> = []

  afterEach(async () => {
    while (cleanups.length) {
      await cleanups.pop()!()
    }
  })

  async function createHarness(
    handler: (ctx: { req: IncomingMessage; url: URL; body: Record<string, unknown>; res: ServerResponse }) => void,
  ) {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-cm005-'))
    const server = createServer((req, res) => {
      const chunks: Buffer[] = []
      req.on('data', c => chunks.push(c))
      req.on('end', () => {
        const raw = Buffer.concat(chunks).toString('utf8')
        let body: Record<string, unknown> = {}
        try { body = raw ? JSON.parse(raw) : {} } catch { /* ignore */ }
        const url = new URL(req.url ?? '/', 'http://127.0.0.1')
        handler({ req, url, body, res })
      })
    })
    await new Promise<void>(resolveReady => server.listen(0, '127.0.0.1', () => resolveReady()))
    const addr = server.address() as { port: number }
    const baseUrl = `http://127.0.0.1:${addr.port}/personal-assistant/center/v1`

    const store = new Store(join(dir, 'orchestrator.sqlite'))
    const masterClient = new OpsApiClient({
      baseUrl,
      token: 'ctrl_tok_cm005',
      envScope: 'demo',
      analysisHost: 'DSH-CM005-HOST',
      timeoutMs: 5000,
    })
    const leases = new WorkerLeaseManager(store, () => masterClient)
    const workerMcp = new WorkerMcpSessionManager(store, leases)
    const archiver = new ContextArchiver(
      {
        agents: { get: () => undefined },
        sessionController: { inspect: async () => ({ events: [] }) },
      } as never,
      leases,
    )

    const delivered: Array<{ ticketId: string; text: string }> = []
    const strictPolicy: Policy = {
      version: 'v1',
      paused: false,
      evalTimeoutMs: 60_000,
      gate: () => ({ admissible: false, reason: 'direct_only' }),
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
        start: t => {
          const last = [...t.inputs].reverse().find(i => i.kind === 'trigger')
          const trig = last?.kind === 'trigger' ? store.triggers.get(last.triggerId) : store.triggers.get(t.origin.triggerId)
          delivered.push({ ticketId: t.id, text: trig?.text ?? '' })
        },
        deliver: t => {
          const last = [...t.inputs].reverse().find(i => i.kind === 'trigger')
          const trig = last?.kind === 'trigger' ? store.triggers.get(last.triggerId) : undefined
          delivered.push({ ticketId: t.id, text: trig?.text ?? '' })
        },
        stop: () => {},
      },
      prepareTicket: (ticket, outcome) => {
        const exec = ticketExecution(ticket, outcome, store.settings(), dir)
        mkdirSync(exec.directory, { recursive: true })
        return { ...ticket, execution: exec }
      },
      outbox: { send: () => ({ id: 'm', status: 'queued', reused: false }), withdraw: () => {}, status: () => undefined },
    })

    const cfg: OpsSourceConfig = {
      baseUrl,
      botToken: 'ctrl_tok_cm005',
      envScope: 'demo',
      analysisHost: 'DSH-CM005-HOST',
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

    cleanups.push(async () => {
      controller.dispose()
      store.close()
      await new Promise<void>(resolveClose => server.close(() => resolveClose()))
      rmSync(dir, { recursive: true, force: true })
    })

    const dispatchBoundTWorker = async (woId = 'WO-CM005-1') => {
      const disp = await controller.ensureDispatchedWorkOrder(woId, 'CM-005 兼容回归', 'W1', {
        workerSuffix: 'W1',
        instanceId: 'ins_cm005_1',
        preDispatchedLease: {
          protocol_version: 'v1.1',
          lease_id: 'lse_cm005_1',
          lease_revision: 1,
          run_id: 'run_cm005_1',
          run_revision: 1,
          binding_revision: 1,
          policy_revision: 1,
          template_id: 'tpl_cm005',
          template_revision: 1,
          instance_id: 'ins_cm005_1',
          agent_id: 'ag_cm005_1',
          actor_id: `worker:${woId}:W1`,
          worker_actor_id: `worker:${woId}:W1`,
          worker_suffix: 'W1',
          worker_role: 'worker',
          center_bind_status: 'bound',
          worker_token: 'opsworker_cm005_tok',
          expires_at: '2099-01-01T00:00:00Z',
        },
      })
      leases.updateControlStateByKey(disp.instanceKey, {
        tAdopted: true,
        activeTaskRef: 'task_cm005_1',
        activeTaskRevision: 1,
        activeTaskState: 'claimed',
      })
      return disp
    }

    const makeTools = (ticketId: string) => {
      const ticket = store.tickets.get(ticketId)!
      return new Map(
        opsWorkerTools(
          { leases, workerMcp, archiver, stateDir: dir, cleanupWorkspaceOnClose: () => false },
          ticket,
        ).map(t => [t.name, t]),
      )
    }

    return { dir, store, leases, workerMcp, engine, controller, delivered, dispatchBoundTWorker, makeTools }
  }

  it('1. parses CM-005 dynamic grant (rev=24, no legacy tier), inherited_scope, legacy tiers, confirming, and unknown states accurately', () => {
    // Empty access_level never fabricates READ
    expect(permissionsFromAccessLevel(undefined)).toEqual([])
    expect(permissionsFromAccessLevel('')).toEqual([])
    expect(permissionsFromAccessLevel('read_only')).toEqual(['READ'])
    expect(permissionsFromAccessLevel('read_and_upload')).toEqual(['READ', 'CAPTURE', 'UPLOAD'])

    // CM-005 normal dynamic grant (rev 24, no access_level / permissions / inherited_scope)
    const dyn = parseHoldObject({
      application_id: 'app_24',
      grant_id: 'tg_rev24',
      grant_revision: 24,
      machine_key: 'sample-A',
      state: 'authorized',
      sync_state: 'synced',
    }, 'ready')
    expect(dyn).toMatchObject({
      holdId: 'tg_rev24',
      holdRevision: 24,
      grantRevision: 24,
      grantMode: 'cm005_dynamic',
      grantState: 'authorized',
      syncState: 'synced',
      machineKey: 'sample-A',
      permissions: [],
      activationState: 'active',
    })

    // CM-005 migrated legacy read-only decision (`inherited_scope: 'read_only'`)
    const inherited = parseHoldObject({
      application_id: 'app_12',
      grant_id: 'tg_inh12',
      grant_revision: 12,
      machine_key: 'sample-A',
      state: 'authorized',
      sync_state: 'synced',
      inherited_scope: 'read_only',
    }, 'ready')
    expect(inherited).toMatchObject({
      holdId: 'tg_inh12',
      grantRevision: 12,
      grantMode: 'legacy',
      inheritedScope: 'read_only',
      permissions: ['READ'],
      activationState: 'active',
    })

    // CM-005 confirming / sync pending -> activationState = 'provisioning' (blocks execution until synced)
    const confirming = parseHoldObject({
      application_id: 'app_25',
      grant_id: 'tg_conf25',
      grant_revision: 25,
      machine_key: 'sample-A',
      state: 'confirming',
      sync_state: 'pending',
    }, 'empty_catalog')
    expect(confirming).toMatchObject({
      holdId: 'tg_conf25',
      grantRevision: 25,
      grantMode: 'cm005_dynamic',
      grantState: 'confirming',
      syncState: 'pending',
      permissions: [],
      activationState: 'provisioning',
    })

    // Explicit legacy access_level tiers
    expect(parseHoldObject({ grant_id: 'gr_ro', machine_key: 'm1', state: 'authorized', access_level: 'read_only' }, 'ready')).toMatchObject({
      grantMode: 'legacy',
      permissions: ['READ'],
    })
    expect(parseHoldObject({ grant_id: 'gr_up', machine_key: 'm1', state: 'authorized', access_level: 'read_and_upload' }, 'ready')).toMatchObject({
      grantMode: 'legacy',
      permissions: ['READ', 'CAPTURE', 'UPLOAD'],
    })

    // Unknown grant state fails closed (activeHold = null + unknownState flagged)
    const unknownSnap = parseGrantSnapshot({
      current_revision: 30,
      active: { grant_id: 'tg_unk', grant_revision: 30, machine_key: 'sample-A', state: 'mystery_state', sync_state: 'synced' },
    })
    expect(unknownSnap.activeHold).toBeNull()
    expect(unknownSnap.unknownState).toBe('mystery_state')
  })

  it('2. heals pre-upgrade stale cache (READ / rev=0) via T re-sync without releasing grant, executes page.list/ui.capture/result.upload, preserves A06 upload receipts, and prevents duplicate replay', async () => {
    const executedTools: Array<{ tool: string; args: Record<string, unknown>; opId?: string }> = []
    let currentGrantActive: Record<string, unknown> | null = {
      application_id: 'app_24',
      grant_id: 'tg_rev24',
      grant_revision: 24,
      machine_key: 'sample-A',
      state: 'authorized',
      sync_state: 'synced',
    }
    let currentReadiness = 'ready'
    let machineTools = ['page.list', 'ui.capture', 'result.upload']
    let uploadResponseMode: 'attached' | 'missing_receipt' | 'material_confirm' = 'attached'
    let opCounter = 0

    const h = await createHarness(({ url, body, res }) => {
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const name = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        if (name === 'get_context') {
          return sendJson(res, 200, mcpTextOk(body.id, {
            work_order_id: 'WO-CM005-1',
            run_id: 'run_cm005_1',
            grant_snapshot: {
              paused: false,
              stopped: false,
              current_revision: currentGrantActive ? Number(currentGrantActive.grant_revision ?? 24) : 25,
              active: currentGrantActive,
              pending: null,
              revoking: null,
            },
            machine_readiness: currentReadiness,
            messages: [],
          }))
        }
        if (name === 'hub_catalog') {
          const items: Array<Record<string, unknown>> = [
            {
              release_id: 'rel_border_1',
              name: '工单固定能力',
              version: '1.0',
              source: 'boundary_order',
              tools: ['ops_list_order_machines', 'ops_request_machine_access', 'ops_release_machine_access'],
            },
          ]
          if (currentGrantActive && machineTools.length > 0) {
            items.push({
              release_id: 'rel_mach_cm005',
              name: 'PyCCD Demo',
              version: '2.0',
              source: 'machine',
              machine_label: 'sample-A',
              app_id: 'pyccd',
              tools: machineTools,
            })
          }
          return sendJson(res, 200, mcpTextOk(body.id, {
            revision: `cat_${currentReadiness}_${machineTools.length}`,
            unchanged: false,
            items,
          }))
        }
        if (name === 'hub_describe') {
          const tname = String(args.tool ?? '')
          if (tname === 'ops_request_machine_access') {
            return sendJson(res, 200, mcpTextOk(body.id, {
              tool: tname,
              effect: 'write',
              operation_id: `op_req_${++opCounter}`,
              catalog_revision: `cat_${currentReadiness}_${machineTools.length}`,
              inputSchema: {
                type: 'object',
                properties: { machine_key: { type: 'string' }, reason: { type: 'string' } },
                additionalProperties: false,
              },
            }))
          }
          return sendJson(res, 200, mcpTextOk(body.id, {
            tool: tname,
            effect: tname === 'page.list' ? 'read' : 'job',
            operation_id: `op_exec_${++opCounter}`,
            catalog_revision: `cat_${currentReadiness}_${machineTools.length}`,
            inputSchema: { type: 'object', properties: {} },
          }))
        }
        if (name === 'hub_execute') {
          const tname = String(args.tool ?? '')
          executedTools.push({
            tool: tname,
            args: (args.arguments ?? {}) as Record<string, unknown>,
            opId: typeof args.operation_id === 'string' ? args.operation_id : undefined,
          })
          if (tname === 'ops_request_machine_access') {
            return sendJson(res, 200, mcpTextOk(body.id, {
              status: 'pending_approval',
              application_id: 'app_new_B',
              request_id: 'app_new_B',
            }))
          }
          if (tname === 'result.upload') {
            if (uploadResponseMode === 'material_confirm') {
              return sendJson(res, 200, mcpTextOk(body.id, {
                status: 'failed',
                reason: 'material_confirmation_required',
                code: 'material_confirmation_required',
                message: '请工程师确认本次上传材料',
              }))
            }
            if (uploadResponseMode === 'missing_receipt') {
              return sendJson(res, 200, mcpTextOk(body.id, {
                status: 'succeeded',
                batch_id: 'batch_only_no_receipt',
              }))
            }
            return sendJson(res, 200, mcpTextOk(body.id, {
              status: 'succeeded',
              batch_id: 'batch_u1',
              receipt_id: 'rcpt_independent_1',
              receipt: { receipt_id: 'rcpt_independent_1', state: 'attached' },
              attached_items: [{ filename: 'capture.png', batch_id: 'batch_u1' }],
            }))
          }
          return sendJson(res, 200, mcpTextOk(body.id, { status: 'queued', job_id: `job_${tname}` }))
        }
      }
      return sendJson(res, 200, { ok: true })
    })

    const disp = await h.dispatchBoundTWorker('WO-CM005-1')
    const sig = new AbortController().signal

    // Seed PRE-UPGRADE stale cache (`permissions: ['READ'], holdRevision: 0, grantMode: undefined`)!
    const stalePreUpgradeHold: PersistedMachineHold = {
      holdId: 'tg_rev24',
      holdRevision: 0,
      machineKey: 'sample-A',
      machine: 'sample-A',
      permissions: ['READ'],
      status: 'active',
      activationState: 'active',
    }
    h.leases.updateControlStateByKey(disp.instanceKey, {
      activeHold: stalePreUpgradeHold,
      holdRevision: 0,
    })

    const tools = h.makeTools(disp.ticketId)
    // Refresh catalog (even with refresh=false!) heals pre-upgrade cache directly from T without releasing grant!
    const cat = (await tools.get('ops_hub_catalog')!.execute({ refresh: false }, sig)) as Record<string, unknown>
    expect(cat.machine_readiness).toBe('ready')
    expect(cat.machine_hint).toBeUndefined() // Row 4: ready catalog NEVER blames login!
    const healedHold = h.leases.getByInstanceKey(disp.instanceKey)!.activeHold!
    expect(healedHold.grantMode).toBe('cm005_dynamic')
    expect(healedHold.grantRevision).toBe(24)
    expect(healedHold.permissions).toEqual([])
    expect((cat.current_hold as Record<string, unknown>).permissions).toBeUndefined()

    // Same-machine `ops_request_machine_access` (both ready AND empty_catalog) produces ZERO new requests to T!
    const sameReady = (await tools.get('ops_request_machine_access')!.execute({
      machine: 'sample-A',
      reason: '需要截图确认页面',
    }, sig)) as Record<string, unknown>
    expect(sameReady.already_granted).toBe(true)
    expect(sameReady.status).toBe('succeeded')
    expect(executedTools.filter(e => e.tool === 'ops_request_machine_access')).toHaveLength(0)

    // Execute all 3 tools: page.list, ui.capture, result.upload -> ALL reach T (`mcpHubExecute`)!
    const pRes = (await tools.get('ops_hub_execute')!.execute({ release_id: 'rel_mach_cm005', tool: 'page.list', arguments: {} }, sig)) as Record<string, unknown>
    const cRes = (await tools.get('ops_hub_execute')!.execute({ release_id: 'rel_mach_cm005', tool: 'ui.capture', arguments: {} }, sig)) as Record<string, unknown>
    const uRes = (await tools.get('ops_hub_execute')!.execute({ release_id: 'rel_mach_cm005', tool: 'result.upload', arguments: { file: 'a.png' } }, sig)) as Record<string, unknown>
    expect(pRes.status).toBe('queued')
    expect(cRes.status).toBe('queued')
    expect(uRes.status).toBe('succeeded')
    expect(uRes.receipt_id).toBe('rcpt_independent_1')

    // A06 material confirmation & missing receipt verification STILL enforced under CM-005!
    uploadResponseMode = 'material_confirm'
    const mcRes = (await tools.get('ops_hub_execute')!.execute({ release_id: 'rel_mach_cm005', tool: 'result.upload', arguments: { file: 'b.png' } }, sig)) as Record<string, unknown>
    expect(mcRes.needs_material_confirmation).toBe(true)

    uploadResponseMode = 'missing_receipt'
    const unkRes = (await tools.get('ops_hub_execute')!.execute({ release_id: 'rel_mach_cm005', tool: 'result.upload', arguments: { file: 'c.png' } }, sig)) as Record<string, unknown>
    expect(unkRes.status).toBe('unknown')
    // Duplicate upload while original is `unknown` MUST NOT replay!
    const beforeDupCount = executedTools.filter(e => e.tool === 'result.upload').length
    const dupRes = (await tools.get('ops_hub_execute')!.execute({ release_id: 'rel_mach_cm005', tool: 'result.upload', arguments: { file: 'c.png' } }, sig)) as Record<string, unknown>
    expect(dupRes.duplicate_suppressed).toBe(true)
    expect(executedTools.filter(e => e.tool === 'result.upload')).toHaveLength(beforeDupCount)

    // Empty catalog on same authorized machine: 0 new requests + accurate Row 2 hint (not asserting unlogged-in!)
    currentReadiness = 'empty_catalog'
    machineTools = []
    const emptyCat = (await tools.get('ops_hub_catalog')!.execute({ refresh: true }, sig)) as Record<string, unknown>
    expect(emptyCat.machine_readiness).toBe('empty_catalog')
    expect(String(emptyCat.machine_hint)).toContain('PyCCD 已启动')
    expect(String(emptyCat.machine_hint)).toContain('无需重新审批工单')
    const sameEmpty = (await tools.get('ops_request_machine_access')!.execute({
      machine: 'sample-A',
      reason: '目录为空重试',
    }, sig)) as Record<string, unknown>
    expect(sameEmpty.already_granted).toBe(true)
    expect(executedTools.filter(e => e.tool === 'ops_request_machine_access')).toHaveLength(0)

    // Switching to DIFFERENT machine (`sample-B`) against CM-005 schema (`additionalProperties: false`) sends ONLY `{ machine_key, reason }`!
    await tools.get('ops_request_machine_access')!.execute({
      machine: 'sample-B',
      reason: '切换检查 B 机台',
      access_level: 'read_and_upload',
      app_id: 'pyccd',
    }, sig)
    const reqCall = executedTools.find(e => e.tool === 'ops_request_machine_access')!
    expect(reqCall.args).toEqual({ machine_key: 'sample-B', reason: '切换检查 B 机台' })

    // Confirming state blocks machine execution cleanly (`409 sync_pending`), and `inherited_scope='read_only'` blocks capture/upload!
    currentReadiness = 'ready'
    machineTools = ['page.list', 'ui.capture', 'result.upload']
    currentGrantActive = {
      application_id: 'app_26',
      grant_id: 'tg_conf26',
      grant_revision: 26,
      machine_key: 'sample-A',
      state: 'confirming',
      sync_state: 'pending',
    }
    await tools.get('ops_hub_catalog')!.execute({ refresh: true }, sig)
    await expect(
      tools.get('ops_hub_execute')!.execute({ release_id: 'rel_mach_cm005', tool: 'page.list', arguments: {} }, sig),
    ).rejects.toThrow(/sync_pending|同步确认中/)

    currentGrantActive = {
      application_id: 'app_27',
      grant_id: 'tg_inh27',
      grant_revision: 27,
      machine_key: 'sample-A',
      state: 'authorized',
      sync_state: 'synced',
      inherited_scope: 'read_only',
    }
    await tools.get('ops_hub_catalog')!.execute({ refresh: true }, sig)
    const inhRead = (await tools.get('ops_hub_execute')!.execute({ release_id: 'rel_mach_cm005', tool: 'page.list', arguments: {} }, sig)) as Record<string, unknown>
    expect(inhRead.status).toBe('queued')
    await expect(
      tools.get('ops_hub_execute')!.execute({ release_id: 'rel_mach_cm005', tool: 'ui.capture', arguments: {} }, sig),
    ).rejects.toThrow(/inherited_scope=read_only/)

    // Unknown grant state fails closed on refresh & execution (never auto-grants!)
    currentGrantActive = {
      application_id: 'app_28',
      grant_id: 'tg_unk28',
      grant_revision: 28,
      machine_key: 'sample-A',
      state: 'unknown_vendor_state',
      sync_state: 'synced',
    }
    const unkCat = (await tools.get('ops_hub_catalog')!.execute({ refresh: true }, sig)) as Record<string, unknown>
    expect(unkCat.current_hold).toBeUndefined()
    await expect(
      h.workerMcp.executeTool(disp.instanceKey, { releaseId: 'rel_mach_cm005', toolName: 'page.list', arguments: {} }),
    ).rejects.toThrow(/denied|hold_state_unknown|machine_access_not_held/)
  })

  it('3. verifies all 5 PyCCD login/readiness hint rows, CM-005 approval prompt (zero fabricated READ), and prompt/skill consistency', async () => {
    const dynHold: PersistedMachineHold = {
      holdId: 'tg_24',
      holdRevision: 24,
      grantRevision: 24,
      grantMode: 'cm005_dynamic',
      grantState: 'authorized',
      syncState: 'synced',
      machineKey: 'sample-A',
      machine: 'sample-A',
      permissions: [],
      status: 'active',
      activationState: 'active',
    }

    // Row 1: Authorized + explicit local PyCCD Agent permission check failed
    const row1 = buildMachineReadinessHint({
      hold: dynHold,
      machineReadiness: 'empty_catalog',
      toolCount: 0,
      localSignal: 'local_agent_permission_denied: 本机 Agent 权限校验未通过',
    })!
    expect(row1).toContain('工单已授权')
    expect(row1).toContain('PyCCD 用户菜单登录具备 Agent 权限的账号')
    expect(row1).toContain('后台监控')
    expect(row1).toContain('无需重新审批工单')
    expect(row1).toContain('Mattermost 登录不同')

    // Row 2: Authorized + only empty_catalog or tools_online=false (no definitive claim of unlogged-in)
    const row2 = buildMachineReadinessHint({
      hold: dynHold,
      machineReadiness: 'empty_catalog',
      toolCount: 0,
      toolsOnline: false,
    })!
    expect(row2).toContain('工单已授权，当前未收到可用工具')
    expect(row2).toContain('PyCCD 已启动')
    expect(row2).toContain('F2 只读协助')
    expect(row2).toContain('无需重新审批工单')

    // Row 3: Authorized + explicit remote skill disabled or component load failure
    const row3 = buildMachineReadinessHint({
      hold: dynHold,
      machineReadiness: 'empty_catalog',
      toolCount: 0,
      localSignal: 'remote_skill_disabled',
    })!
    expect(row3).toContain('关闭远端技能或工具组件加载失败')
    expect(row3).toContain('不要归因于未登录')

    // Row 4: Registered & catalog ready -> NO login hint!
    const row4 = buildMachineReadinessHint({
      hold: dynHold,
      machineReadiness: 'ready',
      toolCount: 3,
    })
    expect(row4).toBeUndefined()

    // Row 5: No active grant / revoked -> T machine selection flow, PyCCD login cannot substitute
    const row5 = buildMachineReadinessHint({
      hold: null,
      machineReadiness: 'grant_inactive',
      toolCount: 0,
    })!
    expect(row5).toContain('走工单选机流程')
    expect(row5).toContain('Mattermost 登录不同')
    expect(row5).toContain('不能替代工单授权')

    // Verify `machine_auth_approved` delivered prompt does NOT inject fabricated `权限=READ` for CM-005 dynamic grant
    const h = await createHarness(({ url, body, res }) => {
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const name = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        if (name === 'get_task') return sendJson(res, 200, mcpTextOk(body.id, { task_ref: args.task_ref, revision: args.revision, state: 'queued', trigger_reason: 'machine_auth_approved' }))
        if (name === 'claim_task') return sendJson(res, 200, mcpTextOk(body.id, { claimed: true, task_ref: args.task_ref, revision: args.revision, state: 'claimed' }))
        if (name === 'get_context') {
          return sendJson(res, 200, mcpTextOk(body.id, {
            work_order_id: 'WO-CM005-2',
            run_id: 'run_cm005_1',
            grant_snapshot: {
              paused: false,
              current_revision: 24,
              active: {
                application_id: 'app_24',
                grant_id: 'tg_24',
                grant_revision: 24,
                machine_key: 'sample-A',
                state: 'authorized',
                sync_state: 'synced',
              },
            },
            machine_readiness: 'ready',
            catalog: {
              revision: 'cat_24',
              unchanged: false,
              items: [{ release_id: 'rel_m', name: 'PyCCD', version: '2', source: 'machine', tools: ['page.list', 'ui.capture'] }],
            },
            messages: [],
          }))
        }
      }
      return sendJson(res, 200, { ok: true })
    })
    const disp = await h.dispatchBoundTWorker('WO-CM005-2')
    h.leases.updateControlStateByKey(disp.instanceKey, { activeTaskState: 'idle', activeTaskRef: undefined })
    h.workerMcp.enqueueTaskEvent(disp.instanceKey, {
      eventId: 'evt_cm005_appr',
      taskRef: 'task_cm005_cont',
      taskRevision: 2,
      triggerReason: 'machine_auth_approved',
      parentTaskRef: 'task_cm005_parent',
      sourceRequestId: 'app_24',
      actorId: 'worker:WO-CM005-2:W1',
      instanceId: 'ins_cm005_1',
      runId: 'run_cm005_1',
      workOrderId: 'WO-CM005-2',
    })
    await h.controller.processPendingInboxTasks(disp.instanceKey)
    const approvalPrompt = h.delivered.at(-1)?.text ?? ''
    expect(approvalPrompt).toContain('machine_key=sample-A')
    expect(approvalPrompt).toContain('parent_task_ref=task_cm005_parent')
    expect(approvalPrompt).not.toContain('权限=READ')
    expect(approvalPrompt).toContain('无需重新申请工单授权')

    // Verify prompts/worker.md and skills/dsh-ops-workorder/SKILL.md have zero legacy tier guidance and distinguish PyCCD vs Mattermost login
    const workerMd = readFileSync(resolve(process.cwd(), 'prompts/worker.md'), 'utf8')
    const skillMd = readFileSync(resolve(process.cwd(), 'skills/dsh-ops-workorder/SKILL.md'), 'utf8')
    for (const doc of [workerMd, skillMd]) {
      expect(doc).not.toContain('read_and_upload')
      expect(doc).not.toContain('默认 `read_only`')
      expect(doc).toContain('PyCCD')
      expect(doc).toContain('Mattermost')
      expect(doc).toContain('无需重')
    }
  })

  it('4. keeps default ops_hub_catalog (refresh=false) atomically synced across empty/restore/cached/A->B switch, invalidates prior target refs, fails closed to sync_pending, and keeps cache hits cheap', async () => {
    let stage: 'ready' | 'empty' | 'restored' | 'switch_b' | 'switch_c_fail_ctx' | 'switch_c_ok' = 'ready'
    let getContextCalls = 0
    let hubCatalogCalls = 0
    let opCounter = 0

    const stateByStage = () => {
      if (stage === 'ready') {
        return {
          catRev: 'cat_a_ready',
          readiness: 'ready',
          grantRev: 2,
          active: {
            application_id: 'app_a2',
            grant_id: 'tg_a2',
            grant_revision: 2,
            machine_key: 'sample-A',
            state: 'authorized',
            sync_state: 'synced',
          },
          machineItems: [{
            release_id: 'rel_mach_A',
            name: 'PyCCD A',
            version: '2.0',
            source: 'machine',
            machine_key: 'sample-A',
            machine_label: 'sample-A',
            app_id: 'pyccd',
            tools: ['page.list', 'ui.capture', 'result.upload'],
          }],
        }
      }
      if (stage === 'empty') {
        return {
          catRev: 'cat_a_empty',
          readiness: 'empty_catalog',
          grantRev: 2,
          active: {
            application_id: 'app_a2',
            grant_id: 'tg_a2',
            grant_revision: 2,
            machine_key: 'sample-A',
            state: 'authorized',
            sync_state: 'synced',
          },
          // Software instance remains registered while publishing 0 tools (matches T's real behavior!)
          machineItems: [{
            release_id: 'rel_mach_A',
            name: 'PyCCD A',
            version: '2.0',
            source: 'machine',
            machine_key: 'sample-A',
            machine_label: 'sample-A',
            app_id: 'pyccd',
            tools: [],
          }],
        }
      }
      if (stage === 'restored') {
        return {
          catRev: 'cat_a_restored',
          readiness: 'ready',
          grantRev: 2,
          active: {
            application_id: 'app_a2',
            grant_id: 'tg_a2',
            grant_revision: 2,
            machine_key: 'sample-A',
            state: 'authorized',
            sync_state: 'synced',
          },
          machineItems: [{
            release_id: 'rel_mach_A',
            name: 'PyCCD A',
            version: '2.0',
            source: 'machine',
            machine_key: 'sample-A',
            machine_label: 'sample-A',
            app_id: 'pyccd',
            tools: ['page.list', 'ui.capture', 'result.upload'],
          }],
        }
      }
      if (stage === 'switch_b') {
        return {
          catRev: 'cat_b_ready',
          readiness: 'ready',
          grantRev: 6,
          active: {
            application_id: 'app_b6',
            grant_id: 'tg_b6',
            grant_revision: 6,
            machine_key: 'sample-B',
            state: 'authorized',
            sync_state: 'synced',
          },
          machineItems: [{
            release_id: 'rel_mach_B',
            name: 'PyCCD B',
            version: '2.0',
            source: 'machine',
            machine_key: 'sample-B',
            machine_label: 'sample-B',
            app_id: 'pyccd',
            tools: ['app.status'],
          }],
        }
      }
      return {
        catRev: 'cat_c_ready',
        readiness: 'ready',
        grantRev: 9,
        active: {
          application_id: 'app_c9',
          grant_id: 'tg_c9',
          grant_revision: 9,
          machine_key: 'sample-C',
          state: 'authorized',
          sync_state: 'synced',
        },
        machineItems: [{
          release_id: 'rel_mach_C',
          name: 'PyCCD C',
          version: '2.0',
          source: 'machine',
          machine_key: 'sample-C',
          machine_label: 'sample-C',
          app_id: 'pyccd',
          tools: ['cam.health'],
        }],
      }
    }

    const h = await createHarness(({ url, body, res }) => {
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const name = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        const cur = stateByStage()
        const orderItem = {
          release_id: 'rel_border_1',
          name: '工单固定能力',
          version: '1.0',
          source: 'boundary_order',
          tools: ['ops_list_order_machines', 'ops_request_machine_access', 'ops_release_machine_access', 'ops_read_machine_material'],
        }
        if (name === 'get_context') {
          getContextCalls += 1
          if (stage === 'switch_c_fail_ctx') {
            return sendJson(res, 503, { error: 'service_unavailable', message: 'temporary T context sync outage' })
          }
          return sendJson(res, 200, mcpTextOk(body.id, {
            work_order_id: 'WO-CM005-SYNC',
            run_id: 'run_cm005_1',
            grant_snapshot: {
              paused: false,
              stopped: false,
              current_revision: cur.grantRev,
              active: cur.active,
              pending: null,
              revoking: null,
            },
            machine_readiness: cur.readiness,
            catalog: {
              revision: cur.catRev,
              unchanged: false,
              items: [orderItem, ...cur.machineItems],
            },
            messages: [],
          }))
        }
        if (name === 'hub_catalog') {
          hubCatalogCalls += 1
          if (args.revision && String(args.revision) === cur.catRev) {
            return sendJson(res, 200, mcpTextOk(body.id, {
              revision: cur.catRev,
              unchanged: true,
              items: [],
            }))
          }
          return sendJson(res, 200, mcpTextOk(body.id, {
            revision: cur.catRev,
            unchanged: false,
            items: [orderItem, ...cur.machineItems],
          }))
        }
        if (name === 'hub_describe') {
          const tname = String(args.tool ?? '')
          return sendJson(res, 200, mcpTextOk(body.id, {
            tool: tname,
            effect: 'read',
            operation_id: `op_d_${++opCounter}`,
            catalog_revision: cur.catRev,
            inputSchema: { type: 'object', properties: {} },
          }))
        }
      }
      return sendJson(res, 200, { ok: true })
    })

    const disp = await h.dispatchBoundTWorker('WO-CM005-SYNC')
    const sig = new AbortController().signal
    const tools = h.makeTools(disp.ticketId)

    // 1) Initial default read (`refresh=false`) -> sample-A ready, rev 2
    const cReady = (await tools.get('ops_hub_catalog')!.execute({ refresh: false }, sig)) as Record<string, unknown>
    expect(cReady.machine_readiness).toBe('ready')
    expect(cReady.machine_hint).toBeUndefined()
    expect((cReady.current_hold as Record<string, unknown>).machineKey).toBe('sample-A')
    expect((cReady.current_hold as Record<string, unknown>).grantRevision).toBe(2)

    // Cache hit when unchanged: 0 additional `get_context` calls!
    const ctxCallsAfterReady = getContextCalls
    const cReadyCached = (await tools.get('ops_hub_catalog')!.execute({ refresh: false }, sig)) as Record<string, unknown>
    expect(cReadyCached.machine_readiness).toBe('ready')
    expect(getContextCalls).toBe(ctxCallsAfterReady)

    // Describe a Machine A tool so `describedByInstance` holds an entry for A
    const descA = (await tools.get('ops_hub_describe')!.execute({ release_id: 'rel_mach_A', tool: 'page.list' }, sig)) as Record<string, unknown>
    expect(descA.ok).toBe(true)

    // 2) Provider clears A's tools while keeping the software instance -> default `refresh=false` reports `empty_catalog` + Row 2 hint!
    stage = 'empty'
    const cEmpty = (await tools.get('ops_hub_catalog')!.execute({ refresh: false }, sig)) as Record<string, unknown>
    expect(cEmpty.machine_readiness).toBe('empty_catalog')
    expect((cEmpty.items as Array<Record<string, unknown>>).filter(i => i.source === 'machine')).toHaveLength(0)
    expect(String(cEmpty.machine_hint)).toContain('无本机明确信号时不直接断定账号未登录')
    expect((cEmpty.current_hold as Record<string, unknown>).machineKey).toBe('sample-A')
    expect((cEmpty.current_hold as Record<string, unknown>).grantRevision).toBe(2)

    // 3) Provider restores A's 3 tools -> default `refresh=false` immediately flips back to `ready` and clears login hint; cached repeat keeps `ready` with 0 extra `get_context`!
    stage = 'restored'
    const cRestored = (await tools.get('ops_hub_catalog')!.execute({ refresh: false }, sig)) as Record<string, unknown>
    expect(cRestored.machine_readiness).toBe('ready')
    expect(cRestored.machine_hint).toBeUndefined()
    expect(((cRestored.items as Array<Record<string, unknown>>).find(i => i.source === 'machine')?.tools as string[]) ?? []).toEqual(['page.list', 'ui.capture', 'result.upload'])

    const ctxCallsAfterRestored = getContextCalls
    const cRestoredCached = (await tools.get('ops_hub_catalog')!.execute({ refresh: false }, sig)) as Record<string, unknown>
    expect(cRestoredCached.machine_readiness).toBe('ready')
    expect(cRestoredCached.machine_hint).toBeUndefined()
    expect(getContextCalls).toBe(ctxCallsAfterRestored)

    // 4) Engineer switches A -> B -> default `refresh=false` atomically switches current_hold to sample-B rev 6 + app.status, and cached repeat stays consistent!
    stage = 'switch_b'
    const cSwitchB = (await tools.get('ops_hub_catalog')!.execute({ refresh: false }, sig)) as Record<string, unknown>
    expect(cSwitchB.machine_readiness).toBe('ready')
    expect(cSwitchB.machine_hint).toBeUndefined()
    expect((cSwitchB.current_hold as Record<string, unknown>).machineKey).toBe('sample-B')
    expect((cSwitchB.current_hold as Record<string, unknown>).grantRevision).toBe(6)
    expect(((cSwitchB.items as Array<Record<string, unknown>>).find(i => i.source === 'machine')?.tools as string[]) ?? []).toEqual(['app.status'])

    const ctxCallsAfterSwitchB = getContextCalls
    const cSwitchBCached = (await tools.get('ops_hub_catalog')!.execute({ refresh: false }, sig)) as Record<string, unknown>
    expect((cSwitchBCached.current_hold as Record<string, unknown>).machineKey).toBe('sample-B')
    expect((cSwitchBCached.current_hold as Record<string, unknown>).grantRevision).toBe(6)
    expect(getContextCalls).toBe(ctxCallsAfterSwitchB)

    // Wave 3 (CM-060/CM-066): legacy `f2_machine_*` aliases are retired; machine catalog & execution go exclusively through `ops_hub_*`
    expect(tools.has('f2_machine_get_access')).toBe(false)
    expect(tools.has('f2_machine_list_software')).toBe(false)
    expect(tools.has('f2_machine_search_tools')).toBe(false)
    expect(tools.has('f2_machine_call_tool')).toBe(false)

    // Prior Machine A description & stale references are invalidated after switching to B!
    await expect(
      tools.get('ops_hub_describe')!.execute({ release_id: 'rel_mach_A', tool: 'page.list' }, sig),
    ).rejects.toThrow(/denied|不在当前实例已授权目录中/)
    await expect(
      tools.get('ops_hub_execute')!.execute({
        release_id: 'rel_mach_A',
        tool: 'page.list',
        arguments: {},
      }, sig),
    ).rejects.toThrow(/denied|不在当前实例已授权目录中/)

    // 5) Fail-closed `sync_pending`: if T `get_context` fails after a target switch to C, NEVER mix stale B hold with C tools!
    stage = 'switch_c_fail_ctx'
    const cPending = (await tools.get('ops_hub_catalog')!.execute({ refresh: false }, sig)) as Record<string, unknown>
    expect(cPending.machine_readiness).toBe('sync_pending')
    expect(cPending.current_hold).toBeUndefined()
    expect((cPending.items as Array<Record<string, unknown>>).filter(i => i.source === 'machine')).toHaveLength(0)
    expect(String(cPending.machine_hint)).toContain('正在同步核实中')

    // Recovers cleanly on the next default read once T `get_context` responds again
    stage = 'switch_c_ok'
    const cRecovered = (await tools.get('ops_hub_catalog')!.execute({ refresh: false }, sig)) as Record<string, unknown>
    expect(cRecovered.machine_readiness).toBe('ready')
    expect((cRecovered.current_hold as Record<string, unknown>).machineKey).toBe('sample-C')
    expect((cRecovered.current_hold as Record<string, unknown>).grantRevision).toBe(9)
    expect(((cRecovered.items as Array<Record<string, unknown>>).find(i => i.source === 'machine')?.tools as string[]) ?? []).toEqual(['cam.health'])
    expect(hubCatalogCalls).toBeGreaterThanOrEqual(7)
  })

  it('5. P2: reuses inherited_scope=read_only for same machine with 0 new T requests (without escalation) and hides legacy access_level/app_id in CM-005 schema while preserving legacy compatibility', async () => {
    const executedRequests: Array<Record<string, unknown>> = []
    const h = await createHarness(({ url, body, res }) => {
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const name = String(params.name ?? '')
        const args = (params.arguments ?? {}) as Record<string, unknown>
        const orderItem = {
          release_id: 'rel_border_1',
          name: '工单固定能力',
          version: '1.0',
          source: 'boundary_order',
          tools: ['ops_list_order_machines', 'ops_request_machine_access', 'ops_release_machine_access', 'ops_read_machine_material'],
        }
        const machItem = {
          release_id: 'rel_mach_inh',
          name: 'PyCCD A',
          version: '2.0',
          source: 'machine',
          machine_key: 'sample-A',
          machine_label: 'sample-A',
          app_id: 'pyccd',
          tools: ['page.list', 'ui.capture', 'result.upload'],
        }
        if (name === 'get_context') {
          return sendJson(res, 200, mcpTextOk(body.id, {
            work_order_id: 'WO-CM005-P2',
            run_id: 'run_cm005_1',
            grant_snapshot: {
              paused: false,
              stopped: false,
              current_revision: 12,
              active: {
                application_id: 'app_inh12',
                grant_id: 'tg_inh12',
                grant_revision: 12,
                machine_key: 'sample-A',
                state: 'authorized',
                sync_state: 'synced',
                inherited_scope: 'read_only',
              },
              pending: null,
              revoking: null,
            },
            machine_readiness: 'ready',
            catalog: { revision: 'cat_inh_12', unchanged: false, items: [orderItem, machItem] },
            messages: [],
          }))
        }
        if (name === 'hub_catalog') {
          return sendJson(res, 200, mcpTextOk(body.id, {
            revision: 'cat_inh_12',
            unchanged: false,
            items: [orderItem, machItem],
          }))
        }
        if (name === 'hub_describe') {
          return sendJson(res, 200, mcpTextOk(body.id, {
            tool: String(args.tool ?? ''),
            effect: 'read',
            operation_id: 'op_p2_1',
            catalog_revision: 'cat_inh_12',
            inputSchema: { type: 'object', properties: {} },
          }))
        }
        if (name === 'hub_execute') {
          if (String(args.tool ?? '') === 'ops_request_machine_access') {
            executedRequests.push((args.arguments ?? {}) as Record<string, unknown>)
          }
          return sendJson(res, 200, mcpTextOk(body.id, { status: 'queued', job_id: 'job_p2' }))
        }
      }
      return sendJson(res, 200, { ok: true })
    })

    const disp = await h.dispatchBoundTWorker('WO-CM005-P2')
    const sig = new AbortController().signal

    // Before CM-005 protocol is detected (fresh/legacy lease): legacy optional `access_level`/`app_id` remain available for backward compatibility
    const legacyTools = h.makeTools(disp.ticketId)
    const legacyReqTool = legacyTools.get('ops_request_machine_access')!
    expect(legacyReqTool.schema.safeParse({ machine: 'sample-A', reason: '旧协议只读申请', access_level: 'read_only', app_id: 'pyccd' }).success).toBe(true)

    // Sync catalog from CM-005 T -> lease now holds CM-005 grantSnapshot (`current_revision: 12`) + `inherited_scope: 'read_only'` + `ops_read_machine_material`
    await legacyTools.get('ops_hub_catalog')!.execute({ refresh: false }, sig)

    // After CM-005 protocol detection: native schema exposes ONLY `{ machine, reason }` (hides legacy `access_level`/`app_id`)!
    const cm005Tools = h.makeTools(disp.ticketId)
    const cm005ReqTool = cm005Tools.get('ops_request_machine_access')!
    expect(cm005ReqTool.schema.safeParse({ machine: 'sample-A', reason: '同机只读核查' }).success).toBe(true)
    expect(cm005ReqTool.schema.safeParse({ machine: 'sample-A', reason: '同机只读核查', access_level: 'read_and_upload' }).success).toBe(false)
    expect(cm005ReqTool.schema.safeParse({ machine: 'sample-A', reason: '同机只读核查', app_id: 'pyccd' }).success).toBe(false)
    expect(cm005ReqTool.description).not.toContain('access_level')
    expect(cm005ReqTool.description).not.toContain('app_id')

    // Same-machine `ops_request_machine_access` with `inherited_scope='read_only'` reuses existing decision with 0 new T requests and NO escalation!
    const reused = (await cm005ReqTool.execute({ machine: 'sample-A', reason: '核查已继承只读机台' }, sig)) as Record<string, unknown>
    expect(reused).toMatchObject({
      ok: true,
      status: 'succeeded',
      already_granted: true,
      reused_existing_decision: true,
      machine_key: 'sample-A',
      inherited_scope: 'read_only',
      permissions: ['READ'],
    })
    expect(executedRequests).toHaveLength(0)

    // Verify no escalation: `page.list` succeeds, while `ui.capture` and `result.upload` remain blocked!
    const readRes = (await cm005Tools.get('ops_hub_execute')!.execute({ release_id: 'rel_mach_inh', tool: 'page.list', arguments: {} }, sig)) as Record<string, unknown>
    expect(readRes.status).toBe('queued')
    await expect(
      cm005Tools.get('ops_hub_execute')!.execute({ release_id: 'rel_mach_inh', tool: 'ui.capture', arguments: {} }, sig),
    ).rejects.toThrow(/inherited_scope=read_only/)
    await expect(
      cm005Tools.get('ops_hub_execute')!.execute({ release_id: 'rel_mach_inh', tool: 'result.upload', arguments: {} }, sig),
    ).rejects.toThrow(/inherited_scope=read_only/)
  })

  it('6. returns sync_pending with 0 T requests when same-machine decision (dynamic or inherited_scope) hits grantSyncPending, keeps switch-machine working, and reuses once recovered', async () => {
    for (const inherited of [false, true]) {
      let contextUnavailable = false
      const executedRequests: Array<Record<string, unknown>> = []
      const h = await createHarness(({ url, body, res }) => {
        if (url.pathname.endsWith('/mcp')) {
          const params = (body.params ?? {}) as Record<string, unknown>
          const name = String(params.name ?? '')
          const args = (params.arguments ?? {}) as Record<string, unknown>
          const orderItem = {
            release_id: 'rel_border_1',
            name: '工单固定能力',
            version: '1.0',
            source: 'boundary_order',
            tools: ['ops_list_order_machines', 'ops_request_machine_access', 'ops_read_machine_material'],
          }
          const machItem = {
            release_id: 'rel_mach_A',
            name: 'PyCCD A',
            version: '2.0',
            source: 'machine',
            machine_key: 'sample-A',
            machine_label: 'sample-A',
            app_id: 'pyccd',
            tools: ['page.list'],
          }
          if (name === 'get_context') {
            if (contextUnavailable) {
              return sendJson(res, 503, { error: 'service_unavailable', message: 'temporary T outage' })
            }
            return sendJson(res, 200, mcpTextOk(body.id, {
              work_order_id: 'WO-CM005-SYNC-REQ',
              run_id: 'run_cm005_1',
              grant_snapshot: {
                paused: false,
                stopped: false,
                current_revision: 2,
                active: {
                  application_id: 'app_2',
                  grant_id: 'tg_2',
                  grant_revision: 2,
                  machine_key: 'sample-A',
                  state: 'authorized',
                  sync_state: 'synced',
                  ...(inherited ? { inherited_scope: 'read_only' } : {}),
                },
                pending: null,
                revoking: null,
              },
              machine_readiness: 'ready',
              catalog: { revision: 'cat_sync_1', unchanged: false, items: [orderItem, machItem] },
              messages: [],
            }))
          }
          if (name === 'hub_catalog') {
            return sendJson(res, 200, mcpTextOk(body.id, {
              revision: 'cat_sync_1',
              unchanged: false,
              items: [orderItem, machItem],
            }))
          }
          if (name === 'hub_describe') {
            return sendJson(res, 200, mcpTextOk(body.id, {
              tool: String(args.tool ?? ''),
              effect: 'write',
              operation_id: 'op_sync_req_1',
              catalog_revision: 'cat_sync_1',
              inputSchema: {
                type: 'object',
                properties: { machine_key: { type: 'string' }, reason: { type: 'string' } },
                additionalProperties: false,
              },
            }))
          }
          if (name === 'hub_execute') {
            if (String(args.tool ?? '') === 'ops_request_machine_access') {
              executedRequests.push((args.arguments ?? {}) as Record<string, unknown>)
            }
            return sendJson(res, 200, mcpTextOk(body.id, { status: 'pending_approval', application_id: 'app_switch_B' }))
          }
        }
        return sendJson(res, 200, { ok: true })
      })

      const disp = await h.dispatchBoundTWorker(`WO-CM005-SYNC-${inherited ? 'INH' : 'DYN'}`)
      const sig = new AbortController().signal
      const tools = h.makeTools(disp.ticketId)

      // Establish same-machine decision on sample-A
      const initCat = (await tools.get('ops_hub_catalog')!.execute({ refresh: true }, sig)) as Record<string, unknown>
      expect((initCat.current_hold as Record<string, unknown>).machineKey).toBe('sample-A')

      // While T context sync is temporarily unavailable: same-machine request returns sync_pending with 0 T calls & does NOT claim already_granted!
      contextUnavailable = true
      const pendingCat = (await tools.get('ops_hub_catalog')!.execute({ refresh: true }, sig)) as Record<string, unknown>
      expect(pendingCat.machine_readiness).toBe('sync_pending')

      const reqPending = (await tools.get('ops_request_machine_access')!.execute({
        machine: 'sample-A',
        reason: '待同步期间核查同一机台',
      }, sig)) as Record<string, unknown>
      expect(reqPending.status).toBe('sync_pending')
      expect(reqPending.machine_readiness).toBe('sync_pending')
      expect(reqPending.already_granted).toBeUndefined()
      expect(reqPending.reused_existing_decision).toBeUndefined()
      expect(executedRequests).toHaveLength(0)

      // Once T recovers: same-machine request reuses existing decision again with 0 T calls!
      contextUnavailable = false
      const reqRecovered = (await tools.get('ops_request_machine_access')!.execute({
        machine: 'sample-A',
        reason: '同步恢复后核查同一机台',
      }, sig)) as Record<string, unknown>
      expect(reqRecovered.already_granted).toBe(true)
      expect(reqRecovered.reused_existing_decision).toBe(true)
      expect(reqRecovered.machine_key).toBe('sample-A')
      if (inherited) expect(reqRecovered.inherited_scope).toBe('read_only')
      expect(executedRequests).toHaveLength(0)

      // Switching to a different machine (`sample-B`) still submits normally!
      contextUnavailable = true
      await tools.get('ops_hub_catalog')!.execute({ refresh: true }, sig)
      const reqOther = (await tools.get('ops_request_machine_access')!.execute({
        machine: 'sample-B',
        reason: '人员换机检查 B 机台',
      }, sig)) as Record<string, unknown>
      expect(reqOther.status).toBe('pending_approval')
      expect(executedRequests).toEqual([{ machine_key: 'sample-B', reason: '人员换机检查 B 机台' }])
    }
  })

  it('7. CM-080: projects supports_wss_forward (preserving boolean true/false and omitting when absent), transport, and target in ops_hub_catalog', async () => {
    const h = await createHarness(({ url, body, res }) => {
      if (url.pathname.endsWith('/mcp')) {
        const params = (body.params ?? {}) as Record<string, unknown>
        const name = String(params.name ?? '')
        const orderItem = {
          release_id: 'rel_border_cm080',
          name: '工单固定能力',
          version: '1.0',
          source: 'boundary_order',
          tools: ['ops_list_stickers'],
        }
        const wssMachineItem = {
          release_id: 'rel_mach_wss',
          name: 'PyCCD WSS',
          version: '2.73.0',
          source: 'machine',
          machine_key: 'sample-WSS',
          machine_label: 'sample-WSS',
          app_id: 'pyccd',
          software_instance_id: 'inst_wss_1',
          supports_wss_forward: true,
          transport: 'wss_direct',
          target: 'pyccd:inst_wss_1',
          tools: ['flow.view', 'ui.capture'],
        }
        const pollMachineItem = {
          release_id: 'rel_mach_poll',
          name: 'Legacy Poll Target',
          version: '1.5.2',
          source: 'machine',
          machine_key: 'sample-WSS',
          machine_label: 'sample-WSS',
          app_id: 'f2.browser',
          software_instance_id: 'default',
          supports_wss_forward: false,
          transport: 'f2_v2_http_poll',
          target: 'browser',
          tools: ['browser.open'],
        }
        if (name === 'get_context') {
          return sendJson(res, 200, mcpTextOk(body.id, {
            work_order_id: 'WO-CM080-001',
            run_id: 'run_cm005_1',
            grant_snapshot: {
              paused: false,
              stopped: false,
              current_revision: 21,
              active: {
                application_id: 'app_cm080',
                grant_id: 'tg_cm080',
                grant_revision: 21,
                machine_key: 'sample-WSS',
                state: 'authorized',
                sync_state: 'synced',
              },
              pending: null,
              revoking: null,
            },
            machine_readiness: 'ready',
            catalog: { revision: 'cat_cm080_1', unchanged: false, items: [orderItem, wssMachineItem, pollMachineItem] },
            messages: [],
          }))
        }
        if (name === 'hub_catalog') {
          return sendJson(res, 200, mcpTextOk(body.id, {
            revision: 'cat_cm080_1',
            unchanged: false,
            items: [orderItem, wssMachineItem, pollMachineItem],
          }))
        }
      }
      return sendJson(res, 200, { ok: true })
    })

    const disp = await h.dispatchBoundTWorker('WO-CM080-001')
    const tools = h.makeTools(disp.ticketId)
    const sig = new AbortController().signal
    const cat = (await tools.get('ops_hub_catalog')!.execute({ refresh: true }, sig)) as {
      ok: boolean
      items: Array<Record<string, unknown>>
    }
    expect(cat.ok).toBe(true)

    const wssItem = cat.items.find(i => i.release_id === 'rel_mach_wss')!
    expect(wssItem).toBeDefined()
    expect(wssItem.supports_wss_forward).toBe(true)
    expect(wssItem.transport).toBe('wss_direct')
    expect(wssItem.target).toBe('pyccd:inst_wss_1')

    const pollItem = cat.items.find(i => i.release_id === 'rel_mach_poll')!
    expect(pollItem).toBeDefined()
    expect(pollItem.supports_wss_forward).toBe(false)
    expect(pollItem.transport).toBe('f2_v2_http_poll')
    expect(pollItem.target).toBe('browser')

    const orderItemOut = cat.items.find(i => i.release_id === 'rel_border_cm080')!
    expect(orderItemOut).toBeDefined()
    expect('supports_wss_forward' in orderItemOut).toBe(false)
    expect('transport' in orderItemOut).toBe(false)
    expect('target' in orderItemOut).toBe(false)
  })
})
