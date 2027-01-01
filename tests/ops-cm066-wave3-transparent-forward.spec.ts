import { mkdtempSync, mkdirSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { Store } from '../src/app/store.ts'
import { F2_RENDER_IMAGES_KEY } from '../src/app/tools/f2-local.ts'
import { opsWorkerTools } from '../src/app/tools/ops-worker.ts'
import type { Ticket } from '../src/core/index.ts'
import {
  DEFAULT_MCP_EXECUTE_TIMEOUT_MS,
  DEFAULT_MCP_READ_TIMEOUT_MS,
  MAX_MCP_EXECUTE_TIMEOUT_MS,
  OpsApiClient,
  resolveMcpExecuteTimeoutMs,
} from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager, leaseKeyOf } from '../src/ops/leases.ts'
import { WorkerTransferManager } from '../src/ops/transfers.ts'
import { WorkerMcpSessionManager, normalizeOperationStatus } from '../src/ops/worker-mcp.ts'

const TINY_JPEG_BYTES = Buffer.from([
  0xff, 0xd8, 0xff, 0xe0, 0x00, 0x10, 0x4a, 0x46, 0x49, 0x46, 0x00, 0x01, 0x01, 0x00, 0x00, 0x01,
  0x00, 0x01, 0x00, 0x00, 0xff, 0xdb, 0x00, 0x43, 0x00, 0x08, 0x06, 0x06, 0x07, 0x06, 0x05, 0x08,
  0xff, 0xd9,
])
const TINY_JPEG_B64 = TINY_JPEG_BYTES.toString('base64')

describe('CM-066 Wave 1-3: cloud DSH transparent-forward flattening, inline vision & cleanup', () => {
  const dirs: string[] = []
  const stores: Store[] = []

  afterEach(() => {
    for (const s of stores.splice(0)) s.close()
    for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true })
  })

  function mkEnv() {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-cm066-wave3-'))
    const workDir = join(dir, 'wo')
    mkdirSync(workDir, { recursive: true })
    dirs.push(dir)
    const store = new Store(join(dir, 'state.sqlite'))
    stores.push(store)
    return { dir, workDir, store }
  }

  it('computes 60-90s tiered MCP execute timeouts cleanly with caller remaining_ms clamping', () => {
    expect(DEFAULT_MCP_READ_TIMEOUT_MS).toBe(60_000)
    expect(DEFAULT_MCP_EXECUTE_TIMEOUT_MS).toBe(75_000)
    expect(MAX_MCP_EXECUTE_TIMEOUT_MS).toBe(90_000)

    expect(resolveMcpExecuteTimeoutMs('cua.capture')).toBe(75_000)
    expect(resolveMcpExecuteTimeoutMs('browser.open')).toBe(90_000)
    expect(resolveMcpExecuteTimeoutMs('pyccd.inspect')).toBe(65_000)
    expect(resolveMcpExecuteTimeoutMs('pyccd.inspect', { remaining_ms: 82_000 })).toBe(87_000)
    expect(resolveMcpExecuteTimeoutMs('pyccd.inspect', { remaining_ms: 500_000 })).toBe(90_000)
    expect(resolveMcpExecuteTimeoutMs('cua.click', { timeout_sec: 10 })).toBe(75_000)
    expect(resolveMcpExecuteTimeoutMs('pyccd.inspect', undefined, 120_000)).toBe(120_000)
  })

  it('normalizes machine-forward/1 strict 4-state outcomes and accepts inline JPEG capture proof', () => {
    const okInline = normalizeOperationStatus(
      {
        outcome: 'succeeded',
        data: { mime_type: 'image/jpeg', image_base64: TINY_JPEG_B64, width: 1280, height: 720 },
      },
      { tool: 'cua.capture', source: 'machine' },
    )
    expect(okInline.status).toBe('succeeded')
    expect(okInline.stopPolling).toBe(true)

    const toolErr = normalizeOperationStatus(
      { outcome: 'tool_error', error: { code: 'desktop_locked_or_uac', message: '桌面已锁屏或处于 UAC 界面' } },
      { tool: 'cua.capture', source: 'machine' },
    )
    expect(toolErr.status).toBe('failed')
    expect(toolErr.stopPolling).toBe(true)

    const cancelled = normalizeOperationStatus(
      { outcome: 'cancelled', reason: 'operator_esc' },
      { tool: 'cua.action', source: 'machine' },
    )
    expect(cancelled.status).toBe('failed')
    expect(cancelled.terminalReason).toBe('cancelled')

    const unknown = normalizeOperationStatus(
      { outcome: 'unknown', reason: 'upstream_timeout' },
      { tool: 'browser.open', source: 'machine' },
    )
    expect(unknown.status).toBe('unknown')
    expect(unknown.stopPolling).toBe(false)

    const executing = normalizeOperationStatus(
      { outcome: 'executing', job_id: 'job_1' },
      { tool: 'browser.open', source: 'machine' },
    )
    expect(executing.status).toBe('running')
    expect(executing.stopPolling).toBe(false)
  })

  it('executes machine tools with 0 hub_describe / 0 extra get_context RTT, renders inline JPEG in 1 turn, retires f2_machine_*, and skips legacy M lease renewal', async () => {
    const { dir, workDir, store } = mkEnv()
    const rpcCalls: Array<{ name: string; args: Record<string, unknown> }> = []
    let catalogRev = 'cat_w3_1'
    let failStaleOnce = false

    const client = new OpsApiClient({
      baseUrl: 'https://ops.example.invalid/personal-assistant/center/v1',
      token: 'ctrl_tok_test',
      envScope: 'prod',
      analysisHost: 'test-host',
      fetchImpl: async (input, init) => {
        const url = String(input)
        const body = init?.body ? JSON.parse(String(init.body)) as Record<string, unknown> : {}
        if (url.endsWith('/mcp')) {
          const params = (body.params ?? {}) as Record<string, unknown>
          const name = String(params.name ?? '')
          const args = (params.arguments ?? {}) as Record<string, unknown>
          rpcCalls.push({ name, args })

          if (name === 'get_task') {
            return new Response(JSON.stringify({
              jsonrpc: '2.0', id: body.id ?? 1,
              result: { structuredContent: { task_ref: args.task_ref, revision: args.revision, state: 'queued', trigger_reason: 'direct_mention' } },
            }), { status: 200 })
          }
          if (name === 'claim_task') {
            return new Response(JSON.stringify({
              jsonrpc: '2.0', id: body.id ?? 1,
              result: { structuredContent: { claimed: true, task_ref: args.task_ref } },
            }), { status: 200 })
          }
          if (name === 'get_context') {
            return new Response(JSON.stringify({
              jsonrpc: '2.0', id: body.id ?? 1,
              result: {
                structuredContent: {
                  work_order_id: 'WO-CM066-1',
                  run_id: 'run_w3',
                  messages: [],
                  next_cursor: '1',
                  has_more: false,
                  machine_readiness: 'ready',
                  current_hold: {
                    hold_id: 'gr_w3',
                    grant_revision: 1,
                    machine_key: 'mach_w3',
                    permissions: ['READ', 'CAPTURE', 'UPLOAD'],
                    status: 'authorized',
                    sync_state: 'synced',
                    grant_mode: 'read_and_upload',
                  },
                  catalog: {
                    revision: catalogRev,
                    unchanged: false,
                    items: [
                      {
                        release_id: 'rel_cua_w3',
                        name: 'Advanced CUA',
                        version: '1.5.5',
                        source: 'machine',
                        app_id: 'cua',
                        permissions: ['READ', 'CAPTURE', 'UPLOAD'],
                        tools: ['cua.capture', 'cua.action'],
                      },
                    ],
                  },
                },
              },
            }), { status: 200 })
          }
          if (name === 'hub_catalog') {
            return new Response(JSON.stringify({
              jsonrpc: '2.0', id: body.id ?? 1,
              result: {
                structuredContent: {
                  revision: catalogRev,
                  items: [
                    {
                      release_id: 'rel_cua_w3',
                      name: 'Advanced CUA',
                      version: '1.5.5',
                      source: 'machine',
                      app_id: 'cua',
                      permissions: ['READ', 'CAPTURE', 'UPLOAD'],
                      tools: ['cua.capture', 'cua.action'],
                    },
                  ],
                },
              },
            }), { status: 200 })
          }
          if (name === 'hub_execute') {
            if (failStaleOnce) {
              failStaleOnce = false
              catalogRev = 'cat_w3_2'
              return new Response(JSON.stringify({
                jsonrpc: '2.0', id: body.id ?? 1,
                result: { isError: true, structuredContent: { ok: false, code: 'stale_catalog', message: 'catalog revision is stale' } },
              }), { status: 200 })
            }
            if (args.tool === 'cua.capture') {
              return new Response(JSON.stringify({
                jsonrpc: '2.0', id: body.id ?? 1,
                result: {
                  structuredContent: {
                    outcome: 'succeeded',
                    operation_id: args.operation_id,
                    data: {
                      mime_type: 'image/jpeg',
                      image_base64: TINY_JPEG_B64,
                      width: 1280,
                      height: 720,
                      coordinate_space: 'screen',
                    },
                  },
                },
              }), { status: 200 })
            }
            return new Response(JSON.stringify({
              jsonrpc: '2.0', id: body.id ?? 1,
              result: { structuredContent: { outcome: 'succeeded', operation_id: args.operation_id, data: { clicked: true } } },
            }), { status: 200 })
          }
        }
        return new Response(JSON.stringify({ ok: true }), { status: 200 })
      },
    })

    const leases = new WorkerLeaseManager(store, () => client)
    const transfers = new WorkerTransferManager()
    const workerMcp = new WorkerMcpSessionManager(store, leases, transfers)
    const archiver = new ContextArchiver({}, leases)
    const saved = leases.save({
      woId: 'WO-CM066-1',
      envScope: 'prod',
      ticketId: 't-w3',
      leaseId: 'lease_w3_1',
      workerSuffix: 'W1',
      workerActorId: 'worker:WO-CM066-1:W1',
      workerDisplayName: 'DSH #W1',
      workerRole: 'worker',
      divisionVersion: 1,
      instanceId: 'ins_w3_1',
      agentId: 'ag_w3_1',
      runId: 'run_w3',
      workerToken: 'agt_live_worker_token_w3',
      tAdopted: true,
      // Obsolete legacy `expiresAt` in the past MUST NOT trigger M lease renewal!
      expiresAt: '2020-01-01T00:00:00.000Z',
      status: 'active',
      updatedAt: new Date().toISOString(),
    })
    const instKey = leaseKeyOf(saved)

    // Legacy clock-based renewal is gone: T-adopted lease with expired legacy clock stays in-place with 0 HTTP calls
    const renewed = await leases.renewLeaseInPlace(instKey)
    expect(renewed.workerToken).toBe('agt_live_worker_token_w3')
    expect(rpcCalls).toHaveLength(0)

    await workerMcp.beginTask(instKey, { taskRef: 'WO_TASK_W3', taskRevision: 1 })
    const getCtxCountAfterBegin = rpcCalls.filter(c => c.name === 'get_context').length

    // Mock Agent with attachment store to verify 1-turn inline JPEG vision rendering
    const savedAttachments: Array<{ mediaType: string; bytes: number; name: string }> = []
    const fakeAgent = {
      ctx: {
        get: (service: string) => {
          if (service !== 'attachments') return undefined
          return {
            saveImage: async (req: { data: Buffer; mediaType: string; name: string }) => {
              savedAttachments.push({ mediaType: req.mediaType, bytes: req.data.length, name: req.name })
              return { type: 'image', id: `att_inline_${savedAttachments.length}`, mediaType: req.mediaType }
            },
          }
        },
      },
    } as unknown as Agent

    const ticket = {
      id: 't-w3',
      title: 'WO-CM066-1',
      decisionId: 'd-w3',
      mandate: { policyVersion: 'v1', actor: { source: 'ops', id: 'eng' }, strength: 'explicit', scope: 'WO-CM066-1', basis: { source: 'ops', via: 'addressed', addressed: 'direct', meta: { workOrderId: 'WO-CM066-1' } } },
      channels: [], assignments: [], inputs: [], undelivered: [], createdAt: '', updatedAt: '',
      origin: { triggerId: 'tr-1', triggerIds: ['tr-1'] },
      execution: { name: 'wo-w3', directory: workDir, assignment: '' },
    } as unknown as Ticket

    const tools = new Map(opsWorkerTools({
      leases,
      workerMcp,
      archiver,
      stateDir: dir,
      cleanupWorkspaceOnClose: () => true,
    }, ticket, fakeAgent).map(t => [t.name, t]))
    for (const retired of ['f2_machine_get_access', 'f2_machine_list_software', 'f2_machine_search_tools', 'f2_machine_describe_tool', 'f2_machine_call_tool', 'f2_machine_get_job']) {
      expect(tools.has(retired)).toBe(false)
    }

    const sig = new AbortController().signal
    const capRes = await tools.get('ops_hub_execute')!.execute({
      release_id: 'rel_cua_w3',
      tool: 'cua.capture',
      arguments: { format: 'jpeg' },
    }, sig) as Record<string, unknown>

    // 1-turn inline JPEG rendered onto vision attachment key & stripped from JSON text!
    expect(capRes.status).toBe('succeeded')
    expect(capRes.visual_blocks).toEqual([{ mimeType: 'image/jpeg', bytes: TINY_JPEG_BYTES.length, attached: true }])
    expect(savedAttachments).toEqual([{ mediaType: 'image/jpeg', bytes: TINY_JPEG_BYTES.length, name: 'cua.capture-1.jpg' }])
    expect(capRes[F2_RENDER_IMAGES_KEY]).toEqual([
      { type: 'image', id: 'att_inline_1', mediaType: 'image/jpeg' },
    ])
    expect(JSON.stringify(capRes)).not.toContain(TINY_JPEG_B64)

    // Execute a second tool: ZERO hub_describe & ZERO extra get_context calls across both executions!
    const actRes = await tools.get('ops_hub_execute')!.execute({
      release_id: 'rel_cua_w3',
      tool: 'cua.action',
      arguments: { action: 'click', x: 100, y: 200 },
    }, sig) as Record<string, unknown>
    expect(actRes.status).toBe('succeeded')
    expect(rpcCalls.filter(c => c.name === 'hub_describe')).toHaveLength(0)
    expect(rpcCalls.filter(c => c.name === 'get_context')).toHaveLength(getCtxCountAfterBegin)

    // 409 stale_catalog invalidates cached catalog so subsequent refresh picks up cat_w3_2
    failStaleOnce = true
    await expect(
      tools.get('ops_hub_execute')!.execute({ release_id: 'rel_cua_w3', tool: 'cua.action', arguments: {} }, sig),
    ).rejects.toThrow(/stale_catalog.*409/)
    expect(workerMcp.getCachedCatalog(instKey)).toBeUndefined()
    const refreshedCat = await workerMcp.refreshCatalog(instKey)
    expect(refreshedCat.revision).toBe('cat_w3_2')

    // Consolidated local upload proposal startup recovery in WorkerTransferManager
    leases.saveLocalUploadProposal(instKey, {
      proposalId: 'prop_w3_1',
      woId: 'WO-CM066-1',
      runId: 'run_w3',
      filePath: join(workDir, 'huge.bin'),
      filename: 'huge.bin',
      totalBytes: 5 * 1024 * 1024 * 1024,
      mtimeMs: Date.now(),
      sha256: 'a'.repeat(64),
      status: 'uploading',
      updatedAt: new Date().toISOString(),
    })
    const recovered = workerMcp.recoverLocalUploadProposalsOnStartup(instKey)
    expect(recovered).toHaveLength(1)
    expect(recovered[0]!.status).toBe('unknown')
    expect(recovered[0]!.reason).toBe('restarted_uploading_unknown')
  })
})
