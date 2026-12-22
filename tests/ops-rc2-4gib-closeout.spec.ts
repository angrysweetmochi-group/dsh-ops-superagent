/**
 * F2-M-1215-D-RC2 (ops-api 1.4.6-closeout-rc2) local isolated normal-business regression suite for Role D:
 * 1. Archive recall HTTP 202 is a wait signal (NEVER attachment bytes or disk write), followed by 200 ready
 *    delivery with SHA-256 integrity verification (`client.ts` + `ops_download_file`).
 * 2. Local >4 GiB file upload freezes source and streams SHA-256 BEFORE `initChunkUpload`, creates/persists
 *    `proposal_id` with 0 bytes transferred while pending, resumes with the SAME `proposal_id` after approval,
 *    stops cleanly on rejection/expiry/invalidation, and aborts on source modification.
 * 3. Unified MCP pending-approval alignment with M RC2 & T: distinguishes machine-auth `request_id` vs
 *    file-upload `proposal_id` (`stopPolling=false, inProgress=true`), preserves `operation_id`, `proposal_id`,
 *    and `hold_revision` across pending -> approved -> running -> succeeded and pending -> rejected/expired/
 *    revoked/switched, recovers across reconnect via original `operation_id`, and treats read-only `upload.status`
 *    under `READ` hold without triggering upload receipts or new approvals.
 */
import { createHash } from 'node:crypto'
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { Store } from '../src/app/store.ts'
import { opsWorkerTools } from '../src/app/tools/ops-worker.ts'
import { Engine, type Policy, type SourceScope } from '../src/core/index.ts'
import { ticketExecution } from '../src/executor/dsh.ts'
import {
  AGENT_LARGE_FILE_APPROVAL_THRESHOLD_BYTES,
  OpsApiClient,
  OpsApiError,
  type AgentMcpCatalogRelease,
} from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager } from '../src/ops/leases.ts'
import {
  WorkerMcpSessionManager,
  isMachineUploadTool,
  normalizeOperationStatus,
  requiresMachineUploadOrCapturePermission,
} from '../src/ops/worker-mcp.ts'
import { OpsWorkOrderController, type OpsSourceConfig } from '../src/sources/ops.ts'

const dirs: string[] = []
const stores: Store[] = []
const servers: Array<ReturnType<typeof createServer>> = []

afterEach(async () => {
  for (const s of stores.splice(0)) s.close()
  for (const srv of servers.splice(0)) await new Promise<void>(r => srv.close(() => r()))
  for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true })
})

function sendJson(res: ServerResponse, status: number, body: unknown) {
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8' })
  res.end(JSON.stringify(body))
}

function mcpTextOk(id: number | string, data: Record<string, unknown>, operationId?: string) {
  return {
    jsonrpc: '2.0',
    id,
    result: {
      content: [{ type: 'text', text: JSON.stringify({ ok: true, ...(operationId ? { operation_id: operationId } : {}), data }) }],
      isError: false,
    },
  }
}

function makeOrderRelease(): AgentMcpCatalogRelease {
  return {
    release_id: 'rel_order_rc2',
    name: '工单固定能力',
    version: '1.4.6',
    source: 'order',
    tools: [
      'ops_get_work_order',
      'ops_get_run_state',
      'ops_download_file',
      'ops_post_message',
      'ops_list_order_machines',
      'ops_request_machine_access',
      'ops_release_machine_access',
      'ops_report_progress',
    ],
  }
}

function makeMachineRelease(permissions: string[] = ['READ', 'CAPTURE', 'UPLOAD']): AgentMcpCatalogRelease {
  return {
    release_id: 'rel_machine_rc2',
    name: 'PyCCD RC2',
    version: '1.4.6',
    source: 'machine',
    machine_label: '模拟机台RC2',
    app_id: 'pyccd',
    permissions,
    tools: ['app.status', 'upload.status', 'upload.files', 'upload.flow', 'result.upload'],
  }
}

function makePreDispatchedLease(token = 'opsworker_demo_rc2_w1'): Record<string, unknown> {
  return {
    ok: true,
    work_order_id: 'WO-DEMO-RC2',
    env_scope: 'demo',
    worker_actor_id: 'worker:WO-DEMO-RC2:W1',
    worker_suffix: 'W1',
    worker_role: 'worker',
    agent_id: 'ag_rc2_w1',
    instance_id: 'ins_rc2_1',
    template_id: 'tpl_dsh_worker',
    template_revision: 3,
    binding_revision: 5,
    binding_status: 'bound',
    center_bind_status: 'bound',
    run_id: 'run_rc2_1',
    run_revision: 1,
    lease_id: 'lease_rc2_1',
    lease_revision: 1,
    division_version: 1,
    protocol_mode: 'v1.1',
    worker_token_once: token,
  }
}

async function createRc2Harness(
  routeHandler: (ctx: {
    req: IncomingMessage
    res: ServerResponse
    url: URL
    method: string
    body: Record<string, unknown>
    rawBuf: Buffer
    token: string
  }) => void | Promise<void>,
  opts: { largeFileThresholdBytes?: number } = {},
) {
  const dir = mkdtempSync(join(tmpdir(), 'dsh-rc2-closeout-'))
  dirs.push(dir)
  const store = new Store(join(dir, 'orchestrator.sqlite'))
  stores.push(store)

  const srv = createServer(async (req, res) => {
    const chunks: Buffer[] = []
    for await (const ch of req) chunks.push(ch as Buffer)
    const rawBuf = Buffer.concat(chunks)
    let body: Record<string, unknown> = {}
    const contentType = String(req.headers['content-type'] ?? '')
    if (contentType.includes('application/json') && rawBuf.length > 0) {
      try { body = JSON.parse(rawBuf.toString('utf8')) as Record<string, unknown> } catch { body = {} }
    }
    const url = new URL(req.url ?? '/', 'http://127.0.0.1')
    const token = String(req.headers['authorization'] ?? '').replace(/^Bearer\s+/i, '').trim() || String(req.headers['x-bot-token'] ?? '')
    await routeHandler({ req, res, url, method: req.method ?? 'GET', body, rawBuf, token })
  })
  servers.push(srv)
  await new Promise<void>(resolveReady => srv.listen(0, '127.0.0.1', resolveReady))
  const port = (srv.address() as { port: number }).port
  const baseUrl = `http://127.0.0.1:${port}/personal-assistant/center/v1`

  const masterClient = new OpsApiClient({
    baseUrl,
    token: 'opsbot_demo_master_rc2',
    envScope: 'demo',
    analysisHost: 'DSH-RC2-TEST',
    timeoutMs: 5_000,
  })
  const leases = new WorkerLeaseManager(store, () => masterClient)
  const workerMcp = new WorkerMcpSessionManager(store, leases)
  const archiver = new ContextArchiver(
    { agents: { get: () => undefined }, sessionController: { inspect: async () => ({ events: [] }) } } as never,
    leases,
  )

  const strictPolicy: Policy = {
    version: 'v1',
    paused: false,
    evalTimeoutMs: 60_000,
    gate: () => ({ admissible: false, reason: 'not_allowed' }),
    revalidate: () => false,
    admitsInferred: () => false,
  }
  const scope: SourceScope = { scope: () => ({ listened: true, observed: true }) }
  const started: string[] = []
  const delivered: string[] = []
  const engine = new Engine({
    repo: store,
    scope,
    policy: () => strictPolicy,
    assessor: { request: () => {}, release: () => {} },
    executor: {
      start: t => { started.push(t.id) },
      deliver: t => { delivered.push(t.id) },
      stop: () => {},
    },
    prepareTicket: (ticket, outcome) => ({ ...ticket, execution: ticketExecution(ticket, outcome, store.settings(), dir) }),
    outbox: { send: () => ({ id: 'm', status: 'queued', reused: false }), withdraw: () => {}, status: () => undefined },
  })
  const cfg: OpsSourceConfig = {
    baseUrl,
    botToken: 'opsbot_demo_master_rc2',
    envScope: 'demo',
    analysisHost: 'DSH-RC2-TEST',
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

  const makeTools = (ticketId: string) => {
    const ticket = store.tickets.get(ticketId)!
    const list = opsWorkerTools({
      leases,
      workerMcp,
      archiver,
      stateDir: dir,
      cleanupWorkspaceOnClose: () => false,
      ...(opts.largeFileThresholdBytes !== undefined ? { largeFileThresholdBytes: () => opts.largeFileThresholdBytes! } : {}),
    }, ticket)
    return new Map(list.map(t => [t.name, t]))
  }

  return { dir, store, baseUrl, masterClient, leases, workerMcp, controller, started, delivered, makeTools }
}

describe('F2-M-1215-D-RC2 — Item ① Archive Recall HTTP 202 vs 200 Body', () => {
  it('treats HTTP 202 archive_recall_pending as waiting (zero bytes returned/saved), then downloads once with SHA-256 verification on 200', async () => {
    const filePayload = Buffer.from('synthetic-archived-inspection-report-2026-12-15\n', 'utf8')
    const fileSha = createHash('sha256').update(filePayload).digest('hex')
    let downloadPhase: 'pending_202' | 'ready_200' | 'corrupted_200' = 'pending_202'
    let downloadHits = 0

    const h = await createRc2Harness(({ method, url, res }) => {
      if (method === 'POST' && url.pathname.endsWith('/transfers/download-ticket')) {
        if (downloadPhase === 'pending_202') {
          downloadHits++
          return sendJson(res, 202, {
            ok: false,
            ready: false,
            status: 'archive_recall_pending',
            code: 'archive_recall_pending',
            read_source: 'archive_recall',
            message: '历史材料已归档，正在后台调取准备（稍慢），就绪后请刷新下载',
            recall_id: 'recall_rc2_001',
            recall: { recall_id: 'recall_rc2_001', status: 'pending' },
          })
        }
        return sendJson(res, 200, {
          ok: true,
          transfer_id: 'tf_dl_arc_1',
          batch_id: 'batch_arc_1',
          rel_path: 'archived_note.txt',
          filename: 'archived_note.txt',
          size_bytes: filePayload.length,
          sha256: fileSha,
          download_url: `/personal-assistant/center/v1/transfers/dl/tk_dl_${'1'.repeat(32)}`,
        })
      }
      if (url.pathname.includes('/transfers/dl/tk_dl_') || url.pathname.includes('/files/batch_arc_1/download')) {
        downloadHits++
        if (downloadPhase === 'pending_202') {
          return sendJson(res, 202, {
            ok: false,
            code: 'archive_recall_pending',
            read_source: 'archive_recall',
            message: '历史材料已归档，正在后台调取准备（稍慢），就绪后请刷新下载',
            recall_id: 'recall_rc2_001',
            recall: { recall_id: 'recall_rc2_001', status: 'pending' },
          })
        }
        if (downloadPhase === 'corrupted_200') {
          res.writeHead(200, {
            'Content-Type': 'text/plain; charset=utf-8',
            'Content-Disposition': 'attachment; filename="archived_note.txt"',
            'X-File-SHA256': fileSha,
          })
          res.end(Buffer.from('corrupted-bytes', 'utf8'))
          return
        }
        res.writeHead(200, {
          'Content-Type': 'text/plain; charset=utf-8',
          'Content-Disposition': 'attachment; filename="archived_note.txt"',
          'X-Ops-File-Source': 'archive_recall_cache',
          'X-Ops-Read-Source': 'archive_recall',
          'X-File-SHA256': fileSha,
        })
        res.end(filePayload)
        return
      }
      return sendJson(res, 200, { ok: true })
    })

    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-RC2', 'RC2 归档 202 回归', 'W1', {
      workerSuffix: 'W1',
      instanceId: 'ins_rc2_1',
      preDispatchedLease: makePreDispatchedLease(),
    })
    const scopedClient = h.leases.clientForInstance(d1.instanceKey)
    const tools = h.makeTools(d1.ticketId)
    const dlTool = tools.get('ops_download_file')!
    const signal = new AbortController().signal

    // 1) Direct client.downloadWorkOrderFile on HTTP 202 MUST throw OpsApiError(202, 'archive_recall_pending') — NEVER return JSON as bytes!
    let clientErr: unknown
    try {
      await scopedClient.downloadWorkOrderFile('WO-DEMO-RC2', 'batch_arc_1', 'archived_note.txt', signal)
    } catch (err) {
      clientErr = err
    }
    expect(clientErr).toBeInstanceOf(OpsApiError)
    const apiErr = clientErr as OpsApiError
    expect(apiErr.status).toBe(202)
    expect(apiErr.code).toBe('archive_recall_pending')
    expect((apiErr.detail as Record<string, unknown>).ready).toBe(false)
    expect((apiErr.detail as Record<string, unknown>).recall_id).toBe('recall_rc2_001')

    // 2) `ops_download_file` tool on HTTP 202 returns structured wait state & writes ZERO files to disk!
    const waitRes = await dlTool.execute({ batch_id: 'batch_arc_1', rel_path: 'archived_note.txt' }, signal) as Record<string, unknown>
    expect(waitRes.ok).toBe(false)
    expect(waitRes.ready).toBe(false)
    expect(waitRes.status).toBe('archive_recall_pending')
    expect(waitRes.http_status).toBe(202)
    expect(waitRes.saved_path).toBeNull()
    expect(waitRes.bytes).toBe(0)
    expect(waitRes.recall_id).toBe('recall_rc2_001')
    const attachDir = join(h.store.tickets.get(d1.ticketId)!.execution?.directory || h.dir, 'attachments')
    expect(existsSync(join(attachDir, 'archived_note.txt'))).toBe(false)

    // 3) Integrity mismatch on 200 MUST reject without saving corrupted bytes!
    downloadPhase = 'corrupted_200'
    await expect(
      dlTool.execute({ batch_id: 'batch_arc_1', rel_path: 'archived_note.txt' }, signal),
    ).rejects.toThrow(/download_integrity_mismatch/)
    expect(existsSync(join(attachDir, 'archived_note.txt'))).toBe(false)

    // 4) Source ready (HTTP 200) -> downloads once, verifies SHA-256, and writes exact bytes to disk!
    downloadPhase = 'ready_200'
    const hitsBefore200 = downloadHits
    const readyRes = await dlTool.execute({ batch_id: 'batch_arc_1', rel_path: 'archived_note.txt' }, signal) as Record<string, unknown>
    expect(downloadHits).toBe(hitsBefore200 + 1)
    expect(readyRes.ok).toBe(true)
    expect(readyRes.ready).toBe(true)
    expect(readyRes.bytes).toBe(filePayload.length)
    expect(readyRes.sha256).toBe(fileSha)
    expect(readyRes.sha256_verified).toBe(true)
    const savedPath = String(readyRes.saved_path)
    expect(existsSync(savedPath)).toBe(true)
    expect(readFileSync(savedPath).equals(filePayload)).toBe(true)
  })
})

describe('F2-M-1215-D-RC2 — Item ② Oversized (>4 GiB) Local File Pre-Hash, Proposal Persistence & Resume', () => {
  it('freezes & streams SHA-256 before initChunkUpload, persists proposal_id with 0 bytes transferred, resumes with same proposal_id after approval, and stops on reject/expire/source_changed', async () => {
    expect(AGENT_LARGE_FILE_APPROVAL_THRESHOLD_BYTES).toBe(4 * 1024 * 1024 * 1024)

    const TEST_THRESHOLD = 256
    let propSeq = 0
    const proposals = new Map<string, { status: 'pending_approval' | 'approved' | 'rejected' | 'expired' | 'consumed'; sha256: string; size: number; filename: string }>()
    const initRequests: Array<Record<string, unknown>> = []
    const partBuffers = new Map<string, Buffer[]>()
    let partHits = 0
    let completeHits = 0

    const uploadMetaByToken = new Map<string, { uploadId: string; expectedSha: string }>()
    const h = await createRc2Harness(({ url, method, body, rawBuf, res }) => {
      if (method === 'POST' && (url.pathname.endsWith('/uploads/init') || url.pathname.endsWith('/transfers/upload-ticket'))) {
        initRequests.push(body)
        const size = Number(body.total_bytes ?? 0)
        const sha = String(body.expected_sha256 ?? '').trim().toLowerCase()
        const pid = String(body.proposal_id ?? '').trim()
        const filename = String(body.filename ?? '')

        if (size > TEST_THRESHOLD) {
          if (!pid) {
            if (!/^[0-9a-f]{64}$/.test(sha)) {
              return sendJson(res, 409, {
                detail: { code: 'material_not_prepared', status: 'not_prepared', proposal_id: null, message: '缺少 expected_sha256' },
              })
            }
            const newPid = `up_local_${++propSeq}`
            proposals.set(newPid, { status: 'pending_approval', sha256: sha, size, filename })
            return sendJson(res, 403, {
              detail: {
                code: 'large_file_approval_required',
                status: 'pending_approval',
                proposal_id: newPid,
                upload_id: null,
                threshold_bytes: TEST_THRESHOLD,
                message: '已生成工程师只读审批清单，批准前零字节传输且不开启上传会话',
              },
            })
          }
          const prop = proposals.get(pid)
          if (!prop) return sendJson(res, 404, { detail: { code: 'proposal_not_found', message: 'not found' } })
          if (prop.status === 'pending_approval') {
            return sendJson(res, 403, {
              detail: { code: 'large_file_approval_required', status: 'pending_approval', proposal_id: pid, upload_id: null, message: '仍待工程师审批' },
            })
          }
          if (prop.status === 'rejected') {
            return sendJson(res, 403, { detail: { code: 'proposal_rejected', proposal_id: pid, message: '工程师已跳过该大文件上传' } })
          }
          if (prop.status === 'expired') {
            return sendJson(res, 409, { detail: { code: 'proposal_expired', proposal_id: pid, message: '原审批已过期' } })
          }
          if (prop.status === 'consumed') {
            return sendJson(res, 409, { detail: { code: 'proposal_already_consumed', proposal_id: pid, message: '审批已被消费' } })
          }
          if (prop.sha256 !== sha || prop.size !== size) {
            return sendJson(res, 409, { detail: { code: 'proposal_invalidated', proposal_id: pid, message: '原件摘要不匹配' } })
          }
          prop.status = 'consumed'
        }
        const uploadId = `v3u_${pid || 'small'}`
        const tk = `tk_up_${(pid || 'small').replace(/[^a-z0-9]/gi, '').padEnd(32, '0')}`
        partBuffers.set(uploadId, [])
        uploadMetaByToken.set(tk, { uploadId, expectedSha: sha })
        return sendJson(res, 200, {
          ok: true,
          transfer_id: `tf_${uploadId}`,
          upload_id: uploadId,
          status: 'open',
          upload_url: `/personal-assistant/center/v1/transfers/up/${tk}`,
          chunk_bytes: 256 * 1024,
        })
      }
      if (method === 'PUT' && url.pathname.includes('/transfers/up/')) {
        partHits++
        completeHits++
        const tk = url.pathname.split('/').pop()!
        const meta = uploadMetaByToken.get(tk)!
        const actualSha = createHash('sha256').update(rawBuf).digest('hex')
        if (meta.expectedSha) expect(actualSha).toBe(meta.expectedSha)
        return sendJson(res, 200, {
          ok: true,
          status: 'completed',
          transfer_id: `tf_${meta.uploadId}`,
          upload_id: meta.uploadId,
          batch_id: `batch_${meta.uploadId}`,
          sha256: actualSha,
          total_bytes: rawBuf.length,
          received_bytes: rawBuf.length,
        })
      }
      if (method === 'PUT' && url.pathname.includes('/uploads/') && url.pathname.endsWith('/part')) {
        partHits++
        const segs = url.pathname.split('/')
        const uploadId = segs[segs.length - 2]!
        partBuffers.get(uploadId)?.push(Buffer.from(rawBuf))
        return sendJson(res, 200, { ok: true, received_bytes: rawBuf.length })
      }
      if (method === 'POST' && url.pathname.includes('/uploads/') && url.pathname.endsWith('/complete')) {
        completeHits++
        const segs = url.pathname.split('/')
        const uploadId = segs[segs.length - 2]!
        const full = Buffer.concat(partBuffers.get(uploadId) ?? [])
        const actualSha = createHash('sha256').update(full).digest('hex')
        expect(actualSha).toBe(body.expected_sha256)
        return sendJson(res, 200, { ok: true, batch_id: `batch_${uploadId}`, upload_id: uploadId, sha256: actualSha })
      }
      return sendJson(res, 200, { ok: true })
    }, { largeFileThresholdBytes: TEST_THRESHOLD })

    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-RC2', 'RC2 超线本地上传回归', 'W1', {
      workerSuffix: 'W1',
      instanceId: 'ins_rc2_1',
      preDispatchedLease: makePreDispatchedLease(),
    })
    const tools = h.makeTools(d1.ticketId)
    const uploadTool = tools.get('ops_upload_artifact')!
    const signal = new AbortController().signal

    // ---- Case A: Trigger -> Pending -> Approve -> Resume with SAME proposal_id -> Succeeds once ----
    const bigFileA = join(h.dir, 'oversized_sample_a.raw')
    const bigBytesA = Buffer.alloc(1024, 0x41)
    writeFileSync(bigFileA, bigBytesA)
    const shaA = createHash('sha256').update(bigBytesA).digest('hex')

    const trigA = await uploadTool.execute(uploadTool.schema.parse({ file_path: bigFileA, note: '超线原件A' }), signal) as Record<string, unknown>
    expect(trigA.ok).toBe(false)
    expect(trigA.status).toBe('pending_approval')
    expect(trigA.proposal_id).toBe('up_local_1')
    expect(trigA.expected_sha256).toBe(shaA)
    expect(trigA.bytes_transferred).toBe(0)
    expect(trigA.stop_polling).toBe(false)
    expect(trigA.in_progress).toBe(true)
    expect(partHits).toBe(0)
    // `initChunkUpload` received full 64-hex `expected_sha256` on first call!
    expect(initRequests[0]!.expected_sha256).toBe(shaA)
    expect(initRequests[0]!.proposal_id).toBeUndefined()
    // Persisted in SQLite KV!
    const persistedA = h.leases.getLocalUploadProposal(d1.instanceKey, 'up_local_1')!
    expect(persistedA.status).toBe('pending_approval')
    expect(persistedA.sha256).toBe(shaA)

    // Retry while still pending (without passing proposal_id) -> reuses SAME proposal_id, ZERO new cards, ZERO parts!
    const retryPendingA = await uploadTool.execute(uploadTool.schema.parse({ file_path: bigFileA }), signal) as Record<string, unknown>
    expect(retryPendingA.status).toBe('pending_approval')
    expect(retryPendingA.proposal_id).toBe('up_local_1')
    expect(proposals.size).toBe(1)
    expect(partHits).toBe(0)
    expect(initRequests[1]!.proposal_id).toBe('up_local_1')

    // Engineer approves -> resume carries SAME proposal_id -> uploads once & marks succeeded!
    proposals.get('up_local_1')!.status = 'approved'
    const resumedA = await uploadTool.execute(uploadTool.schema.parse({ file_path: bigFileA, proposal_id: 'up_local_1' }), signal) as Record<string, unknown>
    expect(resumedA.ok).toBe(true)
    expect(resumedA.proposal_id).toBe('up_local_1')
    expect(resumedA.sha256).toBe(shaA)
    expect(resumedA.upload_channel).toBe('transfer_ticket')
    expect(partHits).toBe(1)
    expect(completeHits).toBe(1)
    expect(h.leases.getLocalUploadProposal(d1.instanceKey, 'up_local_1')!.status).toBe('succeeded')

    // Re-calling with same succeeded proposal_id hits persisted terminal (0 new network hits!)
    const initCountAfterOk = initRequests.length
    const replayOkA = await uploadTool.execute(uploadTool.schema.parse({ file_path: bigFileA, proposal_id: 'up_local_1' }), signal) as Record<string, unknown>
    expect(replayOkA.from_persisted_terminal).toBe(true)
    expect(initRequests.length).toBe(initCountAfterOk)

    // ---- Case B: Rejected (skipped) -> stops cleanly with 0 bytes transferred ----
    const bigFileB = join(h.dir, 'oversized_reject.raw')
    writeFileSync(bigFileB, Buffer.alloc(600, 0x42))
    const trigB = await uploadTool.execute(uploadTool.schema.parse({ file_path: bigFileB }), signal) as Record<string, unknown>
    expect(trigB.proposal_id).toBe('up_local_2')
    proposals.get('up_local_2')!.status = 'rejected'
    const rejRes = await uploadTool.execute(uploadTool.schema.parse({ file_path: bigFileB, proposal_id: 'up_local_2' }), signal) as Record<string, unknown>
    expect(rejRes.ok).toBe(false)
    expect(rejRes.status).toBe('failed')
    expect(rejRes.reason).toBe('proposal_rejected')
    expect(rejRes.stop_polling).toBe(true)
    expect(rejRes.in_progress).toBe(false)
    expect(rejRes.bytes_transferred).toBe(0)
    expect(partHits).toBe(1) // unchanged!
    expect(h.leases.getLocalUploadProposal(d1.instanceKey, 'up_local_2')!.status).toBe('rejected')

    // ---- Case C: Expired -> stops cleanly with 0 bytes transferred ----
    const bigFileC = join(h.dir, 'oversized_expire.raw')
    writeFileSync(bigFileC, Buffer.alloc(600, 0x43))
    const trigC = await uploadTool.execute(uploadTool.schema.parse({ file_path: bigFileC }), signal) as Record<string, unknown>
    expect(trigC.proposal_id).toBe('up_local_3')
    proposals.get('up_local_3')!.status = 'expired'
    const expRes = await uploadTool.execute(uploadTool.schema.parse({ file_path: bigFileC, proposal_id: 'up_local_3' }), signal) as Record<string, unknown>
    expect(expRes.ok).toBe(false)
    expect(expRes.status).toBe('failed')
    expect(expRes.reason).toBe('proposal_expired')
    expect(expRes.stop_polling).toBe(true)
    expect(expRes.in_progress).toBe(false)
    expect(expRes.bytes_transferred).toBe(0)
    expect(partHits).toBe(1)
    expect(h.leases.getLocalUploadProposal(d1.instanceKey, 'up_local_3')!.status).toBe('expired')

    // ---- Case D: Source modified after approval -> local freeze check aborts BEFORE init/upload & invalidates proposal ----
    const bigFileD = join(h.dir, 'oversized_mutated.raw')
    writeFileSync(bigFileD, Buffer.alloc(600, 0x44))
    const trigD = await uploadTool.execute(uploadTool.schema.parse({ file_path: bigFileD }), signal) as Record<string, unknown>
    expect(trigD.proposal_id).toBe('up_local_4')
    proposals.get('up_local_4')!.status = 'approved'
    writeFileSync(bigFileD, Buffer.alloc(600, 0x45)) // mutate content!
    await expect(
      uploadTool.execute(uploadTool.schema.parse({ file_path: bigFileD, proposal_id: 'up_local_4' }), signal),
    ).rejects.toThrow(/source_changed|摘要已变化/)
    expect(partHits).toBe(1)
    expect(h.leases.getLocalUploadProposal(d1.instanceKey, 'up_local_4')!.status).toBe('invalidated')
  })
})

describe('F2-M-1215-D-RC2 — Item ③ Pending-Approval Alignment (proposal_id vs request_id, Reconnect & Read-Only upload.status)', () => {
  it('separates machine-auth request_id from file-upload proposal_id, keeps upload.status read-only, resumes approved upload via original operation_id across reconnect, and ends cleanly on reject/expire/revoke/switch', async () => {
    // 1) Pure classification & normalization checks against RC2 real synthetic responses
    expect(isMachineUploadTool('upload.status')).toBe(false)
    expect(requiresMachineUploadOrCapturePermission('upload.status')).toBe(false)
    expect(isMachineUploadTool('upload.files')).toBe(true)
    expect(isMachineUploadTool('upload.flow')).toBe(true)
    expect(isMachineUploadTool('result.upload')).toBe(true)

    const normFilePending = normalizeOperationStatus({
      operation_id: 'op_a07_upload',
      status: 'pending_approval',
      stop_polling: false,
      in_progress: true,
      job_id: null,
      receipt_id: null,
      result_ref: null,
      proposal_id: 'up_rc2_100',
      f2_proposal_id: 'f2p_rc2_100',
      reason: 'large_file_approval_required',
      hold_revision: 1,
    }, { tool: 'upload.files', source: 'machine' })
    expect(normFilePending.status).toBe('pending_approval')
    expect(normFilePending.approvalKind).toBe('upload_proposal')
    expect(normFilePending.stopPolling).toBe(false)
    expect(normFilePending.inProgress).toBe(true)
    expect(normFilePending.proposalId).toBe('up_rc2_100')
    expect(normFilePending.f2ProposalId).toBe('f2p_rc2_100')
    expect(normFilePending.holdRevision).toBe(1)

    const normMachineAuthPending = normalizeOperationStatus({
      operation_id: 'op_req_1',
      status: 'pending_approval',
      request_id: 'req_auth_1',
      hold_revision: 0,
    }, { tool: 'ops_request_machine_access', source: 'order' })
    expect(normMachineAuthPending.status).toBe('pending_approval')
    expect(normMachineAuthPending.approvalKind).toBe('machine_auth')
    expect(normMachineAuthPending.stopPolling).toBe(true)
    expect(normMachineAuthPending.inProgress).toBe(false)
    expect(normMachineAuthPending.requestId).toBe('req_auth_1')

    const normReadonlyStatus = normalizeOperationStatus({
      status: 'succeeded',
      result: { transfer_id: 'tr_1', state: 'uploading', progress: 42 },
    }, { tool: 'upload.status', source: 'machine' })
    expect(normReadonlyStatus.status).toBe('succeeded')
    expect(normReadonlyStatus.stopPolling).toBe(true)
    expect(normReadonlyStatus.inProgress).toBe(false)

    // 2) End-to-end unified MCP flow (READ-only upload.status + pending -> approved -> running -> succeeded + reject/expire/revoke/switch + reconnect)
    let opSeq = 0
    let currentHoldPerms = ['READ']
    const opServerStates = new Map<string, Record<string, unknown>>()
    const executeHits: Array<{ tool: string; opId: string }> = []
    const lookupHits: string[] = []

    const h = await createRc2Harness(({ url, body, res }) => {
      if (url.pathname.endsWith('/mcp')) {
        const params = body.params as { name: string; arguments: Record<string, unknown> }
        const toolName = params.name
        const args = params.arguments ?? {}

        if (toolName === 'get_task') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            task_ref: String(args.task_ref),
            revision: 1,
            state: 'queued',
            trigger_reason: 'direct_mention',
            trigger_message_id: 'msg_rc2_3',
          }))
        }
        if (toolName === 'claim_task') {
          return sendJson(res, 200, mcpTextOk(body.id as number, { task_ref: String(args.task_ref), revision: 1, state: 'claimed' }))
        }
        if (toolName === 'get_context') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            task_ref: String(args.task_ref),
            revision: 1,
            anchor_message: { msg_id: 'msg_rc2_3', seq: 40, sender_name: '工程师', sender_type: 'human', text: '@W1 执行大文件上传与状态核对' },
            messages: [{ msg_id: 'msg_rc2_3', seq: 40, sender_name: '工程师', sender_type: 'human', text: '@W1 执行大文件上传与状态核对' }],
            cursor: '40',
            has_more: false,
            current_hold: {
              hold_id: 'hold_rc2_A',
              hold_revision: 1,
              machine_key: 'demo_A',
              machine_label: '模拟机台RC2',
              app_id: 'pyccd',
              permissions: currentHoldPerms,
              status: 'active',
              activation_state: 'active',
            },
            catalog: { revision: 'cat_rc2_1', items: [makeOrderRelease(), makeMachineRelease(currentHoldPerms)] },
          }))
        }
        if (toolName === 'hub_catalog') {
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            revision: 'cat_rc2_1',
            items: [makeOrderRelease(), makeMachineRelease(currentHoldPerms)],
          }))
        }
        if (toolName === 'hub_describe') {
          const target = String(args.tool)
          return sendJson(res, 200, mcpTextOk(body.id as number, {
            name: target,
            description: `Tool ${target}`,
            inputSchema: { type: 'object', additionalProperties: true },
            catalog_revision: 'cat_rc2_1',
            effect: target === 'upload.status' ? 'read' : 'job',
            operation_id: `op_rc2_${++opSeq}`,
          }))
        }
        if (toolName === 'hub_execute') {
          const target = String(args.tool)
          const opId = String(args.operation_id)
          const toolArgs = (args.arguments ?? {}) as Record<string, unknown>
          executeHits.push({ tool: target, opId })

          if (target === 'upload.status') {
            return sendJson(res, 200, mcpTextOk(body.id as number, {
              status: 'succeeded',
              operation_id: opId,
              result: { transfer_id: String(toolArgs.transfer_id ?? 'tr_0'), state: 'uploading', progress: 60 },
            }, opId))
          }

          const pid = `up_m_${opId}`
          const pendingPayload: Record<string, unknown> = {
            operation_id: opId,
            status: 'pending_approval',
            stop_polling: false,
            in_progress: true,
            job_id: null,
            receipt_id: null,
            result_ref: null,
            proposal_id: pid,
            f2_proposal_id: `f2_${pid}`,
            reason: 'large_file_approval_required',
            hold_revision: 1,
          }
          opServerStates.set(opId, pendingPayload)
          return sendJson(res, 200, mcpTextOk(body.id as number, pendingPayload, opId))
        }
        if (toolName === 'lookup_operation') {
          const opId = String(args.operation_id)
          lookupHits.push(opId)
          const st = opServerStates.get(opId) ?? { operation_id: opId, status: 'unknown' }
          return sendJson(res, 200, mcpTextOk(body.id as number, st))
        }
      }
      return sendJson(res, 200, { ok: true })
    })

    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-RC2', 'RC2 待审批状态对齐', 'W1', {
      workerSuffix: 'W1',
      instanceId: 'ins_rc2_1',
      preDispatchedLease: makePreDispatchedLease(),
    })
    await h.controller.handleControlEvent({
      seqId: 1, event: 'agent.mentioned', eventId: 'evt_rc2_3', hubInstanceId: 'hub-demo', envScope: 'demo',
      workOrderId: 'WO-DEMO-RC2', actorId: 'worker:WO-DEMO-RC2:W1', instanceId: 'ins_rc2_1',
      runId: 'run_rc2_1', runRevision: 1, commandId: '', action: 'mentioned',
      taskRef: 'WO_TASK_RC2_3', taskRevision: 1, triggerReason: 'direct_mention', data: { text: '@W1' },
    })

    const tools = h.makeTools(d1.ticketId)
    const hubExec = tools.get('ops_hub_execute')!
    const lookupTool = tools.get('ops_lookup_operation')!
    const signal = new AbortController().signal

    // 2a) Under READ-only hold, `upload.status` succeeds directly and triggers NO new approval!
    const stRes = await hubExec.execute({
      release_id: 'rel_machine_rc2',
      tool: 'upload.status',
      arguments: { transfer_id: 'tr_readonly_1' },
    }, signal) as Record<string, unknown>
    expect(stRes.status).toBe('succeeded')
    expect(stRes.stop_polling).toBe(true)
    expect(stRes.in_progress).toBe(false)
    expect(stRes.proposal_id).toBeUndefined()

    // Upgrade hold to READ+UPLOAD
    currentHoldPerms = ['READ', 'CAPTURE', 'UPLOAD']
    h.leases.updateMachineHoldByKey(d1.instanceKey, {
      holdId: 'hold_rc2_A',
      holdRevision: 1,
      machineKey: 'demo_A',
      machine: 'demo_A',
      machineLabel: '模拟机台RC2',
      appId: 'pyccd',
      permissions: currentHoldPerms,
      status: 'active',
      activationState: 'active',
    }, 1)
    h.workerMcp.invalidateInstance(d1.instanceKey)

    // 2b) Oversized `upload.files` returns `pending_approval` with `proposal_id`, `stop_polling=false`, `in_progress=true`
    const wait1 = await hubExec.execute({
      release_id: 'rel_machine_rc2',
      tool: 'upload.files',
      arguments: { file_id: 'f_5gib_approve' },
    }, signal) as Record<string, unknown>
    const opApprove = String(wait1.operation_id)
    const pidApprove = String(wait1.proposal_id)
    expect(wait1.status).toBe('pending_approval')
    expect(wait1.approval_kind).toBe('upload_proposal')
    expect(wait1.stop_polling).toBe(false)
    expect(wait1.in_progress).toBe(true)
    expect(pidApprove).toBe(`up_m_${opApprove}`)
    expect(wait1.hold_revision).toBe(1)
    // Does NOT pollute machine-auth `pendingApprovalRequestId` on lease!
    expect(h.leases.getByInstanceKey(d1.instanceKey)!.pendingApprovalRequestId).toBeUndefined()

    // Duplicate call while `pending_approval` returns SAME `operation_id` & SAME `proposal_id` (0 extra hub_execute calls!)
    const execHitsBeforeDup = executeHits.length
    const dupRes = await hubExec.execute({
      release_id: 'rel_machine_rc2',
      tool: 'upload.files',
      arguments: { file_id: 'f_5gib_approve' },
    }, signal) as Record<string, unknown>
    expect(executeHits.length).toBe(execHitsBeforeDup)
    expect(dupRes.duplicate_suppressed).toBe(true)
    expect(dupRes.operation_id).toBe(opApprove)
    expect(dupRes.proposal_id).toBe(pidApprove)

    // Startup/reconnect recovery MUST include upload `pending_approval` in pending queue!
    const recoveredBeforeDecision = h.workerMcp.recoverOperationsOnStartup(d1.instanceKey)
    expect(recoveredBeforeDecision.some(r => r.operationId === opApprove && r.proposalId === pidApprove)).toBe(true)

    // Lookup while still pending queries live (NOT short-circuited!) & preserves proposal_id
    const lookPending = await lookupTool.execute({ operation_id: opApprove }, signal) as Record<string, unknown>
    expect(lookPending.status).toBe('pending_approval')
    expect(lookPending.stop_polling).toBe(false)
    expect(lookPending.in_progress).toBe(true)
    expect(lookPending.proposal_id).toBe(pidApprove)
    expect(lookupHits).toEqual([opApprove])

    // Engineer approves -> M auto-dispatches job (`running`) -> reconnect reconciliation observes `running` preserving SAME proposal_id!
    opServerStates.set(opApprove, {
      operation_id: opApprove,
      status: 'running',
      stop_polling: false,
      in_progress: true,
      job_id: 'job_auto_rc2_1',
      proposal_id: pidApprove,
      hold_revision: 1,
    })
    const reconRunning = await h.workerMcp.reconcilePendingOperations(d1.instanceKey, signal)
    expect(reconRunning.checked).toBe(1)
    expect(reconRunning.pending).toBe(1)
    expect(h.workerMcp.getOperationRecord(d1.instanceKey, opApprove)?.status).toBe('running')
    expect(h.workerMcp.getOperationRecord(d1.instanceKey, opApprove)?.proposalId).toBe(pidApprove)

    // Job attaches receipt -> lookup converges to `succeeded` with independent `receipt_id`, `attached_items`, and SAME `proposal_id`!
    opServerStates.set(opApprove, {
      operation_id: opApprove,
      status: 'succeeded',
      stop_polling: true,
      in_progress: false,
      job_id: 'job_auto_rc2_1',
      batch_id: 'batch_auto_rc2_1',
      receipt_id: 'rcpt_auto_rc2_1',
      result_ref: 'wo://WO-DEMO-RC2/batch_auto_rc2_1',
      proposal_id: pidApprove,
      hold_revision: 1,
      receipt: { state: 'attached', receipt_id: 'rcpt_auto_rc2_1', batch_id: 'batch_auto_rc2_1' },
      attached_items: [{ attachment_id: 'att_rc2_1', batch_id: 'batch_auto_rc2_1', filename: 'defect_5g.raw' }],
    })
    const lookDone = await lookupTool.execute({ operation_id: opApprove }, signal) as Record<string, unknown>
    expect(lookDone.status).toBe('succeeded')
    expect(lookDone.stop_polling).toBe(true)
    expect(lookDone.in_progress).toBe(false)
    expect(lookDone.uploaded).toBe(true)
    expect(lookDone.proposal_id).toBe(pidApprove)
    expect(lookDone.receipt_id).toBe('rcpt_auto_rc2_1')

    // 2c) Rejection / Expiry / Revoke / Switch all transition `pending_approval` -> `failed` (`stop_polling=true`, preserving `proposal_id` & `reason`)!
    const terminalCases: Array<{ fileId: string; reason: string; expectedTerminalReason: 'failed' | 'expired' }> = [
      { fileId: 'f_5gib_reject', reason: 'engineer_rejected_large_file', expectedTerminalReason: 'failed' },
      { fileId: 'f_5gib_expire', reason: 'proposal_expired', expectedTerminalReason: 'expired' },
      { fileId: 'f_5gib_revoke', reason: 'machine_access_revoked', expectedTerminalReason: 'failed' },
      { fileId: 'f_5gib_switch', reason: 'machine_switched', expectedTerminalReason: 'failed' },
    ]
    for (const tc of terminalCases) {
      const waitRes = await hubExec.execute({
        release_id: 'rel_machine_rc2',
        tool: 'upload.files',
        arguments: { file_id: tc.fileId },
      }, signal) as Record<string, unknown>
      const opId = String(waitRes.operation_id)
      const pid = String(waitRes.proposal_id)
      expect(waitRes.status).toBe('pending_approval')
      expect(waitRes.stop_polling).toBe(false)

      opServerStates.set(opId, {
        operation_id: opId,
        status: 'failed',
        stop_polling: true,
        in_progress: false,
        proposal_id: pid,
        hold_revision: 1,
        reason: tc.reason,
        error: { code: tc.reason, message: `terminated:${tc.reason}` },
      })
      const ended = await lookupTool.execute({ operation_id: opId }, signal) as Record<string, unknown>
      expect(ended.status).toBe('failed')
      expect(ended.stop_polling).toBe(true)
      expect(ended.in_progress).toBe(false)
      expect(ended.reason).toBe(tc.reason)
      expect(ended.terminal_reason).toBe(tc.expectedTerminalReason)
      expect(ended.proposal_id).toBe(pid)

      // Subsequent lookup hits persisted terminal cache (0 extra remote polls!)
      const hitsBeforeCache = lookupHits.length
      const cached = await lookupTool.execute({ operation_id: opId }, signal) as Record<string, unknown>
      expect(cached.from_persisted_terminal).toBe(true)
      expect(cached.status).toBe('failed')
      expect(cached.proposal_id).toBe(pid)
      expect(lookupHits.length).toBe(hitsBeforeCache)
    }

    // Reconcile after all terminal cases: 0 pending operations left!
    const reconFinal = await h.workerMcp.reconcilePendingOperations(d1.instanceKey, signal)
    expect(reconFinal.checked).toBe(0)
    expect(reconFinal.pending).toBe(0)
  })
})

describe('F2-M-1215-D-LOCAL-RESUME-P1 — Host-Side Auto-Resume, Skip, Expiry, Concurrency & Restart Recovery', () => {
  it('auto-resumes approved local >4 GiB proposal via reconnect/sync without calling ops_upload_artifact again, converges rejected/expired with 0 parts & 0 extra 4xx, deduplicates concurrent syncs, recovers interrupted uploading via attached batch, and preserves missing-from-50 / source_changed guards', async () => {
    const TEST_THRESHOLD = 256
    let propSeq = 0
    const proposals = new Map<string, {
      proposal_id: string
      work_order_id: string
      run_id: string
      source_kind: string
      actor_id: string
      status: 'pending_approval' | 'approved' | 'rejected' | 'expired' | 'invalidated' | 'consumed'
      decision_note: string
      consumed_upload_id: string
      consumed_batch_id: string
      total_bytes: number
      items: Array<{ display_name: string; size: number; sha256: string }>
    }>()
    const attachedBatches: Array<Record<string, unknown>> = []
    const httpStatuses: Array<{ method: string; path: string; status: number }> = []
    const initPayloads: Array<Record<string, unknown>> = []
    const partBuffers = new Map<string, Buffer[]>()
    const partHitsByUpload = new Map<string, number>()
    let hiddenProposalIds = new Set<string>()
    let slowUploadDelayMs = 0

    const recordSend = (res: ServerResponse, method: string, path: string, status: number, payload: unknown) => {
      httpStatuses.push({ method, path, status })
      return sendJson(res, status, payload)
    }

    const h = await createRc2Harness(async ({ url, method, body, rawBuf, res }) => {
      if (method === 'GET' && url.pathname.endsWith('/control-state')) {
        return recordSend(res, method, url.pathname, 200, {
          ok: true,
          env_scope: 'demo',
          hub_instance_id: 'hub-demo',
          runs: [{ run_id: 'run_rc2_1', work_order_id: 'WO-DEMO-RC2', status: 'running', division_version: 1, run_revision: 1 }],
          pending_commands: [],
          pending_worker_tasks: [],
        })
      }
      if (method === 'GET' && url.pathname.endsWith('/work-orders/WO-DEMO-RC2')) {
        return recordSend(res, method, url.pathname, 200, {
          ok: true,
          work_order: { work_order_id: 'WO-DEMO-RC2', status: 'in_progress', stage: 'in_progress' },
          messages: [],
          file_batches: attachedBatches,
        })
      }
      if (method === 'GET' && url.pathname.endsWith('/work-orders/WO-DEMO-RC2/upload-proposals')) {
        const list = [...proposals.values()].filter(p => !hiddenProposalIds.has(p.proposal_id))
        return recordSend(res, method, url.pathname, 200, { ok: true, data: { proposals: list }, proposals: list })
      }
      if (method === 'POST' && (url.pathname.endsWith('/uploads/init') || url.pathname.endsWith('/transfers/upload-ticket'))) {
        initPayloads.push(body)
        const size = Number(body.total_bytes ?? 0)
        const sha = String(body.expected_sha256 ?? '').trim().toLowerCase()
        const pid = String(body.proposal_id ?? '').trim()
        const filename = String(body.filename ?? '')
        if (!pid) {
          const newPid = `up_auto_${++propSeq}`
          proposals.set(newPid, {
            proposal_id: newPid,
            work_order_id: 'WO-DEMO-RC2',
            run_id: 'run_rc2_1',
            source_kind: 'agent_local',
            actor_id: 'worker:WO-DEMO-RC2:W1',
            status: 'pending_approval',
            decision_note: '',
            consumed_upload_id: '',
            consumed_batch_id: '',
            total_bytes: size,
            items: [{ display_name: filename, size, sha256: sha }],
          })
          return recordSend(res, method, url.pathname, 403, {
            detail: {
              code: 'large_file_approval_required',
              status: 'pending_approval',
              proposal_id: newPid,
              upload_id: null,
              threshold_bytes: TEST_THRESHOLD,
              message: '已提交只读审批清单',
            },
          })
        }
        const prop = proposals.get(pid)
        if (!prop) return recordSend(res, method, url.pathname, 404, { detail: { code: 'proposal_not_found', message: 'missing' } })
        if (prop.status !== 'approved') {
          return recordSend(res, method, url.pathname, 409, { detail: { code: `proposal_${prop.status}`, proposal_id: pid, message: prop.status } })
        }
        const uploadId = `v3u_${pid}`
        prop.status = 'consumed'
        prop.consumed_upload_id = uploadId
        partBuffers.set(uploadId, [])
        return recordSend(res, method, url.pathname, 200, {
          ok: true,
          transfer_id: `tf_${uploadId}`,
          upload_id: uploadId,
          status: 'open',
          upload_url: `/personal-assistant/center/v1/transfers/up/tk_up_${uploadId}`,
          chunk_bytes: 256 * 1024,
        })
      }
      if (method === 'PUT' && url.pathname.includes('/transfers/up/tk_up_')) {
        if (slowUploadDelayMs > 0) await new Promise(r => setTimeout(r, slowUploadDelayMs))
        const uploadId = url.pathname.split('/tk_up_')[1]!
        partHitsByUpload.set(uploadId, (partHitsByUpload.get(uploadId) ?? 0) + 1)
        const actualSha = createHash('sha256').update(rawBuf).digest('hex')
        const batchId = `fb_${uploadId}`
        const lastInit = initPayloads[initPayloads.length - 1] ?? {}
        attachedBatches.push({
          batch_id: batchId,
          total_bytes: rawBuf.length,
          sha256: actualSha,
          source_run_id: 'run_rc2_1',
          note: lastInit.note ?? '',
          compare_label: lastInit.compare_label ?? '',
        })
        return recordSend(res, method, url.pathname, 200, {
          ok: true,
          status: 'completed',
          transfer_id: `tf_${uploadId}`,
          upload_id: uploadId,
          batch_id: batchId,
          batch: { batch_id: batchId, sha256: actualSha, size_bytes: rawBuf.length },
          artifact: { batch_id: batchId, sha256: actualSha, size_bytes: rawBuf.length },
          sha256: actualSha,
          total_bytes: rawBuf.length,
          received_bytes: rawBuf.length,
        })
      }
      if (method === 'PUT' && url.pathname.includes('/uploads/') && url.pathname.endsWith('/part')) {
        if (slowUploadDelayMs > 0) await new Promise(r => setTimeout(r, slowUploadDelayMs))
        const segs = url.pathname.split('/')
        const uploadId = segs[segs.length - 2]!
        partBuffers.get(uploadId)?.push(Buffer.from(rawBuf))
        partHitsByUpload.set(uploadId, (partHitsByUpload.get(uploadId) ?? 0) + 1)
        return recordSend(res, method, url.pathname, 200, { ok: true, received_bytes: rawBuf.length })
      }
      if (method === 'POST' && url.pathname.includes('/uploads/') && url.pathname.endsWith('/complete')) {
        const segs = url.pathname.split('/')
        const uploadId = segs[segs.length - 2]!
        const full = Buffer.concat(partBuffers.get(uploadId) ?? [])
        const actualSha = createHash('sha256').update(full).digest('hex')
        expect(actualSha).toBe(body.expected_sha256)
        const batchId = `fb_${uploadId}`
        attachedBatches.push({
          batch_id: batchId,
          total_bytes: full.length,
          sha256: actualSha,
          source_run_id: 'run_rc2_1',
          note: body.note ?? '',
          compare_label: body.compare_label ?? '',
        })
        // Match real M `api_v3_chunk_upload_complete` 201 envelope (`batch.batch_id` + `artifact.batch_id`)!
        return recordSend(res, method, url.pathname, 201, {
          ok: true,
          upload_id: uploadId,
          batch: { batch_id: batchId, sha256: actualSha, size_bytes: full.length },
          artifact: { batch_id: batchId, sha256: actualSha, size_bytes: full.length },
          message: { msg_id: `msg_${batchId}` },
        })
      }
      if (url.pathname.endsWith('/mcp')) {
        return recordSend(res, method, url.pathname, 200, mcpTextOk(body.id as number, { status: 'ok' }))
      }
      return recordSend(res, method, url.pathname, 200, { ok: true })
    }, { largeFileThresholdBytes: TEST_THRESHOLD })

    const d1 = await h.controller.ensureDispatchedWorkOrder('WO-DEMO-RC2', 'RC2 本地自动续传 P1', 'W1', {
      workerSuffix: 'W1',
      instanceId: 'ins_rc2_1',
      preDispatchedLease: makePreDispatchedLease(),
    })
    const ik = d1.instanceKey
    const tools = h.makeTools(d1.ticketId)
    const uploadTool = tools.get('ops_upload_artifact')!
    const signal = new AbortController().signal

    // ==================== 1) `auto`: Approved -> host auto-uploads with 0 second tool call & 0 model wake ====================
    const fileAuto = join(h.dir, 'auto_approved.dat')
    const bytesAuto = Buffer.alloc(1024, 0x51)
    writeFileSync(fileAuto, bytesAuto)
    const shaAuto = createHash('sha256').update(bytesAuto).digest('hex')

    const pAuto = await uploadTool.execute(uploadTool.schema.parse({
      file_path: fileAuto,
      artifact_role: 'package',
      compare_label: '自动续传样本',
      note: '批准后后台自动续传',
      post_to_chat: true,
    }), signal) as Record<string, unknown>
    expect(pAuto.status).toBe('pending_approval')
    expect(pAuto.proposal_id).toBe('up_auto_1')
    expect(pAuto.bytes_transferred).toBe(0)
    expect(partHitsByUpload.size).toBe(0)

    // Engineer approves on M (NO second ops_upload_artifact call!)
    proposals.get('up_auto_1')!.status = 'approved'
    h.workerMcp.recoverOperationsOnStartup(ik)
    await h.controller.reconcileAfterReconnect(signal)
    await h.controller.syncOnce(signal)
    await h.controller.syncOnce(signal)
    await h.workerMcp.reconcilePendingOperations(ik, signal)

    const savedAuto = h.leases.getLocalUploadProposal(ik, 'up_auto_1')!
    expect(savedAuto.status).toBe('succeeded')
    expect(savedAuto.batchId).toBe('fb_v3u_up_auto_1')
    expect(proposals.get('up_auto_1')!.status).toBe('consumed')
    expect(partHitsByUpload.get('v3u_up_auto_1')).toBe(1)
    expect(attachedBatches).toHaveLength(1)
    expect(attachedBatches[0]!.sha256).toBe(shaAuto)
    // Original upload metadata preserved!
    expect(initPayloads[1]!.proposal_id).toBe('up_auto_1')
    expect(initPayloads[1]!.artifact_role).toBe('package')
    expect(initPayloads[1]!.compare_label).toBe('自动续传样本')
    expect(initPayloads[1]!.note).toBe('批准后后台自动续传')
    // Zero model wakes & ONLY the initial 403 error across the entire lifecycle!
    expect(h.started).toHaveLength(0)
    expect(h.delivered).toHaveLength(0)
    expect(httpStatuses.filter(e => e.status >= 400).map(e => e.status)).toEqual([403])

    // ==================== 2) `auto-skip`: Rejected -> converges to `rejected` with 0 parts & 0 extra 4xx ====================
    httpStatuses.length = 0
    const fileSkip = join(h.dir, 'auto_skip.dat')
    writeFileSync(fileSkip, Buffer.alloc(600, 0x52))
    const pSkip = await uploadTool.execute(uploadTool.schema.parse({ file_path: fileSkip }), signal) as Record<string, unknown>
    expect(pSkip.proposal_id).toBe('up_auto_2')

    proposals.get('up_auto_2')!.status = 'rejected'
    proposals.get('up_auto_2')!.decision_note = '不需要上传此原件'
    await h.controller.reconcileAfterReconnect(signal)
    await h.controller.syncOnce(signal)
    await h.workerMcp.reconcilePendingOperations(ik, signal)

    expect(h.leases.getLocalUploadProposal(ik, 'up_auto_2')!.status).toBe('rejected')
    expect(partHitsByUpload.get('v3u_up_auto_2')).toBeUndefined()
    expect(httpStatuses.filter(e => e.status >= 400).map(e => e.status)).toEqual([403])
    expect(h.started).toHaveLength(0)

    // ==================== 3) `auto-expire`: Expired -> converges to `expired` with 0 parts & 0 extra 4xx ====================
    httpStatuses.length = 0
    const fileExp = join(h.dir, 'auto_expire.dat')
    writeFileSync(fileExp, Buffer.alloc(600, 0x53))
    const pExp = await uploadTool.execute(uploadTool.schema.parse({ file_path: fileExp }), signal) as Record<string, unknown>
    expect(pExp.proposal_id).toBe('up_auto_3')

    proposals.get('up_auto_3')!.status = 'expired'
    proposals.get('up_auto_3')!.decision_note = 'proposal_expired'
    await h.controller.reconcileAfterReconnect(signal)
    await h.controller.syncOnce(signal)
    await h.workerMcp.reconcilePendingOperations(ik, signal)

    expect(h.leases.getLocalUploadProposal(ik, 'up_auto_3')!.status).toBe('expired')
    expect(partHitsByUpload.get('v3u_up_auto_3')).toBeUndefined()
    expect(httpStatuses.filter(e => e.status >= 400).map(e => e.status)).toEqual([403])

    // ==================== 4) Concurrent reconnect + syncOnce + reconcile -> strictly 1 upload & 1 batch ====================
    const fileConc = join(h.dir, 'auto_concurrent.dat')
    writeFileSync(fileConc, Buffer.alloc(700, 0x54))
    const pConc = await uploadTool.execute(uploadTool.schema.parse({ file_path: fileConc }), signal) as Record<string, unknown>
    expect(pConc.proposal_id).toBe('up_auto_4')
    proposals.get('up_auto_4')!.status = 'approved'
    slowUploadDelayMs = 40
    await Promise.all([
      h.controller.reconcileAfterReconnect(signal),
      h.controller.syncOnce(signal),
      h.workerMcp.reconcilePendingOperations(ik, signal),
    ])
    slowUploadDelayMs = 0
    expect(h.leases.getLocalUploadProposal(ik, 'up_auto_4')!.status).toBe('succeeded')
    expect(partHitsByUpload.get('v3u_up_auto_4')).toBe(1)
    expect(attachedBatches.filter(b => b.batch_id === 'fb_v3u_up_auto_4')).toHaveLength(1)

    // ==================== 5) Interrupted `uploading` after restart -> converts to `unknown` & reconciles via attached batch (0 duplicate upload) ====================
    const fileCrash = join(h.dir, 'auto_crash_recover.dat')
    const bytesCrash = Buffer.alloc(800, 0x55)
    writeFileSync(fileCrash, bytesCrash)
    const shaCrash = createHash('sha256').update(bytesCrash).digest('hex')
    h.leases.saveLocalUploadProposal(ik, {
      proposalId: 'up_crash_1',
      woId: 'WO-DEMO-RC2',
      runId: 'run_rc2_1',
      filePath: fileCrash,
      filename: 'auto_crash_recover.dat',
      totalBytes: bytesCrash.length,
      sha256: shaCrash,
      mtimeMs: 1,
      status: 'uploading',
      uploadId: 'v3u_up_crash_1',
      updatedAt: new Date().toISOString(),
    })
    proposals.set('up_crash_1', {
      proposal_id: 'up_crash_1',
      work_order_id: 'WO-DEMO-RC2',
      run_id: 'run_rc2_1',
      source_kind: 'agent_local',
      actor_id: 'worker:WO-DEMO-RC2:W1',
      status: 'consumed',
      decision_note: '',
      consumed_upload_id: 'v3u_up_crash_1',
      consumed_batch_id: '',
      total_bytes: bytesCrash.length,
      items: [{ display_name: 'auto_crash_recover.dat', size: bytesCrash.length, sha256: shaCrash }],
    })
    attachedBatches.push({
      batch_id: 'fb_crash_already_attached',
      total_bytes: bytesCrash.length,
      sha256: shaCrash,
      source_run_id: 'run_rc2_1',
    })
    h.workerMcp.recoverOperationsOnStartup(ik)
    expect(h.leases.getLocalUploadProposal(ik, 'up_crash_1')!.status).toBe('unknown')
    await h.controller.reconcileAfterReconnect(signal)
    expect(h.leases.getLocalUploadProposal(ik, 'up_crash_1')!.status).toBe('succeeded')
    expect(h.leases.getLocalUploadProposal(ik, 'up_crash_1')!.batchId).toBe('fb_crash_already_attached')
    expect(partHitsByUpload.get('v3u_up_crash_1')).toBeUndefined()

    // ==================== 6) Missing from recent-50 list -> stays `pending_approval` (never guesses approved/rejected) ====================
    const fileOld50 = join(h.dir, 'auto_missing_from_50.dat')
    writeFileSync(fileOld50, Buffer.alloc(650, 0x56))
    const pOld50 = await uploadTool.execute(uploadTool.schema.parse({ file_path: fileOld50 }), signal) as Record<string, unknown>
    expect(pOld50.proposal_id).toBe('up_auto_5')
    hiddenProposalIds = new Set(['up_auto_5'])
    await h.controller.reconcileAfterReconnect(signal)
    expect(h.leases.getLocalUploadProposal(ik, 'up_auto_5')!.status).toBe('pending_approval')
    expect(partHitsByUpload.get('v3u_up_auto_5')).toBeUndefined()
    hiddenProposalIds = new Set()
    proposals.get('up_auto_5')!.status = 'rejected'
    await h.controller.syncOnce(signal)
    expect(h.leases.getLocalUploadProposal(ik, 'up_auto_5')!.status).toBe('rejected')

    // ==================== 7) Source mutated after approval -> invalidates without transmitting any part ====================
    const fileMut = join(h.dir, 'auto_mutated.dat')
    writeFileSync(fileMut, Buffer.alloc(650, 0x57))
    const pMut = await uploadTool.execute(uploadTool.schema.parse({ file_path: fileMut }), signal) as Record<string, unknown>
    expect(pMut.proposal_id).toBe('up_auto_6')
    proposals.get('up_auto_6')!.status = 'approved'
    writeFileSync(fileMut, Buffer.alloc(650, 0x58))
    await h.controller.reconcileAfterReconnect(signal)
    expect(h.leases.getLocalUploadProposal(ik, 'up_auto_6')!.status).toBe('invalidated')
    expect(h.leases.getLocalUploadProposal(ik, 'up_auto_6')!.reason).toBe('source_changed')
    expect(partHitsByUpload.get('v3u_up_auto_6')).toBeUndefined()
  })
})
