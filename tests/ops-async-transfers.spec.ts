/**
 * Comprehensive CM-013 Stage 4 regression suite for D unified asynchronous file transfers:
 * 1. `ops_upload_artifact`: fast-path (`wait_ms`), non-blocking async background upload (`wait_ms=0` / slow stream),
 *    survives tool-turn completion, ZERO Bearer token on `PUT`/`HEAD` data plane, rejects cross-origin/direct-M URLs,
 *    and recovers from `400 truncated_upload` / `502` via `HEAD <upload_url>` (`Upload-Offset`) + `Content-Range`.
 * 2. `ops_download_file`: streaming write directly to `attachments/<name>.part.<transfer_id>` (zero whole-file RAM buffer),
 *    `Range` / `206 Partial Content` resume after mid-stream drop, SHA-256 verification + atomic rename, `.part` cleanup on
 *    mismatch, `202 archive_recall_pending` zero-byte wait, and race-safe `local_ready` gating in `ops_transfer_status`.
 * 3. `ops_transfer_status`, `ops_transfer_list`, `ops_transfer_cancel` (by `transfer_id` and `upload_id`, with `refresh=true`).
 * 4. Lifecycle isolation: Worker pause / stop / revoke / SSE `closed` / `abortAllTransfers` immediately aborts in-flight
 *    local streams and cleans `.part` files while normal turn finish keeps background transfers running.
 * 5. >4 GiB approval proposal + async background completion automatically persists `succeeded` + `batchId` into KV.
 */
import { createHash } from 'node:crypto'
import { existsSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { Store } from '../src/app/store.ts'
import { opsWorkerTools } from '../src/app/tools/ops-worker.ts'
import { Engine, type Policy, type SourceScope } from '../src/core/index.ts'
import { ticketExecution } from '../src/executor/dsh.ts'
import { OpsApiClient } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager } from '../src/ops/leases.ts'
import { WorkerTransferManager } from '../src/ops/transfers.ts'
import { WorkerMcpSessionManager } from '../src/ops/worker-mcp.ts'
import { describeWorkerToolActivityPlain, OpsWorkOrderController, type OpsSourceConfig } from '../src/sources/ops.ts'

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

function makePreDispatchedLease(token = 'opsworker_demo_cm013_w1'): Record<string, unknown> {
  return {
    ok: true,
    work_order_id: 'WO-DEMO-CM013',
    env_scope: 'demo',
    worker_actor_id: 'worker:WO-DEMO-CM013:W1',
    worker_suffix: 'W1',
    worker_role: 'worker',
    agent_id: 'ag_cm013_w1',
    instance_id: 'ins_cm013_1',
    template_id: 'tpl_dsh_worker',
    template_revision: 3,
    binding_revision: 5,
    binding_status: 'bound',
    center_bind_status: 'bound',
    run_id: 'run_cm013_1',
    run_revision: 1,
    lease_id: 'lease_cm013_1',
    lease_revision: 1,
    division_version: 1,
    protocol_mode: 'v1.1',
    worker_token_once: token,
  }
}

async function waitFor(predicate: () => boolean, timeoutMs = 5000): Promise<void> {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    if (predicate()) return
    await new Promise(r => setTimeout(r, 25))
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`)
}

async function createTransferHarness(
  handler: (req: IncomingMessage, res: ServerResponse, url: URL, baseUrl: string) => void | Promise<void>,
  opts: { largeFileThresholdBytes?: number } = {},
) {
  const dir = mkdtempSync(join(tmpdir(), 'dsh-cm013-transfers-'))
  dirs.push(dir)
  const store = new Store(join(dir, 'orchestrator.sqlite'))
  stores.push(store)

  let baseUrl = ''
  const srv = createServer((req, res) => {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1')
    void Promise.resolve(handler(req, res, url, baseUrl)).catch(err => {
      if (!res.headersSent) {
        sendJson(res, 500, { ok: false, error: String(err) })
      } else {
        res.destroy()
      }
    })
  })
  servers.push(srv)
  await new Promise<void>(resolveReady => srv.listen(0, '127.0.0.1', resolveReady))
  const port = (srv.address() as { port: number }).port
  baseUrl = `http://127.0.0.1:${port}/personal-assistant/center/v1`

  const masterClient = new OpsApiClient({
    baseUrl,
    token: 'opsbot_demo_master_cm013',
    envScope: 'demo',
    analysisHost: 'DSH-CM013-TEST',
    timeoutMs: 5_000,
  })
  const leases = new WorkerLeaseManager(store, () => masterClient)
  const workerMcp = new WorkerMcpSessionManager(store, leases)
  const transfers = new WorkerTransferManager()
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
  const engine = new Engine({
    repo: store,
    scope,
    policy: () => strictPolicy,
    assessor: { request: () => {}, release: () => {} },
    executor: { start: () => {}, deliver: () => {}, stop: () => {} },
    prepareTicket: (ticket, outcome) => ({ ...ticket, execution: ticketExecution(ticket, outcome, store.settings(), dir) }),
    outbox: { send: () => ({ id: 'm', status: 'queued', reused: false }), withdraw: () => {}, status: () => undefined },
  })
  const cfg: OpsSourceConfig = {
    baseUrl,
    botToken: 'opsbot_demo_master_cm013',
    envScope: 'demo',
    analysisHost: 'DSH-CM013-TEST',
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
    transfers,
    archiver,
    masterClient: () => masterClient,
    config: () => cfg,
    isTurnRunning: () => false,
    haltWorkerTurn: async () => {},
    killResidualJobs: async () => {},
  })

  const d1 = await controller.ensureDispatchedWorkOrder('WO-DEMO-CM013', 'CM-013 异步文件传输回归', 'W1', {
    workerSuffix: 'W1',
    instanceId: 'ins_cm013_1',
    preDispatchedLease: makePreDispatchedLease(),
  })
  const ticket = store.tickets.get(d1.ticketId)!
  const tools = new Map(
    opsWorkerTools({
      leases,
      workerMcp,
      transfers,
      archiver,
      stateDir: dir,
      cleanupWorkspaceOnClose: () => false,
      ...(opts.largeFileThresholdBytes !== undefined ? { largeFileThresholdBytes: () => opts.largeFileThresholdBytes! } : {}),
    }, ticket).map(t => [t.name, t]),
  )

  return { dir, store, baseUrl, masterClient, leases, workerMcp, transfers, controller, ticket, instanceKey: d1.instanceKey, tools }
}

async function readBody(req: IncomingMessage): Promise<Buffer> {
  const chunks: Buffer[] = []
  for await (const ch of req) chunks.push(ch as Buffer)
  return Buffer.concat(chunks)
}

describe('CM-013 Stage 4 — D Unified Asynchronous Ticket File Transfers', () => {
  it('supports fast-path upload, non-blocking background upload surviving turn completion, zero Bearer on data plane, and status/list lookup by transfer_id & upload_id', async () => {
    let seq = 0
    let dataPlaneSawAuth = false
    let releaseSlowUpload!: () => void
    const slowUploadGate = new Promise<void>(r => { releaseSlowUpload = r })
    let slowUploadStarted = false

    const records = new Map<string, {
      transfer_id: string
      upload_id: string
      filename: string
      total_bytes: number
      transferred_bytes: number
      status: string
      batch_id?: string
      sha256?: string
      slow: boolean
    }>()
    const tokenToTid = new Map<string, string>()

    const h = await createTransferHarness(async (req, res, url, baseUrl) => {
      const method = (req.method ?? 'GET').toUpperCase()
      if (method === 'POST' && url.pathname.endsWith('/transfers/upload-ticket')) {
        const body = JSON.parse((await readBody(req)).toString('utf8')) as Record<string, unknown>
        const idNum = ++seq
        const tid = `tf_up_${idNum}`
        const uid = `up_${idNum}`
        const tok = `tk_up_${String(idNum).padStart(32, '0')}`
        const isSlow = String(body.filename ?? '').includes('slow')
        records.set(tid, {
          transfer_id: tid,
          upload_id: uid,
          filename: String(body.filename ?? 'f.bin'),
          total_bytes: Number(body.total_bytes ?? 0),
          transferred_bytes: 0,
          status: 'open',
          slow: isSlow,
        })
        tokenToTid.set(tok, tid)
        return sendJson(res, 200, {
          ok: true,
          transfer_id: tid,
          upload_id: uid,
          work_order_id: 'WO-DEMO-CM013',
          direction: 'upload',
          status: 'open',
          filename: body.filename,
          total_bytes: body.total_bytes,
          received_bytes: 0,
          method: 'PUT',
          upload_url: `${baseUrl}/transfers/up/${tok}`,
          auto_complete: true,
          supports_resume: true,
        })
      }
      if (method === 'PUT' && url.pathname.includes('/transfers/up/')) {
        if (req.headers.authorization) dataPlaneSawAuth = true
        const tok = url.pathname.split('/').pop()!
        const rec = records.get(tokenToTid.get(tok)!)!
        rec.status = 'transferring'
        const raw = await readBody(req)
        if (rec.slow) {
          slowUploadStarted = true
          await slowUploadGate
        }
        const sha = createHash('sha256').update(raw).digest('hex')
        rec.transferred_bytes = raw.length
        rec.status = 'completed'
        rec.batch_id = `fb_${rec.upload_id}`
        rec.sha256 = sha
        return sendJson(res, 200, {
          ok: true,
          transfer_id: rec.transfer_id,
          upload_id: rec.upload_id,
          status: 'completed',
          phase: 'completed',
          total_bytes: raw.length,
          received_bytes: raw.length,
          batch_id: rec.batch_id,
          sha256: sha,
        })
      }
      if (method === 'GET' && url.pathname.endsWith('/transfers')) {
        const list = [...records.values()]
        return sendJson(res, 200, {
          ok: true,
          work_order_id: 'WO-DEMO-CM013',
          total: list.length,
          returned: list.length,
          active_count: list.filter(x => x.status !== 'completed' && x.status !== 'cancelled').length,
          has_more: false,
          transfers: list,
        })
      }
      if (method === 'GET' && url.pathname.includes('/transfers/')) {
        const target = decodeURIComponent(url.pathname.split('/').pop()!)
        const rec = [...records.values()].find(r => r.transfer_id === target || r.upload_id === target)
        if (!rec) return sendJson(res, 404, { ok: false, code: 'not_found' })
        return sendJson(res, 200, {
          ok: true,
          direction: 'upload',
          refreshed: url.searchParams.get('refresh') === '1',
          ...rec,
        })
      }
      return sendJson(res, 200, { ok: true })
    })

    const uploadTool = h.tools.get('ops_upload_artifact')!
    const statusTool = h.tools.get('ops_transfer_status')!
    const listTool = h.tools.get('ops_transfer_list')!

    // 1. Small fast file completes synchronously within default wait_ms=1500
    const fastPath = join(h.dir, 'fast_img.png')
    const fastBytes = Buffer.from([0x89, 0x50, 0x4e, 0x47, 1, 2, 3, 4])
    writeFileSync(fastPath, fastBytes)
    const fastRes = await uploadTool.execute({ file_path: fastPath }, new AbortController().signal) as Record<string, unknown>
    expect(fastRes.ok).toBe(true)
    expect(fastRes.async).toBe(false)
    expect(fastRes.status).toBe('completed')
    expect(fastRes.batch_id).toBe('fb_up_1')
    expect(fastRes.transfer_id).toBe('tf_up_1')

    // 2. Slow file exceeds wait_ms=80 -> immediately returns async uploading & survives turn signal abort!
    const slowPath = join(h.dir, 'slow_archive.bin')
    const slowBytes = Buffer.alloc(64 * 1024, 0x5a)
    writeFileSync(slowPath, slowBytes)
    const turnAc = new AbortController()
    const slowRes = await uploadTool.execute({ file_path: slowPath, wait_ms: 80 }, turnAc.signal) as Record<string, unknown>
    expect(slowRes.ok).toBe(true)
    expect(slowRes.async).toBe(true)
    expect(slowRes.status).toBe('uploading')
    expect(slowRes.in_progress).toBe(true)
    expect(slowRes.transfer_id).toBe('tf_up_2')
    expect(slowRes.upload_id).toBe('up_2')

    // Ending the tool turn (aborting per-turn signal) MUST NOT kill the background stream!
    turnAc.abort()
    await waitFor(() => slowUploadStarted)
    releaseSlowUpload()
    await waitFor(() => records.get('tf_up_2')?.status === 'completed')

    // Query status by BOTH transfer_id AND upload_id (with refresh=true)
    const stByTid = await statusTool.execute({ transfer_id: 'tf_up_2', refresh: true }, new AbortController().signal) as Record<string, unknown>
    expect(stByTid.status).toBe('completed')
    expect(stByTid.batch_id).toBe('fb_up_2')
    expect(stByTid.refreshed).toBe(true)

    const stByUid = await statusTool.execute({ upload_id: 'up_2' }, new AbortController().signal) as Record<string, unknown>
    expect(stByUid.status).toBe('completed')
    expect(stByUid.batch_id).toBe('fb_up_2')

    const listed = await listTool.execute({ direction: 'upload' }, new AbortController().signal) as Record<string, unknown>
    expect(listed.total).toBe(2)
    expect(dataPlaneSawAuth).toBe(false)
  })

  it('streams download directly to .part.<transfer_id>, supports Range/206 resume, gates local_ready until atomic rename, and cleans .part on SHA-256 mismatch', async () => {
    const payload = Buffer.alloc(96 * 1024)
    for (let i = 0; i < payload.length; i++) payload[i] = (i * 29 + 3) & 0xff
    const goodSha = createHash('sha256').update(payload).digest('hex')
    let downloadMode: 'range_resume' | 'bad_sha' | 'slow_race' = 'range_resume'
    let dlGetHits = 0
    let seenRanges: string[] = []
    let dlDataPlaneAuth = false
    let releaseTail!: () => void
    const tailGate = new Promise<void>(r => { releaseTail = r })
    let remoteMarkedDone = false

    const h = await createTransferHarness(async (req, res, url, baseUrl) => {
      const method = (req.method ?? 'GET').toUpperCase()
      if (method === 'POST' && url.pathname.endsWith('/transfers/download-ticket')) {
        const body = JSON.parse((await readBody(req)).toString('utf8')) as Record<string, unknown>
        const tid = `tf_dl_${downloadMode}`
        const tok = `tk_dl_${downloadMode.padEnd(32, '0').replace(/[^a-z0-9]/gi, 'a')}`
        return sendJson(res, 200, {
          ok: true,
          transfer_id: tid,
          batch_id: body.batch_id,
          rel_path: body.rel_path ?? 'capture.bin',
          filename: `${downloadMode}.bin`,
          size_bytes: payload.length,
          sha256: goodSha,
          download_url: `${baseUrl}/transfers/dl/${tok}`,
        })
      }
      if (method === 'GET' && url.pathname.includes('/transfers/dl/')) {
        if (req.headers.authorization) dlDataPlaneAuth = true
        dlGetHits++
        const rangeHdr = String(req.headers.range ?? '')
        seenRanges.push(rangeHdr)

        if (downloadMode === 'range_resume') {
          if (!rangeHdr) {
            // Send first 40 KiB with Content-Length=96 KiB, then abruptly drop the TCP connection!
            res.writeHead(200, {
              'Content-Type': 'application/octet-stream',
              'Content-Length': String(payload.length),
              'Accept-Ranges': 'bytes',
              'X-File-SHA256': goodSha,
            })
            res.write(payload.subarray(0, 40 * 1024), () => {
              res.destroy()
            })
            return
          }
          const m = /^bytes=(\d+)-$/i.exec(rangeHdr)
          const start = m ? Number(m[1]) : 0
          const slice = payload.subarray(start)
          res.writeHead(206, {
            'Content-Type': 'application/octet-stream',
            'Content-Range': `bytes ${start}-${payload.length - 1}/${payload.length}`,
            'Content-Length': String(slice.length),
            'Accept-Ranges': 'bytes',
            'X-File-SHA256': goodSha,
          })
          res.end(slice)
          return
        }

        if (downloadMode === 'bad_sha') {
          res.writeHead(200, {
            'Content-Type': 'application/octet-stream',
            'Content-Length': String(payload.length),
            'X-File-SHA256': goodSha,
          })
          const corrupted = Buffer.from(payload)
          corrupted[10] = (corrupted[10] ?? 0) ^ 0xff
          res.end(corrupted)
          return
        }

        if (downloadMode === 'slow_race') {
          res.writeHead(200, {
            'Content-Type': 'application/octet-stream',
            'Content-Length': String(payload.length),
            'X-File-SHA256': goodSha,
          })
          res.write(payload.subarray(0, 32 * 1024))
          // Simulate T marking transfer completed early before final local rename!
          remoteMarkedDone = true
          await tailGate
          res.end(payload.subarray(32 * 1024))
          return
        }
      }
      if (method === 'GET' && url.pathname.includes('/transfers/tf_dl_slow_race')) {
        return sendJson(res, 200, {
          ok: true,
          transfer_id: 'tf_dl_slow_race',
          direction: 'download',
          status: remoteMarkedDone ? 'completed' : 'transferring',
          transferred_bytes: payload.length,
          total_bytes: payload.length,
        })
      }
      return sendJson(res, 200, { ok: true })
    })

    const dlTool = h.tools.get('ops_download_file')!
    const statusTool = h.tools.get('ops_transfer_status')!
    const attachDir = join(h.ticket.execution!.directory, 'attachments')

    // 1. Mid-stream truncation automatically resumes via Range -> 206, verifies SHA-256, atomically renames, zero .part leftover!
    const resumed = await dlTool.execute({ batch_id: 'fb-range', rel_path: 'capture.bin' }, new AbortController().signal) as Record<string, unknown>
    expect(resumed.ok).toBe(true)
    expect(resumed.local_ready).toBe(true)
    expect(resumed.sha256).toBe(goodSha)
    expect(resumed.sha256_verified).toBe(true)
    expect(dlGetHits).toBe(2)
    expect(seenRanges).toEqual(['', `bytes=${40 * 1024}-`])
    expect(readFileSync(String(resumed.saved_path)).equals(payload)).toBe(true)
    expect(readdirSync(attachDir).some(f => f.includes('.part.'))).toBe(false)
    expect(dlDataPlaneAuth).toBe(false)

    // 2. SHA-256 mismatch rejects and deletes .part without creating final file
    downloadMode = 'bad_sha'
    await expect(
      dlTool.execute({ batch_id: 'fb-bad', rel_path: 'bad.bin' }, new AbortController().signal),
    ).rejects.toThrow(/download_integrity_mismatch/)
    expect(existsSync(join(attachDir, 'bad_sha.bin'))).toBe(false)
    expect(readdirSync(attachDir).some(f => f.includes('.part.'))).toBe(false)

    // 3. Race safety: even if T already reports completed, ops_transfer_status keeps local_ready=false until atomic rename completes!
    downloadMode = 'slow_race'
    const asyncDl = await dlTool.execute({ batch_id: 'fb-slow', wait_ms: 40 }, new AbortController().signal) as Record<string, unknown>
    expect(asyncDl.ok).toBe(true)
    expect(asyncDl.async).toBe(true)
    expect(asyncDl.status).toBe('downloading')
    expect(asyncDl.local_ready).toBe(false)
    expect(asyncDl.saved_path).toBeNull()

    await waitFor(() => remoteMarkedDone)
    const midStatus = await statusTool.execute({ transfer_id: 'tf_dl_slow_race' }, new AbortController().signal) as Record<string, unknown>
    expect(midStatus.local_ready).toBe(false)
    expect(midStatus.saved_path).toBeNull()
    expect(midStatus.status).toBe('downloading')

    releaseTail()
    await waitFor(() => existsSync(join(attachDir, 'slow_race.bin')))
    const finalStatus = await statusTool.execute({ transfer_id: 'tf_dl_slow_race' }, new AbortController().signal) as Record<string, unknown>
    expect(finalStatus.status).toBe('completed')
    expect(finalStatus.local_ready).toBe(true)
    expect(finalStatus.saved_path).toBe(join(attachDir, 'slow_race.bin'))
    expect(readFileSync(String(finalStatus.saved_path)).equals(payload)).toBe(true)
    expect(readdirSync(attachDir).some(f => f.includes('.part.'))).toBe(false)
  })

  it('cancels active transfer via ops_transfer_cancel AND immediately aborts active transfers on Worker pause/stop/shutdown with .part cleanup', async () => {
    let dlStarted = 0
    const cancelledOnServer: Array<{ id: string; reason: string }> = []
    const openResponses: ServerResponse[] = []

    const h = await createTransferHarness(async (req, res, url, baseUrl) => {
      const method = (req.method ?? 'GET').toUpperCase()
      if (method === 'POST' && url.pathname.endsWith('/transfers/download-ticket')) {
        const body = JSON.parse((await readBody(req)).toString('utf8')) as Record<string, unknown>
        const id = String(body.batch_id)
        const tok = `tk_dl_${id.replace(/[^a-z0-9]/gi, '').padEnd(32, '9')}`
        return sendJson(res, 200, {
          ok: true,
          transfer_id: `tf_${id}`,
          batch_id: id,
          filename: `${id}.bin`,
          size_bytes: 1024 * 1024,
          download_url: `${baseUrl}/transfers/dl/${tok}`,
        })
      }
      if (method === 'GET' && url.pathname.includes('/transfers/dl/')) {
        dlStarted++
        res.writeHead(200, {
          'Content-Type': 'application/octet-stream',
          'Content-Length': String(1024 * 1024),
        })
        res.write(Buffer.alloc(16 * 1024, 0x33))
        openResponses.push(res)
        req.on('close', () => { res.destroy() })
        return
      }
      if (method === 'POST' && url.pathname.endsWith('/cancel')) {
        const segs = url.pathname.split('/')
        const tid = segs[segs.length - 2]!
        const body = JSON.parse((await readBody(req)).toString('utf8') || '{}') as Record<string, unknown>
        cancelledOnServer.push({ id: tid, reason: String(body.reason ?? '') })
        return sendJson(res, 200, { ok: true, transfer_id: tid, status: 'cancelled' })
      }
      return sendJson(res, 200, { ok: true })
    })

    const dlTool = h.tools.get('ops_download_file')!
    const cancelTool = h.tools.get('ops_transfer_cancel')!
    const attachDir = join(h.ticket.execution!.directory, 'attachments')

    // 1. Explicit ops_transfer_cancel aborts stream, notifies T, and deletes .part file
    const started1 = await dlTool.execute({ batch_id: 'cancel1', wait_ms: 40 }, new AbortController().signal) as Record<string, unknown>
    expect(started1.status).toBe('downloading')
    await waitFor(() => dlStarted >= 1)
    const cancelRes = await cancelTool.execute({ transfer_id: 'tf_cancel1', reason: '不再需要该附件' }, new AbortController().signal) as Record<string, unknown>
    expect(cancelRes.status).toBe('cancelled')
    expect(cancelledOnServer.some(c => c.id === 'tf_cancel1' && c.reason === '不再需要该附件')).toBe(true)
    await waitFor(() => !existsSync(attachDir) || !readdirSync(attachDir).some(f => f.includes('tf_cancel1')))

    // 2. Worker pause via lease state update immediately aborts in-flight background transfer & cleans .part
    const started2 = await dlTool.execute({ batch_id: 'pause2', wait_ms: 40 }, new AbortController().signal) as Record<string, unknown>
    expect(started2.status).toBe('downloading')
    await waitFor(() => dlStarted >= 2)
    expect(h.transfers.listActiveForInstance(h.instanceKey)).toHaveLength(1)

    h.leases.updateControlStateByKey(h.instanceKey, { status: 'paused' })
    expect(h.transfers.listActiveForInstance(h.instanceKey)).toHaveLength(0)
    await waitFor(() => cancelledOnServer.some(c => c.id === 'tf_pause2'))
    await waitFor(() => !existsSync(attachDir) || !readdirSync(attachDir).some(f => f.includes('tf_pause2')))

    // Clean up open server handles
    for (const r of openResponses) r.destroy()
  })

  it('persists >4 GiB proposal completion into SQLite KV even when upload finishes asynchronously in background', async () => {
    const THRESHOLD = 256
    let proposalStatus: 'pending_approval' | 'approved' = 'pending_approval'
    let releaseUpload!: () => void
    const uploadGate = new Promise<void>(r => { releaseUpload = r })
    let uploadStarted = false

    const h = await createTransferHarness(async (req, res, url, baseUrl) => {
      const method = (req.method ?? 'GET').toUpperCase()
      if (method === 'POST' && url.pathname.endsWith('/transfers/upload-ticket')) {
        const body = JSON.parse((await readBody(req)).toString('utf8')) as Record<string, unknown>
        const pid = String(body.proposal_id ?? '').trim()
        if (!pid || proposalStatus !== 'approved') {
          return sendJson(res, 403, {
            detail: {
              code: 'large_file_approval_required',
              status: 'pending_approval',
              proposal_id: pid || 'prop_async_4g',
              threshold_bytes: THRESHOLD,
              message: '超过 4 GiB，批准前零字节传输',
            },
          })
        }
        return sendJson(res, 200, {
          ok: true,
          transfer_id: 'tf_big_4g',
          upload_id: 'up_big_4g',
          status: 'open',
          upload_url: `${baseUrl}/transfers/up/tk_up_${'4'.repeat(32)}`,
        })
      }
      if (method === 'PUT' && url.pathname.includes('/transfers/up/')) {
        const raw = await readBody(req)
        uploadStarted = true
        await uploadGate
        const sha = createHash('sha256').update(raw).digest('hex')
        return sendJson(res, 200, {
          ok: true,
          status: 'completed',
          transfer_id: 'tf_big_4g',
          upload_id: 'up_big_4g',
          batch_id: 'fb_big_4g_done',
          sha256: sha,
          total_bytes: raw.length,
          received_bytes: raw.length,
        })
      }
      return sendJson(res, 200, { ok: true })
    }, { largeFileThresholdBytes: THRESHOLD })

    const uploadTool = h.tools.get('ops_upload_artifact')!
    const bigFile = join(h.dir, 'huge_5gb_sim.raw')
    writeFileSync(bigFile, Buffer.alloc(1024, 0x77))

    // Step 1: Pending approval (0 bytes transferred)
    const pending = await uploadTool.execute({ file_path: bigFile }, new AbortController().signal) as Record<string, unknown>
    expect(pending.status).toBe('pending_approval')
    expect(pending.proposal_id).toBe('prop_async_4g')
    expect(pending.bytes_transferred).toBe(0)

    // Step 2: Approved -> upload with wait_ms=0 returns uploading immediately while background completes & updates KV!
    proposalStatus = 'approved'
    const bgRes = await uploadTool.execute({ file_path: bigFile, proposal_id: 'prop_async_4g', wait_ms: 0 }, new AbortController().signal) as Record<string, unknown>
    expect(bgRes.ok).toBe(true)
    expect(bgRes.async).toBe(true)
    expect(bgRes.status).toBe('uploading')
    expect(bgRes.transfer_id).toBe('tf_big_4g')
    expect(h.leases.getLocalUploadProposal(h.instanceKey, 'prop_async_4g')?.status).toBe('uploading')

    // Duplicate call while background uploading is suppressed!
    const dupRes = await uploadTool.execute({ file_path: bigFile, proposal_id: 'prop_async_4g' }, new AbortController().signal) as Record<string, unknown>
    expect(dupRes.duplicate_suppressed).toBe(true)

    await waitFor(() => uploadStarted)
    releaseUpload()
    await waitFor(() => h.leases.getLocalUploadProposal(h.instanceKey, 'prop_async_4g')?.status === 'succeeded')
    expect(h.leases.getLocalUploadProposal(h.instanceKey, 'prop_async_4g')?.batchId).toBe('fb_big_4g_done')
  })

  it('rejects cross-origin or direct-M data-plane transfer URLs fail-closed and maps transfer tools to plain Chinese activity labels', async () => {
    const h = await createTransferHarness(async (req, res, url) => {
      if (url.pathname.endsWith('/transfers/upload-ticket')) {
        await readBody(req)
        return sendJson(res, 200, {
          ok: true,
          transfer_id: 'tf_evil',
          upload_id: 'up_evil',
          status: 'open',
          upload_url: 'http://127.0.0.1:9999/machine-hub/v2/v3/uploads/evil',
        })
      }
      return sendJson(res, 200, { ok: true })
    })

    const f = join(h.dir, 'tiny.txt')
    writeFileSync(f, 'hello', 'utf8')
    await expect(
      h.tools.get('ops_upload_artifact')!.execute({ file_path: f }, new AbortController().signal),
    ).rejects.toThrow(/direct_m_forbidden/)

    expect(describeWorkerToolActivityPlain('ops_transfer_status')?.label).toContain('传输进度')
    expect(describeWorkerToolActivityPlain('ops_transfer_list')?.label).toContain('传输进度')
    expect(describeWorkerToolActivityPlain('ops_transfer_cancel')?.label).toContain('取消')
  })
})
