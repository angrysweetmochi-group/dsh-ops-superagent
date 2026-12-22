/** OpsApiClient tests: Agent Center T-only REST/SSE/MCP routing, direct-M fail-closed guard, chunked upload, and heartbeat. */
import { createHash } from 'node:crypto'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { createServer, type IncomingMessage, type Server } from 'node:http'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import {
  OpsApiClient,
  OpsApiError,
  extractControlEvent,
  parseSseLines,
  type ControlEventEnvelope,
} from '../src/ops/client.ts'

describe('OpsApiClient (Agent Center T-only routing, SSE/events, chunked uploads, and guards)', () => {
  const servers: Server[] = []
  const tempDirs: string[] = []
  afterEach(async () => {
    for (const s of servers.splice(0)) {
      s.closeAllConnections?.()
      await new Promise<void>(resolve => s.close(() => resolve()))
    }
    for (const d of tempDirs.splice(0)) rmSync(d, { recursive: true, force: true })
  })

  async function startTServer(
    onRequest: (req: IncomingMessage, body: Buffer, res: import('node:http').ServerResponse) => void,
  ): Promise<string> {
    const srv = createServer((req, res) => {
      const chunks: Buffer[] = []
      req.on('data', c => chunks.push(c as Buffer))
      req.on('end', () => onRequest(req, Buffer.concat(chunks), res))
    })
    servers.push(srv)
    await new Promise<void>(resolve => srv.listen(0, '127.0.0.1', () => resolve()))
    const addr = srv.address() as { port: number }
    return `http://127.0.0.1:${addr.port}/personal-assistant/center/v1`
  }

  it('sends Authorization: Bearer & X-Ops-Agent-Kit headers to T /org/* and parses T structured OpsApiError', async () => {
    const seenHeaders: Record<string, string | string[] | undefined>[] = []
    const seenPaths: string[] = []
    const baseUrl = await startTServer((req, _body, res) => {
      seenHeaders.push(req.headers)
      seenPaths.push(String(req.url ?? ''))
      if (req.url === '/personal-assistant/center/v1/org/whoami') {
        res.writeHead(200, { 'content-type': 'application/json' })
        res.end(JSON.stringify({ ok: true, kind: 'controller', actor_id: 'bot:resolver', actor_type: 'bot', enabled: true, env_scope: 'demo' }))
        return
      }
      res.writeHead(409, { 'content-type': 'application/json' })
      res.end(JSON.stringify({ error: 'version_conflict', message: '版本冲突' }))
    })
    const client = new OpsApiClient({ baseUrl, token: 't_ctrl_secret_abc', envScope: 'demo', analysisHost: 'AG-07' })
    const me = await client.whoami()
    expect(me.actor_id).toBe('bot:resolver')
    expect(seenHeaders[0]!['authorization']).toBe('Bearer t_ctrl_secret_abc')
    expect(seenHeaders[0]!['x-bot-token']).toBeUndefined()
    expect(seenHeaders[0]!['x-ops-agent-kit']).toBe('2')
    expect(seenPaths[0]).toBe('/personal-assistant/center/v1/org/whoami')

    await expect(client.getWorkOrder('WO-1')).rejects.toMatchObject({
      status: 409,
      code: 'version_conflict',
      rawMessage: '版本冲突',
    } satisfies Partial<OpsApiError>)
  })

  it('fails closed on direct M URLs (/machine-hub/v2, /v3/*, /bots/ws) with zero network calls', () => {
    expect(() => new OpsApiClient({
      baseUrl: 'https://110.42.211.132:8080/machine-hub/v2',
      token: 'tok_1',
      envScope: 'prod',
      analysisHost: 'AG-07',
    })).toThrowError(OpsApiError)
    expect(() => new OpsApiClient({
      baseUrl: 'https://110.42.211.132:8080/v3/work-orders',
      token: 'tok_1',
      envScope: 'prod',
      analysisHost: 'AG-07',
    })).toThrowError(/禁止直连 M|direct_m_forbidden/)
    expect(() => new OpsApiClient({
      baseUrl: 'https://110.42.211.132:8080/bots/ws',
      token: 'tok_1',
      envScope: 'prod',
      analysisHost: 'AG-07',
    })).toThrowError(OpsApiError)
  })

  it('parses canonical T SSE frames (including payload.pause_id) and fails closed on env_scope mismatch', async () => {
    const frames = parseSseLines([
      ': ping\n',
      'id: 42\n',
      'event: work.paused\n',
      'data: {"id":42,"type":"work.paused","env_scope":"prod","event_id":"evt_42","work_order_id":"WO-9","run_id":"run-1","instance_id":"ins_1","payload":{"pause_id":"pause_42","admin_override":false}}\n\n',
    ], 'prod')
    expect(frames).toHaveLength(1)
    const flat = extractControlEvent(frames[0]!)
    expect(flat.seqId).toBe(42)
    expect(flat.event).toBe('work.paused')
    expect(flat.eventId).toBe('evt_42')
    expect(flat.workOrderId).toBe('WO-9')
    expect(flat.instanceId).toBe('ins_1')
    expect(flat.commandId).toBe('pause_42')

    expect(() => parseSseLines([
      'id: 43\n',
      'event: agent.pause\n',
      'data: {"id":43,"event":"agent.pause","env_scope":"demo","data":{"work_order_id":"WO-DEMO-1"}}\n\n',
    ], 'prod')).toThrowError(OpsApiError)
  })

  it('streams T GET /events/stream with Last-Event-ID and ACKs via POST /events', async () => {
    const seenAckBodies: Record<string, unknown>[] = []
    let seenLastEventId = ''
    const baseUrl = await startTServer((req, body, res) => {
      const u = new URL(req.url ?? '/', 'http://127.0.0.1')
      if (req.method === 'GET' && u.pathname === '/personal-assistant/center/v1/events/stream') {
        seenLastEventId = String(req.headers['last-event-id'] ?? '')
        res.writeHead(200, { 'content-type': 'text/event-stream; charset=utf-8' })
        res.write('event: connected\ndata: {"env_scope":"prod","kind":"worker","instance_id":"ins_1"}\n\n')
        res.write('id: 77\nevent: agent.mentioned\ndata: {"id":77,"type":"agent.mentioned","env_scope":"prod","event_id":"evt_77","work_order_id":"WO-20261216-099","instance_id":"ins_1","task_ref":"task_77","revision":1,"trigger_reason":"direct_mention"}\n\n')
        res.end()
        return
      }
      if (req.method === 'POST' && u.pathname === '/personal-assistant/center/v1/events') {
        seenAckBodies.push(JSON.parse(body.toString('utf8')) as Record<string, unknown>)
        res.writeHead(200, { 'content-type': 'application/json' })
        res.end(JSON.stringify({ ok: true, status: 'acked' }))
        return
      }
      res.writeHead(404)
      res.end('{}')
    })

    const client = new OpsApiClient({ baseUrl, token: 't_worker_tok_123456', envScope: 'prod', analysisHost: 'AG-07' })
    const ac = new AbortController()
    const events: ControlEventEnvelope[] = []
    await client.streamAgentEvents(10, ac.signal, async ev => {
      events.push(ev)
      if (ev.event === 'agent.mentioned') {
        await client.ackEvent(ev.eventId!, ev.taskRef)
      }
    })

    expect(seenLastEventId).toBe('10')
    expect(events.map(e => e.event)).toEqual(['connected', 'agent.mentioned'])
    expect(events[1]).toMatchObject({
      seqId: 77,
      eventId: 'evt_77',
      workOrderId: 'WO-20261216-099',
      instanceId: 'ins_1',
      taskRef: 'task_77',
      taskRevision: 1,
    })
    expect(seenAckBodies).toEqual([{ action: 'ack', event_id: 'evt_77', task_ref: 'task_77' }])
  })

  it('streams unified transfer-ticket upload via T /transfers/upload-ticket + PUT /transfers/up/* with HEAD Upload-Offset + Content-Range resume and zero Bearer token on data plane', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-ops-chunk-'))
    tempDirs.push(dir)
    const rawBytes = Buffer.alloc(2500)
    for (let i = 0; i < rawBytes.length; i++) rawBytes[i] = (i * 37 + 13) & 0xff
    const expectedSha = createHash('sha256').update(rawBytes).digest('hex')
    const filePath = join(dir, 'line_scan_raw.tiff')
    writeFileSync(filePath, rawBytes)

    let ticketBody: Record<string, unknown> = {}
    let putAttempts = 0
    let headHits = 0
    let cancelCalled = false
    let dataPlaneSawAuth = false
    const seenContentRanges: string[] = []
    let receivedBuf = Buffer.alloc(0)
    const ticketToken = 'tk_up_' + 'a'.repeat(32)

    const baseUrl = await startTServer((req, bodyBuf, res) => {
      const u = new URL(req.url ?? '/', 'http://127.0.0.1')
      if (req.method === 'POST' && u.pathname === '/personal-assistant/center/v1/org/work-orders/WO-20261215-010/transfers/upload-ticket') {
        ticketBody = JSON.parse(bodyBuf.toString('utf8')) as Record<string, unknown>
        res.writeHead(200, { 'Content-Type': 'application/json' })
        res.end(JSON.stringify({
          ok: true,
          transfer_id: 'tf_up_001',
          upload_id: 'up-001',
          work_order_id: 'WO-20261215-010',
          direction: 'upload',
          status: 'open',
          filename: ticketBody.filename,
          total_bytes: ticketBody.total_bytes,
          received_bytes: 0,
          method: 'PUT',
          upload_url: `${baseUrl}/transfers/up/${ticketToken}`,
          auto_complete: true,
          supports_resume: true,
        }))
        return
      }
      if (req.method === 'HEAD' && u.pathname === `/personal-assistant/center/v1/transfers/up/${ticketToken}`) {
        if (req.headers.authorization) dataPlaneSawAuth = true
        headHits++
        res.writeHead(200, {
          'Upload-Offset': String(receivedBuf.length),
          'Upload-Length': String(rawBytes.length),
          'X-Transfer-Id': 'tf_up_001',
          'X-Upload-Id': 'up-001',
          'X-Transfer-Status': 'open',
        })
        res.end()
        return
      }
      if (req.method === 'PUT' && u.pathname === `/personal-assistant/center/v1/transfers/up/${ticketToken}`) {
        if (req.headers.authorization) dataPlaneSawAuth = true
        putAttempts++
        seenContentRanges.push(String(req.headers['content-range'] ?? ''))
        if (putAttempts === 1) {
          // Simulate partial receipt + truncated_upload (server kept first 1024 bytes)
          receivedBuf = Buffer.from(bodyBuf.subarray(0, 1024))
          res.writeHead(400, { 'Content-Type': 'application/json' })
          res.end(JSON.stringify({
            ok: false,
            code: 'truncated_upload',
            message: 'stream interrupted after 1024 bytes',
            received_bytes: 1024,
            total_bytes: rawBytes.length,
          }))
          return
        }
        receivedBuf = Buffer.concat([receivedBuf, bodyBuf])
        const actualSha = createHash('sha256').update(receivedBuf).digest('hex')
        res.writeHead(200, { 'Content-Type': 'application/json' })
        res.end(JSON.stringify({
          ok: true,
          transfer_id: 'tf_up_001',
          upload_id: 'up-001',
          status: 'completed',
          phase: 'completed',
          total_bytes: receivedBuf.length,
          received_bytes: receivedBuf.length,
          batch_id: 'fb-up1',
          sha256: actualSha,
        }))
        return
      }
      if (req.method === 'POST' && u.pathname === '/personal-assistant/center/v1/org/work-orders/WO-20261215-010/transfers/tf_up_001/cancel') {
        cancelCalled = true
        res.writeHead(200, { 'Content-Type': 'application/json' })
        res.end(JSON.stringify({ ok: true, status: 'cancelled' }))
        return
      }
      res.writeHead(404)
      res.end('{}')
    })

    const client = new OpsApiClient({
      baseUrl,
      token: 't_worker_chunk_tok',
      envScope: 'prod',
      analysisHost: 'AG-07',
    })

    const res = await client.uploadArtifact('run-chunk-1', filePath, {
      workOrderId: 'WO-20261215-010',
      note: '1.3G 线扫原图流式上传测试',
      compareLabel: 'line_scan_raw',
    })

    expect(ticketBody).toMatchObject({
      filename: 'line_scan_raw.tiff',
      total_bytes: 2500,
      mime_type: 'image/tiff',
      artifact_role: 'file',
      post_to_chat: true,
    })
    expect(dataPlaneSawAuth).toBe(false)
    expect(putAttempts).toBe(2)
    expect(headHits).toBe(1)
    expect(seenContentRanges).toEqual(['', 'bytes 1024-2499/2500'])
    expect(receivedBuf.equals(rawBytes)).toBe(true)
    expect(cancelCalled).toBe(false)
    expect(res).toMatchObject({
      ok: true,
      status: 'completed',
      upload_channel: 'transfer_ticket',
      transfer_id: 'tf_up_001',
      upload_id: 'up-001',
      batch_id: 'fb-up1',
      total_bytes: 2500,
      sha256: expectedSha,
    })
  })

  it('aborts transfer-ticket upload immediately without retry on 409 control_halted and invokes T transfer cancel cleanup', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-ops-halt-'))
    tempDirs.push(dir)
    const filePath = join(dir, 'bundle.pyccdcase')
    writeFileSync(filePath, Buffer.alloc(2500, 0x42))

    let putHits = 0
    let cancelCalled = false
    const ticketToken = 'tk_up_' + 'b'.repeat(32)

    const baseUrl = await startTServer((req, _bodyBuf, res) => {
      const u = new URL(req.url ?? '/', 'http://127.0.0.1')
      if (req.method === 'POST' && u.pathname.endsWith('/org/work-orders/WO-20261215-010/transfers/upload-ticket')) {
        res.writeHead(200, { 'Content-Type': 'application/json' })
        res.end(JSON.stringify({
          ok: true,
          transfer_id: 'tf-halt',
          upload_id: 'up-halt',
          status: 'open',
          upload_url: `${baseUrl}/transfers/up/${ticketToken}`,
        }))
        return
      }
      if (req.method === 'PUT' && u.pathname.endsWith(`/transfers/up/${ticketToken}`)) {
        putHits++
        res.writeHead(409, { 'Content-Type': 'application/json' })
        res.end(JSON.stringify({ error: 'control_halted', message: 'run paused by engineer' }))
        return
      }
      if (req.method === 'POST' && u.pathname.endsWith('/org/work-orders/WO-20261215-010/transfers/tf-halt/cancel')) {
        cancelCalled = true
        res.writeHead(200, { 'Content-Type': 'application/json' })
        res.end(JSON.stringify({ ok: true, status: 'cancelled' }))
        return
      }
      res.writeHead(404)
      res.end('{}')
    })

    const client = new OpsApiClient({
      baseUrl,
      token: 't_worker_halt_tok',
      envScope: 'prod',
      analysisHost: 'AG-07',
    })

    await expect(client.uploadArtifact('run-halt-1', filePath, {
      workOrderId: 'WO-20261215-010',
      maxPartRetries: 3,
    })).rejects.toMatchObject({ status: 409, code: 'control_halted' })

    expect(putHits).toBe(1)
    expect(cancelCalled).toBe(true)
  })

  it('unifies uploadWorkOrderFileMultipart onto T transfer-ticket upload and sends heartbeat upload_progress to POST /org/heartbeat', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-ops-mp-'))
    tempDirs.push(dir)
    const filePath = join(dir, 'site_capture.pyccdcase')
    const payload = Buffer.from('PYCCDCASE-PAYLOAD-12345', 'utf8')
    writeFileSync(filePath, payload)

    let uploadedBuf = Buffer.alloc(0)
    let hbBody: Record<string, unknown> = {}
    const ticketToken = 'tk_up_' + 'c'.repeat(32)

    const baseUrl = await startTServer((req, bodyBuf, res) => {
      const u = new URL(req.url ?? '/', 'http://127.0.0.1')
      if (req.method === 'POST' && u.pathname === '/personal-assistant/center/v1/org/work-orders/WO-20261215-010/transfers/upload-ticket') {
        res.writeHead(200, { 'Content-Type': 'application/json' })
        res.end(JSON.stringify({
          ok: true,
          transfer_id: 'tf-mp1',
          upload_id: 'up-mp1',
          status: 'open',
          upload_url: `${baseUrl}/transfers/up/${ticketToken}`,
        }))
        return
      }
      if (req.method === 'PUT' && u.pathname === `/personal-assistant/center/v1/transfers/up/${ticketToken}`) {
        uploadedBuf = Buffer.concat([uploadedBuf, bodyBuf])
        res.writeHead(200, { 'Content-Type': 'application/json' })
        res.end(JSON.stringify({ ok: true, status: 'completed', transfer_id: 'tf-mp1', upload_id: 'up-mp1', batch_id: 'fb-mp1' }))
        return
      }
      if (req.method === 'POST' && u.pathname === '/personal-assistant/center/v1/org/heartbeat') {
        hbBody = JSON.parse(bodyBuf.toString('utf8')) as Record<string, unknown>
        res.writeHead(200, { 'Content-Type': 'application/json' })
        res.end(JSON.stringify({ ok: true }))
        return
      }
      res.writeHead(404)
      res.end('{}')
    })

    const client = new OpsApiClient({
      baseUrl,
      token: 't_worker_mp_tok',
      envScope: 'prod',
      analysisHost: 'AG-07',
    })

    const upRes = await client.uploadWorkOrderFileMultipart('WO-20261215-010', filePath, {
      note: '现场打包',
      category: 'agent_artifact',
      postToChat: true,
      runId: 'run-mp-1',
    })
    expect(upRes.ok).toBe(true)
    expect(uploadedBuf.equals(payload)).toBe(true)

    await client.reportHeartbeat('run-mp-1', {
      activity_state: 'working',
      upload_progress: {
        filename: 'line_scan_1p3g.tiff',
        uploaded_bytes: 681574400,
        total_bytes: 1395864371,
        speed_bps: 26214400,
        phase: 'uploading',
      },
    })
    expect(hbBody.upload_progress).toEqual({
      filename: 'line_scan_1p3g.tiff',
      uploaded_bytes: 681574400,
      total_bytes: 1395864371,
      speed_bps: 26214400,
      phase: 'uploading',
    })
  })
})
