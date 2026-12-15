/** Task 3 tests: OpsApiClient REST, SSE env_scope guard, F2 HTTPS+prod guard, and native /bots/ws handshake. */
import { createHash } from 'node:crypto'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { createServer, type IncomingMessage, type Server } from 'node:http'
import type { Socket } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { OpsApiClient, OpsApiError, extractControlEvent, parseSseLines, type BotWsEvent } from '../src/ops/client.ts'

/** Minimal RFC6455 WebSocket server frame helper for zero-dependency localhost testing. */
function sendWsText(socket: Socket, text: string): void {
  const payload = Buffer.from(text, 'utf8')
  const header = payload.length < 126
    ? Buffer.from([0x81, payload.length])
    : Buffer.from([0x81, 126, (payload.length >> 8) & 0xff, payload.length & 0xff])
  socket.write(Buffer.concat([header, payload]))
}

function decodeWsFrames(buffer: Buffer): { messages: string[]; rest: Buffer } {
  const messages: string[] = []
  let offset = 0
  while (offset + 2 <= buffer.length) {
    const b0 = buffer[offset]!
    const b1 = buffer[offset + 1]!
    const opcode = b0 & 0x0f
    const masked = (b1 & 0x80) !== 0
    let len = b1 & 0x7f
    let pos = offset + 2
    if (len === 126) {
      if (pos + 2 > buffer.length) break
      len = buffer.readUInt16BE(pos); pos += 2
    } else if (len === 127) {
      if (pos + 8 > buffer.length) break
      len = Number(buffer.readBigUInt64BE(pos)); pos += 8
    }
    const maskBytes = masked ? 4 : 0
    if (pos + maskBytes + len > buffer.length) break
    let data = buffer.subarray(pos + maskBytes, pos + maskBytes + len)
    if (masked) {
      const mask = buffer.subarray(pos, pos + 4)
      const unmasked = Buffer.allocUnsafe(len)
      for (let i = 0; i < len; i++) unmasked[i] = data[i]! ^ mask[i % 4]!
      data = unmasked
    }
    offset = pos + maskBytes + len
    if (opcode === 0x1) messages.push(data.toString('utf8'))
  }
  return { messages, rest: buffer.subarray(offset) }
}

describe('OpsApiClient REST, SSE, F2 guards, and /bots/ws', () => {
  const servers: Server[] = []
  const sockets: Socket[] = []
  const tempDirs: string[] = []
  afterEach(async () => {
    for (const sock of sockets.splice(0)) sock.destroy()
    for (const s of servers.splice(0)) {
      s.closeAllConnections?.()
      await new Promise<void>(resolve => s.close(() => resolve()))
    }
    for (const d of tempDirs.splice(0)) rmSync(d, { recursive: true, force: true })
  })

  async function startServer(
    onRequest: (req: IncomingMessage, body: string, res: import('node:http').ServerResponse) => void,
    onWsUpgrade?: (socket: Socket) => void,
  ): Promise<string> {
    const srv = createServer((req, res) => {
      const chunks: Buffer[] = []
      req.on('data', c => chunks.push(c as Buffer))
      req.on('end', () => onRequest(req, Buffer.concat(chunks).toString('utf8'), res))
    })
    if (onWsUpgrade) {
      srv.on('upgrade', (req, socket) => {
        const wsKey = req.headers['sec-websocket-key']
        const accept = createHash('sha1').update(`${wsKey}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`).digest('base64')
        socket.write(
          'HTTP/1.1 101 Switching Protocols\r\n'
          + 'Upgrade: websocket\r\n'
          + 'Connection: Upgrade\r\n'
          + `Sec-WebSocket-Accept: ${accept}\r\n\r\n`,
        )
        sockets.push(socket as Socket)
        onWsUpgrade(socket as Socket)
      })
    }
    servers.push(srv)
    await new Promise<void>(resolve => srv.listen(0, '127.0.0.1', () => resolve()))
    const addr = srv.address() as { port: number }
    return `http://127.0.0.1:${addr.port}/machine-hub/v2`
  }

  it('sends X-Bot-Token & X-Ops-Agent-Kit headers and parses structured OpsApiError', async () => {
    const seenHeaders: Record<string, string | string[] | undefined>[] = []
    const baseUrl = await startServer((req, _body, res) => {
      seenHeaders.push(req.headers)
      if (req.url === '/machine-hub/v2/me') {
        res.writeHead(200, { 'content-type': 'application/json' })
        res.end(JSON.stringify({ ok: true, actor_id: 'bot:resolver', actor_type: 'bot' }))
        return
      }
      res.writeHead(409, { 'content-type': 'application/json' })
      res.end(JSON.stringify({ detail: { code: 'version_conflict', message: '版本冲突' } }))
    })
    const client = new OpsApiClient({ baseUrl, token: 'opsbot_secret_abc', envScope: 'demo', analysisHost: 'AG-07' })
    const me = await client.whoami()
    expect(me.actor_id).toBe('bot:resolver')
    expect(seenHeaders[0]!['x-bot-token']).toBe('opsbot_secret_abc')
    expect(seenHeaders[0]!['x-ops-agent-kit']).toBe('2')

    await expect(client.getWorkOrder('WO-1')).rejects.toMatchObject({
      status: 409,
      code: 'version_conflict',
      rawMessage: '版本冲突',
    } satisfies Partial<OpsApiError>)
  })

  it('parses canonical SSE frames and fails closed on env_scope mismatch (Review Focus #2)', async () => {
    const frames = parseSseLines([
      ': heartbeat\n',
      'id: 42\n',
      'event: agent.pause\n',
      'data: {"id":42,"hub_instance_id":"hub-1","event":"agent.pause","env_scope":"prod","data":{"work_order_id":"WO-9","run_id":"run-1","command_id":"cmd-9","division_version":2}}\n\n',
    ], 'prod')
    expect(frames).toHaveLength(1)
    const flat = extractControlEvent(frames[0]!)
    expect(flat.seqId).toBe(42)
    expect(flat.event).toBe('agent.pause')
    expect(flat.workOrderId).toBe('WO-9')
    expect(flat.commandId).toBe('cmd-9')
    expect(flat.divisionVersion).toBe(2)

    expect(() => parseSseLines([
      'id: 43\n',
      'event: agent.pause\n',
      'data: {"id":43,"event":"agent.pause","env_scope":"demo","data":{"work_order_id":"WO-DEMO-1"}}\n\n',
    ], 'prod')).toThrowError(OpsApiError)
  })

  it('blocks F2 calls on http:// or demo env_scope before touching network (Review Focus #2)', async () => {
    let calls = 0
    const baseUrl = await startServer((_req, _body, res) => {
      calls++
      res.writeHead(200, { 'content-type': 'application/json' })
      res.end(JSON.stringify({ ok: true }))
    })
    const httpProd = new OpsApiClient({ baseUrl, token: 'opsworker_abc', envScope: 'prod', analysisHost: 'AG-07' })
    await expect(httpProd.callF2('access', { work_order_id: 'WO-1', run_id: 'r1', division_version: 1 }))
      .rejects.toMatchObject({ code: 'secure_production_transport_required' })

    const httpsDemo = new OpsApiClient({
      baseUrl: 'https://127.0.0.1:9443/machine-hub/v2',
      token: 'opsworker_abc',
      envScope: 'demo',
      analysisHost: 'AG-07',
    })
    await expect(httpsDemo.callF2('access', { work_order_id: 'WO-1', run_id: 'r1', division_version: 1 }))
      .rejects.toMatchObject({ code: 'secure_production_transport_required' })
    expect(calls).toBe(0)
  })

  it('connects to /bots/ws via native WebSocket, authenticates, answers ping, and receives pushed events', async () => {
    const receivedFrames: Record<string, unknown>[] = []
    const baseUrl = await startServer(
      (_req, _body, res) => { res.writeHead(404); res.end() },
      (socket) => {
        let buf: Buffer = Buffer.alloc(0)
        socket.on('data', (chunk) => {
          buf = Buffer.concat([buf, chunk as Buffer])
          const decoded = decodeWsFrames(buf)
          buf = decoded.rest
          for (const raw of decoded.messages) {
            const msg = JSON.parse(raw) as Record<string, unknown>
            receivedFrames.push(msg)
            if (msg.type === 'auth') {
              sendWsText(socket, JSON.stringify({ type: 'auth_ok', bot_id: 'bot:resolver', display_name: 'DSH SuperAgent' }))
              sendWsText(socket, JSON.stringify({ type: 'ping', ts: '2026-12-14T08:00:00Z' }))
            } else if (msg.type === 'pong') {
              sendWsText(socket, JSON.stringify({
                type: 'event',
                event_id: 77,
                event: 'work_order.archive_knowledge_summary',
                sandbox: false,
                data: { work_order_id: 'WO-20261214-099', job_id: 'arc-77' },
              }))
            }
          }
        })
      },
    )

    const client = new OpsApiClient({ baseUrl, token: 'opsbot_ws_test_123456', envScope: 'prod', analysisHost: 'AG-07' })
    const ac = new AbortController()
    const events: BotWsEvent[] = []
    let authedBot = ''

    const done = client.connectBotWs(10, ac.signal, {
      onAuthOk: info => { authedBot = info.botId },
      onEvent: ev => {
        events.push(ev)
        ac.abort()
      },
    })
    await done

    expect(authedBot).toBe('bot:resolver')
    expect(receivedFrames[0]).toEqual({ type: 'auth', token: 'opsbot_ws_test_123456', last_event_id: 10 })
    expect(receivedFrames.some(f => f.type === 'pong')).toBe(true)
    expect(events).toHaveLength(1)
    expect(events[0]!.eventId).toBe(77)
    expect(events[0]!.event).toBe('work_order.archive_knowledge_summary')
    expect(events[0]!.data.work_order_id).toBe('WO-20261214-099')
  })

  it('streams Channel A chunked uploads over real HTTP with retry, Content-Range, and SHA-256 verification', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-ops-chunk-'))
    tempDirs.push(dir)
    const rawBytes = Buffer.alloc(2500)
    for (let i = 0; i < rawBytes.length; i++) rawBytes[i] = (i * 37 + 13) & 0xff
    const expectedSha = createHash('sha256').update(rawBytes).digest('hex')
    const filePath = join(dir, 'line_scan_raw.tiff')
    writeFileSync(filePath, rawBytes)

    let initBody: Record<string, unknown> = {}
    let completeBody: Record<string, unknown> = {}
    let part2Attempts = 0
    let cancelCalled = false
    const partRanges: string[] = []
    const receivedChunks = new Map<number, Buffer>()

    const srv = createServer((req, res) => {
      const bufs: Buffer[] = []
      req.on('data', c => bufs.push(c as Buffer))
      req.on('end', () => {
        const bodyBuf = Buffer.concat(bufs)
        const u = new URL(req.url ?? '/', 'http://127.0.0.1')
        if (req.method === 'POST' && u.pathname.endsWith('/uploads/init')) {
          initBody = JSON.parse(bodyBuf.toString('utf8')) as Record<string, unknown>
          res.writeHead(201, { 'Content-Type': 'application/json' })
          res.end(JSON.stringify({ ok: true, upload_id: 'up-001', chunk_bytes: 1024 }))
          return
        }
        if (req.method === 'PUT' && u.pathname.endsWith('/uploads/up-001/part')) {
          const offset = Number(u.searchParams.get('offset') ?? '-1')
          partRanges.push(String(req.headers['content-range'] ?? ''))
          if (offset === 1024 && part2Attempts === 0) {
            part2Attempts++
            res.writeHead(502, { 'Content-Type': 'application/json' })
            res.end(JSON.stringify({ detail: { code: 'upstream_timeout', message: 'transient 502' } }))
            return
          }
          if (offset === 1024) part2Attempts++
          receivedChunks.set(offset, bodyBuf)
          res.writeHead(200, { 'Content-Type': 'application/json' })
          res.end(JSON.stringify({ ok: true, offset, received_bytes: bodyBuf.length }))
          return
        }
        if (req.method === 'POST' && u.pathname.endsWith('/uploads/up-001/complete')) {
          completeBody = JSON.parse(bodyBuf.toString('utf8')) as Record<string, unknown>
          res.writeHead(201, { 'Content-Type': 'application/json' })
          res.end(JSON.stringify({ ok: true, upload_id: 'up-001', batch: { batch_id: 'fb-up1' }, message: { seq: 15 } }))
          return
        }
        if (req.method === 'DELETE' && u.pathname.endsWith('/uploads/up-001')) {
          cancelCalled = true
          res.writeHead(200, { 'Content-Type': 'application/json' })
          res.end(JSON.stringify({ ok: true }))
          return
        }
        res.writeHead(404)
        res.end('{}')
      })
    })
    servers.push(srv)
    await new Promise<void>(resolve => srv.listen(0, '127.0.0.1', () => resolve()))
    const addr = srv.address() as { port: number }

    const client = new OpsApiClient({
      baseUrl: `http://127.0.0.1:${addr.port}`,
      token: 'opsworker_chunk_tok',
      envScope: 'prod',
      analysisHost: 'AG-07',
    })

    const res = await client.uploadArtifact('run-chunk-1', filePath, {
      workOrderId: 'WO-20261215-010',
      note: '1.3G 线扫原图分片测试',
      compareLabel: 'line_scan_raw',
      smallBase64LimitBytes: 1024,
      chunkBytes: 1024,
    })

    expect(initBody).toMatchObject({
      filename: 'line_scan_raw.tiff',
      total_bytes: 2500,
      mime_type: 'image/tiff',
      artifact_role: 'file',
      post_to_chat: true,
      run_id: 'run-chunk-1',
    })
    expect(part2Attempts).toBe(2)
    expect(partRanges).toEqual([
      'bytes 0-1023/2500',
      'bytes 1024-2047/2500',
      'bytes 1024-2047/2500',
      'bytes 2048-2499/2500',
    ])
    const reassembled = Buffer.concat([
      receivedChunks.get(0)!,
      receivedChunks.get(1024)!,
      receivedChunks.get(2048)!,
    ])
    expect(reassembled.equals(rawBytes)).toBe(true)
    expect(completeBody.expected_sha256).toBe(expectedSha)
    expect(completeBody.post_to_chat).toBe(true)
    expect(cancelCalled).toBe(false)
    expect(res).toMatchObject({ ok: true, upload_channel: 'chunked', total_bytes: 2500, sha256: expectedSha })
  })

  it('aborts Channel A immediately without retry on 409 control_halted and invokes DELETE cancel cleanup', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-ops-halt-'))
    tempDirs.push(dir)
    const filePath = join(dir, 'bundle.pyccdcase')
    writeFileSync(filePath, Buffer.alloc(2500, 0x42))

    let part1Hits = 0
    let completeCalled = false
    let cancelCalled = false

    const srv = createServer((req, res) => {
      const bufs: Buffer[] = []
      req.on('data', c => bufs.push(c as Buffer))
      req.on('end', () => {
        const u = new URL(req.url ?? '/', 'http://127.0.0.1')
        if (req.method === 'POST' && u.pathname.endsWith('/uploads/init')) {
          res.writeHead(201, { 'Content-Type': 'application/json' })
          res.end(JSON.stringify({ ok: true, upload_id: 'up-halt', chunk_bytes: 1024 }))
          return
        }
        if (req.method === 'PUT' && u.pathname.endsWith('/uploads/up-halt/part')) {
          const offset = Number(u.searchParams.get('offset') ?? '-1')
          if (offset === 0) {
            res.writeHead(200, { 'Content-Type': 'application/json' })
            res.end(JSON.stringify({ ok: true }))
            return
          }
          part1Hits++
          res.writeHead(409, { 'Content-Type': 'application/json' })
          res.end(JSON.stringify({ detail: { code: 'control_halted', message: 'run paused by engineer' } }))
          return
        }
        if (req.method === 'POST' && u.pathname.endsWith('/uploads/up-halt/complete')) {
          completeCalled = true
          res.writeHead(201, { 'Content-Type': 'application/json' })
          res.end(JSON.stringify({ ok: true }))
          return
        }
        if (req.method === 'DELETE' && u.pathname.endsWith('/uploads/up-halt')) {
          cancelCalled = true
          res.writeHead(200, { 'Content-Type': 'application/json' })
          res.end(JSON.stringify({ ok: true }))
          return
        }
        res.writeHead(404)
        res.end('{}')
      })
    })
    servers.push(srv)
    await new Promise<void>(resolve => srv.listen(0, '127.0.0.1', () => resolve()))
    const addr = srv.address() as { port: number }

    const client = new OpsApiClient({
      baseUrl: `http://127.0.0.1:${addr.port}`,
      token: 'opsworker_halt_tok',
      envScope: 'prod',
      analysisHost: 'AG-07',
    })

    await expect(client.uploadArtifact('run-halt-1', filePath, {
      workOrderId: 'WO-20261215-010',
      smallBase64LimitBytes: 1024,
      chunkBytes: 1024,
      maxPartRetries: 3,
    })).rejects.toMatchObject({ status: 409, code: 'control_halted' })

    expect(part1Hits).toBe(1)
    expect(completeCalled).toBe(false)
    expect(cancelCalled).toBe(true)
  })

  it('supports Channel B multipart file upload and heartbeat upload_progress payload', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-ops-mp-'))
    tempDirs.push(dir)
    const filePath = join(dir, 'site_capture.pyccdcase')
    writeFileSync(filePath, Buffer.from('PYCCDCASE-PAYLOAD-12345', 'utf8'))

    let multipartContentType = ''
    let multipartRaw = ''
    let hbBody: Record<string, unknown> = {}

    const baseUrl = await startServer((req, body, res) => {
      if (req.method === 'POST' && req.url?.endsWith('/v3/work-orders/WO-20261215-010/files')) {
        multipartContentType = String(req.headers['content-type'] ?? '')
        multipartRaw = body
        res.writeHead(201, { 'Content-Type': 'application/json' })
        res.end(JSON.stringify({ ok: true, batch: { batch_id: 'fb-mp1' } }))
        return
      }
      if (req.method === 'POST' && req.url?.endsWith('/v3/agent/runs/run-mp-1/heartbeat')) {
        hbBody = JSON.parse(body) as Record<string, unknown>
        res.writeHead(200, { 'Content-Type': 'application/json' })
        res.end(JSON.stringify({ ok: true }))
        return
      }
      res.writeHead(404)
      res.end('{}')
    })

    const client = new OpsApiClient({
      baseUrl,
      token: 'opsworker_mp_tok',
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
    expect(multipartContentType).toContain('multipart/form-data')
    expect(multipartRaw).toContain('filename="site_capture.pyccdcase"')
    expect(multipartRaw).toContain('PYCCDCASE-PAYLOAD-12345')
    expect(multipartRaw).toContain('name="post_to_chat"')
    expect(multipartRaw).toContain('name="run_id"')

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
