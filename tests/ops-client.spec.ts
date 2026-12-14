/** Task 3 tests: OpsApiClient REST, SSE env_scope guard, F2 HTTPS+prod guard, and native /bots/ws handshake. */
import { createHash } from 'node:crypto'
import { createServer, type IncomingMessage, type Server } from 'node:http'
import type { Socket } from 'node:net'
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
  afterEach(async () => {
    for (const sock of sockets.splice(0)) sock.destroy()
    for (const s of servers.splice(0)) {
      s.closeAllConnections?.()
      await new Promise<void>(resolve => s.close(() => resolve()))
    }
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
})
