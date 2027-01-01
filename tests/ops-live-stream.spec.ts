/**
 * Comprehensive verification suite for CM-016 / `dsh-live-stream/1` (Role D `provider="dsh-worker"`):
 * 1. Loopback-only (`127.0.0.1`) HTTP read-only `GET` server, atomic `dsh-worker.json` declaration & cleanup
 * 2. Zero-subscriber zero-traffic & zero-disk-write invariant
 * 3. Read-only `host_machine_uuid` resolution (`env` / `ops-bridge` files / loopback `/api/v1/identity`)
 * 4. Offline `node:crypto` HS256 JWT verification matrix (`401` / `403` / `404`, key rotation, Router/cross-WO isolation)
 * 5. Idle/standby Worker `stream.hello (session_state="idle")` + `stream.heartbeat` (zero consent popups)
 * 6. Full 11-event SSE envelope schema (`stream.hello` .. `stream.heartbeat`) & streaming/fallback deduplication
 * 7. Delta coalescing (100ms / 1 KiB), `<= 16 KiB` frame cap, and base64 image stripping
 * 8. Mandatory secret/token/JWT/PEM/cookie/header redaction across all fields
 * 9. Pure in-memory bounded ring buffer (`<= 300` events & `<= 512 KiB`) + `after_seq` / `replay`
 * 10. Disconnect cleanup (`<= 1s`), Worker halt cutoff, and non-blocking slow-consumer cutoff
 * 11. `OpsApiClient`, `resolveOpsDeployment`, `Sessions`, and `OpsWorkOrderController` integration (zero key persistence/logging)
 * 12. Real Python T (`personal-assistant/agent_hub/stream_grant.py`) <-> Node.js `DshLiveStreamService` E2E interop
 */
import { createHmac } from 'node:crypto'
import { execFileSync } from 'node:child_process'
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { createServer, request as httpRequest, type IncomingMessage, type ServerResponse } from 'node:http'
import { connect as netConnect } from 'node:net'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { resolveOpsDeployment, type Machine } from '../src/deployment.ts'
import { Sessions } from '../src/app/sessions.ts'
import { Store } from '../src/app/store.ts'
import { Engine, type Policy, type SourceScope } from '../src/core/index.ts'
import { extractControlEvent, OpsApiClient } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager, leaseKeyOf } from '../src/ops/leases.ts'
import {
  DEFAULT_CLOCK_SKEW_SEC,
  DshLiveStreamService,
  enforceFrameSizeCap,
  LIVE_STREAM_BASE_PATH,
  LIVE_STREAM_ISSUER,
  LIVE_STREAM_PROTOCOL,
  LIVE_STREAM_PROVIDER,
  LIVE_STREAM_PROVIDER_SCHEMA,
  LIVE_STREAM_SCOPE,
  LIVE_STREAM_SERVICE,
  MAX_CLOCK_SKEW_SEC,
  MAX_GRANT_TTL_SEC,
  makeAgentStreamKey,
  makeRoamStreamKey,
  makeWorkerStreamKey,
  parseAgentStreamKey,
  parseRoamStreamKey,
  parseWorkerStreamKey,
  redactLiveStreamText,
  resolveHostMachineUuid,
  resolveStreamProviderDir,
  verifyStreamGrantToken,
  type LiveStreamEnvelope,
  type ResolvedAgentStreamTarget,
  type ResolvedWorkerStreamTarget,
  type StreamVerifyKeyBundle,
} from '../src/ops/live-stream.ts'
import { RoamRunner, roamSessionId } from '../src/ops/roam.ts'
import { WorkerPoolManager } from '../src/ops/worker-pool.ts'
import { OpsWorkOrderController } from '../src/sources/ops.ts'

function b64uJson(obj: unknown): string {
  return Buffer.from(JSON.stringify(obj), 'utf8').toString('base64url')
}

function signTestJwt(
  keyBuf: Buffer,
  kid: string,
  claims: Record<string, unknown>,
  headerOverride: Record<string, unknown> = {},
): string {
  const header = { alg: 'HS256', typ: 'DSH-STREAM', kid, ...headerOverride }
  const h = b64uJson(header)
  const p = b64uJson(claims)
  const sig = createHmac('sha256', keyBuf).update(`${h}.${p}`).digest('base64url')
  return `${h}.${p}.${sig}`
}

function makeDefaultClaims(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  const nowSec = Math.floor(Date.now() / 1000)
  const woId = String(overrides.work_order_id ?? 'WO-20261224-004')
  const actorId = String(overrides.actor_id ?? `worker:${woId}:W1`)
  return {
    v: 1,
    iss: LIVE_STREAM_ISSUER,
    aud: LIVE_STREAM_PROTOCOL,
    env_scope: 'prod',
    scope: LIVE_STREAM_SCOPE,
    jti: 'stg_test_001',
    iat: nowSec,
    exp: nowSec + 300,
    provider: LIVE_STREAM_PROVIDER,
    target_kind: 'worker',
    host_machine_uuid: 'host-uuid-d-001',
    work_order_id: woId,
    actor_id: actorId,
    agent_id: 'agent_w1',
    instance_id: 'inst_w1',
    run_id: 'run_w1',
    stream_key: makeWorkerStreamKey(woId, actorId),
    viewer_role: 'engineer',
    stream_session_id: 'st_sess_001',
    ...overrides,
  }
}

interface ParsedSseEvent {
  id: string
  event: string
  rawData: string
  data: LiveStreamEnvelope
}

class LiveSseTestClient {
  readonly events: ParsedSseEvent[] = []
  statusCode = 0
  headers: Record<string, string | string[] | undefined> = {}
  closed = false
  private req?: ReturnType<typeof httpRequest>
  private res?: IncomingMessage
  private buffer = ''
  private waiters: Array<() => void> = []

  async connect(opts: {
    port: number
    path: string
    token?: string
    headers?: Record<string, string>
  }): Promise<{ statusCode: number; headers: Record<string, string | string[] | undefined>; bodyText?: string }> {
    return new Promise((resolveConn, rejectConn) => {
      const req = httpRequest({
        hostname: '127.0.0.1',
        port: opts.port,
        path: opts.path,
        method: 'GET',
        headers: {
          Accept: 'text/event-stream',
          ...(opts.token ? { Authorization: `Bearer ${opts.token}` } : {}),
          ...(opts.headers ?? {}),
        },
      }, res => {
        this.res = res
        this.statusCode = res.statusCode ?? 0
        this.headers = res.headers
        if (this.statusCode !== 200) {
          const chunks: Buffer[] = []
          res.on('data', c => chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c)))
          res.on('end', () => {
            this.closed = true
            this.notify()
            resolveConn({
              statusCode: this.statusCode,
              headers: this.headers,
              bodyText: Buffer.concat(chunks).toString('utf8'),
            })
          })
          return
        }
        res.setEncoding('utf8')
        res.on('data', chunk => {
          this.buffer += chunk
          this.drainFrames()
        })
        res.on('end', () => {
          this.closed = true
          this.notify()
        })
        res.on('close', () => {
          this.closed = true
          this.notify()
        })
        resolveConn({ statusCode: this.statusCode, headers: this.headers })
      })
      this.req = req
      req.on('error', err => {
        if (!this.statusCode) rejectConn(err)
        else {
          this.closed = true
          this.notify()
        }
      })
      req.end()
    })
  }

  private drainFrames(): void {
    while (true) {
      const idx = this.buffer.indexOf('\n\n')
      if (idx < 0) break
      const block = this.buffer.slice(0, idx)
      this.buffer = this.buffer.slice(idx + 2)
      let id = ''
      let event = ''
      const dataLines: string[] = []
      for (const line of block.split(/\r?\n/)) {
        if (line.startsWith('id:')) id = line.slice(3).trim()
        else if (line.startsWith('event:')) event = line.slice(6).trim()
        else if (line.startsWith('data:')) dataLines.push(line.slice(5).trim())
      }
      if (dataLines.length > 0) {
        const rawData = dataLines.join('\n')
        const data = JSON.parse(rawData) as LiveStreamEnvelope
        this.events.push({ id, event, rawData, data })
        this.notify()
      }
    }
  }

  private notify(): void {
    const list = this.waiters.splice(0)
    for (const fn of list) fn()
  }

  async waitFor(predicate: () => boolean, timeoutMs = 4000): Promise<void> {
    if (predicate()) return
    await new Promise<void>((resolveWait, rejectWait) => {
      const timer = setTimeout(() => {
        rejectWait(new Error(`Timed out after ${timeoutMs}ms waiting for SSE condition (events=${this.events.map(e => e.event).join(',')})`))
      }, timeoutMs)
      const check = () => {
        if (predicate()) {
          clearTimeout(timer)
          resolveWait()
        } else {
          this.waiters.push(check)
        }
      }
      this.waiters.push(check)
    })
  }

  close(): void {
    this.closed = true
    try { this.res?.destroy() } catch { /* ignore */ }
    try { this.req?.destroy() } catch { /* ignore */ }
    this.notify()
  }
}

async function waitUntil(predicate: () => boolean, timeoutMs = 2000, stepMs = 15): Promise<void> {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    if (predicate()) return
    await new Promise(r => setTimeout(r, stepMs))
  }
  if (!predicate()) throw new Error(`Condition did not become true within ${timeoutMs}ms`)
}

describe('CM-016 dsh-live-stream/1 (Role D SuperAgent Worker read-only SSE service)', () => {
  const cleanups: Array<() => Promise<void> | void> = []

  afterEach(async () => {
    while (cleanups.length > 0) {
      await Promise.resolve(cleanups.pop()!()).catch(() => {})
    }
  })

  function makeTestService(overrides: {
    targets?: Map<string, ResolvedWorkerStreamTarget>
    keyBuf?: Buffer
    kid?: string
    hostUuid?: string
    providerDir?: string
    skipProviderFile?: boolean
    fetchVerifyKeys?: (hostUuid: string, signal?: AbortSignal) => Promise<StreamVerifyKeyBundle | undefined>
    envScope?: string
    deltaCoalesceMs?: number
    deltaFlushBytes?: number
    maxFrameBytes?: number
    maxRingEvents?: number
    maxRingBytes?: number
    heartbeatIntervalMs?: number
    slowConsumerMaxQueueBytes?: number
    slowConsumerMaxBlockMs?: number
    unknownKidRefreshCooldownMs?: number
    roamRetentionMs?: number
    nowMs?: () => number
    logger?: { info?: (msg: string, ...args: unknown[]) => void; warn?: (msg: string, ...args: unknown[]) => void }
  } = {}) {
    const hostUuid = overrides.hostUuid ?? 'host-uuid-d-001'
    const kid = overrides.kid ?? 'sk_20261224_a'
    const keyBuf = overrides.keyBuf ?? Buffer.from('0123456789abcdef0123456789abcdef', 'utf8')
    const defaultWo = 'WO-20261224-004'
    const defaultActor = `worker:${defaultWo}:W1`
    const defaultStreamKey = makeWorkerStreamKey(defaultWo, defaultActor)
    const targets = overrides.targets ?? new Map<string, ResolvedWorkerStreamTarget>([
      [defaultStreamKey, {
        streamKey: defaultStreamKey,
        workOrderId: defaultWo,
        actorId: defaultActor,
        ticketId: 'tk_wo4_w1',
        sessionId: 'worker-tk_wo4_w1',
        runId: 'run_w1',
        instanceId: 'inst_w1',
        status: 'active',
        running: true,
      }],
    ])

    const service: DshLiveStreamService = new DshLiveStreamService({
      resolveWorkerByStreamKey: sk => targets.get(sk),
      resolveWorkerByTicketId: tid => {
        for (const t of targets.values()) {
          if (t.ticketId === tid) return t
        }
        return undefined
      },
      fetchVerifyKeys: overrides.fetchVerifyKeys,
      envScope: () => overrides.envScope ?? 'prod',
      hostMachineUuid: hostUuid,
      providerDir: overrides.providerDir,
      skipProviderFile: overrides.skipProviderFile ?? (overrides.providerDir === undefined),
      allowLoopbackIdentityProbe: false,
      deltaCoalesceMs: overrides.deltaCoalesceMs ?? 40,
      deltaFlushBytes: overrides.deltaFlushBytes,
      maxFrameBytes: overrides.maxFrameBytes,
      maxRingEvents: overrides.maxRingEvents,
      maxRingBytes: overrides.maxRingBytes,
      heartbeatIntervalMs: overrides.heartbeatIntervalMs ?? 5_000,
      slowConsumerMaxQueueBytes: overrides.slowConsumerMaxQueueBytes,
      slowConsumerMaxBlockMs: overrides.slowConsumerMaxBlockMs,
      unknownKidRefreshCooldownMs: overrides.unknownKidRefreshCooldownMs ?? 0,
      roamRetentionMs: overrides.roamRetentionMs,
      nowMs: overrides.nowMs,
      logger: overrides.logger,
    })

    service.applyVerifyKeyBundle({
      ok: true,
      schema: 'dsh-stream-verify-keys/1',
      protocol: LIVE_STREAM_PROTOCOL,
      alg: 'HS256',
      env_scope: overrides.envScope ?? 'prod',
      provider: LIVE_STREAM_PROVIDER,
      host_machine_uuid: hostUuid,
      active_kid: kid,
      keys: [{ kid, kty: 'oct', alg: 'HS256', k: keyBuf.toString('base64url') }],
      clock_skew_sec: 30,
    })

    cleanups.push(() => service.stop())
    return { service, targets, hostUuid, kid, keyBuf, defaultWo, defaultActor, defaultStreamKey }
  }

  it('binds loopback 127.0.0.1, writes atomic dsh-worker.json, enforces read-only GET, and cleans up on stop', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-stream-prov-'))
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }))

    // Verify canonical provider directory resolution across platforms & env override
    expect(resolveStreamProviderDir({
      platform: 'win32',
      env: { ProgramData: 'C:\\ProgramData' },
    })).toBe(join('C:\\ProgramData', 'PyCCD', 'ops-bridge', 'runtime', 'stream-providers'))
    expect(resolveStreamProviderDir({
      platform: 'linux',
      homeDir: '/home/ops',
      env: {},
    })).toBe(join('/home/ops', '.pyccd', 'ops-bridge', 'runtime', 'stream-providers'))
    expect(resolveStreamProviderDir({
      env: { OPS_STREAM_PROVIDER_DIR: dir },
    })).toBe(resolve(dir))

    const { service } = makeTestService({ providerDir: dir, skipProviderFile: false })
    const started = await service.start()
    expect(started.host).toBe('127.0.0.1')
    expect(started.port).toBeGreaterThan(0)
    expect(started.providerFile).toBe(join(dir, 'dsh-worker.json'))
    expect(existsSync(started.providerFile)).toBe(true)

    const decl = JSON.parse(readFileSync(started.providerFile, 'utf8')) as Record<string, unknown>
    expect(decl).toMatchObject({
      schema: LIVE_STREAM_PROVIDER_SCHEMA,
      service: LIVE_STREAM_SERVICE,
      provider: LIVE_STREAM_PROVIDER,
      host: '127.0.0.1',
      port: started.port,
      pid: process.pid,
      base_path: LIVE_STREAM_BASE_PATH,
    })
    expect(typeof decl.started_at).toBe('string')

    // GET /dsh-stream/v1/health
    const healthResp = await fetch(`http://127.0.0.1:${started.port}/dsh-stream/v1/health`)
    expect(healthResp.status).toBe(200)
    expect(await healthResp.json()).toEqual({
      ok: true,
      protocol: LIVE_STREAM_PROTOCOL,
      provider: LIVE_STREAM_PROVIDER,
      active_subscribers: 0,
    })

    // Non-GET methods strictly rejected with 405
    for (const method of ['POST', 'PUT', 'DELETE', 'PATCH']) {
      const r = await fetch(`http://127.0.0.1:${started.port}/dsh-stream/v1/health`, { method })
      expect(r.status).toBe(405)
      expect(r.headers.get('allow')).toBe('GET')
    }

    // Unknown paths rejected with 404
    const notFound = await fetch(`http://127.0.0.1:${started.port}/dsh-stream/v1/unknown`)
    expect(notFound.status).toBe(404)

    await service.stop()
    expect(existsSync(started.providerFile)).toBe(false)
  })

  it('produces zero disk writes and zero external traffic when active_subscribers === 0', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-stream-zero-'))
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }))
    const { service, defaultStreamKey } = makeTestService({ providerDir: dir, skipProviderFile: false, deltaCoalesceMs: 0 })
    const started = await service.start()

    service.recordSessionEvent('tk_wo4_w1', 'turn/start', { turn: 1 })
    for (let i = 0; i < 60; i++) {
      service.recordAssistantStreamFrame('tk_wo4_w1', {
        type: 'chunk',
        turn: 1,
        step: 1,
        chunk: { type: 'text-delta', index: 0, text: `line-${i}` },
      })
    }
    service.recordSessionEvent('tk_wo4_w1', 'turn/end', { turn: 1, reason: { kind: 'completed' } })

    expect(service.activeSubscriberCount()).toBe(0)
    expect(service.ringSnapshot(defaultStreamKey).length).toBeGreaterThan(0)
    // Only the provider declaration file exists in dir — zero SQLite/log/transcript files written
    expect(readdirSync(dir)).toEqual(['dsh-worker.json'])

    const healthResp = await fetch(`http://127.0.0.1:${started.port}/dsh-stream/v1/health`)
    const body = await healthResp.json() as Record<string, unknown>
    expect(body.active_subscribers).toBe(0)
  })

  it('resolves host_machine_uuid read-only from env, ops-bridge runtime/state files, and loopback identity API', async () => {
    // 1. Env override
    expect(await resolveHostMachineUuid({
      env: { OPS_HOST_MACHINE_UUID: 'uuid-from-env-01' },
      allowLoopbackProbe: false,
    })).toBe('uuid-from-env-01')

    // 2. ops-bridge runtime.json (`machine.machine_uuid`)
    const stateDir = mkdtempSync(join(tmpdir(), 'dsh-opsbridge-rt-'))
    cleanups.push(() => rmSync(stateDir, { recursive: true, force: true }))
    writeFileSync(join(stateDir, 'runtime.json'), JSON.stringify({
      machine: { machine_uuid: 'uuid-from-runtime-json' },
    }), 'utf8')
    expect(await resolveHostMachineUuid({
      env: { OPS_PLUGIN_STATE_DIR: stateDir },
      platform: 'linux',
      homeDir: join(stateDir, 'empty-home'),
      allowLoopbackProbe: false,
    })).toBe('uuid-from-runtime-json')

    // 3. ops-bridge state.json (`cached_machine_uuid`)
    rmSync(join(stateDir, 'runtime.json'))
    writeFileSync(join(stateDir, 'state.json'), JSON.stringify({
      cached_machine_uuid: 'uuid-from-state-json',
    }), 'utf8')
    expect(await resolveHostMachineUuid({
      env: { OPS_PLUGIN_STATE_DIR: stateDir },
      platform: 'linux',
      homeDir: join(stateDir, 'empty-home'),
      allowLoopbackProbe: false,
    })).toBe('uuid-from-state-json')

    // 4. Loopback GET http://127.0.0.1:<port>/api/v1/identity
    const idSrv = createServer((req, res) => {
      if (req.url === '/api/v1/identity') {
        res.writeHead(200, { 'content-type': 'application/json' })
        res.end(JSON.stringify({ ok: true, machine_uuid: 'uuid-from-loopback-api' }))
        return
      }
      res.writeHead(404).end()
    })
    await new Promise<void>(r => idSrv.listen(0, '127.0.0.1', () => r()))
    cleanups.push(() => new Promise<void>(r => idSrv.close(() => r())))
    const idPort = (idSrv.address() as { port: number }).port
    expect(await resolveHostMachineUuid({
      env: { OPS_MSGCENTER_PORT: String(idPort) },
      platform: 'linux',
      homeDir: join(stateDir, 'empty-home'),
      allowLoopbackProbe: true,
    })).toBe('uuid-from-loopback-api')
  })

  it('enforces offline HS256 JWT verification (401/403/404), key rotation refresh, and strict Router/cross-WO isolation', async () => {
    const keyV1 = Buffer.from('key-v1-secret-32-bytes-000000001', 'utf8')
    const keyV2 = Buffer.from('key-v2-secret-32-bytes-000000002', 'utf8')
    let fetchCalls = 0
    let serveV2 = false
    const { service, hostUuid, defaultStreamKey, defaultWo, defaultActor } = makeTestService({
      keyBuf: keyV1,
      kid: 'sk_v1',
      fetchVerifyKeys: async () => {
        fetchCalls++
        return {
          ok: true,
          schema: 'dsh-stream-verify-keys/1',
          alg: 'HS256',
          env_scope: 'prod',
          provider: LIVE_STREAM_PROVIDER,
          host_machine_uuid: hostUuid,
          active_kid: serveV2 ? 'sk_v2' : 'sk_v1',
          keys: serveV2
            ? [
              { kid: 'sk_v2', kty: 'oct', alg: 'HS256', k: keyV2.toString('base64url') },
              { kid: 'sk_v1', kty: 'oct', alg: 'HS256', k: keyV1.toString('base64url') },
            ]
            : [{ kid: 'sk_v1', kty: 'oct', alg: 'HS256', k: keyV1.toString('base64url') }],
          clock_skew_sec: 30,
        }
      },
    })
    const { port } = await service.start()
    const validPath = `${LIVE_STREAM_BASE_PATH}/sessions/${encodeURIComponent(defaultStreamKey)}/events`

    const checkStatus = async (path: string, token?: string) => {
      const c = new LiveSseTestClient()
      cleanups.push(() => c.close())
      const r = await c.connect({ port, path, token })
      c.close()
      return r
    }

    // 401: missing Bearer header
    expect((await checkStatus(validPath)).statusCode).toBe(401)
    // 401: malformed token
    expect((await checkStatus(validPath, 'not-a-jwt')).statusCode).toBe(401)
    // 401: wrong alg/typ
    expect((await checkStatus(validPath, signTestJwt(keyV1, 'sk_v1', makeDefaultClaims(), { alg: 'none' }))).statusCode).toBe(401)
    expect((await checkStatus(validPath, signTestJwt(keyV1, 'sk_v1', makeDefaultClaims(), { typ: 'JWT' }))).statusCode).toBe(401)
    // 401: wrong signature
    expect((await checkStatus(validPath, signTestJwt(Buffer.from('wrong-key-32-bytes-0000000000000'), 'sk_v1', makeDefaultClaims()))).statusCode).toBe(401)
    // 401: expired beyond 30s skew
    const nowSec = Math.floor(Date.now() / 1000)
    expect((await checkStatus(validPath, signTestJwt(keyV1, 'sk_v1', makeDefaultClaims({ iat: nowSec - 400, exp: nowSec - 100 })))).statusCode).toBe(401)
    // 401: TTL > MAX_GRANT_TTL_SEC (86400s)
    expect((await checkStatus(validPath, signTestJwt(keyV1, 'sk_v1', makeDefaultClaims({ iat: nowSec, exp: nowSec + MAX_GRANT_TTL_SEC + 1 })))).statusCode).toBe(401)
    // 401: unknown kid stays 401 if T does not have it
    expect((await checkStatus(validPath, signTestJwt(keyV2, 'sk_v2', makeDefaultClaims()))).statusCode).toBe(401)
    expect(fetchCalls).toBe(1)

    // Key rotation: T starts serving sk_v2 -> unknown kid triggers on-demand refresh and passes 200!
    serveV2 = true
    expect((await checkStatus(validPath, signTestJwt(keyV2, 'sk_v2', makeDefaultClaims()))).statusCode).toBe(200)
    expect(fetchCalls).toBe(2)

    // 403: wrong iss / aud / scope / provider / env_scope / host_machine_uuid
    expect((await checkStatus(validPath, signTestJwt(keyV2, 'sk_v2', makeDefaultClaims({ iss: 'other-issuer' })))).statusCode).toBe(403)
    expect((await checkStatus(validPath, signTestJwt(keyV2, 'sk_v2', makeDefaultClaims({ aud: 'other-aud' })))).statusCode).toBe(403)
    expect((await checkStatus(validPath, signTestJwt(keyV2, 'sk_v2', makeDefaultClaims({ scope: 'dsh.stream.write' })))).statusCode).toBe(403)
    expect((await checkStatus(validPath, signTestJwt(keyV2, 'sk_v2', makeDefaultClaims({ provider: 'dsh-machine-agent' })))).statusCode).toBe(403)
    expect((await checkStatus(validPath, signTestJwt(keyV2, 'sk_v2', makeDefaultClaims({ env_scope: 'demo' })))).statusCode).toBe(403)
    expect((await checkStatus(validPath, signTestJwt(keyV2, 'sk_v2', makeDefaultClaims({ host_machine_uuid: 'other-host-uuid' })))).statusCode).toBe(403)

    // 403: cross-WO stream_key or cross-WO work_order_id or mismatched actor_id/instance_id
    const otherWo = 'WO-20261224-999'
    const otherActor = `worker:${otherWo}:W1`
    const otherKey = makeWorkerStreamKey(otherWo, otherActor)
    expect((await checkStatus(validPath, signTestJwt(keyV2, 'sk_v2', makeDefaultClaims({
      work_order_id: otherWo,
      actor_id: otherActor,
      stream_key: otherKey,
    })))).statusCode).toBe(403)
    expect((await checkStatus(validPath, signTestJwt(keyV2, 'sk_v2', makeDefaultClaims({
      work_order_id: otherWo,
      stream_key: defaultStreamKey,
    })))).statusCode).toBe(403)
    expect((await checkStatus(validPath, signTestJwt(keyV2, 'sk_v2', makeDefaultClaims({
      instance_id: 'inst_wrong',
    })))).statusCode).toBe(403)

    // 403: Router / non-worker stream_key strictly forbidden
    const routerKey = 'router:orchestrator-master'
    expect((await checkStatus(
      `${LIVE_STREAM_BASE_PATH}/sessions/${encodeURIComponent(routerKey)}/events`,
      signTestJwt(keyV2, 'sk_v2', makeDefaultClaims({ stream_key: routerKey })),
    )).statusCode).toBe(403)

    // 404: valid Worker stream_key & claims, but target Worker does not exist / is stopped
    expect((await checkStatus(
      `${LIVE_STREAM_BASE_PATH}/sessions/${encodeURIComponent(otherKey)}/events`,
      signTestJwt(keyV2, 'sk_v2', makeDefaultClaims({
        work_order_id: otherWo,
        actor_id: otherActor,
        stream_key: otherKey,
      })),
    )).statusCode).toBe(404)

    // Sanity check helper unit assertions
    expect(parseWorkerStreamKey(defaultStreamKey)).toEqual({ workOrderId: defaultWo, actorId: defaultActor })
    expect(parseWorkerStreamKey('router:master')).toBeNull()
  })

  it('serves idle/standby Worker with stream.hello (session_state="idle") and periodic stream.heartbeat without consent popups', async () => {
    const woId = 'WO-20261224-IDLE'
    const actorId = `worker:${woId}:W1`
    const streamKey = makeWorkerStreamKey(woId, actorId)
    const targets = new Map<string, ResolvedWorkerStreamTarget>([
      [streamKey, {
        streamKey,
        workOrderId: woId,
        actorId,
        ticketId: 'tk_idle',
        sessionId: 'worker-tk_idle',
        status: 'active',
        running: false,
      }],
    ])
    const { service, keyBuf, kid } = makeTestService({ targets, heartbeatIntervalMs: 120 })
    const { port } = await service.start()

    const client = new LiveSseTestClient()
    cleanups.push(() => client.close())
    const token = signTestJwt(keyBuf, kid, makeDefaultClaims({
      work_order_id: woId,
      actor_id: actorId,
      instance_id: '',
      stream_key: streamKey,
      stream_session_id: 'st_idle_99',
    }))
    const res = await client.connect({
      port,
      path: `${LIVE_STREAM_BASE_PATH}/sessions/${encodeURIComponent(streamKey)}/events`,
      token,
    })
    expect(res.statusCode).toBe(200)
    expect(String(res.headers['content-type'])).toContain('text/event-stream')
    expect(String(res.headers['cache-control'])).toContain('no-cache')
    expect(String(res.headers['x-accel-buffering'])).toBe('no')

    await client.waitFor(() => client.events.some(e => e.event === 'stream.heartbeat'))
    const hello = client.events.find(e => e.event === 'stream.hello')!
    expect(hello.data).toMatchObject({
      v: 1,
      type: 'stream.hello',
      source: 'worker',
      work_order_id: woId,
      actor_id: actorId,
      replay: false,
      payload: {
        protocol: LIVE_STREAM_PROTOCOL,
        provider: LIVE_STREAM_PROVIDER,
        stream_key: streamKey,
        stream_session_id: 'st_idle_99',
        session_state: 'idle',
      },
    })
    const hb = client.events.find(e => e.event === 'stream.heartbeat')!
    expect(hb.data.payload).toMatchObject({
      session_state: 'idle',
      active_subscribers: 1,
    })
  })

  it('emits all 11 standard SSE event types with strict envelope fields and no stream/message duplication', async () => {
    const { service, keyBuf, kid, defaultStreamKey, defaultWo, defaultActor } = makeTestService({
      deltaCoalesceMs: 15,
      heartbeatIntervalMs: 120,
    })
    const { port } = await service.start()
    const client = new LiveSseTestClient()
    cleanups.push(() => client.close())
    const token = signTestJwt(keyBuf, kid, makeDefaultClaims())
    const res = await client.connect({
      port,
      path: `${LIVE_STREAM_BASE_PATH}/sessions/${encodeURIComponent(defaultStreamKey)}/events`,
      token,
    })
    expect(res.statusCode).toBe(200)
    await client.waitFor(() => client.events.some(e => e.event === 'stream.hello'))

    // Drive full Worker lifecycle
    service.recordSessionEvent('tk_wo4_w1', 'turn/start', { turn: 3 })
    service.recordAssistantStreamFrame('tk_wo4_w1', {
      type: 'start',
      turn: 3,
      step: 1,
    })
    service.recordAssistantStreamFrame('tk_wo4_w1', {
      type: 'chunk',
      turn: 3,
      step: 1,
      chunk: { type: 'reasoning-delta', index: 0, text: '先检查流程配置' },
    })
    service.recordAssistantStreamFrame('tk_wo4_w1', {
      type: 'chunk',
      turn: 3,
      step: 1,
      chunk: { type: 'text-delta', index: 1, text: '正在为您查看机台结果' },
    })
    service.recordAssistantStreamFrame('tk_wo4_w1', {
      type: 'chunk',
      turn: 3,
      step: 1,
      chunk: { type: 'tool-call-delta', index: 2, id: 'call_1', name: 'ops_get_work_order', argumentsDelta: '{"after_seq":0}' },
    })
    service.recordAssistantStreamFrame('tk_wo4_w1', { type: 'end', turn: 3, step: 1 })
    // Duplicate durable assistant/message for same (turn=3, step=1) MUST NOT re-emit thinking/text
    service.recordSessionEvent('tk_wo4_w1', 'assistant/message', {
      turn: 3,
      step: 1,
      message: {
        content: [
          { type: 'reasoning', text: '先检查流程配置' },
          { type: 'text', text: '正在为您查看机台结果' },
        ],
      },
    })
    service.recordSessionEvent('tk_wo4_w1', 'tool/call', {
      callId: 'call_1',
      name: 'ops_get_work_order',
      step: 1,
      arguments: { after_seq: 0 },
    })
    service.recordToolDelta('tk_wo4_w1', { callId: 'call_1', toolName: 'ops_get_work_order', text: 'fetching page 1...' })
    service.recordSessionEvent('tk_wo4_w1', 'tool/result', {
      callId: 'call_1',
      message: {
        toolCallId: 'call_1',
        toolName: 'ops_get_work_order',
        isError: false,
        content: [{ type: 'text', text: '{"ok":true}' }],
      },
    })
    service.recordSubagentState('tk_wo4_w1', 'subagent-01', 'created')
    service.recordSubagentState('tk_wo4_w1', 'subagent-01', 'running')
    service.recordSubagentState('tk_wo4_w1', 'subagent-01', 'disposed')
    service.recordNotice('tk_wo4_w1', { level: 'info', code: 'progress_note', message: '分析完成准备收尾' })
    service.recordSessionEvent('tk_wo4_w1', 'turn/end', { turn: 3, reason: { kind: 'completed' } })

    await client.waitFor(() =>
      client.events.some(e => e.event === 'turn.end')
      && client.events.some(e => e.event === 'stream.heartbeat'),
    )

    const seenTypes = new Set(client.events.map(e => e.event))
    expect([...seenTypes].sort()).toEqual([
      'stream.heartbeat',
      'stream.hello',
      'stream.notice',
      'subagent.state',
      'text.delta',
      'thinking.delta',
      'tool.delta',
      'tool.end',
      'tool.start',
      'turn.end',
      'turn.start',
    ])

    // Verify no duplicate text.delta from durable assistant/message
    expect(client.events.filter(e => e.event === 'text.delta')).toHaveLength(1)
    expect(client.events.filter(e => e.event === 'thinking.delta')).toHaveLength(1)

    // Verify envelope fields on every single event
    let prevDataSeq = 0
    for (const ev of client.events) {
      expect(ev.data.v).toBe(1)
      expect(ev.data.source).toBe('worker')
      expect(ev.data.work_order_id).toBe(defaultWo)
      expect(ev.data.actor_id).toBe(defaultActor)
      expect(typeof ev.data.ts).toBe('string')
      expect(ev.data.type).toBe(ev.event)
      if (ev.event !== 'stream.hello' && ev.event !== 'stream.heartbeat') {
        expect(ev.data.seq).toBeGreaterThan(prevDataSeq)
        prevDataSeq = ev.data.seq
      }
    }
  })

  it('coalesces rapid deltas, flushes immediately at >= 1 KiB, enforces <= 16 KiB frame cap, and strips base64 images', async () => {
    const { service, keyBuf, kid, defaultStreamKey } = makeTestService({
      deltaCoalesceMs: 80,
      deltaFlushBytes: 1024,
      maxFrameBytes: 16 * 1024,
    })
    const { port } = await service.start()
    const client = new LiveSseTestClient()
    cleanups.push(() => client.close())
    await client.connect({
      port,
      path: `${LIVE_STREAM_BASE_PATH}/sessions/${encodeURIComponent(defaultStreamKey)}/events`,
      token: signTestJwt(keyBuf, kid, makeDefaultClaims()),
    })
    await client.waitFor(() => client.events.some(e => e.event === 'stream.hello'))

    // 1. 10 rapid small deltas merge into 1 coalesced `text.delta`
    for (let i = 0; i < 10; i++) {
      service.recordAssistantStreamFrame('tk_wo4_w1', {
        type: 'chunk',
        turn: 1,
        step: 1,
        chunk: { type: 'text-delta', index: 0, text: `p${i}-` },
      })
    }
    await client.waitFor(() => client.events.some(e => e.event === 'text.delta'))
    const merged = client.events.filter(e => e.event === 'text.delta')
    expect(merged).toHaveLength(1)
    expect(merged[0]!.data.payload.delta).toBe('p0-p1-p2-p3-p4-p5-p6-p7-p8-p9-')

    // 2. Giant 40 KiB text delta splits cleanly into multiple frames each <= 16 KiB
    const giantText = 'A'.repeat(40 * 1024)
    const countBefore = client.events.length
    service.recordAssistantStreamFrame('tk_wo4_w1', {
      type: 'chunk',
      turn: 1,
      step: 2,
      chunk: { type: 'text-delta', index: 0, text: giantText },
    })
    await client.waitFor(() => {
      const joined = client.events
        .slice(countBefore)
        .filter(e => e.event === 'text.delta')
        .map(e => String(e.data.payload.delta ?? ''))
        .join('')
      return joined.length === giantText.length
    })
    const giantFrames = client.events.slice(countBefore).filter(e => e.event === 'text.delta')
    expect(giantFrames.length).toBeGreaterThanOrEqual(3)
    for (const f of giantFrames) {
      expect(Buffer.byteLength(f.rawData, 'utf8')).toBeLessThanOrEqual(16 * 1024)
    }

    // 3. Base64 images stripped from both inline text and structured tool results
    const fakeBase64 = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=='
    service.recordSessionEvent('tk_wo4_w1', 'tool/result', {
      callId: 'img_call_1',
      message: {
        toolCallId: 'img_call_1',
        toolName: 'ui_capture',
        content: [
          { type: 'text', text: `capture ok: data:image/png;base64,${fakeBase64}` },
          { type: 'image', attachment: { id: 'att_1' } },
        ],
      },
    })
    await client.waitFor(() => client.events.some(e => e.event === 'tool.end'))
    const toolEnd = client.events.find(e => e.event === 'tool.end')!
    expect(toolEnd.rawData).not.toContain(fakeBase64)
    expect(toolEnd.rawData).toContain('[IMAGE_BASE64_OMITTED]')
    expect(toolEnd.rawData).toContain('[IMAGE_OMITTED]')

    // Direct helper check on giant single payload
    const capped = enforceFrameSizeCap({
      v: 1,
      seq: 99,
      ts: new Date().toISOString(),
      type: 'tool.end',
      source: 'worker',
      work_order_id: 'WO-1',
      actor_id: 'worker:WO-1:W1',
      turn_id: 'turn-1',
      replay: false,
      payload: { result_preview: 'X'.repeat(50_000) },
    })
    expect(capped.bytes).toBeLessThanOrEqual(16 * 1024)
    expect(capped.envelope.payload.truncated).toBe(true)
  })

  it('redacts opsbot/opsworker tokens, Bearer, JWT, sk- keys, PEM private keys, Cookie, X-Ops headers, and passwords', async () => {
    const secrets = [
      'opsbot_live_secret_9876543210',
      'opsworker_scoped_secret_abcdef123',
      'Bearer super_secret_bearer_token_xyz987',
      'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c',
      'sk-proj-1234567890abcdefghijklmno',
      '-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEAsecretline\n-----END RSA PRIVATE KEY-----',
      'Cookie: session_id=top_secret_cookie_val; theme=dark',
      'Set-Cookie: sid=another_secret_cookie; HttpOnly',
      'X-Ops-Token: ops_header_secret_val',
      'X-Bot-Token: bot_header_secret_val',
      'password=MyUltraSecretPassword123',
      '"api_key": "json_secret_api_key_999"',
    ]

    const combined = secrets.join('\n')
    const redacted = redactLiveStreamText(combined)
    for (const leaked of [
      'opsbot_live_secret_9876543210',
      'opsworker_scoped_secret_abcdef123',
      'super_secret_bearer_token_xyz987',
      'SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c',
      'sk-proj-1234567890abcdefghijklmno',
      'MIIEowIBAAKCAQEAsecretline',
      'top_secret_cookie_val',
      'another_secret_cookie',
      'ops_header_secret_val',
      'bot_header_secret_val',
      'MyUltraSecretPassword123',
      'json_secret_api_key_999',
    ]) {
      expect(redacted).not.toContain(leaked)
    }

    // End-to-end verification over live SSE
    const { service, keyBuf, kid, defaultStreamKey } = makeTestService({ deltaCoalesceMs: 0 })
    const { port } = await service.start()
    const client = new LiveSseTestClient()
    cleanups.push(() => client.close())
    await client.connect({
      port,
      path: `${LIVE_STREAM_BASE_PATH}/sessions/${encodeURIComponent(defaultStreamKey)}/events`,
      token: signTestJwt(keyBuf, kid, makeDefaultClaims()),
    })
    await client.waitFor(() => client.events.some(e => e.event === 'stream.hello'))

    service.recordAssistantStreamFrame('tk_wo4_w1', {
      type: 'chunk',
      turn: 1,
      step: 1,
      chunk: { type: 'text-delta', index: 0, text: combined },
    })
    service.recordSessionEvent('tk_wo4_w1', 'tool/call', {
      callId: 'c_sec',
      name: 'debug_tool',
      arguments: { bot_token: 'opsbot_nested_12345', password: 'NestedSecretValue', safe: 'ok' },
    })
    await client.waitFor(() => client.events.some(e => e.event === 'tool.start'))

    const allRaw = client.events.map(e => e.rawData).join('\n')
    expect(allRaw).not.toContain('opsbot_live_secret_9876543210')
    expect(allRaw).not.toContain('opsworker_scoped_secret_abcdef123')
    expect(allRaw).not.toContain('opsbot_nested_12345')
    expect(allRaw).not.toContain('NestedSecretValue')
    expect(allRaw).not.toContain('MIIEowIBAAKCAQEAsecretline')
    expect(allRaw).toContain('[REDACTED')
  })

  it('bounds ring buffer to <= 300 events and <= 512 KiB and replays strictly after after_seq with replay=true', async () => {
    const { service, keyBuf, kid, defaultStreamKey } = makeTestService({
      deltaCoalesceMs: 0,
      maxRingEvents: 300,
      maxRingBytes: 512 * 1024,
    })
    const { port } = await service.start()

    for (let i = 1; i <= 420; i++) {
      service.recordNotice('tk_wo4_w1', { level: 'info', code: 'tick', message: `event-${i}` })
    }
    const snap = service.ringSnapshot(defaultStreamKey)
    expect(snap.length).toBeLessThanOrEqual(300)
    expect(snap[0]!.seq).toBe(121)
    expect(snap.at(-1)!.seq).toBe(420)

    // Verify byte cap eviction as well (tight 8 KiB ring)
    const byteBounded = makeTestService({ deltaCoalesceMs: 0, maxRingEvents: 300, maxRingBytes: 8 * 1024 })
    for (let i = 1; i <= 30; i++) {
      byteBounded.service.recordNotice('tk_wo4_w1', { level: 'info', code: 'big', message: 'B'.repeat(1000) })
    }
    const bSnap = byteBounded.service.ringSnapshot(byteBounded.defaultStreamKey)
    expect(bSnap.length).toBeLessThan(12)
    const totalBytes = bSnap.reduce((sum, env) => sum + Buffer.byteLength(JSON.stringify(env), 'utf8'), 0)
    expect(totalBytes).toBeLessThanOrEqual(8 * 1024)

    // Replay with after_seq=410 & replay=5 -> receives seq 416..420 with replay=true
    const client = new LiveSseTestClient()
    cleanups.push(() => client.close())
    await client.connect({
      port,
      path: `${LIVE_STREAM_BASE_PATH}/sessions/${encodeURIComponent(defaultStreamKey)}/events?after_seq=410&replay=5`,
      token: signTestJwt(keyBuf, kid, makeDefaultClaims()),
    })
    await client.waitFor(() => client.events.length >= 6)
    const replayed = client.events.filter(e => e.event === 'stream.notice')
    expect(replayed.map(e => e.data.seq)).toEqual([416, 417, 418, 419, 420])
    expect(replayed.every(e => e.data.replay === true)).toBe(true)

    // Next live event arrives with replay=false
    service.recordNotice('tk_wo4_w1', { level: 'info', code: 'live', message: 'live-421' })
    await client.waitFor(() => client.events.some(e => e.data.seq === 421))
    const liveEv = client.events.find(e => e.data.seq === 421)!
    expect(liveEv.data.replay).toBe(false)
  })

  it('cleans up disconnected viewers within <= 1s, closes streams on worker stop, and disconnects slow consumers without blocking siblings', async () => {
    const { service, keyBuf, kid, defaultStreamKey, defaultWo, defaultActor } = makeTestService({
      deltaCoalesceMs: 0,
      slowConsumerMaxQueueBytes: 32 * 1024,
      slowConsumerMaxBlockMs: 300,
    })
    const { port } = await service.start()
    const token = signTestJwt(keyBuf, kid, makeDefaultClaims())
    const path = `${LIVE_STREAM_BASE_PATH}/sessions/${encodeURIComponent(defaultStreamKey)}/events`

    // 1. Disconnect cleanup <= 1s
    const c1 = new LiveSseTestClient()
    await c1.connect({ port, path, token })
    await c1.waitFor(() => c1.events.length >= 1)
    expect(service.activeSubscriberCount()).toBe(1)
    const t0 = Date.now()
    c1.close()
    await waitUntil(() => service.activeSubscriberCount() === 0, 1000)
    expect(Date.now() - t0).toBeLessThan(1000)

    // 2. Slow consumer cutoff does not block healthy sibling viewer
    const healthy = new LiveSseTestClient()
    cleanups.push(() => healthy.close())
    await healthy.connect({ port, path, token })
    await healthy.waitFor(() => healthy.events.some(e => e.event === 'stream.hello'))

    // Open a raw TCP socket, send valid HTTP GET, then immediately pause reading so kernel buffer fills
    const slowSock = netConnect({ host: '127.0.0.1', port })
    cleanups.push(() => { slowSock.destroy() })
    let slowClosed = false
    slowSock.on('close', () => { slowClosed = true })
    slowSock.on('error', () => { slowClosed = true })
    await new Promise<void>(r => slowSock.once('connect', () => r()))
    slowSock.write(
      `GET ${path} HTTP/1.1\r\nHost: 127.0.0.1:${port}\r\nAuthorization: Bearer ${token}\r\nAccept: text/event-stream\r\n\r\n`,
    )
    await waitUntil(() => service.activeSubscriberCount() === 2, 1500)
    slowSock.pause()

    // Flood 4 KiB frames while yielding every 2 frames (8 KiB << 32 KiB) so healthy viewer drains smoothly
    // while paused slowSock fills loopback TCP buffers and triggers slow-consumer cutoff.
    const chunkPayload = 'Z'.repeat(4 * 1024)
    for (let i = 0; i < 4000 && service.activeSubscriberCount() > 1; i++) {
      service.recordNotice('tk_wo4_w1', { level: 'info', code: 'burst', message: `burst-${i}-${chunkPayload}` })
      if (i % 2 === 1) await new Promise(r => setImmediate(r))
    }
    expect(service.activeSubscriberCount()).toBe(1)
    expect(service.subscriberCountFor(defaultStreamKey)).toBe(1)
    // Healthy sibling viewer still receives subsequent events cleanly
    service.recordNotice('tk_wo4_w1', { level: 'info', code: 'after_slow_drop', message: 'healthy-still-alive' })
    await healthy.waitFor(() => healthy.events.some(e => e.data.payload.code === 'after_slow_drop'))
    slowSock.resume()
    await waitUntil(() => slowClosed, 1500).catch(() => {})

    // 3. Worker stop (`closeWorkerStream`) closes remaining viewer cleanly
    service.closeWorkerStream(defaultWo, defaultActor, 'stopped')
    await waitUntil(() => healthy.closed && service.activeSubscriberCount() === 0, 1000)
    expect(healthy.events.some(e => e.data.payload.code === 'stopped')).toBe(true)
  })

  it('integrates OpsApiClient, resolveOpsDeployment, and OpsWorkOrderController key sync, heartbeat host_machine_uuid, and zero key logging', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-stream-ctrl-'))
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }))
    const key1 = Buffer.from('ctrl-key-1-32-bytes-000000000001', 'utf8')
    const key2 = Buffer.from('ctrl-key-2-32-bytes-000000000002', 'utf8')
    const key1B64 = key1.toString('base64url')
    const key2B64 = key2.toString('base64url')
    let activeKid = 'sk_rot_1'
    const recordedHeartbeats: Array<Record<string, unknown>> = []
    const verifyKeyQueries: string[] = []
    const loggedLines: string[] = []

    const mockT = createServer((req: IncomingMessage, res: ServerResponse) => {
      const chunks: Buffer[] = []
      req.on('data', c => chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c)))
      req.on('end', () => {
        const raw = Buffer.concat(chunks).toString('utf8')
        const body = raw ? JSON.parse(raw) as Record<string, unknown> : {}
        const u = new URL(req.url ?? '/', 'http://127.0.0.1')
        const send = (status: number, payload: unknown) => {
          res.writeHead(status, { 'content-type': 'application/json' })
          res.end(JSON.stringify(payload))
        }
        if (u.pathname.endsWith('/org/whoami')) {
          return send(200, {
            ok: true,
            authenticated: true,
            env_scope: 'demo',
            kind: 'controller',
            controller_id: 'ctrl_demo',
            actor_id: 'bot:dsh-ctrl',
            actor_type: 'bot',
            username: 'dsh-ctrl',
            display_name: 'DSH Ctrl',
            bot_role: 'controller',
            host_machine_uuid: 'host-uuid-from-t-whoami',
            stream_key_kid: activeKid,
          })
        }
        if (u.pathname.endsWith('/org/actors')) {
          return send(200, { ok: true, actors: [{ actor_id: 'bot:dsh-ctrl', enabled: true, publish_status: 'published' }] })
        }
        if (u.pathname.endsWith('/org/control-state')) {
          return send(200, { ok: true, env_scope: 'demo', hub_instance_id: 'hub-demo-1' })
        }
        if (u.pathname.endsWith('/org/stream/verify-keys')) {
          verifyKeyQueries.push(u.searchParams.get('host_machine_uuid') ?? '')
          const keys = activeKid === 'sk_rot_2'
            ? [
              { kid: 'sk_rot_2', kty: 'oct', alg: 'HS256', k: key2B64 },
              { kid: 'sk_rot_1', kty: 'oct', alg: 'HS256', k: key1B64 },
            ]
            : [{ kid: 'sk_rot_1', kty: 'oct', alg: 'HS256', k: key1B64 }]
          return send(200, {
            ok: true,
            schema: 'dsh-stream-verify-keys/1',
            protocol: LIVE_STREAM_PROTOCOL,
            alg: 'HS256',
            env_scope: 'demo',
            provider: LIVE_STREAM_PROVIDER,
            host_machine_uuid: u.searchParams.get('host_machine_uuid') || 'host-uuid-from-t-whoami',
            active_kid: activeKid,
            keys,
            clock_skew_sec: 30,
          })
        }
        if (u.pathname.endsWith('/org/heartbeat')) {
          recordedHeartbeats.push(body)
          return send(200, { ok: true, env_scope: 'demo', stream_key_kid: activeKid })
        }
        return send(404, { ok: false })
      })
    })
    await new Promise<void>(r => mockT.listen(0, '127.0.0.1', () => r()))
    cleanups.push(() => new Promise<void>(r => mockT.close(() => r())))
    const tPort = (mockT.address() as { port: number }).port
    const tBaseUrl = `http://127.0.0.1:${tPort}/personal-assistant/center/v1`

    // 1. resolveOpsDeployment captures `hostMachineUuid` & `streamKeyKid` from T whoami
    const machine: Machine = {
      stateDir: dir,
      skillsDir: join(dir, 'skills'),
      cleanupWorkspaceOnClose: true,
      promptMaxChars: { get: () => 50000 } as never,
      admissionContextMaxPages: { get: () => 5 } as never,
      admissionContextTimeoutMs: { get: () => 5000 } as never,
    }
    const dep = await resolveOpsDeployment(
      machine,
      { baseUrl: tBaseUrl, botToken: 't_ctrl_tok', envScope: 'demo', analysisHost: 'D-HOST' },
      cfg => new OpsApiClient({ baseUrl: cfg.baseUrl, token: cfg.token, envScope: cfg.envScope, analysisHost: cfg.analysisHost }),
    )
    expect(dep.ops.hostMachineUuid).toBe('host-uuid-from-t-whoami')
    expect(dep.ops.streamKeyKid).toBe('sk_rot_1')

    // 2. extractControlEvent captures `stream_key_kid` on SSE `connected`
    const connectedEv = extractControlEvent({
      id: '',
      event: 'connected',
      payload: { env_scope: 'demo', hub_instance_id: 'hub-demo-1', stream_key_kid: 'sk_rot_2' },
    })
    expect(connectedEv.streamKeyKid).toBe('sk_rot_2')

    // 3. Wire OpsWorkOrderController + DshLiveStreamService
    const store = new Store(join(dir, 'orchestrator.sqlite'))
    cleanups.push(() => store.close())
    const masterClient = new OpsApiClient({
      baseUrl: tBaseUrl,
      token: 't_ctrl_tok',
      envScope: 'demo',
      analysisHost: 'D-HOST',
    })
    const leases = new WorkerLeaseManager(store, () => masterClient)
    const archiver = new ContextArchiver(
      { agents: { get: () => undefined }, sessionController: { inspect: async () => ({ events: [] }) } } as never,
      leases,
    )
    const policy: Policy = {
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
      policy: () => policy,
      assessor: { request: () => {}, release: () => {} },
      executor: { start: () => {}, deliver: () => {}, stop: () => {} },
      outbox: { send: () => ({ id: 'm1', status: 'queued', reused: false }), withdraw: () => {}, status: () => undefined },
    })

    const woId = 'WO-20261224-HB'
    const actorId = `worker:${woId}:W1`
    const streamKey = makeWorkerStreamKey(woId, actorId)
    const lease = leases.save({
      envScope: 'demo',
      woId,
      runId: 'run_hb_1',
      leaseId: 'lease_hb_1',
      instanceId: 'inst_hb_1',
      workerActorId: actorId,
      workerSuffix: 'W1',
      workerDisplayName: 'DSH SuperAgent #W1',
      workerToken: 't_worker_tok_hb',
      workerRole: 'worker',
      divisionVersion: 1,
      expiresAt: new Date(Date.now() + 3600_000).toISOString(),
      updatedAt: new Date().toISOString(),
      status: 'active',
      ticketId: 'tk_hb_1',
      tAdopted: true,
    })

    const liveStream = new DshLiveStreamService({
      resolveWorkerByStreamKey: sk => {
        const cur = leases.getByInstanceKey(leaseKeyOf(lease))
        if (!cur || (cur.status !== 'active' && cur.status !== 'paused')) return undefined
        if (makeWorkerStreamKey(cur.woId, cur.workerActorId) !== sk) return undefined
        return {
          streamKey: sk,
          workOrderId: cur.woId,
          actorId: cur.workerActorId,
          ticketId: cur.ticketId!,
          sessionId: `worker-${cur.ticketId!}`,
          instanceId: cur.instanceId,
          status: cur.status,
          running: false,
        }
      },
      resolveWorkerByTicketId: tid => {
        const cur = leases.getByTicket(tid)
        if (!cur || (cur.status !== 'active' && cur.status !== 'paused')) return undefined
        return {
          streamKey: makeWorkerStreamKey(cur.woId, cur.workerActorId),
          workOrderId: cur.woId,
          actorId: cur.workerActorId,
          ticketId: cur.ticketId!,
          sessionId: `worker-${cur.ticketId!}`,
          instanceId: cur.instanceId,
          status: cur.status,
          running: false,
        }
      },
      fetchVerifyKeys: (hostUuid, signal) => masterClient.getStreamVerifyKeys(hostUuid || undefined, signal),
      envScope: () => 'demo',
      hostMachineUuid: dep.ops.hostMachineUuid,
      skipProviderFile: true,
      allowLoopbackIdentityProbe: false,
      logger: {
        info: (m, ...a) => loggedLines.push([m, ...a].join(' ')),
        warn: (m, ...a) => loggedLines.push([m, ...a].join(' ')),
      },
    })
    cleanups.push(() => liveStream.stop())
    await liveStream.start()
    await liveStream.syncVerifyKeys()
    expect(liveStream.activeKid()).toBe('sk_rot_1')
    expect(verifyKeyQueries).toEqual(['host-uuid-from-t-whoami'])

    const controller = new OpsWorkOrderController({
      store,
      engine,
      leases,
      archiver,
      liveStream,
      masterClient: () => masterClient,
      config: () => ({
        baseUrl: tBaseUrl,
        botToken: 't_ctrl_tok',
        envScope: 'demo',
        analysisHost: 'D-HOST',
        autoClaimPool: false,
        pollSeconds: 15,
        controlPollSeconds: 5,
        cleanupWorkspaceOnClose: true,
      }),
      isTurnRunning: () => false,
      haltWorkerTurn: async () => {},
      killResidualJobs: async () => {},
      logger: {
        info: (m, ...a) => loggedLines.push([m, ...a].join(' ')),
        warn: (m, ...a) => loggedLines.push([m, ...a].join(' ')),
      },
    })

    // T rotates active_kid to sk_rot_2 -> next heartbeat carries host_machine_uuid & triggers auto verify-key sync!
    activeKid = 'sk_rot_2'
    await controller.sendActiveHeartbeats()
    await waitUntil(() => liveStream.activeKid() === 'sk_rot_2', 1500)
    expect(recordedHeartbeats.length).toBeGreaterThanOrEqual(2)
    expect(recordedHeartbeats.every(hb => hb.host_machine_uuid === 'host-uuid-from-t-whoami')).toBe(true)

    // Connect viewer with new sk_rot_2 key -> succeeds, then halting lease as stopped closes stream immediately
    const viewer = new LiveSseTestClient()
    cleanups.push(() => viewer.close())
    const tok2 = signTestJwt(key2, 'sk_rot_2', makeDefaultClaims({
      env_scope: 'demo',
      host_machine_uuid: 'host-uuid-from-t-whoami',
      work_order_id: woId,
      actor_id: actorId,
      instance_id: 'inst_hb_1',
      stream_key: streamKey,
    }))
    const conn = await viewer.connect({
      port: liveStream.port(),
      path: `${LIVE_STREAM_BASE_PATH}/sessions/${encodeURIComponent(streamKey)}/events`,
      token: tok2,
    })
    expect(conn.statusCode).toBe(200)
    await viewer.waitFor(() => viewer.events.some(e => e.event === 'stream.hello'))

    // Pause keeps viewer connected (notice only); stop closes stream immediately
    leases.updateControlStateByKey(leaseKeyOf(lease), { status: 'paused' })
    await viewer.waitFor(() => viewer.events.some(e => e.data.payload.code === 'worker_paused'))
    expect(viewer.closed).toBe(false)

    leases.updateControlStateByKey(leaseKeyOf(lease), { status: 'stopped' })
    await waitUntil(() => viewer.closed && liveStream.activeSubscriberCount() === 0, 1500)

    // Verify raw HS256 verify keys NEVER leaked into logs or SQLite database!
    const allLogs = loggedLines.join('\n')
    expect(allLogs).not.toContain(key1B64)
    expect(allLogs).not.toContain(key2B64)
    const sqliteRaw = readFileSync(join(dir, 'orchestrator.sqlite')).toString('latin1')
    expect(sqliteRaw).not.toContain(key1B64)
    expect(sqliteRaw).not.toContain(key2B64)
  })

  it('passes real end-to-end cryptographic & SSE interop with Agent Center T Python stream_grant.py', async () => {
    const tRepoDir = resolve(process.cwd(), '..', 'personal-assistant')
    const streamGrantPy = join(tRepoDir, 'agent_hub', 'stream_grant.py')
    if (!existsSync(streamGrantPy)) {
      // Only skip if sibling T repo is absent in an isolated CI checkout
      return
    }

    const pyScript = [
      'import base64, json, sys, time',
      `sys.path.insert(0, ${JSON.stringify(tRepoDir)})`,
      'from agent_hub.stream_grant import make_stream_key, derive_host_stream_key, sign_stream_grant_jwt, STREAM_PROTOCOL, STREAM_SCOPE, PROVIDER_WORKER',
      'master = b"interop-master-secret-32-bytes!!" ',
      'env_scope = "prod"',
      'host_uuid = "d-host-real-interop-uuid-01"',
      'wo_id = "WO-20261224-INTEROP"',
      'actor_id = f"worker:{wo_id}:W1"',
      'kid = "sk_interop_01"',
      'stream_key = make_stream_key("worker", wo_id, actor_id)',
      'host_key = derive_host_stream_key(master, env_scope=env_scope, provider=PROVIDER_WORKER, host_machine_uuid=host_uuid, kid=kid)',
      'other_host_key = derive_host_stream_key(master, env_scope=env_scope, provider=PROVIDER_WORKER, host_machine_uuid="other-host-uuid", kid=kid)',
      'now = int(time.time())',
      'valid_claims = {',
      '  "v": 1, "iss": "agent-center", "aud": STREAM_PROTOCOL, "env_scope": env_scope,',
      '  "scope": STREAM_SCOPE, "jti": "stg_py_1", "iat": now, "exp": now + 300,',
      '  "provider": PROVIDER_WORKER, "target_kind": "worker", "host_machine_uuid": host_uuid,',
      '  "work_order_id": wo_id, "actor_id": actor_id, "agent_id": "ag_interop",',
      '  "instance_id": "inst_interop", "run_id": "run_interop", "stream_key": stream_key,',
      '  "viewer_role": "engineer", "stream_session_id": "st_py_interop_01",',
      '}',
      'wrong_wo_claims = dict(valid_claims, work_order_id="WO-OTHER-999", actor_id="worker:WO-OTHER-999:W1", stream_key=make_stream_key("worker", "WO-OTHER-999", "worker:WO-OTHER-999:W1"))',
      'out = {',
      '  "stream_key": stream_key,',
      '  "bundle": {',
      '    "ok": True, "schema": "dsh-stream-verify-keys/1", "protocol": STREAM_PROTOCOL,',
      '    "alg": "HS256", "env_scope": env_scope, "provider": PROVIDER_WORKER,',
      '    "host_machine_uuid": host_uuid, "active_kid": kid,',
      '    "keys": [{"kid": kid, "kty": "oct", "alg": "HS256", "k": base64.urlsafe_b64encode(host_key).decode("ascii").rstrip("=")}],',
      '    "clock_skew_sec": 30,',
      '  },',
      '  "valid_token": sign_stream_grant_jwt(host_key, kid=kid, claims=valid_claims),',
      '  "other_host_signed_token": sign_stream_grant_jwt(other_host_key, kid=kid, claims=valid_claims),',
      '  "wrong_wo_token": sign_stream_grant_jwt(host_key, kid=kid, claims=wrong_wo_claims),',
      '}',
      'print(json.dumps(out))',
    ].join('\n')

    const pyStdout = execFileSync('python', ['-c', pyScript], { encoding: 'utf8', timeout: 15_000 })
    const pyData = JSON.parse(pyStdout.trim()) as {
      stream_key: string
      bundle: StreamVerifyKeyBundle
      valid_token: string
      other_host_signed_token: string
      wrong_wo_token: string
    }

    const woId = 'WO-20261224-INTEROP'
    const actorId = `worker:${woId}:W1`
    expect(pyData.stream_key).toBe(makeWorkerStreamKey(woId, actorId))

    const targets = new Map<string, ResolvedWorkerStreamTarget>([
      [pyData.stream_key, {
        streamKey: pyData.stream_key,
        workOrderId: woId,
        actorId,
        ticketId: 'tk_interop',
        sessionId: 'worker-tk_interop',
        instanceId: 'inst_interop',
        runId: 'run_interop',
        status: 'active',
        running: true,
      }],
    ])
    const service: DshLiveStreamService = new DshLiveStreamService({
      resolveWorkerByStreamKey: sk => targets.get(sk),
      resolveWorkerByTicketId: tid => (tid === 'tk_interop' ? targets.get(pyData.stream_key) : undefined),
      envScope: () => 'prod',
      hostMachineUuid: 'd-host-real-interop-uuid-01',
      skipProviderFile: true,
      allowLoopbackIdentityProbe: false,
      deltaCoalesceMs: 0,
    })
    cleanups.push(() => service.stop())
    expect(service.applyVerifyKeyBundle(pyData.bundle)).toBe(true)
    const { port } = await service.start()
    const path = `${LIVE_STREAM_BASE_PATH}/sessions/${encodeURIComponent(pyData.stream_key)}/events`

    // 1. Valid T-signed JWT connects and streams real events
    const okClient = new LiveSseTestClient()
    cleanups.push(() => okClient.close())
    const okConn = await okClient.connect({ port, path, token: pyData.valid_token })
    expect(okConn.statusCode).toBe(200)
    await okClient.waitFor(() => okClient.events.some(e => e.event === 'stream.hello'))
    service.recordAssistantStreamFrame('tk_interop', {
      type: 'chunk',
      turn: 1,
      step: 1,
      chunk: { type: 'text-delta', index: 0, text: 'T->D 实测跨语言流式互通通过' },
    })
    await okClient.waitFor(() => okClient.events.some(e => e.event === 'text.delta'))
    expect(okClient.events.find(e => e.event === 'text.delta')!.data.payload.delta).toBe('T->D 实测跨语言流式互通通过')

    // 2. Token signed with another host's derived key is rejected with 401
    const badHostClient = new LiveSseTestClient()
    expect((await badHostClient.connect({ port, path, token: pyData.other_host_signed_token })).statusCode).toBe(401)
    badHostClient.close()

    // 3. Token minted for another work order is rejected with 403
    const badWoClient = new LiveSseTestClient()
    expect((await badWoClient.connect({ port, path, token: pyData.wrong_wo_token })).statusCode).toBe(403)
    badWoClient.close()
  })

  it('forwards Worker & Subagent events in Sessions while strictly isolating the Router (masterId) session', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-stream-sess-'))
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }))
    const store = new Store(join(dir, 'orchestrator.sqlite'))
    cleanups.push(() => store.close())

    const handlers = new Map<string, Array<(...args: any[]) => unknown>>()
    const emit = async (event: string, ...args: unknown[]) => {
      for (const fn of handlers.get(event) ?? []) await fn(...args)
    }
    const agentMap = new Map<string, any>()
    const fakeCtx: any = {
      on: (event: string, fn: (...args: any[]) => unknown) => {
        const arr = handlers.get(event) ?? []
        arr.push(fn)
        handlers.set(event, arr)
        return () => {}
      },
      inject: () => {},
      get: () => undefined,
      agents: { get: (id: string) => agentMap.get(id), list: () => [...agentMap.values()] },
      logger: { info: () => {}, warn: () => {} },
    }

    const masterId = 'orchestrator-master'
    const workerTicketId = 'tk_sess_iso_1'
    const workerSid = `worker-${workerTicketId}`
    const subSid = 'subagent-iso-1'
    store.tickets.save({
      id: workerTicketId,
      title: 'WO-ISO',
      mandate: 'investigate',
      status: 'open',
      triggers: [],
      reports: [],
      createdAt: new Date().toISOString(),
      updatedAt: new Date().toISOString(),
    } as never)

    const seenStream: Array<{ ticketId: string; sessionId: string; subagent: boolean }> = []
    const seenEvents: Array<{ ticketId: string; sessionId: string; type: string; subagent: boolean }> = []
    const seenSubagent: Array<{ ticketId: string; subId: string; state: string }> = []
    const seenErrors: Array<{ ticketId: string; sessionId: string; subagent: boolean }> = []

    const sessions = new Sessions({
      context: fakeCtx,
      store,
      prompts: {
        current: () => ({ revision: 1, config: { skills: {} } } as never),
        version: () => ({ revision: 1, config: { skills: {} } } as never),
        compose: () => 'prompt',
        skills: () => [],
      },
      effects: {
        enqueue: () => {},
        handle: () => {},
        idle: async () => {},
        pending: () => false,
      },
      health: { set: () => {} } as never,
      masterId,
      lifetime: new AbortController().signal,
      closing: () => false,
      environment: () => [],
      tools: () => [],
      onWorkerAssistantStream: (ticketId, sessionId, _frame, meta) => {
        seenStream.push({ ticketId, sessionId, subagent: meta.subagent })
      },
      onWorkerLiveStreamEvent: (ticketId, sessionId, type, _data, meta) => {
        seenEvents.push({ ticketId, sessionId, type, subagent: meta.subagent })
      },
      onWorkerSubagentState: (ticketId, subId, state) => {
        seenSubagent.push({ ticketId, subId, state })
      },
      onWorkerAgentError: (ticketId, sessionId, _error, meta) => {
        seenErrors.push({ ticketId, sessionId, subagent: meta.subagent })
      },
    })
    sessions.install()

    const makeFakeAgent = (id: string, parentSession?: string) => {
      const session = {
        id,
        header: { id, parentSession, agentPreset: 'standard' },
        snapshotEvents: () => [],
      }
      const agent = {
        id,
        status: 'running',
        session,
        ctx: {
          systemPrompt: { section: () => () => {} },
          inject: () => ({ dispose: async () => {}, await: async () => {} }),
          tools: {
            get: () => undefined,
            getAll: () => [],
            restrict: () => () => {},
            guard: () => () => {},
            register: () => () => {},
          },
          on: () => () => {},
        },
      }
      agentMap.set(id, agent)
      return agent
    }

    const routerAgent = makeFakeAgent(masterId)
    const workerAgent = makeFakeAgent(workerSid)
    const subAgent = makeFakeAgent(subSid, workerSid)

    await emit('agent/created', { agent: routerAgent })
    await emit('agent/created', { agent: workerAgent })
    await emit('agent/created', { agent: subAgent })

    // Router events MUST be completely ignored
    await emit('agent/assistant-stream', { agent: routerAgent, frame: { type: 'chunk', chunk: { type: 'text-delta', text: 'router-secret' } } })
    await emit('session/event', routerAgent.session, { type: 'turn/start', seq: 1, time: Date.now(), data: { turn: 1 } })
    await emit('agent/error', { agent: routerAgent, turn: 1, step: 1, error: new Error('router err') })

    // Worker events MUST be forwarded
    await emit('agent/assistant-stream', { agent: workerAgent, frame: { type: 'chunk', chunk: { type: 'text-delta', text: 'worker-hi' } } })
    await emit('session/event', workerAgent.session, { type: 'turn/start', seq: 1, time: Date.now(), data: { turn: 1 } })
    await emit('agent/error', { agent: workerAgent, turn: 1, step: 1, error: new Error('worker err') })

    // Subagent lifecycle MUST be forwarded
    await emit('agent/status', { agent: subAgent, status: 'running' })
    await emit('agent/status', { agent: subAgent, status: 'idle' })
    await emit('agent/disposed', { agent: subAgent })

    expect(seenStream).toEqual([{ ticketId: workerTicketId, sessionId: workerSid, subagent: false }])
    expect(seenEvents).toEqual([{ ticketId: workerTicketId, sessionId: workerSid, type: 'turn/start', subagent: false }])
    expect(seenErrors).toEqual([{ ticketId: workerTicketId, sessionId: workerSid, subagent: false }])
    expect(seenSubagent).toEqual([
      { ticketId: workerTicketId, subId: subSid, state: 'created' },
      { ticketId: workerTicketId, subId: subSid, state: 'running' },
      { ticketId: workerTicketId, subId: subSid, state: 'idle' },
      { ticketId: workerTicketId, subId: subSid, state: 'disposed' },
    ])
  })

  it('streams isolated roam:{roam_id} workflow frames with strict redaction, cross-key denial, zero wo:* pollution, and 60s retention cleanup', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-roam-stream-'))
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }))
    const store = new Store(join(dir, 'orchestrator.sqlite'))
    cleanups.push(() => store.close())

    const { service, keyBuf, kid, defaultStreamKey } = makeTestService({
      deltaCoalesceMs: 25,
      heartbeatIntervalMs: 5_000,
      roamRetentionMs: 180,
    })
    const { port } = await service.start()

    const workerPool = new WorkerPoolManager({
      store,
      stateDir: dir,
      hostId: () => 'D-HOST-ROAM-STREAM',
      masterClient: () => undefined,
    })
    const mockRoamClient = {
      mcpClaimTask: async (_wo: string, _run: string, args: { task_ref: string; revision: number }) => ({
        task_ref: args.task_ref,
        revision: 1,
        kind: 'roam',
        state: 'claimed',
        roam_release_id: `rel_roam_${args.task_ref}`,
      }),
      mcpGetContext: async (_wo: string, _run: string, args: { task_ref: string; revision: number }) => ({
        roam_id: args.task_ref,
        catalog: {
          revision: 'cat_roam_obs_1',
          unchanged: false,
          items: [{
            release_id: `rel_roam_${args.task_ref}`,
            name: 'roam_readonly_boundary',
            source: 'roam',
            tools: ['roam_get_context', 'roam_post_bulletin'],
          }],
        },
      }),
      mcpHubDescribe: async (_wo: string, _run: string, args: { tool: string }) => ({
        name: args.tool,
        description: `Mock roam tool ${args.tool}`,
        effect: args.tool === 'roam_post_bulletin' ? 'write' : 'read',
        inputSchema: { type: 'object', properties: {} },
        catalog_revision: 'cat_roam_obs_1',
      }),
      mcpFinishTask: async () => ({ ok: true }),
      reportRoamStatus: async () => ({ ok: true }),
    }
    const roamRunner = new RoamRunner({
      stateDir: dir,
      workerPool,
      masterClient: () => mockRoamClient as never,
      liveStream: service,
      ensureRoamSession: async () => {},
      promptRoamSession: async () => {},
      cancelRoamSession: async () => {},
    })

    const roamId = 'roam_obs_20261225_01'
    const roamKey = makeRoamStreamKey(roamId)
    expect(roamKey).toBe(`roam:${roamId}`)
    expect(parseRoamStreamKey(roamKey)).toEqual({ roamId })

    // 1. Launch roam via RoamRunner -> auto-registers roam:{roam_id} slot
    const wakeRes = await roamRunner.handleWake({
      roam_id: roamId,
      roam_token: 'rhtk_live_roam_secret_001',
      profile_id: 'wpool_01',
      agent_kind: 'worker',
      display_name: '阿卷',
      needs_naming: false,
    })
    expect(wakeRes.accepted).toBe(true)
    expect(service.hasRoamStream(roamId)).toBe(true)

    const roamPath = `${LIVE_STREAM_BASE_PATH}/sessions/${encodeURIComponent(roamKey)}/events`
    const woPath = `${LIVE_STREAM_BASE_PATH}/sessions/${encodeURIComponent(defaultStreamKey)}/events`

    const makeRoamToken = (overrides: Record<string, unknown> = {}) =>
      signTestJwt(keyBuf, kid, makeDefaultClaims({
        session_kind: 'roam',
        roam_id: roamId,
        work_order_id: `ROAM:${roamId}`,
        actor_id: 'bot:resolver', // Matches M's real stream.authorize actor_id!
        instance_id: '',
        stream_key: roamKey,
        ...overrides,
      }))

    const checkStatus = async (path: string, token?: string) => {
      const c = new LiveSseTestClient()
      cleanups.push(() => c.close())
      const r = await c.connect({ port, path, token })
      c.close()
      return r
    }

    // 2. Strict cross-key / cross-scope / wrong-provider / missing-roam rejection
    expect((await checkStatus(roamPath, makeRoamToken({ stream_key: 'roam:roam_other_999', roam_id: 'roam_other_999', work_order_id: 'ROAM:roam_other_999' }))).statusCode).toBe(403)
    expect((await checkStatus(roamPath, signTestJwt(keyBuf, kid, makeDefaultClaims()))).statusCode).toBe(403)
    expect((await checkStatus(woPath, makeRoamToken())).statusCode).toBe(403)
    expect((await checkStatus(roamPath, makeRoamToken({ work_order_id: 'WO-OTHER-123' }))).statusCode).toBe(403)
    expect((await checkStatus(roamPath, makeRoamToken({ provider: 'jrs-dsh' }))).statusCode).toBe(403)
    expect((await checkStatus(`${LIVE_STREAM_BASE_PATH}/sessions/${encodeURIComponent('roam:roam_missing')}/events`, makeRoamToken({ stream_key: 'roam:roam_missing', roam_id: 'roam_missing', work_order_id: 'ROAM:roam_missing' }))).statusCode).toBe(404)

    // 3. Connect BOTH a roam viewer AND a sibling work-order viewer to verify 100% physical isolation
    const roamClient = new LiveSseTestClient()
    cleanups.push(() => roamClient.close())
    expect((await roamClient.connect({ port, path: roamPath, token: makeRoamToken() })).statusCode).toBe(200)
    await roamClient.waitFor(() => roamClient.events.some(e => e.event === 'stream.hello'))
    expect(roamClient.events[0]!.data.payload).toMatchObject({
      session_kind: 'roam',
      roam_id: roamId,
      profile_id: 'wpool_01',
      display_name: '阿卷',
      session_state: 'running',
    })

    const woClient = new LiveSseTestClient()
    cleanups.push(() => woClient.close())
    expect((await woClient.connect({ port, path: woPath, token: signTestJwt(keyBuf, kid, makeDefaultClaims()) })).statusCode).toBe(200)
    await woClient.waitFor(() => woClient.events.some(e => e.event === 'stream.hello'))

    // 4. Emit full roaming workflow sequence with embedded secrets to verify redaction & coalescing
    service.recordRoamSessionEvent(roamId, 'turn/start', { turn: 1 })
    service.recordRoamAssistantStreamFrame(roamId, { type: 'start', turn: 1, step: 1 })
    service.recordRoamAssistantStreamFrame(roamId, {
      type: 'chunk',
      turn: 1,
      step: 1,
      chunk: { type: 'reasoning-delta', index: 0, text: '先看看茶水间话题，' },
    })
    service.recordRoamAssistantStreamFrame(roamId, {
      type: 'chunk',
      turn: 1,
      step: 1,
      chunk: { type: 'reasoning-delta', index: 0, text: '绝不泄露 rhtk_live_roam_secret_001 和 mltk_lease_secret_888' },
    })
    service.recordRoamSessionEvent(roamId, 'tool/call', {
      callId: 'roam_call_1',
      name: 'roam_get_context',
      arguments: {
        roam_id: roamId,
        roam_token: 'rhtk_live_roam_secret_001',
        model_lease: { lease_id: 'ml_roam_01', lease_token: 'mltk_lease_secret_888' },
      },
    })
    service.recordRoamSessionEvent(roamId, 'tool/result', {
      callId: 'roam_call_1',
      message: {
        toolCallId: 'roam_call_1',
        toolName: 'roam_get_context',
        content: [{ type: 'text', text: '{"ok":true,"lease_token":"mltk_nested_leak","opsbot":"opsbot_secret_555"}' }],
      },
    })
    service.recordRoamAssistantStreamFrame(roamId, {
      type: 'chunk',
      turn: 1,
      step: 2,
      chunk: { type: 'text-delta', index: 0, text: '准备去留言板发一条轻松的随想～' },
    })
    await roamRunner.handleBulletinPosted(roamId, { contentMd: '大家好，今天茶水间很热闹！', moodTag: '茶水间' })

    await roamClient.waitFor(() => roamClient.events.some(e => e.event === 'turn.end'))
    const roamEventTypes = roamClient.events.map(e => e.event)
    expect(roamEventTypes).toEqual(expect.arrayContaining([
      'stream.hello',
      'turn.start',
      'thinking.delta',
      'tool.start',
      'tool.end',
      'text.delta',
      'turn.end',
    ]))
    // Rapid reasoning deltas coalesced into a single thinking.delta frame
    expect(roamClient.events.filter(e => e.event === 'thinking.delta')).toHaveLength(1)

    // Mandatory redaction verified across ALL roaming frames
    const allRoamRaw = roamClient.events.map(e => e.rawData).join('\n')
    expect(allRoamRaw).not.toContain('rhtk_live_roam_secret_001')
    expect(allRoamRaw).not.toContain('mltk_lease_secret_888')
    expect(allRoamRaw).not.toContain('ml_roam_01')
    expect(allRoamRaw).not.toContain('mltk_nested_leak')
    expect(allRoamRaw).not.toContain('opsbot_secret_555')

    // Zero cross-pollution into sibling work-order stream!
    expect(woClient.events.map(e => e.event)).toEqual(['stream.hello'])

    // 5. Late viewer connecting DURING retention window receives tail replay including turn.end
    const tailClient = new LiveSseTestClient()
    cleanups.push(() => tailClient.close())
    expect((await tailClient.connect({ port, path: roamPath, token: makeRoamToken() })).statusCode).toBe(200)
    await tailClient.waitFor(() => tailClient.events.some(e => e.event === 'turn.end'))
    expect(tailClient.events[0]!.data.payload.session_state).toBe('idle')
    expect(tailClient.events.find(e => e.event === 'turn.end')!.data.replay).toBe(true)

    // 6. After retention window expires, slot is destroyed cleanly -> lingering viewers closed & new requests 404
    await waitUntil(() => !service.hasRoamStream(roamId) && roamClient.closed && tailClient.closed, 1500)
    expect(service.ringSnapshot(roamKey)).toEqual([])
    expect((await checkStatus(roamPath, makeRoamToken())).statusCode).toBe(404)
  })

  it('routes roam-<roamId> events in Sessions strictly to roam hooks without touching Worker hooks', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-roam-sess-hook-'))
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }))
    const store = new Store(join(dir, 'orchestrator.sqlite'))
    cleanups.push(() => store.close())

    const handlers = new Map<string, Array<(...args: any[]) => unknown>>()
    const emit = async (event: string, ...args: unknown[]) => {
      for (const fn of handlers.get(event) ?? []) await fn(...args)
    }
    const agentMap = new Map<string, any>()
    const fakeCtx: any = {
      on: (event: string, fn: (...args: any[]) => unknown) => {
        const arr = handlers.get(event) ?? []
        arr.push(fn)
        handlers.set(event, arr)
        return () => {}
      },
      inject: () => {},
      get: () => undefined,
      agents: { get: (id: string) => agentMap.get(id), list: () => [...agentMap.values()] },
      logger: { info: () => {}, warn: () => {} },
    }

    const roamEvents: string[] = []
    const workerEvents: string[] = []
    const roamId = 'roam_hook_iso_1'
    const rSid = roamSessionId(roamId)

    const sessions = new Sessions({
      context: fakeCtx,
      store,
      prompts: {
        current: () => ({ revision: 1, config: { skills: {} } } as never),
        version: () => ({ revision: 1, config: { skills: {} } } as never),
        compose: () => 'prompt',
        skills: () => [],
      },
      effects: { enqueue: () => {}, handle: () => {}, idle: async () => {}, pending: () => false },
      health: { set: () => {} } as never,
      masterId: 'orchestrator-master',
      lifetime: new AbortController().signal,
      closing: () => false,
      environment: () => [],
      tools: () => [],
      hasActiveRoam: id => id === roamId,
      roamPrompt: () => 'roam-prompt',
      roamTools: () => [],
      onWorkerAssistantStream: () => { workerEvents.push('stream') },
      onWorkerLiveStreamEvent: () => { workerEvents.push('event') },
      onWorkerAgentError: () => { workerEvents.push('error') },
      onRoamAssistantStream: id => { roamEvents.push(`stream:${id}`) },
      onRoamLiveStreamEvent: (id, _sid, type) => { roamEvents.push(`event:${id}:${type}`) },
      onRoamAgentError: id => { roamEvents.push(`error:${id}`) },
    })
    sessions.install()

    const roamAgent = {
      id: rSid,
      status: 'running',
      session: { id: rSid, header: { id: rSid, agentPreset: 'standard' }, snapshotEvents: () => [] },
      ctx: {
        systemPrompt: { section: () => () => {} },
        inject: () => ({ dispose: async () => {}, await: async () => {} }),
        tools: { get: () => undefined, getAll: () => [], restrict: () => () => {}, guard: () => () => {}, register: () => () => {} },
        on: () => () => {},
      },
    }
    agentMap.set(rSid, roamAgent)

    await emit('agent/created', { agent: roamAgent })
    await emit('agent/assistant-stream', { agent: roamAgent, frame: { type: 'chunk', chunk: { type: 'reasoning-delta', text: 'hi' } } })
    await emit('session/event', roamAgent.session, { type: 'tool/call', seq: 1, time: Date.now(), data: { callId: 'c1', name: 'roam_get_context' } })
    await emit('agent/error', { agent: roamAgent, turn: 1, step: 1, error: new Error('roam err') })

    expect(workerEvents).toEqual([])
    expect(roamEvents).toEqual([
      `stream:${roamId}`,
      `event:${roamId}:tool/call`,
      `error:${roamId}`,
    ])
  })

  it('passes real Python T stream_grant.py <-> Node.js D end-to-end HTTP SSE interop for roam:{roam_id}', async () => {
    const tRepoDir = resolve(process.cwd(), '..', 'personal-assistant')
    const streamGrantPy = join(tRepoDir, 'agent_hub', 'stream_grant.py')
    if (!existsSync(streamGrantPy)) return

    const pyScript = [
      'import base64, json, sys, time',
      `sys.path.insert(0, ${JSON.stringify(tRepoDir)})`,
      'from agent_hub.stream_grant import make_roam_stream_key, derive_host_stream_key, sign_stream_grant_jwt, STREAM_PROTOCOL, STREAM_SCOPE, PROVIDER_WORKER',
      'master = b"roam-interop-master-secret-32b!!"',
      'env_scope = "prod"',
      'host_uuid = "d-host-roam-interop-01"',
      'roam_id = "roam_py_interop_01"',
      'kid = "sk_roam_01"',
      'stream_key = make_roam_stream_key(roam_id)',
      'other_key = make_roam_stream_key("roam_other_99")',
      'host_key = derive_host_stream_key(master, env_scope=env_scope, provider=PROVIDER_WORKER, host_machine_uuid=host_uuid, kid=kid)',
      'now = int(time.time())',
      'valid_claims = {',
      '  "v": 1, "iss": "agent-center", "aud": STREAM_PROTOCOL, "env_scope": env_scope,',
      '  "scope": STREAM_SCOPE, "jti": "stg_roam_py_1", "iat": now, "exp": now + 300,',
      '  "session_kind": "roam", "roam_id": roam_id, "profile_id": "wpool_01",',
      '  "provider": PROVIDER_WORKER, "target_kind": "worker", "host_machine_uuid": host_uuid,',
      '  "work_order_id": f"ROAM:{roam_id}", "actor_id": "bot:resolver", "agent_id": "ag_ctrl",',
      '  "instance_id": "", "run_id": roam_id, "stream_key": stream_key,',
      '  "viewer_role": "admin", "stream_session_id": "st_roam_py_01",',
      '}',
      'other_claims = dict(valid_claims, roam_id="roam_other_99", work_order_id="ROAM:roam_other_99", stream_key=other_key)',
      'out = {',
      '  "stream_key": stream_key,',
      '  "bundle": {',
      '    "ok": True, "schema": "dsh-stream-verify-keys/1", "protocol": STREAM_PROTOCOL,',
      '    "alg": "HS256", "env_scope": env_scope, "provider": PROVIDER_WORKER,',
      '    "host_machine_uuid": host_uuid, "active_kid": kid,',
      '    "keys": [{"kid": kid, "kty": "oct", "alg": "HS256", "k": base64.urlsafe_b64encode(host_key).decode("ascii").rstrip("=")}],',
      '    "clock_skew_sec": 30,',
      '  },',
      '  "valid_token": sign_stream_grant_jwt(host_key, kid=kid, claims=valid_claims),',
      '  "other_roam_token": sign_stream_grant_jwt(host_key, kid=kid, claims=other_claims),',
      '}',
      'print(json.dumps(out))',
    ].join('\n')

    const pyData = JSON.parse(execFileSync('python', ['-c', pyScript], { encoding: 'utf8', timeout: 15_000 }).trim()) as {
      stream_key: string
      bundle: StreamVerifyKeyBundle
      valid_token: string
      other_roam_token: string
    }
    expect(pyData.stream_key).toBe(makeRoamStreamKey('roam_py_interop_01'))

    const service: DshLiveStreamService = new DshLiveStreamService({
      resolveWorkerByStreamKey: () => undefined,
      resolveWorkerByTicketId: () => undefined,
      envScope: () => 'prod',
      hostMachineUuid: 'd-host-roam-interop-01',
      skipProviderFile: true,
      allowLoopbackIdentityProbe: false,
      deltaCoalesceMs: 0,
    })
    cleanups.push(() => service.stop())
    expect(service.applyVerifyKeyBundle(pyData.bundle)).toBe(true)
    const { port } = await service.start()

    service.registerRoamStream({ roamId: 'roam_py_interop_01', profileId: 'wpool_01', displayName: '小墨' })
    const path = `${LIVE_STREAM_BASE_PATH}/sessions/${encodeURIComponent(pyData.stream_key)}/events`

    const okClient = new LiveSseTestClient()
    cleanups.push(() => okClient.close())
    expect((await okClient.connect({ port, path, token: pyData.valid_token })).statusCode).toBe(200)
    await okClient.waitFor(() => okClient.events.some(e => e.event === 'stream.hello'))
    service.recordRoamAssistantStreamFrame('roam_py_interop_01', {
      type: 'chunk',
      turn: 1,
      step: 1,
      chunk: { type: 'reasoning-delta', index: 0, text: 'T->D 漫游流跨语言互通成功' },
    })
    await okClient.waitFor(() => okClient.events.some(e => e.event === 'thinking.delta'))
    expect(okClient.events.find(e => e.event === 'thinking.delta')!.data.payload.delta).toBe('T->D 漫游流跨语言互通成功')

    const crossRoamClient = new LiveSseTestClient()
    expect((await crossRoamClient.connect({ port, path, token: pyData.other_roam_token })).statusCode).toBe(403)
    crossRoamClient.close()
  })

  it('CM-017 v2: serves ONE unified persistent agent:<profile_id> buffer with wo:*/roam:* alias parity, multi-scene meta, DM turn.completed, and zero main-buffer destruction on alias expiry or WO close', async () => {
    const profileId = 'wpool_01'
    const agentKey = makeAgentStreamKey(profileId)
    expect(agentKey).toBe('agent:wpool_01')
    expect(parseAgentStreamKey(agentKey)).toEqual({ profileId })

    const woId = 'WO-20261231-UNI'
    const actorId = `worker:${woId}:W1`
    const woKey = makeWorkerStreamKey(woId, actorId)
    const dmRoamId1 = 'roam_dm_uni_t1'
    const dmRoamId2 = 'roam_dm_uni_t2'
    const dmKey1 = makeRoamStreamKey(dmRoamId1)
    const hostUuid = 'host-uuid-d-uni-01'
    const kid = 'sk_uni_01'
    const keyBuf = Buffer.from('uni-stream-secret-32-bytes-00001', 'utf8')

    let woActive = true
    const target: ResolvedWorkerStreamTarget = {
      streamKey: woKey,
      workOrderId: woId,
      actorId,
      ticketId: 'tk_uni_1',
      sessionId: 'pool-worker-wpool_01',
      profileId,
      displayName: '半格',
      instanceId: 'inst_uni_1',
      status: 'active',
      running: true,
    }

    const service: DshLiveStreamService = new DshLiveStreamService({
      resolveWorkerByStreamKey: sk => (woActive && sk === woKey ? target : undefined),
      resolveWorkerByTicketId: tid => (woActive && tid === 'tk_uni_1' ? target : undefined),
      resolveAgentByProfileId: pid => {
        if (pid !== profileId) return undefined
        const meta = service.getAgentSceneMeta(pid)
        return {
          profileId: pid,
          streamKey: agentKey,
          actorId,
          displayName: '半格',
          scene: meta?.scene ?? 'idle',
          workOrderId: meta?.work_order_id ?? (woActive ? woId : ''),
          roamId: meta?.roam_id ?? '',
          sceneLabel: meta?.scene_label ?? (woActive ? `工单待命 · ${woId}` : '空闲待命'),
          running: true,
        } satisfies ResolvedAgentStreamTarget
      },
      envScope: () => 'prod',
      hostMachineUuid: hostUuid,
      skipProviderFile: true,
      allowLoopbackIdentityProbe: false,
      deltaCoalesceMs: 0,
      heartbeatIntervalMs: 5_000,
      roamRetentionMs: 120,
    })
    cleanups.push(() => service.stop())
    service.applyVerifyKeyBundle({
      ok: true,
      schema: 'dsh-stream-verify-keys/1',
      protocol: LIVE_STREAM_PROTOCOL,
      alg: 'HS256',
      env_scope: 'prod',
      provider: LIVE_STREAM_PROVIDER,
      host_machine_uuid: hostUuid,
      active_kid: kid,
      keys: [{ kid, kty: 'oct', alg: 'HS256', k: keyBuf.toString('base64url') }],
      clock_skew_sec: 30,
    })
    const { port } = await service.start()

    const agentPath = `${LIVE_STREAM_BASE_PATH}/sessions/${encodeURIComponent(agentKey)}/events`
    const woPath = `${LIVE_STREAM_BASE_PATH}/sessions/${encodeURIComponent(woKey)}/events`
    const dmPath1 = `${LIVE_STREAM_BASE_PATH}/sessions/${encodeURIComponent(dmKey1)}/events`

    const makeAgentToken = (overrides: Record<string, unknown> = {}) =>
      signTestJwt(keyBuf, kid, makeDefaultClaims({
        host_machine_uuid: hostUuid,
        session_kind: 'agent',
        profile_id: profileId,
        work_order_id: `AGENT:${profileId}`,
        actor_id: actorId,
        instance_id: 'inst_uni_1',
        stream_key: agentKey,
        unified_stream_key: agentKey,
        ...overrides,
      }))
    const makeWoToken = () =>
      signTestJwt(keyBuf, kid, makeDefaultClaims({
        host_machine_uuid: hostUuid,
        session_kind: 'work_order',
        profile_id: profileId,
        work_order_id: woId,
        actor_id: actorId,
        instance_id: 'inst_uni_1',
        stream_key: woKey,
        unified_stream_key: agentKey,
      }))
    const makeDmToken1 = () =>
      signTestJwt(keyBuf, kid, makeDefaultClaims({
        host_machine_uuid: hostUuid,
        session_kind: 'roam',
        roam_id: dmRoamId1,
        profile_id: profileId,
        work_order_id: `ROAM:${dmRoamId1}`,
        actor_id: actorId,
        instance_id: '',
        stream_key: dmKey1,
        unified_stream_key: agentKey,
      }))

    const checkStatus = async (path: string, token: string) => {
      const c = new LiveSseTestClient()
      cleanups.push(() => c.close())
      const r = await c.connect({ port, path, token })
      c.close()
      return r
    }

    // 1. Strict JWT claim guards for `agent:<profile_id>`
    expect((await checkStatus(agentPath, makeAgentToken({ profile_id: 'wpool_99' }))).statusCode).toBe(403)
    expect((await checkStatus(agentPath, makeAgentToken({ work_order_id: 'AGENT:wpool_99' }))).statusCode).toBe(403)
    expect((await checkStatus(agentPath, makeAgentToken({ work_order_id: woId }))).statusCode).toBe(403)
    expect((await checkStatus(agentPath, makeAgentToken({ session_kind: 'roam' }))).statusCode).toBe(403)
    expect((await checkStatus(
      `${LIVE_STREAM_BASE_PATH}/sessions/${encodeURIComponent('agent:wpool_missing')}/events`,
      makeAgentToken({ profile_id: 'wpool_missing', work_order_id: 'AGENT:wpool_missing', stream_key: 'agent:wpool_missing' }),
    )).statusCode).toBe(404)

    // 2. Open canonical `agent:wpool_01` AND legacy `wo:*` alias simultaneously -> shared unified buffer!
    service.setAgentScene(profileId, {
      scene: 'work_order',
      workOrderId: woId,
      roamId: '',
      sceneLabel: `工单协作 · ${woId}`,
      actorId,
      displayName: '半格',
    })
    const agentClient = new LiveSseTestClient()
    const woAliasClient = new LiveSseTestClient()
    cleanups.push(() => agentClient.close())
    cleanups.push(() => woAliasClient.close())
    expect((await agentClient.connect({ port, path: agentPath, token: makeAgentToken() })).statusCode).toBe(200)
    expect((await woAliasClient.connect({ port, path: woPath, token: makeWoToken() })).statusCode).toBe(200)
    await agentClient.waitFor(() => agentClient.events.some(e => e.event === 'stream.hello'))
    await woAliasClient.waitFor(() => woAliasClient.events.some(e => e.event === 'stream.hello'))
    expect(agentClient.events[0]!.data.payload).toMatchObject({
      session_kind: 'agent',
      profile_id: profileId,
      stream_key: agentKey,
      unified_stream_key: agentKey,
      scene: 'work_order',
      scene_label: `工单协作 · ${woId}`,
    })
    expect(woAliasClient.events[0]!.data.payload).toMatchObject({
      stream_key: woKey,
      unified_stream_key: agentKey,
      profile_id: profileId,
    })
    expect(service.subscriberCountFor(agentKey)).toBe(2)
    expect(service.subscriberCountFor(woKey)).toBe(1)

    // 3. Emit WO frame -> BOTH viewers receive identical seq & meta
    service.recordSessionEvent('tk_uni_1', 'turn/start', { turn: 1 })
    service.recordAssistantStreamFrame('tk_uni_1', {
      type: 'chunk',
      turn: 1,
      step: 1,
      chunk: { type: 'text-delta', index: 0, text: 'WO 统一流输出 #1' },
    })
    service.recordSessionEvent('tk_uni_1', 'tool/call', { callId: 'c_uni_1', name: 'ops_get_work_order', arguments: {} })
    service.recordSessionEvent('tk_uni_1', 'tool/result', {
      callId: 'c_uni_1',
      message: { toolCallId: 'c_uni_1', toolName: 'ops_get_work_order', isError: false, content: [{ type: 'text', text: 'ok' }] },
    })
    service.recordSessionEvent('tk_uni_1', 'turn/end', { turn: 1, reason: { kind: 'completed' } })

    await agentClient.waitFor(() => agentClient.events.some(e => e.event === 'turn.end'))
    await woAliasClient.waitFor(() => woAliasClient.events.some(e => e.event === 'turn.end'))
    const woToolStart = agentClient.events.find(e => e.event === 'tool.start')!
    expect(woToolStart.data.payload).toMatchObject({ tool_name: 'ops_get_work_order', tool: 'ops_get_work_order' })
    const woToolEnd = agentClient.events.find(e => e.event === 'tool.end')!
    expect(woToolEnd.data.payload).toMatchObject({ tool_name: 'ops_get_work_order', tool: 'ops_get_work_order', ok: true, is_error: false })

    // 4. Switch into DM turn 1 (`roam_dm_uni_t1`) & attach a `roam:*` alias viewer -> all 3 watch ONE stream!
    service.registerRoamStream({
      roamId: dmRoamId1,
      profileId,
      actorId,
      displayName: '半格',
      scene: 'dm',
      workOrderId: woId,
      sceneLabel: '实时私聊中 · 与林晓',
    })
    const dmAliasClient = new LiveSseTestClient()
    cleanups.push(() => dmAliasClient.close())
    expect((await dmAliasClient.connect({ port, path: dmPath1, token: makeDmToken1() })).statusCode).toBe(200)
    await dmAliasClient.waitFor(() => dmAliasClient.events.some(e => e.event === 'stream.hello'))
    expect(service.subscriberCountFor(agentKey)).toBe(3)
    expect(service.subscriberCountFor(dmKey1)).toBe(1)

    service.recordRoamSessionEvent(dmRoamId1, 'turn/start', { turn: 2 })
    service.recordRoamAssistantStreamFrame(dmRoamId1, {
      type: 'chunk',
      turn: 2,
      step: 1,
      chunk: { type: 'text-delta', index: 0, text: '第一轮私聊回复' },
    })
    service.recordRoamSessionEvent(dmRoamId1, 'turn/end', { turn: 2, reason: { kind: 'completed' } })
    service.finishRoamStream(dmRoamId1, { reason: 'completed' })

    await agentClient.waitFor(() => agentClient.events.some(e => e.event === 'turn.completed' && e.data.payload.roam_id === dmRoamId1))
    await dmAliasClient.waitFor(() => dmAliasClient.events.some(e => e.event === 'turn.completed' && e.data.payload.roam_id === dmRoamId1))
    const dm1Completed = agentClient.events.find(e => e.event === 'turn.completed' && e.data.payload.roam_id === dmRoamId1)!
    expect(dm1Completed.data.meta).toEqual({
      profile_id: profileId,
      scene: 'dm',
      work_order_id: woId,
      roam_id: dmRoamId1,
      scene_label: '实时私聊中 · 与林晓',
    })

    // 5. After `roam_dm_uni_t1` retention expires -> ONLY `dmAliasClient` closes; `agentClient` & `woAliasClient` stay alive!
    await waitUntil(() => !service.hasRoamStream(dmRoamId1) && dmAliasClient.closed, 1500)
    expect(agentClient.closed).toBe(false)
    expect(woAliasClient.closed).toBe(false)
    expect(service.ringSnapshot(agentKey).length).toBeGreaterThan(0)

    // 6. Second sequential DM turn (`roam_dm_uni_t2`) on THE SAME open `agent:wpool_01` SSE connection!
    service.registerRoamStream({
      roamId: dmRoamId2,
      profileId,
      actorId,
      displayName: '半格',
      scene: 'dm',
      workOrderId: woId,
      sceneLabel: '实时私聊中 · 与林晓',
    })
    service.recordRoamAssistantStreamFrame(dmRoamId2, {
      type: 'chunk',
      turn: 3,
      step: 1,
      chunk: { type: 'text-delta', index: 0, text: '第二轮私聊回复' },
    })
    service.finishRoamStream(dmRoamId2, { reason: 'completed' })
    await agentClient.waitFor(() => agentClient.events.some(e => e.event === 'turn.completed' && e.data.payload.roam_id === dmRoamId2))

    // 7. Close work order (`closeWorkerStream`) -> ONLY `woAliasClient` closes; `agentClient` stays connected & sees `idle`!
    woActive = false
    service.setAgentScene(profileId, { scene: 'work_order', workOrderId: woId, roamId: '', sceneLabel: `工单协作 · ${woId}` })
    service.closeWorkerStream(woId, actorId, 'order_closed', { profileId })
    await waitUntil(() => woAliasClient.closed, 1000)
    expect(agentClient.closed).toBe(false)
    await agentClient.waitFor(() => agentClient.events.some(e => e.event === 'scene.switch' && e.data.meta?.scene === 'idle'))
    expect(service.ringSnapshot(agentKey).some(e => e.payload.delta === 'WO 统一流输出 #1')).toBe(true)
    expect(service.ringSnapshot(agentKey).some(e => e.payload.delta === '第一轮私聊回复')).toBe(true)
    expect(service.ringSnapshot(agentKey).some(e => e.payload.delta === '第二轮私聊回复')).toBe(true)
  })

  it('passes real Python T stream_grant.py <-> Node.js D end-to-end HTTP SSE interop for CM-017 v2 unified agent:{profile_id}', async () => {
    const tRepoDir = resolve(process.cwd(), '..', 'personal-assistant')
    const streamGrantPy = join(tRepoDir, 'agent_hub', 'stream_grant.py')
    if (!existsSync(streamGrantPy)) return

    const pyScript = [
      'import base64, json, sys, time',
      `sys.path.insert(0, ${JSON.stringify(tRepoDir)})`,
      'from agent_hub.stream_grant import make_agent_stream_key, derive_host_stream_key, sign_stream_grant_jwt, STREAM_PROTOCOL, STREAM_SCOPE, PROVIDER_WORKER',
      'master = b"agent-interop-master-secret-32b!"',
      'env_scope = "prod"',
      'host_uuid = "d-host-agent-interop-01"',
      'profile_id = "wpool_01"',
      'kid = "sk_agent_01"',
      'stream_key = make_agent_stream_key(profile_id)',
      'other_key = make_agent_stream_key("wpool_02")',
      'host_key = derive_host_stream_key(master, env_scope=env_scope, provider=PROVIDER_WORKER, host_machine_uuid=host_uuid, kid=kid)',
      'now = int(time.time())',
      'valid_claims = {',
      '  "v": 1, "iss": "agent-center", "aud": STREAM_PROTOCOL, "env_scope": env_scope,',
      '  "scope": STREAM_SCOPE, "jti": "stg_agent_py_1", "iat": now, "exp": now + 300,',
      '  "session_kind": "agent", "profile_id": profile_id,',
      '  "provider": PROVIDER_WORKER, "target_kind": "worker", "host_machine_uuid": host_uuid,',
      '  "work_order_id": f"AGENT:{profile_id}", "actor_id": f"worker_pool:{profile_id}", "agent_id": "ag_ctrl",',
      '  "instance_id": "", "run_id": profile_id, "stream_key": stream_key, "unified_stream_key": stream_key,',
      '  "viewer_role": "admin", "stream_session_id": "st_agent_py_01",',
      '}',
      'other_claims = dict(valid_claims, profile_id="wpool_02", work_order_id="AGENT:wpool_02", stream_key=other_key, unified_stream_key=other_key)',
      'out = {',
      '  "stream_key": stream_key,',
      '  "bundle": {',
      '    "ok": True, "schema": "dsh-stream-verify-keys/1", "protocol": STREAM_PROTOCOL,',
      '    "alg": "HS256", "env_scope": env_scope, "provider": PROVIDER_WORKER,',
      '    "host_machine_uuid": host_uuid, "active_kid": kid,',
      '    "keys": [{"kid": kid, "kty": "oct", "alg": "HS256", "k": base64.urlsafe_b64encode(host_key).decode("ascii").rstrip("=")}],',
      '    "clock_skew_sec": 30,',
      '  },',
      '  "valid_token": sign_stream_grant_jwt(host_key, kid=kid, claims=valid_claims),',
      '  "other_agent_token": sign_stream_grant_jwt(host_key, kid=kid, claims=other_claims),',
      '}',
      'print(json.dumps(out))',
    ].join('\n')

    const pyData = JSON.parse(execFileSync('python', ['-c', pyScript], { encoding: 'utf8', timeout: 15_000 }).trim()) as {
      stream_key: string
      bundle: StreamVerifyKeyBundle
      valid_token: string
      other_agent_token: string
    }
    expect(pyData.stream_key).toBe(makeAgentStreamKey('wpool_01'))

    const service: DshLiveStreamService = new DshLiveStreamService({
      resolveWorkerByStreamKey: () => undefined,
      resolveWorkerByTicketId: () => undefined,
      resolveAgentByProfileId: pid => (pid === 'wpool_01' ? {
        profileId: 'wpool_01',
        streamKey: 'agent:wpool_01',
        actorId: 'worker_pool:wpool_01',
        displayName: '半格',
        scene: 'audit',
        workOrderId: 'WO-STALE-01',
        roamId: 'roam_audit_py_1',
        sceneLabel: '静默巡检 · WO-STALE-01',
        running: true,
      } : undefined),
      envScope: () => 'prod',
      hostMachineUuid: 'd-host-agent-interop-01',
      skipProviderFile: true,
      allowLoopbackIdentityProbe: false,
      deltaCoalesceMs: 0,
    })
    cleanups.push(() => service.stop())
    expect(service.applyVerifyKeyBundle(pyData.bundle)).toBe(true)
    const { port } = await service.start()

    service.registerRoamStream({
      roamId: 'roam_audit_py_1',
      profileId: 'wpool_01',
      displayName: '半格',
      scene: 'audit',
      workOrderId: 'WO-STALE-01',
      sceneLabel: '静默巡检 · WO-STALE-01',
    })
    const path = `${LIVE_STREAM_BASE_PATH}/sessions/${encodeURIComponent(pyData.stream_key)}/events`

    const okClient = new LiveSseTestClient()
    cleanups.push(() => okClient.close())
    expect((await okClient.connect({ port, path, token: pyData.valid_token })).statusCode).toBe(200)
    await okClient.waitFor(() => okClient.events.some(e => e.event === 'stream.hello'))
    expect(okClient.events[0]!.data.meta).toEqual({
      profile_id: 'wpool_01',
      scene: 'audit',
      work_order_id: 'WO-STALE-01',
      roam_id: 'roam_audit_py_1',
      scene_label: '静默巡检 · WO-STALE-01',
    })

    service.recordRoamAssistantStreamFrame('roam_audit_py_1', {
      type: 'chunk',
      turn: 1,
      step: 1,
      chunk: { type: 'text-delta', index: 0, text: 'T->D 统一 agent:wpool_01 流跨语言互通成功' },
    })
    await okClient.waitFor(() => okClient.events.some(e => e.event === 'text.delta'))
    const textEv = okClient.events.find(e => e.event === 'text.delta')!
    expect(textEv.data.payload.delta).toBe('T->D 统一 agent:wpool_01 流跨语言互通成功')
    expect(textEv.data.meta?.scene).toBe('audit')

    const crossClient = new LiveSseTestClient()
    expect((await crossClient.connect({ port, path, token: pyData.other_agent_token })).statusCode).toBe(403)
    crossClient.close()
  })

  it('CM-069: accepts grant TTL up to 86400s (600/1800/86400), defaults clock skew to 120s (dynamic clamp 300s), and never drops active SSE on post-handshake exp', async () => {
    expect(MAX_GRANT_TTL_SEC).toBe(86_400)
    expect(DEFAULT_CLOCK_SKEW_SEC).toBe(120)
    expect(MAX_CLOCK_SKEW_SEC).toBe(300)

    const keyBuf = Buffer.from('cm069-grant-ttl-skew-secret-32b!', 'utf8')
    const kid = 'sk_cm069'
    const hostUuid = 'host-uuid-d-001'
    const woId = 'WO-20261231-CM069'
    const actorId = `worker:${woId}:W1`
    const streamKey = makeWorkerStreamKey(woId, actorId)
    const keysByKid = new Map<string, Buffer>([[kid, keyBuf]])
    const baseNowSec = Math.floor(Date.now() / 1000)

    const verify = (claimsOverride: Record<string, unknown>, opts: { nowSec?: number; clockSkewSec?: number } = {}) =>
      verifyStreamGrantToken({
        token: signTestJwt(keyBuf, kid, makeDefaultClaims({
          work_order_id: woId,
          actor_id: actorId,
          stream_key: streamKey,
          host_machine_uuid: hostUuid,
          iat: baseNowSec,
          exp: baseNowSec + 600,
          ...claimsOverride,
        })),
        keysByKid,
        expectedStreamKey: streamKey,
        expectedHostMachineUuid: hostUuid,
        expectedEnvScope: 'prod',
        nowSec: opts.nowSec ?? baseNowSec,
        clockSkewSec: opts.clockSkewSec,
      })

    // Direct token verification: TTL 600 / 1800 / 86400 all pass; 86401 / exp <= iat / iat <= 0 fail with 401 invalid_token
    for (const ttl of [600, 1800, 86_400]) {
      expect(verify({ iat: baseNowSec, exp: baseNowSec + ttl })).toMatchObject({ ok: true })
    }
    for (const bad of [
      { iat: baseNowSec, exp: baseNowSec + 86_401 },
      { iat: baseNowSec, exp: baseNowSec },
      { iat: 0, exp: 600 },
    ]) {
      expect(verify(bad)).toMatchObject({
        ok: false,
        status: 401,
        code: 'invalid_token',
        message: 'Token 有效期声明无效',
      })
    }

    // Default clockSkewSec = 120s (when omitted)
    expect(verify({ iat: baseNowSec, exp: baseNowSec + 600 }, { nowSec: baseNowSec - 100 })).toMatchObject({ ok: true })
    expect(verify({ iat: baseNowSec, exp: baseNowSec + 600 }, { nowSec: baseNowSec + 600 + 100 })).toMatchObject({ ok: true })
    expect(verify({ iat: baseNowSec, exp: baseNowSec + 600 }, { nowSec: baseNowSec - 121 })).toMatchObject({
      ok: false,
      status: 401,
      code: 'token_expired',
    })
    expect(verify({ iat: baseNowSec, exp: baseNowSec + 600 }, { nowSec: baseNowSec + 600 + 121 })).toMatchObject({
      ok: false,
      status: 401,
      code: 'token_expired',
    })

    // Dynamic clockSkewSec up to 300s (clamped at MAX_CLOCK_SKEW_SEC = 300)
    expect(verify({ iat: baseNowSec, exp: baseNowSec + 600 }, { nowSec: baseNowSec + 600 + 220, clockSkewSec: 240 })).toMatchObject({ ok: true })
    expect(verify({ iat: baseNowSec, exp: baseNowSec + 600 }, { nowSec: baseNowSec + 600 + 241, clockSkewSec: 240 })).toMatchObject({
      ok: false,
      status: 401,
      code: 'token_expired',
    })
    expect(verify({ iat: baseNowSec, exp: baseNowSec + 600 }, { nowSec: baseNowSec + 600 + 290, clockSkewSec: 600 })).toMatchObject({ ok: true })
    expect(verify({ iat: baseNowSec, exp: baseNowSec + 600 }, { nowSec: baseNowSec + 600 + 301, clockSkewSec: 600 })).toMatchObject({
      ok: false,
      status: 401,
      code: 'token_expired',
    })

    // Live HTTP SSE handshake + dynamic verify-keys bundle + post-handshake zero-exp-kickout invariant
    let fakeNowMs = baseNowSec * 1000
    const targets = new Map<string, ResolvedWorkerStreamTarget>([
      [streamKey, {
        streamKey,
        workOrderId: woId,
        actorId,
        ticketId: 'tk_cm069',
        sessionId: 'worker-tk_cm069',
        instanceId: 'inst_w1',
        runId: 'run_w1',
        status: 'active',
        running: true,
      }],
    ])
    const service = new DshLiveStreamService({
      resolveWorkerByStreamKey: sk => targets.get(sk),
      resolveWorkerByTicketId: tid => (tid === 'tk_cm069' ? targets.get(streamKey) : undefined),
      envScope: () => 'prod',
      hostMachineUuid: hostUuid,
      skipProviderFile: true,
      allowLoopbackIdentityProbe: false,
      deltaCoalesceMs: 0,
      heartbeatIntervalMs: 60,
      nowMs: () => fakeNowMs,
    })
    cleanups.push(() => service.stop())

    const applyBundle = (clockSkewSec?: number) => {
      expect(service.applyVerifyKeyBundle({
        ok: true,
        schema: 'dsh-stream-verify-keys/1',
        protocol: LIVE_STREAM_PROTOCOL,
        alg: 'HS256',
        env_scope: 'prod',
        provider: LIVE_STREAM_PROVIDER,
        host_machine_uuid: hostUuid,
        active_kid: kid,
        keys: [{ kid, kty: 'oct', alg: 'HS256', k: keyBuf.toString('base64url') }],
        ...(clockSkewSec !== undefined ? { clock_skew_sec: clockSkewSec } : {}),
      })).toBe(true)
    }
    // Omit clock_skew_sec initially so service relies on DEFAULT_CLOCK_SKEW_SEC = 120
    applyBundle(undefined)

    const { port } = await service.start()
    const path = `${LIVE_STREAM_BASE_PATH}/sessions/${encodeURIComponent(streamKey)}/events`
    const probe = async (claimsOverride: Record<string, unknown>) => {
      const c = new LiveSseTestClient()
      cleanups.push(() => c.close())
      const r = await c.connect({
        port,
        path,
        token: signTestJwt(keyBuf, kid, makeDefaultClaims({
          work_order_id: woId,
          actor_id: actorId,
          stream_key: streamKey,
          host_machine_uuid: hostUuid,
          iat: baseNowSec,
          exp: baseNowSec + 600,
          ...claimsOverride,
        })),
      })
      c.close()
      return r
    }

    // HTTP SSE handshake accepts TTL=600, 1800, 86400 and rejects 86401
    for (const ttl of [600, 1800, 86_400]) {
      expect((await probe({ iat: baseNowSec, exp: baseNowSec + ttl })).statusCode).toBe(200)
    }
    const overMaxRes = await probe({ iat: baseNowSec, exp: baseNowSec + 86_401 })
    expect(overMaxRes.statusCode).toBe(401)
    expect(overMaxRes.bodyText).toContain('Token 有效期声明无效')

    // Default 120s skew on live HTTP service: -100s passes, -130s fails
    expect((await probe({ iat: baseNowSec - 700, exp: baseNowSec - 100 })).statusCode).toBe(200)
    expect((await probe({ iat: baseNowSec - 730, exp: baseNowSec - 130 })).statusCode).toBe(401)

    // Dynamic verify-keys clock_skew_sec = 240: -220s passes, -250s fails
    applyBundle(240)
    expect((await probe({ iat: baseNowSec - 820, exp: baseNowSec - 220 })).statusCode).toBe(200)
    expect((await probe({ iat: baseNowSec - 850, exp: baseNowSec - 250 })).statusCode).toBe(401)

    // Dynamic verify-keys clock_skew_sec = 600 -> clamped to 300: -290s passes, -310s fails
    applyBundle(600)
    expect((await probe({ iat: baseNowSec - 890, exp: baseNowSec - 290 })).statusCode).toBe(200)
    expect((await probe({ iat: baseNowSec - 910, exp: baseNowSec - 310 })).statusCode).toBe(401)

    // Post-handshake invariant: established SSE stream stays alive long after exp without stream.renew
    const longClient = new LiveSseTestClient()
    cleanups.push(() => longClient.close())
    const conn = await longClient.connect({
      port,
      path,
      token: signTestJwt(keyBuf, kid, makeDefaultClaims({
        work_order_id: woId,
        actor_id: actorId,
        stream_key: streamKey,
        host_machine_uuid: hostUuid,
        iat: baseNowSec,
        exp: baseNowSec + 600,
      })),
    })
    expect(conn.statusCode).toBe(200)
    await longClient.waitFor(() => longClient.events.some(e => e.event === 'stream.hello'))

    // Advance service clock 2 hours past token exp (exp = +600s, now = +7200s)
    fakeNowMs += 7_200_000
    await longClient.waitFor(() => longClient.events.some(e => e.event === 'stream.heartbeat'))
    expect(longClient.closed).toBe(false)

    service.recordAssistantStreamFrame('tk_cm069', {
      type: 'chunk',
      turn: 1,
      step: 1,
      chunk: { type: 'text-delta', index: 0, text: '建连后超 exp 长流仍持续保活' },
    })
    await longClient.waitFor(() => longClient.events.some(e => e.event === 'text.delta'))
    expect(longClient.closed).toBe(false)
    expect(longClient.events.find(e => e.event === 'text.delta')!.data.payload.delta).toBe('建连后超 exp 长流仍持续保活')
  })
})
