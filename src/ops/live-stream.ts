/**
 * On-demand read-only DSH Live Stream server (`CM-016 / dsh-live-stream/1`) for SuperAgent Workers (`provider="dsh-worker"`).
 *
 * Security, Isolation & Performance Invariants:
 * 1. Zero subscribers -> zero external traffic, zero heartbeat timers, zero disk/SQLite writes.
 * 2. Loopback-only (`127.0.0.1`) HTTP `GET` read-only server exposing ONLY `/dsh-stream/v1/health`
 *    and `/dsh-stream/v1/sessions/:stream_key/events`. Never accepts mutations or prompt injection.
 * 3. Strict 1:1 Worker binding (`wo:{work_order_id}:worker:{actor_id}`): never leaks Router (`masterId`),
 *    `kb_summary` sessions, or any other work order's output.
 * 4. Offline HS256 JWT (`typ="DSH-STREAM"`) verification via `node:crypto` (`timingSafeEqual`) using
 *    host-isolated verify keys synced from Agent Center T strictly in memory (NEVER persisted to disk or logged).
 * 5. Pure in-memory bounded ring buffer per `stream_key` (<= 300 events and <= 512 KiB), 100ms / 1 KiB
 *    delta coalescing, <= 16 KiB single-frame cap, mandatory credential/secret/base64-image redaction,
 *    <= 1s disconnect cleanup, and non-blocking slow-consumer cutoff (> 256 KiB queue or > 10s stall).
 * 6. Silent observation with zero user consent prompts (Dedicated Agent-PC rule).
 */
import { createHmac, timingSafeEqual } from 'node:crypto'
import { existsSync, mkdirSync, readFileSync, renameSync, unlinkSync, writeFileSync } from 'node:fs'
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http'
import type { AddressInfo } from 'node:net'
import { homedir } from 'node:os'
import { dirname, join, resolve } from 'node:path'

export const LIVE_STREAM_PROTOCOL = 'dsh-live-stream/1'
export const LIVE_STREAM_PROVIDER_SCHEMA = 'dsh-live-stream-provider/1'
export const LIVE_STREAM_SERVICE = 'dsh.live-stream'
export const LIVE_STREAM_PROVIDER = 'dsh-worker'
export const LIVE_STREAM_SCOPE = 'dsh.stream.read'
export const LIVE_STREAM_ISSUER = 'agent-center'
export const LIVE_STREAM_BASE_PATH = '/dsh-stream/v1'
export const LIVE_STREAM_PROVIDER_FILENAME = 'dsh-worker.json'
export const LIVE_STREAM_KEY_BUNDLE_SCHEMA = 'dsh-stream-verify-keys/1'

export const DEFAULT_RING_MAX_EVENTS = 300
export const DEFAULT_RING_MAX_BYTES = 512 * 1024
export const DEFAULT_DELTA_COALESCE_MS = 100
export const DEFAULT_DELTA_FLUSH_BYTES = 1024
export const DEFAULT_MAX_FRAME_BYTES = 16 * 1024
export const DEFAULT_HEARTBEAT_INTERVAL_MS = 15_000
export const DEFAULT_SLOW_CONSUMER_MAX_QUEUE_BYTES = 256 * 1024
export const DEFAULT_SLOW_CONSUMER_MAX_BLOCK_MS = 10_000
export const DEFAULT_ROAM_STREAM_RETENTION_MS = 60_000
export const MAX_GRANT_TTL_SEC = 86_400
export const DEFAULT_CLOCK_SKEW_SEC = 120
export const MAX_CLOCK_SKEW_SEC = 300

const SAFE_KEY_PART_RE = /^[A-Za-z0-9._:-]{1,96}$/
const STREAM_KEY_RE = /^[A-Za-z0-9._:-]{1,128}$/
const MACHINE_UUID_RE = /^[A-Za-z0-9_.:-]{1,128}$/

export type LiveStreamScene = 'work_order' | 'dm' | 'roam' | 'audit' | 'idle'

export interface LiveStreamMeta {
  profile_id: string
  scene: LiveStreamScene
  work_order_id: string
  roam_id: string
  scene_label: string
}

export type LiveStreamEventType =
  | 'stream.hello'
  | 'scene.switch'
  | 'turn.start'
  | 'thinking.delta'
  | 'text.delta'
  | 'tool.start'
  | 'tool.delta'
  | 'tool.end'
  | 'subagent.state'
  | 'turn.end'
  | 'turn.completed'
  | 'stream.notice'
  | 'stream.heartbeat'

export interface LiveStreamEnvelope {
  v: 1
  seq: number
  ts: string
  type: LiveStreamEventType
  source: 'worker'
  work_order_id: string
  actor_id: string
  turn_id: string
  replay: boolean
  meta?: LiveStreamMeta
  payload: Record<string, unknown>
}

export interface StreamVerifyKeyEntry {
  kid: string
  kty?: string
  alg?: string
  k: string
}

export interface StreamVerifyKeyBundle {
  ok?: boolean
  schema?: string
  protocol?: string
  alg?: string
  env_scope?: string
  provider?: string
  host_machine_uuid?: string
  active_kid?: string
  keys?: StreamVerifyKeyEntry[]
  clock_skew_sec?: number
  refresh_after_sec?: number
}

export interface StreamProviderDeclaration {
  schema: typeof LIVE_STREAM_PROVIDER_SCHEMA
  service: typeof LIVE_STREAM_SERVICE
  provider: typeof LIVE_STREAM_PROVIDER
  host: '127.0.0.1'
  port: number
  pid: number
  started_at: string
  base_path: typeof LIVE_STREAM_BASE_PATH
}

export interface VerifiedStreamGrantClaims {
  v: number
  iss: string
  aud: string
  env_scope?: string
  scope: string
  jti?: string
  iat: number
  exp: number
  provider: string
  session_kind?: string
  roam_id?: string
  profile_id?: string
  target_kind?: string
  host_machine_uuid: string
  work_order_id: string
  actor_id?: string
  agent_id?: string
  instance_id?: string
  run_id?: string
  stream_key: string
  unified_stream_key?: string
  viewer_role?: string
  viewer_id?: string
  stream_session_id?: string
}

export interface ResolvedWorkerStreamTarget {
  streamKey: string
  workOrderId: string
  actorId: string
  ticketId: string
  sessionId: string
  /** Persistent Worker pool ID (`wpool_XX`, CM-017 v2); when set, routes into unified `agent:<profileId>` buffer. */
  profileId?: string
  displayName?: string
  scene?: LiveStreamScene
  roamId?: string
  sceneLabel?: string
  runId?: string
  instanceId?: string
  status: 'active' | 'paused'
  running: boolean
}

export interface ResolvedAgentStreamTarget {
  profileId: string
  streamKey: string
  actorId: string
  displayName?: string
  scene: LiveStreamScene
  workOrderId: string
  roamId: string
  sceneLabel: string
  running: boolean
}

export interface StreamTokenVerifyResult {
  ok: true
  kid: string
  claims: VerifiedStreamGrantClaims
}

export interface StreamTokenVerifyFailure {
  ok: false
  status: 401 | 403
  code: string
  message: string
  unknownKid?: string
}

export type StreamTokenVerification = StreamTokenVerifyResult | StreamTokenVerifyFailure

export interface ResolveHostMachineUuidOptions {
  explicitUuid?: string
  env?: NodeJS.ProcessEnv
  platform?: NodeJS.Platform
  homeDir?: string
  fetchImpl?: typeof fetch
  allowLoopbackProbe?: boolean
  loopbackTimeoutMs?: number
}

export interface DshLiveStreamServiceOptions {
  /** Resolves a `stream_key` strictly to an active/paused Worker target (never Router or `kb_summary`). */
  resolveWorkerByStreamKey: (streamKey: string) => ResolvedWorkerStreamTarget | undefined
  /** Resolves a Worker `ticketId` to its active/paused `(workOrderId, actorId, streamKey)` identity. */
  resolveWorkerByTicketId: (ticketId: string) => ResolvedWorkerStreamTarget | undefined
  /** Resolves a persistent Worker `profile_id` (`wpool_XX`) to its CM-017 v2 unified `agent:<profile_id>` target. */
  resolveAgentByProfileId?: (profileId: string) => ResolvedAgentStreamTarget | undefined
  /** Fetches fresh host-scoped HS256 verify keys from Agent Center T (`GET /org/stream/verify-keys`). */
  fetchVerifyKeys?: (hostMachineUuid: string, signal?: AbortSignal) => Promise<StreamVerifyKeyBundle | undefined>
  /** Optional current environment scope (`prod` or `demo`) for strict `env_scope` claim enforcement. */
  envScope?: () => string | undefined
  /** Optional explicit host machine UUID override (otherwise resolved read-only from `ops-bridge` / env). */
  hostMachineUuid?: string
  /** Optional explicit provider discovery directory (overrides `OPS_STREAM_PROVIDER_DIR` / default). */
  providerDir?: string
  /** Skip writing the provider discovery JSON file (e.g. isolated unit tests). */
  skipProviderFile?: boolean
  /** Loopback bind port (defaults to `0` for OS-assigned ephemeral free port on `127.0.0.1`). */
  port?: number
  /** Bounded ring-buffer event count cap per `stream_key` (default `300`). */
  maxRingEvents?: number
  /** Bounded ring-buffer byte cap per `stream_key` (default `512 KiB`). */
  maxRingBytes?: number
  /** Delta coalescing window in ms (default `100` ms). */
  deltaCoalesceMs?: number
  /** Immediate flush byte threshold for delta coalescing (default `1024` B). */
  deltaFlushBytes?: number
  /** Maximum single SSE frame `data` byte length (default `16 KiB`). */
  maxFrameBytes?: number
  /** SSE heartbeat interval in ms (default `15_000` ms). */
  heartbeatIntervalMs?: number
  /** Slow-consumer buffered queue cutoff in bytes (default `256 KiB`). */
  slowConsumerMaxQueueBytes?: number
  /** Slow-consumer continuous backpressure timeout in ms (default `10_000` ms). */
  slowConsumerMaxBlockMs?: number
  /** Minimum interval between on-demand unknown-kid verify-key refreshes (default `2_000` ms). */
  unknownKidRefreshCooldownMs?: number
  /** Tail-buffer retention window (ms) kept in memory after a roaming turn finishes before destroying `roam:{roam_id}` (default `60_000` ms). */
  roamRetentionMs?: number
  /** Clock function (ms since epoch) for deterministic tests. */
  nowMs?: () => number
  /** Optional process env & platform overrides for tests. */
  env?: NodeJS.ProcessEnv
  platform?: NodeJS.Platform
  fetchImpl?: typeof fetch
  allowLoopbackIdentityProbe?: boolean
  logger?: {
    info?: (msg: string, ...args: unknown[]) => void
    warn?: (msg: string, ...args: unknown[]) => void
  }
}

/** Builds the canonical T-aligned `stream_key` for a Worker instance (`wo:{woId}:worker:{actorId}`). */
export function makeWorkerStreamKey(workOrderId: string, actorId: string): string {
  const wo = String(workOrderId ?? '').trim()
  const act = String(actorId ?? '').trim()
  if (!SAFE_KEY_PART_RE.test(wo) || !SAFE_KEY_PART_RE.test(act)) {
    throw new Error(`Invalid stream_key components: work_order_id=${wo}, actor_id=${act}`)
  }
  const key = `wo:${wo}:worker:${act}`
  if (!STREAM_KEY_RE.test(key)) {
    throw new Error(`Generated stream_key exceeds allowed format: ${key}`)
  }
  return key
}

/** Parses a canonical Worker `stream_key` (`wo:{work_order_id}:worker:{actor_id}`). */
export function parseWorkerStreamKey(streamKey: string): { workOrderId: string; actorId: string } | null {
  const raw = String(streamKey ?? '').trim()
  if (!STREAM_KEY_RE.test(raw)) return null
  const match = /^wo:([^:]+):worker:(.+)$/.exec(raw)
  if (!match) return null
  const workOrderId = match[1]!.trim()
  const actorId = match[2]!.trim()
  if (!workOrderId || !actorId) return null
  return { workOrderId, actorId }
}

/** Builds the canonical CM-016 `stream_key` for an isolated AI roaming turn (`roam:{roam_id}`). */
export function makeRoamStreamKey(roamId: string): string {
  const rid = String(roamId ?? '').trim()
  if (!SAFE_KEY_PART_RE.test(rid)) {
    throw new Error(`Invalid roam stream_key component: roam_id=${rid}`)
  }
  const key = `roam:${rid}`
  if (!STREAM_KEY_RE.test(key)) {
    throw new Error(`Generated roam stream_key exceeds allowed format: ${key}`)
  }
  return key
}

/** Parses a canonical CM-016 roaming `stream_key` (`roam:{roam_id}`). */
export function parseRoamStreamKey(streamKey: string): { roamId: string } | null {
  const raw = String(streamKey ?? '').trim()
  if (!STREAM_KEY_RE.test(raw)) return null
  const match = /^roam:([A-Za-z0-9._:-]+)$/.exec(raw)
  if (!match) return null
  const roamId = match[1]!.trim()
  return roamId ? { roamId } : null
}

/** Builds the canonical CM-017 v2 unified single-Worker `stream_key` (`agent:{profile_id}`). */
export function makeAgentStreamKey(profileId: string): string {
  const pid = String(profileId ?? '').trim()
  if (!SAFE_KEY_PART_RE.test(pid)) {
    throw new Error(`Invalid agent stream_key component: profile_id=${pid}`)
  }
  const key = `agent:${pid}`
  if (!STREAM_KEY_RE.test(key)) {
    throw new Error(`Generated agent stream_key exceeds allowed format: ${key}`)
  }
  return key
}

/** Parses a canonical CM-017 v2 unified single-Worker `stream_key` (`agent:{profile_id}`). */
export function parseAgentStreamKey(streamKey: string): { profileId: string } | null {
  const raw = String(streamKey ?? '').trim()
  if (!STREAM_KEY_RE.test(raw)) return null
  const match = /^agent:([A-Za-z0-9._:-]+)$/.exec(raw)
  if (!match) return null
  const profileId = match[1]!.trim()
  return profileId ? { profileId } : null
}

function defaultSceneLabel(scene: LiveStreamScene, workOrderId?: string, roamId?: string): string {
  const wo = String(workOrderId ?? '').trim()
  const rid = String(roamId ?? '').trim()
  switch (scene) {
    case 'work_order':
      return wo ? `工单协作 · ${wo}` : '工单协作中'
    case 'dm':
      return '实时私聊中'
    case 'roam':
      return '茶水间漫游中'
    case 'audit':
      return wo ? `静默巡检 · ${wo}` : '工单静默巡检中'
    case 'idle':
    default:
      return wo ? `工单待命 · ${wo}` : (rid ? `待命 · ${rid}` : '空闲待命')
  }
}

/** Resolves the stream-providers discovery directory (`OPS_STREAM_PROVIDER_DIR` or platform default). */
export function resolveStreamProviderDir(opts: {
  providerDir?: string
  env?: NodeJS.ProcessEnv
  platform?: NodeJS.Platform
  homeDir?: string
} = {}): string {
  if (opts.providerDir && opts.providerDir.trim()) {
    return resolve(opts.providerDir.trim())
  }
  const env = opts.env ?? process.env
  const envDir = String(env.OPS_STREAM_PROVIDER_DIR ?? '').trim()
  if (envDir) return resolve(envDir)
  const platform = opts.platform ?? process.platform
  if (platform === 'win32') {
    const programData = String(env.ProgramData || env.PROGRAMDATA || 'C:\\ProgramData').trim() || 'C:\\ProgramData'
    return join(programData, 'PyCCD', 'ops-bridge', 'runtime', 'stream-providers')
  }
  const home = opts.homeDir ?? homedir()
  return join(home, '.pyccd', 'ops-bridge', 'runtime', 'stream-providers')
}

export function resolveStreamProviderFilePath(opts: Parameters<typeof resolveStreamProviderDir>[0] = {}): string {
  return join(resolveStreamProviderDir(opts), LIVE_STREAM_PROVIDER_FILENAME)
}

function normalizeMachineUuid(raw: unknown): string {
  const val = String(raw ?? '').trim()
  return val && MACHINE_UUID_RE.test(val) ? val : ''
}

function readUuidFromJsonFile(filePath: string): string {
  try {
    if (!existsSync(filePath)) return ''
    const parsed = JSON.parse(readFileSync(filePath, 'utf8')) as Record<string, unknown>
    if (!parsed || typeof parsed !== 'object') return ''
    const machine = parsed.machine && typeof parsed.machine === 'object'
      ? (parsed.machine as Record<string, unknown>)
      : undefined
    return (
      normalizeMachineUuid(machine?.machine_uuid)
      || normalizeMachineUuid(parsed.machine_uuid)
      || normalizeMachineUuid(parsed.cached_machine_uuid)
    )
  } catch {
    return ''
  }
}

/**
 * Resolves this host's `host_machine_uuid` strictly in read-only mode (env override -> local `ops-bridge`
 * discovery/state JSON -> optional loopback `GET http://127.0.0.1:<port>/api/v1/identity`).
 */
export async function resolveHostMachineUuid(opts: ResolveHostMachineUuidOptions = {}): Promise<string> {
  const explicit = normalizeMachineUuid(opts.explicitUuid)
  if (explicit) return explicit

  const env = opts.env ?? process.env
  for (const key of [
    'OPS_HOST_MACHINE_UUID',
    'DSH_OPS_HOST_MACHINE_UUID',
    'DOT_WORKER_HOST_MACHINE_UUID',
    'OPS_MACHINE_UUID',
  ]) {
    const candidate = normalizeMachineUuid(env[key])
    if (candidate) return candidate
  }

  const platform = opts.platform ?? process.platform
  const home = opts.homeDir ?? homedir()
  const fileCandidates: string[] = []
  const explicitStateDir = String(env.OPS_PLUGIN_STATE_DIR || env.OPS_MSGCENTER_STATE_DIR || '').trim()
  if (explicitStateDir) {
    fileCandidates.push(join(resolve(explicitStateDir), 'runtime.json'))
    fileCandidates.push(join(resolve(explicitStateDir), 'state.json'))
  }
  if (platform === 'win32') {
    const programData = String(env.ProgramData || env.PROGRAMDATA || 'C:\\ProgramData').trim() || 'C:\\ProgramData'
    fileCandidates.push(join(programData, 'OpsBridge', 'runtime.json'))
    const localAppData = String(env.LOCALAPPDATA ?? '').trim()
    if (localAppData) {
      fileCandidates.push(join(localAppData, 'PyCCD', 'ops-bridge', 'runtime.json'))
      fileCandidates.push(join(localAppData, 'PyCCD', 'ops-bridge', 'state.json'))
    }
  }
  fileCandidates.push(join(home, '.pyccd', 'ops-bridge', 'runtime.json'))
  fileCandidates.push(join(home, '.pyccd', 'ops-bridge', 'state.json'))

  for (const filePath of fileCandidates) {
    const found = readUuidFromJsonFile(filePath)
    if (found) return found
  }

  if (opts.allowLoopbackProbe !== false) {
    const fetchFn = opts.fetchImpl ?? globalThis.fetch
    if (typeof fetchFn === 'function') {
      const rawPort = Number(env.OPS_MSGCENTER_PORT || 47800)
      const port = Number.isInteger(rawPort) && rawPort >= 1024 && rawPort <= 65535 ? rawPort : 47800
      const timeoutMs = Math.max(200, Math.min(opts.loopbackTimeoutMs ?? 1500, 5000))
      const ac = new AbortController()
      const timer = setTimeout(() => ac.abort(), timeoutMs)
      timer.unref?.()
      try {
        const resp = await fetchFn(`http://127.0.0.1:${port}/api/v1/identity`, {
          method: 'GET',
          headers: { Accept: 'application/json' },
          signal: ac.signal,
        })
        if (resp.ok) {
          const data = (await resp.json()) as Record<string, unknown>
          const machine = data?.machine && typeof data.machine === 'object'
            ? (data.machine as Record<string, unknown>)
            : undefined
          const uuid = (
            normalizeMachineUuid(data?.machine_uuid)
            || normalizeMachineUuid(machine?.machine_uuid)
          )
          if (uuid) return uuid
        }
      } catch {
        // Loopback ops-bridge not running or unreachable; fall through gracefully.
      } finally {
        clearTimeout(timer)
      }
    }
  }

  return ''
}

// ==================== Mandatory Output Redaction & Base64 Image Stripping ====================

const SENSITIVE_FIELD_NAMES = new Set([
  'password',
  'passwd',
  'pwd',
  'secret',
  'client_secret',
  'api_key',
  'apikey',
  'access_token',
  'refresh_token',
  'auth_token',
  'bot_token',
  'worker_token',
  'stream_grant_token',
  'roam_token',
  'lease_token',
  'model_lease',
  'model_lease_token',
  'authorization',
  'cookie',
  'set-cookie',
  'set_cookie',
  'private_key',
  'signing_secret',
  'x-bot-token',
  'x-ops-ui-token',
  'x-ops-token',
  'x-pyccd-caller-token',
  'x-agent-signature',
  'qianfan_password',
])

const IMAGE_BINARY_FIELD_NAMES = new Set([
  'image',
  'image_base64',
  'image_data',
  'data_url',
  'b64_json',
  'screenshot_base64',
  'base64',
  'png_base64',
  'jpeg_base64',
])

const REDACTION_PATTERNS: ReadonlyArray<[RegExp, string | ((...args: string[]) => string)]> = [
  // PEM private key blocks (must run before single-line patterns)
  [/-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----/g, '[REDACTED_PRIVATE_KEY]'],
  // Inline base64 images / data URLs (strictly forbidden in SSE frames)
  [/data:image\/[a-zA-Z0-9.+-]+;base64,[A-Za-z0-9+/=\s]{16,}/gi, '[IMAGE_BASE64_OMITTED]'],
  // Platform bot, worker, roam, & model-lease credentials
  [/\bopsbot_[A-Za-z0-9._-]{4,}\b/g, '[REDACTED_OPSBOT_TOKEN]'],
  [/\bopsworker_[A-Za-z0-9._-]{4,}\b/g, '[REDACTED_OPSWORKER_TOKEN]'],
  [/\brhtk_[A-Za-z0-9._-]{4,}\b/g, '[REDACTED_ROAM_TOKEN]'],
  [/\b(?:ml_roam|mltk)_[A-Za-z0-9._-]{4,}\b/g, '[REDACTED_MODEL_LEASE]'],
  // Standard 3-part JWTs (e.g. eyJ... . eyJ... . sig)
  [/\beyJ[A-Za-z0-9_-]{6,}\.eyJ[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\b/g, '[REDACTED_JWT]'],
  // Bearer headers / tokens
  [/(\bBearer\s+)[A-Za-z0-9._~+/=-]{8,}/gi, '$1[REDACTED]'],
  // LLM / cloud API keys (`sk-...`, `sk-proj-...`, `sk-ant-...`)
  [/\bsk-(?:proj-|ant-|live-|test-)?[A-Za-z0-9_-]{12,}\b/g, '[REDACTED_API_KEY]'],
  // Cookie & Set-Cookie headers
  [/(\b(?:Set-)?Cookie\s*[:=]\s*)[^\r\n;]+(?:;[^\r\n]*)?/gi, '$1[REDACTED_COOKIE]'],
  // Platform / internal custom auth headers (`X-Ops-*`, `X-Bot-Token`, `X-Agent-Signature`, `X-PyCCD-Caller-Token`)
  [/(\b(?:X-Ops-[A-Za-z0-9-]+|X-Bot-Token|X-Agent-Signature|X-PyCCD-Caller-Token|X-Caller-Token)\s*[:=]\s*)[^\s"',;}\]]+/gi, '$1[REDACTED]'],
  // JSON-quoted sensitive key/value pairs: `"password": "secret"`, `"roam_token": "..."`, `"lease_token": "..."`
  [
    /("(?:password|passwd|secret|client_secret|api_key|apikey|access_token|refresh_token|auth_token|bot_token|worker_token|stream_grant_token|roam_token|lease_token|model_lease_token|private_key|signing_secret|cookie|set_cookie|authorization|qianfan_password)"\s*:\s*")([^"\\]*(?:\\.[^"\\]*)*)(")/gi,
    '$1[REDACTED]$3',
  ],
  // Query / env / INI assignments: `password=xxx`, `BOT_TOKEN=xxx`, `ROAM_TOKEN=xxx`, `LEASE_TOKEN=xxx`
  [
    /(\b(?:[A-Z0-9_]*(?:TOKEN|SECRET|PASSWORD|PASSWD|API_KEY|APIKEY|PRIVATE_KEY|COOKIE)|password|passwd|secret|api_key|apikey|access_token|refresh_token|bot_token|worker_token|roam_token|lease_token|qianfan_password)\s*[:=]\s*)(?:"[^"]*"|'[^']*'|[^\s&,;}\]]+)/gi,
    '$1[REDACTED]',
  ],
]

/** Redacts all credentials, tokens, JWTs, cookies, private keys, passwords, and base64 images from arbitrary text. */
export function redactLiveStreamText(input: string): string {
  if (!input) return ''
  let out = String(input)
  for (const [pattern, replacement] of REDACTION_PATTERNS) {
    out = typeof replacement === 'string'
      ? out.replace(pattern, replacement)
      : out.replace(pattern, replacement)
  }
  return out
}

/** Recursively sanitizes structured objects/arrays before serialization into SSE payloads. */
export function sanitizeLiveStreamValue(value: unknown, maxDepth = 4): unknown {
  if (value === null || value === undefined) return value
  if (typeof value === 'string') return redactLiveStreamText(value)
  if (typeof value === 'number' || typeof value === 'boolean') return value
  if (maxDepth <= 0) return '[TRUNCATED]'
  if (Array.isArray(value)) {
    return value.slice(0, 32).map(item => sanitizeLiveStreamValue(item, maxDepth - 1))
  }
  if (typeof value === 'object') {
    const out: Record<string, unknown> = {}
    const entries = Object.entries(value as Record<string, unknown>)
    for (const [k, v] of entries.slice(0, 64)) {
      const lower = k.trim().toLowerCase()
      if (IMAGE_BINARY_FIELD_NAMES.has(lower) && typeof v === 'string' && v.length > 64) {
        out[k] = '[IMAGE_BASE64_OMITTED]'
        continue
      }
      if (SENSITIVE_FIELD_NAMES.has(lower) || lower.startsWith('x-ops-') || lower.endsWith('_token') || lower.endsWith('_secret') || lower.endsWith('_password') || lower.endsWith('_api_key')) {
        out[k] = '[REDACTED]'
        continue
      }
      out[k] = sanitizeLiveStreamValue(v, maxDepth - 1)
    }
    return out
  }
  return redactLiveStreamText(String(value))
}

function truncateUtf8(text: string, maxBytes: number): { text: string; truncated: boolean } {
  if (maxBytes <= 0) return { text: '', truncated: text.length > 0 }
  if (Buffer.byteLength(text, 'utf8') <= maxBytes) return { text, truncated: false }
  const suffix = '…[truncated]'
  const suffixBytes = Buffer.byteLength(suffix, 'utf8')
  const budget = Math.max(0, maxBytes - suffixBytes)
  // Binary search by UTF-16 code units, respecting surrogate pairs
  let lo = 0
  let hi = text.length
  while (lo < hi) {
    const mid = Math.ceil((lo + hi) / 2)
    const slice = text.slice(0, mid)
    if (Buffer.byteLength(slice, 'utf8') <= budget) lo = mid
    else hi = mid - 1
  }
  let end = lo
  if (end > 0) {
    const code = text.charCodeAt(end - 1)
    if (code >= 0xd800 && code <= 0xdbff) end--
  }
  return { text: `${text.slice(0, end)}${suffix}`, truncated: true }
}

/**
 * Ensures any single SSE `data` JSON payload never exceeds `maxFrameBytes` (default 16 KiB).
 * Trims string fields cleanly while keeping envelope metadata valid lossless JSON.
 */
export function enforceFrameSizeCap(
  envelope: LiveStreamEnvelope,
  maxFrameBytes = DEFAULT_MAX_FRAME_BYTES,
): { envelope: LiveStreamEnvelope; json: string; bytes: number } {
  let current: LiveStreamEnvelope = envelope
  let json = JSON.stringify(current)
  let bytes = Buffer.byteLength(json, 'utf8')
  if (bytes <= maxFrameBytes) return { envelope: current, json, bytes }

  const payload: Record<string, unknown> = { ...current.payload }
  // First trim known large text fields proportionally
  const textKeys = ['delta', 'text', 'args_preview', 'result_preview', 'message', 'summary']
  const overhead = bytes - textKeys.reduce((acc, k) => acc + (typeof payload[k] === 'string' ? Buffer.byteLength(payload[k] as string, 'utf8') : 0), 0)
  const avail = Math.max(256, maxFrameBytes - overhead - 256)
  for (const k of textKeys) {
    if (typeof payload[k] === 'string') {
      const trimmed = truncateUtf8(payload[k] as string, avail)
      payload[k] = trimmed.text
      if (trimmed.truncated) payload.truncated = true
    }
  }
  current = { ...current, payload }
  json = JSON.stringify(current)
  bytes = Buffer.byteLength(json, 'utf8')
  if (bytes <= maxFrameBytes) return { envelope: current, json, bytes }

  // Hard fallback: drop bulky payload keys and preserve a minimal truncated preview
  const fallbackPreview = typeof current.payload.delta === 'string'
    ? current.payload.delta
    : typeof current.payload.text === 'string'
      ? current.payload.text
      : typeof current.payload.result_preview === 'string'
        ? current.payload.result_preview
        : typeof current.payload.args_preview === 'string'
          ? current.payload.args_preview
          : typeof current.payload.message === 'string'
            ? current.payload.message
            : ''
  const minimalBase: LiveStreamEnvelope = {
    ...current,
    payload: {
      ...(typeof current.payload.call_id === 'string' ? { call_id: current.payload.call_id } : {}),
      ...(typeof current.payload.tool_name === 'string' ? { tool_name: current.payload.tool_name } : {}),
      ...(typeof current.payload.is_error === 'boolean' ? { is_error: current.payload.is_error } : {}),
      truncated: true,
      text: '',
    },
  }
  const baseBytes = Buffer.byteLength(JSON.stringify(minimalBase), 'utf8')
  const remaining = Math.max(0, maxFrameBytes - baseBytes - 64)
  minimalBase.payload.text = truncateUtf8(fallbackPreview, remaining).text
  json = JSON.stringify(minimalBase)
  bytes = Buffer.byteLength(json, 'utf8')
  return { envelope: minimalBase, json, bytes }
}

// ==================== Offline HS256 JWT Verification (T Byte-Level Parity) ====================

function parseBase64UrlJson(segment: string): Record<string, unknown> | null {
  if (!segment || !/^[A-Za-z0-9_-]+$/.test(segment)) return null
  try {
    const text = Buffer.from(segment, 'base64url').toString('utf8')
    const parsed = JSON.parse(text)
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return null
    return parsed as Record<string, unknown>
  } catch {
    return null
  }
}

export interface VerifyStreamGrantTokenInput {
  token: string
  keysByKid: ReadonlyMap<string, Buffer>
  expectedProvider?: string
  expectedHostMachineUuid: string
  expectedStreamKey: string
  expectedWorkOrderId?: string
  expectedActorId?: string
  expectedInstanceId?: string
  expectedEnvScope?: string
  nowSec?: number
  clockSkewSec?: number
}

/**
 * Pure offline `node:crypto` verifier matching Agent Center T's `stream_grant.py:verify_stream_grant_jwt`.
 * Returns `401` on structural/signature/kid/time errors and `403` on claim/scope/host/stream_key/WO mismatches.
 */
export function verifyStreamGrantToken(input: VerifyStreamGrantTokenInput): StreamTokenVerification {
  const raw = String(input.token ?? '').trim()
  const parts = raw.split('.')
  if (parts.length !== 3 || !parts[0] || !parts[1] || !parts[2]) {
    return { ok: false, status: 401, code: 'invalid_token', message: 'stream_grant_token 格式无效' }
  }
  const [hB64, pB64, sB64] = parts as [string, string, string]
  if (!/^[A-Za-z0-9_-]+$/.test(sB64)) {
    return { ok: false, status: 401, code: 'invalid_token', message: 'stream_grant_token 签名编码无效' }
  }

  const header = parseBase64UrlJson(hB64)
  const payload = parseBase64UrlJson(pB64)
  if (!header || !payload) {
    return { ok: false, status: 401, code: 'invalid_token', message: 'stream_grant_token 解码失败' }
  }

  const kid = typeof header.kid === 'string' ? header.kid.trim() : ''
  if (header.alg !== 'HS256' || header.typ !== 'DSH-STREAM' || !kid) {
    return { ok: false, status: 401, code: 'invalid_token', message: 'stream_grant_token 头声明无效' }
  }

  const keyBuf = input.keysByKid.get(kid)
  if (!keyBuf || keyBuf.length === 0) {
    return { ok: false, status: 401, code: 'unknown_kid', message: `未知的流验签密钥标识 ${kid}`, unknownKid: kid }
  }

  const actualSig = Buffer.from(sB64, 'base64url')
  const expectedSig = createHmac('sha256', keyBuf).update(`${hB64}.${pB64}`).digest()
  if (actualSig.length !== expectedSig.length || !timingSafeEqual(actualSig, expectedSig)) {
    return { ok: false, status: 401, code: 'invalid_signature', message: 'stream_grant_token 签名校验失败' }
  }

  const nowSec = input.nowSec ?? Math.floor(Date.now() / 1000)
  const skew = Math.max(0, Math.min(input.clockSkewSec ?? DEFAULT_CLOCK_SKEW_SEC, MAX_CLOCK_SKEW_SEC))
  const iat = typeof payload.iat === 'number' && Number.isFinite(payload.iat) ? Math.trunc(payload.iat) : 0
  const exp = typeof payload.exp === 'number' && Number.isFinite(payload.exp) ? Math.trunc(payload.exp) : 0
  if (iat <= 0 || exp <= iat || (exp - iat) > MAX_GRANT_TTL_SEC) {
    return { ok: false, status: 401, code: 'invalid_token', message: 'Token 有效期声明无效' }
  }
  if (nowSec < iat - skew || nowSec > exp + skew) {
    return { ok: false, status: 401, code: 'token_expired', message: 'stream_grant_token 已过期或尚未生效' }
  }

  const expectedProvider = input.expectedProvider ?? LIVE_STREAM_PROVIDER
  if (payload.v !== 1 || payload.iss !== LIVE_STREAM_ISSUER) {
    return { ok: false, status: 403, code: 'forbidden', message: 'Token 签发方或版本不匹配' }
  }
  if (payload.aud !== LIVE_STREAM_PROTOCOL || payload.scope !== LIVE_STREAM_SCOPE) {
    return { ok: false, status: 403, code: 'forbidden', message: 'Token 作用域非只读流观测' }
  }
  if (input.expectedEnvScope && String(payload.env_scope ?? '').trim() !== input.expectedEnvScope) {
    return { ok: false, status: 403, code: 'forbidden', message: 'Token 环境域不匹配' }
  }
  if (payload.provider !== expectedProvider) {
    return { ok: false, status: 403, code: 'forbidden', message: 'Token provider 不匹配' }
  }
  if (!input.expectedHostMachineUuid || payload.host_machine_uuid !== input.expectedHostMachineUuid) {
    return { ok: false, status: 403, code: 'forbidden', message: 'Token 宿主机 UUID 不匹配' }
  }
  if (payload.stream_key !== input.expectedStreamKey) {
    return { ok: false, status: 403, code: 'forbidden', message: 'Token stream_key 与请求路径不匹配' }
  }
  const claimWo = String(payload.work_order_id ?? '').trim()
  const parsedAgentKey = parseAgentStreamKey(input.expectedStreamKey)
  const parsedWorkerKey = parseWorkerStreamKey(input.expectedStreamKey)
  const parsedRoamKey = parseRoamStreamKey(input.expectedStreamKey)
  if (parsedAgentKey) {
    // CM-017 v2 unified single-Agent stream (`stream_key = "agent:{profile_id}"`):
    const claimSessionKind = String(payload.session_kind ?? '').trim().toLowerCase()
    if (claimSessionKind && claimSessionKind !== 'agent') {
      return { ok: false, status: 403, code: 'forbidden', message: 'Token session_kind 与统一流 stream_key 不一致' }
    }
    const claimProfileId = String(payload.profile_id ?? '').trim()
    if (claimProfileId && claimProfileId !== parsedAgentKey.profileId) {
      return { ok: false, status: 403, code: 'forbidden', message: 'Token profile_id 与统一流 stream_key 不一致' }
    }
    if (claimWo && claimWo !== `AGENT:${parsedAgentKey.profileId}` && claimWo !== parsedAgentKey.profileId) {
      return { ok: false, status: 403, code: 'forbidden', message: 'Token work_order_id 与统一流 stream_key 不一致' }
    }
  } else if (parsedRoamKey) {
    // CM-016 roaming stream (`stream_key = "roam:{roam_id}"`):
    // Enforce strict exact stream_key (already checked above), optional roam_id match, and ensure work_order_id
    // (when present) belongs strictly to this roam (`ROAM:{roam_id}` or `{roam_id}` — NEVER a real `WO-*` order!).
    const claimRoamId = String(payload.roam_id ?? '').trim()
    if (claimRoamId && claimRoamId !== parsedRoamKey.roamId) {
      return { ok: false, status: 403, code: 'forbidden', message: 'Token roam_id 与 stream_key 不一致' }
    }
    if (claimWo && claimWo !== `ROAM:${parsedRoamKey.roamId}` && claimWo !== parsedRoamKey.roamId) {
      return { ok: false, status: 403, code: 'forbidden', message: 'Token work_order_id 与漫游 stream_key 不一致' }
    }
  } else {
    if (expectedProvider === LIVE_STREAM_PROVIDER && !parsedWorkerKey) {
      return { ok: false, status: 403, code: 'forbidden', message: 'stream_key 非合法 Agent、Worker 或 Roam 格式' }
    }
    if (!claimWo || (parsedWorkerKey && claimWo !== parsedWorkerKey.workOrderId)) {
      return { ok: false, status: 403, code: 'forbidden', message: 'Token work_order_id 与 stream_key 不一致' }
    }
    if (parsedWorkerKey && payload.actor_id && String(payload.actor_id) !== parsedWorkerKey.actorId) {
      return { ok: false, status: 403, code: 'forbidden', message: 'Token actor_id 与 stream_key 不一致' }
    }
    if (input.expectedWorkOrderId && claimWo !== input.expectedWorkOrderId) {
      return { ok: false, status: 403, code: 'forbidden', message: 'Token 工单归属与本地会话不匹配' }
    }
    if (input.expectedActorId && payload.actor_id && String(payload.actor_id) !== input.expectedActorId) {
      return { ok: false, status: 403, code: 'forbidden', message: 'Token actor_id 与本地 Worker 会话不匹配' }
    }
    if (input.expectedInstanceId && payload.instance_id && String(payload.instance_id) !== input.expectedInstanceId) {
      return { ok: false, status: 403, code: 'forbidden', message: 'Token instance_id 与本地 Worker 实例不匹配' }
    }
  }

  return {
    ok: true,
    kid,
    claims: payload as unknown as VerifiedStreamGrantClaims,
  }
}

// ==================== Per-Stream Memory Ring, Coalescing & Subscriber Backpressure ====================

interface RingEntry {
  envelope: LiveStreamEnvelope
  json: string
  bytes: number
}

interface PendingDeltaBucket {
  type: 'thinking.delta' | 'text.delta' | 'tool.delta'
  workOrderId: string
  actorId: string
  turnId: string
  callId?: string
  toolName?: string
  blockIndex?: number
  text: string
  bytes: number
  timer?: ReturnType<typeof setTimeout>
}

interface ActiveSubscriber {
  id: string
  /** Canonical backing channel key (`agent:<profile_id>` or legacy `wo:*`/`roam:*`). */
  streamKey: string
  /** Exact stream_key requested on the HTTP URL (`agent:*`, `wo:*`, or `roam:*`). */
  requestedStreamKey: string
  requestKind: 'agent' | 'work_order' | 'roam'
  roamId?: string
  profileId?: string
  res: ServerResponse
  heartbeatTimer?: ReturnType<typeof setInterval>
  backpressureTimer?: ReturnType<typeof setTimeout>
  backpressured: boolean
  pendingChunks: string[]
  pendingBytes: number
  closed: boolean
  cleanup: () => void
}

interface StreamChannelState {
  streamKey: string
  workOrderId: string
  actorId: string
  /** Non-empty when this channel is a CM-017 v2 unified persistent Worker stream (`agent:<profileId>`). */
  profileId?: string
  displayName?: string
  /** Current active scene metadata stamped onto every published frame of a unified `agent:<profileId>` channel. */
  sceneMeta?: LiveStreamMeta
  /** Dedup marker ensuring `turn.completed` is emitted at most once per `admin_dm` `roam_id`. */
  dmCompletedRoamId?: string
  nextSeq: number
  currentTurnId: string
  currentTurnNumber: number
  lastTurnEnded?: boolean
  ring: RingEntry[]
  ringBytes: number
  pendingDelta?: PendingDeltaBucket
  subscribers: Set<ActiveSubscriber>
  /** Tracks `(turn, step)` pairs already streamed via `agent/assistant-stream` so `assistant/message` never duplicates. */
  streamedSteps: Set<string>
  /** Tracks live tool start timestamps by `callId` so `tool.end` carries accurate `duration_ms`. */
  toolStarts: Map<string, { name: string; startedAtMs: number }>
  /** Tracks live tool-call stream metadata by assistant content block index. */
  streamToolBlocks: Map<number, { callId: string; name: string }>
}

interface RoamStreamSlot {
  /** Legacy alias stream_key (`roam:{roam_id}`). */
  streamKey: string
  /** Backing channel key (`agent:{profile_id}` for persistent pool Workers; `roam:{roam_id}` fallback if unbound). */
  channelKey: string
  roamId: string
  profileId: string
  actorId: string
  displayName: string
  workOrderId: string
  boundWorkOrderId: string
  scene: LiveStreamScene
  sceneLabel: string
  state: 'running' | 'ended'
  cleanupTimer?: ReturnType<typeof setTimeout>
}

function formatSseFrame(envelope: LiveStreamEnvelope, json: string): string {
  return `id: ${envelope.seq}\nevent: ${envelope.type}\ndata: ${json}\n\n`
}

function sendJsonResponse(res: ServerResponse, status: number, body: Record<string, unknown>, extraHeaders: Record<string, string> = {}): void {
  if (res.writableEnded || res.destroyed) return
  const payload = `${JSON.stringify(body)}\n`
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'cache-control': 'no-store',
    'x-content-type-options': 'nosniff',
    ...extraHeaders,
  })
  res.end(payload)
}

function writeJsonAtomic(filePath: string, data: unknown): void {
  mkdirSync(dirname(filePath), { recursive: true })
  const tmp = `${filePath}.${process.pid}.${Date.now()}.tmp`
  writeFileSync(tmp, `${JSON.stringify(data, null, 2)}\n`, { encoding: 'utf8', mode: 0o644 })
  renameSync(tmp, filePath)
}

function extractToolArgsPreview(rawArgs: unknown): string {
  if (typeof rawArgs === 'string') {
    const trimmed = rawArgs.trim()
    if (!trimmed) return ''
    try {
      const parsed = JSON.parse(trimmed)
      return JSON.stringify(sanitizeLiveStreamValue(parsed))
    } catch {
      return redactLiveStreamText(trimmed)
    }
  }
  if (rawArgs && typeof rawArgs === 'object') {
    try {
      return JSON.stringify(sanitizeLiveStreamValue(rawArgs))
    } catch {
      return redactLiveStreamText(String(rawArgs))
    }
  }
  return ''
}

function extractToolResultPreview(message: unknown): { preview: string; isError: boolean; callId: string; toolName: string } {
  const rec = message && typeof message === 'object' ? (message as Record<string, unknown>) : {}
  const isError = rec.isError === true || rec.is_error === true
  const callId = String(rec.toolCallId ?? rec.callId ?? rec.call_id ?? '').trim()
  const toolName = String(rec.toolName ?? rec.name ?? '').trim()
  const content = rec.content
  let rawPreview = ''
  if (typeof content === 'string') {
    rawPreview = content
  } else if (Array.isArray(content)) {
    const chunks: string[] = []
    for (const part of content) {
      if (!part || typeof part !== 'object') continue
      const p = part as Record<string, unknown>
      if (p.type === 'text' && typeof p.text === 'string') {
        chunks.push(p.text)
      } else if (p.type === 'image') {
        chunks.push('[IMAGE_OMITTED]')
      }
    }
    rawPreview = chunks.join('\n')
  } else if (content && typeof content === 'object') {
    try {
      rawPreview = JSON.stringify(sanitizeLiveStreamValue(content))
    } catch {
      rawPreview = String(content)
    }
  }
  return {
    preview: redactLiveStreamText(rawPreview.trim()),
    isError,
    callId,
    toolName,
  }
}

/**
 * Pure in-memory loopback SSE live-stream service implementing `CM-016 / dsh-live-stream/1`
 * for SuperAgent Workers (`provider="dsh-worker"`).
 */
export class DshLiveStreamService {
  private readonly maxRingEvents: number
  private readonly maxRingBytes: number
  private readonly deltaCoalesceMs: number
  private readonly deltaFlushBytes: number
  private readonly maxFrameBytes: number
  private readonly heartbeatIntervalMs: number
  private readonly slowConsumerMaxQueueBytes: number
  private readonly slowConsumerMaxBlockMs: number
  private readonly unknownKidRefreshCooldownMs: number
  private readonly roamRetentionMs: number

  private readonly channels = new Map<string, StreamChannelState>()
  /** Roaming alias slots keyed by `roamId` (mapped to unified `agent:{profile_id}` when `profileId` is present). */
  private readonly roamSlots = new Map<string, RoamStreamSlot>()
  /** Work-order alias map (`wo:{wo}:worker:{actor}` -> `profileId`) pointing into unified `agent:{profile_id}`. */
  private readonly workerAliasToProfile = new Map<string, string>()
  /** Pure in-memory HS256 verify keys keyed by `kid` (NEVER written to disk or logged!). */
  private readonly verifyKeys = new Map<string, Buffer>()
  private activeKeyKid = ''
  private clockSkewSec = DEFAULT_CLOCK_SKEW_SEC
  private hostMachineUuidValue = ''
  private keyRefreshInFlight?: Promise<boolean>
  private lastUnknownKidRefreshMs = 0
  private lastObservedServerKid = ''

  private server?: Server
  private boundPort = 0
  private startedAt = ''
  private providerFilePath = ''
  private subscriberSeq = 0
  private started = false
  private stopped = false

  constructor(private readonly opts: DshLiveStreamServiceOptions) {
    this.maxRingEvents = Math.max(1, opts.maxRingEvents ?? DEFAULT_RING_MAX_EVENTS)
    this.maxRingBytes = Math.max(4096, opts.maxRingBytes ?? DEFAULT_RING_MAX_BYTES)
    this.deltaCoalesceMs = Math.max(0, opts.deltaCoalesceMs ?? DEFAULT_DELTA_COALESCE_MS)
    this.deltaFlushBytes = Math.max(64, opts.deltaFlushBytes ?? DEFAULT_DELTA_FLUSH_BYTES)
    this.maxFrameBytes = Math.max(1024, opts.maxFrameBytes ?? DEFAULT_MAX_FRAME_BYTES)
    this.heartbeatIntervalMs = Math.max(100, opts.heartbeatIntervalMs ?? DEFAULT_HEARTBEAT_INTERVAL_MS)
    this.slowConsumerMaxQueueBytes = Math.max(4096, opts.slowConsumerMaxQueueBytes ?? DEFAULT_SLOW_CONSUMER_MAX_QUEUE_BYTES)
    this.slowConsumerMaxBlockMs = Math.max(200, opts.slowConsumerMaxBlockMs ?? DEFAULT_SLOW_CONSUMER_MAX_BLOCK_MS)
    this.unknownKidRefreshCooldownMs = Math.max(0, opts.unknownKidRefreshCooldownMs ?? 2_000)
    this.roamRetentionMs = Math.max(50, opts.roamRetentionMs ?? DEFAULT_ROAM_STREAM_RETENTION_MS)
    if (opts.hostMachineUuid) {
      this.hostMachineUuidValue = normalizeMachineUuid(opts.hostMachineUuid)
    }
  }

  private nowMs(): number {
    return this.opts.nowMs ? this.opts.nowMs() : Date.now()
  }

  private nowIso(): string {
    return new Date(this.nowMs()).toISOString()
  }

  /** Returns the resolved host machine UUID (if known). */
  hostMachineUuid(): string {
    return this.hostMachineUuidValue
  }

  /** Sets/updates the host machine UUID (e.g. from T `whoami` fallback if local `ops-bridge` was unavailable). */
  setHostMachineUuid(raw: string | undefined): string {
    const clean = normalizeMachineUuid(raw)
    if (clean && !this.hostMachineUuidValue) {
      this.hostMachineUuidValue = clean
    }
    return this.hostMachineUuidValue
  }

  /** Current active verify-key `kid` (never returns key material). */
  activeKid(): string {
    return this.activeKeyKid
  }

  /** Loopback bound port (0 when not listening). */
  port(): number {
    return this.boundPort
  }

  /** Full path of the written provider discovery file (empty if skipped or failed). */
  declarationFilePath(): string {
    return this.providerFilePath
  }

  /** Total currently connected SSE viewers across all Worker streams. */
  activeSubscriberCount(): number {
    let total = 0
    for (const ch of this.channels.values()) total += ch.subscribers.size
    return total
  }

  /** Number of connected SSE viewers for one exact `stream_key` (canonical `agent:*` returns total viewers on the unified buffer). */
  subscriberCountFor(streamKey: string): number {
    const direct = this.channels.get(streamKey)
    if (direct) return direct.subscribers.size
    const resolved = this.resolveCanonicalChannelKey(streamKey)
    if (!resolved) return 0
    const ch = this.channels.get(resolved)
    if (!ch) return 0
    let count = 0
    for (const sub of ch.subscribers) {
      if (sub.requestedStreamKey === streamKey) count++
    }
    return count
  }

  /** Pure in-memory ring snapshot for diagnostics/tests (resolves active `wo:*` / `roam:*` aliases to `agent:<profileId>`). */
  ringSnapshot(streamKey: string): readonly LiveStreamEnvelope[] {
    const direct = this.channels.get(streamKey)
    if (direct) return direct.ring.map(r => r.envelope)
    const resolved = this.resolveCanonicalChannelKey(streamKey)
    if (!resolved) return []
    return (this.channels.get(resolved)?.ring ?? []).map(r => r.envelope)
  }

  /** Returns the current scene metadata of a unified `agent:<profileId>` stream (if initialized). */
  getAgentSceneMeta(profileId: string): LiveStreamMeta | undefined {
    const pid = String(profileId ?? '').trim()
    if (!pid) return undefined
    let key = ''
    try {
      key = makeAgentStreamKey(pid)
    } catch {
      return undefined
    }
    const meta = this.channels.get(key)?.sceneMeta
    return meta ? { ...meta } : undefined
  }

  private resolveCanonicalChannelKey(requestedKey: string): string | undefined {
    if (this.channels.has(requestedKey)) return requestedKey
    const parsedRoam = parseRoamStreamKey(requestedKey)
    if (parsedRoam) {
      return this.roamSlots.get(parsedRoam.roamId)?.channelKey
    }
    const mappedProfile = this.workerAliasToProfile.get(requestedKey)
    if (mappedProfile) {
      try {
        return makeAgentStreamKey(mappedProfile)
      } catch {
        return undefined
      }
    }
    const parsedWorker = parseWorkerStreamKey(requestedKey)
    if (parsedWorker) {
      const target = this.opts.resolveWorkerByStreamKey(requestedKey)
      if (target?.profileId) {
        try {
          return makeAgentStreamKey(target.profileId)
        } catch {
          return undefined
        }
      }
    }
    return undefined
  }

  /** Starts the loopback-only HTTP server on `127.0.0.1`, writes `dsh-worker.json`, and resolves host UUID. */
  async start(): Promise<{ host: '127.0.0.1'; port: number; providerFile: string; hostMachineUuid: string }> {
    if (this.started && this.server && this.boundPort > 0) {
      return {
        host: '127.0.0.1',
        port: this.boundPort,
        providerFile: this.providerFilePath,
        hostMachineUuid: this.hostMachineUuidValue,
      }
    }
    this.stopped = false

    if (!this.hostMachineUuidValue) {
      this.hostMachineUuidValue = await resolveHostMachineUuid({
        explicitUuid: this.opts.hostMachineUuid,
        env: this.opts.env,
        platform: this.opts.platform,
        fetchImpl: this.opts.fetchImpl,
        allowLoopbackProbe: this.opts.allowLoopbackIdentityProbe,
      })
    }

    const srv = createServer((req, res) => {
      void this.handleHttpRequest(req, res).catch(err => {
        this.opts.logger?.warn?.('[dsh-live-stream] Unhandled HTTP error: %s', String(err))
        sendJsonResponse(res, 500, { ok: false, code: 'internal_error', message: '流服务内部异常' })
      })
    })

    const bindPort = this.opts.port ?? 0
    await new Promise<void>((resolveBind, rejectBind) => {
      srv.once('error', rejectBind)
      srv.listen(bindPort, '127.0.0.1', () => {
        srv.off('error', rejectBind)
        resolveBind()
      })
    })

    const addr = srv.address() as AddressInfo | null
    if (!addr || typeof addr.port !== 'number' || addr.port <= 0) {
      srv.close()
      throw new Error('Failed to bind dsh-live-stream loopback server on 127.0.0.1')
    }

    this.server = srv
    this.boundPort = addr.port
    this.startedAt = this.nowIso()
    this.started = true

    if (!this.opts.skipProviderFile) {
      const targetFile = resolveStreamProviderFilePath({
        providerDir: this.opts.providerDir,
        env: this.opts.env,
        platform: this.opts.platform,
      })
      const decl: StreamProviderDeclaration = {
        schema: LIVE_STREAM_PROVIDER_SCHEMA,
        service: LIVE_STREAM_SERVICE,
        provider: LIVE_STREAM_PROVIDER,
        host: '127.0.0.1',
        port: this.boundPort,
        pid: process.pid,
        started_at: this.startedAt,
        base_path: LIVE_STREAM_BASE_PATH,
      }
      try {
        writeJsonAtomic(targetFile, decl)
        this.providerFilePath = targetFile
      } catch (err) {
        this.providerFilePath = ''
        this.opts.logger?.warn?.(
          '[dsh-live-stream] Could not write provider declaration %s: %s',
          targetFile,
          err instanceof Error ? err.message : String(err),
        )
      }
    }

    return {
      host: '127.0.0.1',
      port: this.boundPort,
      providerFile: this.providerFilePath,
      hostMachineUuid: this.hostMachineUuidValue,
    }
  }

  /** Stops the HTTP server, detaches all subscribers, wipes in-memory keys/buffers, and cleans up `dsh-worker.json`. */
  async stop(): Promise<void> {
    this.stopped = true
    this.started = false

    for (const slot of this.roamSlots.values()) {
      if (slot.cleanupTimer) {
        clearTimeout(slot.cleanupTimer)
        slot.cleanupTimer = undefined
      }
    }
    this.roamSlots.clear()
    this.workerAliasToProfile.clear()

    for (const ch of this.channels.values()) {
      if (ch.pendingDelta?.timer) {
        clearTimeout(ch.pendingDelta.timer)
        ch.pendingDelta.timer = undefined
      }
      for (const sub of [...ch.subscribers]) {
        sub.cleanup()
        try { sub.res.end() } catch { /* ignore */ }
      }
    }
    this.channels.clear()

    // Zeroize and drop all in-memory verify keys
    for (const buf of this.verifyKeys.values()) {
      buf.fill(0)
    }
    this.verifyKeys.clear()
    this.activeKeyKid = ''

    const declPath = this.providerFilePath
    const ownedPort = this.boundPort
    this.providerFilePath = ''
    this.boundPort = 0

    if (declPath) {
      try {
        if (existsSync(declPath)) {
          const existing = JSON.parse(readFileSync(declPath, 'utf8')) as Partial<StreamProviderDeclaration>
          if (existing?.pid === process.pid && existing?.port === ownedPort) {
            unlinkSync(declPath)
          }
        }
      } catch {
        // Best-effort cleanup on exit
      }
    }

    const srv = this.server
    this.server = undefined
    if (srv) {
      await new Promise<void>(resolveClose => {
        try {
          srv.close(() => resolveClose())
        } catch {
          resolveClose()
        }
      })
    }
  }

  /** Applies a fetched verify-key bundle strictly in memory (never written to disk or logged). */
  applyVerifyKeyBundle(bundle: StreamVerifyKeyBundle | undefined): boolean {
    if (!bundle || typeof bundle !== 'object') return false
    if (bundle.provider && bundle.provider !== LIVE_STREAM_PROVIDER) return false
    const entries = Array.isArray(bundle.keys) ? bundle.keys : []
    const nextKeys = new Map<string, Buffer>()
    for (const entry of entries) {
      if (!entry || typeof entry !== 'object') continue
      const kid = String(entry.kid ?? '').trim()
      const k = String(entry.k ?? '').trim()
      if (!kid || !k) continue
      if (entry.alg && entry.alg !== 'HS256') continue
      if (entry.kty && entry.kty !== 'oct') continue
      const buf = Buffer.from(k, 'base64url')
      if (buf.length < 16) continue
      nextKeys.set(kid, buf)
    }
    if (nextKeys.size === 0) return false

    const bundleUuid = normalizeMachineUuid(bundle.host_machine_uuid)
    if (bundleUuid) {
      this.hostMachineUuidValue = bundleUuid
    }
    for (const prev of this.verifyKeys.values()) {
      prev.fill(0)
    }
    this.verifyKeys.clear()
    for (const [kid, buf] of nextKeys.entries()) {
      this.verifyKeys.set(kid, buf)
    }
    const active = String(bundle.active_kid ?? '').trim()
    this.activeKeyKid = active || [...nextKeys.keys()][0] || ''
    if (typeof bundle.clock_skew_sec === 'number' && Number.isFinite(bundle.clock_skew_sec) && bundle.clock_skew_sec >= 0) {
      this.clockSkewSec = Math.min(Math.trunc(bundle.clock_skew_sec), MAX_CLOCK_SKEW_SEC)
    }
    return true
  }

  /**
   * Synchronizes host-isolated verify keys from Agent Center T (`GET /org/stream/verify-keys`).
   * Coalesces concurrent refreshes into a single in-flight request.
   */
  async syncVerifyKeys(signal?: AbortSignal): Promise<boolean> {
    if (this.stopped || !this.opts.fetchVerifyKeys) return false
    if (this.keyRefreshInFlight) return this.keyRefreshInFlight

    const run = (async (): Promise<boolean> => {
      if (!this.hostMachineUuidValue) {
        this.hostMachineUuidValue = await resolveHostMachineUuid({
          explicitUuid: this.opts.hostMachineUuid,
          env: this.opts.env,
          platform: this.opts.platform,
          fetchImpl: this.opts.fetchImpl,
          allowLoopbackProbe: this.opts.allowLoopbackIdentityProbe,
        })
      }
      try {
        const bundle = await this.opts.fetchVerifyKeys!(this.hostMachineUuidValue, signal)
        return this.applyVerifyKeyBundle(bundle)
      } catch (err) {
        this.opts.logger?.warn?.(
          '[dsh-live-stream] Failed to sync verify keys from T: %s',
          err instanceof Error ? err.message : String(err),
        )
        return false
      }
    })().finally(() => {
      if (this.keyRefreshInFlight === run) this.keyRefreshInFlight = undefined
    })

    this.keyRefreshInFlight = run
    return run
  }

  /**
   * Notifies the service when T advertises `stream_key_kid` (in `whoami`, `POST /org/heartbeat`, or SSE `connected`).
   * Triggers a background verify-key sync ONLY when `kid` is new or local keys are not yet loaded.
   */
  observeServerStreamKeyKid(kid: string | undefined, signal?: AbortSignal): void {
    const clean = String(kid ?? '').trim()
    if (!clean || this.stopped) return
    const needsSync = !this.verifyKeys.has(clean) || (this.activeKeyKid !== clean && this.lastObservedServerKid !== clean)
    this.lastObservedServerKid = clean
    if (needsSync) {
      void this.syncVerifyKeys(signal).catch(() => false)
    }
  }

  // ==================== DSH Runtime Event Ingestion Hooks ====================

  /**
   * Updates the active scene metadata on a persistent Worker's single unified stream (`agent:<profileId>`),
   * flushing any pending delta from the previous scene first and emitting a `scene.switch` frame when changed.
   */
  setAgentScene(
    profileId: string,
    opts: {
      scene: LiveStreamScene
      workOrderId?: string
      roamId?: string
      sceneLabel?: string
      actorId?: string
      displayName?: string
      emitSwitch?: boolean
    },
  ): string {
    const pid = String(profileId ?? '').trim()
    const streamKey = makeAgentStreamKey(pid)
    const woId = String(opts.workOrderId ?? '').trim()
    const roamId = String(opts.roamId ?? '').trim()
    const sceneLabel = String(opts.sceneLabel ?? '').trim() || defaultSceneLabel(opts.scene, woId, roamId)
    const nextMeta: LiveStreamMeta = {
      profile_id: pid,
      scene: opts.scene,
      work_order_id: woId,
      roam_id: roamId,
      scene_label: sceneLabel,
    }
    const actorId = String(opts.actorId ?? '').trim() || this.channels.get(streamKey)?.actorId || `worker_pool:${pid}`
    const envWoId = woId || (roamId ? `ROAM:${roamId}` : `AGENT:${pid}`)
    const ch = this.ensureChannel({
      streamKey,
      workOrderId: envWoId,
      actorId,
      profileId: pid,
      displayName: String(opts.displayName ?? '').trim() || this.channels.get(streamKey)?.displayName || pid,
    })
    const prevMeta = ch.sceneMeta
    const changed = !prevMeta
      || prevMeta.scene !== nextMeta.scene
      || prevMeta.work_order_id !== nextMeta.work_order_id
      || prevMeta.roam_id !== nextMeta.roam_id
      || prevMeta.scene_label !== nextMeta.scene_label
    if (changed) {
      // Flush trailing delta under the PREVIOUS scene's metadata before switching!
      this.flushPendingDelta(ch)
    }
    ch.sceneMeta = nextMeta
    ch.workOrderId = envWoId
    if (opts.actorId && opts.actorId.trim()) ch.actorId = opts.actorId.trim()
    if (opts.displayName && opts.displayName.trim()) ch.displayName = opts.displayName.trim()
    if (opts.scene !== 'idle') {
      ch.lastTurnEnded = false
    }
    if (opts.emitSwitch !== false && changed) {
      this.publishEvent(ch, 'scene.switch', {
        profile_id: pid,
        from_scene: prevMeta?.scene ?? 'idle',
        scene: nextMeta.scene,
        work_order_id: nextMeta.work_order_id,
        roam_id: nextMeta.roam_id,
        scene_label: nextMeta.scene_label,
      })
    }
    return streamKey
  }

  /** Flushes any pending coalesced deltas on a persistent Worker's unified `agent:<profileId>` stream. */
  flushAgent(profileId: string): void {
    const pid = String(profileId ?? '').trim()
    if (!pid) return
    let key = ''
    try {
      key = makeAgentStreamKey(pid)
    } catch {
      return
    }
    const ch = this.channels.get(key)
    if (ch) this.flushPendingDelta(ch)
  }

  private resolveChannelForWorkerTarget(target: ResolvedWorkerStreamTarget): StreamChannelState {
    const profileId = String(target.profileId ?? '').trim()
    if (profileId) {
      this.workerAliasToProfile.set(target.streamKey, profileId)
      const scene: LiveStreamScene = target.scene ?? 'work_order'
      const roamId = String(target.roamId ?? '').trim()
      const sceneLabel = String(target.sceneLabel ?? '').trim() || defaultSceneLabel(scene, target.workOrderId, roamId)
      const agentKey = makeAgentStreamKey(profileId)
      const existing = this.channels.get(agentKey)
      const needsSceneUpdate = !existing
        || !existing.sceneMeta
        || existing.sceneMeta.scene !== scene
        || existing.sceneMeta.work_order_id !== target.workOrderId
        || existing.sceneMeta.roam_id !== roamId
      if (needsSceneUpdate) {
        this.setAgentScene(profileId, {
          scene,
          workOrderId: target.workOrderId,
          roamId,
          sceneLabel,
          actorId: target.actorId,
          displayName: target.displayName,
          emitSwitch: true,
        })
      } else if (existing) {
        existing.workOrderId = target.workOrderId
        existing.actorId = target.actorId
        if (target.displayName) existing.displayName = target.displayName
      }
      return this.channels.get(agentKey)!
    }
    return this.ensureChannel(target)
  }

  /** Handles live `agent/assistant-stream` frames for a Worker (or its subagent). */
  recordAssistantStreamFrame(
    ticketId: string,
    frame: {
      type: string
      turn?: number
      step?: number
      chunk?: Record<string, unknown>
    },
    meta: { subagent?: boolean } = {},
  ): void {
    if (this.stopped || meta.subagent) return
    const target = this.opts.resolveWorkerByTicketId(ticketId)
    if (!target) return
    const ch = this.resolveChannelForWorkerTarget(target)
    this.ingestAssistantStreamFrame(ch, frame)
  }

  /**
   * Registers a `roam:{roam_id}` alias slot pointing into the persistent Worker's unified `agent:{profile_id}`
   * ring buffer (CM-017 v2; falls back to isolated `roam:{roam_id}` only when `profileId` is absent).
   */
  registerRoamStream(opts: {
    roamId: string
    profileId: string
    actorId?: string
    displayName?: string
    scene?: LiveStreamScene
    workOrderId?: string
    sceneLabel?: string
  }): string {
    const streamKey = makeRoamStreamKey(opts.roamId)
    const existing = this.roamSlots.get(opts.roamId)
    if (existing?.cleanupTimer) {
      clearTimeout(existing.cleanupTimer)
      existing.cleanupTimer = undefined
    }
    const profileId = String(opts.profileId ?? '').trim()
    const actorId = String(opts.actorId ?? '').trim() || `worker_pool:${profileId || opts.roamId}`
    const displayName = String(opts.displayName ?? '').trim() || profileId || opts.roamId
    const inferredScene: LiveStreamScene = opts.scene
      ?? (opts.roamId.startsWith('roam_dm_') ? 'dm' : opts.roamId.startsWith('roam_audit_') ? 'audit' : 'roam')
    const boundWorkOrderId = String(opts.workOrderId ?? '').trim()
    const sceneLabel = String(opts.sceneLabel ?? '').trim() || defaultSceneLabel(inferredScene, boundWorkOrderId, opts.roamId)
    const channelKey = profileId ? makeAgentStreamKey(profileId) : streamKey

    const slot: RoamStreamSlot = {
      streamKey,
      channelKey,
      roamId: opts.roamId,
      profileId,
      actorId,
      displayName,
      workOrderId: `ROAM:${opts.roamId}`,
      boundWorkOrderId,
      scene: inferredScene,
      sceneLabel,
      state: 'running',
    }
    this.roamSlots.set(opts.roamId, slot)
    if (profileId) {
      this.setAgentScene(profileId, {
        scene: inferredScene,
        workOrderId: boundWorkOrderId,
        roamId: opts.roamId,
        sceneLabel,
        actorId,
        displayName,
        emitSwitch: true,
      })
    } else {
      this.ensureChannel(slot)
    }
    return channelKey
  }

  /** Returns true while a `roam:{roam_id}` alias slot exists in memory (running or in retention window). */
  hasRoamStream(roamId: string): boolean {
    return this.roamSlots.has(roamId)
  }

  private resolveChannelForRoamSlot(slot: RoamStreamSlot): StreamChannelState {
    if (slot.profileId) {
      const ch = this.channels.get(slot.channelKey)
      if (ch) {
        if (!ch.sceneMeta || ch.sceneMeta.roam_id !== slot.roamId || ch.sceneMeta.scene !== slot.scene) {
          this.setAgentScene(slot.profileId, {
            scene: slot.scene,
            workOrderId: slot.boundWorkOrderId,
            roamId: slot.roamId,
            sceneLabel: slot.sceneLabel,
            actorId: slot.actorId,
            displayName: slot.displayName,
            emitSwitch: false,
          })
        }
        return this.channels.get(slot.channelKey)!
      }
      this.setAgentScene(slot.profileId, {
        scene: slot.scene,
        workOrderId: slot.boundWorkOrderId,
        roamId: slot.roamId,
        sceneLabel: slot.sceneLabel,
        actorId: slot.actorId,
        displayName: slot.displayName,
        emitSwitch: false,
      })
      return this.channels.get(slot.channelKey)!
    }
    return this.ensureChannel(slot)
  }

  /** Handles live `agent/assistant-stream` frames for a roam / live-DM / audit turn. */
  recordRoamAssistantStreamFrame(
    roamId: string,
    frame: {
      type: string
      turn?: number
      step?: number
      chunk?: Record<string, unknown>
    },
  ): void {
    if (this.stopped) return
    const slot = this.roamSlots.get(roamId)
    if (!slot) return
    const ch = this.resolveChannelForRoamSlot(slot)
    this.ingestAssistantStreamFrame(ch, frame)
  }

  /** Handles durable `session/event` callbacks for a roam / live-DM / audit turn. */
  recordRoamSessionEvent(
    roamId: string,
    eventType: string,
    data?: Record<string, unknown>,
  ): void {
    if (this.stopped) return
    const slot = this.roamSlots.get(roamId)
    if (!slot) return
    const ch = this.resolveChannelForRoamSlot(slot)
    this.ingestSessionEvent(ch, eventType, data)
  }

  /** Emits a redacted `stream.notice` into a roam / live-DM / audit turn on the Worker's unified stream. */
  recordRoamNotice(
    roamId: string,
    notice: { level?: 'info' | 'warn' | 'error'; code: string; message: string },
  ): void {
    if (this.stopped) return
    const slot = this.roamSlots.get(roamId)
    if (!slot) return
    const ch = this.resolveChannelForRoamSlot(slot)
    this.flushPendingDelta(ch)
    this.publishEvent(ch, 'stream.notice', {
      level: notice.level ?? 'info',
      code: notice.code,
      message: redactLiveStreamText(notice.message),
    })
  }

  /**
   * Marks a roaming/DM/audit turn finished, flushes pending deltas, guarantees final `turn.end`
   * (plus `turn.completed` with `roam_id` for `scene === 'dm'` so M auto-persists into `direct_messages`),
   * NEVER destroys the persistent `agent:<profile_id>` ring buffer, and schedules cleanup of the legacy
   * `roam:{roam_id}` alias after `roamRetentionMs`.
   */
  finishRoamStream(
    roamId: string,
    opts: { reason?: string; emitTurnEndIfNeeded?: boolean } = {},
  ): void {
    const slot = this.roamSlots.get(roamId)
    if (!slot) return
    const ch = this.channels.get(slot.channelKey)
    if (ch) {
      this.flushPendingDelta(ch)
      const statusReason = opts.reason || 'completed'
      const turnNum = ch.currentTurnNumber > 0 ? ch.currentTurnNumber : 1
      ch.currentTurnNumber = turnNum
      ch.currentTurnId = ch.currentTurnId || `turn-${turnNum}`
      // Temporarily ensure sceneMeta reflects this finishing roam/dm turn so M captures `roam_id` accurately
      const prevMeta = ch.sceneMeta
      if (slot.profileId && (!ch.sceneMeta || ch.sceneMeta.roam_id !== roamId)) {
        ch.sceneMeta = {
          profile_id: slot.profileId,
          scene: slot.scene,
          work_order_id: slot.boundWorkOrderId,
          roam_id: roamId,
          scene_label: slot.sceneLabel,
        }
      }
      if (opts.emitTurnEndIfNeeded !== false && !ch.lastTurnEnded) {
        ch.lastTurnEnded = true
        this.publishEvent(ch, 'turn.end', {
          turn: turnNum,
          turn_id: ch.currentTurnId,
          roam_id: roamId,
          reason: statusReason,
          status: statusReason,
        })
      }
      if (slot.scene === 'dm' && ch.dmCompletedRoamId !== roamId) {
        ch.dmCompletedRoamId = roamId
        this.publishEvent(ch, 'turn.completed', {
          turn: turnNum,
          turn_id: ch.currentTurnId,
          roam_id: roamId,
          reason: statusReason,
          status: statusReason,
        })
      }
      if (prevMeta && prevMeta.roam_id && prevMeta.roam_id !== roamId) {
        ch.sceneMeta = prevMeta
      }
    }
    slot.state = 'ended'
    if (slot.cleanupTimer) clearTimeout(slot.cleanupTimer)
    slot.cleanupTimer = setTimeout(() => {
      this.destroyRoamStream(roamId)
    }, this.roamRetentionMs)
    slot.cleanupTimer.unref?.()
  }

  /**
   * Releases the temporary `roam:{roam_id}` alias and disconnects ONLY viewers subscribed via that alias.
   * CM-017 v2 invariant: NEVER destroys a persistent `agent:<profile_id>` ring buffer or its canonical viewers!
   */
  destroyRoamStream(roamId: string): void {
    const slot = this.roamSlots.get(roamId)
    if (!slot) return
    if (slot.cleanupTimer) {
      clearTimeout(slot.cleanupTimer)
      slot.cleanupTimer = undefined
    }
    this.roamSlots.delete(roamId)
    const ch = this.channels.get(slot.channelKey)
    if (!ch) return
    this.flushPendingDelta(ch)

    const aliasSubs = [...ch.subscribers].filter(sub => sub.requestedStreamKey === slot.streamKey)
    if (aliasSubs.length > 0) {
      const noticeEnv: LiveStreamEnvelope = {
        v: 1,
        seq: ch.nextSeq,
        ts: this.nowIso(),
        type: 'stream.notice',
        source: 'worker',
        work_order_id: slot.workOrderId,
        actor_id: slot.actorId,
        turn_id: ch.currentTurnId,
        replay: false,
        ...(ch.sceneMeta ? { meta: { ...ch.sceneMeta } } : {}),
        payload: {
          level: 'info',
          code: 'roam_stream_expired',
          message: '本轮漫游实时流尾帧缓冲已到期并释放',
        },
      }
      const nCap = enforceFrameSizeCap(noticeEnv, this.maxFrameBytes)
      const frame = formatSseFrame(nCap.envelope, nCap.json)
      for (const sub of aliasSubs) {
        this.writeToSubscriber(sub, frame)
        sub.cleanup()
        try { sub.res.end() } catch { /* ignore */ }
      }
    }

    // Legacy non-pool roam channel (no `profileId`): delete channel completely; persistent `agent:*` stays alive!
    if (!ch.profileId && slot.channelKey === slot.streamKey) {
      this.channels.delete(slot.streamKey)
    }
  }

  private ingestAssistantStreamFrame(
    ch: StreamChannelState,
    frame: {
      type: string
      turn?: number
      step?: number
      chunk?: Record<string, unknown>
    },
  ): void {
    if (frame.type === 'start') {
      if (typeof frame.turn === 'number' && Number.isFinite(frame.turn)) {
        ch.currentTurnNumber = frame.turn
        ch.currentTurnId = `turn-${frame.turn}`
      }
      ch.lastTurnEnded = false
      ch.streamToolBlocks.clear()
      return
    }

    if (frame.type === 'end') {
      this.flushPendingDelta(ch)
      ch.streamToolBlocks.clear()
      return
    }

    if (frame.type !== 'chunk' || !frame.chunk || typeof frame.chunk !== 'object') return
    ch.lastTurnEnded = false
    const chunk = frame.chunk
    const chunkType = String(chunk.type ?? '')
    const stepKey = typeof frame.turn === 'number' && typeof frame.step === 'number'
      ? `${frame.turn}:${frame.step}`
      : ''

    if (chunkType === 'reasoning-delta') {
      const text = typeof chunk.text === 'string' ? chunk.text : ''
      if (!text) return
      if (stepKey) ch.streamedSteps.add(stepKey)
      this.enqueueCoalescedDelta(ch, {
        type: 'thinking.delta',
        text,
        blockIndex: typeof chunk.index === 'number' ? chunk.index : undefined,
      })
      return
    }

    if (chunkType === 'text-delta') {
      const text = typeof chunk.text === 'string' ? chunk.text : ''
      if (!text) return
      if (stepKey) ch.streamedSteps.add(stepKey)
      this.enqueueCoalescedDelta(ch, {
        type: 'text.delta',
        text,
        blockIndex: typeof chunk.index === 'number' ? chunk.index : undefined,
      })
      return
    }

    if (chunkType === 'tool-call-delta') {
      const argsDelta = typeof chunk.argumentsDelta === 'string'
        ? chunk.argumentsDelta
        : typeof chunk.arguments_delta === 'string'
          ? chunk.arguments_delta
          : ''
      const blockIdx = typeof chunk.index === 'number' ? chunk.index : -1
      const callId = String(chunk.id ?? ch.streamToolBlocks.get(blockIdx)?.callId ?? '').trim()
      const name = String(chunk.name ?? ch.streamToolBlocks.get(blockIdx)?.name ?? '').trim()
      if (blockIdx >= 0 && (callId || name)) {
        ch.streamToolBlocks.set(blockIdx, { callId, name })
      }
      if (!argsDelta) return
      this.enqueueCoalescedDelta(ch, {
        type: 'tool.delta',
        text: argsDelta,
        callId: callId || undefined,
        toolName: name || undefined,
        blockIndex: blockIdx >= 0 ? blockIdx : undefined,
      })
      return
    }

    if (chunkType === 'block-start') {
      const blockIdx = typeof chunk.index === 'number' ? chunk.index : -1
      const callId = String(chunk.id ?? chunk.callId ?? '').trim()
      const name = String(chunk.name ?? chunk.toolName ?? '').trim()
      if (blockIdx >= 0 && (callId || name)) {
        ch.streamToolBlocks.set(blockIdx, { callId, name })
      }
      return
    }

    if (chunkType === 'block-end') {
      this.flushPendingDelta(ch)
    }
  }

  /** Handles durable `session/event` callbacks for a Worker session (never Router!). */
  recordSessionEvent(
    ticketId: string,
    eventType: string,
    data?: Record<string, unknown>,
    meta: { subagent?: boolean } = {},
  ): void {
    if (this.stopped || meta.subagent) return
    const target = this.opts.resolveWorkerByTicketId(ticketId)
    if (!target) return
    const ch = this.resolveChannelForWorkerTarget(target)
    this.ingestSessionEvent(ch, eventType, data)
  }

  private ingestSessionEvent(
    ch: StreamChannelState,
    eventType: string,
    data?: Record<string, unknown>,
  ): void {
    const rec = data && typeof data === 'object' ? data : {}

    if (eventType === 'turn/start') {
      this.flushPendingDelta(ch)
      const turnNum = typeof rec.turn === 'number' && Number.isFinite(rec.turn)
        ? Math.trunc(rec.turn)
        : ch.currentTurnNumber + 1
      ch.currentTurnNumber = turnNum
      ch.currentTurnId = `turn-${turnNum}`
      ch.lastTurnEnded = false
      ch.streamedSteps.clear()
      this.publishEvent(ch, 'turn.start', {
        turn: turnNum,
        turn_id: ch.currentTurnId,
      })
      return
    }

    if (eventType === 'turn/end') {
      this.flushPendingDelta(ch)
      const turnNum = typeof rec.turn === 'number' && Number.isFinite(rec.turn)
        ? Math.trunc(rec.turn)
        : ch.currentTurnNumber
      const reasonObj = rec.reason && typeof rec.reason === 'object' ? (rec.reason as Record<string, unknown>) : undefined
      const reasonKind = String(reasonObj?.kind ?? rec.reason ?? 'completed').trim() || 'completed'
      const errObj = reasonObj?.error && typeof reasonObj.error === 'object' ? (reasonObj.error as Record<string, unknown>) : undefined
      const errMsg = errObj?.message ? redactLiveStreamText(String(errObj.message)) : undefined
      const roamId = ch.sceneMeta?.roam_id || ''
      ch.lastTurnEnded = true
      this.publishEvent(ch, 'turn.end', {
        turn: turnNum,
        turn_id: ch.currentTurnId || `turn-${turnNum}`,
        reason: reasonKind,
        status: reasonKind,
        ...(roamId ? { roam_id: roamId } : {}),
        ...(errMsg ? { error_message: errMsg } : {}),
      })
      // CM-017 v2: For live-DM (`scene === 'dm'`), also emit `turn.completed` with `roam_id` so M persists the reply into `direct_messages` without destroying `agent:<profileId>`.
      if (ch.sceneMeta?.scene === 'dm' && roamId && ch.dmCompletedRoamId !== roamId) {
        ch.dmCompletedRoamId = roamId
        this.publishEvent(ch, 'turn.completed', {
          turn: turnNum,
          turn_id: ch.currentTurnId || `turn-${turnNum}`,
          roam_id: roamId,
          reason: reasonKind,
          status: reasonKind,
          ...(errMsg ? { error_message: errMsg } : {}),
        })
      }
      ch.streamedSteps.clear()
      return
    }

    if (eventType === 'tool/call') {
      this.flushPendingDelta(ch)
      ch.lastTurnEnded = false
      const callId = String(rec.callId ?? rec.call_id ?? '').trim()
      const toolName = String(rec.name ?? rec.tool_name ?? '').trim()
      if (callId) {
        ch.toolStarts.set(callId, { name: toolName, startedAtMs: this.nowMs() })
        if (ch.toolStarts.size > 200) {
          const oldest = ch.toolStarts.keys().next().value
          if (oldest !== undefined) ch.toolStarts.delete(oldest)
        }
      }
      const argsPreview = extractToolArgsPreview(rec.arguments)
      this.publishEvent(ch, 'tool.start', {
        call_id: callId,
        tool_name: toolName,
        tool: toolName,
        ...(typeof rec.step === 'number' ? { step: rec.step } : {}),
        ...(argsPreview ? { args_preview: argsPreview } : {}),
      })
      return
    }

    if (eventType === 'tool/result') {
      this.flushPendingDelta(ch)
      ch.lastTurnEnded = false
      const info = extractToolResultPreview(rec.message)
      const callId = info.callId || String(rec.callId ?? rec.call_id ?? '').trim()
      const started = callId ? ch.toolStarts.get(callId) : undefined
      if (callId) ch.toolStarts.delete(callId)
      const toolName = info.toolName || started?.name || String(rec.name ?? '').trim()
      const durationMs = started ? Math.max(0, this.nowMs() - started.startedAtMs) : undefined
      const errRec = rec.error && typeof rec.error === 'object' ? (rec.error as Record<string, unknown>) : undefined
      const errorCode = errRec?.code ? String(errRec.code) : undefined
      const errorReason = errRec?.reason ? redactLiveStreamText(String(errRec.reason)) : undefined
      const isErr = info.isError || Boolean(errRec)
      this.publishEvent(ch, 'tool.end', {
        call_id: callId,
        tool_name: toolName,
        tool: toolName,
        is_error: isErr,
        ok: !isErr,
        ...(durationMs !== undefined ? { duration_ms: durationMs } : {}),
        ...(info.preview ? { result_preview: info.preview } : {}),
        ...(errorCode ? { error_code: errorCode } : {}),
        ...(errorReason ? { error_reason: errorReason } : {}),
      })
      return
    }

    if (eventType === 'assistant/message') {
      // Fallback for non-streaming adapters/tests: emit thinking/text ONLY if `agent/assistant-stream` did not already stream this step.
      const stepKey = typeof rec.turn === 'number' && typeof rec.step === 'number'
        ? `${rec.turn}:${rec.step}`
        : ''
      if (stepKey && ch.streamedSteps.has(stepKey)) return
      const msg = rec.message && typeof rec.message === 'object' ? (rec.message as Record<string, unknown>) : undefined
      const content = Array.isArray(msg?.content) ? (msg.content as Array<Record<string, unknown>>) : []
      for (const block of content) {
        if (!block || typeof block !== 'object') continue
        const bType = String(block.type ?? '')
        if ((bType === 'reasoning' || bType === 'thinking') && typeof block.text === 'string' && block.text) {
          this.publishEvent(ch, 'thinking.delta', { delta: redactLiveStreamText(block.text) })
        } else if (bType === 'text' && typeof block.text === 'string' && block.text) {
          this.publishEvent(ch, 'text.delta', { delta: redactLiveStreamText(block.text) })
        }
      }
      return
    }

    if (eventType === 'llm/retry') {
      this.flushPendingDelta(ch)
      const attempt = typeof rec.attempt === 'number' ? rec.attempt : undefined
      this.publishEvent(ch, 'stream.notice', {
        level: 'warn',
        code: 'llm_retry',
        message: attempt ? `模型响应正在重试（第 ${attempt} 次），任务未中断` : '模型响应正在重试，任务未中断',
      })
    }
  }

  /** Emits an incremental tool output chunk (`tool.delta`, coalesced 100ms / 1 KiB). */
  recordToolDelta(
    ticketId: string,
    delta: { callId?: string; toolName?: string; text: string },
  ): void {
    if (this.stopped || !delta.text) return
    const target = this.opts.resolveWorkerByTicketId(ticketId)
    if (!target) return
    const ch = this.resolveChannelForWorkerTarget(target)
    this.enqueueCoalescedDelta(ch, {
      type: 'tool.delta',
      text: delta.text,
      callId: delta.callId,
      toolName: delta.toolName,
    })
  }

  /** Emits a `subagent.state` lifecycle update scoped strictly to the owning Worker's `stream_key`. */
  recordSubagentState(
    ticketId: string,
    subagentSessionId: string,
    state: 'created' | 'running' | 'idle' | 'disposed',
  ): void {
    if (this.stopped || !subagentSessionId) return
    const target = this.opts.resolveWorkerByTicketId(ticketId)
    if (!target) return
    const ch = this.resolveChannelForWorkerTarget(target)
    this.flushPendingDelta(ch)
    this.publishEvent(ch, 'subagent.state', {
      subagent_id: subagentSessionId,
      state,
      parent_session_id: target.sessionId,
    })
  }

  /** Emits a redacted `stream.notice` (e.g. on `agent/error`, pause, or ESC intervention). */
  recordNotice(
    ticketId: string,
    notice: { level?: 'info' | 'warn' | 'error'; code: string; message: string },
  ): void {
    if (this.stopped) return
    const target = this.opts.resolveWorkerByTicketId(ticketId)
    if (!target) return
    const ch = this.resolveChannelForWorkerTarget(target)
    this.flushPendingDelta(ch)
    this.publishEvent(ch, 'stream.notice', {
      level: notice.level ?? 'info',
      code: notice.code,
      message: redactLiveStreamText(notice.message),
    })
  }

  /** Immediately flushes pending coalesced deltas for a Worker (e.g. when Worker goes idle). */
  flushWorker(ticketId: string): void {
    const target = this.opts.resolveWorkerByTicketId(ticketId)
    if (!target) return
    if (target.profileId) {
      this.flushAgent(target.profileId)
      return
    }
    const ch = this.channels.get(target.streamKey)
    if (ch) this.flushPendingDelta(ch)
  }

  /**
   * Immediately notifies & disconnects work-order alias viewers (`wo:{wo}:worker:{actor}`) for a stopped/released Worker.
   * For persistent pool Workers (CM-017 v2), preserves the unified `agent:<profile_id>` ring buffer & canonical viewers,
   * transitioning the agent stream to `idle` instead of destroying it!
   */
  closeWorkerStream(
    workOrderId: string,
    actorId: string,
    reason = 'worker_stopped',
    opts: { profileId?: string } = {},
  ): void {
    let streamKey = ''
    try {
      streamKey = makeWorkerStreamKey(workOrderId, actorId)
    } catch {
      return
    }
    const profileId = String(opts.profileId ?? '').trim() || this.workerAliasToProfile.get(streamKey) || ''
    this.workerAliasToProfile.delete(streamKey)

    if (profileId) {
      let agentKey = ''
      try {
        agentKey = makeAgentStreamKey(profileId)
      } catch {
        return
      }
      const ch = this.channels.get(agentKey)
      if (!ch) return
      this.flushPendingDelta(ch)
      const aliasSubs = [...ch.subscribers].filter(sub => sub.requestedStreamKey === streamKey)
      if (aliasSubs.length > 0) {
        const noticeEnv: LiveStreamEnvelope = {
          v: 1,
          seq: ch.nextSeq,
          ts: this.nowIso(),
          type: 'stream.notice',
          source: 'worker',
          work_order_id: workOrderId,
          actor_id: actorId,
          turn_id: ch.currentTurnId,
          replay: false,
          ...(ch.sceneMeta ? { meta: { ...ch.sceneMeta } } : {}),
          payload: {
            level: 'info',
            code: reason,
            message: '该 Worker 已停止或移出工单，实时输出流已关闭',
          },
        }
        const nCap = enforceFrameSizeCap(noticeEnv, this.maxFrameBytes)
        const frame = formatSseFrame(nCap.envelope, nCap.json)
        for (const sub of aliasSubs) {
          this.writeToSubscriber(sub, frame)
          sub.cleanup()
          try { sub.res.end() } catch { /* ignore */ }
        }
      }
      if (ch.sceneMeta?.scene === 'work_order' && ch.sceneMeta.work_order_id === workOrderId) {
        this.setAgentScene(profileId, {
          scene: 'idle',
          workOrderId: '',
          roamId: '',
          sceneLabel: '空闲待命',
          emitSwitch: true,
        })
      }
      return
    }

    const ch = this.channels.get(streamKey)
    if (!ch) return
    this.flushPendingDelta(ch)
    if (ch.subscribers.size > 0) {
      this.publishEvent(ch, 'stream.notice', {
        level: 'info',
        code: reason,
        message: '该 Worker 已停止或移出工单，实时输出流已关闭',
      })
      for (const sub of [...ch.subscribers]) {
        sub.cleanup()
        try { sub.res.end() } catch { /* ignore */ }
      }
    }
    this.channels.delete(streamKey)
  }

  // ==================== Internal Buffering, Coalescing & Fanout ====================

  private ensureChannel(target: {
    streamKey: string
    workOrderId: string
    actorId: string
    profileId?: string
    displayName?: string
  }): StreamChannelState {
    let ch = this.channels.get(target.streamKey)
    if (!ch) {
      ch = {
        streamKey: target.streamKey,
        workOrderId: target.workOrderId,
        actorId: target.actorId,
        ...(target.profileId ? { profileId: target.profileId } : {}),
        ...(target.displayName ? { displayName: target.displayName } : {}),
        nextSeq: 0,
        currentTurnId: '',
        currentTurnNumber: 0,
        ring: [],
        ringBytes: 0,
        subscribers: new Set(),
        streamedSteps: new Set(),
        toolStarts: new Map(),
        streamToolBlocks: new Map(),
      }
      this.channels.set(target.streamKey, ch)
    } else {
      ch.workOrderId = target.workOrderId
      ch.actorId = target.actorId
      if (target.profileId) ch.profileId = target.profileId
      if (target.displayName) ch.displayName = target.displayName
    }
    return ch
  }

  private enqueueCoalescedDelta(
    ch: StreamChannelState,
    input: {
      type: 'thinking.delta' | 'text.delta' | 'tool.delta'
      text: string
      callId?: string
      toolName?: string
      blockIndex?: number
    },
  ): void {
    const existing = ch.pendingDelta
    const canMerge = Boolean(
      existing
      && existing.type === input.type
      && existing.turnId === ch.currentTurnId
      && existing.callId === input.callId
      && existing.toolName === input.toolName
      && existing.blockIndex === input.blockIndex,
    )
    if (existing && !canMerge) {
      this.flushPendingDelta(ch)
    }

    const addBytes = Buffer.byteLength(input.text, 'utf8')
    let bucket = ch.pendingDelta
    if (!bucket) {
      bucket = {
        type: input.type,
        workOrderId: ch.workOrderId,
        actorId: ch.actorId,
        turnId: ch.currentTurnId,
        callId: input.callId,
        toolName: input.toolName,
        blockIndex: input.blockIndex,
        text: input.text,
        bytes: addBytes,
      }
      ch.pendingDelta = bucket
    } else {
      bucket.text += input.text
      bucket.bytes += addBytes
    }

    if (bucket.bytes >= this.deltaFlushBytes || this.deltaCoalesceMs === 0) {
      this.flushPendingDelta(ch)
      return
    }

    if (!bucket.timer) {
      bucket.timer = setTimeout(() => {
        if (ch.pendingDelta === bucket) {
          this.flushPendingDelta(ch)
        }
      }, this.deltaCoalesceMs)
      bucket.timer.unref?.()
    }
  }

  private flushPendingDelta(ch: StreamChannelState): void {
    const bucket = ch.pendingDelta
    if (!bucket) return
    ch.pendingDelta = undefined
    if (bucket.timer) {
      clearTimeout(bucket.timer)
      bucket.timer = undefined
    }
    if (!bucket.text) return
    const redacted = redactLiveStreamText(bucket.text)
    if (!redacted) return

    // Split huge deltas cleanly so no single frame exceeds `maxFrameBytes` (16 KiB)
    const maxChunkBytes = Math.max(512, this.maxFrameBytes - 1024)
    let remaining = redacted
    while (remaining.length > 0) {
      let piece: string
      if (Buffer.byteLength(remaining, 'utf8') <= maxChunkBytes) {
        piece = remaining
        remaining = ''
      } else {
        let lo = 1
        let hi = remaining.length
        while (lo < hi) {
          const mid = Math.ceil((lo + hi) / 2)
          if (Buffer.byteLength(remaining.slice(0, mid), 'utf8') <= maxChunkBytes) lo = mid
          else hi = mid - 1
        }
        let cut = lo
        if (cut > 0) {
          const code = remaining.charCodeAt(cut - 1)
          if (code >= 0xd800 && code <= 0xdbff) cut--
        }
        if (cut <= 0) cut = 1
        piece = remaining.slice(0, cut)
        remaining = remaining.slice(cut)
      }

      const payload: Record<string, unknown> = {
        delta: piece,
        ...(bucket.callId ? { call_id: bucket.callId } : {}),
        ...(bucket.toolName ? { tool_name: bucket.toolName } : {}),
        ...(bucket.blockIndex !== undefined ? { block_index: bucket.blockIndex } : {}),
      }
      this.publishEvent(ch, bucket.type, payload)
    }
  }

  private publishEvent(
    ch: StreamChannelState,
    type: Exclude<LiveStreamEventType, 'stream.hello' | 'stream.heartbeat'>,
    rawPayload: Record<string, unknown>,
  ): RingEntry {
    const seq = ++ch.nextSeq
    const safePayload = sanitizeLiveStreamValue(rawPayload) as Record<string, unknown>
    const rawEnvelope: LiveStreamEnvelope = {
      v: 1,
      seq,
      ts: this.nowIso(),
      type,
      source: 'worker',
      work_order_id: ch.workOrderId,
      actor_id: ch.actorId,
      turn_id: ch.currentTurnId,
      replay: false,
      ...(ch.sceneMeta ? { meta: { ...ch.sceneMeta } } : {}),
      payload: safePayload,
    }
    const capped = enforceFrameSizeCap(rawEnvelope, this.maxFrameBytes)
    const entry: RingEntry = {
      envelope: capped.envelope,
      json: capped.json,
      bytes: capped.bytes,
    }

    // Store in bounded pure-memory ring buffer (<= 300 entries AND <= 512 KiB)
    ch.ring.push(entry)
    ch.ringBytes += entry.bytes
    while (ch.ring.length > this.maxRingEvents || (ch.ring.length > 1 && ch.ringBytes > this.maxRingBytes)) {
      const evicted = ch.ring.shift()
      if (evicted) ch.ringBytes = Math.max(0, ch.ringBytes - evicted.bytes)
    }

    // Zero subscribers -> zero SSE formatting or socket writes!
    if (ch.subscribers.size === 0) return entry

    const frame = formatSseFrame(entry.envelope, entry.json)
    for (const sub of [...ch.subscribers]) {
      this.writeToSubscriber(sub, frame)
    }
    return entry
  }

  private writeToSubscriber(sub: ActiveSubscriber, frame: string): void {
    if (sub.closed) return
    const { res } = sub
    if (res.writableEnded || res.destroyed) {
      sub.cleanup()
      return
    }

    const frameBytes = Buffer.byteLength(frame, 'utf8')
    const socketQueued = (typeof res.writableLength === 'number' ? res.writableLength : 0)
      + (typeof res.socket?.writableLength === 'number' ? res.socket.writableLength : 0)
    const queuedBytes = sub.pendingBytes + socketQueued
    if ((sub.backpressured || queuedBytes > 0) && queuedBytes + frameBytes > this.slowConsumerMaxQueueBytes) {
      this.disconnectSlowConsumer(sub, 'queue_overflow')
      return
    }

    if (sub.backpressured) {
      sub.pendingChunks.push(frame)
      sub.pendingBytes += frameBytes
      return
    }

    let ok = true
    try {
      ok = res.write(frame)
    } catch {
      sub.cleanup()
      return
    }
    if (!ok) {
      const afterWriteQueued = (typeof res.writableLength === 'number' ? res.writableLength : 0)
        + (typeof res.socket?.writableLength === 'number' ? res.socket.writableLength : 0)
      if (sub.pendingBytes + afterWriteQueued > this.slowConsumerMaxQueueBytes) {
        this.disconnectSlowConsumer(sub, 'queue_overflow')
        return
      }
      sub.backpressured = true
      if (!sub.backpressureTimer) {
        sub.backpressureTimer = setTimeout(() => {
          this.disconnectSlowConsumer(sub, 'write_timeout')
        }, this.slowConsumerMaxBlockMs)
        sub.backpressureTimer.unref?.()
      }
    }
  }

  private drainSubscriber(sub: ActiveSubscriber): void {
    if (sub.closed) return
    if (sub.backpressureTimer) {
      clearTimeout(sub.backpressureTimer)
      sub.backpressureTimer = undefined
    }
    sub.backpressured = false

    while (sub.pendingChunks.length > 0 && !sub.closed) {
      const next = sub.pendingChunks.shift()!
      const bytes = Buffer.byteLength(next, 'utf8')
      sub.pendingBytes = Math.max(0, sub.pendingBytes - bytes)
      let ok = true
      try {
        ok = sub.res.write(next)
      } catch {
        sub.cleanup()
        return
      }
      if (!ok) {
        sub.backpressured = true
        sub.backpressureTimer = setTimeout(() => {
          this.disconnectSlowConsumer(sub, 'write_timeout')
        }, this.slowConsumerMaxBlockMs)
        sub.backpressureTimer.unref?.()
        return
      }
    }
  }

  private disconnectSlowConsumer(sub: ActiveSubscriber, reason: string): void {
    if (sub.closed) return
    this.opts.logger?.warn?.(
      '[dsh-live-stream] Disconnecting slow subscriber %s on %s (%s)',
      sub.id,
      sub.streamKey,
      reason,
    )
    sub.cleanup()
    try {
      sub.res.destroy()
    } catch {
      // ignore
    }
  }

  // ==================== HTTP Route Handler (Strictly Read-Only GET) ====================

  private async handleHttpRequest(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const method = String(req.method ?? 'GET').toUpperCase()
    if (method !== 'GET') {
      sendJsonResponse(res, 405, { ok: false, code: 'method_not_allowed', message: '仅允许只读 GET 请求' }, { Allow: 'GET' })
      return
    }

    const url = new URL(req.url || '/', `http://127.0.0.1:${this.boundPort || 80}`)
    const pathname = url.pathname

    if (pathname === `${LIVE_STREAM_BASE_PATH}/health`) {
      sendJsonResponse(res, 200, {
        ok: true,
        protocol: LIVE_STREAM_PROTOCOL,
        provider: LIVE_STREAM_PROVIDER,
        active_subscribers: this.activeSubscriberCount(),
      })
      return
    }

    const prefix = `${LIVE_STREAM_BASE_PATH}/sessions/`
    const suffix = '/events'
    if (!pathname.startsWith(prefix) || !pathname.endsWith(suffix)) {
      sendJsonResponse(res, 404, { ok: false, code: 'not_found', message: '未找到对应的只读流接口' })
      return
    }

    const rawEncodedKey = pathname.slice(prefix.length, pathname.length - suffix.length)
    if (!rawEncodedKey || rawEncodedKey.includes('/')) {
      sendJsonResponse(res, 404, { ok: false, code: 'not_found', message: 'stream_key 路径无效' })
      return
    }
    let streamKey = ''
    try {
      streamKey = decodeURIComponent(rawEncodedKey).trim()
    } catch {
      sendJsonResponse(res, 400, { ok: false, code: 'invalid_parameters', message: 'stream_key URL 编码无效' })
      return
    }
    if (!STREAM_KEY_RE.test(streamKey)) {
      sendJsonResponse(res, 400, { ok: false, code: 'invalid_parameters', message: 'stream_key 格式非法' })
      return
    }

    const authHeader = String(req.headers.authorization ?? '').trim()
    const bearerMatch = /^Bearer\s+(\S+)$/i.exec(authHeader)
    if (!bearerMatch?.[1]) {
      sendJsonResponse(res, 401, { ok: false, code: 'missing_token', message: '缺少 Authorization: Bearer 令牌' })
      return
    }
    const token = bearerMatch[1].trim()

    if (!this.hostMachineUuidValue) {
      this.hostMachineUuidValue = await resolveHostMachineUuid({
        explicitUuid: this.opts.hostMachineUuid,
        env: this.opts.env,
        platform: this.opts.platform,
        fetchImpl: this.opts.fetchImpl,
        allowLoopbackProbe: this.opts.allowLoopbackIdentityProbe,
      })
    }

    const expectedEnvScope = this.opts.envScope?.() || undefined
    let verified = verifyStreamGrantToken({
      token,
      keysByKid: this.verifyKeys,
      expectedProvider: LIVE_STREAM_PROVIDER,
      expectedHostMachineUuid: this.hostMachineUuidValue,
      expectedStreamKey: streamKey,
      expectedEnvScope,
      nowSec: Math.floor(this.nowMs() / 1000),
      clockSkewSec: this.clockSkewSec,
    })

    // On unknown kid, refresh verify-keys from T once (cooldown-guarded) before returning 401
    if (!verified.ok && verified.unknownKid && this.opts.fetchVerifyKeys) {
      const now = this.nowMs()
      if (this.verifyKeys.size === 0 || now - this.lastUnknownKidRefreshMs >= this.unknownKidRefreshCooldownMs) {
        this.lastUnknownKidRefreshMs = now
        await this.syncVerifyKeys()
        verified = verifyStreamGrantToken({
          token,
          keysByKid: this.verifyKeys,
          expectedProvider: LIVE_STREAM_PROVIDER,
          expectedHostMachineUuid: this.hostMachineUuidValue,
          expectedStreamKey: streamKey,
          expectedEnvScope,
          nowSec: Math.floor(this.nowMs() / 1000),
          clockSkewSec: this.clockSkewSec,
        })
      }
    }

    if (!verified.ok) {
      sendJsonResponse(res, verified.status, {
        ok: false,
        code: verified.code,
        message: verified.message,
      })
      return
    }

    const parsedAgent = parseAgentStreamKey(streamKey)
    const parsedRoam = parseRoamStreamKey(streamKey)
    const claims = verified.claims
    let streamTarget: {
      channelKey: string
      requestedStreamKey: string
      requestKind: 'agent' | 'work_order' | 'roam'
      workOrderId: string
      actorId: string
      profileId?: string
      displayName?: string
      running: boolean
      roamSlot?: RoamStreamSlot
      agentTarget?: ResolvedAgentStreamTarget
      workerTarget?: ResolvedWorkerStreamTarget
    }

    const resolveAgentTarget = (profileId: string): ResolvedAgentStreamTarget | undefined => {
      const fromHost = this.opts.resolveAgentByProfileId?.(profileId)
      if (fromHost) return fromHost
      let agentKey = ''
      try {
        agentKey = makeAgentStreamKey(profileId)
      } catch {
        return undefined
      }
      const existingCh = this.channels.get(agentKey)
      if (!existingCh) return undefined
      const meta = existingCh.sceneMeta
      let running = false
      if (meta?.roam_id) {
        running = this.roamSlots.get(meta.roam_id)?.state === 'running'
      } else if (meta?.scene && meta.scene !== 'idle') {
        running = !existingCh.lastTurnEnded
      }
      return {
        profileId,
        streamKey: agentKey,
        actorId: existingCh.actorId || `worker_pool:${profileId}`,
        displayName: existingCh.displayName || profileId,
        scene: meta?.scene ?? 'idle',
        workOrderId: meta?.work_order_id ?? '',
        roamId: meta?.roam_id ?? '',
        sceneLabel: meta?.scene_label ?? defaultSceneLabel(meta?.scene ?? 'idle', meta?.work_order_id, meta?.roam_id),
        running,
      }
    }

    if (parsedAgent) {
      const agentTarget = resolveAgentTarget(parsedAgent.profileId)
      if (!agentTarget) {
        sendJsonResponse(res, 404, {
          ok: false,
          code: 'target_not_found',
          message: '目标持久 Worker 不存在或未在线',
        })
        return
      }
      streamTarget = {
        channelKey: agentTarget.streamKey,
        requestedStreamKey: streamKey,
        requestKind: 'agent',
        workOrderId: `AGENT:${agentTarget.profileId}`,
        actorId: agentTarget.actorId,
        profileId: agentTarget.profileId,
        displayName: agentTarget.displayName,
        running: agentTarget.running,
        agentTarget,
      }
    } else if (parsedRoam) {
      const slot = this.roamSlots.get(parsedRoam.roamId)
      if (!slot) {
        sendJsonResponse(res, 404, {
          ok: false,
          code: 'target_not_found',
          message: '目标漫游实时流不存在或已清理',
        })
        return
      }
      streamTarget = {
        channelKey: slot.channelKey,
        requestedStreamKey: streamKey,
        requestKind: 'roam',
        workOrderId: slot.workOrderId,
        actorId: slot.actorId,
        profileId: slot.profileId || undefined,
        displayName: slot.displayName,
        running: slot.state === 'running',
        roamSlot: slot,
      }
    } else {
      const target = this.opts.resolveWorkerByStreamKey(streamKey)
      if (!target) {
        sendJsonResponse(res, 404, {
          ok: false,
          code: 'target_not_found',
          message: '目标工单 Worker 会话不存在或已停止',
        })
        return
      }
      // Re-verify work_order_id / actor_id / instance_id against the resolved local Worker session
      if (
        claims.work_order_id !== target.workOrderId
        || (claims.actor_id && claims.actor_id !== target.actorId)
        || (claims.instance_id && target.instanceId && claims.instance_id !== target.instanceId)
      ) {
        sendJsonResponse(res, 403, {
          ok: false,
          code: 'forbidden',
          message: 'Token 工单或 Worker 归属与本地会话不一致',
        })
        return
      }
      const mappedProfile = String(target.profileId ?? '').trim()
      const channelKey = mappedProfile ? makeAgentStreamKey(mappedProfile) : target.streamKey
      if (mappedProfile) {
        this.workerAliasToProfile.set(target.streamKey, mappedProfile)
      }
      streamTarget = {
        channelKey,
        requestedStreamKey: streamKey,
        requestKind: 'work_order',
        workOrderId: target.workOrderId,
        actorId: target.actorId,
        profileId: mappedProfile || undefined,
        displayName: target.displayName,
        running: target.running,
        workerTarget: target,
      }
    }

    // Parse optional `after_seq` (or `Last-Event-ID`) and `replay` query params
    const rawAfterSeq = url.searchParams.get('after_seq') ?? String(req.headers['last-event-id'] ?? '').trim()
    const parsedAfterSeq = rawAfterSeq !== '' ? Number(rawAfterSeq) : 0
    const afterSeq = Number.isFinite(parsedAfterSeq) && parsedAfterSeq > 0 ? Math.trunc(parsedAfterSeq) : 0

    const rawReplay = url.searchParams.get('replay')
    const parsedReplay = rawReplay !== null && rawReplay.trim() !== '' ? Number(rawReplay) : this.maxRingEvents
    const replayLimit = Number.isFinite(parsedReplay)
      ? Math.max(0, Math.min(Math.trunc(parsedReplay), this.maxRingEvents))
      : this.maxRingEvents

    const streamSessionId = String(req.headers['x-stream-session-id'] ?? claims.stream_session_id ?? '').trim()
    let ch = this.channels.get(streamTarget.channelKey)
    if (!ch) {
      ch = this.ensureChannel({
        streamKey: streamTarget.channelKey,
        workOrderId: streamTarget.workOrderId,
        actorId: streamTarget.actorId,
        profileId: streamTarget.profileId,
        displayName: streamTarget.displayName,
      })
    } else {
      if (streamTarget.profileId && !ch.profileId) ch.profileId = streamTarget.profileId
      if (streamTarget.displayName && !ch.displayName) ch.displayName = streamTarget.displayName
    }
    if (streamTarget.profileId && !ch.sceneMeta) {
      if (streamTarget.agentTarget) {
        ch.sceneMeta = {
          profile_id: streamTarget.agentTarget.profileId,
          scene: streamTarget.agentTarget.scene,
          work_order_id: streamTarget.agentTarget.workOrderId,
          roam_id: streamTarget.agentTarget.roamId,
          scene_label: streamTarget.agentTarget.sceneLabel,
        }
      } else if (streamTarget.roamSlot) {
        ch.sceneMeta = {
          profile_id: streamTarget.profileId,
          scene: streamTarget.roamSlot.scene,
          work_order_id: streamTarget.roamSlot.boundWorkOrderId,
          roam_id: streamTarget.roamSlot.roamId,
          scene_label: streamTarget.roamSlot.sceneLabel,
        }
      } else if (streamTarget.workerTarget) {
        const sc: LiveStreamScene = streamTarget.workerTarget.scene ?? 'work_order'
        ch.sceneMeta = {
          profile_id: streamTarget.profileId,
          scene: sc,
          work_order_id: streamTarget.workerTarget.workOrderId,
          roam_id: streamTarget.workerTarget.roamId ?? '',
          scene_label: streamTarget.workerTarget.sceneLabel || defaultSceneLabel(sc, streamTarget.workerTarget.workOrderId, streamTarget.workerTarget.roamId),
        }
      }
    }
    // Flush any pending coalesced delta into the ring so the newly opened viewer sees the freshest text cleanly
    this.flushPendingDelta(ch)

    const replayCandidates = replayLimit > 0
      ? ch.ring.filter(item => item.envelope.seq > afterSeq).slice(-replayLimit)
      : []

    res.writeHead(200, {
      'content-type': 'text/event-stream; charset=utf-8',
      'cache-control': 'no-cache, no-transform',
      connection: 'keep-alive',
      'x-accel-buffering': 'no',
    })
    res.flushHeaders?.()

    const subId = `sub_${++this.subscriberSeq}`
    const sub: ActiveSubscriber = {
      id: subId,
      streamKey: ch.streamKey,
      requestedStreamKey: streamKey,
      requestKind: streamTarget.requestKind,
      ...(streamTarget.roamSlot ? { roamId: streamTarget.roamSlot.roamId } : {}),
      ...(streamTarget.profileId ? { profileId: streamTarget.profileId } : {}),
      res,
      backpressured: false,
      pendingChunks: [],
      pendingBytes: 0,
      closed: false,
      cleanup: () => {},
    }

    const onDrain = () => this.drainSubscriber(sub)
    const onClose = () => sub.cleanup()

    sub.cleanup = () => {
      if (sub.closed) return
      sub.closed = true
      if (sub.heartbeatTimer) {
        clearInterval(sub.heartbeatTimer)
        sub.heartbeatTimer = undefined
      }
      if (sub.backpressureTimer) {
        clearTimeout(sub.backpressureTimer)
        sub.backpressureTimer = undefined
      }
      sub.pendingChunks = []
      sub.pendingBytes = 0
      ch.subscribers.delete(sub)
      res.off('drain', onDrain)
      res.off('close', onClose)
      res.off('error', onClose)
      req.off('close', onClose)
      req.off('aborted', onClose)
    }

    ch.subscribers.add(sub)
    res.on('drain', onDrain)
    res.on('close', onClose)
    res.on('error', onClose)
    req.on('close', onClose)
    req.on('aborted', onClose)

    // 1. Send `stream.hello` immediately (idle/standby Workers & ended roam slots report `session_state: "idle"`)
    const helloMeta = ch.sceneMeta ? { ...ch.sceneMeta } : undefined
    const helloEnvelope: LiveStreamEnvelope = {
      v: 1,
      seq: ch.nextSeq,
      ts: this.nowIso(),
      type: 'stream.hello',
      source: 'worker',
      work_order_id: streamTarget.workOrderId,
      actor_id: streamTarget.actorId,
      turn_id: ch.currentTurnId,
      replay: false,
      ...(helloMeta ? { meta: helloMeta } : {}),
      payload: {
        protocol: LIVE_STREAM_PROTOCOL,
        provider: LIVE_STREAM_PROVIDER,
        stream_key: streamKey,
        ...(ch.profileId ? { unified_stream_key: ch.streamKey, profile_id: ch.profileId } : {}),
        ...(streamSessionId ? { stream_session_id: streamSessionId } : {}),
        ...(streamTarget.requestKind === 'agent' ? {
          session_kind: 'agent',
          ...(streamTarget.displayName ? { display_name: streamTarget.displayName } : {}),
        } : {}),
        ...(streamTarget.roamSlot ? {
          session_kind: 'roam',
          roam_id: streamTarget.roamSlot.roamId,
          profile_id: streamTarget.roamSlot.profileId,
          display_name: streamTarget.roamSlot.displayName,
        } : {}),
        ...(helloMeta ? {
          scene: helloMeta.scene,
          scene_label: helloMeta.scene_label,
          ...(helloMeta.roam_id ? { roam_id: helloMeta.roam_id } : {}),
        } : {}),
        session_state: streamTarget.running ? 'running' : 'idle',
        latest_seq: ch.nextSeq,
        replayed_count: replayCandidates.length,
      },
    }
    const helloCapped = enforceFrameSizeCap(helloEnvelope, this.maxFrameBytes)
    this.writeToSubscriber(sub, formatSseFrame(helloCapped.envelope, helloCapped.json))

    // 2. Replay buffered ring events with `replay: true`
    for (const item of replayCandidates) {
      if (sub.closed) break
      const replayEnv: LiveStreamEnvelope = { ...item.envelope, replay: true }
      const replayCapped = enforceFrameSizeCap(replayEnv, this.maxFrameBytes)
      this.writeToSubscriber(sub, formatSseFrame(replayCapped.envelope, replayCapped.json))
    }

    // 3. Per-subscriber 15s `stream.heartbeat` (exists ONLY while subscriber is connected!)
    if (!sub.closed) {
      sub.heartbeatTimer = setInterval(() => {
        if (sub.closed) return
        const freshTarget = parsedAgent
          ? (() => {
            const ag = resolveAgentTarget(parsedAgent.profileId)
            return ag ? { workOrderId: `AGENT:${ag.profileId}`, actorId: ag.actorId, running: ag.running } : undefined
          })()
          : parsedRoam
            ? (() => {
              const s = this.roamSlots.get(parsedRoam.roamId)
              return s ? { workOrderId: s.workOrderId, actorId: s.actorId, running: s.state === 'running' } : undefined
            })()
            : this.opts.resolveWorkerByStreamKey(streamKey)
        if (!freshTarget) {
          const noticeEnv: LiveStreamEnvelope = {
            v: 1,
            seq: ch.nextSeq,
            ts: this.nowIso(),
            type: 'stream.notice',
            source: 'worker',
            work_order_id: streamTarget.workOrderId,
            actor_id: streamTarget.actorId,
            turn_id: ch.currentTurnId,
            replay: false,
            ...(ch.sceneMeta ? { meta: { ...ch.sceneMeta } } : {}),
            payload: {
              level: 'info',
              code: 'target_closed',
              message: parsedAgent
                ? '目标持久 Worker 已下线，流已关闭'
                : parsedRoam
                  ? '目标漫游轮次已结束，流已关闭'
                  : '目标工单 Worker 已结束，流已关闭',
            },
          }
          const nCap = enforceFrameSizeCap(noticeEnv, this.maxFrameBytes)
          this.writeToSubscriber(sub, formatSseFrame(nCap.envelope, nCap.json))
          sub.cleanup()
          try { sub.res.end() } catch { /* ignore */ }
          return
        }
        const hbMeta = ch.sceneMeta ? { ...ch.sceneMeta } : undefined
        const hbEnv: LiveStreamEnvelope = {
          v: 1,
          seq: ch.nextSeq,
          ts: this.nowIso(),
          type: 'stream.heartbeat',
          source: 'worker',
          work_order_id: freshTarget.workOrderId,
          actor_id: freshTarget.actorId,
          turn_id: ch.currentTurnId,
          replay: false,
          ...(hbMeta ? { meta: hbMeta } : {}),
          payload: {
            session_state: freshTarget.running ? 'running' : 'idle',
            ...(hbMeta ? { scene: hbMeta.scene, scene_label: hbMeta.scene_label } : {}),
            latest_seq: ch.nextSeq,
            active_subscribers: ch.subscribers.size,
          },
        }
        const hbCap = enforceFrameSizeCap(hbEnv, this.maxFrameBytes)
        this.writeToSubscriber(sub, formatSseFrame(hbCap.envelope, hbCap.json))
      }, this.heartbeatIntervalMs)
      sub.heartbeatTimer.unref?.()
    }
  }
}
