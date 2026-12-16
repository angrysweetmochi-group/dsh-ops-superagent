/**
 * Zero-dependency Node.js 22+ HTTP, SSE, and WebSocket client for ops-platform-v3 (`ops-api` v3.1.0+).
 * Runs strictly inside the host process so master and worker tokens never enter worker shell environments.
 */
import { createHash } from 'node:crypto'
import { createReadStream } from 'node:fs'
import { open, readFile, stat } from 'node:fs/promises'
import { basename, extname } from 'node:path'
import { Readable } from 'node:stream'
import { setTimeout as delay } from 'node:timers/promises'

export const AGENT_KIT_PROTOCOL_VERSION = '2'
export type EnvScope = 'prod' | 'demo'
export type WorkerActivityState = 'working' | 'standby' | 'waiting_reply'
export type OpsArtifactRole = 'compare_image' | 'analysis_artifact' | 'file' | 'package' | 'report' | 'log' | 'attachment' | 'raw_input'
export type ChecklistItemStatus = 'pending' | 'passed' | 'failed' | 'na' | 'skip' | 'skipped'
export type PlanItemStatus = 'pending' | 'in_progress' | 'done' | 'cancelled'

export interface OpsUploadProgress {
  filename: string
  uploaded_bytes: number
  total_bytes: number
  speed_bps?: number
  phase?: 'uploading' | 'verifying' | 'done' | string
  finished?: boolean
}

const SMALL_BASE64_UPLOAD_LIMIT = 8 * 1024 * 1024
const DEFAULT_CHUNK_UPLOAD_BYTES = 100 * 1024 * 1024
/** M RC2 Agent single-file approval threshold (strictly `> 4 GiB` triggers engineer approval). */
export const AGENT_LARGE_FILE_APPROVAL_THRESHOLD_BYTES = 4 * 1024 * 1024 * 1024
const STANDARD_IMAGE_EXTS = new Set(['.png', '.jpg', '.jpeg', '.webp', '.gif', '.bmp', '.svg'])
const MIME_BY_EXT: Record<string, string> = {
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.webp': 'image/webp',
  '.gif': 'image/gif',
  '.bmp': 'image/bmp',
  '.svg': 'image/svg+xml',
  '.tif': 'image/tiff',
  '.tiff': 'image/tiff',
  '.pdf': 'application/pdf',
  '.zip': 'application/zip',
  '.7z': 'application/x-7z-compressed',
  '.gz': 'application/gzip',
  '.tar': 'application/x-tar',
  '.json': 'application/json',
  '.txt': 'text/plain',
  '.log': 'text/plain',
  '.md': 'text/markdown',
  '.csv': 'text/csv',
  '.py': 'text/x-python',
  '.xlsx': 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
  '.docx': 'application/vnd.openxmlformats-officedocument.wordprocessingml.document',
}

function guessMimeType(filename: string): string {
  return MIME_BY_EXT[extname(filename).toLowerCase()] ?? 'application/octet-stream'
}

function isStandardImageFile(filename: string): boolean {
  return STANDARD_IMAGE_EXTS.has(extname(filename).toLowerCase())
}

async function computeFileSha256Streaming(filePath: string): Promise<string> {
  const hash = createHash('sha256')
  const stream = createReadStream(filePath, { highWaterMark: 4 * 1024 * 1024 })
  for await (const chunk of stream) {
    hash.update(chunk as Buffer)
  }
  return hash.digest('hex')
}

export interface FrozenLocalFileDigest {
  size: number
  mtimeMs: number
  sha256: string
}

/**
 * Freezes a local file snapshot via a single open handle, computes exact byte length and
 * streaming SHA-256 (constant ~4 MiB memory), and verifies the file did not mutate during hashing.
 */
export async function freezeAndHashLocalFile(filePath: string): Promise<FrozenLocalFileDigest> {
  const fh = await open(filePath, 'r')
  try {
    const stBefore = await fh.stat()
    if (stBefore.size <= 0) {
      throw new OpsApiError(422, 'empty_file', `待上传文件为空：${basename(filePath)}`)
    }
    const hash = createHash('sha256')
    let hashedBytes = 0
    const stream = fh.createReadStream({ start: 0, highWaterMark: 4 * 1024 * 1024, autoClose: false })
    for await (const chunk of stream) {
      const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array)
      hashedBytes += buf.length
      hash.update(buf)
    }
    const stAfter = await fh.stat()
    const stPath = await stat(filePath)
    if (
      hashedBytes !== stBefore.size
      || stAfter.size !== stBefore.size
      || stAfter.mtimeMs !== stBefore.mtimeMs
      || stPath.size !== stBefore.size
      || stPath.mtimeMs !== stBefore.mtimeMs
    ) {
      throw new OpsApiError(
        409,
        'source_changed',
        `待上传本地文件 ${basename(filePath)} 在准备摘要期间发生变化，已中止送审，请确认文件落盘稳定后重试`,
      )
    }
    return {
      size: stBefore.size,
      mtimeMs: stBefore.mtimeMs,
      sha256: hash.digest('hex'),
    }
  } finally {
    await fh.close().catch(() => {})
  }
}

/** Extracts the real attached `batch_id` from M's chunk-upload completion payload (`batch_id`, `batch.batch_id`, or `artifact.batch_id`). */
export function extractCompletedBatchId(res: Record<string, unknown> | null | undefined): string {
  if (!res || typeof res !== 'object') return ''
  const direct = String(res.batch_id ?? '').trim()
  if (direct) return direct
  const batchObj = res.batch && typeof res.batch === 'object' && !Array.isArray(res.batch)
    ? (res.batch as Record<string, unknown>)
    : undefined
  const fromBatch = String(batchObj?.batch_id ?? '').trim()
  if (fromBatch) return fromBatch
  const artObj = res.artifact && typeof res.artifact === 'object' && !Array.isArray(res.artifact)
    ? (res.artifact as Record<string, unknown>)
    : undefined
  return String(artObj?.batch_id ?? '').trim()
}

export interface OpsItemAttachmentRef {
  batch_id: string
  rel_path?: string
  filename?: string
}

export interface OpsPastedImage {
  filename: string
  data_url: string
}

export interface ChecklistItemCreatePayload {
  title: string
  checker_name?: string
  status?: ChecklistItemStatus
  result_note?: string
  source_type?: string
  source_ref?: string
  sort_order?: number
  pasted_images?: OpsPastedImage[]
  attachments?: OpsItemAttachmentRef[]
}

export interface ChecklistItemUpdatePayload {
  title?: string
  checker_name?: string
  status?: ChecklistItemStatus
  result_note?: string
  source_ref?: string
  sort_order?: number
  pasted_images?: OpsPastedImage[]
  attachments?: OpsItemAttachmentRef[]
  remove_attachment_keys?: string[]
}

export interface PlanItemCreatePayload {
  title: string
  owner_name?: string
  status?: PlanItemStatus
  planned_start_at?: string
  planned_end_at?: string
  actual_start_at?: string
  actual_end_at?: string
  note?: string
  sort_order?: number
  pasted_images?: OpsPastedImage[]
  attachments?: OpsItemAttachmentRef[]
}

export interface PlanItemUpdatePayload {
  title?: string
  owner_name?: string
  status?: PlanItemStatus
  planned_start_at?: string
  planned_end_at?: string
  actual_start_at?: string
  actual_end_at?: string
  note?: string
  sort_order?: number
  pasted_images?: OpsPastedImage[]
  attachments?: OpsItemAttachmentRef[]
  remove_attachment_keys?: string[]
}
export type F2Action = 'access' | 'software' | 'search' | 'describe' | 'call' | 'read'

/** Structured HTTP/protocol error returned by ops-platform-v3 API endpoints. */
export class OpsApiError extends Error {
  readonly rawMessage: string
  constructor(
    readonly status: number,
    readonly code: string,
    message: string,
    readonly detail?: unknown,
  ) {
    super(`[${status} ${code}] ${message}`)
    this.name = 'OpsApiError'
    this.rawMessage = message
  }
}

export interface ParsedSseFrame {
  id: string
  event: string
  payload: Record<string, unknown>
}

export interface ControlEventMachineAuth {
  request_id?: string
  request_revision?: number
  decision?: 'approved' | 'rejected' | string
  hold_id?: string | null
  hold_revision?: number
  machine_key?: string
  app_id?: string
  permissions?: string[]
  status?: string
  activation_state?: string
  note?: string
}

export interface ControlStateWorkerHold {
  env_scope?: string
  work_order_id?: string
  actor_id?: string
  controller_id?: string
  agent_id?: string
  binding_revision?: number
  run_id?: string
  run_revision?: number
  instance_id?: string
  lease_id?: string
  lease_revision?: number
  protocol_version?: string
  template_id?: string
  template_revision?: number
  policy_revision?: number
  expires_at?: string
  center_bind_status?: string
  worker_suffix?: string
  worker_role?: string
  run_status?: string
  hold_revision?: number
  hold_id?: string | null
  request_id?: string | null
  machine_key?: string | null
  app_id?: string | null
  permissions?: string[]
  status?: string
  activation_state?: string
  [key: string]: unknown
}

export interface ControlEventEnvelope {
  seqId: number
  event: string
  eventId?: string
  hubInstanceId: string
  envScope: string
  runId: string
  prevRunId?: string
  workOrderId: string
  commandId: string
  action: string
  divisionVersion?: number
  /** v1.1 / v1.2 structured targeting, revisions, task & approval fields. */
  controllerId?: string
  actorId?: string
  targetWorkerId?: string
  workerSuffix?: string
  agentId?: string
  instanceId?: string
  leaseId?: string
  bindingRevision?: number
  runRevision?: number
  leaseRevision?: number
  taskRef?: string
  taskRevision?: number
  triggerReason?: string
  triggerMessageId?: string
  parentTaskRef?: string
  deliveryId?: string
  deliverySeq?: number
  createdAt?: string
  controlOnly?: boolean
  wakeAllowed?: boolean
  reason?: string
  machineAuth?: ControlEventMachineAuth
  previousHoldId?: string | null
  holdId?: string | null
  holdRevision?: number
  machineKey?: string | null
  activationState?: string
  aliasConflict?: boolean
  data: Record<string, unknown>
}

export interface AgentMcpRpcRequest {
  jsonrpc: '2.0'
  id: number | string
  method: string
  params?: Record<string, unknown>
}

export interface AgentMcpRpcResponse {
  jsonrpc?: '2.0'
  id?: number | string | null
  result?: {
    content?: Array<{ type: string; text?: string }>
    isError?: boolean
    [key: string]: unknown
  }
  error?: {
    code: number
    message: string
    data?: unknown
  }
}

export type AgentMcpCatalogSource = 'order' | 'machine' | 'market' | 'forms' | 'trial'

export interface AgentMcpCatalogRelease {
  release_id: string
  name: string
  author?: string
  version: string
  digest?: string
  source: AgentMcpCatalogSource
  tools: string[]
  machine_label?: string
  app_id?: string
  permissions?: string[]
}

export interface AgentMcpCatalogResult {
  revision: string
  unchanged?: boolean
  items: AgentMcpCatalogRelease[]
}

export interface AgentMcpDescribeResult {
  name: string
  description: string
  inputSchema: Record<string, unknown>
  catalog_revision: string
  effect?: 'read' | 'write' | 'job'
  operation_id?: string
}

export interface AgentMcpExecuteResult {
  status: string
  result?: unknown
  operation_id?: string
  job_id?: string
  receipt_id?: string
  batch_id?: string | null
  result_ref?: string
  receipt?: Record<string, unknown> | null
  attached_items?: Array<Record<string, unknown>>
  display_message?: string
  approval_kind?: 'machine_auth' | 'upload_proposal'
  proposal_id?: string | null
  f2_proposal_id?: string | null
  needs_material_confirmation?: boolean
  uploaded?: boolean
  duplicate_suppressed?: boolean
  request_id?: string
  request_revision?: number
  hold_id?: string | null
  hold_revision?: number
  action_kind?: string
  message_id?: string
  previous_hold_id?: string | null
  terminal_reason?: string
  reason?: string
  error?: unknown
  message?: string
  [key: string]: unknown
}

export interface AgentMcpLookupOperationResult {
  operation_id?: string
  status: string
  job_id?: string
  receipt_id?: string
  batch_id?: string | null
  result_ref?: string
  receipt?: Record<string, unknown> | null
  attached_items?: Array<Record<string, unknown>>
  display_message?: string
  approval_kind?: 'machine_auth' | 'upload_proposal'
  proposal_id?: string | null
  f2_proposal_id?: string | null
  needs_material_confirmation?: boolean
  uploaded?: boolean
  terminal_reason?: string
  reason?: string
  error?: unknown
  message?: string
  [key: string]: unknown
}

export function mapMcpErrorCodeToStatus(code: string): number {
  switch (code.trim().toLowerCase()) {
    case 'invalid_parameters':
      return 400
    case 'auth_expired':
    case 'unauthorized':
      return 401
    case 'archive_recall_pending':
      return 202
    case 'denied':
    case 'machine_access_not_held':
    case 'material_confirmation_required':
    case 'large_file_approval_required':
    case 'proposal_rejected':
    case 'engineer_rejected_large_file':
    case 'forbidden':
    case 'agent_membership_revoked':
    case 'agent_must_reinvite':
      return 403
    case 'proposal_not_found':
      return 404
    case 'stale_binding':
    case 'stale_run':
    case 'stale_hold':
    case 'stale_catalog':
    case 'version_conflict':
    case 'idempotency_conflict':
    case 'ambiguous_machine':
    case 'ambiguous_app':
    case 'control_halted':
    case 'admin_override_stop':
    case 'material_not_prepared':
    case 'proposal_invalidated':
    case 'proposal_expired':
    case 'proposal_already_consumed':
    case 'source_changed':
    case 'machine_switched':
    case 'machine_access_revoked':
      return 409
    case 'task_expired':
      return 410
    case 'busy':
      return 429
    case 'unavailable':
    case 'unknown':
      return 503
    default:
      return 400
  }
}

export interface BotWsEvent {
  eventId: number
  event: string
  sandbox: boolean
  data: Record<string, unknown>
}

export interface BotWsHandlers {
  onAuthOk?: (info: { botId: string; displayName: string; publishStatus: string }) => void
  onEvent: (event: BotWsEvent) => void | Promise<void>
  onClose?: (code: number, reason: string) => void
}

export interface OpsApiClientOptions {
  baseUrl: string
  token: string
  envScope: EnvScope
  analysisHost: string
  timeoutMs?: number
  /** Optional custom fetch implementation (for unit tests or TLS custom agents). */
  fetchImpl?: typeof fetch
  /** Optional custom WebSocket constructor (defaults to Node 22 globalThis.WebSocket). */
  webSocketImpl?: typeof WebSocket
  /** Heartbeat ping interval in ms for /bots/ws (default 25_000). */
  wsPingIntervalMs?: number
}

/**
 * Parses raw SSE line chunks into canonical AgentControlHub frames while enforcing `expectedEnvScope`.
 */
export function parseSseLines(chunks: Iterable<string>, expectedEnvScope?: EnvScope): ParsedSseFrame[] {
  const out: ParsedSseFrame[] = []
  let curEvent = 'message'
  let curId = ''
  let dataLines: string[] = []

  const flush = (): void => {
    if (!dataLines.length) {
      curEvent = 'message'
      curId = ''
      return
    }
    const joined = dataLines.join('\n')
    let payload: Record<string, unknown>
    try {
      const parsed = JSON.parse(joined)
      payload = parsed && typeof parsed === 'object' ? (parsed as Record<string, unknown>) : { raw: joined }
    } catch {
      payload = { raw: joined }
    }
    if (expectedEnvScope) {
      const retEnv = String(payload.env_scope ?? '').trim().toLowerCase()
      if (retEnv && retEnv !== expectedEnvScope) {
        throw new OpsApiError(
          409,
          'env_scope_mismatch',
          `SSE event env_scope=${retEnv} does not match bound env_scope=${expectedEnvScope}`,
          { expected_env_scope: expectedEnvScope, actual_env_scope: retEnv },
        )
      }
    }
    out.push({ id: curId, event: curEvent, payload })
    curEvent = 'message'
    curId = ''
    dataLines = []
  }

  const combined = [...chunks].join('')
  for (const rawLine of combined.split(/\r?\n/)) {
    if (rawLine === '') {
      flush()
      continue
    }
    if (rawLine.startsWith(':')) continue
    if (rawLine.startsWith('event:')) curEvent = rawLine.slice(6).trim()
    else if (rawLine.startsWith('id:')) curId = rawLine.slice(3).trim()
    else if (rawLine.startsWith('data:')) dataLines.push(rawLine.slice(5).trim())
  }
  flush()
  return out
}

function optionalInt(raw: unknown): number | undefined {
  if (typeof raw === 'number' && Number.isFinite(raw)) return Math.trunc(raw)
  if (typeof raw === 'string' && /^\d+$/.test(raw.trim())) return Number.parseInt(raw.trim(), 10)
  return undefined
}

/** Normalizes a parsed SSE frame from AgentControlHub into a flat control-event envelope. */
export function extractControlEvent(frame: ParsedSseFrame): ControlEventEnvelope {
  const payload = frame.payload ?? {}
  const inner = payload.data && typeof payload.data === 'object' ? (payload.data as Record<string, unknown>) : {}
  const event = String(frame.event || payload.event || inner.type || payload.type || '').trim()
  const rawId = frame.id !== '' ? frame.id : payload.id
  const parsedSeq = Number(rawId)
  const seqId = Number.isFinite(parsedSeq) && parsedSeq > 0 ? Math.trunc(parsedSeq) : 0
  const rawDiv = inner.division_version ?? payload.division_version
  const divisionVersion = typeof rawDiv === 'number' && Number.isFinite(rawDiv) ? rawDiv : undefined
  const mergedData: Record<string, unknown> = Object.keys(inner).length
    ? { ...payload, ...inner }
    : payload

  const eventId = String(inner.event_id ?? payload.event_id ?? '').trim() || undefined
  const controllerId = String(inner.controller_id ?? payload.controller_id ?? '').trim() || undefined
  const canonicalActor = String(inner.actor_id ?? payload.actor_id ?? '').trim()
  const legacyActor = String(inner.worker_actor_id ?? payload.worker_actor_id ?? inner.target_worker_id ?? payload.target_worker_id ?? '').trim()
  const fallbackSubActor = String(inner.agent_actor_id ?? payload.agent_actor_id ?? '').trim()
  const actorId = canonicalActor || legacyActor || fallbackSubActor || undefined
  const targetWorkerId = String(inner.target_worker_id ?? payload.target_worker_id ?? '').trim() || undefined
  const workerSuffix = String(inner.worker_suffix ?? payload.worker_suffix ?? '').trim() || undefined
  const agentId = String(inner.agent_id ?? payload.agent_id ?? '').trim() || undefined
  const instanceId = String(inner.instance_id ?? payload.instance_id ?? '').trim() || undefined
  const leaseId = String(inner.lease_id ?? payload.lease_id ?? '').trim() || undefined
  const prevRunId = String(inner.prev_run_id ?? payload.prev_run_id ?? '').trim() || undefined
  const bindingRevision = optionalInt(inner.binding_revision ?? payload.binding_revision)
  const runRevision = optionalInt(inner.run_revision ?? payload.run_revision)
  const leaseRevision = optionalInt(inner.lease_revision ?? payload.lease_revision)
  const taskRef = String(inner.task_ref ?? payload.task_ref ?? '').trim() || undefined
  const taskRevision = optionalInt(inner.task_revision ?? inner.revision ?? payload.task_revision ?? payload.revision)
  const triggerReason = String(inner.trigger_reason ?? payload.trigger_reason ?? '').trim() || undefined
  const triggerMessageId = String(inner.trigger_message_id ?? inner.message_id ?? payload.trigger_message_id ?? payload.message_id ?? '').trim() || undefined
  const parentTaskRef = String(inner.parent_task_ref ?? payload.parent_task_ref ?? '').trim() || undefined
  const deliveryId = String(inner.delivery_id ?? payload.delivery_id ?? '').trim() || undefined
  const deliverySeq = optionalInt(inner.delivery_seq ?? payload.delivery_seq)
  const createdAt = String(inner.created_at ?? payload.created_at ?? '').trim() || undefined
  const controlOnly = typeof (inner.control_only ?? payload.control_only) === 'boolean'
    ? Boolean(inner.control_only ?? payload.control_only)
    : undefined
  const wakeAllowed = typeof (inner.wake_allowed ?? payload.wake_allowed) === 'boolean'
    ? Boolean(inner.wake_allowed ?? payload.wake_allowed)
    : undefined
  const reason = String(inner.reason ?? payload.reason ?? '').trim() || undefined
  const rawMachineAuth = (inner.machine_auth && typeof inner.machine_auth === 'object'
    ? inner.machine_auth
    : payload.machine_auth && typeof payload.machine_auth === 'object'
      ? payload.machine_auth
      : undefined) as Record<string, unknown> | undefined
  const machineAuth: ControlEventMachineAuth | undefined = rawMachineAuth
    ? {
      request_id: String(rawMachineAuth.request_id ?? '').trim() || undefined,
      request_revision: optionalInt(rawMachineAuth.request_revision),
      decision: String(rawMachineAuth.decision ?? '').trim() || undefined,
      hold_id: rawMachineAuth.hold_id === null ? null : (String(rawMachineAuth.hold_id ?? '').trim() || undefined),
      hold_revision: optionalInt(rawMachineAuth.hold_revision),
      machine_key: String(rawMachineAuth.machine_key ?? '').trim() || undefined,
      app_id: String(rawMachineAuth.app_id ?? '').trim() || undefined,
      permissions: Array.isArray(rawMachineAuth.permissions)
        ? rawMachineAuth.permissions.map(p => String(p).trim().toUpperCase()).filter(Boolean)
        : undefined,
      status: String(rawMachineAuth.status ?? '').trim() || undefined,
      activation_state: String(rawMachineAuth.activation_state ?? '').trim().toLowerCase() || undefined,
      note: typeof rawMachineAuth.note === 'string' ? rawMachineAuth.note : undefined,
    }
    : undefined

  // Canonical `previous_hold_id` with read-only compat fallback to `released_hold_id` (v1.2 §4.1)
  const rawCanonicalPrevHold = inner.previous_hold_id !== undefined ? inner.previous_hold_id : payload.previous_hold_id
  const rawLegacyPrevHold = inner.released_hold_id !== undefined ? inner.released_hold_id : payload.released_hold_id
  const canonicalPrevStr = rawCanonicalPrevHold === null ? null : (String(rawCanonicalPrevHold ?? '').trim() || undefined)
  const legacyPrevStr = rawLegacyPrevHold === null ? null : (String(rawLegacyPrevHold ?? '').trim() || undefined)
  const prevHoldConflict = canonicalPrevStr !== undefined && legacyPrevStr !== undefined && canonicalPrevStr !== legacyPrevStr
  const previousHoldId = canonicalPrevStr !== undefined ? canonicalPrevStr : legacyPrevStr

  const rawHoldId = inner.hold_id !== undefined ? inner.hold_id
    : payload.hold_id !== undefined ? payload.hold_id
      : rawMachineAuth?.hold_id
  const holdId = rawHoldId === null ? null : (String(rawHoldId ?? '').trim() || undefined)
  const holdRevision = optionalInt(inner.hold_revision ?? payload.hold_revision ?? rawMachineAuth?.hold_revision)
  const rawMachineKey = inner.machine_key !== undefined ? inner.machine_key : payload.machine_key
  const machineKey = rawMachineKey === null ? null : (String(rawMachineKey ?? '').trim() || undefined)
  const activationState = String(inner.activation_state ?? payload.activation_state ?? rawMachineAuth?.activation_state ?? '').trim().toLowerCase() || undefined

  return {
    seqId,
    event,
    ...(eventId ? { eventId } : {}),
    hubInstanceId: String(payload.hub_instance_id ?? inner.hub_instance_id ?? '').trim(),
    envScope: String(payload.env_scope ?? inner.env_scope ?? '').trim().toLowerCase(),
    runId: String(inner.run_id ?? payload.run_id ?? '').trim(),
    ...(prevRunId ? { prevRunId } : {}),
    workOrderId: String(inner.work_order_id ?? payload.work_order_id ?? '').trim(),
    commandId: String(inner.command_id ?? payload.command_id ?? '').trim(),
    action: String(inner.action ?? inner.command_type ?? payload.action ?? payload.command_type ?? '').trim().toLowerCase(),
    ...(divisionVersion !== undefined ? { divisionVersion } : {}),
    ...(controllerId ? { controllerId } : {}),
    ...(actorId ? { actorId } : {}),
    ...(targetWorkerId ? { targetWorkerId } : {}),
    ...(workerSuffix ? { workerSuffix } : {}),
    ...(agentId ? { agentId } : {}),
    ...(instanceId ? { instanceId } : {}),
    ...(leaseId ? { leaseId } : {}),
    ...(bindingRevision !== undefined ? { bindingRevision } : {}),
    ...(runRevision !== undefined ? { runRevision } : {}),
    ...(leaseRevision !== undefined ? { leaseRevision } : {}),
    ...(taskRef ? { taskRef } : {}),
    ...(taskRevision !== undefined ? { taskRevision } : {}),
    ...(triggerReason ? { triggerReason } : {}),
    ...(triggerMessageId ? { triggerMessageId } : {}),
    ...(parentTaskRef ? { parentTaskRef } : {}),
    ...(deliveryId ? { deliveryId } : {}),
    ...(deliverySeq !== undefined ? { deliverySeq } : {}),
    ...(createdAt ? { createdAt } : {}),
    ...(controlOnly !== undefined ? { controlOnly } : {}),
    ...(wakeAllowed !== undefined ? { wakeAllowed } : {}),
    ...(reason ? { reason } : {}),
    ...(machineAuth ? { machineAuth } : {}),
    ...(previousHoldId !== undefined ? { previousHoldId } : {}),
    ...(holdId !== undefined ? { holdId } : {}),
    ...(holdRevision !== undefined ? { holdRevision } : {}),
    ...(machineKey !== undefined ? { machineKey } : {}),
    ...(activationState ? { activationState } : {}),
    ...(prevHoldConflict ? { aliasConflict: true } : {}),
    data: mergedData,
  }
}

/** Native Node 22 REST, SSE, and WebSocket client for ops-platform-v3 work-order and F2 endpoints. */
export class OpsApiClient {
  readonly baseUrl: string
  readonly token: string
  readonly envScope: EnvScope
  readonly analysisHost: string
  private readonly timeoutMs: number
  private readonly fetchImpl: typeof fetch
  private readonly webSocketImpl: typeof WebSocket
  private readonly wsPingIntervalMs: number
  private rpcSeq = 0

  constructor(options: OpsApiClientOptions) {
    this.baseUrl = options.baseUrl.trim().replace(/\/+$/, '')
    this.token = options.token.trim()
    this.envScope = options.envScope
    this.analysisHost = options.analysisHost.trim() || 'DSH-OPS'
    this.timeoutMs = options.timeoutMs ?? 30_000
    this.fetchImpl = options.fetchImpl ?? globalThis.fetch.bind(globalThis)
    this.webSocketImpl = options.webSocketImpl ?? globalThis.WebSocket
    this.wsPingIntervalMs = options.wsPingIntervalMs ?? 25_000
  }

  /** Returns a derived client sharing baseUrl/envScope/transport but bound to a single-order `opsworker_...` token. */
  withToken(token: string): OpsApiClient {
    return new OpsApiClient({
      baseUrl: this.baseUrl,
      token,
      envScope: this.envScope,
      analysisHost: this.analysisHost,
      timeoutMs: this.timeoutMs,
      fetchImpl: this.fetchImpl,
      webSocketImpl: this.webSocketImpl,
      wsPingIntervalMs: this.wsPingIntervalMs,
    })
  }

  private headers(extra?: Record<string, string>): Record<string, string> {
    const out: Record<string, string> = {
      Accept: 'application/json',
      'User-Agent': `dsh-ops-superagent/0.2.0 (${this.analysisHost})`,
      'X-Ops-Agent-Kit': AGENT_KIT_PROTOCOL_VERSION,
      ...extra,
    }
    if (this.token) out['X-Bot-Token'] = this.token
    return out
  }

  private buildUrl(path: string, query?: Record<string, string | number | boolean | undefined | null>): string {
    const url = new URL(`${this.baseUrl}${path.startsWith('/') ? path : `/${path}`}`)
    if (query) {
      for (const [k, v] of Object.entries(query)) {
        if (v !== undefined && v !== null && v !== '') url.searchParams.set(k, String(v))
      }
    }
    return url.toString()
  }

  private assertEnvScope(res: Record<string, unknown>): Record<string, unknown> {
    const ret = String(res.env_scope ?? '').trim().toLowerCase()
    if (ret && ret !== this.envScope) {
      throw new OpsApiError(
        409,
        'env_scope_mismatch',
        `Server returned env_scope=${ret}, expected ${this.envScope}`,
        { expected_env_scope: this.envScope, actual_env_scope: ret },
      )
    }
    return res
  }

  async request<T extends Record<string, unknown> = Record<string, unknown>>(
    method: string,
    path: string,
    options: {
      body?: unknown
      query?: Record<string, string | number | boolean | undefined | null>
      signal?: AbortSignal
      timeoutMs?: number
    } = {},
  ): Promise<T> {
    const url = this.buildUrl(path, options.query)
    const timeout = AbortSignal.timeout(options.timeoutMs ?? this.timeoutMs)
    const signal = options.signal ? AbortSignal.any([options.signal, timeout]) : timeout
    const hasBody = options.body !== undefined
    const resp = await this.fetchImpl(url, {
      method: method.toUpperCase(),
      headers: this.headers(hasBody ? { 'Content-Type': 'application/json; charset=utf-8' } : undefined),
      body: hasBody ? JSON.stringify(options.body) : undefined,
      signal,
    })
    const raw = await resp.text()
    let parsed: Record<string, unknown> = {}
    if (raw.trim()) {
      try {
        const json = JSON.parse(raw)
        parsed = json && typeof json === 'object' ? (json as Record<string, unknown>) : { value: json }
      } catch {
        parsed = { raw, _non_json: true, _http_status: resp.status }
      }
    } else {
      parsed = { _empty_body: true, _http_status: resp.status }
    }
    if (!resp.ok) {
      const detail = parsed.detail
      if (detail && typeof detail === 'object') {
        const d = detail as Record<string, unknown>
        throw new OpsApiError(resp.status, String(d.code ?? 'http_error'), String(d.message ?? raw), d)
      }
      throw new OpsApiError(resp.status, String(parsed.code ?? 'http_error'), String(detail ?? parsed.message ?? raw), parsed)
    }
    return parsed as T
  }

  async downloadBytes(
    path: string,
    options: { query?: Record<string, string | number | boolean | undefined | null>; signal?: AbortSignal } = {},
  ): Promise<{
    bytes: Buffer
    contentType: string
    contentDisposition: string
    sha256: string
    expectedSha256?: string
    fileSource?: string
    readSource?: string
  }> {
    const url = this.buildUrl(path, options.query)
    const timeout = AbortSignal.timeout(60_000)
    const signal = options.signal ? AbortSignal.any([options.signal, timeout]) : timeout
    const resp = await this.fetchImpl(url, {
      method: 'GET',
      headers: this.headers({ Accept: '*/*' }),
      signal,
    })
    // 1.4.6 RC2 Item ①: HTTP 202 (e.g. `archive_recall_pending`) is a wait signal, NEVER attachment file bytes!
    if (resp.status === 202) {
      const raw = await resp.text().catch(() => '')
      let parsed: Record<string, unknown> = {}
      if (raw.trim()) {
        try {
          const json = JSON.parse(raw)
          parsed = json && typeof json === 'object' ? (json as Record<string, unknown>) : { raw }
        } catch {
          parsed = { raw }
        }
      }
      const recallObj = parsed.recall && typeof parsed.recall === 'object' && !Array.isArray(parsed.recall)
        ? (parsed.recall as Record<string, unknown>)
        : undefined
      const code = String(parsed.code ?? parsed.status ?? 'archive_recall_pending').trim() || 'archive_recall_pending'
      const recallId = String(parsed.recall_id ?? recallObj?.recall_id ?? '').trim() || undefined
      const message = String(parsed.message ?? '').trim()
        || '历史材料已归档，正在后台调取准备中（HTTP 202 等待态，并非附件正文），请就绪后重试下载'
      throw new OpsApiError(202, code, message, {
        ...parsed,
        pending_recall: true,
        ready: false,
        ...(recallId ? { recall_id: recallId } : {}),
      })
    }
    if (!resp.ok) {
      const raw = await resp.text()
      throw new OpsApiError(resp.status, 'download_failed', raw || `HTTP ${resp.status}`)
    }
    if (resp.status !== 200 && resp.status !== 206) {
      const raw = await resp.text().catch(() => '')
      throw new OpsApiError(resp.status, 'download_not_ready', raw || `Unexpected download HTTP ${resp.status}`)
    }
    const buf = Buffer.from(await resp.arrayBuffer())
    const sha256 = createHash('sha256').update(buf).digest('hex')
    const expectedRaw = (resp.headers.get('x-file-sha256') ?? '').trim().toLowerCase()
    const expectedSha256 = /^[0-9a-f]{64}$/.test(expectedRaw) ? expectedRaw : undefined
    if (expectedSha256 && sha256 !== expectedSha256) {
      throw new OpsApiError(
        502,
        'download_integrity_mismatch',
        `下载文件 SHA-256 校验不一致（expected=${expectedSha256.slice(0, 12)}..., actual=${sha256.slice(0, 12)}...），已拒绝保存`,
        { expected_sha256: expectedSha256, actual_sha256: sha256, bytes: buf.length },
      )
    }
    const fileSource = (resp.headers.get('x-ops-file-source') ?? '').trim() || undefined
    const readSource = (resp.headers.get('x-ops-read-source') ?? '').trim() || undefined
    return {
      bytes: buf,
      contentType: resp.headers.get('content-type') ?? 'application/octet-stream',
      contentDisposition: resp.headers.get('content-disposition') ?? '',
      sha256,
      ...(expectedSha256 ? { expectedSha256 } : {}),
      ...(fileSource ? { fileSource } : {}),
      ...(readSource ? { readSource } : {}),
    }
  }

  // ---- Identity & Control Plane ----

  whoami(signal?: AbortSignal) {
    return this.request<{
      ok?: boolean
      authenticated?: boolean
      actor?: {
        actor_id?: string
        actor_type?: string
        username?: string
        display_name?: string
        bot_role?: string
        scoped_work_order_id?: string
      } | null
      actor_id?: string
      actor_type?: string
      username?: string
      display_name?: string
      bot_role?: string
      scoped_work_order_id?: string
    }>('GET', '/me', { signal })
  }

  listActors(signal?: AbortSignal) {
    return this.request<{
      actors?: Array<{ actor_id?: string; enabled?: boolean | number; publish_status?: string; bot_role?: string }>
    }>('GET', '/actors', { signal })
  }

  async getControlState(
    signalOrOpts?: AbortSignal | {
      signal?: AbortSignal
      tasksAfterId?: number
      tasksLimit?: number
    },
  ) {
    const opts = signalOrOpts && typeof signalOrOpts === 'object' && !('aborted' in signalOrOpts)
      ? signalOrOpts
      : { signal: signalOrOpts as AbortSignal | undefined }
    const tasksAfterId = typeof opts.tasksAfterId === 'number' && Number.isFinite(opts.tasksAfterId) && opts.tasksAfterId >= 0
      ? Math.trunc(opts.tasksAfterId)
      : 0
    const tasksLimit = typeof opts.tasksLimit === 'number' && Number.isFinite(opts.tasksLimit)
      ? Math.max(1, Math.min(200, Math.trunc(opts.tasksLimit)))
      : 50
    const res = await this.request<{
      ok?: boolean
      env_scope?: string
      hub_instance_id?: string
      controller_id?: string
      agent_actor_id?: string
      runs?: Array<Record<string, unknown>>
      pending_commands?: Array<Record<string, unknown>>
      worker_holds?: ControlStateWorkerHold[]
      pending_worker_tasks?: Array<Record<string, unknown>>
      pending_worker_tasks_next_cursor?: number | null
      pending_worker_tasks_has_more?: boolean
      pending_worker_tasks_total?: number
    }>('GET', '/v3/agent/control-state', {
      query: {
        env_scope: this.envScope,
        tasks_after_id: tasksAfterId,
        tasks_limit: tasksLimit,
      },
      signal: opts.signal,
    })
    return this.assertEnvScope(res) as typeof res
  }

  async getMachineAuthStatus(woId: string, sinceRevision?: number, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>(
      'GET',
      `/v3/work-orders/${encodeURIComponent(woId)}/machine-auth/status`,
      {
        query: sinceRevision !== undefined ? { since_revision: sinceRevision } : undefined,
        signal,
      },
    )
  }

  async getRunState(runId: string, signal?: AbortSignal) {
    const res = await this.request<Record<string, unknown>>('GET', `/v3/agent/runs/${encodeURIComponent(runId)}`, {
      query: { env_scope: this.envScope },
      signal,
    })
    return this.assertEnvScope(res)
  }

  // ---- Work Order Queries & Collaboration ----

  listPool(query: { q?: string; stage?: string } = {}, signal?: AbortSignal) {
    return this.request<{ ok?: boolean; scope?: string; work_orders?: Array<Record<string, unknown>>; items?: Array<Record<string, unknown>> }>('GET', '/v3/work-orders/pool', {
      query: { q: query.q ?? '', stage: query.stage ?? 'all' },
      signal,
    })
  }

  listMyQueue(q = '', signal?: AbortSignal) {
    return this.request<{ ok?: boolean; scope?: string; work_orders?: Array<Record<string, unknown>>; items?: Array<Record<string, unknown>> }>('GET', '/v3/work-orders/my-queue', {
      query: { q },
      signal,
    })
  }

  getWorkOrder(woId: string, afterSeq = 0, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>('GET', `/v3/work-orders/${encodeURIComponent(woId)}`, {
      query: { after_seq: afterSeq },
      signal,
    })
  }

  postMessage(woId: string, text: string, requestId?: string, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>('POST', `/v3/work-orders/${encodeURIComponent(woId)}/messages`, {
      body: { text, channel_scope: 'machine', ...(requestId ? { request_id: requestId } : {}) },
      signal,
    })
  }

  reportHeartbeat(
    runId: string,
    payload: {
      action_text?: string
      tool_name?: string
      target_name?: string
      activity_state?: WorkerActivityState
      waiting_for?: string
      upload_progress?: OpsUploadProgress
    } = {},
    signal?: AbortSignal,
  ) {
    return this.request<Record<string, unknown>>('POST', `/v3/agent/runs/${encodeURIComponent(runId)}/heartbeat`, {
      body: {
        action_text: (payload.action_text ?? '').slice(0, 400),
        tool_name: (payload.tool_name ?? 'DSH-Worker').slice(0, 80),
        target_name: (payload.target_name ?? '').slice(0, 200),
        ...(payload.activity_state ? { activity_state: payload.activity_state } : {}),
        ...(payload.waiting_for !== undefined ? { waiting_for: payload.waiting_for.slice(0, 80) } : {}),
        ...(payload.upload_progress ? { upload_progress: payload.upload_progress } : {}),
      },
      signal,
    })
  }

  reportProgress(
    runId: string,
    payload: {
      tool_name?: string
      target_name?: string
      step?: number
      total?: number
      action_text?: string
      completed?: boolean
      division_version?: number
    },
    signal?: AbortSignal,
  ) {
    return this.request<Record<string, unknown>>('POST', `/v3/agent/runs/${encodeURIComponent(runId)}/progress`, {
      body: {
        tool_name: payload.tool_name ?? 'DSH-Worker',
        target_name: payload.target_name ?? '',
        step: payload.step ?? null,
        total: payload.total ?? null,
        action_text: payload.action_text ?? '',
        completed: payload.completed ?? false,
        ...(payload.division_version !== undefined ? { division_version: payload.division_version } : {}),
      },
      signal,
    })
  }

  initChunkUpload(
    woId: string,
    body: {
      filename: string
      total_bytes: number
      mime_type?: string
      note?: string
      category?: string
      post_to_chat?: boolean
      artifact_role?: string
      compare_label?: string
      source_batch_id?: string
      run_id?: string
      expected_sha256?: string
      proposal_id?: string
      chunk_bytes?: number
    },
    signal?: AbortSignal,
  ) {
    return this.request<Record<string, unknown>>('POST', `/v3/work-orders/${encodeURIComponent(woId)}/uploads/init`, {
      body: body as Record<string, unknown>,
      signal,
    })
  }

  async uploadChunkPart(
    woId: string,
    uploadId: string,
    offset: number,
    totalBytes: number,
    partBytes: number,
    bodyStream: ReadableStream<Uint8Array> | Uint8Array,
    signal?: AbortSignal,
  ): Promise<Record<string, unknown>> {
    const url = this.buildUrl(`/v3/work-orders/${encodeURIComponent(woId)}/uploads/${encodeURIComponent(uploadId)}/part`, { offset })
    const timeout = AbortSignal.timeout(10 * 60_000)
    const mergedSignal = signal ? AbortSignal.any([signal, timeout]) : timeout
    const endInclusive = offset + partBytes - 1
    const init: RequestInit & { duplex?: 'half' } = {
      method: 'PUT',
      headers: this.headers({
        'Content-Type': 'application/octet-stream',
        'Content-Length': String(partBytes),
        'Content-Range': `bytes ${offset}-${endInclusive}/${totalBytes}`,
      }),
      body: bodyStream as BodyInit,
      signal: mergedSignal,
      ...(bodyStream instanceof Uint8Array ? {} : { duplex: 'half' }),
    }
    const resp = await this.fetchImpl(url, init)
    const raw = await resp.text()
    let parsed: Record<string, unknown> = {}
    if (raw) {
      try {
        parsed = JSON.parse(raw) as Record<string, unknown>
      } catch {
        parsed = { raw }
      }
    }
    if (!resp.ok) {
      const detail = parsed.detail
      if (detail && typeof detail === 'object') {
        const d = detail as Record<string, unknown>
        throw new OpsApiError(resp.status, String(d.code ?? 'http_error'), String(d.message ?? raw), d)
      }
      throw new OpsApiError(resp.status, String(parsed.code ?? 'http_error'), String(detail ?? parsed.message ?? raw), parsed)
    }
    return parsed
  }

  completeChunkUpload(
    woId: string,
    uploadId: string,
    body: {
      expected_sha256?: string
      note?: string
      post_to_chat?: boolean
      compare_label?: string
    } = {},
    signal?: AbortSignal,
  ) {
    return this.request<Record<string, unknown>>(
      'POST',
      `/v3/work-orders/${encodeURIComponent(woId)}/uploads/${encodeURIComponent(uploadId)}/complete`,
      { body: body as Record<string, unknown>, timeoutMs: 5 * 60_000, signal },
    )
  }

  cancelChunkUpload(woId: string, uploadId: string, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>(
      'DELETE',
      `/v3/work-orders/${encodeURIComponent(woId)}/uploads/${encodeURIComponent(uploadId)}`,
      { signal },
    )
  }

  /** Read-only query of upload approval proposals visible to the current scoped Worker (recent 50). */
  listUploadProposals(woId: string, signal?: AbortSignal) {
    return this.request<{
      ok?: boolean
      proposals?: Array<Record<string, unknown>>
      data?: { proposals?: Array<Record<string, unknown>> }
    }>('GET', `/v3/work-orders/${encodeURIComponent(woId)}/upload-proposals`, { signal })
  }

  /** Channel B: streaming multipart upload (`POST /v3/work-orders/{wo_id}/files`) for small/medium files. */
  async uploadWorkOrderFileMultipart(
    woId: string,
    filePath: string,
    opts: { note?: string; category?: string; postToChat?: boolean; runId?: string } = {},
    signal?: AbortSignal,
  ): Promise<Record<string, unknown>> {
    const name = basename(filePath)
    const mime = guessMimeType(name)
    const raw = await readFile(filePath)
    const form = new FormData()
    form.append('file', new Blob([raw], { type: mime }), name)
    if (opts.note) form.append('note', opts.note)
    if (opts.category) form.append('category', opts.category)
    form.append('post_to_chat', String(opts.postToChat ?? true))
    if (opts.runId) form.append('run_id', opts.runId)
    const url = this.buildUrl(`/v3/work-orders/${encodeURIComponent(woId)}/files`)
    const timeout = AbortSignal.timeout(5 * 60_000)
    const mergedSignal = signal ? AbortSignal.any([signal, timeout]) : timeout
    const resp = await this.fetchImpl(url, {
      method: 'POST',
      headers: this.headers(),
      body: form,
      signal: mergedSignal,
    })
    const text = await resp.text()
    let parsed: Record<string, unknown> = {}
    if (text) {
      try { parsed = JSON.parse(text) as Record<string, unknown> } catch { parsed = { raw: text } }
    }
    if (!resp.ok) {
      const detail = parsed.detail
      if (detail && typeof detail === 'object') {
        const d = detail as Record<string, unknown>
        throw new OpsApiError(resp.status, String(d.code ?? 'http_error'), String(d.message ?? text), d)
      }
      throw new OpsApiError(resp.status, String(parsed.code ?? 'http_error'), String(detail ?? parsed.message ?? text), parsed)
    }
    return parsed
  }

  /**
   * Uploads any local file or image (no size limit, including 1.3 GB+ raw images and `.pyccdcase` packages):
   * - `total_bytes > smallBase64LimitBytes` (default 8 MiB) with `workOrderId`: uses Channel A (100 MiB streaming
   *   chunked upload `uploads/init -> PUT /part?offset=... (3x retry) -> /complete` with constant ~4 MiB RAM,
   *   streaming SHA-256 verification, real-time Agent card progress bar, and auto-cancel cleanup on fatal error).
   * - `total_bytes <= smallBase64LimitBytes`: uses Channel C (`POST /v3/agent/runs/{run_id}/artifact`) with `post_to_chat`.
   */
  async uploadArtifact(
    runId: string,
    filePath: string,
    opts: {
      workOrderId?: string
      artifactRole?: OpsArtifactRole
      sourceBatchId?: string
      compareLabel?: string
      note?: string
      category?: string
      postToChat?: boolean
      divisionVersion?: number
      /** Existing >4 GiB approval proposal_id to resume with once approved. */
      proposalId?: string
      /** Optional pre-frozen expected SHA-256 to verify source stability before resuming a proposal. */
      expectedSha256?: string
      /** Optional pre-frozen expected byte length to verify source stability before resuming a proposal. */
      expectedSizeBytes?: number
      /** Override 8 MiB threshold (primarily for tests). */
      smallBase64LimitBytes?: number
      /** Override 4 GiB large-file approval threshold (primarily for tests). */
      largeFileThresholdBytes?: number
      /** Override 100 MiB chunk size (primarily for tests). */
      chunkBytes?: number
      /** Retries per failed part (default 3). */
      maxPartRetries?: number
    } = {},
    signal?: AbortSignal,
  ) {
    const info = await stat(filePath)
    const initialSize = info.size
    if (initialSize <= 0) {
      throw new OpsApiError(422, 'empty_file', `待上传文件为空：${basename(filePath)}`)
    }
    const name = basename(filePath)
    const stem = name.slice(0, name.length - extname(name).length) || name
    const mime = guessMimeType(name)
    const role: OpsArtifactRole = opts.artifactRole ?? (isStandardImageFile(name) ? 'compare_image' : 'file')
    const postToChat = opts.postToChat ?? true
    const smallLimit = opts.smallBase64LimitBytes ?? SMALL_BASE64_UPLOAD_LIMIT
    const largeFileThreshold = opts.largeFileThresholdBytes ?? AGENT_LARGE_FILE_APPROVAL_THRESHOLD_BYTES
    const cleanProposalId = opts.proposalId?.trim() || undefined
    const exceedsLargeThreshold = initialSize > largeFileThreshold
    const requiresProposalPreHash = exceedsLargeThreshold || Boolean(cleanProposalId)

    if (opts.workOrderId && (initialSize > smallLimit || requiresProposalPreHash)) {
      const woId = opts.workOrderId
      const requestedChunk = Math.max(256 * 1024, Math.min(256 * 1024 * 1024, opts.chunkBytes ?? DEFAULT_CHUNK_UPLOAD_BYTES))
      let totalBytes = initialSize
      let precomputedSha256: string | undefined
      let frozenMtimeMs: number | undefined

      // 1.4.6 RC2 Item ②: For files > 4 GiB (or resuming an existing proposal_id), freeze snapshot & stream-compute exact size + SHA-256 BEFORE initChunkUpload!
      if (requiresProposalPreHash) {
        const frozen = await freezeAndHashLocalFile(filePath)
        totalBytes = frozen.size
        precomputedSha256 = frozen.sha256
        frozenMtimeMs = frozen.mtimeMs
        if (opts.expectedSizeBytes !== undefined && frozen.size !== opts.expectedSizeBytes) {
          throw new OpsApiError(
            409,
            'source_changed',
            `原审批文件大小已变化（原 ${opts.expectedSizeBytes} 字节，现 ${frozen.size} 字节），已停止上传，请重新发起审批`,
            { proposal_id: cleanProposalId ?? null, expected_size: opts.expectedSizeBytes, actual_size: frozen.size },
          )
        }
        if (opts.expectedSha256 && frozen.sha256 !== opts.expectedSha256.trim().toLowerCase()) {
          throw new OpsApiError(
            409,
            'source_changed',
            `原审批文件摘要已变化，已停止上传，请确认原件未改动或重新发起审批`,
            { proposal_id: cleanProposalId ?? null, expected_sha256: opts.expectedSha256.trim().toLowerCase(), actual_sha256: frozen.sha256 },
          )
        }
      }

      let initRes: Record<string, unknown>
      try {
        initRes = await this.initChunkUpload(
          woId,
          {
            filename: name,
            total_bytes: totalBytes,
            mime_type: mime,
            note: opts.note ?? '',
            category: opts.category ?? '',
            post_to_chat: postToChat,
            artifact_role: role,
            compare_label: opts.compareLabel ?? stem,
            source_batch_id: opts.sourceBatchId ?? '',
            run_id: runId,
            ...(precomputedSha256 ? { expected_sha256: precomputedSha256 } : {}),
            ...(cleanProposalId ? { proposal_id: cleanProposalId } : {}),
            chunk_bytes: requestedChunk,
          },
          signal,
        )
      } catch (error) {
        if (error instanceof OpsApiError) {
          const detail = error.detail && typeof error.detail === 'object' ? (error.detail as Record<string, unknown>) : {}
          const code = error.code.toLowerCase()
          const pid = String(detail.proposal_id ?? cleanProposalId ?? '').trim() || null
          if (error.status === 403 && code === 'large_file_approval_required') {
            return {
              ok: false,
              status: 'pending_approval',
              code: 'large_file_approval_required',
              approval_kind: 'upload_proposal',
              proposal_id: pid,
              expected_sha256: precomputedSha256 ?? null,
              total_bytes: totalBytes,
              ...(frozenMtimeMs !== undefined ? { file_mtime_ms: frozenMtimeMs } : {}),
              threshold_bytes: Number(detail.threshold_bytes ?? largeFileThreshold),
              upload_id: null,
              bytes_transferred: 0,
              uploaded: false,
              stop_polling: false,
              in_progress: true,
              message: error.rawMessage || '文件超过 4 GiB，已准备完整摘要并向工单提交审批卡片，批准前零字节传输',
            }
          }
          if (
            (error.status === 403 && (code === 'proposal_rejected' || code === 'engineer_rejected_large_file'))
            || (error.status === 409 && (code === 'proposal_invalidated' || code === 'proposal_expired' || code === 'proposal_already_consumed'))
          ) {
            return {
              ok: false,
              status: 'failed',
              code,
              reason: code,
              approval_kind: 'upload_proposal',
              proposal_id: pid,
              expected_sha256: precomputedSha256 ?? null,
              total_bytes: totalBytes,
              upload_id: null,
              bytes_transferred: 0,
              uploaded: false,
              stop_polling: true,
              in_progress: false,
              message: error.rawMessage,
            }
          }
        }
        throw error
      }

      const uploadId = String(initRes.upload_id ?? '').trim()
      if (!uploadId) {
        throw new OpsApiError(502, 'missing_upload_id', `uploads/init for ${woId} returned no upload_id`)
      }
      const rawServerChunk = Number(initRes.chunk_bytes ?? requestedChunk)
      const effChunkBytes = Number.isFinite(rawServerChunk) && rawServerChunk >= 1
        ? Math.trunc(rawServerChunk)
        : requestedChunk
      const maxRetries = Math.max(0, Math.trunc(opts.maxPartRetries ?? 3))

      try {
        let offset = 0
        while (offset < totalBytes) {
          const partLen = Math.min(effChunkBytes, totalBytes - offset)
          const endInclusive = offset + partLen - 1
          let attempt = 0
          while (true) {
            try {
              const nodeStream = createReadStream(filePath, {
                start: offset,
                end: endInclusive,
                highWaterMark: 4 * 1024 * 1024,
              })
              const webStream = Readable.toWeb(nodeStream) as unknown as ReadableStream<Uint8Array>
              await this.uploadChunkPart(woId, uploadId, offset, totalBytes, partLen, webStream, signal)
              break
            } catch (error) {
              // Never retry non-transient auth/control/session errors or caller aborts
              const nonRetryable = signal?.aborted
                || (error instanceof OpsApiError && (error.status === 400 || error.status === 401 || error.status === 403 || error.status === 404 || error.status === 409 || error.status === 422))
              if (nonRetryable || attempt >= maxRetries) throw error
              attempt++
              await delay(Math.min(1000 * attempt, 5000), undefined, { signal }).catch(() => {})
            }
          }
          offset += partLen
        }
        const sha256 = await computeFileSha256Streaming(filePath)
        if (precomputedSha256 && sha256 !== precomputedSha256) {
          throw new OpsApiError(
            409,
            'source_changed',
            `文件 ${name} 在分片上传期间发生变化（摘要与审批提案不一致），已取消本次上传会话`,
            { proposal_id: cleanProposalId ?? null, expected_sha256: precomputedSha256, actual_sha256: sha256 },
          )
        }
        const completed = await this.completeChunkUpload(
          woId,
          uploadId,
          {
            expected_sha256: sha256,
            note: opts.note ?? '',
            post_to_chat: postToChat,
            compare_label: opts.compareLabel ?? stem,
          },
          signal,
        )
        return {
          ...completed,
          upload_channel: 'chunked',
          total_bytes: totalBytes,
          sha256,
          ...(cleanProposalId ? { proposal_id: cleanProposalId } : {}),
        }
      } catch (error) {
        await this.cancelChunkUpload(woId, uploadId).catch(() => {})
        throw error
      }
    }

    const raw = await readFile(filePath)
    const dataUrl = `data:${mime};base64,${raw.toString('base64')}`
    return this.request<Record<string, unknown>>('POST', `/v3/agent/runs/${encodeURIComponent(runId)}/artifact`, {
      body: {
        filename: name,
        data_url: dataUrl,
        artifact_role: role,
        source_batch_id: opts.sourceBatchId ?? '',
        compare_label: opts.compareLabel ?? stem,
        note: opts.note ?? '',
        post_to_chat: postToChat,
        ...(opts.divisionVersion !== undefined ? { division_version: opts.divisionVersion } : {}),
      },
      signal,
    })
  }

  updateSummary(
    woId: string,
    fields: { verified_facts?: string; open_hypotheses?: string; blockers?: string; next_step?: string },
    signal?: AbortSignal,
  ) {
    return this.request<Record<string, unknown>>('PATCH', `/v3/work-orders/${encodeURIComponent(woId)}/summary`, {
      body: fields,
      signal,
    })
  }

  // ---- Work-Order Checklist & Plan Items ----

  listChecklistItems(woId: string, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>('GET', `/v3/work-orders/${encodeURIComponent(woId)}/checklist-items`, {
      signal,
    })
  }

  createChecklistItem(woId: string, body: ChecklistItemCreatePayload, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>('POST', `/v3/work-orders/${encodeURIComponent(woId)}/checklist-items`, {
      body: body as unknown as Record<string, unknown>,
      signal,
    })
  }

  updateChecklistItem(woId: string, itemId: string, body: ChecklistItemUpdatePayload, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>(
      'PATCH',
      `/v3/work-orders/${encodeURIComponent(woId)}/checklist-items/${encodeURIComponent(itemId)}`,
      { body: body as unknown as Record<string, unknown>, signal },
    )
  }

  deleteChecklistItem(woId: string, itemId: string, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>(
      'DELETE',
      `/v3/work-orders/${encodeURIComponent(woId)}/checklist-items/${encodeURIComponent(itemId)}`,
      { signal },
    )
  }

  listPlanItems(woId: string, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>('GET', `/v3/work-orders/${encodeURIComponent(woId)}/plan-items`, {
      signal,
    })
  }

  createPlanItem(woId: string, body: PlanItemCreatePayload, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>('POST', `/v3/work-orders/${encodeURIComponent(woId)}/plan-items`, {
      body: body as unknown as Record<string, unknown>,
      signal,
    })
  }

  updatePlanItem(woId: string, itemId: string, body: PlanItemUpdatePayload, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>(
      'PATCH',
      `/v3/work-orders/${encodeURIComponent(woId)}/plan-items/${encodeURIComponent(itemId)}`,
      { body: body as unknown as Record<string, unknown>, signal },
    )
  }

  deletePlanItem(woId: string, itemId: string, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>(
      'DELETE',
      `/v3/work-orders/${encodeURIComponent(woId)}/plan-items/${encodeURIComponent(itemId)}`,
      { signal },
    )
  }

  ackControl(
    runId: string,
    payload: {
      status: 'paused' | 'stopped'
      done_summary?: string
      current_progress?: string
      remaining_items?: string
      blockers?: string
      suggestion?: string
      ask_division?: boolean
      command_id?: string
    },
    signal?: AbortSignal,
  ) {
    return this.request<Record<string, unknown>>('POST', `/v3/agent/runs/${encodeURIComponent(runId)}/ack`, {
      body: {
        status: payload.status,
        done_summary: payload.done_summary ?? '',
        current_progress: payload.current_progress ?? '',
        remaining_items: payload.remaining_items ?? '',
        blockers: payload.blockers ?? '',
        suggestion: payload.suggestion ?? '',
        ask_division: payload.ask_division ?? true,
        ...(payload.command_id ? { command_id: payload.command_id } : {}),
      },
      signal,
    })
  }

  downloadWorkOrderFile(woId: string, batchId: string, relPath?: string, signal?: AbortSignal) {
    return this.downloadBytes(`/v3/work-orders/${encodeURIComponent(woId)}/files/${encodeURIComponent(batchId)}/download`, {
      query: relPath ? { rel_path: relPath } : undefined,
      signal,
    })
  }

  // ---- Scoped Worker Lease Dispatch, Context Archive & Closure Summary ----

  dispatchWorker(
    woId: string,
    opts: {
      operationId?: string
      workerSuffix?: string
      workerRole?: 'worker' | 'kb_summary'
      taskScope?: string
      analysisHost?: string
      ttlMinutes?: number
      toolMode?: string
      reuseExisting?: boolean
      targetRunId?: string
      templateId?: string
      templateRevision?: number
      initialTask?: boolean
    } = {},
    signal?: AbortSignal,
  ) {
    return this.request<Record<string, unknown>>('POST', `/v3/work-orders/${encodeURIComponent(woId)}/dispatch-worker`, {
      body: {
        ...(opts.operationId ? { operation_id: opts.operationId } : {}),
        worker_suffix: opts.workerSuffix ?? '',
        worker_role: opts.workerRole ?? 'worker',
        task_scope: opts.taskScope ?? '',
        analysis_host: opts.analysisHost ?? this.analysisHost,
        ttl_minutes: opts.ttlMinutes ?? 180,
        tool_mode: opts.toolMode ?? 'toolkit_managed',
        reuse_existing: opts.reuseExisting ?? true,
        ...(opts.targetRunId ? { target_run_id: opts.targetRunId } : {}),
        ...(opts.templateId ? { template_id: opts.templateId } : {}),
        ...(opts.templateRevision !== undefined ? { template_revision: opts.templateRevision } : {}),
        ...(opts.initialTask !== undefined ? { initial_task: opts.initialTask } : {}),
      },
      signal,
    })
  }

  revokeWorker(woId: string, leaseId: string, reason = '', signal?: AbortSignal) {
    return this.request<Record<string, unknown>>(
      'POST',
      `/v3/work-orders/${encodeURIComponent(woId)}/workers/${encodeURIComponent(leaseId)}/revoke`,
      { body: { reason }, signal },
    )
  }

  renewWorker(
    woId: string,
    leaseId: string,
    extendMinutes = 180,
    signalOrOpts?: AbortSignal | { operationId?: string; signal?: AbortSignal },
  ) {
    const opts = signalOrOpts && typeof signalOrOpts === 'object' && !('aborted' in signalOrOpts)
      ? signalOrOpts
      : { signal: signalOrOpts as AbortSignal | undefined }
    return this.request<Record<string, unknown>>(
      'POST',
      `/v3/work-orders/${encodeURIComponent(woId)}/workers/${encodeURIComponent(leaseId)}/renew`,
      {
        body: {
          ...(opts.operationId ? { operation_id: opts.operationId } : {}),
          extend_minutes: Math.max(10, Math.min(1440, Math.trunc(extendMinutes))),
        },
        signal: opts.signal,
      },
    )
  }

  archiveWorkerContext(
    woId: string,
    payload: {
      checkpoint_reason: 'hold' | 'archive' | 'handoff' | 'manual'
      worker_session_id: string
      context_summary?: string
      worker_context_json?: Record<string, unknown>
      worker_context_markdown?: string
      run_id?: string
    },
    signal?: AbortSignal,
  ) {
    return this.request<Record<string, unknown>>('POST', `/v3/work-orders/${encodeURIComponent(woId)}/worker-context`, {
      body: {
        checkpoint_reason: payload.checkpoint_reason || 'hold',
        worker_session_id: payload.worker_session_id,
        context_summary: payload.context_summary ?? '',
        worker_context_json: payload.worker_context_json ?? {},
        worker_context_markdown: payload.worker_context_markdown ?? '',
        run_id: payload.run_id ?? '',
      },
      signal,
    })
  }

  getWorkerContext(woId: string, includeContent = true, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>('GET', `/v3/work-orders/${encodeURIComponent(woId)}/worker-context`, {
      query: { include_content: includeContent ? 'true' : 'false' },
      signal,
    })
  }

  submitKnowledgeSummary(
    woOrJobId: string,
    payload: {
      title?: string
      markdown_content: string
      kb_url?: string
      worker_session_id?: string
      context_summary?: string
      worker_context_json?: Record<string, unknown>
      worker_context_markdown?: string
      run_id?: string
    },
    signal?: AbortSignal,
  ) {
    const path = woOrJobId.startsWith('arc-')
      ? `/v3/archive/jobs/${encodeURIComponent(woOrJobId)}/knowledge-summary`
      : `/v3/work-orders/${encodeURIComponent(woOrJobId)}/knowledge-summary`
    return this.request<Record<string, unknown>>('POST', path, {
      body: {
        title: payload.title ?? '',
        markdown_content: payload.markdown_content,
        kb_url: payload.kb_url ?? '',
        worker_session_id: payload.worker_session_id ?? '',
        context_summary: payload.context_summary ?? '',
        ...(payload.worker_context_json ? { worker_context_json: payload.worker_context_json } : {}),
        worker_context_markdown: payload.worker_context_markdown ?? '',
        run_id: payload.run_id ?? '',
      },
      signal,
    })
  }

  getArchiveOverview(signal?: AbortSignal) {
    return this.request<Record<string, unknown>>('GET', '/v3/archive/overview', { signal })
  }

  // ---- v1.1 Lease-Authenticated Agent MCP JSON-RPC Channel ----

  /**
   * Sends a single JSON-RPC 2.0 MCP request through M's lease-verified Worker proxy:
   * `POST /v3/work-orders/{wo_id}/runs/{run_id}/agent-mcp`.
   * Path parameters (`woId`, `runId`) MUST come solely from verified local lease records (never model input),
   * and this client MUST carry only the Worker's scoped `opsworker_...` token (never master or personal credentials).
   */
  async callAgentMcp(
    woId: string,
    runId: string,
    rpc: AgentMcpRpcRequest,
    signal?: AbortSignal,
  ): Promise<AgentMcpRpcResponse> {
    if (!woId.trim() || !runId.trim()) {
      throw new OpsApiError(400, 'invalid_binding_path', 'agent-mcp requires verified local work_order_id and run_id')
    }
    if (!this.token) {
      throw new OpsApiError(401, 'auth_expired', 'agent-mcp requires an active scoped worker lease token')
    }
    const path = `/v3/work-orders/${encodeURIComponent(woId)}/runs/${encodeURIComponent(runId)}/agent-mcp`
    return this.request<AgentMcpRpcResponse & Record<string, unknown>>('POST', path, {
      body: rpc,
      signal,
    })
  }

  /**
   * Invokes an L1 MCP tool (`get_task`, `claim_task`, `get_context`, `hub_catalog`, `hub_describe`, `hub_execute`,
   * `finish_task`, `lookup_operation`) over `POST /v3/work-orders/{wo_id}/runs/{run_id}/agent-mcp` and unwraps
   * the JSON-encoded text content and business error envelope.
   */
  async callAgentMcpTool<T extends Record<string, unknown> = Record<string, unknown>>(
    woId: string,
    runId: string,
    toolName: string,
    args: Record<string, unknown>,
    signal?: AbortSignal,
  ): Promise<T> {
    const rpcId = ++this.rpcSeq
    const rpcResp = await this.callAgentMcp(
      woId,
      runId,
      {
        jsonrpc: '2.0',
        id: rpcId,
        method: 'tools/call',
        params: {
          name: toolName,
          arguments: args,
        },
      },
      signal,
    )
    const rawRpc = rpcResp as Record<string, unknown>
    if (rawRpc._empty_body === true || rawRpc._non_json === true || (rpcResp.result === undefined && rpcResp.error === undefined)) {
      const httpStatus = typeof rawRpc._http_status === 'number' ? rawRpc._http_status : 502
      throw new OpsApiError(
        httpStatus === 202 ? 202 : 502,
        'unconfirmed_response',
        `MCP tool ${toolName} returned empty, truncated, or unconfirmed proxy response (HTTP ${httpStatus})`,
        rpcResp,
      )
    }
    if (rpcResp.error) {
      throw new OpsApiError(
        502,
        'mcp_protocol_error',
        String(rpcResp.error.message || `JSON-RPC error ${rpcResp.error.code}`),
        rpcResp.error,
      )
    }
    const result = rpcResp.result ?? {}
    let payload: Record<string, unknown> = {}
    const firstText = Array.isArray(result.content)
      ? result.content.find(c => c && typeof c === 'object' && typeof c.text === 'string')?.text
      : undefined
    if (typeof firstText === 'string' && firstText.trim()) {
      try {
        const parsed = JSON.parse(firstText)
        payload = parsed && typeof parsed === 'object' ? (parsed as Record<string, unknown>) : { value: parsed }
      } catch {
        throw new OpsApiError(
          502,
          'invalid_json_response',
          `MCP tool ${toolName} returned malformed JSON text content`,
          { raw: firstText.slice(0, 240) },
        )
      }
    } else if (result && typeof result === 'object') {
      payload = result as Record<string, unknown>
    }

    if (result.isError === true || payload.ok === false) {
      const code = String(payload.code ?? 'mcp_tool_error').trim()
      const msg = String(payload.message ?? payload.raw ?? `MCP tool ${toolName} failed (${code})`)
      const status = mapMcpErrorCodeToStatus(code)
      throw new OpsApiError(status, code, msg, payload)
    }

    if (payload.ok === true && payload.data && typeof payload.data === 'object' && !Array.isArray(payload.data)) {
      const dataObj = payload.data as Record<string, unknown>
      return {
        ...dataObj,
        ...(payload.operation_id !== undefined && dataObj.operation_id === undefined ? { operation_id: payload.operation_id } : {}),
      } as T
    }
    return payload as T
  }

  mcpGetTask(woId: string, runId: string, args: { task_ref: string; revision: number }, signal?: AbortSignal) {
    return this.callAgentMcpTool<Record<string, unknown>>(woId, runId, 'get_task', args, signal)
  }

  mcpClaimTask(woId: string, runId: string, args: { task_ref: string; revision: number }, signal?: AbortSignal) {
    return this.callAgentMcpTool<Record<string, unknown>>(woId, runId, 'claim_task', args, signal)
  }

  mcpGetContext(
    woId: string,
    runId: string,
    args: { task_ref: string; revision: number; known_cursor?: string | number; known_catalog?: string; limit?: number },
    signal?: AbortSignal,
  ) {
    return this.callAgentMcpTool<Record<string, unknown>>(woId, runId, 'get_context', args, signal)
  }

  mcpHubCatalog(
    woId: string,
    runId: string,
    args: { task_ref: string; task_revision: number; revision?: string },
    signal?: AbortSignal,
  ) {
    return this.callAgentMcpTool<AgentMcpCatalogResult & Record<string, unknown>>(woId, runId, 'hub_catalog', args, signal)
  }

  mcpHubDescribe(
    woId: string,
    runId: string,
    args: { task_ref: string; task_revision: number; release_id: string; tool: string },
    signal?: AbortSignal,
  ) {
    return this.callAgentMcpTool<AgentMcpDescribeResult & Record<string, unknown>>(woId, runId, 'hub_describe', args, signal)
  }

  mcpHubExecute(
    woId: string,
    runId: string,
    args: {
      task_ref: string
      task_revision: number
      release_id: string
      tool: string
      arguments: Record<string, unknown>
      catalog_revision: string
      operation_id?: string
    },
    signal?: AbortSignal,
  ) {
    return this.callAgentMcpTool<AgentMcpExecuteResult>(woId, runId, 'hub_execute', args, signal)
  }

  mcpFinishTask(
    woId: string,
    runId: string,
    args: {
      task_ref: string
      revision: number
      outcome: 'done' | 'waiting_approval' | 'failed'
      summary: string
      artifact_refs?: string[]
      request_id?: string
    },
    signal?: AbortSignal,
  ) {
    return this.callAgentMcpTool<Record<string, unknown>>(woId, runId, 'finish_task', args, signal)
  }

  mcpLookupOperation(
    woId: string,
    runId: string,
    args: { task_ref: string; revision: number; operation_id: string },
    signal?: AbortSignal,
  ) {
    return this.callAgentMcpTool<AgentMcpLookupOperationResult>(woId, runId, 'lookup_operation', args, signal)
  }

  // ---- F2 Field Machine Read-Only Tools (Legacy v3.1.0 Path) ----

  async callF2(action: F2Action, args: Record<string, unknown>, signal?: AbortSignal): Promise<Record<string, unknown>> {
    if (this.envScope !== 'prod' || !this.baseUrl.startsWith('https://')) {
      throw new OpsApiError(
        403,
        'secure_production_transport_required',
        'F2 field machine tools strictly require envScope=prod over https://',
      )
    }
    return this.request<Record<string, unknown>>('POST', `/v3/f2/${action}`, { body: args, signal })
  }

  // ---- Streaming: SSE (/v3/agent/stream) & WebSocket (/bots/ws) ----

  async streamAgentEvents(
    lastEventId: number,
    signal: AbortSignal,
    onEvent: (envelope: ControlEventEnvelope) => void | Promise<void>,
  ): Promise<void> {
    const url = this.buildUrl('/v3/agent/stream', { env_scope: this.envScope, last_event_id: lastEventId })
    const resp = await this.fetchImpl(url, {
      method: 'GET',
      headers: this.headers({ Accept: 'text/event-stream' }),
      signal,
    })
    if (!resp.ok || !resp.body) {
      const raw = await resp.text().catch(() => '')
      throw new OpsApiError(resp.status || 502, 'sse_connect_failed', raw || `SSE HTTP ${resp.status}`)
    }
    const reader = resp.body.getReader()
    const decoder = new TextDecoder('utf-8')
    let carry = ''
    try {
      while (!signal.aborted) {
        const { done, value } = await reader.read()
        if (done) break
        carry += decoder.decode(value, { stream: true })
        const parts = carry.split(/\r?\n\r?\n/)
        carry = parts.pop() ?? ''
        for (const block of parts) {
          if (!block.trim()) continue
          const frames = parseSseLines([`${block}\n\n`], this.envScope)
          for (const frame of frames) {
            await onEvent(extractControlEvent(frame))
          }
        }
      }
      if (carry.trim()) {
        for (const frame of parseSseLines([`${carry}\n\n`], this.envScope)) {
          await onEvent(extractControlEvent(frame))
        }
      }
    } finally {
      reader.releaseLock()
    }
  }

  /**
   * Maintains a lightweight WebSocket connection to `/bots/ws` for live green online presence
   * and durable `bot_event_outbox` replay (`last_event_id`). Resolves when closed or aborted.
   */
  connectBotWs(lastEventId: number, signal: AbortSignal, handlers: BotWsHandlers): Promise<void> {
    const wsUrl = `${this.baseUrl.replace(/^http/i, 'ws')}/bots/ws`
    return new Promise<void>((resolve, reject) => {
      if (signal.aborted) { resolve(); return }
      const WsCtor = this.webSocketImpl
      const ws = new WsCtor(wsUrl)
      let settled = false
      let pingTimer: ReturnType<typeof setInterval> | undefined

      const cleanup = () => {
        if (pingTimer) { clearInterval(pingTimer); pingTimer = undefined }
        signal.removeEventListener('abort', onAbort)
      }
      const finish = (err?: Error) => {
        if (settled) return
        settled = true
        cleanup()
        if (err) reject(err)
        else resolve()
      }
      const onAbort = () => {
        try { ws.close(1000, 'shutdown') } catch { /* ignore */ }
        finish()
      }
      signal.addEventListener('abort', onAbort, { once: true })

      ws.addEventListener('open', () => {
        ws.send(JSON.stringify({ type: 'auth', token: this.token, last_event_id: lastEventId }))
        pingTimer = setInterval(() => {
          if (ws.readyState === ws.OPEN) {
            try { ws.send(JSON.stringify({ type: 'ping' })) } catch { /* ignore */ }
          }
        }, this.wsPingIntervalMs)
      })

      ws.addEventListener('message', async (ev) => {
        try {
          const text = typeof ev.data === 'string' ? ev.data : String(ev.data)
          const msg = JSON.parse(text) as Record<string, unknown>
          const mtype = String(msg.type ?? '')
          if (mtype === 'ping') {
            if (ws.readyState === ws.OPEN) ws.send(JSON.stringify({ type: 'pong', ts: new Date().toISOString() }))
            return
          }
          if (mtype === 'auth_ok') {
            handlers.onAuthOk?.({
              botId: String(msg.bot_id ?? ''),
              displayName: String(msg.display_name ?? ''),
              publishStatus: String(msg.publish_status ?? ''),
            })
            return
          }
          if (mtype === 'auth_error') {
            const err = new OpsApiError(403, String(msg.error ?? 'auth_error'), String(msg.message ?? 'WebSocket auth failed'))
            try { ws.close(4003, 'auth_error') } catch { /* ignore */ }
            finish(err)
            return
          }
          if (mtype === 'event') {
            await handlers.onEvent({
              eventId: Number(msg.event_id ?? 0) || 0,
              event: String(msg.event ?? ''),
              sandbox: Boolean(msg.sandbox),
              data: msg.data && typeof msg.data === 'object' ? (msg.data as Record<string, unknown>) : {},
            })
          }
        } catch {
          // Ignore malformed non-JSON frames rather than crashing the connection.
        }
      })

      ws.addEventListener('error', () => {
        if (!signal.aborted) finish(new OpsApiError(502, 'ws_error', `WebSocket error on ${wsUrl}`))
      })

      ws.addEventListener('close', (ev) => {
        handlers.onClose?.(ev.code, ev.reason)
        finish()
      })
    })
  }
}
