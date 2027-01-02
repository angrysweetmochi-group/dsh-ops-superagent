/**
 * Zero-dependency Node.js 22+ HTTP & SSE client for Agent Center T (`/personal-assistant/center/v1`).
 * D Master and all Organization Workers communicate exclusively with T (ZERO direct M work-order calls).
 * Runs strictly inside the host process so controller and worker Bearer tokens never enter worker shell environments.
 */
import { createHash } from 'node:crypto'
import { createReadStream, createWriteStream, type WriteStream } from 'node:fs'
import { mkdir, open, rename, stat, unlink } from 'node:fs/promises'
import { basename, dirname, extname } from 'node:path'
import { Readable, Transform } from 'node:stream'
import { setTimeout as delay } from 'node:timers/promises'
import type { PersistedTokenUsageEvent } from '../kv.ts'
import type { StreamVerifyKeyBundle, StreamVerifyKeyEntry } from './live-stream.ts'

export type { StreamVerifyKeyBundle, StreamVerifyKeyEntry }

export const AGENT_KIT_PROTOCOL_VERSION = '2'
export const DEFAULT_T_CENTER_URL = 'https://110.42.211.132:8080/personal-assistant/center/v1'
export const DEFAULT_API_TIMEOUT_MS = 30_000
export const DEFAULT_MCP_READ_TIMEOUT_MS = 60_000
export const DEFAULT_MCP_EXECUTE_TIMEOUT_MS = 75_000
export const MAX_MCP_EXECUTE_TIMEOUT_MS = 90_000
export const DEFAULT_TRANSFER_STALL_TIMEOUT_MS = 60_000

/**
 * Computes tiered read timeout (60–90s) for `hub_execute` aligned with CM-060/CM-066 transparent forwarding budgets.
 * Respects caller-supplied `remaining_ms` / `timeout_ms` / `timeout_sec` (+5s transport margin) within [60s, 90s],
 * and never shrinks below an explicitly configured larger client timeout.
 */
export function resolveMcpExecuteTimeoutMs(
  toolName: string,
  args?: Record<string, unknown>,
  baseTimeoutMs = DEFAULT_API_TIMEOUT_MS,
): number {
  const clean = String(toolName ?? '').trim().toLowerCase()
  let target = clean.startsWith('browser.')
    ? MAX_MCP_EXECUTE_TIMEOUT_MS
    : (clean.startsWith('cua.') || clean.startsWith('software.'))
      ? DEFAULT_MCP_EXECUTE_TIMEOUT_MS
      : 65_000
  if (args && typeof args === 'object') {
    const rawRem = Number(args.remaining_ms)
    const rawMs = Number(args.timeout_ms)
    const rawSec = Number(args.timeout_sec)
    const rawWaitSec = Number(args.wait_sec)
    const hintedMs = Number.isFinite(rawRem) && rawRem > 0
      ? rawRem + 5_000
      : Number.isFinite(rawMs) && rawMs > 0
        ? rawMs + 5_000
        : Number.isFinite(rawSec) && rawSec > 0
          ? rawSec * 1000 + 5_000
          : Number.isFinite(rawWaitSec) && rawWaitSec > 0
            ? rawWaitSec * 1000 + 10_000
            : 0
    if (hintedMs > target) target = hintedMs
  }
  const clamped = Math.max(DEFAULT_MCP_READ_TIMEOUT_MS, Math.min(MAX_MCP_EXECUTE_TIMEOUT_MS, Math.trunc(target)))
  return Math.max(baseTimeoutMs, clamped)
}
export type EnvScope = 'prod' | 'demo'
export type WorkerActivityState = 'idle' | 'working' | 'standby' | 'waiting_reply' | 'completed'
export type OpsArtifactRole = 'compare_image' | 'analysis_artifact' | 'file' | 'package' | 'report' | 'log' | 'attachment' | 'raw_input'
export type ChecklistItemStatus =
  | 'open'
  | 'in_progress'
  | 'observing'
  | 'resolved'
  | 'pending'
  | 'passed'
  | 'failed'
  | 'na'
  | 'skip'
  | 'skipped'
  | string
export type PlanItemStatus = 'pending' | 'in_progress' | 'done' | 'cancelled'

export interface OpsUploadProgress {
  filename: string
  uploaded_bytes: number
  total_bytes: number
  speed_bps?: number
  phase?: 'uploading' | 'verifying' | 'done' | string
  finished?: boolean
}

export interface OpsSteerAbsorbedInfo {
  task_ref: string
  revision?: number
  into_task_ref: string
  into_revision?: number
  trigger_message_id?: string
  sender_type?: string
  sender_id?: string
  absorbed_at?: number
  absorbed_count?: number
}

export interface OpsArchiveNotifyItem {
  work_order_id?: string
  title?: string
  session_id: string
  ticket_id: string
  reason: string
  archived_at: string
}

export interface OpsControllerNotifyDmPayload {
  event_type: 'worker_session_archived'
  request_id: string
  recipient?: string
  title: string
  text: string
  items?: OpsArchiveNotifyItem[]
}

export interface OpsControllerNotifyDmResponse {
  ok?: boolean
  delivered?: boolean
  idempotent_replay?: boolean
  channel_id?: string
  post_id?: string
  recipient_username?: string
  recipient_actor_id?: string
  reason?: string
  [key: string]: unknown
}

export interface WorkerPoolSyncItem {
  pool_worker_id: string
  default_code: string
  status: 'idle' | 'busy' | 'roaming' | 'offline'
  connected?: boolean
  roam_supported?: boolean
  roam_protocol?: string
  current_work_order_id: string
  current_run_id?: string
  current_worker_actor_id?: string
  work_order_connected?: boolean
  work_order_turn_running?: boolean
  last_active_at?: string
  memory_summary?: string
}

export interface WorkerPoolSyncPayload {
  host_id: string
  full_snapshot?: boolean
  max_pool_workers?: number
  workers: WorkerPoolSyncItem[]
}

export interface WorkerPoolSpawnIdlePayload {
  protocol?: string
  reason?: string
  work_order_id?: string
  cooldown_rounds?: number
  requested_at?: string
  spawn_request_id?: string
  request_id?: string
  preferred_pool_worker_id?: string
  controller_id?: string
  result_endpoint?: string
}

export interface WorkerPoolSpawnIdleAckPayload {
  ok: boolean
  status?: 'spawning' | 'rejected'
  pool_worker_id?: string
  code?: string
  message?: string
  spawn_request_id?: string
  request_id?: string
  work_order_id?: string
  cap?: number
  active_count?: number
  idle_count?: number
  current_count?: number
  max_pool_workers?: number
}

export interface WorkerPoolAcquirePayload {
  work_order_id: string
  run_id?: string
  preferred_pool_worker_id?: string
  allow_spawn_new?: boolean
  host_id: string
}

export interface WorkerPoolReleasePayload {
  pool_worker_id: string
  work_order_id: string
  release_reason: 'archived' | 'closed' | 'revoked' | 'idle'
  memory_summary_md?: string
}

export interface RoamStatusReportPayload {
  roam_id: string
  profile_id: string
  status: 'active' | 'accepted' | 'agent_busy' | 'roam_unsupported' | 'completed' | 'cancelled' | 'failed'
  reason?: string
}

export interface AgentMcpAbsorbTaskResult {
  ok?: boolean
  absorbed?: boolean
  idempotent_replay?: boolean
  task_ref?: string
  revision?: number
  into_task_ref?: string
  into_revision?: number
  work_order_id?: string
  run_id?: string
  state?: string
  receipt_id?: string
  trigger_message_id?: string
  sender_type?: string
  sender_id?: string
  text?: string
  absorbed_at?: number
  absorbed_count_on_target?: number
  steer_notice_text?: string
  [key: string]: unknown
}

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

export function guessMimeType(filename: string): string {
  return MIME_BY_EXT[extname(filename).toLowerCase()] ?? 'application/octet-stream'
}

export function isStandardImageFile(filename: string): boolean {
  return STANDARD_IMAGE_EXTS.has(extname(filename).toLowerCase())
}

export async function computeFileSha256Streaming(filePath: string): Promise<string> {
  const hash = createHash('sha256')
  const stream = createReadStream(filePath, { highWaterMark: 4 * 1024 * 1024 })
  for await (const chunk of stream) {
    hash.update(chunk as Buffer)
  }
  return hash.digest('hex')
}

async function writeChunkWithBackpressure(ws: WriteStream, chunk: Uint8Array, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) throw signal.reason ?? new DOMException('Aborted', 'AbortError')
  if (ws.destroyed) throw new Error('download write stream closed')
  if (ws.write(chunk)) return
  await new Promise<void>((resolve, reject) => {
    const cleanup = () => {
      ws.off('drain', onDrain)
      ws.off('error', onErr)
      ws.off('close', onClose)
      signal?.removeEventListener('abort', onAbort)
    }
    const onDrain = () => { cleanup(); resolve() }
    const onErr = (err: Error) => { cleanup(); reject(err) }
    const onClose = () => { cleanup(); reject(new Error('download write stream closed before drain')) }
    const onAbort = () => { cleanup(); reject(signal?.reason ?? new DOMException('Aborted', 'AbortError')) }
    ws.once('drain', onDrain)
    ws.once('error', onErr)
    ws.once('close', onClose)
    signal?.addEventListener('abort', onAbort, { once: true })
  })
}

function abortReasonError(signal: AbortSignal, fallbackMessage: string): unknown {
  if (signal.reason !== undefined) return signal.reason
  return new DOMException(fallbackMessage, 'AbortError')
}

async function racePromiseWithSignal<T>(
  promise: Promise<T>,
  signal: AbortSignal | undefined,
  fallbackMessage: string,
  onAbort?: () => void,
): Promise<T> {
  if (!signal) return promise
  if (signal.aborted) {
    try { onAbort?.() } catch { /* ignore */ }
    promise.catch(() => {})
    throw abortReasonError(signal, fallbackMessage)
  }
  return new Promise<T>((resolve, reject) => {
    let settled = false
    const onSigAbort = () => {
      if (settled) return
      settled = true
      try { onAbort?.() } catch { /* ignore */ }
      promise.catch(() => {})
      reject(abortReasonError(signal, fallbackMessage))
    }
    signal.addEventListener('abort', onSigAbort, { once: true })
    promise.then(
      val => {
        if (settled) return
        settled = true
        signal.removeEventListener('abort', onSigAbort)
        resolve(val)
      },
      err => {
        if (settled) return
        settled = true
        signal.removeEventListener('abort', onSigAbort)
        reject(err)
      },
    )
  })
}

async function readResponseTextWithSignal(resp: Response, signal?: AbortSignal): Promise<string> {
  return racePromiseWithSignal(
    resp.text(),
    signal,
    'HTTP response text read aborted',
    () => { void resp.body?.cancel?.().catch(() => {}) },
  )
}

async function readResponseBufferWithSignal(resp: Response, signal?: AbortSignal): Promise<Buffer> {
  const ab = await racePromiseWithSignal(
    resp.arrayBuffer(),
    signal,
    'HTTP response body read aborted',
    () => { void resp.body?.cancel?.().catch(() => {}) },
  )
  return Buffer.from(ab)
}

async function closeWriteStreamAndWaitFd(ws: WriteStream, timeoutMs = 15_000): Promise<void> {
  if (ws.closed) return
  await new Promise<void>((resolve, reject) => {
    let settled = false
    const finish = (err?: Error) => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      ws.off('error', onErr)
      ws.off('close', onClose)
      if (err) reject(err)
      else resolve()
    }
    const timer = setTimeout(() => {
      try { ws.destroy() } catch { /* ignore */ }
      finish(new Error(`download write stream close timed out after ${timeoutMs}ms`))
    }, timeoutMs)
    timer.unref?.()
    const onErr = (err: Error) => finish(err)
    const onClose = () => finish()
    ws.once('error', onErr)
    ws.once('close', onClose)
    if (!ws.writableEnded && !ws.destroyed) ws.end()
    else if (ws.closed) onClose()
  })
}

async function destroyWriteStreamAndWaitFd(ws: WriteStream, timeoutMs = 5_000): Promise<void> {
  if (ws.closed) return
  await new Promise<void>(resolve => {
    let settled = false
    const done = () => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      ws.off('close', done)
      resolve()
    }
    const timer = setTimeout(done, timeoutMs)
    timer.unref?.()
    ws.once('close', done)
    ws.destroy()
  })
}

async function atomicRenameFile(src: string, dest: string): Promise<void> {
  try {
    await rename(src, dest)
  } catch (err) {
    const code = (err as NodeJS.ErrnoException)?.code
    if (code === 'EEXIST' || code === 'EPERM' || code === 'EBUSY') {
      await unlink(dest).catch(() => {})
      await rename(src, dest)
      return
    }
    throw err
  }
}

export interface UploadTicketRequestBody {
  filename: string
  total_bytes: number
  expected_sha256?: string
  mime_type?: string
  note?: string
  category?: string
  artifact_role?: string
  compare_label?: string
  source_batch_id?: string
  post_to_chat?: boolean
  proposal_id?: string
  ttl_seconds?: number
  operation_id?: string
}

export interface DownloadTicketRequestBody {
  batch_id: string
  rel_path?: string
  ttl_seconds?: number
}

export interface TransferUploadHeadInfo {
  uploadOffset: number
  uploadLength: number
  transferStatus: string
  transferId: string
  uploadId: string
}

export interface TransferProgressSample {
  transferredBytes: number
  totalBytes: number
  speedBps: number
}

export interface StreamUploadTicketOptions {
  totalBytes: number
  expectedSha256?: string
  woId?: string
  transferId?: string
  maxRetries?: number
  /** Idle/header stall timeout in ms per attempt (default 60s; resets on every uploaded chunk). */
  stallTimeoutMs?: number
  onProgress?: (sample: TransferProgressSample) => void
  signal?: AbortSignal
}

export interface StreamDownloadTicketOptions {
  expectedSizeBytes?: number
  expectedSha256?: string
  maxRetries?: number
  /** Idle/header stall timeout in ms per attempt (default 60s; resets on every downloaded chunk). */
  stallTimeoutMs?: number
  onProgress?: (sample: TransferProgressSample) => void
  signal?: AbortSignal
}

export interface StreamDownloadTicketResult {
  savedPath: string
  bytes: number
  sha256: string
  sha256Verified: boolean
  contentType: string
  contentDisposition: string
  fileSource?: string
  readSource?: string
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
  level?: string
  reporter_actor_id?: string
  reporter_name?: string
  reporter_mode?: string
  owner_actor_id?: string
  owner_name?: string
  owner_mode?: string
  checker_name?: string
  status?: ChecklistItemStatus
  progress_percent?: number
  append_progress?: string
  plan_date?: string
  result_note?: string
  source_type?: string
  source_ref?: string
  sort_order?: number
  pasted_images?: OpsPastedImage[]
  attachments?: OpsItemAttachmentRef[]
}

export interface ChecklistItemUpdatePayload {
  title?: string
  level?: string
  reporter_actor_id?: string
  reporter_name?: string
  reporter_mode?: string
  owner_actor_id?: string
  owner_name?: string
  owner_mode?: string
  checker_name?: string
  status?: ChecklistItemStatus
  progress_percent?: number
  append_progress?: string
  plan_date?: string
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

export interface ControlEventSoftwareJob {
  job_id?: string
  action?: string
  status?: string
  previous_version?: string
  target_version?: string
  verified_version?: string
  target_channel?: string
  error_code?: string
  error?: string
  backup_dir?: string
  stderr_tail?: string
  target_machine_label?: string
  target_machine_uuid?: string
  target_dir?: string
  confirmation_id?: string
  allow_same_version?: boolean
  allow_beta?: boolean
  same_version_update?: boolean
  duration_ms?: number
  exit_code?: number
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
  /** Platform-wide `wakeup_guidance` forwarded by M -> T (CM-042). */
  wakeupGuidance?: string
  /** Async PyCCD software job completion payload for `trigger_reason === 'software_job_finished'` (CM-042). */
  softwareJob?: ControlEventSoftwareJob
  machineAuth?: ControlEventMachineAuth
  previousHoldId?: string | null
  holdId?: string | null
  holdRevision?: number
  machineKey?: string | null
  activationState?: string
  aliasConflict?: boolean
  streamKeyKid?: string
  /** Effective cursor `after_id` echoed by T on `connected` frames. */
  afterId?: number
  /** Original client-requested `after_id` echoed by T when server-side cursor clamping occurs. */
  requestedAfterId?: number
  /** Current `MAX(id)` in T's `org_event_inbox` for this `env_scope` (when reported on `connected`). */
  maxEventId?: number
  /** True when T clamped an out-of-bounds `after_id > max_event_id` back to a safe cursor on this stream. */
  cursorReset?: boolean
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

export type AgentMcpCatalogSource = 'boundary_order' | 'order' | 'machine' | 'market' | 'forms' | 'trial' | 'roam'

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
  software_instance_id?: string
  permissions?: string[]
  supports_wss_forward?: boolean
  transport?: string
  target?: string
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
    case 'invalid_request':
    case 'mention_to_t_only':
    case 'relay_mention_agent_forbidden':
    case 'too_many_agent_mentions':
      return 400
    case 'auth':
    case 'auth_expired':
    case 'unauthorized':
    case 'unauthenticated':
      return 401
    case 'archive_recall_pending':
      return 202
    case 'denied':
    case 'wrong_peer':
    case 'wrong_subject':
    case 'human_confirmation_required':
    case 'release_only':
    case 'grant_inactive':
    case 'grant_mismatch':
    case 'tool_not_allowed':
    case 'permission_denied':
    case 'machine_access_not_held':
    case 'material_confirmation_required':
    case 'large_file_approval_required':
    case 'proposal_rejected':
    case 'engineer_rejected_large_file':
    case 'forbidden':
    case 'agent_membership_revoked':
    case 'agent_must_reinvite':
    case 'roam_session_required':
    case 'roam_tool_not_allowed':
    case 'roam_actor_forbidden':
    case 'roam_owner_mismatch':
    case 'roam_scope_mismatch':
    case 'invalid_roam_token':
      return 403
    case 'not_found':
    case 'proposal_not_found':
    case 'application_not_found':
    case 'grant_not_found':
    case 'job_not_found':
    case 'unknown_operation':
      return 404
    case 'stale_binding':
    case 'worker_stopped':
    case 'decision_closed':
    case 'approval_in_progress':
    case 'machine_offline':
    case 'app_offline':
    case 'instance_ambiguous':
    case 'no_matching_tools':
    case 'selection_changed':
    case 'paused':
    case 'pause_not_found':
    case 'reconcile_required':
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
    case 'target_not_claimed':
    case 'cross_work_order_forbidden':
    case 'absorb_not_eligible':
    case 'name_already_taken':
    case 'roam_order_limit_reached':
    case 'roam_session_closed':
      return 409
    case 'task_expired':
      return 410
    case 'busy':
      return 429
    case 'unavailable':
    case 'unknown':
    case 'revoking':
    case 'storage_unavailable':
      return 503
    default:
      return 400
  }
}

export interface TOrgEvent {
  id: number
  type: string
  env_scope: string
  event_id: string
  work_order_id?: string
  run_id?: string
  agent_id?: string
  actor_id?: string
  instance_id?: string
  task_ref?: string
  revision?: number
  trigger_reason?: string
  status?: string
  acked_at?: number | null
  created_at?: number
  payload?: Record<string, unknown>
}

export interface OpsApiClientOptions {
  /** Agent Center T base URL (e.g. `https://110.42.211.132:8080/personal-assistant/center/v1`). Direct M URLs are strictly rejected. */
  baseUrl: string
  token: string
  envScope: EnvScope
  analysisHost: string
  /** Optional `X-Agent-Session` claim header for T MCP/events requests. */
  sessionId?: string
  timeoutMs?: number
  /** Optional custom fetch implementation (for unit tests or TLS custom agents). */
  fetchImpl?: typeof fetch
  /** Optional hook invoked on every outgoing request URL (e.g. for direct-M=0 telemetry assertions). */
  onRequest?: (method: string, url: string) => void
}

const DIRECT_M_PATH_PATTERN = /(?:^|\/)(?:machine-hub(?:\/|$)|v3(?:\/|$)|bots\/ws(?:\/|$))/i
const ALLOWED_T_ROUTE_PATTERN = /^\/(?:org(?:\/|$)|roam(?:\/|$)|events(?:\/stream)?(?:$|\?)|mcp(?:$|\?)|health(?:$|\?))/

/**
 * Normalizes a T Agent Center base URL to `<origin>/personal-assistant/center/v1` and fails closed on direct M URLs.
 */
export function normalizeTBaseUrl(rawUrl: string): string {
  const trimmed = rawUrl.trim().replace(/\/+$/, '')
  if (!trimmed) {
    throw new OpsApiError(400, 't_url_unset', 'Agent 中心 T 地址（baseUrl）未配置。')
  }
  let parsed: URL
  try {
    parsed = new URL(trimmed)
  } catch {
    throw new OpsApiError(400, 'invalid_t_url', `无效的 Agent 中心 T 地址：${trimmed}`)
  }
  if (DIRECT_M_PATH_PATTERN.test(parsed.pathname)) {
    throw new OpsApiError(
      400,
      'direct_m_forbidden',
      `禁止直连 M 工单接口（${trimmed}）；D 主控与全部 Worker 必须仅连接 Agent 中心 T（/personal-assistant/center/v1）。`,
    )
  }
  let cleanPath = parsed.pathname.replace(/\/+$/, '')
  if (cleanPath === '' || cleanPath === '/') {
    cleanPath = '/personal-assistant/center/v1'
  } else if (cleanPath === '/personal-assistant/center') {
    cleanPath = '/personal-assistant/center/v1'
  } else if (cleanPath.endsWith('/personal-assistant/center/v1/org')) {
    cleanPath = cleanPath.slice(0, -4)
  } else if (cleanPath.endsWith('/personal-assistant/center/v1/mcp') || cleanPath.endsWith('/personal-assistant/center/v1/events')) {
    cleanPath = cleanPath.slice(0, cleanPath.lastIndexOf('/'))
  }
  return `${parsed.origin}${cleanPath}`
}

/** Hard fail-closed assertion guaranteeing zero direct M work-order paths ever leave OpsApiClient. */
export function assertAllowedTRoutePath(path: string): string {
  const normalized = path.startsWith('/') ? path : `/${path}`
  if (DIRECT_M_PATH_PATTERN.test(normalized) || !ALLOWED_T_ROUTE_PATTERN.test(normalized)) {
    throw new OpsApiError(
      400,
      'direct_m_forbidden',
      `禁止向非 T 路径发起工单请求：${normalized}（仅允许 /org/*、/roam/*、/events、/events/stream、/mcp、/health）。`,
    )
  }
  return normalized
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
  const dataInner = payload.data && typeof payload.data === 'object' ? (payload.data as Record<string, unknown>) : {}
  const payloadInner = payload.payload && typeof payload.payload === 'object' ? (payload.payload as Record<string, unknown>) : {}
  const inner: Record<string, unknown> = { ...payloadInner, ...dataInner }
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
  const rawWakeupGuidance = inner.wakeup_guidance ?? payload.wakeup_guidance
  const wakeupGuidance = typeof rawWakeupGuidance === 'string' && rawWakeupGuidance.trim()
    ? rawWakeupGuidance.replace(/\r\n?/g, '\n').trim().slice(0, 1000)
    : undefined
  const rawSoftwareJob = (inner.software_job && typeof inner.software_job === 'object' && !Array.isArray(inner.software_job)
    ? inner.software_job
    : payload.software_job && typeof payload.software_job === 'object' && !Array.isArray(payload.software_job)
      ? payload.software_job
      : undefined) as Record<string, unknown> | undefined
  const softwareJob: ControlEventSoftwareJob | undefined = rawSoftwareJob
    ? Object.fromEntries(
      Object.entries(rawSoftwareJob).filter(([k, v]) => k !== 'lease_token' && v !== undefined && v !== null),
    ) as ControlEventSoftwareJob
    : undefined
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
      hold_revision: optionalInt(rawMachineAuth.grant_revision ?? rawMachineAuth.hold_revision),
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
  const holdRevision = optionalInt(
    inner.grant_revision ?? inner.hold_revision
    ?? payload.grant_revision ?? payload.hold_revision
    ?? rawMachineAuth?.grant_revision ?? rawMachineAuth?.hold_revision,
  )
  const rawMachineKey = inner.machine_key !== undefined ? inner.machine_key : payload.machine_key
  const machineKey = rawMachineKey === null ? null : (String(rawMachineKey ?? '').trim() || undefined)
  const activationState = String(inner.activation_state ?? payload.activation_state ?? rawMachineAuth?.activation_state ?? '').trim().toLowerCase() || undefined
  const streamKeyKid = String(inner.stream_key_kid ?? payload.stream_key_kid ?? '').trim() || undefined
  const afterId = optionalInt(inner.after_id ?? payload.after_id)
  const requestedAfterId = optionalInt(inner.requested_after_id ?? payload.requested_after_id)
  const maxEventId = optionalInt(inner.max_event_id ?? payload.max_event_id)
  const cursorReset = (inner.cursor_reset === true || payload.cursor_reset === true) ? true : undefined

  return {
    seqId,
    event,
    ...(eventId ? { eventId } : {}),
    hubInstanceId: String(payload.hub_instance_id ?? inner.hub_instance_id ?? '').trim(),
    envScope: String(payload.env_scope ?? inner.env_scope ?? '').trim().toLowerCase(),
    runId: String(inner.run_id ?? payload.run_id ?? '').trim(),
    ...(prevRunId ? { prevRunId } : {}),
    workOrderId: String(inner.work_order_id ?? payload.work_order_id ?? '').trim(),
    commandId: String(inner.command_id ?? inner.pause_id ?? payload.command_id ?? eventId ?? '').trim(),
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
    ...(wakeupGuidance ? { wakeupGuidance } : {}),
    ...(softwareJob ? { softwareJob } : {}),
    ...(machineAuth ? { machineAuth } : {}),
    ...(previousHoldId !== undefined ? { previousHoldId } : {}),
    ...(holdId !== undefined ? { holdId } : {}),
    ...(holdRevision !== undefined ? { holdRevision } : {}),
    ...(machineKey !== undefined ? { machineKey } : {}),
    ...(activationState ? { activationState } : {}),
    ...(prevHoldConflict ? { aliasConflict: true } : {}),
    ...(streamKeyKid ? { streamKeyKid } : {}),
    ...(afterId !== undefined ? { afterId } : {}),
    ...(requestedAfterId !== undefined ? { requestedAfterId } : {}),
    ...(maxEventId !== undefined ? { maxEventId } : {}),
    ...(cursorReset ? { cursorReset: true } : {}),
    data: mergedData,
  }
}

/** Native Node 22 REST, JSON-RPC MCP, and SSE client routed exclusively through Agent Center T (`/personal-assistant/center/v1`). */
export class OpsApiClient {
  readonly baseUrl: string
  readonly token: string
  readonly envScope: EnvScope
  readonly analysisHost: string
  readonly sessionId?: string
  private readonly timeoutMs: number
  private readonly fetchImpl: typeof fetch
  private readonly onRequest?: (method: string, url: string) => void
  private rpcSeq = 0

  constructor(options: OpsApiClientOptions) {
    this.baseUrl = normalizeTBaseUrl(options.baseUrl)
    this.token = options.token.trim()
    this.envScope = options.envScope
    this.analysisHost = options.analysisHost.trim() || 'DSH-OPS'
    this.sessionId = options.sessionId?.trim() || undefined
    this.timeoutMs = options.timeoutMs ?? 30_000
    this.fetchImpl = options.fetchImpl ?? globalThis.fetch.bind(globalThis)
    this.onRequest = options.onRequest
  }

  /** Returns a derived client sharing T baseUrl/envScope/transport bound to an independent org Worker Bearer token. */
  withToken(token: string, sessionId?: string): OpsApiClient {
    return new OpsApiClient({
      baseUrl: this.baseUrl,
      token,
      envScope: this.envScope,
      analysisHost: this.analysisHost,
      sessionId: sessionId ?? this.sessionId,
      timeoutMs: this.timeoutMs,
      fetchImpl: this.fetchImpl,
      onRequest: this.onRequest,
    })
  }

  private headers(extra?: Record<string, string>): Record<string, string> {
    const out: Record<string, string> = {
      Accept: 'application/json',
      'X-Ops-Agent-Kit': '2',
      'User-Agent': `dsh-ops-superagent/0.3.0 (${this.analysisHost})`,
      ...extra,
    }
    if (this.token) out.Authorization = `Bearer ${this.token}`
    if (this.sessionId && !out['X-Agent-Session']) out['X-Agent-Session'] = this.sessionId
    return out
  }

  /** Headers for T ticket-authenticated data-plane transfers (strictly ZERO Bearer token / session header). */
  private transferDataHeaders(extra?: Record<string, string>): Record<string, string> {
    return {
      Accept: 'application/json, */*',
      'User-Agent': `dsh-ops-superagent/0.3.0 (${this.analysisHost})`,
      ...extra,
    }
  }

  /** Validates that a ticket data-plane URL stays strictly on the same T origin and never touches direct M paths. */
  private assertAllowedTransferDataUrl(rawUrl: string, kind: 'up' | 'dl'): string {
    const trimmed = String(rawUrl ?? '').trim()
    if (!trimmed) {
      throw new OpsApiError(502, 'missing_transfer_url', `服务端未返回有效的 ${kind === 'up' ? 'upload_url' : 'download_url'}`)
    }
    const base = new URL(this.baseUrl)
    let resolved: URL
    try {
      resolved = new URL(trimmed, base)
    } catch {
      throw new OpsApiError(502, 'invalid_transfer_url', `服务端返回的传输地址无效：${trimmed}`)
    }
    if (resolved.protocol !== 'http:' && resolved.protocol !== 'https:') {
      throw new OpsApiError(400, 'invalid_transfer_url', `不允许的传输协议：${resolved.protocol}`)
    }
    if (resolved.origin !== base.origin || DIRECT_M_PATH_PATTERN.test(resolved.pathname)) {
      throw new OpsApiError(
        400,
        'direct_m_forbidden',
        `禁止向非 T 同源或直连 M 的数据面地址传输：${resolved.toString()}`,
      )
    }
    const expectedSeg = kind === 'up' ? '/transfers/up/' : '/transfers/dl/'
    if (!resolved.pathname.includes(expectedSeg)) {
      throw new OpsApiError(
        400,
        'invalid_transfer_url',
        `传输数据面路径必须包含 ${expectedSeg}：${resolved.pathname}`,
      )
    }
    return resolved.toString()
  }

  private buildUrl(path: string, query?: Record<string, string | number | boolean | undefined | null>): string {
    const safePath = assertAllowedTRoutePath(path)
    const url = new URL(`${this.baseUrl}${safePath}`)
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

  private parseErrorPayload(status: number, raw: string, parsed: Record<string, unknown>): OpsApiError {
    const detail = parsed.detail
    if (detail && typeof detail === 'object') {
      const d = detail as Record<string, unknown>
      return new OpsApiError(status, String(d.code ?? d.error ?? 'http_error'), String(d.message ?? raw), d)
    }
    const code = String(parsed.code ?? parsed.error ?? 'http_error')
    const msg = String(detail ?? parsed.message ?? raw ?? `HTTP ${status}`)
    return new OpsApiError(status, code, msg, parsed)
  }

  async request<T extends Record<string, unknown> = Record<string, unknown>>(
    method: string,
    path: string,
    options: {
      body?: unknown
      query?: Record<string, string | number | boolean | undefined | null>
      headers?: Record<string, string>
      signal?: AbortSignal
      timeoutMs?: number
    } = {},
  ): Promise<T> {
    const verb = method.toUpperCase()
    const url = this.buildUrl(path, options.query)
    this.onRequest?.(verb, url)
    const timeout = AbortSignal.timeout(options.timeoutMs ?? this.timeoutMs)
    const signal = options.signal ? AbortSignal.any([options.signal, timeout]) : timeout
    const hasBody = options.body !== undefined
    const resp = await this.fetchImpl(url, {
      method: verb,
      headers: this.headers({
        ...(hasBody ? { 'Content-Type': 'application/json; charset=utf-8' } : {}),
        ...options.headers,
      }),
      body: hasBody ? JSON.stringify(options.body) : undefined,
      signal,
    })
    const raw = await readResponseTextWithSignal(resp, signal)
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
      throw this.parseErrorPayload(resp.status, raw, parsed)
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
    this.onRequest?.('GET', url)
    const timeout = AbortSignal.timeout(60_000)
    const signal = options.signal ? AbortSignal.any([options.signal, timeout]) : timeout
    const resp = await this.fetchImpl(url, {
      method: 'GET',
      headers: this.headers({ Accept: '*/*' }),
      signal,
    })
    // HTTP 202 (`archive_recall_pending`) is a wait signal, NEVER attachment file bytes!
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
      const code = String(parsed.code ?? parsed.error ?? parsed.status ?? 'archive_recall_pending').trim() || 'archive_recall_pending'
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
      const raw = await resp.text().catch(() => '')
      let parsed: Record<string, unknown> = {}
      if (raw.trim()) {
        try {
          const json = JSON.parse(raw)
          if (json && typeof json === 'object') parsed = json as Record<string, unknown>
        } catch { /* ignore */ }
      }
      if (parsed.code || parsed.error || parsed.detail) {
        throw this.parseErrorPayload(resp.status, raw, parsed)
      }
      throw new OpsApiError(resp.status, 'download_failed', raw || `HTTP ${resp.status}`)
    }
    if (resp.status !== 200 && resp.status !== 206) {
      const raw = await resp.text().catch(() => '')
      throw new OpsApiError(resp.status, 'download_not_ready', raw || `Unexpected download HTTP ${resp.status}`)
    }
    const buf = await readResponseBufferWithSignal(resp, signal)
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

  // ---- Group A & B: Identity, Actors, Control State, Workers, Run State, Pool, Queue ----

  health(signal?: AbortSignal) {
    return this.request<Record<string, unknown>>('GET', '/health', { signal })
  }

  whoami(signal?: AbortSignal) {
    return this.request<{
      ok?: boolean
      authenticated?: boolean
      env_scope?: string
      kind?: string
      agent_id?: string
      instance_id?: string
      controller_id?: string
      work_order_id?: string
      worker_role?: string
      enabled?: boolean
      status?: string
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
      host_machine_uuid?: string
      stream_key_kid?: string
    }>('GET', '/org/whoami', { signal })
  }

  /** Fetches host-isolated HS256 stream verify keys from Agent Center T (`GET /org/stream/verify-keys`). */
  getStreamVerifyKeys(hostMachineUuid?: string, signal?: AbortSignal) {
    const cleanUuid = (hostMachineUuid ?? '').trim()
    return this.request<StreamVerifyKeyBundle & Record<string, unknown>>('GET', '/org/stream/verify-keys', {
      query: cleanUuid ? { host_machine_uuid: cleanUuid } : undefined,
      signal,
    })
  }

  listActors(signal?: AbortSignal) {
    return this.request<{
      ok?: boolean
      env_scope?: string
      actors?: Array<{ actor_id?: string; agent_id?: string; instance_id?: string; work_order_id?: string; enabled?: boolean | number; publish_status?: string; bot_role?: string; status?: string }>
    }>('GET', '/org/actors', { signal })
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
    }>('GET', '/org/control-state', {
      query: {
        env_scope: this.envScope,
        tasks_after_id: tasksAfterId,
        tasks_limit: tasksLimit,
      },
      signal: opts.signal,
    })
    return this.assertEnvScope(res) as typeof res
  }

  async listWorkers(signal?: AbortSignal) {
    const res = await this.request<{
      ok?: boolean
      env_scope?: string
      controller_id?: string
      workers?: Array<Record<string, unknown>>
    }>('GET', '/org/workers', { signal })
    return this.assertEnvScope(res) as typeof res
  }

  async getRunState(runOrInstanceId: string, signal?: AbortSignal) {
    const res = await this.request<Record<string, unknown>>('GET', `/org/runs/${encodeURIComponent(runOrInstanceId)}`, {
      signal,
    })
    return this.assertEnvScope(res)
  }

  // ---- Work Order Queries & Collaboration (Groups B, D, E) ----

  listPool(query: { q?: string; stage?: string; limit?: number; offset?: number } = {}, signal?: AbortSignal) {
    return this.request<{
      ok?: boolean
      env_scope?: string
      scope?: string
      total?: number
      returned?: number
      has_more?: boolean
      next_offset?: number | null
      work_orders?: Array<Record<string, unknown>>
      items?: Array<Record<string, unknown>>
    }>('GET', '/org/work-orders/pool', {
      query: {
        q: query.q ?? '',
        stage: query.stage ?? 'all',
        ...(query.limit !== undefined ? { limit: query.limit } : {}),
        ...(query.offset !== undefined ? { offset: query.offset } : {}),
      },
      signal,
    })
  }

  listMyQueue(
    queryOrQ: string | { q?: string; limit?: number; offset?: number } = '',
    signal?: AbortSignal,
  ) {
    const opts = typeof queryOrQ === 'string' ? { q: queryOrQ } : queryOrQ
    return this.request<{
      ok?: boolean
      env_scope?: string
      scope?: string
      total?: number
      returned?: number
      has_more?: boolean
      next_offset?: number | null
      work_orders?: Array<Record<string, unknown>>
      items?: Array<Record<string, unknown>>
    }>('GET', '/org/work-orders/my-queue', {
      query: {
        ...(opts.q ? { q: opts.q } : {}),
        ...(opts.limit !== undefined ? { limit: opts.limit } : {}),
        ...(opts.offset !== undefined ? { offset: opts.offset } : {}),
      },
      signal,
    })
  }

  getWorkOrder(
    woId: string,
    afterSeqOrOpts: number | {
      after_seq?: number
      before_seq?: number
      message_limit?: number
      event_limit?: number
      include_messages?: boolean
      include_files?: boolean
      include_events?: boolean
      include_checklist?: boolean
      include_plan?: boolean
      include_members?: boolean
      include_merged?: boolean
      include_runs?: boolean
      include?: string | string[]
      lite?: boolean
      since_revision?: number
    } = 0,
    signal?: AbortSignal,
  ) {
    const opts = typeof afterSeqOrOpts === 'number'
      ? { after_seq: afterSeqOrOpts }
      : afterSeqOrOpts
    const includeStr = Array.isArray(opts.include)
      ? opts.include.map(s => s.trim()).filter(Boolean).join(',')
      : (opts.include ?? '')
    return this.request<Record<string, unknown>>('GET', `/org/work-orders/${encodeURIComponent(woId)}`, {
      query: {
        after_seq: opts.after_seq ?? 0,
        ...(opts.before_seq !== undefined ? { before_seq: opts.before_seq } : {}),
        ...(opts.message_limit !== undefined ? { message_limit: opts.message_limit } : {}),
        ...(opts.event_limit !== undefined ? { event_limit: opts.event_limit } : {}),
        ...(opts.include_messages !== undefined ? { include_messages: opts.include_messages ? 'true' : 'false' } : {}),
        ...(opts.include_files !== undefined ? { include_files: opts.include_files ? 'true' : 'false' } : {}),
        ...(opts.include_events !== undefined ? { include_events: opts.include_events ? 'true' : 'false' } : {}),
        ...(opts.include_checklist !== undefined ? { include_checklist: opts.include_checklist ? 'true' : 'false' } : {}),
        ...(opts.include_plan !== undefined ? { include_plan: opts.include_plan ? 'true' : 'false' } : {}),
        ...(opts.include_members !== undefined ? { include_members: opts.include_members ? 'true' : 'false' } : {}),
        ...(opts.include_merged !== undefined ? { include_merged: opts.include_merged ? 'true' : 'false' } : {}),
        ...(opts.include_runs !== undefined ? { include_runs: opts.include_runs ? 'true' : 'false' } : {}),
        ...(includeStr ? { include: includeStr } : {}),
        ...(opts.lite !== undefined ? { lite: opts.lite ? 'true' : 'false' } : {}),
        ...(opts.since_revision !== undefined ? { since_revision: opts.since_revision } : {}),
      },
      signal,
    })
  }

  listMessages(
    woId: string,
    opts: {
      after_seq?: number
      before_seq?: number
      limit?: number
      order?: 'asc' | 'desc'
      query?: string
    } = {},
    signal?: AbortSignal,
  ) {
    return this.request<Record<string, unknown>>('GET', `/org/work-orders/${encodeURIComponent(woId)}/messages`, {
      query: {
        ...(opts.after_seq !== undefined ? { after_seq: opts.after_seq } : {}),
        ...(opts.before_seq !== undefined ? { before_seq: opts.before_seq } : {}),
        ...(opts.limit !== undefined ? { limit: opts.limit } : {}),
        ...(opts.order ? { order: opts.order } : {}),
        ...(opts.query ? { query: opts.query } : {}),
      },
      signal,
    })
  }

  listFiles(
    woId: string,
    opts: {
      limit?: number
      offset?: number
      kind?: string
      query?: string
    } = {},
    signal?: AbortSignal,
  ) {
    return this.request<Record<string, unknown>>('GET', `/org/work-orders/${encodeURIComponent(woId)}/files`, {
      query: {
        ...(opts.limit !== undefined ? { limit: opts.limit } : {}),
        ...(opts.offset !== undefined ? { offset: opts.offset } : {}),
        ...(opts.kind ? { kind: opts.kind } : {}),
        ...(opts.query ? { query: opts.query } : {}),
      },
      signal,
    })
  }

  postMessage(woId: string, text: string, requestId?: string, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>('POST', `/org/work-orders/${encodeURIComponent(woId)}/messages`, {
      body: {
        text,
        format: 'markdown',
        ...(requestId ? { request_id: requestId, operation_id: requestId } : {}),
      },
      signal,
    })
  }

  replyProgress(
    woId: string,
    payload: {
      message: string
      stage?: 'working' | 'waiting_tool' | 'waiting_approval' | 'retrying' | 'blocked'
      step?: number
      total?: number
      next_step?: string
      request_id?: string
    },
    signal?: AbortSignal,
  ) {
    return this.request<Record<string, unknown>>(
      'POST',
      `/org/work-orders/${encodeURIComponent(woId)}/progress-reply`,
      { body: payload, signal },
    )
  }

  reportHeartbeat(
    runIdOrPayload: string | {
      action_text?: string
      tool_name?: string
      target_name?: string
      activity_state?: WorkerActivityState
      waiting_for?: string
      host_machine_uuid?: string
      upload_progress?: OpsUploadProgress
      steer_absorbed?: OpsSteerAbsorbedInfo
      token_usage?: PersistedTokenUsageEvent
      token_usage_events?: PersistedTokenUsageEvent[]
    } = {},
    payloadOrSignal?: {
      action_text?: string
      tool_name?: string
      target_name?: string
      activity_state?: WorkerActivityState
      waiting_for?: string
      host_machine_uuid?: string
      upload_progress?: OpsUploadProgress
      steer_absorbed?: OpsSteerAbsorbedInfo
      token_usage?: PersistedTokenUsageEvent
      token_usage_events?: PersistedTokenUsageEvent[]
    } | AbortSignal,
    maybeSignal?: AbortSignal,
  ) {
    const payload = typeof runIdOrPayload === 'string'
      ? (payloadOrSignal && typeof payloadOrSignal === 'object' && !('aborted' in payloadOrSignal) ? payloadOrSignal : {})
      : runIdOrPayload
    const signal = typeof runIdOrPayload === 'string'
      ? maybeSignal
      : (payloadOrSignal && typeof payloadOrSignal === 'object' && 'aborted' in payloadOrSignal ? payloadOrSignal : undefined)
    const cleanHostUuid = (payload.host_machine_uuid ?? '').trim()
    return this.request<Record<string, unknown>>('POST', '/org/heartbeat', {
      body: {
        action_text: (payload.action_text ?? '').slice(0, 400),
        tool_name: (payload.tool_name ?? 'DSH-Worker').slice(0, 80),
        target_name: (payload.target_name ?? '').slice(0, 200),
        activity_state: payload.activity_state ?? 'idle',
        ...(payload.waiting_for !== undefined ? { waiting_for: payload.waiting_for.slice(0, 80) } : {}),
        ...(cleanHostUuid ? { host_machine_uuid: cleanHostUuid.slice(0, 128) } : {}),
        ...(payload.upload_progress ? { upload_progress: payload.upload_progress } : {}),
        ...(payload.steer_absorbed ? { steer_absorbed: payload.steer_absorbed } : {}),
        ...(payload.token_usage ? { token_usage: payload.token_usage } : {}),
        ...(payload.token_usage_events && payload.token_usage_events.length > 0
          ? { token_usage_events: payload.token_usage_events.slice(0, 100) }
          : {}),
      },
      signal,
    })
  }

  /**
   * Sends a controller-originated Mattermost DM notification via Agent Center T (`POST /org/notify/dm`),
   * which signs and forwards to M's `POST /internal/agent/v1/org.notify_dm` using the platform's
   * 「机台消息中心」 Mattermost notifier bot (zero Mattermost credentials held on D).
   */
  notifyAdminDm(payload: OpsControllerNotifyDmPayload, signal?: AbortSignal) {
    return this.request<OpsControllerNotifyDmResponse>('POST', '/org/notify/dm', {
      body: payload,
      signal,
    })
  }

  /**
   * Reports one or more normalized LLM token usage events to Agent Center T (`POST /org/token-usage`),
   * which signs and forwards them to M's `POST /internal/agent/v1/work.token_usage`.
   */
  reportTokenUsage(
    events: readonly PersistedTokenUsageEvent[],
    opts: { workOrderId?: string; signal?: AbortSignal } = {},
  ) {
    const cleanWo = (opts.workOrderId ?? '').trim()
    return this.request<Record<string, unknown>>('POST', '/org/token-usage', {
      body: {
        ...(cleanWo ? { work_order_id: cleanWo } : {}),
        events: events.slice(0, 100),
      },
      signal: opts.signal,
    })
  }

  reportProgress(
    woId: string,
    payload: {
      tool_name?: string
      target_name?: string
      step?: number
      total?: number
      action_text?: string
      completed?: boolean
      operation_id?: string
      division_version?: number
    },
    signal?: AbortSignal,
  ) {
    return this.request<Record<string, unknown>>('POST', `/org/work-orders/${encodeURIComponent(woId)}/progress`, {
      body: {
        tool_name: payload.tool_name ?? 'DSH-Worker',
        target_name: payload.target_name ?? '',
        ...(payload.step !== undefined ? { step: payload.step } : {}),
        ...(payload.total !== undefined ? { total: payload.total } : {}),
        action_text: payload.action_text ?? '',
        completed: payload.completed ?? false,
        ...(payload.operation_id ? { operation_id: payload.operation_id } : {}),
      },
      signal,
    })
  }

  // ---- Group F: Unified Transfer Tickets (CM-013), Streaming Data Plane & Legacy Upload/Download Compat ----

  /** Issues a scoped short-lived T upload ticket (`POST /org/work-orders/{wo}/transfers/upload-ticket`). */
  createUploadTicket(woId: string, body: UploadTicketRequestBody, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>(
      'POST',
      `/org/work-orders/${encodeURIComponent(woId)}/transfers/upload-ticket`,
      { body: body as unknown as Record<string, unknown>, signal },
    )
  }

  /** Issues a scoped short-lived T download ticket (`POST /org/work-orders/{wo}/transfers/download-ticket`). */
  async createDownloadTicket(woId: string, body: DownloadTicketRequestBody, signal?: AbortSignal) {
    const url = this.buildUrl(`/org/work-orders/${encodeURIComponent(woId)}/transfers/download-ticket`)
    this.onRequest?.('POST', url)
    const timeout = AbortSignal.timeout(this.timeoutMs)
    const mergedSignal = signal ? AbortSignal.any([signal, timeout]) : timeout
    const resp = await this.fetchImpl(url, {
      method: 'POST',
      headers: this.headers({ 'Content-Type': 'application/json; charset=utf-8' }),
      body: JSON.stringify(body),
      signal: mergedSignal,
    })
    const raw = await readResponseTextWithSignal(resp, mergedSignal)
    let parsed: Record<string, unknown> = {}
    if (raw.trim()) {
      try {
        const json = JSON.parse(raw)
        parsed = json && typeof json === 'object' ? (json as Record<string, unknown>) : { value: json }
      } catch {
        parsed = { raw, _non_json: true }
      }
    }
    if (resp.status === 202) {
      return {
        ...parsed,
        ok: false,
        ready: false,
        status: String(parsed.status ?? 'archive_recall_pending'),
        code: String(parsed.code ?? parsed.error ?? 'archive_recall_pending'),
        http_status: 202,
      }
    }
    if (!resp.ok) {
      throw this.parseErrorPayload(resp.status, raw, parsed)
    }
    return parsed
  }

  /** Queries unified T transfer status by `transfer_id` or `upload_id` (`GET /org/work-orders/{wo}/transfers/{id}`). */
  getTransferStatus(
    woId: string,
    transferOrUploadId: string,
    opts: { refresh?: boolean; signal?: AbortSignal } = {},
  ) {
    return this.request<Record<string, unknown>>(
      'GET',
      `/org/work-orders/${encodeURIComponent(woId)}/transfers/${encodeURIComponent(transferOrUploadId)}`,
      {
        query: opts.refresh ? { refresh: '1' } : undefined,
        signal: opts.signal,
      },
    )
  }

  /** Lists active or recent T transfers for a work order (`GET /org/work-orders/{wo}/transfers`). */
  listTransfers(
    woId: string,
    opts: { direction?: 'all' | 'upload' | 'download'; status?: string; limit?: number; offset?: number } = {},
    signal?: AbortSignal,
  ) {
    return this.request<Record<string, unknown>>(
      'GET',
      `/org/work-orders/${encodeURIComponent(woId)}/transfers`,
      {
        query: {
          ...(opts.direction ? { direction: opts.direction } : {}),
          ...(opts.status ? { status: opts.status } : {}),
          ...(opts.limit !== undefined ? { limit: opts.limit } : {}),
          ...(opts.offset !== undefined ? { offset: opts.offset } : {}),
        },
        signal,
      },
    )
  }

  /** Cancels a T transfer ticket & aborts upstream upload/download (`POST /org/work-orders/{wo}/transfers/{id}/cancel`). */
  cancelTransfer(woId: string, transferOrUploadId: string, reason = '', signal?: AbortSignal) {
    return this.request<Record<string, unknown>>(
      'POST',
      `/org/work-orders/${encodeURIComponent(woId)}/transfers/${encodeURIComponent(transferOrUploadId)}/cancel`,
      {
        body: reason ? { reason } : {},
        signal,
      },
    )
  }

  /** Probes current resumable byte offset via `HEAD <upload_url>` (ZERO Bearer token). */
  async headTransferUploadOffset(uploadUrl: string, signal?: AbortSignal): Promise<TransferUploadHeadInfo> {
    const safeUrl = this.assertAllowedTransferDataUrl(uploadUrl, 'up')
    this.onRequest?.('HEAD', safeUrl)
    const timeout = AbortSignal.timeout(15_000)
    const mergedSignal = signal ? AbortSignal.any([signal, timeout]) : timeout
    const resp = await this.fetchImpl(safeUrl, {
      method: 'HEAD',
      headers: this.transferDataHeaders(),
      signal: mergedSignal,
    })
    if (!resp.ok) {
      const raw = await resp.text().catch(() => '')
      let parsed: Record<string, unknown> = {}
      if (raw.trim()) {
        try {
          const json = JSON.parse(raw)
          if (json && typeof json === 'object') parsed = json as Record<string, unknown>
        } catch { /* ignore */ }
      }
      throw this.parseErrorPayload(resp.status, raw, parsed)
    }
    const rawOffset = Number(resp.headers.get('upload-offset') ?? '0')
    const rawLength = Number(resp.headers.get('upload-length') ?? '0')
    return {
      uploadOffset: Number.isFinite(rawOffset) && rawOffset >= 0 ? Math.trunc(rawOffset) : 0,
      uploadLength: Number.isFinite(rawLength) && rawLength >= 0 ? Math.trunc(rawLength) : 0,
      transferStatus: (resp.headers.get('x-transfer-status') ?? '').trim().toLowerCase(),
      transferId: (resp.headers.get('x-transfer-id') ?? '').trim(),
      uploadId: (resp.headers.get('x-upload-id') ?? '').trim(),
    }
  }

  /**
   * Streams a local file in a single constant-memory `PUT <upload_url>` (NO client 100 MiB chunk loop,
   * NO Bearer token on data plane). Automatically recovers transient disconnects / 5xx / `400 truncated_upload`
   * by probing `HEAD <upload_url>` (`Upload-Offset`) and resuming with `Content-Range: bytes start-end/total`.
   */
  async streamUploadToTicketUrl(
    uploadUrl: string,
    filePath: string,
    opts: StreamUploadTicketOptions,
  ): Promise<Record<string, unknown>> {
    const safeUrl = this.assertAllowedTransferDataUrl(uploadUrl, 'up')
    const totalBytes = Math.trunc(opts.totalBytes)
    if (!Number.isFinite(totalBytes) || totalBytes <= 0) {
      throw new OpsApiError(422, 'empty_file', `待上传文件为空：${basename(filePath)}`)
    }
    const maxRetries = Math.max(0, Math.trunc(opts.maxRetries ?? 4))
    const stallTimeoutMs = Math.max(50, Math.trunc(opts.stallTimeoutMs ?? DEFAULT_TRANSFER_STALL_TIMEOUT_MS))
    let offset = 0
    let attempt = 0
    let computedFullSha256: string | undefined

    while (true) {
      if (opts.signal?.aborted) {
        throw opts.signal.reason ?? new DOMException('Upload aborted', 'AbortError')
      }
      const stNow = await stat(filePath)
      if (stNow.size !== totalBytes) {
        throw new OpsApiError(
          409,
          'source_changed',
          `文件 ${basename(filePath)} 在流式上传期间大小发生变化（期望 ${totalBytes}，实际 ${stNow.size}），已中止上传`,
          { expected_size: totalBytes, actual_size: stNow.size },
        )
      }
      const remaining = totalBytes - offset
      if (remaining <= 0) {
        if (opts.woId && opts.transferId) {
          return await this.getTransferStatus(opts.woId, opts.transferId, { refresh: true, signal: opts.signal })
        }
        return { ok: true, status: 'completed', total_bytes: totalBytes, received_bytes: totalBytes }
      }

      const inlineHasher = offset === 0 ? createHash('sha256') : undefined
      let sentThisAttempt = 0
      const startedAt = Date.now()
      const attemptAbort = new AbortController()
      let stalled = false
      let stallTimer: ReturnType<typeof setTimeout> | undefined
      const armStallTimer = () => {
        if (stallTimer !== undefined) clearTimeout(stallTimer)
        stallTimer = setTimeout(() => {
          stalled = true
          const err = new OpsApiError(504, 'upload_stall_timeout', `流式上传停滞超过 ${stallTimeoutMs}ms，已中断本次连接`)
          try { attemptAbort.abort(err) } catch { /* ignore */ }
        }, stallTimeoutMs)
        stallTimer.unref?.()
      }
      const clearStallTimer = () => {
        if (stallTimer !== undefined) {
          clearTimeout(stallTimer)
          stallTimer = undefined
        }
      }
      const nodeStream = createReadStream(filePath, {
        start: offset,
        end: totalBytes - 1,
        highWaterMark: 4 * 1024 * 1024,
      })
      const meter = new Transform({
        transform(chunk, _enc, cb) {
          armStallTimer()
          const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)
          sentThisAttempt += buf.length
          if (inlineHasher) inlineHasher.update(buf)
          if (opts.onProgress) {
            const elapsedSec = Math.max(0.05, (Date.now() - startedAt) / 1000)
            opts.onProgress({
              transferredBytes: Math.min(totalBytes, offset + sentThisAttempt),
              totalBytes,
              speedBps: Math.round(sentThisAttempt / elapsedSec),
            })
          }
          cb(null, buf)
        },
      })
      nodeStream.on('error', err => meter.destroy(err))
      meter.on('close', () => {
        if (!nodeStream.destroyed) nodeStream.destroy()
      })
      nodeStream.pipe(meter)
      const onAttemptStop = () => {
        nodeStream.destroy()
        meter.destroy()
      }
      const onExternalAbort = () => {
        try { attemptAbort.abort(opts.signal?.reason) } catch { /* ignore */ }
        onAttemptStop()
      }
      attemptAbort.signal.addEventListener('abort', onAttemptStop, { once: true })
      opts.signal?.addEventListener('abort', onExternalAbort, { once: true })
      const attemptSignal = opts.signal ? AbortSignal.any([opts.signal, attemptAbort.signal]) : attemptAbort.signal
      armStallTimer()

      try {
        const reqHeaders = this.transferDataHeaders({
          'Content-Type': 'application/octet-stream',
          'Content-Length': String(remaining),
          ...(offset > 0 ? { 'Content-Range': `bytes ${offset}-${totalBytes - 1}/${totalBytes}` } : {}),
        })
        this.onRequest?.('PUT', safeUrl)
        const webStream = Readable.toWeb(meter) as unknown as ReadableStream<Uint8Array>
        const init: RequestInit & { duplex?: 'half' } = {
          method: 'PUT',
          headers: reqHeaders,
          body: webStream as BodyInit,
          signal: attemptSignal,
          duplex: 'half',
        }
        const resp = await racePromiseWithSignal(
          this.fetchImpl(safeUrl, init),
          attemptSignal,
          'Upload fetch aborted',
          onAttemptStop,
        )
        armStallTimer()
        const raw = await readResponseTextWithSignal(resp, attemptSignal)
        clearStallTimer()
        let parsed: Record<string, unknown> = {}
        if (raw.trim()) {
          try {
            const json = JSON.parse(raw)
            parsed = json && typeof json === 'object' ? (json as Record<string, unknown>) : { raw }
          } catch {
            parsed = { raw }
          }
        }
        if (resp.ok) {
          if (inlineHasher && sentThisAttempt === totalBytes) {
            computedFullSha256 = inlineHasher.digest('hex')
          }
          const finalSha = String(parsed.sha256 ?? computedFullSha256 ?? opts.expectedSha256 ?? '').trim() || undefined
          return {
            ...parsed,
            ok: true,
            status: String(parsed.status ?? 'completed'),
            total_bytes: Number(parsed.total_bytes ?? totalBytes),
            received_bytes: Number(parsed.received_bytes ?? totalBytes),
            ...(finalSha ? { sha256: finalSha } : {}),
          }
        }
        const apiErr = this.parseErrorPayload(resp.status, raw, parsed)
        if (apiErr.status === 409 && apiErr.code === 'transfer_already_completed') {
          if (opts.woId && opts.transferId) {
            try {
              const statusRes = await this.getTransferStatus(opts.woId, opts.transferId, { refresh: true, signal: opts.signal })
              return { ...statusRes, ok: true, status: 'completed' }
            } catch { /* fall through to 409 payload */ }
          }
          const detail = apiErr.detail && typeof apiErr.detail === 'object' ? (apiErr.detail as Record<string, unknown>) : parsed
          return {
            ...detail,
            ok: true,
            status: 'completed',
            total_bytes: totalBytes,
            received_bytes: totalBytes,
          }
        }
        throw apiErr
      } catch (rawErr) {
        clearStallTimer()
        onAttemptStop()
        if (opts.signal?.aborted) throw rawErr
        const err = stalled
          ? new OpsApiError(504, 'upload_stall_timeout', `流式上传停滞超过 ${stallTimeoutMs}ms，已中断本次连接`)
          : rawErr
        const isRetryable = stalled
          || !(err instanceof OpsApiError)
          || err.status >= 500
          || err.status === 408
          || err.status === 429
          || (err.status === 400 && err.code === 'truncated_upload')
        if (!isRetryable || attempt >= maxRetries) {
          throw err
        }
        attempt++
        await delay(Math.min(400 * attempt, 3000), undefined, { signal: opts.signal }).catch(() => {})
        if (opts.signal?.aborted) throw err

        // Probe server Upload-Offset via HEAD <upload_url> before resuming with Content-Range
        let probed = false
        try {
          const head = await this.headTransferUploadOffset(safeUrl, opts.signal)
          probed = true
          if (head.transferStatus === 'completed') {
            if (opts.woId && (opts.transferId || head.transferId)) {
              const statusRes = await this.getTransferStatus(opts.woId, opts.transferId || head.transferId, {
                refresh: true,
                signal: opts.signal,
              })
              return { ...statusRes, ok: true, status: 'completed' }
            }
            return {
              ok: true,
              status: 'completed',
              transfer_id: head.transferId || opts.transferId,
              upload_id: head.uploadId,
              total_bytes: totalBytes,
              received_bytes: totalBytes,
            }
          }
          if (head.transferStatus === 'cancelled' || head.transferStatus === 'expired' || head.transferStatus === 'failed') {
            throw new OpsApiError(
              409,
              `transfer_${head.transferStatus}`,
              `上传票据已进入终态（${head.transferStatus}），无法续传`,
              { transfer_id: head.transferId || opts.transferId, status: head.transferStatus },
            )
          }
          if (head.uploadOffset >= 0 && head.uploadOffset <= totalBytes) {
            offset = head.uploadOffset
          }
        } catch (headErr) {
          if (headErr instanceof OpsApiError && (headErr.status === 401 || headErr.status === 403 || headErr.status === 404 || headErr.status === 409)) {
            throw headErr
          }
          // Fallback to server-reported `received_bytes` from `truncated_upload` if HEAD failed transiently
          if (!probed && err instanceof OpsApiError && err.detail && typeof err.detail === 'object') {
            const rec = Number((err.detail as Record<string, unknown>).received_bytes)
            if (Number.isFinite(rec) && rec >= 0 && rec <= totalBytes) {
              offset = Math.trunc(rec)
            }
          }
        }
      } finally {
        clearStallTimer()
        attemptAbort.signal.removeEventListener('abort', onAttemptStop)
        opts.signal?.removeEventListener('abort', onExternalAbort)
        if (!nodeStream.destroyed) nodeStream.destroy()
        if (!meter.destroyed) meter.destroy()
      }
    }
  }

  /**
   * Streams a remote file from `GET <download_url>` directly onto disk (`partPath`) with constant low RAM,
   * supporting `Range / 206 Partial Content` resume, streaming SHA-256 verification, and atomic `rename` to `destPath`.
   * Zero Bearer token is ever sent on the data plane; `.part` files are guaranteed cleaned up on mismatch or abort.
   */
  async streamDownloadFromTicketUrl(
    downloadUrl: string,
    destPath: string,
    partPath: string,
    opts: StreamDownloadTicketOptions = {},
  ): Promise<StreamDownloadTicketResult> {
    const safeUrl = this.assertAllowedTransferDataUrl(downloadUrl, 'dl')
    await mkdir(dirname(partPath), { recursive: true })
    await mkdir(dirname(destPath), { recursive: true })
    const maxRetries = Math.max(0, Math.trunc(opts.maxRetries ?? 4))
    const stallTimeoutMs = Math.max(50, Math.trunc(opts.stallTimeoutMs ?? DEFAULT_TRANSFER_STALL_TIMEOUT_MS))
    let attempt = 0
    let usedResume = false
    let knownTotalSize = typeof opts.expectedSizeBytes === 'number' && opts.expectedSizeBytes > 0
      ? Math.trunc(opts.expectedSizeBytes)
      : 0
    let lastContentType = 'application/octet-stream'
    let lastContentDisposition = ''
    let lastHeaderSha256: string | undefined
    let lastFileSource: string | undefined
    let lastReadSource: string | undefined
    let singlePassSha256: string | undefined

    try {
      while (true) {
        if (opts.signal?.aborted) {
          throw opts.signal.reason ?? new DOMException('Download aborted', 'AbortError')
        }
        let existingSize = 0
        if (attempt > 0) {
          try {
            existingSize = (await stat(partPath)).size
          } catch {
            existingSize = 0
          }
        }
        const reqHeaders = this.transferDataHeaders({
          Accept: '*/*',
          ...(existingSize > 0 ? { Range: `bytes=${existingSize}-` } : {}),
        })
        this.onRequest?.('GET', safeUrl)
        const attemptAbort = new AbortController()
        let stalled = false
        let stallTimer: ReturnType<typeof setTimeout> | undefined
        const armStallTimer = () => {
          if (stallTimer !== undefined) clearTimeout(stallTimer)
          stallTimer = setTimeout(() => {
            stalled = true
            const err = new OpsApiError(504, 'download_stall_timeout', `流式下载停滞超过 ${stallTimeoutMs}ms，已中断本次连接`)
            try { attemptAbort.abort(err) } catch { /* ignore */ }
          }, stallTimeoutMs)
          stallTimer.unref?.()
        }
        const clearStallTimer = () => {
          if (stallTimer !== undefined) {
            clearTimeout(stallTimer)
            stallTimer = undefined
          }
        }
        const onExternalAbort = () => {
          try { attemptAbort.abort(opts.signal?.reason) } catch { /* ignore */ }
        }
        opts.signal?.addEventListener('abort', onExternalAbort, { once: true })
        const attemptSignal = opts.signal ? AbortSignal.any([opts.signal, attemptAbort.signal]) : attemptAbort.signal
        armStallTimer()

        let resp: Response
        try {
          resp = await racePromiseWithSignal(
            this.fetchImpl(safeUrl, {
              method: 'GET',
              headers: reqHeaders,
              signal: attemptSignal,
            }),
            attemptSignal,
            'Download fetch aborted',
          )
        } catch (netErr) {
          clearStallTimer()
          opts.signal?.removeEventListener('abort', onExternalAbort)
          const effectiveErr = stalled
            ? new OpsApiError(504, 'download_stall_timeout', `流式下载响应头超时（${stallTimeoutMs}ms）`)
            : netErr
          if (opts.signal?.aborted || attempt >= maxRetries) throw effectiveErr
          attempt++
          await delay(Math.min(400 * attempt, 3000), undefined, { signal: opts.signal }).catch(() => {})
          continue
        }

        // HTTP 202 archive_recall_pending is a wait state, NEVER file bytes!
        if (resp.status === 202) {
          const raw = await readResponseTextWithSignal(resp, attemptSignal).catch(() => '')
          clearStallTimer()
          opts.signal?.removeEventListener('abort', onExternalAbort)
          let parsed: Record<string, unknown> = {}
          if (raw.trim()) {
            try {
              const json = JSON.parse(raw)
              if (json && typeof json === 'object') parsed = json as Record<string, unknown>
            } catch { parsed = { raw } }
          }
          const recallObj = parsed.recall && typeof parsed.recall === 'object' && !Array.isArray(parsed.recall)
            ? (parsed.recall as Record<string, unknown>)
            : undefined
          const code = String(parsed.code ?? parsed.error ?? parsed.status ?? 'archive_recall_pending').trim() || 'archive_recall_pending'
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

        if (resp.status === 416) {
          clearStallTimer()
          opts.signal?.removeEventListener('abort', onExternalAbort)
          const cr = resp.headers.get('content-range') ?? ''
          const m = /bytes\s+\*\/(\d+)/i.exec(cr)
          const totalFrom416 = m ? Number(m[1]) : 0
          if (existingSize > 0 && totalFrom416 > 0 && existingSize === totalFrom416) {
            knownTotalSize = totalFrom416
            usedResume = true
            break
          }
          await unlink(partPath).catch(() => {})
          if (attempt >= maxRetries) {
            throw new OpsApiError(416, 'range_not_satisfiable', `下载 Range 无效（${cr || '416'}）`)
          }
          attempt++
          continue
        }

        if (!resp.ok) {
          const raw = await readResponseTextWithSignal(resp, attemptSignal).catch(() => '')
          clearStallTimer()
          opts.signal?.removeEventListener('abort', onExternalAbort)
          let parsed: Record<string, unknown> = {}
          if (raw.trim()) {
            try {
              const json = JSON.parse(raw)
              if (json && typeof json === 'object') parsed = json as Record<string, unknown>
            } catch { /* ignore */ }
          }
          const err = parsed.code || parsed.error || parsed.detail
            ? this.parseErrorPayload(resp.status, raw, parsed)
            : new OpsApiError(resp.status, 'download_failed', raw || `HTTP ${resp.status}`)
          const retryable = !opts.signal?.aborted && (resp.status >= 500 || resp.status === 408 || resp.status === 429)
          if (!retryable || attempt >= maxRetries) throw err
          attempt++
          await delay(Math.min(400 * attempt, 3000), undefined, { signal: opts.signal }).catch(() => {})
          continue
        }

        if (resp.status !== 200 && resp.status !== 206) {
          const raw = await readResponseTextWithSignal(resp, attemptSignal).catch(() => '')
          clearStallTimer()
          opts.signal?.removeEventListener('abort', onExternalAbort)
          throw new OpsApiError(resp.status, 'download_not_ready', raw || `Unexpected download HTTP ${resp.status}`)
        }

        const isPartial = resp.status === 206 && existingSize > 0
        if (isPartial) {
          const crHdr = (resp.headers.get('content-range') ?? '').trim()
          const mCr = /^bytes\s+(\d+)-(\d+)\/(\d+|\*)$/i.exec(crHdr)
          if (mCr) {
            const crStart = Number(mCr[1])
            if (crStart !== existingSize) {
              clearStallTimer()
              opts.signal?.removeEventListener('abort', onExternalAbort)
              // Server range offset mismatch -> restart cleanly from 0
              await unlink(partPath).catch(() => {})
              if (attempt >= maxRetries) {
                throw new OpsApiError(502, 'download_range_mismatch', `服务端返回断点偏移不匹配（expected=${existingSize}, got=${crStart}）`)
              }
              attempt++
              continue
            }
            if (mCr[3] && /^\d+$/.test(mCr[3])) {
              knownTotalSize = Number(mCr[3])
            }
          }
          usedResume = true
        } else {
          existingSize = 0
          usedResume = false
          singlePassSha256 = undefined
        }

        const rawClen = resp.headers.get('content-length')
        const respContentLen = rawClen && /^\d+$/.test(rawClen.trim()) ? Number(rawClen.trim()) : -1
        if (!isPartial && respContentLen > 0) {
          knownTotalSize = respContentLen
        } else if (isPartial && respContentLen > 0 && knownTotalSize <= 0) {
          knownTotalSize = existingSize + respContentLen
        }

        lastContentType = resp.headers.get('content-type') ?? lastContentType
        lastContentDisposition = resp.headers.get('content-disposition') ?? lastContentDisposition
        const hdrShaRaw = (resp.headers.get('x-file-sha256') ?? '').trim().toLowerCase()
        if (/^[0-9a-f]{64}$/.test(hdrShaRaw)) lastHeaderSha256 = hdrShaRaw
        lastFileSource = (resp.headers.get('x-ops-file-source') ?? '').trim() || lastFileSource
        lastReadSource = (resp.headers.get('x-ops-read-source') ?? '').trim() || lastReadSource

        const ws = createWriteStream(partPath, { flags: isPartial ? 'a' : 'w' })
        const inlineHasher = !isPartial ? createHash('sha256') : undefined
        const startedAt = Date.now()
        let streamedThisResp = 0
        let streamFailed: unknown = null

        try {
          if (resp.body) {
            const reader = resp.body.getReader()
            try {
              while (true) {
                if (attemptSignal.aborted) {
                  await reader.cancel().catch(() => {})
                  throw attemptSignal.reason ?? new DOMException('Download aborted', 'AbortError')
                }
                armStallTimer()
                const { done, value } = await racePromiseWithSignal(
                  reader.read(),
                  attemptSignal,
                  'Download chunk read aborted',
                  () => { void reader.cancel().catch(() => {}) },
                )
                if (done) break
                if (value && value.byteLength > 0) {
                  armStallTimer()
                  await writeChunkWithBackpressure(ws, value, attemptSignal)
                  if (inlineHasher) inlineHasher.update(value)
                  streamedThisResp += value.byteLength
                  if (opts.onProgress) {
                    const elapsedSec = Math.max(0.05, (Date.now() - startedAt) / 1000)
                    const transferredNow = existingSize + streamedThisResp
                    opts.onProgress({
                      transferredBytes: transferredNow,
                      totalBytes: knownTotalSize || transferredNow,
                      speedBps: Math.round(streamedThisResp / elapsedSec),
                    })
                  }
                }
              }
            } finally {
              reader.releaseLock()
            }
          }
          clearStallTimer()
          await closeWriteStreamAndWaitFd(ws)
        } catch (err) {
          streamFailed = stalled
            ? new OpsApiError(504, 'download_stall_timeout', `流式下载分块读取停滞超过 ${stallTimeoutMs}ms`)
            : err
          await destroyWriteStreamAndWaitFd(ws).catch(() => {})
        } finally {
          clearStallTimer()
          opts.signal?.removeEventListener('abort', onExternalAbort)
        }

        if (streamFailed) {
          if (opts.signal?.aborted || attempt >= maxRetries) throw streamFailed
          attempt++
          await delay(Math.min(400 * attempt, 3000), undefined, { signal: opts.signal }).catch(() => {})
          continue
        }

        const writtenNow = existingSize + streamedThisResp
        const truncated = (respContentLen > 0 && streamedThisResp < respContentLen)
          || (isPartial && knownTotalSize > 0 && writtenNow < knownTotalSize)
        if (truncated) {
          if (opts.signal?.aborted || attempt >= maxRetries) {
            throw new OpsApiError(
              502,
              'download_truncated',
              `下载流提前中断（已收 ${writtenNow}/${knownTotalSize || respContentLen} 字节），已清理临时文件`,
            )
          }
          attempt++
          await delay(Math.min(400 * attempt, 3000), undefined, { signal: opts.signal }).catch(() => {})
          continue
        }

        if (inlineHasher) {
          singlePassSha256 = inlineHasher.digest('hex')
        }
        break
      }

      const finalStat = await stat(partPath)
      const actualSha256 = (!usedResume && singlePassSha256)
        ? singlePassSha256
        : await computeFileSha256Streaming(partPath)
      const optShaRaw = (opts.expectedSha256 ?? '').trim().toLowerCase()
      const expectedSha256 = lastHeaderSha256 ?? (/^[0-9a-f]{64}$/.test(optShaRaw) ? optShaRaw : undefined)
      if (expectedSha256 && actualSha256 !== expectedSha256) {
        await unlink(partPath).catch(() => {})
        throw new OpsApiError(
          502,
          'download_integrity_mismatch',
          `下载文件 SHA-256 校验不一致（expected=${expectedSha256.slice(0, 12)}..., actual=${actualSha256.slice(0, 12)}...），已拒绝保存`,
          { expected_sha256: expectedSha256, actual_sha256: actualSha256, bytes: finalStat.size },
        )
      }
      await atomicRenameFile(partPath, destPath)
      return {
        savedPath: destPath,
        bytes: finalStat.size,
        sha256: actualSha256,
        sha256Verified: Boolean(expectedSha256),
        contentType: lastContentType,
        contentDisposition: lastContentDisposition,
        ...(lastFileSource ? { fileSource: lastFileSource } : {}),
        ...(lastReadSource ? { readSource: lastReadSource } : {}),
      }
    } catch (err) {
      await unlink(partPath).catch(() => {})
      throw err
    }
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
      operation_id?: string
    },
    signal?: AbortSignal,
  ) {
    return this.request<Record<string, unknown>>('POST', `/org/work-orders/${encodeURIComponent(woId)}/uploads/init`, {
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
    const url = this.buildUrl(`/org/work-orders/${encodeURIComponent(woId)}/uploads/${encodeURIComponent(uploadId)}/part`, { offset })
    this.onRequest?.('PUT', url)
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
    const raw = await readResponseTextWithSignal(resp, mergedSignal)
    let parsed: Record<string, unknown> = {}
    if (raw) {
      try {
        parsed = JSON.parse(raw) as Record<string, unknown>
      } catch {
        parsed = { raw }
      }
    }
    if (!resp.ok) {
      throw this.parseErrorPayload(resp.status, raw, parsed)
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
      operation_id?: string
    } = {},
    signal?: AbortSignal,
  ) {
    return this.request<Record<string, unknown>>(
      'POST',
      `/org/work-orders/${encodeURIComponent(woId)}/uploads/${encodeURIComponent(uploadId)}/complete`,
      {
        body: {
          ...body,
          operation_id: body.operation_id || `updone_${uploadId}`,
        } as Record<string, unknown>,
        timeoutMs: 5 * 60_000,
        signal,
      },
    )
  }

  cancelChunkUpload(woId: string, uploadId: string, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>(
      'DELETE',
      `/org/work-orders/${encodeURIComponent(woId)}/uploads/${encodeURIComponent(uploadId)}`,
      { signal },
    )
  }

  /** Read-only query of upload approval proposals visible to the current scoped Worker via T. */
  listUploadProposals(woId: string, signal?: AbortSignal) {
    return this.request<{
      ok?: boolean
      proposals?: Array<Record<string, unknown>>
      data?: { proposals?: Array<Record<string, unknown>> }
    }>('GET', `/org/work-orders/${encodeURIComponent(woId)}/upload-proposals`, { signal })
  }

  /** Unified onto T streaming chunked upload (`uploads/init -> PUT /part -> /complete`); ZERO direct M multipart call. */
  async uploadWorkOrderFileMultipart(
    woId: string,
    filePath: string,
    opts: { note?: string; category?: string; postToChat?: boolean; runId?: string } = {},
    signal?: AbortSignal,
  ): Promise<Record<string, unknown>> {
    return this.uploadArtifact(
      opts.runId ?? '',
      filePath,
      {
        workOrderId: woId,
        note: opts.note,
        category: opts.category,
        postToChat: opts.postToChat,
        smallBase64LimitBytes: 0,
      },
      signal,
    )
  }

  /**
   * Uploads any local file or image exclusively through T's unified transfer ticket flow (CM-013):
   * - Single-stream `POST /org/work-orders/{wo}/transfers/upload-ticket` -> streaming `PUT <upload_url>`
   *   (ZERO client 100 MiB chunk loop, ZERO Bearer token on data plane, automatic `HEAD` + `Content-Range` resume).
   * - Preserves >4 GiB `freezeAndHashLocalFile` pre-hash, 0-byte `pending_approval`, terminal proposal rejection,
   *   and `source_changed` protection.
   */
  async uploadArtifact(
    _runId: string,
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
      /** Deprecated compat option (unified ticket upload streams all file sizes directly). */
      smallBase64LimitBytes?: number
      /** Override 4 GiB large-file approval threshold (primarily for tests). */
      largeFileThresholdBytes?: number
      /** Deprecated compat option (T server auto-chunks to M on data plane). */
      chunkBytes?: number
      /** Max retries for transient stream disconnects (default 4). */
      maxPartRetries?: number
      /** Optional idempotency operation_id. */
      operationId?: string
      /** Optional ticket TTL in seconds (60..21600). */
      ttlSeconds?: number
      /** Optional progress callback during streaming PUT. */
      onProgress?: (sample: TransferProgressSample) => void
    } = {},
    signal?: AbortSignal,
  ): Promise<Record<string, unknown>> {
    const info = await stat(filePath)
    const initialSize = info.size
    if (initialSize <= 0) {
      throw new OpsApiError(422, 'empty_file', `待上传文件为空：${basename(filePath)}`)
    }
    const woId = (opts.workOrderId ?? '').trim()
    if (!woId) {
      throw new OpsApiError(400, 'invalid_parameters', '经 T 上传工单文件必须提供 workOrderId')
    }
    const name = basename(filePath)
    const stem = name.slice(0, name.length - extname(name).length) || name
    const mime = guessMimeType(name)
    const role: OpsArtifactRole = opts.artifactRole ?? (isStandardImageFile(name) ? 'compare_image' : 'file')
    const postToChat = opts.postToChat ?? true
    const largeFileThreshold = opts.largeFileThresholdBytes ?? AGENT_LARGE_FILE_APPROVAL_THRESHOLD_BYTES
    const cleanProposalId = opts.proposalId?.trim() || undefined
    const exceedsLargeThreshold = initialSize > largeFileThreshold
    const requiresProposalPreHash = exceedsLargeThreshold || Boolean(cleanProposalId)

    let totalBytes = initialSize
    let precomputedSha256: string | undefined
    let frozenMtimeMs: number | undefined

    // For files > 4 GiB (or resuming an existing proposal_id), freeze snapshot & stream-compute exact size + SHA-256 BEFORE ticket creation!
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

    let ticketRes: Record<string, unknown>
    try {
      ticketRes = await this.createUploadTicket(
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
          ...(precomputedSha256 ? { expected_sha256: precomputedSha256 } : {}),
          ...(cleanProposalId ? { proposal_id: cleanProposalId } : {}),
          ...(opts.ttlSeconds !== undefined ? { ttl_seconds: opts.ttlSeconds } : {}),
          ...(opts.operationId ? { operation_id: opts.operationId } : {}),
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

    const ticketStatus = String(ticketRes.status ?? '').trim().toLowerCase()
    if (ticketStatus === 'pending_approval' || String(ticketRes.code ?? '').toLowerCase() === 'large_file_approval_required') {
      return {
        ...ticketRes,
        ok: false,
        status: 'pending_approval',
        code: 'large_file_approval_required',
        approval_kind: 'upload_proposal',
        proposal_id: String(ticketRes.proposal_id ?? cleanProposalId ?? '').trim() || null,
        expected_sha256: precomputedSha256 ?? null,
        total_bytes: totalBytes,
        ...(frozenMtimeMs !== undefined ? { file_mtime_ms: frozenMtimeMs } : {}),
        bytes_transferred: 0,
        uploaded: false,
        stop_polling: false,
        in_progress: true,
      }
    }

    if (ticketStatus === 'completed' || ticketStatus === 'committed') {
      return {
        ...ticketRes,
        ok: true,
        status: 'completed',
        upload_channel: 'transfer_ticket',
        total_bytes: totalBytes,
        ...(cleanProposalId ? { proposal_id: cleanProposalId } : {}),
      }
    }

    const transferId = String(ticketRes.transfer_id ?? '').trim()
    const uploadId = String(ticketRes.upload_id ?? '').trim()
    const uploadUrl = String(ticketRes.upload_url ?? '').trim()
    if (!uploadUrl) {
      throw new OpsApiError(502, 'missing_transfer_url', `transfers/upload-ticket for ${woId} returned no upload_url`)
    }

    try {
      const completed = await this.streamUploadToTicketUrl(uploadUrl, filePath, {
        totalBytes,
        expectedSha256: precomputedSha256,
        woId,
        transferId: transferId || uploadId || undefined,
        maxRetries: opts.maxPartRetries ?? 4,
        onProgress: opts.onProgress,
        signal,
      })
      return {
        ...completed,
        ok: true,
        status: String(completed.status ?? 'completed'),
        upload_channel: 'transfer_ticket',
        ...(transferId ? { transfer_id: transferId } : {}),
        ...(uploadId ? { upload_id: uploadId } : {}),
        total_bytes: totalBytes,
        ...(cleanProposalId ? { proposal_id: cleanProposalId } : {}),
      }
    } catch (error) {
      const shouldCancel = error instanceof OpsApiError && (
        error.code === 'source_changed'
        || error.code === 'control_halted'
        || error.code === 'admin_override_stop'
        || error.code === 'worker_stopped'
        || error.status === 422
      )
      if (shouldCancel && (transferId || uploadId)) {
        await this.cancelTransfer(woId, transferId || uploadId, error.code).catch(() => {})
      }
      throw error
    }
  }

  updateSummary(
    woId: string,
    fields: {
      verified_facts?: string
      open_hypotheses?: string
      blockers?: string
      next_step?: string
      expected_version?: number
      expected_updated_at?: string
      operation_id?: string
    },
    signal?: AbortSignal,
  ) {
    return this.request<Record<string, unknown>>('PATCH', `/org/work-orders/${encodeURIComponent(woId)}/summary`, {
      body: fields,
      signal,
    })
  }

  // ---- Work-Order Checklist & Plan Items (Group D) ----

  listChecklistItems(
    woId: string,
    statusOrOpts?: string | { status?: string; level?: string; owner?: string; query?: string; limit?: number; offset?: number } | AbortSignal,
    maybeSignal?: AbortSignal,
  ) {
    const isSignal = statusOrOpts && typeof statusOrOpts === 'object' && 'aborted' in statusOrOpts
    const opts = typeof statusOrOpts === 'string'
      ? { status: statusOrOpts }
      : (statusOrOpts && !isSignal ? statusOrOpts : {})
    const signal = isSignal ? (statusOrOpts as AbortSignal) : maybeSignal
    return this.request<Record<string, unknown>>('GET', `/org/work-orders/${encodeURIComponent(woId)}/checklist-items`, {
      query: {
        ...(opts.status ? { status: opts.status } : {}),
        ...(opts.level ? { level: opts.level } : {}),
        ...(opts.owner ? { owner: opts.owner } : {}),
        ...(opts.query ? { query: opts.query } : {}),
        ...(opts.limit !== undefined ? { limit: opts.limit } : {}),
        ...(opts.offset !== undefined ? { offset: opts.offset } : {}),
      },
      signal,
    })
  }

  createChecklistItem(woId: string, body: ChecklistItemCreatePayload & { operation_id?: string }, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>('POST', `/org/work-orders/${encodeURIComponent(woId)}/checklist-items`, {
      body: body as unknown as Record<string, unknown>,
      signal,
    })
  }

  updateChecklistItem(woId: string, itemId: string, body: ChecklistItemUpdatePayload & { operation_id?: string }, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>(
      'PATCH',
      `/org/work-orders/${encodeURIComponent(woId)}/checklist-items/${encodeURIComponent(itemId)}`,
      { body: body as unknown as Record<string, unknown>, signal },
    )
  }

  deleteChecklistItem(
    woId: string,
    itemId: string,
    signalOrOpts?: AbortSignal | { signal?: AbortSignal; operationId?: string },
  ) {
    const opts = signalOrOpts && typeof signalOrOpts === 'object' && !('aborted' in signalOrOpts)
      ? signalOrOpts
      : { signal: signalOrOpts as AbortSignal | undefined }
    return this.request<Record<string, unknown>>(
      'DELETE',
      `/org/work-orders/${encodeURIComponent(woId)}/checklist-items/${encodeURIComponent(itemId)}`,
      {
        headers: opts.operationId ? { 'X-Operation-Id': opts.operationId } : undefined,
        signal: opts.signal,
      },
    )
  }

  listPlanItems(
    woId: string,
    optsOrSignal?: { status?: string; query?: string; limit?: number; offset?: number } | AbortSignal,
    maybeSignal?: AbortSignal,
  ) {
    const isSignal = optsOrSignal && typeof optsOrSignal === 'object' && 'aborted' in optsOrSignal
    const opts = optsOrSignal && !isSignal ? optsOrSignal : {}
    const signal = isSignal ? (optsOrSignal as AbortSignal) : maybeSignal
    return this.request<Record<string, unknown>>('GET', `/org/work-orders/${encodeURIComponent(woId)}/plan-items`, {
      query: {
        ...(opts.status ? { status: opts.status } : {}),
        ...(opts.query ? { query: opts.query } : {}),
        ...(opts.limit !== undefined ? { limit: opts.limit } : {}),
        ...(opts.offset !== undefined ? { offset: opts.offset } : {}),
      },
      signal,
    })
  }

  createPlanItem(woId: string, body: PlanItemCreatePayload & { operation_id?: string }, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>('POST', `/org/work-orders/${encodeURIComponent(woId)}/plan-items`, {
      body: body as unknown as Record<string, unknown>,
      signal,
    })
  }

  updatePlanItem(woId: string, itemId: string, body: PlanItemUpdatePayload & { operation_id?: string }, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>(
      'PATCH',
      `/org/work-orders/${encodeURIComponent(woId)}/plan-items/${encodeURIComponent(itemId)}`,
      { body: body as unknown as Record<string, unknown>, signal },
    )
  }

  deletePlanItem(
    woId: string,
    itemId: string,
    signalOrOpts?: AbortSignal | { signal?: AbortSignal; operationId?: string },
  ) {
    const opts = signalOrOpts && typeof signalOrOpts === 'object' && !('aborted' in signalOrOpts)
      ? signalOrOpts
      : { signal: signalOrOpts as AbortSignal | undefined }
    return this.request<Record<string, unknown>>(
      'DELETE',
      `/org/work-orders/${encodeURIComponent(woId)}/plan-items/${encodeURIComponent(itemId)}`,
      {
        headers: opts.operationId ? { 'X-Operation-Id': opts.operationId } : undefined,
        signal: opts.signal,
      },
    )
  }

  ackControl(
    runIdOrPayload: string | {
      status: 'paused' | 'stopped'
      done_summary?: string
      current_progress?: string
      remaining_items?: string
      blockers?: string
      suggestion?: string
      ask_division?: boolean
      command_id?: string
    },
    payloadOrSignal?: {
      status: 'paused' | 'stopped'
      done_summary?: string
      current_progress?: string
      remaining_items?: string
      blockers?: string
      suggestion?: string
      ask_division?: boolean
      command_id?: string
    } | AbortSignal,
    maybeSignal?: AbortSignal,
  ) {
    const payload = typeof runIdOrPayload === 'string'
      ? (payloadOrSignal as {
        status: 'paused' | 'stopped'
        done_summary?: string
        current_progress?: string
        remaining_items?: string
        blockers?: string
        suggestion?: string
        ask_division?: boolean
        command_id?: string
      })
      : runIdOrPayload
    const signal = typeof runIdOrPayload === 'string'
      ? maybeSignal
      : (payloadOrSignal && typeof payloadOrSignal === 'object' && 'aborted' in payloadOrSignal ? payloadOrSignal : undefined)
    return this.request<Record<string, unknown>>('POST', '/org/ack-control', {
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
    return this.downloadBytes(`/org/work-orders/${encodeURIComponent(woId)}/files/${encodeURIComponent(batchId)}/download`, {
      query: relPath ? { rel_path: relPath } : undefined,
      signal,
    })
  }

  // ---- Organization Worker Dispatch, Stop/Revoke, Context Archive & Closure Summary (Groups B & G) ----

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
      targetInstanceId?: string
      legacyLeaseId?: string
      templateId?: string
      templateRevision?: number
      initialTask?: boolean
      poolWorkerId?: string
    } = {},
    signal?: AbortSignal,
  ) {
    return this.request<Record<string, unknown>>('POST', `/org/work-orders/${encodeURIComponent(woId)}/dispatch-worker`, {
      body: {
        ...(opts.operationId ? { operation_id: opts.operationId } : {}),
        worker_suffix: opts.workerSuffix ?? '',
        worker_role: opts.workerRole ?? 'worker',
        task_scope: opts.taskScope ?? '',
        analysis_host: opts.analysisHost ?? this.analysisHost,
        reuse_existing: opts.reuseExisting ?? true,
        ...(opts.targetRunId ? { target_run_id: opts.targetRunId } : {}),
        ...(opts.targetInstanceId ? { target_instance_id: opts.targetInstanceId } : {}),
        ...(opts.legacyLeaseId ? { legacy_lease_id: opts.legacyLeaseId } : {}),
        ...(opts.templateId ? { template_id: opts.templateId } : {}),
        ...(opts.templateRevision !== undefined ? { template_revision: opts.templateRevision } : {}),
        ...(opts.initialTask !== undefined ? { initial_task: opts.initialTask } : {}),
        ...(opts.poolWorkerId ? { pool_worker_id: opts.poolWorkerId } : {}),
      },
      signal,
    })
  }

  // ---- Group J: CM-016 Persistent Reusable Worker Pool & Read-Only Roaming Tools ----

  /** Synchronizes D host persistent Worker pool list & fetches authoritative custom names (`POST /org/worker-pool/sync`). */
  syncWorkerPool(payload: WorkerPoolSyncPayload, signal?: AbortSignal) {
    return this.request<{ ok?: boolean; profiles?: Array<Record<string, unknown>> }>('POST', '/org/worker-pool/sync', {
      body: payload,
      signal,
    })
  }

  /** Acquires an idle persistent Worker for a new work order, spawning a new one only when all busy (`POST /org/worker-pool/acquire`). */
  acquireWorkerPool(payload: WorkerPoolAcquirePayload, signal?: AbortSignal) {
    return this.request<{
      ok?: boolean
      reused?: boolean
      profile?: Record<string, unknown>
      [key: string]: unknown
    }>('POST', '/org/worker-pool/acquire', {
      body: payload,
      signal,
    })
  }

  /** Releases a persistent Worker back to the idle pool on work-order archival/closure without destroying identity (`POST /org/worker-pool/release`). */
  releaseWorkerPool(payload: WorkerPoolReleasePayload, signal?: AbortSignal) {
    return this.request<{
      ok?: boolean
      profile_id?: string
      pool_state?: string
      total_orders_served?: number
      [key: string]: unknown
    }>('POST', '/org/worker-pool/release', {
      body: payload,
      signal,
    })
  }

  /** Reports roaming admission/lifecycle status (`active` / `agent_busy` / `roam_unsupported` / `failed`) back to T (`POST /roam/status`). */
  reportRoamStatus(payload: RoamStatusReportPayload, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>('POST', '/roam/status', {
      body: payload,
      signal,
    })
  }

  private resolveOrgCallbackPath(rawEndpoint?: string, fallbackPath = '/org/worker-pool/spawn-idle-result'): string {
    const trimmed = String(rawEndpoint ?? '').trim()
    if (!trimmed) return fallbackPath
    let candidatePath = trimmed
    if (/^https?:\/\//i.test(trimmed)) {
      try {
        const base = new URL(this.baseUrl)
        const parsed = new URL(trimmed)
        if (parsed.origin !== base.origin) return fallbackPath
        candidatePath = parsed.pathname
      } catch {
        return fallbackPath
      }
    }
    const clean = candidatePath.startsWith('/') ? candidatePath : `/${candidatePath}`
    const basePath = new URL(this.baseUrl).pathname.replace(/\/+$/, '')
    let relative = clean
    if (basePath && clean === basePath) return fallbackPath
    if (basePath && clean.startsWith(`${basePath}/`)) {
      relative = clean.slice(basePath.length)
    }
    if (!relative.startsWith('/org/')) return fallbackPath
    return relative
  }

  /** Reports synchronous `worker_pool.spawn_idle` outcome back to T (`POST /org/worker-pool/spawn-idle-result` or event `result_endpoint`). */
  ackSpawnIdleWorker(
    payload: WorkerPoolSpawnIdleAckPayload,
    signal?: AbortSignal,
    resultEndpoint?: string,
  ) {
    const path = this.resolveOrgCallbackPath(resultEndpoint, '/org/worker-pool/spawn-idle-result')
    return this.request<Record<string, unknown>>('POST', path, {
      body: payload,
      signal,
    })
  }

  stopWorker(targetId: string, reason = '', signal?: AbortSignal) {
    return this.request<Record<string, unknown>>(
      'POST',
      `/org/workers/${encodeURIComponent(targetId)}/stop`,
      { body: { reason }, signal },
    )
  }

  revokeWorker(woId: string, targetId: string, reason = '', signal?: AbortSignal) {
    return this.request<Record<string, unknown>>(
      'POST',
      `/org/work-orders/${encodeURIComponent(woId)}/workers/${encodeURIComponent(targetId)}/revoke`,
      { body: { reason }, signal },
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
      operation_id?: string
    },
    signal?: AbortSignal,
  ) {
    return this.request<Record<string, unknown>>('POST', `/org/work-orders/${encodeURIComponent(woId)}/worker-context`, {
      body: {
        checkpoint_reason: payload.checkpoint_reason || 'hold',
        worker_session_id: payload.worker_session_id,
        context_summary: payload.context_summary ?? '',
        worker_context_json: payload.worker_context_json ?? {},
        worker_context_markdown: payload.worker_context_markdown ?? '',
        run_id: payload.run_id ?? '',
        ...(payload.operation_id ? { operation_id: payload.operation_id } : {}),
      },
      signal,
    })
  }

  getWorkerContext(
    woId: string,
    optsOrIncludeContent: boolean | {
      include_content?: boolean
      offset?: number
      max_chars?: number
      include_raw_json?: boolean
    } = false,
    signal?: AbortSignal,
  ) {
    const opts = typeof optsOrIncludeContent === 'boolean'
      ? { include_content: optsOrIncludeContent }
      : optsOrIncludeContent
    const includeContent = opts.include_content === true
    return this.request<Record<string, unknown>>('GET', `/org/work-orders/${encodeURIComponent(woId)}/worker-context`, {
      query: {
        include_content: includeContent ? 'true' : 'false',
        ...(opts.offset !== undefined ? { offset: opts.offset } : {}),
        ...(opts.max_chars !== undefined ? { max_chars: opts.max_chars } : {}),
        ...(opts.include_raw_json ? { include_raw_json: 'true' } : {}),
      },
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
      work_order_id?: string
      operation_id?: string
    },
    signal?: AbortSignal,
  ) {
    const path = woOrJobId.startsWith('arc-')
      ? `/org/archive/jobs/${encodeURIComponent(woOrJobId)}/knowledge-summary`
      : `/org/work-orders/${encodeURIComponent(woOrJobId)}/knowledge-summary`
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
        ...(payload.work_order_id ? { work_order_id: payload.work_order_id } : {}),
        ...(payload.operation_id ? { operation_id: payload.operation_id } : {}),
      },
      signal,
    })
  }

  getArchiveOverview(
    optsOrSignal?: { limit?: number; offset?: number } | AbortSignal,
    maybeSignal?: AbortSignal,
  ) {
    const isSignal = optsOrSignal && typeof optsOrSignal === 'object' && 'aborted' in optsOrSignal
    const opts = optsOrSignal && !isSignal ? optsOrSignal : {}
    const signal = isSignal ? (optsOrSignal as AbortSignal) : maybeSignal
    return this.request<Record<string, unknown>>('GET', '/org/archive/overview', {
      query: {
        ...(opts.limit !== undefined ? { limit: opts.limit } : {}),
        ...(opts.offset !== undefined ? { offset: opts.offset } : {}),
      },
      signal,
    })
  }

  // ---- Group H: Direct JSON-RPC 2.0 Agent Center T MCP Channel (`POST /mcp`) ----

  /**
   * Sends a single JSON-RPC 2.0 MCP request directly to Agent Center T (`POST /personal-assistant/center/v1/mcp`)
   * authenticated with the Worker's own independent Bearer token (`worker_token`).
   */
  async callAgentMcp(
    _woId: string,
    _runId: string,
    rpc: AgentMcpRpcRequest,
    signal?: AbortSignal,
    timeoutMs?: number,
  ): Promise<AgentMcpRpcResponse> {
    if (!this.token) {
      throw new OpsApiError(401, 'auth', 'T MCP 通道需要有效的独立 Worker Bearer 凭据')
    }
    return this.request<AgentMcpRpcResponse & Record<string, unknown>>('POST', '/mcp', {
      body: rpc,
      signal,
      ...(timeoutMs !== undefined ? { timeoutMs } : {}),
    })
  }

  /**
   * Invokes an MCP tool (`get_task`, `claim_task`, `get_context`, `hub_catalog`, `hub_describe`, `hub_execute`,
   * `finish_task`, `lookup_operation`) directly over T's `POST /mcp` and unwraps JSON text & error envelopes.
   */
  async callAgentMcpTool<T extends Record<string, unknown> = Record<string, unknown>>(
    woId: string,
    runId: string,
    toolName: string,
    args: Record<string, unknown>,
    signal?: AbortSignal,
    timeoutMs?: number,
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
      timeoutMs,
    )
    const rawRpc = rpcResp as Record<string, unknown>
    if (rawRpc._empty_body === true || rawRpc._non_json === true || (rpcResp.result === undefined && rpcResp.error === undefined)) {
      const httpStatus = typeof rawRpc._http_status === 'number' ? rawRpc._http_status : 502
      throw new OpsApiError(
        httpStatus === 202 ? 202 : 502,
        'unconfirmed_response',
        `MCP tool ${toolName} returned empty, truncated, or unconfirmed response (HTTP ${httpStatus})`,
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
    const resultObj = result as Record<string, unknown>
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
    } else if (resultObj.structuredContent && typeof resultObj.structuredContent === 'object' && !Array.isArray(resultObj.structuredContent)) {
      payload = resultObj.structuredContent as Record<string, unknown>
    } else if (result && typeof result === 'object') {
      payload = resultObj
    }

    if (result.isError === true || payload.ok === false) {
      const code = String(payload.code ?? payload.error ?? 'mcp_tool_error').trim()
      const msg = String(payload.message ?? payload.raw ?? `MCP tool ${toolName} failed (${code})`)
      const status = mapMcpErrorCodeToStatus(code)
      throw new OpsApiError(status, code, msg, payload)
    }

    if (payload.ok === true && payload.data && typeof payload.data === 'object' && !Array.isArray(payload.data)) {
      const dataObj = payload.data as Record<string, unknown>
      return {
        ...dataObj,
        ...(payload.operation_id !== undefined && dataObj.operation_id === undefined ? { operation_id: payload.operation_id } : {}),
        ...(payload.outcome !== undefined && dataObj.outcome === undefined ? { outcome: payload.outcome } : {}),
        ...(payload.status !== undefined && dataObj.status === undefined ? { status: payload.status } : {}),
        ...(payload.file_ref !== undefined && dataObj.file_ref === undefined ? { file_ref: payload.file_ref } : {}),
        ...(payload.error !== undefined && dataObj.error === undefined ? { error: payload.error } : {}),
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

  mcpAbsorbTask(
    woId: string,
    runId: string,
    args: {
      task_ref: string
      revision: number
      into_task_ref: string
      into_revision?: number
      reason?: string
    },
    signal?: AbortSignal,
  ) {
    return this.callAgentMcpTool<AgentMcpAbsorbTaskResult>(woId, runId, 'absorb_task', args, signal)
  }

  mcpGetContext(
    woId: string,
    runId: string,
    args: { task_ref: string; revision: number; known_cursor?: string | number; known_catalog?: string; limit?: number },
    signal?: AbortSignal,
  ) {
    return this.callAgentMcpTool<Record<string, unknown>>(
      woId,
      runId,
      'get_context',
      args,
      signal,
      Math.max(this.timeoutMs, DEFAULT_MCP_READ_TIMEOUT_MS),
    )
  }

  mcpHubCatalog(
    woId: string,
    runId: string,
    args: { task_ref: string; task_revision: number; revision?: string },
    signal?: AbortSignal,
  ) {
    return this.callAgentMcpTool<AgentMcpCatalogResult & Record<string, unknown>>(
      woId,
      runId,
      'hub_catalog',
      args,
      signal,
      Math.max(this.timeoutMs, DEFAULT_MCP_READ_TIMEOUT_MS),
    )
  }

  mcpHubDescribe(
    woId: string,
    runId: string,
    args: { task_ref: string; task_revision: number; release_id: string; tool: string },
    signal?: AbortSignal,
  ) {
    return this.callAgentMcpTool<AgentMcpDescribeResult & Record<string, unknown>>(
      woId,
      runId,
      'hub_describe',
      args,
      signal,
      Math.max(this.timeoutMs, DEFAULT_MCP_READ_TIMEOUT_MS),
    )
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
    timeoutMs?: number,
  ) {
    const effectiveTimeout = timeoutMs ?? resolveMcpExecuteTimeoutMs(args.tool, args.arguments, this.timeoutMs)
    return this.callAgentMcpTool<AgentMcpExecuteResult>(woId, runId, 'hub_execute', args, signal, effectiveTimeout)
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
    return this.callAgentMcpTool<AgentMcpLookupOperationResult>(
      woId,
      runId,
      'lookup_operation',
      args,
      signal,
      Math.max(this.timeoutMs, DEFAULT_MCP_READ_TIMEOUT_MS),
    )
  }

  // ---- Group I: Directed T Event Stream (`/events/stream`) & Poll/ACK (`/events`) ----

  async pollEvents(
    opts: {
      afterId?: number
      limit?: number
      includeAcked?: boolean
      waitMs?: number
      signal?: AbortSignal
    } = {},
  ) {
    const afterId = typeof opts.afterId === 'number' && Number.isFinite(opts.afterId) && opts.afterId >= 0
      ? Math.trunc(opts.afterId)
      : 0
    const limit = typeof opts.limit === 'number' && Number.isFinite(opts.limit)
      ? Math.max(1, Math.min(100, Math.trunc(opts.limit)))
      : 50
    const waitMs = typeof opts.waitMs === 'number' && Number.isFinite(opts.waitMs)
      ? Math.max(0, Math.min(25_000, Math.trunc(opts.waitMs)))
      : 0
    const res = await this.request<{
      ok?: boolean
      env_scope?: string
      target_kind?: string
      target_id?: string
      events?: TOrgEvent[]
      next_after_id?: number
    }>('POST', '/events', {
      body: {
        action: 'poll',
        after_id: afterId,
        limit,
        ...(opts.includeAcked ? { include_acked: true } : {}),
        ...(waitMs > 0 ? { wait_ms: waitMs } : {}),
      },
      timeoutMs: Math.max(this.timeoutMs, waitMs + 10_000),
      signal: opts.signal,
    })
    return this.assertEnvScope(res) as typeof res
  }

  ackEvent(eventId: string, taskRef?: string, signal?: AbortSignal) {
    return this.request<{
      ok?: boolean
      event_id?: string
      task_ref?: string
      acked?: number
      status?: string
    }>('POST', '/events', {
      body: {
        action: 'ack',
        event_id: eventId,
        ...(taskRef ? { task_ref: taskRef } : {}),
      },
      signal,
    })
  }

  /**
   * Streams directed SSE events from T (`GET /events/stream`) with `Last-Event-ID` cursor resume.
   * Works for both the Controller Bearer token and each independent Organization Worker Bearer token.
   */
  async streamAgentEvents(
    afterId: number,
    signal: AbortSignal,
    onEvent: (envelope: ControlEventEnvelope) => void | Promise<void>,
    opts: { heartbeatSec?: number; maxDurationSec?: number; idleTimeoutMs?: number } = {},
  ): Promise<void> {
    const safeAfter = Number.isFinite(afterId) && afterId > 0 ? Math.trunc(afterId) : 0
    const heartbeatSec = opts.heartbeatSec ?? 15
    const maxDurationSec = opts.maxDurationSec ?? 300
    const idleTimeoutMs = Math.max(50, Math.trunc(opts.idleTimeoutMs ?? Math.max(heartbeatSec * 3, 45) * 1000))
    const totalCapMs = Math.max(idleTimeoutMs, (maxDurationSec + 30) * 1000)
    const url = this.buildUrl('/events/stream', {
      after_id: safeAfter,
      heartbeat_sec: heartbeatSec,
      max_duration_sec: maxDurationSec,
    })
    this.onRequest?.('GET', url)

    const streamAbort = new AbortController()
    let idleTimer: ReturnType<typeof setTimeout> | undefined
    let totalTimer: ReturnType<typeof setTimeout> | undefined
    const armIdleTimer = (ms = idleTimeoutMs) => {
      if (idleTimer !== undefined) clearTimeout(idleTimer)
      idleTimer = setTimeout(() => {
        try { streamAbort.abort(new OpsApiError(504, 'sse_idle_timeout', `SSE 事件流静默超过 ${ms}ms，自动断开重连`)) } catch { /* ignore */ }
      }, ms)
      idleTimer.unref?.()
    }
    const clearTimers = () => {
      if (idleTimer !== undefined) { clearTimeout(idleTimer); idleTimer = undefined }
      if (totalTimer !== undefined) { clearTimeout(totalTimer); totalTimer = undefined }
    }
    const onExternalAbort = () => {
      try { streamAbort.abort(signal.reason) } catch { /* ignore */ }
    }
    signal.addEventListener('abort', onExternalAbort, { once: true })
    const effectiveSignal = AbortSignal.any([signal, streamAbort.signal])
    totalTimer = setTimeout(() => {
      try { streamAbort.abort(new OpsApiError(504, 'sse_max_duration_timeout', `SSE 事件流超过总时长上限 ${totalCapMs}ms，自动断开重连`)) } catch { /* ignore */ }
    }, totalCapMs)
    totalTimer.unref?.()
    armIdleTimer(Math.min(30_000, idleTimeoutMs))

    try {
      const resp = await racePromiseWithSignal(
        this.fetchImpl(url, {
          method: 'GET',
          headers: this.headers({
            Accept: 'text/event-stream',
            ...(safeAfter > 0 ? { 'Last-Event-ID': String(safeAfter) } : {}),
          }),
          signal: effectiveSignal,
        }),
        effectiveSignal,
        'SSE connect aborted',
      )
      if (!resp.ok || !resp.body) {
        const raw = await readResponseTextWithSignal(resp, effectiveSignal).catch(() => '')
        let parsed: Record<string, unknown> = {}
        if (raw.trim()) {
          try {
            const j = JSON.parse(raw)
            if (j && typeof j === 'object') parsed = j as Record<string, unknown>
          } catch { /* ignore */ }
        }
        if (parsed.error || parsed.code) {
          throw this.parseErrorPayload(resp.status || 502, raw, parsed)
        }
        throw new OpsApiError(resp.status || 502, 'sse_connect_failed', raw || `SSE HTTP ${resp.status}`)
      }
      const reader = resp.body.getReader()
      const decoder = new TextDecoder('utf-8')
      let carry = ''
      try {
        while (!effectiveSignal.aborted) {
          armIdleTimer(idleTimeoutMs)
          const { done, value } = await racePromiseWithSignal(
            reader.read(),
            effectiveSignal,
            'SSE read aborted',
            () => { void reader.cancel().catch(() => {}) },
          )
          if (done) break
          armIdleTimer(idleTimeoutMs)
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
    } finally {
      clearTimers()
      signal.removeEventListener('abort', onExternalAbort)
    }
  }
}
