/**
 * Per-instance v1.1 Unified Agent MCP session manager (`WorkerMcpSessionManager`).
 *
 * Enforces strict per-instance isolation (keyed by `instanceKey = env|wo|actor|instanceId`):
 * - Durable local task inbox (`KV.ops.taskInboxByInstance`) & event deduplication written BEFORE advancing cursors
 * - Single-model-start task lifecycle (`get_task -> claim_task -> get_context -> ... -> finish_task`)
 * - Early-arriving approval sealing & single continuation dispatch
 * - Dynamic `order / machine / market` catalog caching with immediate invalidation on `machine.tools_changed`,
 *   `machine.hold_changed`, hold switch (A -> B), revocation, pause/stop, or `409 stale_*`
 * - Strict filtering: blocks `forms` (no personal forms on Workers), blocks `machine`/`market` in `kb_summary`,
 *   and prevents `market` extensions from shadowing reserved native/order/machine tool names
 * - Side-effect `operation_id` persistence & `lookup_operation` read-only status query on unknown/timeout results
 *   (NEVER auto-retries unknown writes and NEVER falls back to legacy REST/F2 on v1.1 timeouts)
 */
import { createHash } from 'node:crypto'
import type { Store } from '../app/store.ts'
import {
  KV,
  type OperationStatus,
  type OperationTerminalReason,
  type PersistedLocalUploadProposal,
  type PersistedMachineHold,
  type PersistedOperationRecord,
  type PersistedTaskQueueItem,
  type PersistedWorkerLease,
} from '../kv.ts'
import {
  OpsApiError,
  extractCompletedBatchId,
  freezeAndHashLocalFile,
  type AgentMcpCatalogRelease,
  type AgentMcpDescribeResult,
  type AgentMcpExecuteResult,
  type AgentMcpLookupOperationResult,
  type OpsArtifactRole,
} from './client.ts'
import { isLeaseBindingReady, leaseKeyOf, type WorkerLeaseManager } from './leases.ts'

const RESERVED_TOOL_PREFIXES = ['ops_', 'f2_machine_', 'orchestrator_', 'hub_']
const RESERVED_EXACT_NAMES = new Set([
  'read',
  'get_task',
  'claim_task',
  'get_context',
  'finish_task',
  'lookup_operation',
  'hub_catalog',
  'hub_describe',
  'hub_execute',
])

export const F2_MACHINE_UPLOAD_TOOLS = new Set(['upload.files', 'upload.flow', 'result.upload', 'file.upload'])
export const F2_READONLY_UPLOAD_STATUS_TOOLS = new Set(['upload.status'])
export const UPLOAD_PROMPT_CONFIRM_REQUIRED = '请工程师确认本次上传材料（注意：确认材料仅代表允许本次上传，不代表文件已上传落单；确认后需再次执行上传并核对实际工单附件与回执）。'
export const UPLOAD_PROMPT_VERIFYING = '正在核对原操作，请勿重复上传'
export const UPLOAD_PROMPT_LARGE_FILE_PENDING = '待上传文件超过 4 GiB，已向工单提交只读审批清单等待工程师确认（保留同一操作号与提案号，批准后将按原号自动续办，请勿重复上传）。'
/** Default fallback `wakeup_guidance` injected for direct work-order `@` mentions when M/T omits it (CM-042). */
export const DEFAULT_WORKER_WAKEUP_GUIDANCE =
  '【平台唤醒提示】凡需查大文件、下载分析包、多步排查、跨机台工具调用或任何预计耗时超过 10 秒的任务，请第一步先调用非终态半路汇报工具 ops_reply_progress（或 ops_post_message）向工单简短回复一句「已收到，正在处理/排查…」，再展开后续工具调用，严禁闷头跑几十步不给工单说话。'

/** Sanitizes `wakeup_guidance` forwarded by M/T (normalizes line endings, strips unsafe control chars, caps at 1000 chars). */
export function sanitizeWakeupGuidance(raw: unknown, maxLen = 1000): string | undefined {
  if (typeof raw !== 'string') return undefined
  const normalized = raw
    .replace(/\r\n?/g, '\n')
    .replace(/[\x00-\x08\x0b\x0c\x0e-\x1f\x7f-\x9f]/g, '')
    .trim()
  if (!normalized) return undefined
  return normalized.length > maxLen ? normalized.slice(0, maxLen) : normalized
}

const SOFTWARE_JOB_STRING_FIELDS = [
  'job_id',
  'action',
  'status',
  'previous_version',
  'target_version',
  'verified_version',
  'target_channel',
  'error_code',
  'error',
  'backup_dir',
  'stderr_tail',
  'target_machine_label',
  'target_machine_uuid',
  'target_dir',
  'confirmation_id',
] as const
const SOFTWARE_JOB_BOOL_FIELDS = ['allow_same_version', 'allow_beta', 'same_version_update'] as const
const SOFTWARE_JOB_INT_FIELDS = ['duration_ms', 'exit_code'] as const

/** Extracts and sanitizes a `software_job_finished` payload object (explicit allowlist, zero `lease_token`). */
export function extractSoftwareJobMeta(raw: unknown): Record<string, unknown> | undefined {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return undefined
  const src = raw as Record<string, unknown>
  const out: Record<string, unknown> = {}
  for (const key of SOFTWARE_JOB_STRING_FIELDS) {
    const val = src[key]
    if (typeof val === 'string') {
      const clean = val.replace(/\r\n?/g, '\n').trim()
      if (clean) {
        const cap = key === 'stderr_tail' ? 4000 : key === 'error' ? 2000 : 512
        out[key] = clean.length > cap ? clean.slice(0, cap) : clean
      }
    }
  }
  for (const key of SOFTWARE_JOB_BOOL_FIELDS) {
    if (typeof src[key] === 'boolean') out[key] = src[key]
  }
  for (const key of SOFTWARE_JOB_INT_FIELDS) {
    const val = src[key]
    if (typeof val === 'number' && Number.isFinite(val)) out[key] = Math.trunc(val)
  }
  return Object.keys(out).length > 0 ? out : undefined
}

const UPLOAD_RECEIPT_REQUIRED_PATTERN = /(?:^|[._-])(commit_f2_asset)(?:$|[._-])/i
const CAPTURE_PROOF_REQUIRED_PATTERN = /(?:^|[._-])(capture)(?:$|[._-])/i
const HALTED_STATUSES = new Set(['paused', 'stopped', 'revoked', 'completed'])
const MAX_PROCESSED_EVENT_HISTORY = 5000
const MAX_CONTEXT_PAGES = 20

/**
 * Returns true strictly for side-effecting machine upload tools that transfer files/attachments and require
 * an independent attached work-order `receipt_id` (A06 / 1.4.6 RC2).
 * Read-only query tools such as `upload.status` MUST return `false` so they execute under `READ` holds
 * without requiring upload receipts or triggering new upload approvals.
 */
export function isMachineUploadTool(toolName: string): boolean {
  const clean = toolName.trim().toLowerCase()
  if (!clean) return false
  if (F2_READONLY_UPLOAD_STATUS_TOOLS.has(clean)) return false
  if (clean.endsWith('.status') || clean.endsWith('.list') || clean.endsWith('.read') || clean.endsWith('.summary') || clean.endsWith('.search')) {
    return false
  }
  return F2_MACHINE_UPLOAD_TOOLS.has(clean) || UPLOAD_RECEIPT_REQUIRED_PATTERN.test(clean)
}

/** Returns true if a machine tool requires `UPLOAD` or `CAPTURE` hold permission (excludes read-only `upload.status`). */
export function requiresMachineUploadOrCapturePermission(toolName: string): boolean {
  return isMachineUploadTool(toolName) || CAPTURE_PROOF_REQUIRED_PATTERN.test(toolName.trim().toLowerCase())
}

/** Returns true for pollable file-upload `pending_approval` records carrying a `proposal_id` (distinct from machine-auth `request_id`). */
export function isPollableUploadApproval(
  rec: Pick<PersistedOperationRecord, 'status' | 'approvalKind' | 'proposalId' | 'f2ProposalId' | 'requestId' | 'stopPolling'>,
): boolean {
  if (rec.status !== 'pending_approval') return false
  if (rec.approvalKind === 'upload_proposal') return true
  if (Boolean(rec.proposalId || rec.f2ProposalId) && !rec.requestId) return true
  return rec.stopPolling === false && !rec.requestId
}

/** Checks whether a Center task state matches the requested `finish_task` outcome (A05 §3/§4 + T fast-approval/cancel guards). */
export function doesFinishStateMatchOutcome(
  state: string,
  outcome: 'done' | 'waiting_approval' | 'failed',
  flags?: {
    alreadyApproved?: boolean
    preservedContinuation?: boolean
    preservedCancelled?: boolean
    alreadyDecided?: boolean
  },
): boolean {
  const s = state.trim().toLowerCase()
  if (!s) return false
  if ((flags?.alreadyApproved || flags?.preservedContinuation) && s === 'queued') {
    return true
  }
  if (flags?.preservedCancelled && (s === 'cancelled' || s === 'canceled')) {
    return true
  }
  if (flags?.alreadyDecided && (s === 'failed' || s === 'cancelled' || s === 'canceled')) {
    return true
  }
  if (outcome === 'done') return s === 'done' || s === 'completed' || s === 'finished'
  if (outcome === 'waiting_approval') return s === 'waiting_approval'
  return s === 'failed' || s === 'cancelled' || s === 'canceled' || s === 'expired'
}

/**
 * Validates `finish_task` server receipt consistency against `(task_ref, revision, outcome, state, receipt_id)`
 * BEFORE writing local finished state (A05 §3), while accepting T's authoritative protective responses:
 * - `ok: true` + (`already_approved: true` | `preserved_continuation: true`) with `state: "queued"` and `revision >= expected.taskRevision`
 * - `ok: true` + `preserved_cancelled: true` with `state: "cancelled"` and `revision >= expected.taskRevision`
 * - `ok: true` + `already_decided: true` with `state: "failed" | "cancelled"` and `revision >= expected.taskRevision`
 */
export function validateFinishTaskReceipt(
  receipt: unknown,
  expected: {
    taskRef: string
    taskRevision: number
    outcome: 'done' | 'waiting_approval' | 'failed'
    requestId?: string
  },
  opts: { requireExplicitStateOrOutcome?: boolean } = {},
): {
  valid: boolean
  ambiguous: boolean
  reason?: string
  preservedContinuation?: boolean
  preservedCancelled?: boolean
  alreadyDecided?: boolean
} {
  if (!receipt || typeof receipt !== 'object' || Array.isArray(receipt)) {
    return { valid: false, ambiguous: true, reason: 'empty_or_non_object_receipt' }
  }
  const r = receipt as Record<string, unknown>
  if (r._empty_body === true || r._non_json === true) {
    return { valid: false, ambiguous: true, reason: 'unconfirmed_proxy_body' }
  }
  if (r.ok === false || r.finished === false) {
    return { valid: false, ambiguous: false, reason: 'receipt_marked_failed' }
  }
  const taskObj = r.task && typeof r.task === 'object' && !Array.isArray(r.task)
    ? (r.task as Record<string, unknown>)
    : undefined

  const rawStatus = String(r.status ?? '').trim().toLowerCase()
  if (rawStatus === 'unknown' || rawStatus === 'queued' || rawStatus === 'running' || rawStatus === 'in_progress') {
    return { valid: false, ambiguous: true, reason: `non_terminal_status:${rawStatus}` }
  }
  if (rawStatus === 'failed' && expected.outcome !== 'failed') {
    return { valid: false, ambiguous: false, reason: 'receipt_status_failed' }
  }

  const retTaskRef = String(r.task_ref ?? taskObj?.task_ref ?? '').trim()
  const retRevision = optionalNonNegInt(r.revision ?? r.task_revision ?? taskObj?.revision ?? taskObj?.task_revision)
  const retOutcome = String(r.outcome ?? taskObj?.outcome ?? '').trim().toLowerCase()
  const retState = String(r.state ?? r.task_state ?? taskObj?.state ?? '').trim().toLowerCase()
  const retRequestId = String(r.request_id ?? taskObj?.request_id ?? '').trim()
  const hasReceiptIdKey = ('receipt_id' in r) || (taskObj ? 'receipt_id' in taskObj : false)
  const retReceiptId = String(r.receipt_id ?? taskObj?.receipt_id ?? '').trim()
  const hasFinishedFlag = r.finished === true

  const isAlreadyApproved = r.already_approved === true || taskObj?.already_approved === true
  const isPreservedContinuation = r.preserved_continuation === true || taskObj?.preserved_continuation === true
  const isPreservedCancelled = r.preserved_cancelled === true || taskObj?.preserved_cancelled === true
  const isAlreadyDecided = r.already_decided === true || taskObj?.already_decided === true

  const continuationPreserved = r.ok === true && (isAlreadyApproved || isPreservedContinuation)
  const cancelledPreserved = r.ok === true && isPreservedCancelled && (retState === 'cancelled' || retState === 'canceled')
  const decidedPreserved = r.ok === true && isAlreadyDecided && (retState === 'failed' || retState === 'cancelled' || retState === 'canceled')
  const hasProtectiveGuard = continuationPreserved || cancelledPreserved || decidedPreserved

  // Reject bare `{}` or `{"ok": true}` without any task confirmation fields
  if (!retTaskRef && !retOutcome && !retState && !hasFinishedFlag && !retReceiptId) {
    return { valid: false, ambiguous: true, reason: 'missing_finish_confirmation_fields' }
  }
  if (opts.requireExplicitStateOrOutcome && !retOutcome && !retState) {
    return { valid: false, ambiguous: true, reason: 'missing_state_or_outcome' }
  }
  if (retTaskRef && retTaskRef !== expected.taskRef) {
    return { valid: false, ambiguous: false, reason: `task_ref_mismatch:${retTaskRef}` }
  }
  if (retRevision !== undefined) {
    if (hasProtectiveGuard) {
      if (retRevision < expected.taskRevision) {
        return { valid: false, ambiguous: false, reason: `revision_mismatch:${retRevision}` }
      }
    } else if (retRevision !== expected.taskRevision) {
      return { valid: false, ambiguous: false, reason: `revision_mismatch:${retRevision}` }
    }
  }
  if (retOutcome && retOutcome !== expected.outcome) {
    return { valid: false, ambiguous: false, reason: `outcome_mismatch:${retOutcome}` }
  }
  if (retState && !doesFinishStateMatchOutcome(retState, expected.outcome, {
    alreadyApproved: continuationPreserved && isAlreadyApproved,
    preservedContinuation: continuationPreserved && isPreservedContinuation,
    preservedCancelled: cancelledPreserved,
    alreadyDecided: decidedPreserved,
  })) {
    const isPendingState = retState === 'queued' || retState === 'claimed' || retState === 'running' || retState === 'in_progress' || retState === 'unknown'
    return { valid: false, ambiguous: isPendingState, reason: `state_mismatch:${retState}` }
  }
  if (hasReceiptIdKey && !retReceiptId) {
    return { valid: false, ambiguous: true, reason: 'missing_receipt_id' }
  }
  if (expected.outcome === 'waiting_approval' && expected.requestId && retRequestId && retRequestId !== expected.requestId) {
    return { valid: false, ambiguous: false, reason: `request_id_mismatch:${retRequestId}` }
  }
  return {
    valid: true,
    ambiguous: false,
    ...(continuationPreserved ? { preservedContinuation: true } : {}),
    ...(cancelledPreserved ? { preservedCancelled: true } : {}),
    ...(decidedPreserved ? { alreadyDecided: true } : {}),
  }
}

function sanitizeAttachedItems(raw: unknown): Array<Record<string, unknown>> | undefined {
  if (!Array.isArray(raw) || raw.length === 0) return undefined
  const out: Array<Record<string, unknown>> = []
  for (const item of raw.slice(0, 20)) {
    if (!item || typeof item !== 'object' || Array.isArray(item)) continue
    const obj = item as Record<string, unknown>
    const clean: Record<string, unknown> = {}
    for (const k of ['attachment_id', 'file_id', 'batch_id', 'filename', 'file_name', 'name', 'rel_path', 'path', 'mime', 'content_type', 'size_bytes', 'size', 'url', 'sha256', 'artifact_role', 'kind']) {
      if (obj[k] !== undefined && obj[k] !== null && obj[k] !== '') {
        clean[k] = obj[k]
      }
    }
    if (Object.keys(clean).length > 0) out.push(clean)
  }
  return out.length > 0 ? out : undefined
}

function formatUploadSuccessDisplayMessage(opts: {
  receiptId?: string
  batchId?: string
  attachedItems?: Array<Record<string, unknown>>
}): string {
  const count = opts.attachedItems?.length ?? 0
  const names = (opts.attachedItems ?? [])
    .map(a => String(a.filename ?? a.file_name ?? a.name ?? a.rel_path ?? a.attachment_id ?? '').trim())
    .filter(Boolean)
    .slice(0, 5)
  const parts = [
    opts.receiptId ? `receipt_id=${opts.receiptId}` : '',
    opts.batchId ? `batch_id=${opts.batchId}` : '',
    count > 0 ? `实际工单附件 ${count} 项${names.length ? `（${names.join('、')}）` : ''}` : '',
  ].filter(Boolean)
  return parts.length > 0
    ? `机台材料已上传并落单确认（${parts.join('，')}）。`
    : '机台材料已上传并落单确认。'
}

const POST_SEND_AMBIGUOUS_PATTERN = /non_json|unconfirmed|read.?timeout|timed.?out|remote.?protocol|stream|truncated|premature|closed|broken pipe|reset|socket|terminated|unexpected end|json|abort|timeout|network|und_err|502|503|504/i

/**
 * Normalizes pagination cursors to canonical decimal string (v1.2 §7):
 * - Non-negative integer `51` -> `"51"` (`0` -> `undefined`)
 * - Legacy `"seq_51"` / `"seq:51"` -> `"51"`
 * - Opaque non-empty cursor strings (e.g. `"cur_20"`) -> preserved verbatim
 */
export function normalizeContextCursor(raw: unknown): string | undefined {
  if (typeof raw === 'number' && Number.isFinite(raw)) {
    const n = Math.trunc(raw)
    return n > 0 ? String(n) : undefined
  }
  if (typeof raw === 'string') {
    const clean = raw.trim()
    if (!clean || clean === '0') return undefined
    const seqAlias = /^seq[_:](\d+)$/i.exec(clean)
    if (seqAlias) {
      const n = Number.parseInt(seqAlias[1]!, 10)
      return n > 0 ? String(n) : undefined
    }
    if (/^\d+$/.test(clean)) {
      const n = Number.parseInt(clean, 10)
      return n > 0 ? String(n) : undefined
    }
    return clean
  }
  return undefined
}

function optionalNonNegInt(raw: unknown): number | undefined {
  if (typeof raw === 'number' && Number.isFinite(raw) && raw >= 0) return Math.trunc(raw)
  if (typeof raw === 'string' && /^\d+$/.test(raw.trim())) return Number.parseInt(raw.trim(), 10)
  return undefined
}

function optionalPositiveInt(raw: unknown): number | undefined {
  if (typeof raw === 'number' && Number.isFinite(raw) && raw > 0) return Math.trunc(raw)
  if (typeof raw === 'string' && /^\d+$/.test(raw.trim())) {
    const n = Number.parseInt(raw.trim(), 10)
    return n > 0 ? n : undefined
  }
  return undefined
}

function buildSanitizedRequestSummary(tool: string, args: Record<string, unknown>): string {
  const parts: string[] = []
  for (const k of Object.keys(args).sort().slice(0, 8)) {
    if (/token|secret|password|auth|key|cookie|credential/i.test(k)) {
      parts.push(`${k}=[redacted]`)
      continue
    }
    const v = args[k]
    if (typeof v === 'string') parts.push(`${k}=${v.slice(0, 32)}`)
    else if (typeof v === 'number' || typeof v === 'boolean') parts.push(`${k}=${String(v)}`)
    else if (v === null) parts.push(`${k}=null`)
    else if (Array.isArray(v)) parts.push(`${k}=[len:${v.length}]`)
    else if (v && typeof v === 'object') parts.push(`${k}={...}`)
  }
  return `${tool}(${parts.join(', ')})`.slice(0, 200)
}

function isProvablePreSendConnectionRefused(error: unknown): boolean {
  if (!error || typeof error !== 'object') return false
  const e = error as { code?: unknown; cause?: { code?: unknown } }
  const code = String(e.code ?? e.cause?.code ?? '').trim().toUpperCase()
  return code === 'ECONNREFUSED' || code === 'ENOTFOUND' || code === 'EAI_AGAIN'
}

export interface ClassifiedSideEffectError {
  status: OperationStatus
  terminalReason?: OperationTerminalReason
  code: string
  message: string
  isUnknownAmbiguous: boolean
}

/**
 * Classifies errors raised during side-effecting `hub_execute` calls (R2-07):
 * - Provable pre-acceptance rejections (4xx business errors except 408, or explicit provable `unavailable`)
 *   map to `failed` / `unavailable`.
 * - Any post-send or unprovable failure (5xx, 408, proxy drop, truncated/non-JSON body, stream reset, timeout)
 *   MUST map to `unknown` so the operation enters the read-only `lookup_operation` reconciliation queue
 *   instead of terminating prematurely or re-executing!
 */
export function classifySideEffectError(error: unknown): ClassifiedSideEffectError {
  if (error instanceof OpsApiError) {
    const code = error.code.toLowerCase()
    const detailObj = error.detail && typeof error.detail === 'object' ? (error.detail as Record<string, unknown>) : undefined
    if (
      code === 'unknown'
      || code === 'unconfirmed_response'
      || code === 'ambiguous_response'
      || code === 'invalid_json_response'
      || code === 'mcp_protocol_error'
      || error.status === 202
    ) {
      return {
        status: 'unknown',
        code: code === 'unconfirmed_response' || error.status === 202 ? 'unconfirmed_response' : (error.code || 'unknown'),
        message: error.rawMessage,
        isUnknownAmbiguous: true,
      }
    }
    if (code === 'unavailable') {
      const maybePostSend = detailObj?.accepted_unknown === true
        || detailObj?.post_send === true
        || POST_SEND_AMBIGUOUS_PATTERN.test(error.rawMessage)
      if (maybePostSend) {
        return {
          status: 'unknown',
          code: 'unconfirmed_response',
          message: error.rawMessage,
          isUnknownAmbiguous: true,
        }
      }
      return {
        status: 'unavailable',
        code: 'unavailable',
        message: error.rawMessage,
        isUnknownAmbiguous: false,
      }
    }
    if (error.status === 408 || error.status >= 500) {
      return {
        status: 'unknown',
        code: error.code === 'http_error' ? 'unconfirmed_response' : (error.code || `http_${error.status}_unknown`),
        message: error.rawMessage,
        isUnknownAmbiguous: true,
      }
    }
    const terminalReason: OperationTerminalReason = code === 'cancelled' || code === 'canceled'
      ? 'cancelled'
      : code === 'expired'
        ? 'expired'
        : 'failed'
    return {
      status: 'failed',
      terminalReason,
      code: error.code || 'failed',
      message: error.rawMessage,
      isUnknownAmbiguous: false,
    }
  }

  const msg = error instanceof Error ? `${error.name}: ${error.message}` : String(error)
  if (isProvablePreSendConnectionRefused(error)) {
    return {
      status: 'unavailable',
      code: 'connection_refused_unavailable',
      message: msg,
      isUnknownAmbiguous: false,
    }
  }
  return {
    status: 'unknown',
    code: 'transport_or_parse_unknown',
    message: msg,
    isUnknownAmbiguous: true,
  }
}

export function isReservedToolName(toolName: string): boolean {
  const clean = toolName.trim()
  if (!clean) return true
  if (RESERVED_EXACT_NAMES.has(clean)) return true
  return RESERVED_TOOL_PREFIXES.some(prefix => clean.startsWith(prefix))
}

function stableArgsDigest(args: Record<string, unknown>): string {
  const sortObj = (v: unknown): unknown => {
    if (Array.isArray(v)) return v.map(sortObj)
    if (v && typeof v === 'object') {
      const out: Record<string, unknown> = {}
      for (const k of Object.keys(v as Record<string, unknown>).sort()) {
        out[k] = sortObj((v as Record<string, unknown>)[k])
      }
      return out
    }
    return v
  }
  return createHash('sha256').update(JSON.stringify(sortObj(args))).digest('hex').slice(0, 24)
}

function isTransportOrTimeoutError(error: unknown): boolean {
  if (error instanceof OpsApiError) {
    return error.code === 'unknown'
      || error.code === 'unconfirmed_response'
      || error.code === 'invalid_json_response'
      || error.status === 202
      || error.status === 504
      || error.status === 502
      || error.status === 408
  }
  const msg = error instanceof Error ? `${error.name} ${error.message}` : String(error)
  return /TimeoutError|AbortError|fetch failed|ECONNRESET|ETIMEDOUT|EPIPE|ECONNABORTED|UND_ERR|socket hang up|premature|terminated|other side closed|unexpected end|network/i.test(msg)
}

export function isOrderCatalogSource(source: string | undefined): boolean {
  return source === 'order' || source === 'boundary_order'
}

export function permissionsFromAccessLevel(level: unknown): string[] {
  const s = String(level ?? '').trim().toLowerCase()
  if (s === 'read_and_upload') return ['READ', 'CAPTURE', 'UPLOAD']
  if (s === 'read_only') return ['READ']
  return []
}

const KNOWN_NON_ACTIVE_GRANT_STATES = new Set([
  'revoking',
  'revoked',
  'rejected',
  'cancelled',
  'canceled',
  'expired',
  'released',
  'none',
  'inactive',
  'pending_approval',
])

export function parseHoldObject(raw: unknown, readiness?: string): PersistedMachineHold | null {
  if (!raw || typeof raw !== 'object') return null
  const h = raw as Record<string, unknown>
  const statusStr = String(h.status ?? h.state ?? 'active').trim().toLowerCase()
  const holdId = String(h.hold_id ?? h.grant_id ?? (statusStr === 'confirming' ? (h.application_id ?? '') : '')).trim()
  if (!holdId) return null
  // Only active/authorized/confirming represent an active or syncing grant; terminal or unrecognized states fail closed (return null).
  if (statusStr && statusStr !== 'active' && statusStr !== 'authorized' && statusStr !== 'confirming') return null

  const rawGrantRev = h.grant_revision !== undefined && h.grant_revision !== null ? Number(h.grant_revision) : Number.NaN
  const hasGrantRev = Number.isFinite(rawGrantRev)
  const rawHoldRev = h.hold_revision !== undefined && h.hold_revision !== null ? Number(h.hold_revision) : Number.NaN
  const hasHoldRev = Number.isFinite(rawHoldRev)
  const grantRevision = hasGrantRev ? Math.trunc(rawGrantRev) : undefined
  const holdRevision = grantRevision ?? (hasHoldRev ? Math.trunc(rawHoldRev) : 0)

  const syncState = typeof h.sync_state === 'string' && h.sync_state.trim()
    ? h.sync_state.trim().toLowerCase()
    : undefined
  const inheritedScope = typeof h.inherited_scope === 'string' && h.inherited_scope.trim()
    ? h.inherited_scope.trim().toLowerCase()
    : undefined
  const explicitAccessLevel = typeof h.access_level === 'string' && h.access_level.trim()
    ? h.access_level.trim().toLowerCase()
    : undefined
  const explicitPermissions = Array.isArray(h.permissions)
    ? h.permissions.map(p => String(p).trim().toUpperCase()).filter(Boolean)
    : []

  const isCm005Shape = hasGrantRev || syncState !== undefined || inheritedScope !== undefined
    || (Boolean(h.grant_id) && !explicitAccessLevel && explicitPermissions.length === 0)

  let permissions: string[]
  let grantMode: 'cm005_dynamic' | 'legacy'
  if (explicitPermissions.length > 0) {
    permissions = explicitPermissions
    grantMode = 'legacy'
  } else if (inheritedScope) {
    permissions = permissionsFromAccessLevel(inheritedScope)
    grantMode = 'legacy'
  } else if (explicitAccessLevel) {
    permissions = permissionsFromAccessLevel(explicitAccessLevel)
    grantMode = 'legacy'
  } else if (isCm005Shape) {
    // CM-005 dynamic machine grant: do NOT fabricate legacy READ permissions; rely on T's live grant & current catalog.
    permissions = []
    grantMode = 'cm005_dynamic'
  } else {
    permissions = []
    grantMode = 'legacy'
  }

  const machineKey = String(h.machine_key ?? h.machine ?? h.machine_uuid ?? '').trim()
  const requestId = String(h.request_id ?? h.application_id ?? '').trim() || undefined
  const rawActivation = String(h.activation_state ?? h.activation ?? '').trim().toLowerCase()
  const syncPending = statusStr === 'confirming' || (syncState !== undefined && syncState !== 'synced')
  const inferredActivation: PersistedMachineHold['activationState'] =
    rawActivation === 'none' || rawActivation === 'provisioning' || rawActivation === 'active' || rawActivation === 'paused'
      ? rawActivation
      : (readiness === 'paused'
        ? 'paused'
        : syncPending
          ? 'provisioning'
          : (readiness === 'ready' || readiness === 'empty_catalog' || statusStr === 'authorized'
            ? 'active'
            : (readiness ? 'provisioning' : undefined)))

  return {
    holdId,
    holdRevision,
    ...(grantRevision !== undefined ? { grantRevision } : {}),
    grantMode,
    ...(statusStr ? { grantState: statusStr } : {}),
    ...(syncState ? { syncState } : {}),
    ...(inheritedScope ? { inheritedScope } : {}),
    ...(requestId ? { requestId } : {}),
    ...(machineKey ? { machineKey } : {}),
    machine: machineKey || String(h.machine_label ?? '').trim(),
    ...(h.machine_label ? { machineLabel: String(h.machine_label).trim() } : {}),
    ...(h.app_id ? { appId: String(h.app_id).trim() } : {}),
    permissions,
    status: statusStr === 'authorized' ? 'active' : (statusStr || 'active'),
    ...(inferredActivation ? { activationState: inferredActivation } : {}),
    ...(h.machine_instance_revision ? { machineInstanceRevision: String(h.machine_instance_revision) } : {}),
    ...(h.machine_catalog_revision ? { machineCatalogRevision: String(h.machine_catalog_revision) } : {}),
  }
}

export function parseGrantSnapshot(
  raw: unknown,
  readiness?: string,
): {
  snapshot: Record<string, unknown> | null
  activeHold: PersistedMachineHold | null
  pendingApplicationId: string
  paused: boolean
  currentRevision?: number
  revoking: boolean
  unknownState?: string
} {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    return { snapshot: null, activeHold: null, pendingApplicationId: '', paused: false, revoking: false }
  }
  const snap = raw as Record<string, unknown>
  const paused = snap.paused === true
  const revoking = Boolean(snap.revoking && typeof snap.revoking === 'object')
  const activeSource = snap.active !== undefined ? snap.active : (snap.grant_id || snap.hold_id ? snap : null)
  const activeHold = parseHoldObject(activeSource, paused ? 'paused' : readiness)
  let unknownState: string | undefined
  if (activeSource && typeof activeSource === 'object' && !Array.isArray(activeSource) && !activeHold) {
    const rawState = String((activeSource as Record<string, unknown>).state ?? (activeSource as Record<string, unknown>).status ?? '').trim().toLowerCase()
    if (rawState && !KNOWN_NON_ACTIVE_GRANT_STATES.has(rawState)) {
      unknownState = rawState
    }
  }
  const rawCurRev = snap.current_revision !== undefined && snap.current_revision !== null ? Number(snap.current_revision) : Number.NaN
  const currentRevision = activeHold?.grantRevision
    ?? (Number.isFinite(rawCurRev) ? Math.trunc(rawCurRev) : activeHold?.holdRevision)
  const pendingObj = snap.pending && typeof snap.pending === 'object' && !Array.isArray(snap.pending)
    ? (snap.pending as Record<string, unknown>)
    : null
  const pendingApplicationId = pendingObj
    ? String(pendingObj.application_id ?? pendingObj.request_id ?? '').trim()
    : ''
  return {
    snapshot: snap,
    activeHold,
    pendingApplicationId,
    paused,
    ...(currentRevision !== undefined ? { currentRevision } : {}),
    revoking,
    ...(unknownState ? { unknownState } : {}),
  }
}

export interface NormalizedOperationResult {
  status: OperationStatus
  stopPolling: boolean
  inProgress: boolean
  retryAfterMs?: number
  reason?: string
  terminalReason?: OperationTerminalReason
  jobId?: string
  receiptId?: string
  batchId?: string
  receiptState?: string
  resultRef?: string
  attachedItems?: Array<Record<string, unknown>>
  displayMessage?: string
  needsMaterialConfirmation?: boolean
  approvalKind?: 'machine_auth' | 'upload_proposal'
  proposalId?: string
  f2ProposalId?: string
  requestId?: string
  holdRevision?: number
  alreadyGrantedHold?: Record<string, unknown>
  errorCode?: string
  errorMessage?: string
}

export function isTerminalOperationStatus(status: OperationStatus | string | undefined): boolean {
  return status === 'succeeded' || status === 'failed'
}

function extractErrorDetails(raw: Record<string, unknown>): { errorCode?: string; errorMessage?: string } {
  const err = raw.error
  if (err && typeof err === 'object') {
    const e = err as Record<string, unknown>
    return {
      errorCode: String(e.code ?? raw.code ?? '').trim() || undefined,
      errorMessage: String(e.message ?? e.reason ?? raw.message ?? raw.reason ?? '').trim() || undefined,
    }
  }
  return {
    errorCode: String(raw.code ?? '').trim() || undefined,
    errorMessage: String(typeof err === 'string' ? err : (raw.message ?? raw.reason ?? '')).trim() || undefined,
  }
}

/**
 * Shared three-party operation state normalizer (v1.2 §8 / 21-05 / 21-03) used by initial `hub_execute`,
 * `lookup_operation`, and startup/restart recovery:
 * - `pending_approval` -> `stopPolling=true, inProgress=false`, preserves `request_id, hold_revision`
 * - `queued` / `running` -> `stopPolling=false, inProgress=true`
 * - `unknown` (including empty 202 / empty 502 / `{"ok":true}` without status / upload without `receipt_id`) -> `stopPolling=false, inProgress=true`
 * - `succeeded` (including `succeeded + result.status=already_granted` extracting `result.hold`) -> `stopPolling=true, inProgress=false`
 * - `failed` / `cancelled` / `expired` -> `failed` + `stopPolling=true, inProgress=false`
 * - `unavailable` -> `stopPolling=true, inProgress=false`
 */
export function normalizeOperationStatus(
  raw: Record<string, unknown>,
  opts: { tool: string; source: 'order' | 'machine' | 'market'; priorJobId?: string } = { tool: '', source: 'order' },
): NormalizedOperationResult {
  const inner = raw.result && typeof raw.result === 'object' && !Array.isArray(raw.result)
    ? (raw.result as Record<string, unknown>)
    : undefined
  const hasReceiptKey = ('receipt' in raw) || (inner ? 'receipt' in inner : false)
  const receiptObj = (raw.receipt && typeof raw.receipt === 'object' && !Array.isArray(raw.receipt)
    ? (raw.receipt as Record<string, unknown>)
    : undefined)
    ?? (inner?.receipt && typeof inner.receipt === 'object' && !Array.isArray(inner.receipt)
      ? (inner.receipt as Record<string, unknown>)
      : undefined)
  const receiptState = String(receiptObj?.state ?? receiptObj?.status ?? '').trim().toLowerCase() || undefined
  const jobId = String(raw.job_id ?? inner?.job_id ?? receiptObj?.job_id ?? opts.priorJobId ?? '').trim() || undefined
  const batchId = String(raw.batch_id ?? inner?.batch_id ?? receiptObj?.batch_id ?? '').trim() || undefined
  const receiptId = String(raw.receipt_id ?? receiptObj?.receipt_id ?? inner?.receipt_id ?? '').trim() || undefined
  const resultRef = String(raw.result_ref ?? inner?.result_ref ?? receiptObj?.result_ref ?? '').trim() || undefined
  const attachedItems = sanitizeAttachedItems(
    raw.attached_items ?? inner?.attached_items ?? receiptObj?.attached_items ?? raw.attachments ?? inner?.attachments ?? receiptObj?.attachments,
  )
  const proposalObj = (raw.proposal && typeof raw.proposal === 'object' && !Array.isArray(raw.proposal)
    ? (raw.proposal as Record<string, unknown>)
    : undefined)
    ?? (inner?.proposal && typeof inner.proposal === 'object' && !Array.isArray(inner.proposal)
      ? (inner.proposal as Record<string, unknown>)
      : undefined)
  const proposalId = String(raw.proposal_id ?? inner?.proposal_id ?? proposalObj?.proposal_id ?? '').trim() || undefined
  const f2ProposalId = String(raw.f2_proposal_id ?? inner?.f2_proposal_id ?? proposalObj?.f2_proposal_id ?? '').trim() || undefined
  const decisionObj = raw.decision && typeof raw.decision === 'object' && !Array.isArray(raw.decision)
    ? (raw.decision as Record<string, unknown>)
    : (raw.data && typeof raw.data === 'object' && !Array.isArray(raw.data)
      ? (raw.data as Record<string, unknown>)
      : undefined)
  const requestId = String(raw.request_id ?? raw.application_id ?? inner?.request_id ?? inner?.application_id ?? decisionObj?.application_id ?? '').trim() || undefined
  const decisionState = String(decisionObj?.state ?? '').trim().toLowerCase()
  const holdObjCandidate = (inner?.hold && typeof inner.hold === 'object' ? (inner.hold as Record<string, unknown>) : undefined)
    ?? (raw.hold && typeof raw.hold === 'object' ? (raw.hold as Record<string, unknown>) : undefined)
    ?? (decisionObj && (decisionState === 'authorized' || decisionState === 'confirming') ? decisionObj : undefined)
  const holdRevision = optionalNonNegInt(
    raw.grant_revision ?? raw.hold_revision
    ?? inner?.grant_revision ?? inner?.hold_revision
    ?? holdObjCandidate?.grant_revision ?? holdObjCandidate?.hold_revision,
  )
  const retryAfterMs = optionalPositiveInt(raw.retry_after_ms ?? inner?.retry_after_ms)
  const reasonStr = String(raw.reason ?? inner?.reason ?? raw.reconcile_reason ?? '').trim() || undefined
  const { errorCode, errorMessage } = extractErrorDetails(raw)
  const isUploadTool = opts.source === 'machine' && isMachineUploadTool(opts.tool)
  const isMaterialConfirmRequired = (errorCode ?? '').toLowerCase() === 'material_confirmation_required'
    || (reasonStr ?? '').toLowerCase() === 'material_confirmation_required'
  const isUploadProposalPending = Boolean(proposalId || f2ProposalId)
    || (reasonStr ?? '').toLowerCase() === 'large_file_approval_required'
    || (raw.stop_polling === false && !requestId && isUploadTool)

  const outerRaw = String(raw.status ?? raw.code ?? '').trim().toLowerCase()
  const innerRaw = String(inner?.status ?? decisionObj?.state ?? '').trim().toLowerCase()
  // Canonical v1.2 §6 (`21-03.already_granted_subset`) + T boundary `status="authorized"` / CM-005 `code="decided"` / `confirming`
  const isAlreadyGranted = (outerRaw === 'already_granted' || innerRaw === 'already_granted' || outerRaw === 'authorized' || outerRaw === 'decided' || outerRaw === 'confirming' || innerRaw === 'authorized' || innerRaw === 'confirming')
    && (outerRaw === '' || outerRaw === 'succeeded' || outerRaw === 'completed' || outerRaw === 'ok' || outerRaw === 'already_granted' || outerRaw === 'authorized' || outerRaw === 'decided' || outerRaw === 'confirming')
  const alreadyGrantedHold = isAlreadyGranted ? holdObjCandidate : undefined

  // If outer envelope says generic "ok" while carrying an explicit async job status inside `result.status`, honor the inner job status.
  const effectiveRaw = (outerRaw === 'ok' && innerRaw && innerRaw !== 'ok') ? innerRaw : (outerRaw || innerRaw)
  const rawTerminalReason = String(raw.terminal_reason ?? inner?.terminal_reason ?? raw.reason ?? '').trim().toLowerCase()

  const base = {
    ...(jobId ? { jobId } : {}),
    ...(receiptId ? { receiptId } : {}),
    ...(batchId ? { batchId } : {}),
    ...(receiptState ? { receiptState } : {}),
    ...(resultRef ? { resultRef } : {}),
    ...(attachedItems ? { attachedItems } : {}),
    ...(proposalId ? { proposalId } : {}),
    ...(f2ProposalId ? { f2ProposalId } : {}),
    ...(requestId ? { requestId } : {}),
    ...(holdRevision !== undefined ? { holdRevision } : {}),
    ...(alreadyGrantedHold ? { alreadyGrantedHold } : {}),
    ...(errorCode ? { errorCode } : {}),
    ...(errorMessage ? { errorMessage } : {}),
  }

  if (effectiveRaw === 'pending_approval') {
    // 1.4.6 RC2 Item ③: Distinguish file-upload approval (`proposal_id`, pollable via original `operation_id`,
    // `stopPolling=false, inProgress=true`) from machine-auth approval (`request_id`, `stopPolling=true, inProgress=false`).
    if (isUploadProposalPending && !requestId) {
      return {
        status: 'pending_approval',
        approvalKind: 'upload_proposal',
        stopPolling: false,
        inProgress: true,
        retryAfterMs: retryAfterMs ?? 500,
        reason: reasonStr ?? 'large_file_approval_required',
        displayMessage: String(raw.message ?? '').trim() || UPLOAD_PROMPT_LARGE_FILE_PENDING,
        ...base,
      }
    }
    return {
      status: 'pending_approval',
      approvalKind: 'machine_auth',
      stopPolling: true,
      inProgress: false,
      ...(reasonStr ? { reason: reasonStr } : {}),
      ...base,
    }
  }
  if (effectiveRaw === 'queued' || effectiveRaw === 'accepted') {
    return {
      status: 'queued',
      stopPolling: false,
      inProgress: true,
      retryAfterMs: retryAfterMs ?? 500,
      ...(reasonStr ? { reason: reasonStr } : {}),
      ...(isUploadTool ? { displayMessage: UPLOAD_PROMPT_VERIFYING } : {}),
      ...base,
    }
  }
  if (effectiveRaw === 'running' || effectiveRaw === 'in_progress' || effectiveRaw === 'confirming') {
    return {
      status: 'running',
      stopPolling: false,
      inProgress: true,
      retryAfterMs: retryAfterMs ?? 500,
      ...(reasonStr || effectiveRaw === 'confirming' ? { reason: reasonStr ?? 'confirming' } : {}),
      ...(isUploadTool ? { displayMessage: UPLOAD_PROMPT_VERIFYING } : {}),
      ...base,
    }
  }
  if (effectiveRaw === 'cancelled' || effectiveRaw === 'canceled') {
    return { status: 'failed', stopPolling: true, inProgress: false, terminalReason: 'cancelled', reason: reasonStr ?? 'cancelled', ...base }
  }
  if (effectiveRaw === 'expired') {
    return { status: 'failed', stopPolling: true, inProgress: false, terminalReason: 'expired', reason: reasonStr ?? 'expired', ...base }
  }
  if (effectiveRaw === 'failed' || isMaterialConfirmRequired) {
    if (isMaterialConfirmRequired) {
      return {
        status: 'failed',
        stopPolling: true,
        inProgress: false,
        terminalReason: 'failed',
        reason: 'material_confirmation_required',
        needsMaterialConfirmation: true,
        displayMessage: UPLOAD_PROMPT_CONFIRM_REQUIRED,
        ...base,
        errorCode: 'material_confirmation_required',
        errorMessage: errorMessage ?? UPLOAD_PROMPT_CONFIRM_REQUIRED,
      }
    }
    const tr: OperationTerminalReason = rawTerminalReason === 'cancelled' || rawTerminalReason === 'canceled'
      ? 'cancelled'
      : rawTerminalReason === 'expired' || rawTerminalReason === 'proposal_expired' || rawTerminalReason === 'scope_expired'
        ? 'expired'
        : 'failed'
    return { status: 'failed', stopPolling: true, inProgress: false, terminalReason: tr, ...(reasonStr ? { reason: reasonStr } : {}), ...base }
  }
  if (effectiveRaw === 'unavailable') {
    return { status: 'unavailable', stopPolling: true, inProgress: false, ...(reasonStr ? { reason: reasonStr } : {}), ...base }
  }
  if (effectiveRaw === 'unknown' || effectiveRaw === 'reconcile_required' || raw.reconcile_required === true) {
    return {
      status: 'unknown',
      stopPolling: false,
      inProgress: true,
      retryAfterMs: retryAfterMs ?? 500,
      reason: reasonStr ?? (effectiveRaw === 'reconcile_required' ? 'reconcile_required' : 'unconfirmed_response'),
      ...(isUploadTool ? { displayMessage: UPLOAD_PROMPT_VERIFYING } : {}),
      ...base,
    }
  }
  if (effectiveRaw === 'completed' || effectiveRaw === 'succeeded' || effectiveRaw === 'done' || effectiveRaw === 'ok' || effectiveRaw === 'already_granted' || effectiveRaw === 'authorized' || effectiveRaw === 'decided') {
    // A06 / 21-05 §8: Machine upload jobs (`upload.files`, `upload.flow`, `result.upload`, etc.) MUST obtain a real
    // attached receipt with an independent `receipt_id` (NOT empty, NOT equal to `batch_id` or `job_id`, NOT `receipt: null`,
    // and NOT `receipt.state !== 'attached'`). Only `batch_id` / only `result_ref` / missing receipt -> `unknown`!
    if (isUploadTool) {
      const receiptIdMissingOrMirrored = !receiptId
        || (Boolean(batchId) && receiptId === batchId)
        || (Boolean(jobId) && receiptId === jobId)
      const receiptNotAttached = (hasReceiptKey && !receiptObj)
        || (Boolean(receiptObj) && (
          (Boolean(receiptState) && receiptState !== 'attached')
          || ('receipt_id' in receiptObj! && !String(receiptObj!.receipt_id ?? '').trim())
        ))
      if (receiptIdMissingOrMirrored || receiptNotAttached) {
        return {
          status: 'unknown',
          stopPolling: false,
          inProgress: true,
          retryAfterMs: retryAfterMs ?? 500,
          reason: 'missing_upload_receipt',
          displayMessage: UPLOAD_PROMPT_VERIFYING,
          ...base,
          errorCode: errorCode ?? 'missing_upload_receipt',
          errorMessage: errorMessage ?? `${UPLOAD_PROMPT_VERIFYING}（尚未取得最终落单回执及独立 receipt_id，不得报成功）`,
        }
      }
      return {
        status: 'succeeded',
        stopPolling: true,
        inProgress: false,
        ...(reasonStr ? { reason: reasonStr } : {}),
        displayMessage: formatUploadSuccessDisplayMessage({ receiptId, batchId, attachedItems }),
        ...base,
      }
    }
    if (opts.source === 'machine' && CAPTURE_PROOF_REQUIRED_PATTERN.test(opts.tool) && !resultRef && !receiptId && raw.result === undefined) {
      return {
        status: 'unknown',
        stopPolling: false,
        inProgress: true,
        retryAfterMs: retryAfterMs ?? 500,
        reason: 'missing_capture_result',
        ...base,
        errorCode: errorCode ?? 'missing_capture_result',
        errorMessage: errorMessage ?? '截图作业尚未取得 result_ref 或结果数据，维持待核状态',
      }
    }
    // Generic `ok` envelope with a `job_id` and no explicit completion status must NOT be promoted to `succeeded`
    if (effectiveRaw === 'ok' && jobId && !receiptId && !resultRef) {
      return {
        status: 'unknown',
        stopPolling: false,
        inProgress: true,
        retryAfterMs: retryAfterMs ?? 500,
        reason: reasonStr ?? 'unconfirmed_response',
        ...base,
      }
    }
    return { status: 'succeeded', stopPolling: true, inProgress: false, ...(reasonStr ? { reason: reasonStr } : {}), ...base }
  }

  // T `ops_reply_progress` returns `{ ok: true, chat_posted, progress_updated, throttled, non_terminal: true }` without a `status` field.
  if (
    opts.tool === 'ops_reply_progress'
    && raw.ok === true
    && (raw.chat_posted !== undefined || raw.throttled !== undefined || raw.progress_updated !== undefined)
  ) {
    return { status: 'succeeded', stopPolling: true, inProgress: false, ...(reasonStr ? { reason: reasonStr } : {}), ...base }
  }

  // Missing or unrecognized status (including `{"ok":true}` without status or bare `job_id`): mark `unknown`!
  return {
    status: 'unknown',
    stopPolling: false,
    inProgress: true,
    retryAfterMs: retryAfterMs ?? 500,
    reason: reasonStr ?? 'unconfirmed_response',
    ...(isUploadTool ? { displayMessage: UPLOAD_PROMPT_VERIFYING } : {}),
    ...base,
  }
}

export interface CachedInstanceCatalog {
  revision: string
  items: AgentMcpCatalogRelease[]
  holdId: string | null
  holdRevision?: number
  /** Authoritative `machine_readiness` synchronized together with this catalog snapshot. */
  machineReadiness?: string
  /** True when authoritative grant/readiness verification with T failed while catalog diverged (fail-closed sync_pending). */
  grantSyncPending?: boolean
  fetchedAt: string
}

export interface EnqueueTaskResult {
  enqueued: boolean
  duplicate: boolean
  /** Present when an existing inbox item is still in a recoverable pre-dispatched state (`inbox`/`queued`/`claimed`). */
  recoverablePending?: PersistedTaskQueueItem
  item: PersistedTaskQueueItem
}

export interface BeginTaskResult {
  alreadyStarted: boolean
  taskRef: string
  taskRevision: number
  context: Record<string, unknown>
  /** Exact triggering message matched by `anchor_message.msg_id === trigger_message_id` or paginated `messages[]` (21-07). */
  triggerMessage?: Record<string, unknown>
  triggerMessageId?: string
  /** Continuation metadata from `get_task` & `get_context` (21-03 / 21-07). */
  parentTaskRef?: string
  sourceRequestId?: string
  machineAuth?: Record<string, unknown>
  /** Authoritative `wakeup_guidance` propagated from M/T (`/events` / `get_task` / `get_context`, CM-042). */
  wakeupGuidance?: string
  /** Structured `software_job` payload for `trigger_reason === 'software_job_finished'` (CM-042). */
  softwareJob?: Record<string, unknown>
  /** Incremental messages fetched during this turn's paginated `get_context` call(s). */
  deltaMessages: Array<Record<string, unknown>>
  /** Number of `get_context` pages loaded on this turn. */
  pagesLoaded: number
  /** Normalized cursor to commit ONLY AFTER executor durably confirms handoff (`"51"`, `"61"`, etc.). */
  nextCursor?: string
  catalog: CachedInstanceCatalog
  currentHold: PersistedMachineHold | null
}

interface FinishedTaskRecord {
  outcome: 'done' | 'waiting_approval' | 'failed'
  requestId?: string
  receipt: Record<string, unknown>
}

/** Manages per-instance v1.1 / v1.2 MCP task queues, dynamic catalogs, hold snapshots, and operation receipts. */
export class WorkerMcpSessionManager {
  private readonly catalogByInstance = new Map<string, CachedInstanceCatalog>()
  private readonly describedByInstance = new Map<string, Map<string, AgentMcpDescribeResult>>()
  private readonly cursorByInstance = new Map<string, string>()
  private readonly startedTasksByInstance = new Map<string, Set<string>>()
  private readonly finishedTasksByInstance = new Map<string, Map<string, FinishedTaskRecord>>()
  private readonly inFlightLookups = new Map<string, Promise<AgentMcpLookupOperationResult>>()
  private readonly inFlightLocalProposals = new Map<string, Promise<PersistedLocalUploadProposal | undefined>>()

  constructor(
    private readonly store: Pick<Store, 'get' | 'set' | 'delete' | 'atomic'>,
    private readonly leases: WorkerLeaseManager,
  ) {
    if (typeof leases.onInstanceRekeyed === 'function') {
      leases.onInstanceRekeyed((oldKey, newKey) => this.rekeyInstance(oldKey, newKey))
    }
  }

  /** Synchronizes in-memory MCP state when a placeholder/legacy `instanceKey` transitions to a server-bound key. */
  rekeyInstance(oldKey: string, newKey: string): void {
    if (!oldKey || !newKey || oldKey === newKey) return
    // Always discard cached catalog & described schemas from the old placeholder key so fresh catalog is fetched under newKey
    this.catalogByInstance.delete(oldKey)
    this.describedByInstance.delete(oldKey)

    const oldCursor = this.cursorByInstance.get(oldKey)
    if (oldCursor !== undefined) {
      if (!this.cursorByInstance.has(newKey)) this.cursorByInstance.set(newKey, oldCursor)
      this.cursorByInstance.delete(oldKey)
    }

    const oldStarted = this.startedTasksByInstance.get(oldKey)
    if (oldStarted) {
      const target = this.startedTasksByInstance.get(newKey) ?? new Set<string>()
      for (const taskKey of oldStarted) target.add(taskKey)
      this.startedTasksByInstance.set(newKey, target)
      this.startedTasksByInstance.delete(oldKey)
    }

    const oldFinished = this.finishedTasksByInstance.get(oldKey)
    if (oldFinished) {
      const target = this.finishedTasksByInstance.get(newKey) ?? new Map<string, FinishedTaskRecord>()
      for (const [taskKey, rec] of oldFinished) {
        if (!target.has(taskKey)) target.set(taskKey, rec)
      }
      this.finishedTasksByInstance.set(newKey, target)
      this.finishedTasksByInstance.delete(oldKey)
    }

    const oldPrefix = `${oldKey}|`
    for (const [k, p] of [...this.inFlightLookups.entries()]) {
      if (k.startsWith(oldPrefix)) {
        const nextK = `${newKey}|${k.slice(oldPrefix.length)}`
        if (!this.inFlightLookups.has(nextK)) this.inFlightLookups.set(nextK, p)
        this.inFlightLookups.delete(k)
      }
    }
    for (const [k, p] of [...this.inFlightLocalProposals.entries()]) {
      if (k.startsWith(oldPrefix)) {
        const nextK = `${newKey}|${k.slice(oldPrefix.length)}`
        if (!this.inFlightLocalProposals.has(nextK)) this.inFlightLocalProposals.set(nextK, p)
        this.inFlightLocalProposals.delete(k)
      }
    }
  }

  /** Filters raw Center catalog items per v1.1 security & role boundaries. */
  filterCatalogItems(
    lease: PersistedWorkerLease,
    rawItems: ReadonlyArray<AgentMcpCatalogRelease>,
  ): AgentMcpCatalogRelease[] {
    const out: AgentMcpCatalogRelease[] = []
    for (const item of rawItems) {
      if (!item || !item.release_id || !Array.isArray(item.tools)) continue
      // Workers NEVER inherit personal forms or private Dot
      if (item.source === 'forms') continue
      // kb_summary mode is strictly read-only closure summary: NO machine, market, or trial extensions
      // CM-016: allow read-only `ops_ai_schedules_list` while strictly stripping write `ops_ai_schedule_create/update/delete`.
      if (lease.workerRole === 'kb_summary') {
        if (!isOrderCatalogSource(item.source)) continue
        const safeTools = item.tools.filter(
          t => t === 'ops_get_work_order'
            || t === 'ops_download_file'
            || t === 'ops_report_work'
            || t === 'ops_submit_knowledge_summary'
            || t === 'ops_archive_context'
            || t === 'ops_archive_worker_context'
            || t === 'ops_get_worker_context'
            || t === 'ops_ai_schedules_list',
        )
        if (!safeTools.length) continue
        out.push({ ...item, tools: safeTools })
        continue
      }
      // Market extensions MUST NOT occupy reserved native/order/machine tool names
      if (item.source === 'market') {
        const cleanTools = item.tools.filter(t => !isReservedToolName(t))
        if (!cleanTools.length) continue
        out.push({ ...item, tools: cleanTools })
        continue
      }
      // Machine items are only valid when an active hold exists on this instance
      if (item.source === 'machine' && !lease.activeHold) continue
      out.push({ ...item, tools: [...item.tools] })
    }
    return out
  }

  /** Immediately discards cached catalog & described schemas for ONE exact Worker instance. */
  invalidateInstance(instanceKey: string, opts: { clearCursor?: boolean; clearOperations?: boolean } = {}): void {
    this.catalogByInstance.delete(instanceKey)
    this.describedByInstance.delete(instanceKey)
    if (opts.clearCursor) {
      this.cursorByInstance.delete(instanceKey)
      this.store.delete(KV.ops.contextCursorByInstance(instanceKey))
    }
    if (opts.clearOperations) this.store.delete(KV.ops.operationsByInstance(instanceKey))
    const current = this.leases.getByInstanceKey(instanceKey)
    if (current && current.catalogRevision !== undefined) {
      this.leases.updateControlStateByKey(instanceKey, { catalogRevision: undefined })
    }
  }

  getContextCursor(instanceKey: string): string | undefined {
    const cached = this.cursorByInstance.get(instanceKey)
    if (cached) return cached
    const persisted = normalizeContextCursor(this.store.get(KV.ops.contextCursorByInstance(instanceKey)))
    if (persisted) this.cursorByInstance.set(instanceKey, persisted)
    return persisted
  }

  setContextCursor(instanceKey: string, cursor: string | number | undefined): void {
    const norm = normalizeContextCursor(cursor)
    if (!norm) return
    this.cursorByInstance.set(instanceKey, norm)
    this.store.set(KV.ops.contextCursorByInstance(instanceKey), norm)
  }

  /** Freezes & wipes executable catalog and pending queue when an instance terminates or is disabled. */
  terminateInstance(instanceKey: string): void {
    this.invalidateInstance(instanceKey, { clearCursor: true })
    this.startedTasksByInstance.delete(instanceKey)
    this.store.delete(KV.ops.taskInboxByInstance(instanceKey))
  }

  getCachedCatalog(instanceKey: string): CachedInstanceCatalog | undefined {
    return this.catalogByInstance.get(instanceKey)
  }

  getTaskInbox(instanceKey: string): PersistedTaskQueueItem[] {
    return this.store.get(KV.ops.taskInboxByInstance(instanceKey)) ?? []
  }

  /** Lists inbox tasks still awaiting claim or executor delivery (`inbox`, `queued`, `claimed`), ordered by `deliverySeq` when present. */
  listPendingInboxTasks(instanceKey: string): PersistedTaskQueueItem[] {
    const items = this.getTaskInbox(instanceKey).filter(
      item => item.state === 'inbox' || item.state === 'queued' || item.state === 'claimed',
    )
    return items.sort((a, b) => {
      if (a.deliverySeq !== undefined && b.deliverySeq !== undefined && a.deliverySeq !== b.deliverySeq) {
        return a.deliverySeq - b.deliverySeq
      }
      return 0
    })
  }

  getInboxTask(instanceKey: string, taskRef: string, taskRevision: number): PersistedTaskQueueItem | undefined {
    return this.getTaskInbox(instanceKey).find(item => item.taskRef === taskRef && item.taskRevision === taskRevision)
  }

  /** Updates an inbox task's lifecycle state and metadata (3-stage accounting: inbox -> claimed -> dispatched). */
  updateInboxTask(
    instanceKey: string,
    taskRef: string,
    taskRevision: number,
    patch: Partial<Pick<
      PersistedTaskQueueItem,
      'state' | 'claimedAt' | 'dispatchedAt' | 'executorTriggerId' | 'pendingContextCursor' | 'unavailableReason' | 'lastAttemptAt' | 'lastError'
    >>,
  ): void {
    const inbox = this.getTaskInbox(instanceKey)
    let changed = false
    const next = inbox.map(item => {
      if (item.taskRef === taskRef && item.taskRevision === taskRevision) {
        changed = true
        return { ...item, ...patch }
      }
      return item
    })
    if (changed) this.store.set(KV.ops.taskInboxByInstance(instanceKey), next)
  }

  /** Moves `deferred` tasks back to `inbox` on `work.resumed` so Center `get_task -> claim_task` re-verifies them (21-03). */
  requeueDeferredTasks(instanceKey: string, runId?: string): number {
    const inbox = this.getTaskInbox(instanceKey)
    let moved = 0
    const next = inbox.map(item => {
      if (item.state === 'deferred' && (!runId || !item.runId || item.runId === runId)) {
        moved++
        return { ...item, state: 'inbox' as const, lastError: undefined }
      }
      return item
    })
    if (moved > 0) this.store.set(KV.ops.taskInboxByInstance(instanceKey), next)
    return moved
  }

  getOperations(instanceKey: string): Record<string, PersistedOperationRecord> {
    return this.store.get(KV.ops.operationsByInstance(instanceKey)) ?? {}
  }

  getOperationRecord(instanceKey: string, operationId: string): PersistedOperationRecord | undefined {
    return this.getOperations(instanceKey)[operationId]
  }

  /**
   * Startup / restart recovery parser (P0-04):
   * - Converts interrupted `in_flight` records (process restarted after submit) to `unknown`.
   * - Converts any malformed historical record carrying a `jobId` without a reliable terminal status to `unknown`.
   * - NEVER promotes ambiguous records to `succeeded` and NEVER re-executes writes.
   */
  recoverOperationsOnStartup(instanceKey: string): PersistedOperationRecord[] {
    const all = this.getOperations(instanceKey)
    let changed = false
    const next: Record<string, PersistedOperationRecord> = {}
    const pending: PersistedOperationRecord[] = []
    for (const [opId, rec] of Object.entries(all)) {
      let updated = rec
      if (rec.status === 'in_flight') {
        updated = {
          ...rec,
          status: 'unknown',
          errorCode: rec.errorCode ?? 'restarted_in_flight_unknown',
          updatedAt: new Date().toISOString(),
        }
        changed = true
      } else if (
        rec.jobId
        && rec.status !== 'queued'
        && rec.status !== 'running'
        && rec.status !== 'succeeded'
        && rec.status !== 'failed'
        && rec.status !== 'unknown'
        && rec.status !== 'unavailable'
        && rec.status !== 'pending_approval'
      ) {
        updated = { ...rec, status: 'unknown', updatedAt: new Date().toISOString() }
        changed = true
      } else if (
        rec.status === 'succeeded'
        && rec.source === 'machine'
        && isMachineUploadTool(rec.tool)
        && (
          !rec.receiptId
          || (Boolean(rec.batchId) && rec.receiptId === rec.batchId)
          || (Boolean(rec.jobId) && rec.receiptId === rec.jobId)
          || (Boolean(rec.receiptState) && rec.receiptState !== 'attached')
        )
      ) {
        updated = {
          ...rec,
          status: 'unknown',
          stopPolling: false,
          inProgress: true,
          reason: 'missing_upload_receipt',
          errorCode: 'missing_upload_receipt',
          displayMessage: UPLOAD_PROMPT_VERIFYING,
          updatedAt: new Date().toISOString(),
        }
        changed = true
      }
      next[opId] = updated
      if (
        updated.status === 'queued'
        || updated.status === 'running'
        || updated.status === 'unknown'
        || isPollableUploadApproval(updated)
      ) {
        pending.push(updated)
      }
    }
    if (changed) this.store.set(KV.ops.operationsByInstance(instanceKey), next)
    // Also convert any interrupted `uploading` local >4 GiB proposals to `unknown` on startup!
    this.recoverLocalUploadProposalsOnStartup(instanceKey)
    return pending
  }

  /** Returns true while a background upload for `(instanceKey, proposalId)` is currently running. */
  isLocalProposalInFlight(instanceKey: string, proposalId: string): boolean {
    return this.inFlightLocalProposals.has(`${instanceKey}|${proposalId.trim()}`)
  }

  /**
   * Startup / restart recovery for persisted local >4 GiB upload proposals:
   * - Converts interrupted `uploading` records (process restarted mid-upload) to `unknown` so reconciliation
   *   checks server proposal & attached batches BEFORE ever risking a duplicate upload.
   * - Returns all non-terminal (`pending_approval` / `unknown`) local upload proposals for `instanceKey`.
   */
  recoverLocalUploadProposalsOnStartup(instanceKey: string): PersistedLocalUploadProposal[] {
    const all = this.leases.getLocalUploadProposals(instanceKey)
    const pending: PersistedLocalUploadProposal[] = []
    for (const [pid, rec] of Object.entries(all)) {
      let updated = rec
      if (rec.status === 'uploading' && !this.isLocalProposalInFlight(instanceKey, pid)) {
        updated = {
          ...rec,
          status: 'unknown',
          reason: rec.reason ?? 'restarted_uploading_unknown',
          updatedAt: new Date().toISOString(),
        }
        this.leases.saveLocalUploadProposal(instanceKey, updated)
      }
      if (updated.status === 'pending_approval' || updated.status === 'unknown') {
        pending.push(updated)
      }
    }
    return pending
  }

  /**
   * Pure host-side reconciliation for persisted local >4 GiB upload proposals (`ops_upload_artifact`):
   * - Uses ONLY the current active scoped Worker token to query read-only `GET /v3/work-orders/{wo_id}/upload-proposals`.
   * - `rejected` / `expired` / `invalidated`: converges locally immediately with 0 bytes transferred and stops waiting.
   * - `approved`: verifies remote/local `(size, sha256)` against the frozen snapshot, then automatically uploads
   *   with the SAME `proposal_id` and original upload options — deduplicated per `(instanceKey, proposalId)` with ZERO model wake.
   * - Only marks `succeeded` after receiving a real attached `batch_id` (from `completeChunkUpload`, `consumed_batch_id`, or `work_order_files`).
   * - Missing from recent-50 list: preserves `pending_approval` / `unknown` without guessing approved or rejected,
   *   except auto-converging untouched >24h zombie `pending_approval`/`uploading` proposals to `expired` (`stale_local_proposal_expired`).
   */
  async reconcilePendingLocalUploadProposals(
    instanceKey: string,
    signal?: AbortSignal,
  ): Promise<{ checked: number; uploaded: number; terminal: number; pending: number; records: PersistedLocalUploadProposal[] }> {
    const pendingList = this.recoverLocalUploadProposalsOnStartup(instanceKey)
    if (pendingList.length === 0) {
      return { checked: 0, uploaded: 0, terminal: 0, pending: 0, records: [] }
    }
    const lease = this.leases.getByInstanceKey(instanceKey)
    if (
      !lease
      || !lease.workerToken
      || !lease.runId
      || lease.workerRole !== 'worker'
      || lease.status !== 'active'
      || lease.adminOverrideStopped
    ) {
      return { checked: 0, uploaded: 0, terminal: 0, pending: pendingList.length, records: pendingList }
    }

    const client = this.leases.clientForInstance(instanceKey)
    let rawProposals: Array<Record<string, unknown>> = []
    try {
      const listRes = await client.listUploadProposals(lease.woId, signal)
      rawProposals = Array.isArray(listRes.proposals)
        ? listRes.proposals
        : (Array.isArray(listRes.data?.proposals) ? listRes.data.proposals : [])
    } catch {
      return { checked: pendingList.length, uploaded: 0, terminal: 0, pending: pendingList.length, records: pendingList }
    }

    const byId = new Map<string, Record<string, unknown>>()
    for (const row of rawProposals) {
      if (!row || typeof row !== 'object') continue
      const pid = String(row.proposal_id ?? '').trim()
      if (!pid) continue
      const rowWo = String(row.work_order_id ?? '').trim()
      if (rowWo && rowWo !== lease.woId) continue
      const sourceKind = String(row.source_kind ?? '').trim().toLowerCase()
      if (sourceKind && sourceKind !== 'agent_local') continue
      const rowActor = String(row.actor_id ?? '').trim()
      if (rowActor && rowActor !== lease.workerActorId) continue
      byId.set(pid, row)
    }

    let cachedOrderBatches: Array<Record<string, unknown>> | undefined
    const findAttachedBatch = async (rec: PersistedLocalUploadProposal): Promise<string | undefined> => {
      if (cachedOrderBatches === undefined) {
        try {
          const detail = await client.getWorkOrder(lease.woId, 0, signal)
          const woObj = detail.work_order && typeof detail.work_order === 'object'
            ? (detail.work_order as Record<string, unknown>)
            : undefined
          const rawBatches = detail.file_batches ?? woObj?.file_batches ?? detail.files
          cachedOrderBatches = Array.isArray(rawBatches)
            ? rawBatches.filter((x): x is Record<string, unknown> => Boolean(x && typeof x === 'object'))
            : []
        } catch {
          cachedOrderBatches = []
        }
      }
      const wantSha = rec.sha256.trim().toLowerCase()
      const matched = cachedOrderBatches.find(b => {
        const bSha = String(b.sha256 ?? '').trim().toLowerCase()
        const bBytes = Number(b.total_bytes ?? b.size_bytes ?? 0)
        const bRun = String(b.source_run_id ?? '').trim()
        if (!bSha || bSha !== wantSha) return false
        if (bBytes !== rec.totalBytes) return false
        if (bRun && rec.runId && bRun !== rec.runId) return false
        return Boolean(String(b.batch_id ?? '').trim())
      })
      return matched ? String(matched.batch_id ?? '').trim() || undefined : undefined
    }

    let checked = 0
    let uploaded = 0
    let terminal = 0
    let stillPending = 0
    const updatedRecords: PersistedLocalUploadProposal[] = []

    const isTerminal = (st: PersistedLocalUploadProposal['status']) =>
      st === 'succeeded' || st === 'rejected' || st === 'expired' || st === 'invalidated' || st === 'consumed'

    for (const rec of pendingList) {
      checked++
      const lockKey = `${instanceKey}|${rec.proposalId}`
      const existingFlight = this.inFlightLocalProposals.get(lockKey)
      if (existingFlight) {
        const awaited = (await existingFlight.catch(() => undefined)) ?? this.leases.getLocalUploadProposal(instanceKey, rec.proposalId) ?? rec
        updatedRecords.push(awaited)
        if (isTerminal(awaited.status)) terminal++
        else stillPending++
        continue
      }

      let didUpload = false
      const runOne = (async (): Promise<PersistedLocalUploadProposal | undefined> => {
        const current = this.leases.getLocalUploadProposal(instanceKey, rec.proposalId) ?? rec
        if (isTerminal(current.status)) return current

        const remote = byId.get(current.proposalId)
        const nowIso = new Date().toISOString()
        const updatedMs = Date.parse(current.updatedAt ?? '')
        const ZOMBIE_LOCAL_PROPOSAL_TTL_MS = 24 * 60 * 60_000
        if (!remote) {
          // Proposal absent from recent-50 list: NEVER guess approved/rejected!
          // If `unknown` after an interrupted upload, check attached work-order batches before staying `unknown`.
          if (current.status === 'unknown') {
            const attachedBatchId = await findAttachedBatch(current)
            if (attachedBatchId) {
              const doneRec: PersistedLocalUploadProposal = {
                ...current,
                status: 'succeeded',
                batchId: attachedBatchId,
                reason: undefined,
                lastError: undefined,
                updatedAt: nowIso,
              }
              this.leases.saveLocalUploadProposal(instanceKey, doneRec)
              return doneRec
            }
          }
          // Auto-converge zombie proposals absent from T and untouched for >24h so they never poison future idle reconciliation.
          if (
            (current.status === 'pending_approval' || current.status === 'uploading')
            && Number.isFinite(updatedMs)
            && Date.now() - updatedMs >= ZOMBIE_LOCAL_PROPOSAL_TTL_MS
          ) {
            const expiredRec: PersistedLocalUploadProposal = {
              ...current,
              status: 'expired',
              reason: 'stale_local_proposal_expired',
              updatedAt: nowIso,
            }
            this.leases.saveLocalUploadProposal(instanceKey, expiredRec)
            return expiredRec
          }
          return current
        }

        const remoteStatus = String(remote.status ?? '').trim().toLowerCase()
        const decisionNote = String(remote.decision_note ?? '').trim()
        const consumedBatchId = String(remote.consumed_batch_id ?? '').trim()
        const consumedUploadId = String(remote.consumed_upload_id ?? '').trim()
        const remoteRunId = String(remote.run_id ?? '').trim()

        if (remoteStatus === 'pending_approval') {
          return current
        }
        if (remoteStatus === 'rejected') {
          const nextRec: PersistedLocalUploadProposal = {
            ...current,
            status: 'rejected',
            reason: decisionNote || 'engineer_rejected_large_file',
            updatedAt: nowIso,
          }
          this.leases.saveLocalUploadProposal(instanceKey, nextRec)
          return nextRec
        }
        if (remoteStatus === 'expired') {
          const nextRec: PersistedLocalUploadProposal = {
            ...current,
            status: 'expired',
            reason: decisionNote || 'proposal_expired',
            updatedAt: nowIso,
          }
          this.leases.saveLocalUploadProposal(instanceKey, nextRec)
          return nextRec
        }
        if (remoteStatus === 'invalidated') {
          const nextRec: PersistedLocalUploadProposal = {
            ...current,
            status: 'invalidated',
            reason: decisionNote || 'proposal_invalidated',
            updatedAt: nowIso,
          }
          this.leases.saveLocalUploadProposal(instanceKey, nextRec)
          return nextRec
        }
        if (remoteStatus === 'consumed') {
          const attachedBatchId = consumedBatchId || await findAttachedBatch(current)
          if (attachedBatchId) {
            const doneRec: PersistedLocalUploadProposal = {
              ...current,
              status: 'succeeded',
              batchId: attachedBatchId,
              ...(consumedUploadId || current.uploadId ? { uploadId: consumedUploadId || current.uploadId } : {}),
              reason: undefined,
              lastError: undefined,
              updatedAt: nowIso,
            }
            this.leases.saveLocalUploadProposal(instanceKey, doneRec)
            return doneRec
          }
          const consumedRec: PersistedLocalUploadProposal = {
            ...current,
            status: 'consumed',
            reason: 'proposal_already_consumed',
            ...(consumedUploadId || current.uploadId ? { uploadId: consumedUploadId || current.uploadId } : {}),
            updatedAt: nowIso,
          }
          this.leases.saveLocalUploadProposal(instanceKey, consumedRec)
          return consumedRec
        }
        if (remoteStatus !== 'approved') {
          return current
        }

        // Approved! Verify run ownership, remote proposal items, and frozen local file before uploading!
        const freshLease = this.leases.getByInstanceKey(instanceKey)
        if (!freshLease || freshLease.status !== 'active' || freshLease.adminOverrideStopped || !freshLease.workerToken) {
          return current
        }
        if ((remoteRunId && remoteRunId !== freshLease.runId) || (current.runId && current.runId !== freshLease.runId)) {
          const invRec: PersistedLocalUploadProposal = {
            ...current,
            status: 'invalidated',
            reason: 'run_mismatch',
            updatedAt: nowIso,
          }
          this.leases.saveLocalUploadProposal(instanceKey, invRec)
          return invRec
        }
        if (current.status === 'unknown') {
          const attachedBatchId = await findAttachedBatch(current)
          if (attachedBatchId) {
            const doneRec: PersistedLocalUploadProposal = {
              ...current,
              status: 'succeeded',
              batchId: attachedBatchId,
              reason: undefined,
              lastError: undefined,
              updatedAt: nowIso,
            }
            this.leases.saveLocalUploadProposal(instanceKey, doneRec)
            return doneRec
          }
        }
        const remoteItems = Array.isArray(remote.items) ? (remote.items as Array<Record<string, unknown>>) : []
        const item0 = remoteItems[0]
        if (item0 && typeof item0 === 'object') {
          const rSha = String(item0.sha256 ?? '').trim().toLowerCase()
          const rSize = Number(item0.size ?? item0.size_bytes ?? 0)
          if ((rSha && rSha !== current.sha256.toLowerCase()) || (rSize > 0 && rSize !== current.totalBytes)) {
            const invRec: PersistedLocalUploadProposal = {
              ...current,
              status: 'invalidated',
              reason: 'material_mismatch',
              updatedAt: nowIso,
            }
            this.leases.saveLocalUploadProposal(instanceKey, invRec)
            return invRec
          }
        }

        try {
          const frozen = await freezeAndHashLocalFile(current.filePath)
          if (frozen.size !== current.totalBytes || frozen.sha256 !== current.sha256.toLowerCase()) {
            const invRec: PersistedLocalUploadProposal = {
              ...current,
              status: 'invalidated',
              reason: 'source_changed',
              updatedAt: new Date().toISOString(),
            }
            this.leases.saveLocalUploadProposal(instanceKey, invRec)
            return invRec
          }
        } catch (err) {
          const invRec: PersistedLocalUploadProposal = {
            ...current,
            status: 'invalidated',
            reason: 'source_changed',
            lastError: err instanceof Error ? err.message : String(err),
            updatedAt: new Date().toISOString(),
          }
          this.leases.saveLocalUploadProposal(instanceKey, invRec)
          return invRec
        }

        const uploadingRec: PersistedLocalUploadProposal = {
          ...current,
          status: 'uploading',
          updatedAt: new Date().toISOString(),
        }
        this.leases.saveLocalUploadProposal(instanceKey, uploadingRec)

        try {
          const res = await client.uploadArtifact(
            freshLease.runId,
            current.filePath,
            {
              workOrderId: freshLease.woId,
              proposalId: current.proposalId,
              expectedSha256: current.sha256,
              expectedSizeBytes: current.totalBytes,
              artifactRole: current.artifactRole as OpsArtifactRole | undefined,
              sourceBatchId: current.sourceBatchId,
              compareLabel: current.compareLabel,
              note: current.note,
              category: current.category,
              postToChat: current.postToChat ?? true,
              divisionVersion: freshLease.divisionVersion,
            },
            signal,
          )
          const resStatus = String(res.status ?? '').trim().toLowerCase()
          const completedBatchId = extractCompletedBatchId(res)
          const uploadId = String(res.upload_id ?? '').trim() || current.uploadId
          const doneAt = new Date().toISOString()

          if (res.ok !== false && resStatus !== 'failed' && resStatus !== 'pending_approval' && completedBatchId) {
            didUpload = true
            const doneRec: PersistedLocalUploadProposal = {
              ...current,
              status: 'succeeded',
              batchId: completedBatchId,
              ...(uploadId ? { uploadId } : {}),
              reason: undefined,
              lastError: undefined,
              updatedAt: doneAt,
            }
            this.leases.saveLocalUploadProposal(instanceKey, doneRec)
            return doneRec
          }
          if (resStatus === 'failed') {
            const reason = String(res.reason ?? res.code ?? 'failed').trim().toLowerCase()
            const mapped: PersistedLocalUploadProposal['status'] = reason === 'proposal_rejected' || reason === 'engineer_rejected_large_file'
              ? 'rejected'
              : reason === 'proposal_expired'
                ? 'expired'
                : reason === 'proposal_already_consumed'
                  ? 'consumed'
                  : 'invalidated'
            const failRec: PersistedLocalUploadProposal = {
              ...current,
              status: mapped,
              reason,
              updatedAt: doneAt,
            }
            this.leases.saveLocalUploadProposal(instanceKey, failRec)
            return failRec
          }
          if (resStatus === 'pending_approval') {
            const waitRec: PersistedLocalUploadProposal = { ...current, status: 'pending_approval', updatedAt: doneAt }
            this.leases.saveLocalUploadProposal(instanceKey, waitRec)
            return waitRec
          }
          // Missing real attached `batch_id`: mark `unknown` (NEVER fabricate `succeeded`!)
          const unkRec: PersistedLocalUploadProposal = {
            ...current,
            status: 'unknown',
            reason: 'unconfirmed_upload_result',
            ...(uploadId ? { uploadId } : {}),
            updatedAt: doneAt,
          }
          this.leases.saveLocalUploadProposal(instanceKey, unkRec)
          return unkRec
        } catch (err) {
          const errAt = new Date().toISOString()
          const msg = err instanceof Error ? err.message : String(err)
          if (err instanceof OpsApiError) {
            const code = err.code.toLowerCase()
            if (code === 'source_changed' || code === 'empty_file' || code === 'material_mismatch') {
              const invRec: PersistedLocalUploadProposal = {
                ...current,
                status: 'invalidated',
                reason: code,
                lastError: msg,
                updatedAt: errAt,
              }
              this.leases.saveLocalUploadProposal(instanceKey, invRec)
              return invRec
            }
            if (code === 'control_halted' || code === 'admin_override_stop') {
              const haltedRec: PersistedLocalUploadProposal = {
                ...current,
                status: 'pending_approval',
                lastError: msg,
                updatedAt: errAt,
              }
              this.leases.saveLocalUploadProposal(instanceKey, haltedRec)
              return haltedRec
            }
          }
          const unkRec: PersistedLocalUploadProposal = {
            ...current,
            status: 'unknown',
            reason: 'unconfirmed_upload_result',
            lastError: msg,
            updatedAt: errAt,
          }
          this.leases.saveLocalUploadProposal(instanceKey, unkRec)
          return unkRec
        }
      })()

      this.inFlightLocalProposals.set(lockKey, runOne)
      try {
        const after = (await runOne) ?? this.leases.getLocalUploadProposal(instanceKey, rec.proposalId) ?? rec
        updatedRecords.push(after)
        if (didUpload) uploaded++
        if (isTerminal(after.status)) terminal++
        else stillPending++
      } finally {
        if (this.inFlightLocalProposals.get(lockKey) === runOne) {
          this.inFlightLocalProposals.delete(lockKey)
        }
      }
    }

    return { checked, uploaded, terminal, pending: stillPending, records: updatedRecords }
  }

  /**
   * Pure host-side reconciliation of all `queued` / `running` / `unknown` / upload-`pending_approval` operations
   * AND persisted local >4 GiB upload proposals on `instanceKey` (ZERO model wake!).
   * Queries ONLY `lookup_operation` / `listUploadProposals` against original IDs; stops once terminal.
   */
  async reconcilePendingOperations(
    instanceKey: string,
    signal?: AbortSignal,
  ): Promise<{ checked: number; terminal: number; pending: number; records: PersistedOperationRecord[] }> {
    const pendingList = this.recoverOperationsOnStartup(instanceKey)
    const lease = this.leases.getByInstanceKey(instanceKey)
    // Stop client polling if instance has stopped/revoked/completed or lost credentials (keep pending records intact!)
    if (!lease || !lease.workerToken || lease.status === 'stopped' || lease.status === 'revoked' || lease.status === 'completed') {
      return { checked: 0, terminal: 0, pending: pendingList.length, records: pendingList }
    }
    let checked = 0
    let terminal = 0
    let stillPending = 0
    const updatedRecords: PersistedOperationRecord[] = []
    for (const rec of pendingList) {
      checked++
      try {
        await this.lookupOperation(instanceKey, rec.operationId, { signal, forceRemote: true })
      } catch {
        // Keep current `unknown` / `queued` / `running` / upload `pending_approval` status intact on transient lookup failure
      }
      const after = this.getOperationRecord(instanceKey, rec.operationId) ?? rec
      updatedRecords.push(after)
      if (isTerminalOperationStatus(after.status) || (after.status === 'pending_approval' && !isPollableUploadApproval(after))) terminal++
      else stillPending++
    }
    const localRes = await this.reconcilePendingLocalUploadProposals(instanceKey, signal)
    return {
      checked: checked + localRes.checked,
      terminal: terminal + localRes.terminal,
      pending: stillPending + localRes.pending,
      records: updatedRecords,
    }
  }

  private saveOperation(instanceKey: string, record: PersistedOperationRecord): void {
    const all = { ...this.getOperations(instanceKey), [record.operationId]: record }
    this.store.set(KV.ops.operationsByInstance(instanceKey), all)
  }

  private assertBoundActiveV11Lease(instanceKey: string, actionLabel: string): PersistedWorkerLease {
    const lease = this.leases.getByInstanceKey(instanceKey)
    if (!lease || !lease.workerToken) {
      throw new OpsApiError(401, 'auth_expired', `实例 ${instanceKey} 缺少有效派驻租约，禁止${actionLabel}`)
    }
    if (lease.centerBindStatus === 'bind_failed' || lease.bindingStatus === 'bind_failed') {
      throw new OpsApiError(409, 'bind_failed', `实例 ${lease.woId}（${lease.workerActorId}）中心绑定失败 (bind_failed)，禁止${actionLabel}`)
    }
    if (!isLeaseBindingReady(lease)) {
      throw new OpsApiError(409, 'pending_binding', `实例 ${lease.woId}（${lease.workerActorId}）正在等待中心完成 instance_id 绑定 (${lease.centerBindStatus ?? lease.bindingStatus ?? 'pending_bind'})，禁止自行合成实例标识或提前${actionLabel}`)
    }
    if (lease.adminOverrideStopped) {
      throw new OpsApiError(409, 'admin_override_stop', `管理员已停机，禁止${actionLabel}`)
    }
    if (lease.removedFromOrder) {
      throw new OpsApiError(403, 'agent_must_reinvite', `该 Worker 已被移出工单，禁止${actionLabel}`)
    }
    if (HALTED_STATUSES.has(lease.status)) {
      throw new OpsApiError(409, 'control_halted', `当前实例处于 ${lease.status} 态，已冻结${actionLabel}`)
    }
    if (!lease.runId) {
      throw new OpsApiError(409, 'stale_run', `实例 ${instanceKey} 缺少有效 run_id，禁止${actionLabel}`)
    }
    return lease
  }

  /**
   * Durably persists a verified structured task event into `KV.ops.taskInboxByInstance` BEFORE channel
   * cursors advance, using canonical unique key `(env_scope, instance_id, task_ref, revision)` shared
   * across SSE and master pagination catch-up (21-01).
   * Strictly NEVER proxy-seals another active task when an approval arrives early (21-03 Step 6).
   */
  enqueueTaskEvent(
    instanceKey: string,
    input: {
      eventId: string
      deliveryId?: string
      deliverySeq?: number
      taskRef: string
      taskRevision: number
      triggerReason: string
      actorId: string
      instanceId: string
      runId: string
      workOrderId: string
      parentTaskRef?: string
      sourceRequestId?: string
      requestId?: string
      decision?: 'approved' | 'rejected'
      holdId?: string | null
      holdRevision?: number
      decisionNote?: string
      machineAuth?: Record<string, unknown>
      wakeupGuidance?: string
      softwareJob?: Record<string, unknown>
      senderId?: string
      senderName?: string
      senderType?: string
      text?: string
      seq?: number
      triggerMessageId?: string
      createdAt?: string
      bindingRevision?: number
      runRevision?: number
      leaseRevision?: number
    },
  ): EnqueueTaskResult {
    const lease = this.leases.getByInstanceKey(instanceKey)
    const processed = new Set(this.store.get(KV.ops.processedEventsByInstance(instanceKey)) ?? [])
    const inbox = [...this.getTaskInbox(instanceKey)]

    const envScope = lease?.envScope ?? 'prod'
    const eventDedupKey = input.eventId ? `evt:${input.eventId}` : ''
    const canonicalTaskKey = `task:${envScope}:${input.instanceId}:${input.taskRef}:${input.taskRevision}`
    const legacyTaskDedupKey = `task:${input.taskRef}:${input.taskRevision}`
    const approvalDedupKey = (input.triggerReason === 'machine_auth_approved' || input.triggerReason === 'machine_auth_rejected') && input.requestId
      ? `approval:${input.requestId}:${input.decision ?? input.triggerReason}`
      : ''

    const existingInboxItem = inbox.find(item => item.taskRef === input.taskRef && item.taskRevision === input.taskRevision)
    const duplicate = Boolean(
      existingInboxItem
      || (eventDedupKey && processed.has(eventDedupKey))
      || processed.has(canonicalTaskKey)
      || processed.has(legacyTaskDedupKey)
      || (approvalDedupKey && processed.has(approvalDedupKey)),
    )

    const item: PersistedTaskQueueItem = existingInboxItem ?? {
      eventId: input.eventId,
      ...(input.deliveryId ? { deliveryId: input.deliveryId } : {}),
      ...(input.deliverySeq !== undefined ? { deliverySeq: input.deliverySeq } : {}),
      taskRef: input.taskRef,
      taskRevision: input.taskRevision,
      triggerReason: input.triggerReason,
      actorId: input.actorId,
      instanceId: input.instanceId,
      runId: input.runId,
      workOrderId: input.workOrderId,
      ...(input.parentTaskRef ? { parentTaskRef: input.parentTaskRef } : {}),
      ...(input.sourceRequestId ? { sourceRequestId: input.sourceRequestId } : {}),
      ...(input.requestId ? { requestId: input.requestId } : {}),
      ...(input.decision ? { decision: input.decision } : {}),
      ...(input.holdId !== undefined ? { holdId: input.holdId } : {}),
      ...(input.holdRevision !== undefined ? { holdRevision: input.holdRevision } : {}),
      ...(input.decisionNote ? { decisionNote: input.decisionNote } : {}),
      ...(input.machineAuth ? { machineAuth: input.machineAuth } : {}),
      ...(sanitizeWakeupGuidance(input.wakeupGuidance) ? { wakeupGuidance: sanitizeWakeupGuidance(input.wakeupGuidance) } : {}),
      ...(extractSoftwareJobMeta(input.softwareJob) ? { softwareJob: extractSoftwareJobMeta(input.softwareJob) } : {}),
      ...(input.senderId ? { senderId: input.senderId } : {}),
      ...(input.senderName ? { senderName: input.senderName } : {}),
      ...(input.senderType ? { senderType: input.senderType } : {}),
      ...(input.text ? { text: input.text } : {}),
      ...(input.seq ? { seq: input.seq } : {}),
      ...(input.triggerMessageId ? { triggerMessageId: input.triggerMessageId } : {}),
      ...(input.createdAt ? { createdAt: input.createdAt } : {}),
      ...(input.bindingRevision !== undefined ? { bindingRevision: input.bindingRevision } : {}),
      ...(input.runRevision !== undefined ? { runRevision: input.runRevision } : {}),
      ...(input.leaseRevision !== undefined ? { leaseRevision: input.leaseRevision } : {}),
      enqueuedAt: new Date().toISOString(),
      state: 'inbox',
    }

    if (duplicate) {
      const isPending = existingInboxItem && (existingInboxItem.state === 'inbox' || existingInboxItem.state === 'queued' || existingInboxItem.state === 'claimed')
      return {
        enqueued: false,
        duplicate: true,
        ...(isPending ? { recoverablePending: existingInboxItem } : {}),
        item,
      }
    }

    inbox.push(item)
    if (eventDedupKey) processed.add(eventDedupKey)
    processed.add(canonicalTaskKey)
    processed.add(legacyTaskDedupKey)
    if (approvalDedupKey) processed.add(approvalDedupKey)
    const trimmedProcessed = [...processed].slice(-MAX_PROCESSED_EVENT_HISTORY)

    this.store.atomic(() => {
      this.store.set(KV.ops.taskInboxByInstance(instanceKey), inbox)
      this.store.set(KV.ops.processedEventsByInstance(instanceKey), trimmedProcessed)
    })

    return {
      enqueued: true,
      duplicate: false,
      item,
    }
  }

  /** Checks whether an approval request decision was already handled via structured event (prevents legacy double-handling). */
  hasProcessedApproval(instanceKey: string, requestId: string, decision?: string): boolean {
    if (!requestId) return false
    const processed = this.store.get(KV.ops.processedEventsByInstance(instanceKey)) ?? []
    if (decision && processed.includes(`approval:${requestId}:${decision}`)) return true
    return processed.some(k => k.startsWith(`approval:${requestId}:`))
  }

  /**
   * Executes Step 1 of the v1.1 task protocol: `get_task -> claim_task -> get_context` (with R2-13 pagination).
   * Guarantees:
   * - Separates `inbox` -> `claimed` -> `dispatched` accounting so crash/workspace-delay after `claim_task`
   *   recovers cleanly without double-claiming or double-starting the model.
   * - Normalizes integer & string cursors durably and pages `get_context` on demand to locate `triggerMessageId` / `triggerSeq`.
   * - Reuses cached catalog when `unchanged=true` for the same target; fetches full catalog if uncached.
   */
  async beginTask(
    instanceKey: string,
    opts: {
      taskRef: string
      taskRevision: number
      triggerReason?: string
      triggerMessageId?: string
      triggerSeq?: number
      wakeupGuidance?: string
      softwareJob?: Record<string, unknown>
      forceRefreshCatalog?: boolean
      signal?: AbortSignal
    },
  ): Promise<BeginTaskResult> {
    const lease = this.assertBoundActiveV11Lease(instanceKey, '认领执行任务')
    const taskSig = `${opts.taskRef}:${opts.taskRevision}`
    const inboxItem = this.getInboxTask(instanceKey, opts.taskRef, opts.taskRevision)
    const alreadyDispatched = inboxItem?.state === 'dispatched'
      || inboxItem?.state === 'done'
      || inboxItem?.state === 'waiting_approval'
      || inboxItem?.state === 'absorbed'

    let startedSet = this.startedTasksByInstance.get(instanceKey)
    if (!startedSet) {
      startedSet = new Set()
      this.startedTasksByInstance.set(instanceKey, startedSet)
    }
    if (alreadyDispatched || (startedSet.has(taskSig) && inboxItem?.state !== 'claimed' && lease.activeTaskRef === opts.taskRef && lease.activeTaskRevision === opts.taskRevision)) {
      const cached = this.catalogByInstance.get(instanceKey) ?? {
        revision: lease.catalogRevision ?? '',
        items: [],
        holdId: lease.activeHold?.holdId ?? null,
        holdRevision: lease.holdRevision,
        fetchedAt: new Date().toISOString(),
      }
      return {
        alreadyStarted: true,
        taskRef: opts.taskRef,
        taskRevision: opts.taskRevision,
        context: {},
        deltaMessages: [],
        pagesLoaded: 0,
        nextCursor: this.getContextCursor(instanceKey),
        catalog: cached,
        currentHold: lease.activeHold ?? null,
      }
    }

    const client = this.leases.clientForInstance(instanceKey)
    // 1. get_task (read-only verification before claim)
    const taskInfo = await client.mcpGetTask(
      lease.woId,
      lease.runId,
      { task_ref: opts.taskRef, revision: opts.taskRevision },
      opts.signal,
    )
    const taskState = String(taskInfo.state ?? '').trim().toLowerCase()
    const isTaskDone = taskState === 'done' || taskState === 'completed' || taskState === 'finished'
    if (taskState === 'absorbed') {
      this.markInboxTaskState(instanceKey, opts.taskRef, opts.taskRevision, 'absorbed')
      throw new OpsApiError(410, 'task_expired', `任务 ${opts.taskRef} 已被并入其他执行轮次 (absorbed)`)
    }
    if (taskState === 'cancelled' || taskState === 'canceled' || taskState === 'expired' || isTaskDone || taskState === 'failed') {
      this.markInboxTaskState(instanceKey, opts.taskRef, opts.taskRevision, isTaskDone ? 'done' : taskState === 'failed' ? 'failed' : 'expired')
      throw new OpsApiError(410, 'task_expired', `任务 ${opts.taskRef} 已处于终止态 (${taskState})`)
    }
    if (taskState === 'deferred') {
      this.markInboxTaskState(instanceKey, opts.taskRef, opts.taskRevision, 'deferred')
      throw new OpsApiError(409, 'task_deferred', `任务 ${opts.taskRef} 当前处于延后待放行态 (deferred)，保留待核验`)
    }

    // 2. claim_task (v1.2 Step 6: ALWAYS call claim_task even when get_task.state === 'claimed' to verify same session!)
    await client.mcpClaimTask(
      lease.woId,
      lease.runId,
      { task_ref: opts.taskRef, revision: opts.taskRevision },
      opts.signal,
    )

    startedSet.add(taskSig)
    this.updateInboxTask(instanceKey, opts.taskRef, opts.taskRevision, {
      state: 'claimed',
      claimedAt: inboxItem?.claimedAt ?? new Date().toISOString(),
      lastAttemptAt: new Date().toISOString(),
      unavailableReason: undefined,
      lastError: undefined,
    })

    // Clear stale approval cache on approval continuation so we strictly read newly granted catalog
    const effectiveTriggerReason = String(opts.triggerReason ?? taskInfo.trigger_reason ?? inboxItem?.triggerReason ?? 'direct_mention').trim()
    if (opts.forceRefreshCatalog || effectiveTriggerReason === 'machine_auth_approved') {
      this.invalidateInstance(instanceKey)
    }

    // Resolve trigger message identity & continuation fields from event + Center `get_task` (21-07 & 21-03)
    const taskSourceEvent = taskInfo.source_event && typeof taskInfo.source_event === 'object'
      ? (taskInfo.source_event as Record<string, unknown>)
      : undefined
    let triggerMessageId = String(
      opts.triggerMessageId
      ?? taskInfo.trigger_message_id
      ?? taskInfo.message_id
      ?? taskSourceEvent?.message_id
      ?? taskSourceEvent?.msg_id
      ?? inboxItem?.triggerMessageId
      ?? '',
    ).trim() || undefined
    const triggerSeq = opts.triggerSeq
      ?? optionalPositiveInt(taskInfo.trigger_seq ?? taskInfo.seq ?? taskSourceEvent?.seq ?? inboxItem?.seq)
    let parentTaskRef = String(taskInfo.parent_task_ref ?? inboxItem?.parentTaskRef ?? '').trim() || undefined
    const sourceRequestId = String(taskInfo.source_request_id ?? inboxItem?.sourceRequestId ?? inboxItem?.requestId ?? '').trim() || undefined

    // 3. get_context with unified cursor normalization, exact `anchor_message.msg_id` match & on-demand pagination (21-07)
    // NOTE (Step 5 / §7): Do NOT commit `contextCursorByInstance` inside `beginTask` — return `nextCursor` so
    // the caller commits cursor ONLY AFTER executor durably confirms handoff!
    const cachedCatalog = this.catalogByInstance.get(instanceKey)
    const initialCursor = this.getContextCursor(instanceKey)
    let cursor = initialCursor
    let context: Record<string, unknown> = {}
    const deltaMessages: Array<Record<string, unknown>> = []
    const seenMsgKeys = new Set<string>()
    let triggerMessage: Record<string, unknown> | undefined
    let pagesLoaded = 0

    const extractMsgId = (msg: Record<string, unknown>): string => String(msg.msg_id ?? msg.message_id ?? msg.id ?? '').trim()

    const matchAnchorOrMessage = (page: Record<string, unknown>): void => {
      const pageTrigId = String(page.trigger_message_id ?? '').trim()
      if (!triggerMessageId && pageTrigId) triggerMessageId = pageTrigId

      // Priority 1 (21-07): exact match `anchor_message.msg_id === trigger_message_id`
      const anchor = page.anchor_message && typeof page.anchor_message === 'object'
        ? (page.anchor_message as Record<string, unknown>)
        : undefined
      if (!triggerMessage && anchor) {
        const anchorId = extractMsgId(anchor)
        if (triggerMessageId) {
          if (anchorId && anchorId === triggerMessageId) {
            triggerMessage = anchor
          }
        } else if (anchorId || String(anchor.text ?? anchor.content ?? '').trim()) {
          triggerMessage = anchor
        }
      }

      // Priority 2 (21-07): exact match `messages[].msg_id === trigger_message_id` (legacy seq match only when ID absent)
      const pageMsgs = Array.isArray(page.messages) ? (page.messages as Array<Record<string, unknown>>) : []
      for (const m of pageMsgs) {
        if (!m || typeof m !== 'object') continue
        const mid = extractMsgId(m)
        const mseq = optionalPositiveInt(m.seq)
        const dedup = mid ? `id:${mid}` : (mseq ? `seq:${mseq}` : `idx:${deltaMessages.length}`)
        if (!seenMsgKeys.has(dedup)) {
          seenMsgKeys.add(dedup)
          deltaMessages.push(m)
        }
        if (!triggerMessage) {
          if (triggerMessageId && mid && mid === triggerMessageId) {
            triggerMessage = m
          } else if (!triggerMessageId && triggerSeq !== undefined && mseq !== undefined && mseq === triggerSeq) {
            triggerMessage = m
          }
        }
      }
    }

    while (pagesLoaded < MAX_CONTEXT_PAGES) {
      const prevCursor = cursor
      const page = await client.mcpGetContext(
        lease.woId,
        lease.runId,
        {
          task_ref: opts.taskRef,
          revision: opts.taskRevision,
          ...(cursor ? { known_cursor: cursor } : {}),
          ...(pagesLoaded === 0 && cachedCatalog?.revision ? { known_catalog: cachedCatalog.revision } : {}),
        },
        opts.signal,
      )
      pagesLoaded++
      context = pagesLoaded === 1 ? { ...page } : { ...context, ...page }
      matchAnchorOrMessage(page)

      const pageMsgs = Array.isArray(page.messages) ? (page.messages as Array<Record<string, unknown>>) : []
      let maxPageSeq = 0
      for (const m of pageMsgs) {
        const mseq = m && typeof m === 'object' ? optionalPositiveInt(m.seq) : undefined
        if (mseq && mseq > maxPageSeq) maxPageSeq = mseq
      }

      const rawNextCursor = normalizeContextCursor(page.next_cursor)
        ?? (maxPageSeq > 0 ? String(maxPageSeq) : undefined)
      if (rawNextCursor) {
        cursor = rawNextCursor
      }

      const hasMore = page.has_more === true
      const cursorAdvanced = Boolean(rawNextCursor && rawNextCursor !== prevCursor)
      if (!hasMore || !cursorAdvanced) break
      if ((triggerMessageId || triggerSeq !== undefined) && triggerMessage) break
      if (!triggerMessageId && triggerSeq === undefined && pagesLoaded >= 5) break
    }

    const isBoundaryTask = opts.taskRef.startsWith('task_')
    if ((isBoundaryTask || effectiveTriggerReason === 'software_job_finished') && !triggerMessage && typeof context.text === 'string' && context.text.trim()) {
      triggerMessage = {
        id: String(context.event_ref ?? triggerMessageId ?? opts.taskRef),
        event_ref: String(context.event_ref ?? ''),
        text: context.text,
      }
    }

    // 21-07 Step 6: If legacy `direct_mention` has `trigger_message_id` and BOTH `anchor_message` and `messages[]` missed it,
    // re-fetch task context once without cursor; if STILL missing -> mark pending_verification (`trigger_message_unavailable`)
    // and NEVER advance cursor or guess latest message/title!
    if (!isBoundaryTask && effectiveTriggerReason === 'direct_mention' && triggerMessageId && !triggerMessage) {
      const retryPage = await client.mcpGetContext(
        lease.woId,
        lease.runId,
        {
          task_ref: opts.taskRef,
          revision: opts.taskRevision,
        },
        opts.signal,
      )
      pagesLoaded++
      context = { ...context, ...retryPage }
      matchAnchorOrMessage(retryPage)

      if (!triggerMessage) {
        this.updateInboxTask(instanceKey, opts.taskRef, opts.taskRevision, {
          state: 'pending_verification',
          unavailableReason: 'trigger_message_unavailable',
          lastAttemptAt: new Date().toISOString(),
          lastError: 'trigger_message_unavailable',
        })
        throw new OpsApiError(
          409,
          'trigger_message_unavailable',
          `任务 ${opts.taskRef} 未在 anchor_message 或增量消息中找到触发原帖 (${triggerMessageId})，已保留待核且未推进消息游标`,
          { task_ref: opts.taskRef, trigger_message_id: triggerMessageId },
        )
      }
    }

    if (!parentTaskRef && typeof context.parent_task_ref === 'string' && context.parent_task_ref.trim()) {
      parentTaskRef = context.parent_task_ref.trim()
    }
    const contextMachineAuth = (
      context.machine_auth && typeof context.machine_auth === 'object'
        ? (context.machine_auth as Record<string, unknown>)
        : inboxItem?.machineAuth
    )
    const effectiveWakeupGuidance = sanitizeWakeupGuidance(context.wakeup_guidance)
      ?? sanitizeWakeupGuidance(taskInfo.wakeup_guidance)
      ?? sanitizeWakeupGuidance(inboxItem?.wakeupGuidance)
      ?? sanitizeWakeupGuidance(opts.wakeupGuidance)
    const effectiveSoftwareJob = extractSoftwareJobMeta(context.software_job)
      ?? extractSoftwareJobMeta(taskInfo.software_job)
      ?? extractSoftwareJobMeta(inboxItem?.softwareJob)
      ?? extractSoftwareJobMeta(opts.softwareJob)

    context.messages = deltaMessages
    if (cursor) context.next_cursor = cursor

    // Sync authoritative `grant_snapshot` + `machine_readiness` (T boundary) or legacy `current_hold` & `pending_request` into lease
    const machineReadiness = typeof context.machine_readiness === 'string' ? context.machine_readiness.trim() : undefined
    const parsedGrant = parseGrantSnapshot(context.grant_snapshot, machineReadiness)
    const currentHold = parsedGrant.snapshot ? parsedGrant.activeHold : parseHoldObject(context.current_hold, machineReadiness)
    const holdRev = currentHold?.grantRevision
      ?? currentHold?.holdRevision
      ?? parsedGrant.currentRevision
      ?? (typeof context.grant_revision === 'number' ? Math.trunc(context.grant_revision) : undefined)
      ?? (typeof context.hold_revision === 'number' ? Math.trunc(context.hold_revision) : lease.holdRevision)
    const pendingReq = context.pending_request && typeof context.pending_request === 'object'
      ? (context.pending_request as Record<string, unknown>)
      : null
    const isApprovalCont = effectiveTriggerReason === 'machine_auth_approved' || effectiveTriggerReason === 'machine_auth_rejected'
    const rawPendingReqId = pendingReq
      ? String(pendingReq.request_id ?? pendingReq.application_id ?? '').trim()
      : (parsedGrant.snapshot !== null
        ? parsedGrant.pendingApplicationId
        : (isApprovalCont ? '' : String(context.application_id ?? '').trim()))
    const pendingReqId = isApprovalCont && (!sourceRequestId || rawPendingReqId === sourceRequestId) ? '' : rawPendingReqId

    const holdChanged = (lease.activeHold?.holdId ?? null) !== (currentHold?.holdId ?? null)
      || (lease.holdRevision !== undefined && holdRev !== undefined && holdRev !== lease.holdRevision)

    const updatedLease = this.leases.updateControlStateByKey(instanceKey, {
      activeTaskRef: opts.taskRef,
      activeTaskRevision: opts.taskRevision,
      activeTaskState: 'claimed',
      activeHold: currentHold,
      ...(parsedGrant.snapshot !== null ? { grantSnapshot: parsedGrant.snapshot } : {}),
      ...(machineReadiness !== undefined ? { machineReadiness } : {}),
      ...(holdRev !== undefined ? { holdRevision: holdRev } : {}),
      pendingApprovalRequestId: pendingReqId || undefined,
      pendingApprovalTaskRef: pendingReqId ? (lease.pendingApprovalTaskRef ?? opts.taskRef) : undefined,
    }) ?? lease

    if (holdChanged) {
      this.describedByInstance.delete(instanceKey)
    }

    // Sync catalog from `get_context.catalog` or call `hub_catalog` when uncached/changed
    let finalCatalog: CachedInstanceCatalog | undefined
    const rawCatalog = context.catalog && typeof context.catalog === 'object'
      ? (context.catalog as Record<string, unknown>)
      : null

    if (rawCatalog) {
      const catRev = String(rawCatalog.revision ?? '').trim()
      const unchanged = rawCatalog.unchanged === true
      if (unchanged && cachedCatalog && !cachedCatalog.grantSyncPending && !holdChanged && cachedCatalog.revision === catRev) {
        finalCatalog = {
          ...cachedCatalog,
          ...(machineReadiness !== undefined ? { machineReadiness } : {}),
        }
        this.catalogByInstance.set(instanceKey, finalCatalog)
      } else if (Array.isArray(rawCatalog.items)) {
        const filtered = this.filterCatalogItems(updatedLease, rawCatalog.items as AgentMcpCatalogRelease[])
        finalCatalog = {
          revision: catRev,
          items: filtered,
          holdId: currentHold?.holdId ?? null,
          holdRevision: holdRev,
          ...(machineReadiness !== undefined ? { machineReadiness } : {}),
          fetchedAt: new Date().toISOString(),
        }
        this.catalogByInstance.set(instanceKey, finalCatalog)
        this.describedByInstance.delete(instanceKey)
        if (catRev) this.leases.updateControlStateByKey(instanceKey, { catalogRevision: catRev })
      }
    }

    if (!finalCatalog) {
      finalCatalog = await this.refreshCatalog(instanceKey, { force: true, signal: opts.signal })
    }

    return {
      alreadyStarted: false,
      taskRef: opts.taskRef,
      taskRevision: opts.taskRevision,
      context,
      ...(triggerMessage ? { triggerMessage } : {}),
      ...(triggerMessageId ? { triggerMessageId } : {}),
      ...(parentTaskRef ? { parentTaskRef } : {}),
      ...(sourceRequestId ? { sourceRequestId } : {}),
      ...(contextMachineAuth ? { machineAuth: contextMachineAuth } : {}),
      ...(effectiveWakeupGuidance ? { wakeupGuidance: effectiveWakeupGuidance } : {}),
      ...(effectiveSoftwareJob ? { softwareJob: effectiveSoftwareJob } : {}),
      deltaMessages,
      pagesLoaded,
      ...(cursor ? { nextCursor: cursor } : {}),
      catalog: finalCatalog,
      currentHold,
    }
  }

  /** Fetches (or reuses if `unchanged=true` with local cache) the filtered catalog for ONE Worker instance. */
  async refreshCatalog(
    instanceKey: string,
    opts: { force?: boolean; signal?: AbortSignal } = {},
  ): Promise<CachedInstanceCatalog> {
    const lease = this.assertBoundActiveV11Lease(instanceKey, '读取工具目录')
    const taskRef = lease.activeTaskRef
    const taskRev = lease.activeTaskRevision ?? 1
    if (!taskRef) {
      throw new OpsApiError(409, 'no_active_task', `实例 ${instanceKey} 当前没有已认领的任务 (task_ref)`)
    }
    const client = this.leases.clientForInstance(instanceKey)
    const prevCached = this.catalogByInstance.get(instanceKey)
    const hasStaleOrUncertainHold = Boolean(
      lease.activeHold
      && (
        lease.activeHold.grantMode === undefined
        || (lease.activeHold.grantState !== undefined && lease.activeHold.grantState !== 'authorized' && lease.activeHold.grantState !== 'active')
        || (lease.activeHold.syncState !== undefined && lease.activeHold.syncState !== 'synced')
      ),
    )
    const cacheStateMatchesLease = Boolean(
      prevCached
      && !prevCached.grantSyncPending
      && (prevCached.holdId ?? null) === (lease.activeHold?.holdId ?? null)
      && (prevCached.holdRevision === undefined || prevCached.holdRevision === lease.holdRevision)
      && (prevCached.machineReadiness === undefined || prevCached.machineReadiness === lease.machineReadiness),
    )
    const cached = (!opts.force && !hasStaleOrUncertainHold && cacheStateMatchesLease) ? prevCached : undefined
    let res = await client.mcpHubCatalog(
      lease.woId,
      lease.runId,
      {
        task_ref: taskRef,
        task_revision: taskRev,
        ...(cached?.revision ? { revision: cached.revision } : {}),
      },
      opts.signal,
    )
    if (res.unchanged === true) {
      if (cached && !hasStaleOrUncertainHold && !cached.grantSyncPending) return cached
      // Uncached locally or holding stale/confirming/diverged grant metadata: re-fetch full catalog without revision digest (v1.1 §5)
      res = await client.mcpHubCatalog(
        lease.woId,
        lease.runId,
        { task_ref: taskRef, task_revision: taskRev },
        opts.signal,
      )
    }

    let effectiveLease = lease
    let finalRawItems = Array.isArray(res.items) ? res.items : []
    let finalRev = String(res.revision ?? '').trim()
    const rawMachineItems = finalRawItems.filter(i => i && i.source === 'machine')
    const rawMachineToolCount = rawMachineItems.reduce(
      (sum, item) => sum + (Array.isArray(item.tools) ? item.tools.length : 0),
      0,
    )
    const curTarget = String(lease.activeHold?.machineKey ?? lease.activeHold?.machine ?? '').trim().toLowerCase()
    const targetMismatch = rawMachineItems.some(item => {
      const rec = item as unknown as Record<string, unknown>
      const itemTarget = String(rec.machine_key ?? item.machine_label ?? '').trim().toLowerCase()
      return Boolean(itemTarget) && Boolean(curTarget) && itemTarget !== curTarget
    })
    const readinessMismatch = Boolean(lease.activeHold) && (
      (rawMachineToolCount === 0 && lease.machineReadiness === 'ready')
      || (rawMachineToolCount > 0 && lease.machineReadiness !== 'ready')
    )
    const catalogChanged = !prevCached || !finalRev || finalRev !== prevCached.revision
    const machineStateDiverged = targetMismatch
      || readinessMismatch
      || hasStaleOrUncertainHold
      || Boolean(prevCached?.grantSyncPending)
      || (rawMachineItems.length > 0 && !lease.activeHold)
      || (rawMachineItems.length === 0 && Boolean(lease.activeHold))

    // On T-adopted Workers, keep `(catalog, grant_snapshot, grant_revision, sync_state, machine_readiness)`
    // atomically synchronized whenever the catalog revision, target machine, tool count, or readiness changed
    // (including default `refresh=false` reads when `unchanged !== true`), while preserving cache hits when unchanged!
    const needsGrantSync = Boolean(lease.tAdopted) && (
      Boolean(opts.force)
      || catalogChanged
      || machineStateDiverged
    )

    let grantSyncPending = false
    if (needsGrantSync) {
      try {
        const ctxSnap = await client.mcpGetContext(
          lease.woId,
          lease.runId,
          { task_ref: taskRef, revision: taskRev },
          opts.signal,
        )
        const rawMr = typeof ctxSnap.machine_readiness === 'string' ? ctxSnap.machine_readiness.trim() : undefined
        const pg = parseGrantSnapshot(ctxSnap.grant_snapshot, rawMr)
        const mr = pg.unknownState ? 'unknown_state' : rawMr
        const hold = pg.snapshot ? pg.activeHold : parseHoldObject(ctxSnap.current_hold, mr)
        const syncedRev = hold?.grantRevision
          ?? hold?.holdRevision
          ?? pg.currentRevision
          ?? (typeof ctxSnap.grant_revision === 'number' ? Math.trunc(ctxSnap.grant_revision) : undefined)
          ?? (typeof ctxSnap.hold_revision === 'number' ? Math.trunc(ctxSnap.hold_revision) : undefined)
        const ctxCatalog = ctxSnap.catalog && typeof ctxSnap.catalog === 'object' && !Array.isArray(ctxSnap.catalog)
          ? (ctxSnap.catalog as Record<string, unknown>)
          : null
        if (ctxCatalog && ctxCatalog.unchanged !== true && Array.isArray(ctxCatalog.items)) {
          finalRawItems = ctxCatalog.items as AgentMcpCatalogRelease[]
          const ctxCatRev = String(ctxCatalog.revision ?? '').trim()
          if (ctxCatRev) finalRev = ctxCatRev
        }
        effectiveLease = this.leases.updateControlStateByKey(instanceKey, {
          activeHold: hold,
          ...(pg.snapshot !== null ? { grantSnapshot: pg.snapshot } : {}),
          ...(mr !== undefined ? { machineReadiness: mr } : {}),
          ...(syncedRev !== undefined ? { holdRevision: syncedRev } : {}),
        }) ?? lease
      } catch {
        // Fail closed when authoritative grant/readiness cannot be verified after a visible machine/target/readiness change:
        // NEVER mix an old target `current_hold` with newly fetched machine tools!
        if (machineStateDiverged || rawMachineItems.length > 0) {
          grantSyncPending = true
          finalRawItems = finalRawItems.filter(i => i && i.source !== 'machine')
        }
      }
    }

    const filtered = this.filterCatalogItems(effectiveLease, finalRawItems)
    const next: CachedInstanceCatalog = {
      revision: finalRev,
      items: filtered,
      holdId: grantSyncPending ? null : (effectiveLease.activeHold?.holdId ?? null),
      holdRevision: grantSyncPending ? undefined : effectiveLease.holdRevision,
      machineReadiness: grantSyncPending ? 'sync_pending' : effectiveLease.machineReadiness,
      ...(grantSyncPending ? { grantSyncPending: true } : {}),
      fetchedAt: new Date().toISOString(),
    }
    this.catalogByInstance.set(instanceKey, next)
    this.describedByInstance.delete(instanceKey)
    if (next.revision && !grantSyncPending) {
      this.leases.updateControlStateByKey(instanceKey, { catalogRevision: next.revision })
    }
    return next
  }

  /** Loads tool schema and obtains a fresh `operation_id` (for write/job tools) via `hub_describe`. */
  async describeTool(
    instanceKey: string,
    releaseId: string,
    toolName: string,
    opts: { signal?: AbortSignal; forceFreshOperation?: boolean } = {},
  ): Promise<{ release: AgentMcpCatalogRelease; description: AgentMcpDescribeResult }> {
    const lease = this.assertBoundActiveV11Lease(instanceKey, `查询工具定义 ${toolName}`)
    const taskRef = lease.activeTaskRef
    const taskRev = lease.activeTaskRevision ?? 1
    if (!taskRef) {
      throw new OpsApiError(409, 'no_active_task', `实例 ${instanceKey} 尚未认领任务`)
    }
    let catalog = this.catalogByInstance.get(instanceKey)
    if (!catalog) {
      catalog = await this.refreshCatalog(instanceKey, { force: true, signal: opts.signal })
    }
    const release = catalog.items.find(r => r.release_id === releaseId && r.tools.includes(toolName))
    if (!release) {
      throw new OpsApiError(
        403,
        'denied',
        `工具 ${releaseId}/${toolName} 不在当前实例已授权目录中（可能已切换机台、撤销授权或管理员已移除该扩展）`,
        { release_id: releaseId, tool: toolName, catalog_revision: catalog.revision },
      )
    }

    const cacheKey = `${catalog.revision}|${releaseId}|${toolName}`
    const instDesc = this.describedByInstance.get(instanceKey)
    const cachedDesc = !opts.forceFreshOperation ? instDesc?.get(cacheKey) : undefined
    if (cachedDesc && cachedDesc.effect === 'read' && !cachedDesc.operation_id) {
      return { release, description: cachedDesc }
    }

    const client = this.leases.clientForInstance(instanceKey)
    let desc: AgentMcpDescribeResult
    try {
      desc = await client.mcpHubDescribe(
        lease.woId,
        lease.runId,
        { task_ref: taskRef, task_revision: taskRev, release_id: releaseId, tool: toolName },
        opts.signal,
      )
    } catch (error) {
      if (error instanceof OpsApiError && (error.code === 'stale_catalog' || error.code === 'stale_hold' || error.code === 'denied')) {
        this.invalidateInstance(instanceKey)
      }
      throw error
    }

    const descMap = instDesc ?? new Map<string, AgentMcpDescribeResult>()
    descMap.set(cacheKey, desc)
    this.describedByInstance.set(instanceKey, descMap)

    if (desc.operation_id) {
      this.saveOperation(instanceKey, {
        operationId: desc.operation_id,
        taskRef,
        taskRevision: taskRev,
        releaseId,
        tool: toolName,
        source: release.source === 'machine' ? 'machine' : release.source === 'market' ? 'market' : 'order',
        catalogRevision: desc.catalog_revision || catalog.revision,
        argsDigest: '',
        holdId: lease.activeHold?.holdId ?? null,
        holdRevision: lease.holdRevision,
        status: 'described',
        updatedAt: new Date().toISOString(),
      })
    }

    return { release, description: desc }
  }

  /**
   * Executes a single tool via `hub_describe -> hub_execute` with host-injected context/version/operation_id.
   * Enforces:
   * - Single-path execution (never falls back to legacy REST/F2 on v1.1 timeout or 503)
   * - Machine hold permission enforcement (`READ`-only hold blocks upload/capture tools)
   * - Market isolation (never injects workspace files, images, chat history, or credentials)
   * - Unknown-result safety (records `status='unknown'` and requires `lookup_operation`, NEVER auto-retries writes)
   */
  async executeTool(
    instanceKey: string,
    opts: {
      releaseId: string
      toolName: string
      arguments: Record<string, unknown>
      expectedSource?: 'order' | 'machine' | 'market'
      signal?: AbortSignal
    },
  ): Promise<AgentMcpExecuteResult> {
    const lease = this.assertBoundActiveV11Lease(instanceKey, `执行工具 ${opts.toolName}`)
    const taskRef = lease.activeTaskRef
    const taskRev = lease.activeTaskRevision ?? 1
    if (!taskRef) {
      throw new OpsApiError(409, 'no_active_task', `实例 ${instanceKey} 尚未认领任务`)
    }

    const { release, description } = await this.describeTool(instanceKey, opts.releaseId, opts.toolName, {
      signal: opts.signal,
      forceFreshOperation: true,
    })

    if (opts.expectedSource) {
      const sourceMatches = opts.expectedSource === 'order'
        ? isOrderCatalogSource(release.source)
        : release.source === opts.expectedSource
      if (!sourceMatches) {
        throw new OpsApiError(403, 'denied', `工具 ${opts.toolName} 来源为 ${release.source}，不符合预期 ${opts.expectedSource}`)
      }
    }
    if (release.source === 'market' && isReservedToolName(opts.toolName)) {
      throw new OpsApiError(403, 'denied', `市场扩展禁止占用保留工具名 ${opts.toolName}`)
    }

    // Step 7 (21-03 / 21-05): Refuse duplicate `ops_request_machine_access` when a pending approval is already known
    // on the current task (including when recovered via `lookup_operation` after an ambiguous response!).
    if (
      opts.toolName === 'ops_request_machine_access'
      && lease.pendingApprovalRequestId
      && (!lease.pendingApprovalTaskRef || lease.pendingApprovalTaskRef === taskRef)
    ) {
      throw new OpsApiError(
        409,
        'pending_conflict',
        `当前任务已有待审批机台申请 (request_id=${lease.pendingApprovalRequestId})，禁止重复提交申请，请先调用 ops_finish_task(outcome="waiting_approval", request_id="${lease.pendingApprovalRequestId}")`,
        { request_id: lease.pendingApprovalRequestId, task_ref: lease.pendingApprovalTaskRef ?? taskRef },
      )
    }

    // Machine-level permission, activation_state, sync_state & hold guard (CM-005 + v1.2 legacy compat)
    if (release.source === 'machine') {
      let hold = lease.activeHold
      let unknownState: string | undefined
      // Heal pre-upgrade cached holds (`grantMode === undefined`), confirming/unsynced, or unrecognized grant states against T before deciding!
      const shouldReverifyWithT = Boolean(lease.tAdopted) && (
        !hold
        || hold.grantMode === undefined
        || (hold.grantState !== undefined && hold.grantState !== 'authorized' && hold.grantState !== 'active')
        || (hold.syncState !== undefined && hold.syncState !== 'synced')
      )
      if (shouldReverifyWithT) {
        try {
          const ctxSnap = await this.leases.clientForInstance(instanceKey).mcpGetContext(
            lease.woId,
            lease.runId,
            { task_ref: taskRef, revision: taskRev },
            opts.signal,
          )
          const rawMr = typeof ctxSnap.machine_readiness === 'string' ? ctxSnap.machine_readiness.trim() : undefined
          const pg = parseGrantSnapshot(ctxSnap.grant_snapshot, rawMr)
          const mr = pg.unknownState ? 'unknown_state' : rawMr
          unknownState = pg.unknownState
          const syncedHold = pg.snapshot ? pg.activeHold : parseHoldObject(ctxSnap.current_hold, mr)
          const syncedRev = syncedHold?.grantRevision
            ?? syncedHold?.holdRevision
            ?? pg.currentRevision
            ?? (typeof ctxSnap.grant_revision === 'number' ? Math.trunc(ctxSnap.grant_revision) : undefined)
            ?? (typeof ctxSnap.hold_revision === 'number' ? Math.trunc(ctxSnap.hold_revision) : undefined)
          const updated = this.leases.updateControlStateByKey(instanceKey, {
            activeHold: syncedHold,
            ...(pg.snapshot !== null ? { grantSnapshot: pg.snapshot } : {}),
            ...(mr !== undefined ? { machineReadiness: mr } : {}),
            ...(syncedRev !== undefined ? { holdRevision: syncedRev } : {}),
          })
          hold = updated?.activeHold ?? syncedHold
        } catch {
          // If T context check temporarily fails, re-derive from cached grantSnapshot if present (never auto-grant!)
          if (lease.grantSnapshot) {
            const pg = parseGrantSnapshot(lease.grantSnapshot, lease.machineReadiness)
            unknownState = pg.unknownState
            if (pg.activeHold) hold = pg.activeHold
          }
        }
      }
      if (unknownState) {
        this.invalidateInstance(instanceKey)
        throw new OpsApiError(
          409,
          'hold_state_unknown',
          `当前机台授权状态未识别（${unknownState}），已阻断执行并请向中心重新核实，不会自动放权。`,
          { grant_state: unknownState },
        )
      }
      if (!hold || !hold.holdId) {
        this.invalidateInstance(instanceKey)
        throw new OpsApiError(403, 'machine_access_not_held', '当前未持有任何机台授权，请先申请并等待批准')
      }
      if (hold.grantState === 'confirming' || (hold.syncState !== undefined && hold.syncState !== 'synced')) {
        throw new OpsApiError(
          409,
          'sync_pending',
          `当前机台授权正在同步确认中（state=${hold.grantState ?? 'confirming'}, sync_state=${hold.syncState ?? 'pending'}），暂不可执行机台技能 ${opts.toolName}，请稍后刷新目录（无需重复申请）。`,
          { hold_id: hold.holdId, grant_state: hold.grantState ?? 'confirming', sync_state: hold.syncState ?? 'pending' },
        )
      }
      if (hold.activationState !== undefined && hold.activationState !== 'active') {
        throw new OpsApiError(
          409,
          'hold_not_active',
          `当前机台持有激活态为 ${hold.activationState}（非 active），禁止执行机台技能 ${opts.toolName}`,
          { hold_id: hold.holdId, activation_state: hold.activationState },
        )
      }
      // CM-005 dynamic grants (`grantMode === 'cm005_dynamic'`) trust T's live grant decision & current catalog
      // without fabricating legacy READ tiers or blocking tools by name; legacy & explicit `inherited_scope` read-only grants keep their restriction!
      if (hold.grantMode !== 'cm005_dynamic') {
        const perms = new Set((hold.permissions ?? []).map(p => p.toUpperCase()))
        if (requiresMachineUploadOrCapturePermission(opts.toolName)) {
          if (!perms.has('UPLOAD') && !perms.has('CAPTURE')) {
            const msg = hold.inheritedScope
              ? `当前机台授权继承了旧只读范围（inherited_scope=${hold.inheritedScope}），不允许执行采图/上传工具 ${opts.toolName}。`
              : `当前机台持有仅授予 [${[...perms].join(', ') || 'READ'}]，不允许执行采图/上传工具 ${opts.toolName}（旧协议只读授权不支持采图上传）。`
            throw new OpsApiError(403, 'denied', msg)
          }
        }
      }
    }

    // Sanitize arguments: never allow model to inject/override binding or target work order / hold on machine calls;
    // for CM-005 `ops_request_machine_access` whose inputSchema forbids additional properties, drop unsupported legacy keys (e.g. access_level/app_id).
    const cleanArgs: Record<string, unknown> = { ...opts.arguments }
    if (release.source === 'machine') {
      delete cleanArgs.work_order_id
      delete cleanArgs.hold_id
      delete cleanArgs.machine
      delete cleanArgs.machine_uuid
    }
    if (opts.toolName === 'ops_request_machine_access' && release.source === 'boundary_order') {
      const schemaObj = description.inputSchema as Record<string, unknown> | undefined
      const propsObj = schemaObj?.properties && typeof schemaObj.properties === 'object'
        ? (schemaObj.properties as Record<string, unknown>)
        : undefined
      if (propsObj && schemaObj?.additionalProperties === false) {
        for (const k of Object.keys(cleanArgs)) {
          if (!(k in propsObj)) delete cleanArgs[k]
        }
      }
    }

    const catalogRev = description.catalog_revision || this.catalogByInstance.get(instanceKey)?.revision || lease.catalogRevision || ''
    const opId = description.operation_id
    const argsDigest = stableArgsDigest(cleanArgs)
    const requestSummary = buildSanitizedRequestSummary(opts.toolName, cleanArgs)
    const isSideEffect = Boolean(opId || description.effect === 'write' || description.effect === 'job')
    const opSource: 'order' | 'machine' | 'market' = release.source === 'machine' ? 'machine' : release.source === 'market' ? 'market' : 'order'
    const isUploadTool = opSource === 'machine' && isMachineUploadTool(opts.toolName)

    // A06 / 1.4.6 RC2: Prevent duplicate machine upload submission while an earlier identical upload is still
    // `in_flight`/`queued`/`running`/`unknown` OR `pending_approval` (preserving the same operation_id & proposal_id)!
    // (Prior explicit rejections/expiries have `status === 'failed'`, so re-attempt after confirmation is allowed.)
    if (isUploadTool) {
      const activeSameUpload = Object.values(this.getOperations(instanceKey)).find(
        rec => rec.source === 'machine'
          && rec.tool === opts.toolName
          && rec.argsDigest === argsDigest
          && rec.operationId !== opId
          && (
            rec.status === 'in_flight'
            || rec.status === 'queued'
            || rec.status === 'running'
            || rec.status === 'unknown'
            || isPollableUploadApproval(rec)
          ),
      )
      if (activeSameUpload) {
        const effStatus = activeSameUpload.status === 'in_flight' ? 'unknown' : activeSameUpload.status
        const isPendingProp = isPollableUploadApproval(activeSameUpload)
        return {
          status: effStatus,
          ...(isPendingProp ? { approval_kind: 'upload_proposal' as const } : {}),
          operation_id: activeSameUpload.operationId,
          ...(activeSameUpload.proposalId ? { proposal_id: activeSameUpload.proposalId } : {}),
          ...(activeSameUpload.f2ProposalId ? { f2_proposal_id: activeSameUpload.f2ProposalId } : {}),
          ...(activeSameUpload.holdRevision !== undefined ? { hold_revision: activeSameUpload.holdRevision } : {}),
          ...(activeSameUpload.jobId ? { job_id: activeSameUpload.jobId } : {}),
          ...(activeSameUpload.batchId ? { batch_id: activeSameUpload.batchId } : {}),
          stop_polling: false,
          in_progress: true,
          uploaded: false,
          duplicate_suppressed: true,
          retry_after_ms: activeSameUpload.retryAfterMs ?? 500,
          reason: activeSameUpload.reason ?? (isPendingProp ? 'large_file_approval_required' : 'pending_original_upload'),
          display_message: isPendingProp
            ? (activeSameUpload.displayMessage ?? UPLOAD_PROMPT_LARGE_FILE_PENDING)
            : UPLOAD_PROMPT_VERIFYING,
          next_action: isPendingProp
            ? `原大文件审批提案（proposal_id="${activeSameUpload.proposalId ?? ''}"，operation_id="${activeSameUpload.operationId}"）仍在等待工程师审批，请通过 ops_lookup_operation(operation_id="${activeSameUpload.operationId}") 查账，严禁重复建卡或重复上传。`
            : `${UPLOAD_PROMPT_VERIFYING}（原操作号 operation_id="${activeSameUpload.operationId}" 仍为 ${effStatus}，请调用 ops_lookup_operation(operation_id="${activeSameUpload.operationId}") 核对原操作，严禁重复上传）。`,
        }
      }
    }

    if (opId) {
      const existingSameOp = this.getOperationRecord(instanceKey, opId)
      if (existingSameOp && existingSameOp.argsDigest && existingSameOp.argsDigest !== argsDigest) {
        throw new OpsApiError(
          409,
          'idempotency_conflict',
          `操作号 ${opId} 已被不同业务参数锁定（同号异参），禁止覆写或重发`,
          { operation_id: opId },
        )
      }
      this.saveOperation(instanceKey, {
        operationId: opId,
        taskRef,
        taskRevision: taskRev,
        releaseId: opts.releaseId,
        tool: opts.toolName,
        source: opSource,
        catalogRevision: catalogRev,
        argsDigest,
        requestSummary,
        ...(lease.activeHold?.machine ? { machine: lease.activeHold.machine } : {}),
        holdId: lease.activeHold?.holdId ?? null,
        holdRevision: lease.holdRevision,
        status: 'in_flight',
        ...(isUploadTool ? { displayMessage: UPLOAD_PROMPT_VERIFYING } : {}),
        updatedAt: new Date().toISOString(),
      })
    }

    const client = this.leases.clientForInstance(instanceKey)
    try {
      const res = await client.mcpHubExecute(
        lease.woId,
        lease.runId,
        {
          task_ref: taskRef,
          task_revision: taskRev,
          release_id: opts.releaseId,
          tool: opts.toolName,
          arguments: cleanArgs,
          catalog_revision: catalogRev,
          ...(opId ? { operation_id: opId } : {}),
        },
        opts.signal,
      )

      // 21-05: Preserve original business `operation_id` (NEVER substitute proxy-generated `op_rpc_*` / `op_rcpt_*`!).
      const returnedOpId = typeof res.operation_id === 'string'
        && !res.operation_id.startsWith('op_rpc_')
        && !res.operation_id.startsWith('op_rcpt_')
        ? res.operation_id.trim()
        : undefined
      const resOpId = opId || returnedOpId
      const normalized = normalizeOperationStatus(res as Record<string, unknown>, {
        tool: opts.toolName,
        source: opSource,
      })
      const isPendingApproval = normalized.status === 'pending_approval'
      const effectiveHoldRev = normalized.holdRevision ?? lease.holdRevision
      if (resOpId) {
        this.saveOperation(instanceKey, {
          operationId: resOpId,
          taskRef,
          taskRevision: taskRev,
          releaseId: opts.releaseId,
          tool: opts.toolName,
          source: opSource,
          catalogRevision: catalogRev,
          argsDigest,
          requestSummary,
          ...(lease.activeHold?.machine ? { machine: lease.activeHold.machine } : {}),
          holdId: lease.activeHold?.holdId ?? null,
          ...(effectiveHoldRev !== undefined ? { holdRevision: effectiveHoldRev } : {}),
          ...(normalized.jobId ? { jobId: normalized.jobId } : {}),
          status: normalized.status,
          stopPolling: normalized.stopPolling,
          inProgress: normalized.inProgress,
          ...(normalized.retryAfterMs !== undefined ? { retryAfterMs: normalized.retryAfterMs } : {}),
          ...(normalized.reason ? { reason: normalized.reason } : {}),
          ...(normalized.terminalReason ? { terminalReason: normalized.terminalReason } : {}),
          ...(normalized.receiptId ? { receiptId: normalized.receiptId } : {}),
          ...(normalized.batchId ? { batchId: normalized.batchId } : {}),
          ...(normalized.receiptState ? { receiptState: normalized.receiptState } : {}),
          ...(normalized.resultRef ? { resultRef: normalized.resultRef } : {}),
          ...(normalized.attachedItems ? { attachedItems: normalized.attachedItems } : {}),
          ...(normalized.displayMessage ? { displayMessage: normalized.displayMessage } : {}),
          ...(normalized.approvalKind ? { approvalKind: normalized.approvalKind } : {}),
          ...(normalized.proposalId ? { proposalId: normalized.proposalId } : {}),
          ...(normalized.f2ProposalId ? { f2ProposalId: normalized.f2ProposalId } : {}),
          ...(normalized.requestId ? { requestId: normalized.requestId } : {}),
          ...(normalized.errorCode ? { errorCode: normalized.errorCode } : {}),
          ...(normalized.errorMessage ? { errorMessage: normalized.errorMessage } : {}),
          updatedAt: new Date().toISOString(),
        })
      }

      // Track pending machine auth request, `succeeded + result.status=already_granted` (`result.hold`), or release (21-03 Step 7)
      if (opts.toolName === 'ops_request_machine_access') {
        if (isPendingApproval && normalized.requestId) {
          this.leases.updateControlStateByKey(instanceKey, {
            pendingApprovalRequestId: normalized.requestId,
            pendingApprovalTaskRef: taskRef,
            ...(normalized.holdRevision !== undefined ? { holdRevision: Math.max(normalized.holdRevision, lease.holdRevision ?? 0) } : {}),
          })
        } else if (normalized.alreadyGrantedHold) {
          const parsedHold = parseHoldObject(normalized.alreadyGrantedHold)
          if (parsedHold) {
            this.leases.updateMachineHoldByKey(instanceKey, parsedHold, normalized.holdRevision ?? parsedHold.holdRevision)
          }
        }
      } else if (opts.toolName === 'ops_release_machine_access') {
        const nextHoldRev = normalized.holdRevision ?? lease.holdRevision
        this.leases.updateMachineHoldByKey(instanceKey, null, nextHoldRev)
        this.invalidateInstance(instanceKey)
      }

      if (normalized.status === 'pending_approval' && normalized.approvalKind === 'upload_proposal') {
        return {
          ...res,
          status: 'pending_approval',
          approval_kind: 'upload_proposal',
          stop_polling: false,
          in_progress: true,
          uploaded: false,
          retry_after_ms: normalized.retryAfterMs ?? 500,
          reason: normalized.reason ?? 'large_file_approval_required',
          ...(resOpId ? { operation_id: resOpId } : {}),
          ...(normalized.proposalId ? { proposal_id: normalized.proposalId } : {}),
          ...(normalized.f2ProposalId ? { f2_proposal_id: normalized.f2ProposalId } : {}),
          ...(effectiveHoldRev !== undefined ? { hold_revision: effectiveHoldRev } : {}),
          display_message: normalized.displayMessage ?? UPLOAD_PROMPT_LARGE_FILE_PENDING,
          next_action: `大文件审批等待中（proposal_id="${normalized.proposalId ?? ''}"，operation_id="${resOpId ?? ''}"）。请保留原操作号并通过 ops_lookup_operation(operation_id="${resOpId ?? ''}") 跟踪审批与自动续办状态，批准后系统将按原号继续上传，切勿重复提交。`,
        }
      }

      if (normalized.status === 'queued' || normalized.status === 'running') {
        return {
          ...res,
          status: normalized.status,
          stop_polling: false,
          in_progress: true,
          ...(isUploadTool ? { uploaded: false, display_message: UPLOAD_PROMPT_VERIFYING } : {}),
          retry_after_ms: normalized.retryAfterMs ?? 500,
          ...(resOpId ? { operation_id: resOpId } : {}),
          ...(normalized.proposalId ? { proposal_id: normalized.proposalId } : {}),
          ...(normalized.f2ProposalId ? { f2_proposal_id: normalized.f2ProposalId } : {}),
          ...(effectiveHoldRev !== undefined ? { hold_revision: effectiveHoldRev } : {}),
          ...(normalized.jobId ? { job_id: normalized.jobId } : {}),
          ...(normalized.batchId ? { batch_id: normalized.batchId } : {}),
          pending_terminal: true,
          next_action: isUploadTool
            ? `${UPLOAD_PROMPT_VERIFYING}。作业当前为 ${normalized.status}，请通过 ops_lookup_operation(operation_id="${resOpId ?? ''}") 跟踪真实落单回执，严禁提前报成功或重复上传。`
            : `作业当前为 ${normalized.status}（尚未完成），请通过 ops_lookup_operation(operation_id="${resOpId ?? ''}") 跟踪真实终态，严禁提前报成功或重复提交。`,
        }
      }
      if (normalized.status === 'failed') {
        return {
          ...res,
          status: 'failed',
          stop_polling: true,
          in_progress: false,
          ...(isUploadTool ? { uploaded: false } : {}),
          ...(normalized.needsMaterialConfirmation ? { needs_material_confirmation: true } : {}),
          ...(normalized.displayMessage ? { display_message: normalized.displayMessage } : {}),
          ...(normalized.terminalReason ? { terminal_reason: normalized.terminalReason } : {}),
          ...(normalized.reason ? { reason: normalized.reason } : {}),
          ...(resOpId ? { operation_id: resOpId } : {}),
          ...(normalized.proposalId ? { proposal_id: normalized.proposalId } : {}),
          ...(normalized.f2ProposalId ? { f2_proposal_id: normalized.f2ProposalId } : {}),
          ...(effectiveHoldRev !== undefined ? { hold_revision: effectiveHoldRev } : {}),
          ...(normalized.jobId ? { job_id: normalized.jobId } : {}),
        }
      }
      if (normalized.status === 'unknown') {
        return {
          ...res,
          status: 'unknown',
          retryable: false,
          stop_polling: false,
          in_progress: true,
          ...(isUploadTool ? { uploaded: false, display_message: UPLOAD_PROMPT_VERIFYING } : {}),
          retry_after_ms: normalized.retryAfterMs ?? 500,
          reason: normalized.reason ?? 'unconfirmed_response',
          ...(resOpId ? { operation_id: resOpId } : {}),
          ...(normalized.proposalId ? { proposal_id: normalized.proposalId } : {}),
          ...(normalized.f2ProposalId ? { f2_proposal_id: normalized.f2ProposalId } : {}),
          ...(effectiveHoldRev !== undefined ? { hold_revision: effectiveHoldRev } : {}),
          ...(normalized.jobId ? { job_id: normalized.jobId } : {}),
          ...(normalized.batchId ? { batch_id: normalized.batchId } : {}),
          next_action: isUploadTool
            ? `${UPLOAD_PROMPT_VERIFYING}。操作 ${resOpId ?? ''} 尚未取得最终落单回执与独立 receipt_id，请仅通过 ops_lookup_operation(operation_id="${resOpId ?? ''}") 核对原操作，严禁报成功或重复上传。`
            : `操作 ${resOpId ?? ''} 尚未取得可靠终态/回执，请通过 ops_lookup_operation(operation_id="${resOpId ?? ''}") 核对实际结果，严禁重跑。`,
        }
      }

      return {
        ...res,
        stop_polling: normalized.stopPolling,
        in_progress: normalized.inProgress,
        ...(isUploadTool && normalized.status === 'succeeded' ? { uploaded: true } : {}),
        ...(normalized.approvalKind ? { approval_kind: normalized.approvalKind } : {}),
        ...(normalized.proposalId && !res.proposal_id ? { proposal_id: normalized.proposalId } : {}),
        ...(normalized.f2ProposalId && !res.f2_proposal_id ? { f2_proposal_id: normalized.f2ProposalId } : {}),
        ...(normalized.receiptId && !res.receipt_id ? { receipt_id: normalized.receiptId } : {}),
        ...(normalized.batchId && !res.batch_id ? { batch_id: normalized.batchId } : {}),
        ...(normalized.attachedItems && !res.attached_items ? { attached_items: normalized.attachedItems } : {}),
        ...(normalized.displayMessage ? { display_message: normalized.displayMessage } : {}),
        ...(resOpId && !res.operation_id ? { operation_id: resOpId } : {}),
        ...(normalized.holdRevision !== undefined && res.hold_revision === undefined ? { hold_revision: normalized.holdRevision } : {}),
        ...(normalized.requestId && !res.request_id ? { request_id: normalized.requestId } : {}),
      }
    } catch (error) {
      if (error instanceof OpsApiError) {
        const code = error.code.toLowerCase()
        if (code === 'idempotency_conflict') {
          // Never overwrite existing original operation record on 409 idempotency_conflict!
          throw error
        }
        if (code === 'stale_catalog' || code === 'stale_hold' || code === 'stale_run' || code === 'stale_binding' || code === 'machine_access_not_held') {
          this.invalidateInstance(instanceKey)
        } else if (code === 'task_expired') {
          this.invalidateInstance(instanceKey)
          this.leases.updateControlStateByKey(instanceKey, { activeTaskState: 'failed' })
        } else if (code === 'denied' && release.source === 'market') {
          this.invalidateInstance(instanceKey)
        }
        const isMaterialConfirmErr = code === 'material_confirmation_required'
        const classified = classifySideEffectError(error)
        if (opId) {
          const stopPol = classified.status !== 'unknown' && classified.status !== 'queued' && classified.status !== 'running'
          this.saveOperation(instanceKey, {
            operationId: opId,
            taskRef,
            taskRevision: taskRev,
            releaseId: opts.releaseId,
            tool: opts.toolName,
            source: opSource,
            catalogRevision: catalogRev,
            argsDigest,
            requestSummary,
            ...(lease.activeHold?.machine ? { machine: lease.activeHold.machine } : {}),
            holdId: lease.activeHold?.holdId ?? null,
            holdRevision: lease.holdRevision,
            status: classified.status,
            stopPolling: stopPol,
            inProgress: !stopPol,
            ...(!stopPol ? { retryAfterMs: 500, reason: 'unconfirmed_response' } : {}),
            ...(isMaterialConfirmErr ? { reason: 'material_confirmation_required', displayMessage: UPLOAD_PROMPT_CONFIRM_REQUIRED } : {}),
            ...(isUploadTool && !stopPol ? { displayMessage: UPLOAD_PROMPT_VERIFYING } : {}),
            ...(classified.terminalReason ? { terminalReason: classified.terminalReason } : {}),
            errorCode: classified.code,
            errorMessage: isMaterialConfirmErr ? UPLOAD_PROMPT_CONFIRM_REQUIRED : classified.message,
            updatedAt: new Date().toISOString(),
          })
        }
        if (isMaterialConfirmErr) {
          const origDetail = error.detail && typeof error.detail === 'object' ? (error.detail as Record<string, unknown>) : {}
          throw new OpsApiError(
            403,
            'material_confirmation_required',
            `${UPLOAD_PROMPT_CONFIRM_REQUIRED}${error.rawMessage ? `（服务端说明：${error.rawMessage}）` : ''}`,
            {
              ...origDetail,
              ...(opId ? { operation_id: opId } : {}),
              status: 'failed',
              stop_polling: true,
              in_progress: false,
              uploaded: false,
              needs_material_confirmation: true,
              display_message: UPLOAD_PROMPT_CONFIRM_REQUIRED,
            },
          )
        }
        if (classified.isUnknownAmbiguous && opId) {
          throw new OpsApiError(
            503,
            'unknown',
            isUploadTool
              ? `${UPLOAD_PROMPT_VERIFYING}。操作 ${opId} 提交后回包异常或结果不明（严禁自动重发或重复上传）。已登记待核队列，请调用 ops_lookup_operation(operation_id="${opId}") 查询原操作回执。`
              : `操作 ${opId} 提交后回包异常或结果不明（严禁自动重发写入）。已登记待核队列，请等待后台对账或调用 ops_lookup_operation(operation_id="${opId}") 查询实际回执。`,
            {
              operation_id: opId,
              status: 'unknown',
              retryable: false,
              stop_polling: false,
              in_progress: true,
              ...(isUploadTool ? { uploaded: false, display_message: UPLOAD_PROMPT_VERIFYING } : {}),
              retry_after_ms: 500,
              reason: 'unconfirmed_response',
              original_code: error.code,
              original_status: error.status,
            },
          )
        }
        throw error
      }
      // Post-send network drop / stream reset / truncated JSON / timeout: classify via 21-05 & forbid auto-retry!
      if (isSideEffect && opId) {
        const classified = classifySideEffectError(error)
        const stopPol = classified.status !== 'unknown' && classified.status !== 'queued' && classified.status !== 'running'
        this.saveOperation(instanceKey, {
          operationId: opId,
          taskRef,
          taskRevision: taskRev,
          releaseId: opts.releaseId,
          tool: opts.toolName,
          source: opSource,
          catalogRevision: catalogRev,
          argsDigest,
          requestSummary,
          ...(lease.activeHold?.machine ? { machine: lease.activeHold.machine } : {}),
          holdId: lease.activeHold?.holdId ?? null,
          holdRevision: lease.holdRevision,
          status: classified.status,
          stopPolling: stopPol,
          inProgress: !stopPol,
          ...(!stopPol ? { retryAfterMs: 500, reason: 'unconfirmed_response' } : {}),
          ...(isUploadTool && !stopPol ? { displayMessage: UPLOAD_PROMPT_VERIFYING } : {}),
          ...(classified.terminalReason ? { terminalReason: classified.terminalReason } : {}),
          errorCode: classified.code,
          errorMessage: classified.message,
          updatedAt: new Date().toISOString(),
        })
        if (classified.isUnknownAmbiguous || isTransportOrTimeoutError(error)) {
          throw new OpsApiError(
            503,
            'unknown',
            isUploadTool
              ? `${UPLOAD_PROMPT_VERIFYING}。工具 ${opts.toolName} 网络超时或回包中断，操作 ${opId} 结果未知（严禁重复上传或切回旧接口）。已登记待核队列，请通过 ops_lookup_operation(operation_id="${opId}") 核对原操作回执。`
              : `工具 ${opts.toolName} 网络超时或回包中断，操作 ${opId} 结果未知（严禁自动切回旧接口或重复写入）。已登记待核队列，请通过 ops_lookup_operation(operation_id="${opId}") 核对实际回执。`,
            {
              operation_id: opId,
              status: 'unknown',
              retryable: false,
              stop_polling: false,
              in_progress: true,
              ...(isUploadTool ? { uploaded: false, display_message: UPLOAD_PROMPT_VERIFYING } : {}),
              retry_after_ms: 500,
              reason: 'unconfirmed_response',
            },
          )
        }
      }
      throw error
    }
  }

  /**
   * Executes a fixed `source=order` tool alias (such as `ops_list_order_machines`, `ops_request_machine_access`,
   * `ops_release_machine_access`, or any fixed order tool present in the instance's `order` release).
   */
  async executeOrderAlias(
    instanceKey: string,
    toolName: string,
    args: Record<string, unknown>,
    signal?: AbortSignal,
  ): Promise<AgentMcpExecuteResult> {
    let catalog = this.catalogByInstance.get(instanceKey)
    if (!catalog) {
      catalog = await this.refreshCatalog(instanceKey, { force: true, signal })
    }
    const release = catalog.items.find(r => isOrderCatalogSource(r.source) && r.tools.includes(toolName))
    if (!release) {
      throw new OpsApiError(403, 'denied', `当前工单固定能力目录未开放工具 ${toolName}`)
    }
    return this.executeTool(instanceKey, {
      releaseId: release.release_id,
      toolName,
      arguments: args,
      expectedSource: 'order',
      signal,
    })
  }

  /** Checks whether `toolName` is explicitly provided in this instance's current `order` / `boundary_order` catalog. */
  hasOrderCatalogTool(instanceKey: string, toolName: string): boolean {
    const catalog = this.catalogByInstance.get(instanceKey)
    if (!catalog) return false
    return catalog.items.some(r => isOrderCatalogSource(r.source) && r.tools.includes(toolName))
  }

  /**
   * Read-only query of a previously submitted `operation_id` (P0-04):
   * - Uses persisted `(taskRef, taskRevision, operationId)` so it works after D restart, disconnect, or machine switch A -> B.
   * - Stops remote polling once a terminal state (`succeeded` / `failed`) is reached unless `forceRemote: true`.
   * - Coalesces concurrent queries for the same `operationId` and shares `normalizeOperationStatus()` with first execution.
   * - NEVER re-executes writes, NEVER retargets another machine, and NEVER falls back to legacy endpoints.
   */
  async lookupOperation(
    instanceKey: string,
    operationId: string,
    signalOrOpts?: AbortSignal | { signal?: AbortSignal; forceRemote?: boolean },
  ): Promise<AgentMcpLookupOperationResult> {
    const opts = signalOrOpts && typeof signalOrOpts === 'object' && !('aborted' in signalOrOpts)
      ? signalOrOpts
      : { signal: signalOrOpts as AbortSignal | undefined, forceRemote: false }
    const lease = this.leases.getByInstanceKey(instanceKey)
    if (!lease || !lease.workerToken || !lease.runId) {
      throw new OpsApiError(401, 'auth_expired', `实例 ${instanceKey} 缺少有效凭据，无法查询操作回执`)
    }
    const existingOp = this.getOperationRecord(instanceKey, operationId)
    const isUploadOp = Boolean(existingOp && existingOp.source === 'machine' && isMachineUploadTool(existingOp.tool))
    // Stop remote polling once terminal (`succeeded`/`failed`) or machine-auth `pending_approval` (NOT pollable upload proposals!)
    if (
      existingOp
      && !opts.forceRemote
      && (isTerminalOperationStatus(existingOp.status) || (existingOp.status === 'pending_approval' && !isPollableUploadApproval(existingOp)))
    ) {
      return {
        operation_id: operationId,
        status: existingOp.status,
        stop_polling: true,
        in_progress: false,
        ...(isUploadOp ? { uploaded: existingOp.status === 'succeeded' } : {}),
        ...(existingOp.approvalKind ? { approval_kind: existingOp.approvalKind } : {}),
        ...(existingOp.proposalId ? { proposal_id: existingOp.proposalId } : {}),
        ...(existingOp.f2ProposalId ? { f2_proposal_id: existingOp.f2ProposalId } : {}),
        ...(existingOp.reason ? { reason: existingOp.reason } : {}),
        ...(existingOp.errorCode === 'material_confirmation_required' ? { needs_material_confirmation: true } : {}),
        ...(existingOp.terminalReason ? { terminal_reason: existingOp.terminalReason } : {}),
        ...(existingOp.jobId ? { job_id: existingOp.jobId } : {}),
        ...(existingOp.receiptId ? { receipt_id: existingOp.receiptId } : {}),
        ...(existingOp.batchId ? { batch_id: existingOp.batchId } : {}),
        ...(existingOp.resultRef ? { result_ref: existingOp.resultRef } : {}),
        ...(existingOp.attachedItems ? { attached_items: existingOp.attachedItems } : {}),
        ...(existingOp.displayMessage ? { display_message: existingOp.displayMessage } : {}),
        ...(existingOp.requestId ? { request_id: existingOp.requestId } : {}),
        ...(existingOp.holdRevision !== undefined ? { hold_revision: existingOp.holdRevision } : {}),
        ...(existingOp.errorCode || existingOp.errorMessage
          ? { error: { code: existingOp.errorCode, message: existingOp.errorMessage } }
          : {}),
        from_persisted_terminal: true,
      }
    }
    const taskRef = existingOp?.taskRef || lease.activeTaskRef
    const taskRev = existingOp?.taskRevision ?? lease.activeTaskRevision ?? 1
    if (!taskRef) {
      throw new OpsApiError(404, 'operation_not_found', `本实例未找到操作号 ${operationId} 对应的任务记录`)
    }

    const coalesceKey = `${instanceKey}|${operationId}`
    const inflight = this.inFlightLookups.get(coalesceKey)
    if (inflight) return inflight

    const runQuery = (async (): Promise<AgentMcpLookupOperationResult> => {
      const client = this.leases.clientForInstance(instanceKey)
      let res: AgentMcpLookupOperationResult
      try {
        res = await client.mcpLookupOperation(
          lease.woId,
          lease.runId,
          { task_ref: taskRef, revision: taskRev, operation_id: operationId },
          opts.signal,
        )
      } catch (error) {
        // 21-05: On transient/transport/5xx/empty-202 lookup failure, keep persisted `unknown`/`queued`/`running` intact!
        if (existingOp && !isTerminalOperationStatus(existingOp.status)) {
          const nowIso = new Date().toISOString()
          this.saveOperation(instanceKey, {
            ...existingOp,
            status: existingOp.status === 'in_flight' ? 'unknown' : existingOp.status,
            stopPolling: false,
            inProgress: true,
            lastQueriedAt: nowIso,
            updatedAt: nowIso,
          })
        }
        throw error
      }
      const normalized = normalizeOperationStatus(res as Record<string, unknown>, {
        tool: existingOp?.tool ?? '',
        source: existingOp?.source ?? 'order',
        priorJobId: existingOp?.jobId,
      })

      // 21-05 §8: Terminal state is read-only and MUST NEVER be overwritten by a late in-progress response!
      if (existingOp && isTerminalOperationStatus(existingOp.status) && !isTerminalOperationStatus(normalized.status)) {
        return {
          operation_id: operationId,
          status: existingOp.status,
          stop_polling: true,
          in_progress: false,
          ...(isUploadOp ? { uploaded: existingOp.status === 'succeeded' } : {}),
          ...(existingOp.approvalKind ? { approval_kind: existingOp.approvalKind } : {}),
          ...(existingOp.proposalId ? { proposal_id: existingOp.proposalId } : {}),
          ...(existingOp.f2ProposalId ? { f2_proposal_id: existingOp.f2ProposalId } : {}),
          ...(existingOp.reason ? { reason: existingOp.reason } : {}),
          ...(existingOp.errorCode === 'material_confirmation_required' ? { needs_material_confirmation: true } : {}),
          ...(existingOp.terminalReason ? { terminal_reason: existingOp.terminalReason } : {}),
          ...(existingOp.jobId ? { job_id: existingOp.jobId } : {}),
          ...(existingOp.receiptId ? { receipt_id: existingOp.receiptId } : {}),
          ...(existingOp.batchId ? { batch_id: existingOp.batchId } : {}),
          ...(existingOp.resultRef ? { result_ref: existingOp.resultRef } : {}),
          ...(existingOp.attachedItems ? { attached_items: existingOp.attachedItems } : {}),
          ...(existingOp.displayMessage ? { display_message: existingOp.displayMessage } : {}),
          ...(existingOp.requestId ? { request_id: existingOp.requestId } : {}),
          ...(existingOp.holdRevision !== undefined ? { hold_revision: existingOp.holdRevision } : {}),
          from_persisted_terminal: true,
        }
      }

      const nowIso = new Date().toISOString()
      const effectiveHoldRev = normalized.holdRevision ?? existingOp?.holdRevision
      const effectiveReqId = normalized.requestId ?? existingOp?.requestId
      const effectiveProposalId = normalized.proposalId ?? existingOp?.proposalId
      const effectiveF2ProposalId = normalized.f2ProposalId ?? existingOp?.f2ProposalId
      const effectiveApprovalKind = normalized.approvalKind
        ?? (effectiveProposalId && !effectiveReqId ? 'upload_proposal' : existingOp?.approvalKind)
      if (existingOp) {
        this.saveOperation(instanceKey, {
          ...existingOp,
          status: normalized.status,
          stopPolling: normalized.stopPolling,
          inProgress: normalized.inProgress,
          ...(normalized.retryAfterMs !== undefined ? { retryAfterMs: normalized.retryAfterMs } : {}),
          ...(normalized.reason ? { reason: normalized.reason } : {}),
          ...(normalized.terminalReason ? { terminalReason: normalized.terminalReason } : {}),
          ...(normalized.jobId ? { jobId: normalized.jobId } : {}),
          ...(normalized.receiptId ? { receiptId: normalized.receiptId } : {}),
          ...(normalized.batchId ? { batchId: normalized.batchId } : {}),
          ...(normalized.receiptState ? { receiptState: normalized.receiptState } : {}),
          ...(normalized.resultRef ? { resultRef: normalized.resultRef } : {}),
          ...(normalized.attachedItems ? { attachedItems: normalized.attachedItems } : {}),
          ...(normalized.displayMessage ? { displayMessage: normalized.displayMessage } : {}),
          ...(effectiveApprovalKind ? { approvalKind: effectiveApprovalKind } : {}),
          ...(effectiveProposalId ? { proposalId: effectiveProposalId } : {}),
          ...(effectiveF2ProposalId ? { f2ProposalId: effectiveF2ProposalId } : {}),
          ...(effectiveReqId ? { requestId: effectiveReqId } : {}),
          ...(effectiveHoldRev !== undefined ? { holdRevision: effectiveHoldRev } : {}),
          ...(normalized.errorCode ? { errorCode: normalized.errorCode } : {}),
          ...(normalized.errorMessage ? { errorMessage: normalized.errorMessage } : {}),
          lastQueriedAt: nowIso,
          updatedAt: nowIso,
        })
      }

      // Step 7 (21-03 / 21-05): Sync machine-auth `pending_approval` (`request_id`) back to lease (NOT upload `proposal_id`!).
      if (normalized.status === 'pending_approval' && effectiveReqId && effectiveApprovalKind !== 'upload_proposal') {
        const freshLease = this.leases.getByInstanceKey(instanceKey)
        if (freshLease && freshLease.status === 'active' && (!freshLease.activeTaskRef || freshLease.activeTaskRef === taskRef)) {
          this.leases.updateControlStateByKey(instanceKey, {
            pendingApprovalRequestId: effectiveReqId,
            pendingApprovalTaskRef: taskRef,
            ...(effectiveHoldRev !== undefined ? { holdRevision: Math.max(effectiveHoldRev, freshLease.holdRevision ?? 0) } : {}),
          })
        }
      } else if (normalized.alreadyGrantedHold) {
        const freshLease = this.leases.getByInstanceKey(instanceKey)
        const parsedHold = parseHoldObject(normalized.alreadyGrantedHold)
        if (freshLease && freshLease.status === 'active' && parsedHold) {
          this.leases.updateMachineHoldByKey(instanceKey, parsedHold, effectiveHoldRev ?? parsedHold.holdRevision)
        }
      }

      return {
        ...res,
        operation_id: operationId,
        status: normalized.status,
        stop_polling: normalized.stopPolling,
        in_progress: normalized.inProgress,
        ...(isUploadOp ? { uploaded: normalized.status === 'succeeded' } : {}),
        ...(effectiveApprovalKind ? { approval_kind: effectiveApprovalKind } : {}),
        ...(effectiveProposalId ? { proposal_id: effectiveProposalId } : {}),
        ...(effectiveF2ProposalId ? { f2_proposal_id: effectiveF2ProposalId } : {}),
        ...(normalized.needsMaterialConfirmation ? { needs_material_confirmation: true } : {}),
        ...(!normalized.stopPolling ? { retry_after_ms: normalized.retryAfterMs ?? 500 } : {}),
        ...(normalized.reason ? { reason: normalized.reason } : {}),
        ...(normalized.terminalReason ? { terminal_reason: normalized.terminalReason } : {}),
        ...(normalized.jobId ? { job_id: normalized.jobId } : {}),
        ...(normalized.receiptId ? { receipt_id: normalized.receiptId } : {}),
        ...(normalized.batchId ? { batch_id: normalized.batchId } : {}),
        ...(normalized.resultRef ? { result_ref: normalized.resultRef } : {}),
        ...(normalized.attachedItems ? { attached_items: normalized.attachedItems } : {}),
        ...(normalized.displayMessage ? { display_message: normalized.displayMessage } : {}),
        ...(effectiveReqId ? { request_id: effectiveReqId } : {}),
        ...(effectiveHoldRev !== undefined ? { hold_revision: effectiveHoldRev } : {}),
      }
    })()

    this.inFlightLookups.set(coalesceKey, runQuery)
    try {
      return await runQuery
    } finally {
      if (this.inFlightLookups.get(coalesceKey) === runQuery) {
        this.inFlightLookups.delete(coalesceKey)
      }
    }
  }

  /**
   * Calls `finish_task` for the current (or specified) task execution.
   * - `waiting_approval`: ends model turn without closing the M run; keeps control heartbeat & pending request intact.
   * - `done` / `failed`: returns instance to standby without closing M run (only M closes the run).
   * - Idempotent for repeated calls with the same `(taskRef, taskRevision, outcome)`.
   */
  async finishTask(
    instanceKey: string,
    opts: {
      taskRef?: string
      taskRevision?: number
      outcome: 'done' | 'waiting_approval' | 'failed'
      summary: string
      artifactRefs?: string[]
      requestId?: string
      signal?: AbortSignal
    },
  ): Promise<Record<string, unknown>> {
    const lease = this.leases.getByInstanceKey(instanceKey)
    if (!lease || !lease.workerToken || !lease.runId) {
      throw new OpsApiError(401, 'auth_expired', `实例 ${instanceKey} 无有效租约`)
    }
    const taskRef = (opts.taskRef ?? lease.activeTaskRef ?? '').trim()
    const taskRevision = opts.taskRevision ?? lease.activeTaskRevision ?? 1
    if (!taskRef) {
      return { ok: true, already_finished: true }
    }
    const reqId = (opts.requestId ?? (opts.outcome === 'waiting_approval' ? lease.pendingApprovalRequestId : undefined) ?? '').trim() || undefined
    if (opts.outcome === 'waiting_approval') {
      if (!reqId) {
        throw new OpsApiError(400, 'invalid_parameters', 'finish_task(outcome="waiting_approval") 必须绑定有效的 request_id')
      }
      // Step 7 (21-03): Verify `waiting_approval` strictly belongs to the original task that initiated `request_id`!
      if (lease.pendingApprovalTaskRef && lease.pendingApprovalTaskRef !== taskRef && (!lease.pendingApprovalRequestId || lease.pendingApprovalRequestId === reqId)) {
        throw new OpsApiError(
          409,
          'version_conflict',
          `request_id=${reqId} 归属原任务 ${lease.pendingApprovalTaskRef}，禁止由任务 ${taskRef} 代封存`,
          { expected_task_ref: lease.pendingApprovalTaskRef, actual_task_ref: taskRef, request_id: reqId },
        )
      }
      const ops = Object.values(this.getOperations(instanceKey))
      const ownerOp = ops.find(o => o.requestId === reqId)
      if (ownerOp && ownerOp.taskRef !== taskRef) {
        throw new OpsApiError(
          409,
          'version_conflict',
          `request_id=${reqId} 由任务 ${ownerOp.taskRef} 发起，禁止关联到任务 ${taskRef}`,
          { expected_task_ref: ownerOp.taskRef, actual_task_ref: taskRef, request_id: reqId },
        )
      }
    }

    // Step 7 / v1.2 §5: Idempotency key includes `(taskRef, taskRevision)` comparing BOTH `outcome` AND `request_id`.
    // Same `(outcome, request_id)` returns prior receipt; conflicting outcome or conflicting request_id -> `409 version_conflict`!
    const taskKey = `${taskRef}:${taskRevision}`
    let finishedMap = this.finishedTasksByInstance.get(instanceKey)
    if (!finishedMap) {
      finishedMap = new Map()
      this.finishedTasksByInstance.set(instanceKey, finishedMap)
    }
    const prevRecord = finishedMap.get(taskKey)
    if (prevRecord) {
      if (prevRecord.outcome === opts.outcome && (prevRecord.requestId ?? '') === (reqId ?? '')) {
        return prevRecord.receipt
      }
      throw new OpsApiError(
        409,
        'version_conflict',
        `任务 ${taskRef}@${taskRevision} 已以 (${prevRecord.outcome}, request_id=${prevRecord.requestId ?? ''}) 结束，与本次 (${opts.outcome}, request_id=${reqId ?? ''}) 冲突`,
        {
          task_ref: taskRef,
          revision: taskRevision,
          existing_outcome: prevRecord.outcome,
          existing_request_id: prevRecord.requestId ?? null,
          attempted_outcome: opts.outcome,
          attempted_request_id: reqId ?? null,
        },
      )
    }

    const client = this.leases.clientForInstance(instanceKey)
    let receipt: Record<string, unknown>
    try {
      receipt = await client.mcpFinishTask(
        lease.woId,
        lease.runId,
        {
          task_ref: taskRef,
          revision: taskRevision,
          outcome: opts.outcome,
          summary: opts.summary,
          ...(opts.artifactRefs?.length ? { artifact_refs: opts.artifactRefs } : {}),
          ...(reqId ? { request_id: reqId } : {}),
        },
        opts.signal,
      )
    } catch (error) {
      // A05 §4: On ambiguous / timeout / empty-body finish_task response, NEVER treat as completed or close instance!
      // Perform read-only `get_task` check against original `(task_ref, revision)` to see if Center confirmed it.
      const classified = classifySideEffectError(error)
      if (classified.isUnknownAmbiguous || isTransportOrTimeoutError(error)) {
        const verified = await this.verifyFinishedTaskViaGetTask(instanceKey, lease, {
          taskRef,
          taskRevision,
          outcome: opts.outcome,
          requestId: reqId,
          signal: opts.signal,
        })
        if (verified) {
          receipt = verified
        } else {
          throw new OpsApiError(
            503,
            'unknown',
            `finish_task(${taskRef}@${taskRevision}) 回包未确认，经核对原任务尚未进入 ${opts.outcome} 终态（已保留当前运行与实例，未误判为已完成），请稍后查询原任务状态核对。`,
            {
              task_ref: taskRef,
              revision: taskRevision,
              outcome: opts.outcome,
              status: 'unknown',
              retryable: false,
              stop_polling: false,
              in_progress: true,
              reason: 'unconfirmed_finish_task',
            },
          )
        }
      } else {
        throw error
      }
    }

    // A05 §3: Verify `finish_task` receipt matches `(task_ref, revision, outcome, state, receipt_id)` BEFORE writing local state!
    const check = validateFinishTaskReceipt(receipt, {
      taskRef,
      taskRevision,
      outcome: opts.outcome,
      requestId: reqId,
    })
    if (!check.valid) {
      // Do NOT write local finished state on unconfirmed/mismatched receipt; consult `get_task` once for authoritative truth
      const verified = check.ambiguous
        ? await this.verifyFinishedTaskViaGetTask(instanceKey, lease, {
          taskRef,
          taskRevision,
          outcome: opts.outcome,
          requestId: reqId,
          signal: opts.signal,
        })
        : null
      if (verified) {
        receipt = verified
      } else {
        throw new OpsApiError(
          check.ambiguous ? 503 : 409,
          check.ambiguous ? 'unknown' : 'finish_receipt_mismatch',
          `finish_task(${taskRef}@${taskRevision}) 回执校验未通过（${check.reason}），未写入本地完成态且已保留当前实例运行。`,
          {
            task_ref: taskRef,
            revision: taskRevision,
            expected_outcome: opts.outcome,
            ...(reqId ? { expected_request_id: reqId } : {}),
            status: check.ambiguous ? 'unknown' : 'mismatch',
            reason: check.reason,
          },
        )
      }
    }

    const receiptStateLower = String(receipt.state ?? '').trim().toLowerCase()
    const preservedContinuation = receipt.ok === true && (receipt.already_approved === true || receipt.preserved_continuation === true)
    const preservedCancelled = receipt.ok === true && receipt.preserved_cancelled === true && (receiptStateLower === 'cancelled' || receiptStateLower === 'canceled')
    const alreadyDecided = receipt.ok === true && receipt.already_decided === true && (receiptStateLower === 'failed' || receiptStateLower === 'cancelled' || receiptStateLower === 'canceled')

    finishedMap.set(taskKey, { outcome: opts.outcome, requestId: reqId, receipt })
    const sealedInboxState: PersistedTaskQueueItem['state'] = preservedContinuation
      ? 'done'
      : preservedCancelled
        ? 'expired'
        : alreadyDecided
          ? (receiptStateLower === 'failed' ? 'failed' : 'expired')
          : opts.outcome
    this.markInboxTaskState(instanceKey, taskRef, taskRevision, sealedInboxState)

    // Only update activeTaskRef if this finish corresponds to the currently active task;
    // keep `lease.status === 'active'`, `runId`, `instanceId`, workspace, and lease intact for next `@` or approval return!
    const isCurrentTask = lease.activeTaskRef === taskRef && (lease.activeTaskRevision ?? 1) === taskRevision
    if (isCurrentTask) {
      if (preservedContinuation || preservedCancelled || alreadyDecided) {
        this.leases.updateControlStateByKey(instanceKey, {
          activeTaskState: alreadyDecided && receiptStateLower === 'failed' ? 'failed' : 'idle',
          activeTaskRef: undefined,
          activeTaskRevision: undefined,
          pendingApprovalRequestId: undefined,
          pendingApprovalTaskRef: undefined,
        })
      } else {
        this.leases.updateControlStateByKey(instanceKey, {
          activeTaskState: opts.outcome,
          ...(opts.outcome === 'waiting_approval'
            ? {
              pendingApprovalRequestId: reqId,
              pendingApprovalTaskRef: taskRef,
            }
            : {
              activeTaskRef: undefined,
              activeTaskRevision: undefined,
              pendingApprovalRequestId: undefined,
              pendingApprovalTaskRef: undefined,
            }),
        })
      }
    }

    return receipt
  }

  /**
   * Read-only verification of original `(task_ref, revision)` via `get_task` after an ambiguous `finish_task` response (A05 §4).
   * Returns a normalized verified receipt ONLY when Center authoritatively reports the exact expected finished state.
   */
  private async verifyFinishedTaskViaGetTask(
    instanceKey: string,
    lease: PersistedWorkerLease,
    expected: {
      taskRef: string
      taskRevision: number
      outcome: 'done' | 'waiting_approval' | 'failed'
      requestId?: string
      signal?: AbortSignal
    },
  ): Promise<Record<string, unknown> | null> {
    try {
      const client = this.leases.clientForInstance(instanceKey)
      const taskRes = await client.mcpGetTask(
        lease.woId,
        lease.runId,
        { task_ref: expected.taskRef, revision: expected.taskRevision },
        expected.signal,
      )
      const taskObj = taskRes.task && typeof taskRes.task === 'object' && !Array.isArray(taskRes.task)
        ? (taskRes.task as Record<string, unknown>)
        : taskRes
      const remoteState = String(taskObj.state ?? taskObj.status ?? '').trim().toLowerCase()
      const remoteOutcome = String(taskObj.outcome ?? '').trim().toLowerCase()
      if (!doesFinishStateMatchOutcome(remoteState, expected.outcome) && remoteOutcome !== expected.outcome) {
        return null
      }
      const check = validateFinishTaskReceipt(taskObj, expected, { requireExplicitStateOrOutcome: true })
      if (!check.valid) return null
      return {
        ...taskObj,
        task_ref: expected.taskRef,
        revision: expected.taskRevision,
        outcome: expected.outcome,
        state: remoteState || expected.outcome,
        ...(expected.requestId ? { request_id: expected.requestId } : {}),
        verified_via_get_task: true,
      }
    } catch {
      return null
    }
  }

  private markInboxTaskState(
    instanceKey: string,
    taskRef: string,
    taskRevision: number,
    state: PersistedTaskQueueItem['state'],
  ): void {
    const inbox = this.getTaskInbox(instanceKey)
    let changed = false
    const next = inbox.map(item => {
      if (item.taskRef === taskRef && item.taskRevision === taskRevision && item.state !== state) {
        changed = true
        return { ...item, state }
      }
      return item
    })
    if (changed) this.store.set(KV.ops.taskInboxByInstance(instanceKey), next)
  }

  /** Helper returning the currently bound `instanceKey` for a `ticketId` (exact multi-instance lookup). */
  instanceKeyForTicket(ticketId: string): string | undefined {
    const lease = this.leases.getByTicket(ticketId)
    return lease ? leaseKeyOf(lease) : undefined
  }
}
