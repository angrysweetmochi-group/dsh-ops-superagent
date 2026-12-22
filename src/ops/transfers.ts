/**
 * Per-instance asynchronous file transfer manager for D Organization Workers (CM-013).
 *
 * Responsibilities:
 * - Drives unified T transfer tickets (`upload-ticket` / `download-ticket`) with single-stream
 *   constant-memory background I/O (NO client 100 MiB chunk loop, NO whole-file RAM buffering,
 *   NO Bearer token on data-plane URLs).
 * - Implements `wait_ms` fast-path (default 1500 ms, clamped 0..15000 ms): small files return
 *   `completed` + `batch_id` / `saved_path` in one call; slow/large files return immediately with
 *   `async: true` + `status: "uploading" | "downloading"` + `transfer_id` so the LLM never blocks.
 * - Background streams run under a dedicated `AbortController` detached from per-turn tool signals,
 *   so legitimate transfers survive normal turn completion (`standby`), while Worker pause / stop /
 *   revoke / SSE closed / `ops_transfer_cancel` / runtime shutdown abort them immediately and clean
 *   up `.part.<transfer_id>` files.
 * - Reconciles local download disk readiness (`local_ready`, `saved_path`) with T remote status so
 *   callers never read a `.part` file before SHA-256 verification and atomic rename complete.
 */
import { stat, unlink } from 'node:fs/promises'
import { basename, extname, join } from 'node:path'
import {
  AGENT_LARGE_FILE_APPROVAL_THRESHOLD_BYTES,
  OpsApiError,
  extractCompletedBatchId,
  freezeAndHashLocalFile,
  guessMimeType,
  isStandardImageFile,
  type OpsApiClient,
  type OpsArtifactRole,
} from './client.ts'

export const DEFAULT_TRANSFER_WAIT_MS = 1500
export const MAX_TRANSFER_WAIT_MS = 15_000
const MAX_RETAINED_TERMINAL_RECORDS = 200

export function clampTransferWaitMs(raw?: number): number {
  if (raw === undefined || raw === null || !Number.isFinite(raw)) return DEFAULT_TRANSFER_WAIT_MS
  return Math.max(0, Math.min(MAX_TRANSFER_WAIT_MS, Math.trunc(raw)))
}

function sanitizeFilename(raw: string): string {
  const clean = basename(raw || 'file.bin').replace(/[<>:"/\\|?*\x00-\x1f]/g, '_').trim()
  return clean || 'file.bin'
}

function sanitizePartSuffix(transferId: string): string {
  const clean = transferId.replace(/[^A-Za-z0-9_.-]/g, '_').slice(0, 64)
  return clean || `tx_${Date.now()}`
}

function roundPercent(transferred: number, total: number): number {
  if (total <= 0) return 0
  return Math.min(100, Math.round((transferred * 1000) / total) / 10)
}

function isActiveLocalStatus(status: LocalTransferRecord['status']): boolean {
  return status === 'open' || status === 'uploading' || status === 'downloading' || status === 'finalizing'
}

async function raceWithWaitMs(
  donePromise: Promise<void>,
  waitMs: number,
  controlSignal?: AbortSignal,
): Promise<boolean> {
  if (waitMs <= 0) return false
  if (controlSignal?.aborted) return false
  let finished = false
  let timer: ReturnType<typeof setTimeout> | undefined
  const onDone = donePromise.then(() => { finished = true }, () => { finished = true })
  const timeoutPromise = new Promise<void>(resolve => {
    timer = setTimeout(resolve, waitMs)
    if (typeof timer === 'object' && 'unref' in timer) timer.unref()
  })
  let onAbort: (() => void) | undefined
  const raceList: Promise<void>[] = [onDone, timeoutPromise]
  if (controlSignal) {
    raceList.push(new Promise<void>(resolve => {
      onAbort = () => resolve()
      controlSignal.addEventListener('abort', onAbort, { once: true })
    }))
  }
  try {
    await Promise.race(raceList)
  } finally {
    if (timer !== undefined) clearTimeout(timer)
    if (controlSignal && onAbort) controlSignal.removeEventListener('abort', onAbort)
  }
  return finished
}

export interface LocalTransferRecord {
  readonly transferId: string
  readonly uploadId?: string
  readonly workOrderId: string
  instanceKey: string
  readonly direction: 'upload' | 'download'
  readonly filename: string
  readonly filePath?: string
  readonly savedPath?: string
  readonly partPath?: string
  readonly batchId?: string
  readonly relPath?: string
  readonly proposalId?: string
  totalBytes: number
  transferredBytes: number
  speedBps: number
  status: 'open' | 'uploading' | 'downloading' | 'finalizing' | 'completed' | 'cancelled' | 'failed'
  localReady: boolean
  sha256?: string
  sha256Verified?: boolean
  contentType?: string
  isImage?: boolean
  resultBatchId?: string
  errorCode?: string
  errorMessage?: string
  lastError?: unknown
  receipt?: Record<string, unknown>
  readonly startedAt: string
  updatedAt: string
  completedAt?: string
  readonly abortController: AbortController
  donePromise?: Promise<void>
  readonly client: OpsApiClient
}

export interface StartAsyncUploadParams {
  instanceKey: string
  woId: string
  runId: string
  client: OpsApiClient
  filePath: string
  artifactRole?: OpsArtifactRole
  sourceBatchId?: string
  compareLabel?: string
  note?: string
  category?: string
  postToChat?: boolean
  proposalId?: string
  expectedSha256?: string
  expectedSizeBytes?: number
  largeFileThresholdBytes?: number
  waitMs?: number
  maxRetries?: number
  operationId?: string
  controlSignal?: AbortSignal
  onCompleted?: (result: Record<string, unknown>) => void
  onFailed?: (error: unknown) => void
}

export interface StartAsyncDownloadParams {
  instanceKey: string
  woId: string
  client: OpsApiClient
  batchId: string
  relPath?: string
  saveName?: string
  workDir: string
  waitMs?: number
  maxRetries?: number
  controlSignal?: AbortSignal
}

/** Manages per-instance non-blocking background ticket uploads and downloads for Organization Workers. */
export class WorkerTransferManager {
  private readonly recordsByTransferId = new Map<string, LocalTransferRecord>()
  private readonly transferIdByUploadId = new Map<string, string>()

  private registerRecord(rec: LocalTransferRecord): void {
    this.recordsByTransferId.set(rec.transferId, rec)
    if (rec.uploadId) {
      this.transferIdByUploadId.set(rec.uploadId, rec.transferId)
    }
    this.pruneTerminalRecords()
  }

  private pruneTerminalRecords(): void {
    const terminals: LocalTransferRecord[] = []
    for (const rec of this.recordsByTransferId.values()) {
      if (!isActiveLocalStatus(rec.status)) terminals.push(rec)
    }
    if (terminals.length <= MAX_RETAINED_TERMINAL_RECORDS) return
    terminals.sort((a, b) => a.updatedAt.localeCompare(b.updatedAt))
    const toRemove = terminals.length - MAX_RETAINED_TERMINAL_RECORDS
    for (let i = 0; i < toRemove; i++) {
      const dead = terminals[i]!
      this.recordsByTransferId.delete(dead.transferId)
      if (dead.uploadId && this.transferIdByUploadId.get(dead.uploadId) === dead.transferId) {
        this.transferIdByUploadId.delete(dead.uploadId)
      }
    }
  }

  findLocalRecord(instanceKey: string, transferOrUploadId: string): LocalTransferRecord | undefined {
    const key = transferOrUploadId.trim()
    if (!key) return undefined
    const direct = this.recordsByTransferId.get(key)
    if (direct && direct.instanceKey === instanceKey) return direct
    const mappedTid = this.transferIdByUploadId.get(key)
    if (mappedTid) {
      const byUpload = this.recordsByTransferId.get(mappedTid)
      if (byUpload && byUpload.instanceKey === instanceKey) return byUpload
    }
    return undefined
  }

  /** Returns true when `proposalId` is already being streamed in the background on `instanceKey`. */
  isProposalUploading(instanceKey: string, proposalId: string): boolean {
    const pid = proposalId.trim()
    if (!pid) return false
    for (const rec of this.recordsByTransferId.values()) {
      if (
        rec.instanceKey === instanceKey
        && rec.direction === 'upload'
        && rec.proposalId === pid
        && isActiveLocalStatus(rec.status)
      ) {
        return true
      }
    }
    return false
  }

  /** Lists currently active local background transfers for `instanceKey`. */
  listActiveForInstance(instanceKey: string): LocalTransferRecord[] {
    const out: LocalTransferRecord[] = []
    for (const rec of this.recordsByTransferId.values()) {
      if (rec.instanceKey === instanceKey && isActiveLocalStatus(rec.status)) {
        out.push(rec)
      }
    }
    return out
  }

  /** Updates in-memory instance key ownership when a placeholder/legacy key re-indexes to a bound key. */
  rekeyInstance(oldKey: string, newKey: string): void {
    if (!oldKey || !newKey || oldKey === newKey) return
    for (const rec of this.recordsByTransferId.values()) {
      if (rec.instanceKey === oldKey) {
        rec.instanceKey = newKey
      }
    }
  }

  /**
   * Immediately aborts every active background upload/download owned by `instanceKey`, cleans up any
   * `.part` files, and best-effort notifies T to cancel server-side tickets & clear UI progress bars.
   */
  abortInstanceTransfers(
    instanceKey: string,
    reason = 'worker_halted',
    opts: { cancelRemote?: boolean } = {},
  ): number {
    let count = 0
    const nowIso = new Date().toISOString()
    for (const rec of this.recordsByTransferId.values()) {
      if (rec.instanceKey !== instanceKey || !isActiveLocalStatus(rec.status)) continue
      count++
      rec.status = 'cancelled'
      rec.errorCode = 'cancelled'
      rec.errorMessage = reason
      rec.localReady = false
      rec.updatedAt = nowIso
      rec.completedAt = nowIso
      if (!rec.abortController.signal.aborted) {
        rec.abortController.abort(new Error(reason))
      }
      if (rec.partPath) {
        void unlink(rec.partPath).catch(() => {})
      }
      if (opts.cancelRemote !== false) {
        void rec.client.cancelTransfer(
          rec.workOrderId,
          rec.transferId,
          reason,
          AbortSignal.timeout(3_000),
        ).catch(() => {})
      }
    }
    return count
  }

  /** Aborts every active local background transfer across all Workers (e.g. runtime shutdown). */
  abortAllTransfers(reason = 'runtime_shutdown'): number {
    const keys = new Set<string>()
    for (const rec of this.recordsByTransferId.values()) {
      if (isActiveLocalStatus(rec.status)) keys.add(rec.instanceKey)
    }
    let total = 0
    for (const key of keys) {
      total += this.abortInstanceTransfers(key, reason, { cancelRemote: true })
    }
    return total
  }

  /**
   * Starts an asynchronous ticket-based upload. Returns immediately with `completed` + `batch_id` if
   * finished within `waitMs`, or `{ ok: true, async: true, status: "uploading", transfer_id, upload_id }`
   * while streaming continues in the host background.
   */
  async startUpload(params: StartAsyncUploadParams): Promise<Record<string, unknown>> {
    const info = await stat(params.filePath)
    const initialSize = info.size
    if (initialSize <= 0) {
      throw new OpsApiError(422, 'empty_file', `待上传文件为空：${basename(params.filePath)}`)
    }
    const name = basename(params.filePath)
    const stem = name.slice(0, name.length - extname(name).length) || name
    const mime = guessMimeType(name)
    const role: OpsArtifactRole = params.artifactRole ?? (isStandardImageFile(name) ? 'compare_image' : 'file')
    const postToChat = params.postToChat ?? true
    const largeFileThreshold = params.largeFileThresholdBytes ?? AGENT_LARGE_FILE_APPROVAL_THRESHOLD_BYTES
    const cleanProposalId = params.proposalId?.trim() || undefined
    const requiresProposalPreHash = initialSize > largeFileThreshold || Boolean(cleanProposalId)

    let totalBytes = initialSize
    let precomputedSha256: string | undefined
    let frozenMtimeMs: number | undefined

    if (requiresProposalPreHash) {
      const frozen = await freezeAndHashLocalFile(params.filePath)
      totalBytes = frozen.size
      precomputedSha256 = frozen.sha256
      frozenMtimeMs = frozen.mtimeMs
      if (params.expectedSizeBytes !== undefined && frozen.size !== params.expectedSizeBytes) {
        throw new OpsApiError(
          409,
          'source_changed',
          `原审批文件大小已变化（原 ${params.expectedSizeBytes} 字节，现 ${frozen.size} 字节），已停止上传，请重新发起审批`,
          { proposal_id: cleanProposalId ?? null, expected_size: params.expectedSizeBytes, actual_size: frozen.size },
        )
      }
      if (params.expectedSha256 && frozen.sha256 !== params.expectedSha256.trim().toLowerCase()) {
        throw new OpsApiError(
          409,
          'source_changed',
          `原审批文件摘要已变化，已停止上传，请确认原件未改动或重新发起审批`,
          { proposal_id: cleanProposalId ?? null, expected_sha256: params.expectedSha256.trim().toLowerCase(), actual_sha256: frozen.sha256 },
        )
      }
    }

    let ticketRes: Record<string, unknown>
    try {
      ticketRes = await params.client.createUploadTicket(
        params.woId,
        {
          filename: name,
          total_bytes: totalBytes,
          mime_type: mime,
          note: params.note ?? '',
          category: params.category ?? '',
          post_to_chat: postToChat,
          artifact_role: role,
          compare_label: params.compareLabel ?? stem,
          source_batch_id: params.sourceBatchId ?? '',
          ...(precomputedSha256 ? { expected_sha256: precomputedSha256 } : {}),
          ...(cleanProposalId ? { proposal_id: cleanProposalId } : {}),
          ...(params.operationId ? { operation_id: params.operationId } : {}),
        },
        params.controlSignal,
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
      const immediate = {
        ...ticketRes,
        ok: true,
        async: false,
        status: 'completed',
        in_progress: false,
        upload_channel: 'transfer_ticket',
        total_bytes: totalBytes,
        ...(cleanProposalId ? { proposal_id: cleanProposalId } : {}),
      }
      params.onCompleted?.(immediate)
      return immediate
    }

    const transferId = String(ticketRes.transfer_id ?? '').trim()
    const uploadId = String(ticketRes.upload_id ?? '').trim() || undefined
    const uploadUrl = String(ticketRes.upload_url ?? '').trim()
    if (!transferId || !uploadUrl) {
      throw new OpsApiError(502, 'missing_transfer_url', `transfers/upload-ticket for ${params.woId} 缺少 transfer_id 或 upload_url`)
    }

    const nowIso = new Date().toISOString()
    const ac = new AbortController()
    const rec: LocalTransferRecord = {
      transferId,
      ...(uploadId ? { uploadId } : {}),
      workOrderId: params.woId,
      instanceKey: params.instanceKey,
      direction: 'upload',
      filename: name,
      filePath: params.filePath,
      ...(cleanProposalId ? { proposalId: cleanProposalId } : {}),
      totalBytes,
      transferredBytes: Number(ticketRes.received_bytes ?? 0) || 0,
      speedBps: 0,
      status: 'uploading',
      localReady: false,
      ...(precomputedSha256 ? { sha256: precomputedSha256 } : {}),
      startedAt: nowIso,
      updatedAt: nowIso,
      abortController: ac,
      client: params.client,
    }
    this.registerRecord(rec)

    const donePromise = (async () => {
      try {
        const res = await params.client.streamUploadToTicketUrl(uploadUrl, params.filePath, {
          totalBytes,
          expectedSha256: precomputedSha256,
          woId: params.woId,
          transferId,
          maxRetries: params.maxRetries ?? 4,
          signal: ac.signal,
          onProgress: sample => {
            rec.transferredBytes = sample.transferredBytes
            rec.speedBps = sample.speedBps
            rec.updatedAt = new Date().toISOString()
          },
        })
        if (ac.signal.aborted || rec.status === 'cancelled') return
        const doneAt = new Date().toISOString()
        const batchId = extractCompletedBatchId(res)
        rec.status = 'completed'
        rec.transferredBytes = totalBytes
        rec.localReady = true
        if (batchId) rec.resultBatchId = batchId
        const resSha = String(res.sha256 ?? precomputedSha256 ?? '').trim()
        if (resSha) rec.sha256 = resSha
        rec.receipt = res
        rec.updatedAt = doneAt
        rec.completedAt = doneAt
        const merged = {
          ...res,
          ok: true,
          status: 'completed',
          upload_channel: 'transfer_ticket',
          transfer_id: transferId,
          ...(uploadId ? { upload_id: uploadId } : {}),
          ...(batchId ? { batch_id: batchId } : {}),
          ...(resSha ? { sha256: resSha } : {}),
          total_bytes: totalBytes,
          received_bytes: totalBytes,
          ...(cleanProposalId ? { proposal_id: cleanProposalId } : {}),
        }
        try { params.onCompleted?.(merged) } catch { /* best-effort persistence */ }
      } catch (err) {
        const errAt = new Date().toISOString()
        rec.lastError = err
        rec.updatedAt = errAt
        rec.completedAt = errAt
        if (ac.signal.aborted || rec.status === 'cancelled') {
          rec.status = 'cancelled'
          rec.errorCode = rec.errorCode || 'cancelled'
          rec.errorMessage = rec.errorMessage || (err instanceof Error ? err.message : '上传已取消')
          return
        }
        rec.status = 'failed'
        if (err instanceof OpsApiError) {
          rec.errorCode = err.code
          rec.errorMessage = err.rawMessage
          const shouldCancelRemote = err.code === 'source_changed'
            || err.code === 'control_halted'
            || err.code === 'admin_override_stop'
            || err.code === 'worker_stopped'
            || err.status === 422
          if (shouldCancelRemote) {
            void params.client.cancelTransfer(params.woId, transferId, err.code, AbortSignal.timeout(3_000)).catch(() => {})
          }
        } else {
          rec.errorCode = 'upload_failed'
          rec.errorMessage = err instanceof Error ? err.message : String(err)
        }
        try { params.onFailed?.(err) } catch { /* best-effort persistence */ }
      }
    })()
    rec.donePromise = donePromise

    const waitMs = clampTransferWaitMs(params.waitMs)
    await raceWithWaitMs(donePromise, waitMs, params.controlSignal)

    if (rec.status === 'completed') {
      const receipt = rec.receipt ?? {}
      return {
        ...receipt,
        ok: true,
        async: false,
        status: 'completed',
        phase: 'completed',
        in_progress: false,
        upload_channel: 'transfer_ticket',
        transfer_id: rec.transferId,
        ...(rec.uploadId ? { upload_id: rec.uploadId } : {}),
        ...(rec.resultBatchId ? { batch_id: rec.resultBatchId } : {}),
        ...(rec.sha256 ? { sha256: rec.sha256 } : {}),
        filename: rec.filename,
        total_bytes: rec.totalBytes,
        received_bytes: rec.totalBytes,
        ...(cleanProposalId ? { proposal_id: cleanProposalId } : {}),
      }
    }

    if (rec.status === 'failed') {
      throw rec.lastError ?? new OpsApiError(502, rec.errorCode || 'upload_failed', rec.errorMessage || '上传失败')
    }

    if (rec.status === 'cancelled') {
      return {
        ok: false,
        async: false,
        status: 'cancelled',
        phase: 'cancelled',
        in_progress: false,
        transfer_id: rec.transferId,
        ...(rec.uploadId ? { upload_id: rec.uploadId } : {}),
        error_code: rec.errorCode || 'cancelled',
        message: rec.errorMessage || '上传已取消',
      }
    }

    return {
      ok: true,
      async: true,
      status: 'uploading',
      phase: 'uploading',
      in_progress: true,
      upload_channel: 'transfer_ticket',
      transfer_id: rec.transferId,
      upload_id: rec.uploadId ?? null,
      filename: rec.filename,
      total_bytes: rec.totalBytes,
      transferred_bytes: rec.transferredBytes,
      percent: roundPercent(rec.transferredBytes, rec.totalBytes),
      ...(cleanProposalId ? { proposal_id: cleanProposalId } : {}),
      message: `文件 ${rec.filename} 已转入后台流式上传（transfer_id=${rec.transferId}），切勿死等；可继续后续分析，需要引用落盘 batch_id 时调用 ops_transfer_status 查询。`,
      next_action: `切勿轮询死等；需要确认完成与 batch_id 时调用 ops_transfer_status({ transfer_id: "${rec.transferId}" })，需要中止时调用 ops_transfer_cancel({ transfer_id: "${rec.transferId}" })。`,
    }
  }

  /**
   * Starts an asynchronous streaming ticket download directly into `attachments/<name>.part.<transfer_id>`,
   * verifying SHA-256 and atomically renaming to `attachments/<name>`.
   */
  async startDownload(params: StartAsyncDownloadParams): Promise<Record<string, unknown>> {
    const formatArchivePending = (detail: Record<string, unknown>, message?: string): Record<string, unknown> => ({
      ok: false,
      ready: false,
      status: 'archive_recall_pending',
      code: String(detail.code ?? 'archive_recall_pending') || 'archive_recall_pending',
      http_status: 202,
      batch_id: params.batchId,
      rel_path: params.relPath ?? '',
      saved_path: null,
      bytes: 0,
      ...(detail.recall_id ? { recall_id: detail.recall_id } : {}),
      ...(detail.recall ? { recall: detail.recall } : {}),
      ...(detail.read_source ? { read_source: detail.read_source } : {}),
      message: message || String(detail.message ?? '') || '历史材料已归档，正在后台调取准备中（HTTP 202 等待态，并非附件正文），请就绪后重试下载。',
      next_action: '归档文件尚未就绪，未保存任何附件字节；请等待调取完成后再次调用 ops_download_file 获取正文。',
    })

    let ticketRes: Record<string, unknown>
    try {
      ticketRes = await params.client.createDownloadTicket(
        params.woId,
        {
          batch_id: params.batchId,
          ...(params.relPath ? { rel_path: params.relPath } : {}),
        },
        params.controlSignal,
      )
    } catch (error) {
      if (error instanceof OpsApiError && (error.status === 202 || error.code === 'archive_recall_pending')) {
        const detail = error.detail && typeof error.detail === 'object' ? (error.detail as Record<string, unknown>) : {}
        return formatArchivePending(detail, error.rawMessage)
      }
      throw error
    }

    const tkStatus = String(ticketRes.status ?? '').trim().toLowerCase()
    const tkCode = String(ticketRes.code ?? '').trim().toLowerCase()
    if (
      ticketRes.http_status === 202
      || tkStatus === 'archive_recall_pending'
      || tkCode === 'archive_recall_pending'
      || ticketRes.ready === false
    ) {
      return formatArchivePending(ticketRes)
    }

    const transferId = String(ticketRes.transfer_id ?? '').trim()
    const downloadUrl = String(ticketRes.download_url ?? '').trim()
    if (!transferId || !downloadUrl) {
      throw new OpsApiError(502, 'missing_transfer_url', `transfers/download-ticket for ${params.woId} 缺少 transfer_id 或 download_url`)
    }

    const remoteFilename = String(ticketRes.filename ?? '').trim()
    const inferred = remoteFilename || (params.relPath ? basename(params.relPath) : `${params.batchId}.bin`)
    const fileName = sanitizeFilename(params.saveName || inferred)
    const dir = join(params.workDir, 'attachments')
    const savedPath = join(dir, fileName)
    const partPath = join(dir, `${fileName}.part.${sanitizePartSuffix(transferId)}`)
    const expectedSize = Number(ticketRes.size_bytes ?? ticketRes.total_bytes ?? 0)
    const expectedSha = String(ticketRes.sha256 ?? '').trim().toLowerCase()

    const nowIso = new Date().toISOString()
    const ac = new AbortController()
    const rec: LocalTransferRecord = {
      transferId,
      workOrderId: params.woId,
      instanceKey: params.instanceKey,
      direction: 'download',
      filename: fileName,
      savedPath,
      partPath,
      batchId: params.batchId,
      relPath: params.relPath ?? '',
      totalBytes: Number.isFinite(expectedSize) && expectedSize > 0 ? Math.trunc(expectedSize) : 0,
      transferredBytes: 0,
      speedBps: 0,
      status: 'downloading',
      localReady: false,
      ...(expectedSha ? { sha256: expectedSha } : {}),
      startedAt: nowIso,
      updatedAt: nowIso,
      abortController: ac,
      client: params.client,
    }
    this.registerRecord(rec)

    const donePromise = (async () => {
      try {
        const res = await params.client.streamDownloadFromTicketUrl(downloadUrl, savedPath, partPath, {
          expectedSizeBytes: rec.totalBytes > 0 ? rec.totalBytes : undefined,
          expectedSha256: expectedSha || undefined,
          maxRetries: params.maxRetries ?? 4,
          signal: ac.signal,
          onProgress: sample => {
            rec.transferredBytes = sample.transferredBytes
            if (sample.totalBytes > 0) rec.totalBytes = sample.totalBytes
            rec.speedBps = sample.speedBps
            rec.updatedAt = new Date().toISOString()
          },
        })
        if (ac.signal.aborted || rec.status === 'cancelled') {
          await unlink(partPath).catch(() => {})
          return
        }
        const doneAt = new Date().toISOString()
        const isImage = /^image\//i.test(res.contentType) || /\.(png|jpe?g|webp|gif|bmp|svg)$/i.test(fileName)
        rec.status = 'completed'
        rec.localReady = true
        rec.totalBytes = res.bytes
        rec.transferredBytes = res.bytes
        rec.sha256 = res.sha256
        rec.sha256Verified = res.sha256Verified
        rec.contentType = res.contentType
        rec.isImage = isImage
        rec.updatedAt = doneAt
        rec.completedAt = doneAt
      } catch (err) {
        const errAt = new Date().toISOString()
        rec.lastError = err
        rec.localReady = false
        rec.updatedAt = errAt
        rec.completedAt = errAt
        if (ac.signal.aborted || rec.status === 'cancelled') {
          rec.status = 'cancelled'
          rec.errorCode = rec.errorCode || 'cancelled'
          rec.errorMessage = rec.errorMessage || (err instanceof Error ? err.message : '下载已取消')
          return
        }
        rec.status = 'failed'
        if (err instanceof OpsApiError) {
          rec.errorCode = err.code
          rec.errorMessage = err.rawMessage
        } else {
          rec.errorCode = 'download_failed'
          rec.errorMessage = err instanceof Error ? err.message : String(err)
        }
      }
    })()
    rec.donePromise = donePromise

    const waitMs = clampTransferWaitMs(params.waitMs)
    await raceWithWaitMs(donePromise, waitMs, params.controlSignal)

    if (rec.status === 'completed' && rec.localReady) {
      return {
        ok: true,
        async: false,
        ready: true,
        local_ready: true,
        status: 'completed',
        in_progress: false,
        transfer_id: rec.transferId,
        batch_id: params.batchId,
        rel_path: params.relPath ?? '',
        saved_path: rec.savedPath,
        bytes: rec.transferredBytes,
        sha256: rec.sha256,
        sha256_verified: Boolean(rec.sha256Verified),
        content_type: rec.contentType ?? 'application/octet-stream',
        is_image: Boolean(rec.isImage),
      }
    }

    if (rec.status === 'failed') {
      const err = rec.lastError
      if (err instanceof OpsApiError && (err.status === 202 || err.code === 'archive_recall_pending')) {
        const detail = err.detail && typeof err.detail === 'object' ? (err.detail as Record<string, unknown>) : {}
        return formatArchivePending(detail, err.rawMessage)
      }
      throw err ?? new OpsApiError(502, rec.errorCode || 'download_failed', rec.errorMessage || '下载失败')
    }

    if (rec.status === 'cancelled') {
      return {
        ok: false,
        async: false,
        ready: false,
        local_ready: false,
        status: 'cancelled',
        in_progress: false,
        transfer_id: rec.transferId,
        batch_id: params.batchId,
        rel_path: params.relPath ?? '',
        saved_path: null,
        error_code: rec.errorCode || 'cancelled',
        message: rec.errorMessage || '下载已取消',
      }
    }

    return {
      ok: true,
      async: true,
      ready: false,
      local_ready: false,
      status: 'downloading',
      phase: 'downloading',
      in_progress: true,
      transfer_id: rec.transferId,
      batch_id: params.batchId,
      rel_path: params.relPath ?? '',
      filename: rec.filename,
      target_path: rec.savedPath,
      saved_path: null,
      total_bytes: rec.totalBytes,
      transferred_bytes: rec.transferredBytes,
      percent: roundPercent(rec.transferredBytes, rec.totalBytes),
      message: `文件 ${rec.filename} 已转入后台流式下载（transfer_id=${rec.transferId}），切勿死等；需要读取本地文件前请调用 ops_transfer_status 确认落盘完成（local_ready=true）。`,
      next_action: `可先继续其他排查；读取文件前调用 ops_transfer_status({ transfer_id: "${rec.transferId}" }) 确认 local_ready=true 且取得 saved_path。`,
    }
  }

  /** Merges T remote transfer status with local host transfer & disk state (`local_ready`, `saved_path`). */
  async getStatus(
    instanceKey: string,
    woId: string,
    client: OpsApiClient,
    transferOrUploadId: string,
    opts: { refresh?: boolean; signal?: AbortSignal } = {},
  ): Promise<Record<string, unknown>> {
    const remote = await client.getTransferStatus(woId, transferOrUploadId, opts)
    const local = this.findLocalRecord(instanceKey, transferOrUploadId)
      ?? (typeof remote.transfer_id === 'string' ? this.findLocalRecord(instanceKey, remote.transfer_id) : undefined)
    if (!local) return remote
    return this.mergeRemoteAndLocal(remote, local)
  }

  /** Lists T transfers for a work order and enriches each entry with matching local disk/stream state. */
  async listTransfers(
    instanceKey: string,
    woId: string,
    client: OpsApiClient,
    opts: { direction?: 'all' | 'upload' | 'download'; status?: string; limit?: number; offset?: number } = {},
    signal?: AbortSignal,
  ): Promise<Record<string, unknown>> {
    const remote = await client.listTransfers(woId, opts, signal)
    const rawList = Array.isArray(remote.transfers) ? (remote.transfers as Array<Record<string, unknown>>) : []
    const enriched = rawList.map(item => {
      const tid = String(item.transfer_id ?? '').trim()
      const uid = String(item.upload_id ?? '').trim()
      const local = (tid ? this.findLocalRecord(instanceKey, tid) : undefined)
        ?? (uid ? this.findLocalRecord(instanceKey, uid) : undefined)
      return local ? this.mergeRemoteAndLocal(item, local) : item
    })
    return { ...remote, transfers: enriched }
  }

  /** Aborts any local background stream + cleans `.part` file, then cancels on Agent Center T. */
  async cancelTransfer(
    instanceKey: string,
    woId: string,
    client: OpsApiClient,
    transferOrUploadId: string,
    reason = '',
    signal?: AbortSignal,
  ): Promise<Record<string, unknown>> {
    const local = this.findLocalRecord(instanceKey, transferOrUploadId)
    if (local && isActiveLocalStatus(local.status)) {
      const nowIso = new Date().toISOString()
      local.status = 'cancelled'
      local.errorCode = 'cancelled'
      local.errorMessage = reason || '用户主动取消传输'
      local.localReady = false
      local.updatedAt = nowIso
      local.completedAt = nowIso
      if (!local.abortController.signal.aborted) {
        local.abortController.abort(new Error(local.errorMessage))
      }
      if (local.partPath) {
        await unlink(local.partPath).catch(() => {})
      }
    }
    const remote = await client.cancelTransfer(woId, transferOrUploadId, reason, signal)
    return local ? this.mergeRemoteAndLocal(remote, local) : remote
  }

  private mergeRemoteAndLocal(
    remote: Record<string, unknown>,
    local: LocalTransferRecord,
  ): Record<string, unknown> {
    if (local.direction === 'download') {
      // Never report a download ready before local SHA-256 verification & atomic rename finish!
      if (!local.localReady) {
        const localStatus = local.status === 'failed'
          ? 'failed'
          : local.status === 'cancelled'
            ? 'cancelled'
            : 'downloading'
        return {
          ...remote,
          status: localStatus,
          phase: localStatus,
          in_progress: isActiveLocalStatus(local.status),
          local_status: local.status,
          local_ready: false,
          ready: false,
          saved_path: null,
          target_path: local.savedPath,
          transferred_bytes: Math.max(Number(remote.transferred_bytes ?? 0) || 0, local.transferredBytes),
          total_bytes: local.totalBytes || Number(remote.total_bytes ?? 0) || 0,
          ...(local.errorCode ? { error_code: local.errorCode } : {}),
          ...(local.errorMessage ? { error_message: local.errorMessage } : {}),
        }
      }
      return {
        ...remote,
        status: 'completed',
        phase: 'completed',
        in_progress: false,
        local_status: 'completed',
        local_ready: true,
        ready: true,
        saved_path: local.savedPath,
        bytes: local.transferredBytes,
        transferred_bytes: local.transferredBytes,
        total_bytes: local.totalBytes,
        ...(local.sha256 ? { sha256: local.sha256 } : {}),
        sha256_verified: Boolean(local.sha256Verified),
        ...(local.contentType ? { content_type: local.contentType } : {}),
        is_image: Boolean(local.isImage),
      }
    }

    // Upload direction: combine T authoritative completion/batch_id with local progress/failure visibility
    const remoteStatus = String(remote.status ?? '').trim().toLowerCase()
    const batchId = extractCompletedBatchId(remote) || local.resultBatchId || undefined
    if (remoteStatus === 'completed' || local.status === 'completed') {
      return {
        ...remote,
        status: 'completed',
        phase: 'completed',
        in_progress: false,
        local_status: local.status,
        ...(batchId ? { batch_id: batchId } : {}),
        ...(local.sha256 && !remote.sha256 ? { sha256: local.sha256 } : {}),
        ...(local.proposalId ? { proposal_id: local.proposalId } : {}),
      }
    }
    const transferred = Math.max(Number(remote.transferred_bytes ?? 0) || 0, local.transferredBytes)
    const total = Number(remote.total_bytes ?? 0) || local.totalBytes
    const effStatus = local.status === 'failed'
      ? 'failed'
      : local.status === 'cancelled'
        ? 'cancelled'
        : (remoteStatus || local.status)
    return {
      ...remote,
      status: effStatus,
      in_progress: isActiveLocalStatus(local.status) && effStatus !== 'failed' && effStatus !== 'cancelled',
      local_status: local.status,
      transferred_bytes: transferred,
      total_bytes: total,
      percent: roundPercent(transferred, total),
      ...(local.proposalId ? { proposal_id: local.proposalId } : {}),
      ...(local.errorCode && !remote.error_code ? { error_code: local.errorCode } : {}),
      ...(local.errorMessage && !remote.error_message ? { error_message: local.errorMessage } : {}),
    }
  }
}
