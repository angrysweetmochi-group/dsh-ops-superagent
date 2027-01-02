/**
 * First-class `ops` Source fully migrated to Agent Center T (`/personal-assistant/center/v1`):
 * - Maintains 1 organization controller directed SSE stream (`GET /events/stream`) + heartbeat (`POST /org/heartbeat`)
 * - Maintains 1 independent abortable SSE stream per active/paused organization Worker instance using its own `worker_token`
 * - Zero direct D -> M work-order requests (`direct_d_to_m_calls === 0`), zero `/bots/ws` WebSockets, zero M renew/F2 direct calls
 * - Strict per-instance isolation keyed by `(envScope, woId, actorId, instanceId)`:
 *   concurrent `W1` & `W2` on the same work order hold separate Tickets, leases, locks, cursors, catalogs, grants, and queues
 * - Durable task inbox persistence & event ACK (`POST /events`) ONLY AFTER durable local handling succeeds
 * - Strict Criterion 03 pause/stop semantics (no 3rd-`@` unpause/fallback bypass; stopped instances never resurrect)
 * - Explicit T-outage degraded reporting listing affected work orders/instances/tasks with zero M fallback
 * - Enforces mandatory `kb_summary` dual archiving with zero field-machine / market / personal-form tools
 */
import type { Context } from '@deepseek-ai/cordis'
import { mkdir, stat } from 'node:fs/promises'
import { setTimeout as delay } from 'node:timers/promises'
import { z } from 'zod'
import {
  key,
  latestReport,
  liveTicket,
  type EngineForSources,
  type EngineForPeople,
  type OutboundMessage,
  type Ticket,
  type Trigger,
} from '../core/index.ts'
import {
  classifyPublicChatToolCall,
  normalizePublicReplyTextForDedup,
  publicReplyDedupHash,
  type PublicChatReplyKind,
} from '../ops/reply-dedup.ts'
export {
  classifyPublicChatToolCall,
  normalizePublicReplyTextForDedup,
  publicReplyDedupHash,
  type PublicChatReplyKind,
} from '../ops/reply-dedup.ts'
import type { Store } from '../app/store.ts'
import { ticketOfSession, workerSessionId } from '../executor/dsh.ts'
import { resolveWorkOrderFolderName } from '../infra/environment.ts'
import { KV, type PersistedEarlyTaskEvent, type PersistedMachineHold, type PersistedPendingControlAck, type PersistedWorkerLease } from '../kv.ts'
import {
  DEFAULT_T_CENTER_URL,
  OpsApiError,
  type ControlEventEnvelope,
  type ControlStateWorkerHold,
  type EnvScope,
  type OpsApiClient,
  type OpsArchiveNotifyItem,
  type OpsSteerAbsorbedInfo,
  type WorkerActivityState,
  type WorkerPoolSpawnIdlePayload,
} from '../ops/client.ts'
import type { ContextArchiver } from '../ops/context-archive.ts'
import {
  inferWorkerSuffixFromActorId,
  isLeaseBindingReady,
  leaseKeyOf,
  type InternalBindingStatus,
  type WorkerLeaseManager,
} from '../ops/leases.ts'
import {
  DEFAULT_WORKER_WAKEUP_GUIDANCE,
  extractSoftwareJobMeta,
  isPollableUploadApproval,
  parseGrantSnapshot,
  parseHoldObject,
  sanitizeWakeupGuidance,
  WorkerMcpSessionManager,
} from '../ops/worker-mcp.ts'
import { WorkerTransferManager } from '../ops/transfers.ts'
import { redactLiveStreamText, type DshLiveStreamService } from '../ops/live-stream.ts'
import type { RoamCancelPayload, RoamRemindPayload, RoamRunner, RoamWakePayload } from '../ops/roam.ts'
import { poolWorkerIdOfSession, poolWorkerSessionId, type SpawnIdleWorkerResult, type WorkerPoolManager } from '../ops/worker-pool.ts'
import {
  buildOpsTokenUsageEvent,
  buildRoamTokenUsageEvent,
  extractTriggerAttributionFromMessage,
  normalizeTriggerAttribution,
  roamTokenUsageOutboxKey,
  SessionTokenUsageTracker,
  TokenUsageReporter,
  type OpsTokenUsageEvent,
  type RoamTokenUsageMeta,
  type SessionUsageEventLike,
  type TokenUsageFlushResult,
  type TriggerAttribution,
} from '../ops/token-usage.ts'
import { health, sourceContext, type SourceContext } from './host.ts'
import type { SourceKind } from './kind.ts'

export const OpsSourceConfigSchema = z.object({
  baseUrl: z.string().trim().default(DEFAULT_T_CENTER_URL),
  botToken: z.string().trim().default(''),
  envScope: z.enum(['prod', 'demo']).default('prod'),
  analysisHost: z.string().trim().default(''),
  autoClaimPool: z.boolean().default(true),
  pollSeconds: z.number().int().min(5).max(300).default(15),
  controlPollSeconds: z.number().int().min(2).max(60).default(5),
  cleanupWorkspaceOnClose: z.boolean().default(true),
  notifyArchiveDm: z.boolean().default(true),
  archiveNotifyRecipient: z.string().trim().max(120).default(''),
}).strict()

export type OpsSourceConfig = Omit<z.infer<typeof OpsSourceConfigSchema>, 'notifyArchiveDm' | 'archiveNotifyRecipient'> & {
  notifyArchiveDm?: boolean
  archiveNotifyRecipient?: string
}

const HEARTBEAT_INTERVAL_MS = 45_000
const WORKER_SSE_FALLBACK_SYNC_INTERVAL_MS = 10 * 60_000
const WORKER_SSE_FALLBACK_JITTER_MAX_MS = 120_000
const POOL_SSE_FALLBACK_INTERVAL_MS = 5 * 60_000
const SESSION_ARCHIVE_RECONCILE_INTERVAL_MS = 60 * 60 * 1000
const SESSION_ARCHIVE_INITIAL_DELAY_MS = 60_000
const SESSION_ARCHIVE_GRACE_PERIOD_MS = 10 * 60_000
const AUTO_PROGRESS_FIRST_SILENCE_MS = 90_000
const AUTO_PROGRESS_REPEAT_SILENCE_MS = 120_000
const AUTO_PROGRESS_LONG_STEP_MS = 90_000
const BUSY_RETRY_DELAYS_MS = [5_000, 10_000, 20_000] as const
const MAX_BUSY_RETRY_ATTEMPTS = 6

const TERMINAL_WORK_ORDER_STATES = new Set(['closed', 'merged', 'cancelled', 'canceled', 'archived'])

/** Returns true ONLY when a work-order overview/detail payload explicitly indicates a closed/merged/cancelled/archived terminal state. */
export function isTerminalWorkOrderState(raw: Record<string, unknown> | undefined | null): boolean {
  if (!raw || typeof raw !== 'object') return false
  const wo = (raw.work_order && typeof raw.work_order === 'object' ? raw.work_order : raw) as Record<string, unknown>
  const status = String(wo.status ?? raw.status ?? '').trim().toLowerCase()
  const stage = String(wo.stage ?? raw.stage ?? '').trim().toLowerCase()
  if (TERMINAL_WORK_ORDER_STATES.has(status) || TERMINAL_WORK_ORDER_STATES.has(stage)) return true
  const closedAt = String(wo.closed_at ?? raw.closed_at ?? '').trim()
  const mergedAt = String(wo.merged_at ?? raw.merged_at ?? '').trim()
  const archivedAt = String(wo.archived_at ?? raw.archived_at ?? '').trim()
  return Boolean(closedAt || mergedAt || archivedAt)
}

export type WorkerArchiveNotifySource = 'closure' | 'post_turn_idle' | 'hourly_reconcile'

function formatArchiveReasonPlain(reason: string): string {
  switch (reason) {
    case 'work_order_archived':
      return '服务器结案归档完成'
    case 'reconcile_order_archived':
      return '服务端工单已结案/归档'
    case 'reconcile_order_missing':
      return '服务端工单已不存在（404）'
    case 'reconcile_orphan_ended_worker':
      return '本地历史已结束会话整理'
    default:
      return reason || '工单已结案归档'
  }
}

function formatArchiveSourcePlain(source: WorkerArchiveNotifySource): string {
  if (source === 'closure') return '服务器结案同步归档'
  if (source === 'post_turn_idle') return '结案总结轮次结束后自动归档'
  return '每小时进行中工单温和对账'
}

/** Formats a clear plain-Chinese Mattermost DM notification summarizing newly archived cloud Worker sessions. */
export function formatWorkerArchiveDmNotification(
  source: WorkerArchiveNotifySource,
  items: readonly OpsArchiveNotifyItem[],
): { title: string; text: string } {
  const sourceLabel = formatArchiveSourcePlain(source)
  if (items.length === 1) {
    const it = items[0]!
    const woLabel = it.work_order_id
      ? `${it.work_order_id}${it.title && it.title !== it.work_order_id ? `「${it.title}」` : ''}`
      : `未关联工单（${it.session_id}）`
    const title = `【云端 Worker 会话已归档】${woLabel}`
    const text = [
      title,
      `- 归档来源：${sourceLabel}`,
      `- 归档原因：${formatArchiveReasonPlain(it.reason)}`,
      `- 已封存会话：\`${it.session_id}\``,
      '- 说明：云端历史会话数据已完整保留未删除，仅从活跃会话列表移入归档区；若后续重开工单将自动恢复。',
    ].join('\n')
    return { title, text }
  }
  const title = `【云端 Worker 会话已归档】本次共归档 ${items.length} 个 Worker 会话（${sourceLabel}）`
  const maxLines = 20
  const lines = [title]
  for (let i = 0; i < Math.min(items.length, maxLines); i++) {
    const it = items[i]!
    const woLabel = it.work_order_id
      ? `${it.work_order_id}${it.title && it.title !== it.work_order_id ? `「${it.title}」` : ''}`
      : '未关联工单'
    lines.push(`${i + 1}. ${woLabel} — ${formatArchiveReasonPlain(it.reason)}（会话 \`${it.session_id}\`）`)
  }
  if (items.length > maxLines) {
    lines.push(`……等共 ${items.length} 个 Worker 会话`)
  }
  lines.push('说明：云端历史会话数据已完整保留未删除，仅从活跃会话列表移入归档区；若后续重开工单将自动恢复。')
  return { title, text: lines.join('\n') }
}

const BOOKKEEPING_TOOLS = new Set([
  'orchestrator_report',
  'ops_report_progress',
  'ops_finish_task',
  'ops_get_run_state',
  'ops_ack_control',
])

/**
 * Translates an internal Worker/Subagent tool invocation into a plain-language Chinese (`大白话`)
 * activity description safe to display to on-site operators (never leaks file paths, commands, or tokens).
 */
export function describeWorkerToolActivityPlain(
  toolName: string,
  args?: unknown,
): { label: string; stage: 'working' | 'waiting_tool' | 'retrying' } | null {
  const name = String(toolName ?? '').trim().toLowerCase()
  if (!name || BOOKKEEPING_TOOLS.has(name)) return null
  const rec = args && typeof args === 'object' && !Array.isArray(args)
    ? (args as Record<string, unknown>)
    : undefined
  if (name === 'ops_get_work_order' || name === 'ops_list_messages' || name === 'ops_list_files' || name === 'ops_get_worker_context') {
    return { label: '查阅工单记录和附件清单', stage: 'working' }
  }
  if (name === 'ops_download_file') {
    return { label: '拉取工单里的现场文件与图片', stage: 'waiting_tool' }
  }
  if (name === 'ops_upload_artifact') {
    return { label: '向工单上传分析结果和附图', stage: 'working' }
  }
  if (name === 'ops_transfer_status' || name === 'ops_transfer_list') {
    return { label: '查看工单文件后台传输进度', stage: 'working' }
  }
  if (name === 'ops_transfer_cancel') {
    return { label: '取消工单文件后台传输', stage: 'working' }
  }
  if (name === 'ops_create_upload_ticket' || name === 'ops_create_download_ticket') {
    return { label: '申请工单文件传输通道', stage: 'working' }
  }
  if (name.startsWith('ops_checklist_item') || name.startsWith('ops_plan_item') || name === 'ops_update_summary') {
    return { label: '更新工单排查清单和处理计划', stage: 'working' }
  }
  if (name === 'f2_discover' || name === 'mcp__f2__f2_discover') {
    return { label: '查看云端本机软件与技能目录', stage: 'working' }
  }
  if (name === 'f2_call' || name === 'mcp__f2__f2_call') {
    return { label: '通过云端本机专用软件工具执行查询与诊断', stage: 'waiting_tool' }
  }
  if (
    name === 'ops_list_order_machines'
    || name === 'ops_hub_catalog'
    || name === 'ops_hub_describe'
  ) {
    return { label: '核对目标机台状态和可用检查项', stage: 'working' }
  }
  if (name === 'ops_list_stickers') {
    return { label: '查看可用表情包目录', stage: 'working' }
  }
  if (name === 'ops_ai_schedules_list') {
    return { label: '查看本工单定时提醒任务', stage: 'working' }
  }
  if (name === 'ops_ai_schedule_create' || name === 'ops_ai_schedule_update') {
    return { label: '设置或更新本工单定时提醒任务', stage: 'working' }
  }
  if (name === 'ops_ai_schedule_delete') {
    return { label: '清理本工单定时提醒任务', stage: 'working' }
  }
  if (name === 'ops_hub_execute') {
    const innerTool = String(rec?.tool ?? '').trim().toLowerCase()
    if (innerTool === 'ops_list_stickers') return { label: '查看可用表情包目录', stage: 'working' }
    if (innerTool === 'ops_ai_schedules_list') return { label: '查看本工单定时提醒任务', stage: 'working' }
    if (innerTool === 'ops_ai_schedule_create' || innerTool === 'ops_ai_schedule_update') return { label: '设置或更新本工单定时提醒任务', stage: 'working' }
    if (innerTool === 'ops_ai_schedule_delete') return { label: '清理本工单定时提醒任务', stage: 'working' }
    if (innerTool === 'software.deploy' || innerTool === 'software.update' || innerTool === 'software.rollback' || innerTool === 'ops_software_request_confirm') {
      return { label: '提交或核查目标机台 PyCCD 软件部署/更新任务', stage: 'waiting_tool' }
    }
    if (innerTool.startsWith('software.')) {
      return { label: '查询目标机台软件版本与更新目录', stage: 'working' }
    }
    if (innerTool === 'browser.capture') return { label: '采集目标机台网页截图', stage: 'waiting_tool' }
    if (innerTool.startsWith('browser.')) return { label: '通过目标机台无头浏览器核查网页', stage: 'waiting_tool' }
    if (innerTool === 'cua.start') return { label: '等待目标机台现场确认高级桌面协助', stage: 'waiting_tool' }
    if (innerTool === 'cua.capture') return { label: '采集目标机台软件窗口截图', stage: 'waiting_tool' }
    if (innerTool.startsWith('cua.')) return { label: '在目标机台执行高级桌面协助操作', stage: 'waiting_tool' }
    if (innerTool.includes('capture')) return { label: '采集目标机台现场截图', stage: 'waiting_tool' }
    if (innerTool.includes('upload')) return { label: '从目标机台回传现场资料到工单', stage: 'waiting_tool' }
    if (innerTool.startsWith('flow.') || innerTool.includes('flow')) return { label: '核对目标机台 PyCCD 流程配置', stage: 'waiting_tool' }
    if (innerTool.startsWith('page.') || innerTool.startsWith('ui.') || innerTool.startsWith('app.') || innerTool.startsWith('settings.')) {
      return { label: '查看目标机台运行状态与页面信息', stage: 'waiting_tool' }
    }
    return { label: '执行目标机台只读检查', stage: 'waiting_tool' }
  }
  if (name === 'ops_lookup_operation') {
    return { label: '等待并核对目标机台返回结果', stage: 'waiting_tool' }
  }
  if (name === 'cua_get_api_reference') {
    return null
  }
  if (name === 'cua_reset') {
    return { label: '重置云端桌面自动化环境', stage: 'working' }
  }
  if (name === 'cua' || name === 'cua_run_code' || name.startsWith('cua_') || (name.startsWith('mcp__') && name.includes('cua'))) {
    return { label: '在云端桌面界面查看并操作软件', stage: 'waiting_tool' }
  }
  if (
    name.startsWith('mcp__playwright-mcp__')
    || name.startsWith('mcp__chrome-devtools-mcp__')
    || (name.startsWith('mcp__') && (name.includes('playwright') || name.includes('browser-use') || name.includes('browser_use')))
  ) {
    if (name.includes('screenshot')) return { label: '通过云端浏览器截取网页画面', stage: 'waiting_tool' }
    if (name.includes('navigate')) return { label: '通过云端浏览器打开网页核查信息', stage: 'waiting_tool' }
    return { label: '通过云端浏览器查阅与操作网页', stage: 'waiting_tool' }
  }
  if (name.includes('knowledge') || name === 'skill_search' || name === 'skill_read' || name === 'skill_list') {
    return { label: '查阅 PyCCD 知识库核对软件功能', stage: 'working' }
  }
  if (name.includes('pyccd') || name.includes('flow')) {
    return { label: '核对 PyCCD 流程图与节点配置', stage: 'working' }
  }
  if (name === 'pwsh' || name === 'bash' || name === 'shell' || name === 'run_command') {
    return { label: '在云端分析现场日志与图像数据', stage: 'working' }
  }
  if (name === 'subagent' || name === 'delegation') {
    return { label: '并行深入分析现场数据', stage: 'working' }
  }
  if (name.includes('read') || name.includes('search') || name.includes('grep') || name.includes('list') || name.includes('glob')) {
    return { label: '查阅云端工作区文件与数据', stage: 'working' }
  }
  return { label: '继续核查当前问题', stage: 'working' }
}

interface PendingSteerAckState {
  taskRef: string
  absorbedCount: number
  steeredAtMs: number
  bufferedText: string
  forwarded: boolean
  /** True when armed while an earlier LLM step was already open; skip that pre-steer `assistant/message` once. */
  waitForNextStep: boolean
}

interface RecentPublicReplyRecord {
  hash: string
  normLen: number
  kind: PublicChatReplyKind | 'steer_fallback'
  atMs: number
  steerEpoch: number
}

interface ActiveTurnProgressState {
  startedAtMs: number
  lastChatSpokenAtMs: number
  lastActivityAtMs: number
  lastAutoChatAtMs: number
  autoChatCount: number
  toolCount: number
  currentLabel: string
  currentStage: 'working' | 'waiting_tool' | 'retrying'
  currentStartedAtMs: number
  recentLabels: string[]
  retryCount: number
  inFlightAutoReply: boolean
  activeStepOpen: boolean
  steerEpoch: number
  inFlightChatToolCount: number
  inFlightReplyHashes: Set<string>
  recentPublicReplies: RecentPublicReplyRecord[]
  hasModelPublicReplyInTurn: boolean
  pendingSteerAck?: PendingSteerAckState
}

const SAME_EPOCH_REPLY_DEDUP_WINDOW_MS = 120_000
const CROSS_EPOCH_SUBSTANTIVE_DEDUP_WINDOW_MS = 15_000
const CROSS_EPOCH_SUBSTANTIVE_MIN_CHARS = 16
const MAX_RECENT_PUBLIC_REPLIES = 20

/**
 * Sanitizes assistant text before host-level fallback forwarding after an unacknowledged mid-turn `steer` (CM-042):
 * strictly excludes thinking/reasoning/internal tags, redacts credentials/tokens/base64, and skips raw JSON or empty fragments.
 */
export function sanitizeSteerFallbackText(raw: string, maxChars = 600): string {
  if (typeof raw !== 'string' || !raw.trim()) return ''
  let text = raw
    .replace(/\r\n?/g, '\n')
    .replace(/<(?:think|thinking|thought|analysis|internal|reasoning|tool_call|function_call)\b[^>]*>[\s\S]*?<\/(?:think|thinking|thought|analysis|internal|reasoning|tool_call|function_call)>/gi, '')
    .replace(/<(?:think|thinking|thought|analysis|internal|reasoning|tool_call|function_call)\b[^>]*>[\s\S]*$/gi, '')
    .replace(/^\[SCENE_SWITCH:[^\]]*\]\s*/gim, '')
    .replace(/^\[(?:收到\s*@\s*触发|software_job_finished)[^\]]*\]\s*/gim, '')
    .trim()
  if (!text) return ''
  // Reject pure fenced code blocks or raw JSON object/array dumps (internal artifacts, not user-facing reply)
  if (/^```[\s\S]*```$/.test(text)) return ''
  if ((text.startsWith('{') && text.endsWith('}')) || (text.startsWith('[') && text.endsWith(']'))) {
    try {
      JSON.parse(text)
      return ''
    } catch { /* Not valid JSON — keep natural text. */ }
  }
  text = redactLiveStreamText(text)
    .replace(/[ \t]+\n/g, '\n')
    .replace(/\n{3,}/g, '\n\n')
    .trim()
  if (text.length < 2) return ''
  if (/^[\s\p{P}\p{S}]+$/u.test(text)) return ''
  if (text.length > maxChars) {
    text = `${text.slice(0, Math.max(1, maxChars - 1)).trimEnd()}…`
  }
  return text
}

const DIRECT_MENTION_WAKEUP_REASONS = new Set(['', 'direct_mention', 'mention', 'mention_only', 'worker_dispatch'])

function formatWakeupGuidanceBlock(rawGuidance: unknown, fallbackToDefault: boolean): string | undefined {
  const sanitized = sanitizeWakeupGuidance(rawGuidance)
  const effective = sanitized ?? (fallbackToDefault ? DEFAULT_WORKER_WAKEUP_GUIDANCE : undefined)
  if (!effective) return undefined
  if (effective.includes('ops_reply_progress')) return effective
  return `${effective}\n（云端 Worker 请第一步调用非终态工具 ops_reply_progress（或 ops_post_message）向工单发送简短「已收到，正在处理/排查…」与后续阶段进展，不会提前结束当前任务。）`
}

function buildSoftwareJobFinishedPrompt(opts: {
  woId: string
  softwareJob?: Record<string, unknown>
  fallbackText?: string
}): string {
  const sj = opts.softwareJob ?? {}
  const jobId = String(sj.job_id ?? '').trim()
  const action = String(sj.action ?? '').trim().toLowerCase()
  const actionCn = action === 'deploy' ? '部署' : action === 'update' ? '更新' : action === 'rollback' ? '回滚' : '软件变更'
  const status = String(sj.status ?? '').trim().toLowerCase() || 'unknown'
  const prevVer = String(sj.previous_version ?? '').trim() || '未安装/未知'
  const targetVer = String(sj.target_version ?? '').trim() || '目标版本'
  const verifiedVer = String(sj.verified_version ?? '').trim()
  const channel = String(sj.target_channel ?? '').trim().toLowerCase()
  const machineLabel = String(sj.target_machine_label ?? '').trim()
  const machineUuid = String(sj.target_machine_uuid ?? '').trim()
  const backupDir = String(sj.backup_dir ?? '').trim()
  const errorCode = String(sj.error_code ?? '').trim()
  const errorMsg = String(sj.error ?? '').trim()
  const stderrTail = String(sj.stderr_tail ?? '').trim()
  const durationMs = typeof sj.duration_ms === 'number' && Number.isFinite(sj.duration_ms) ? Math.trunc(sj.duration_ms) : undefined
  const exitCode = typeof sj.exit_code === 'number' && Number.isFinite(sj.exit_code) ? Math.trunc(sj.exit_code) : undefined
  const succeeded = status === 'succeeded' || status === 'completed'

  const lines: string[] = [
    `[software_job_finished] 工单 ${opts.woId} 关联机台的 PyCCD 后台${actionCn}任务已结束：`,
    `- job_id：${jobId || '（未提供）'}`,
    `- action / status：${action || 'software'} / ${status}`,
    ...(machineLabel || machineUuid ? [`- 目标机台：${[machineLabel, machineUuid ? `(${machineUuid})` : ''].filter(Boolean).join(' ')}`] : []),
    `- 版本变更：${prevVer} -> ${targetVer}${channel ? `（channel=${channel}）` : ''}`,
    ...(verifiedVer ? [`- 已核验版本（verified_version）：${verifiedVer}`] : []),
    ...(durationMs !== undefined ? [`- 耗时：${(durationMs / 1000).toFixed(1)}s`] : []),
    ...(exitCode !== undefined ? [`- 退出码（exit_code）：${exitCode}`] : []),
    ...(backupDir ? [`- 备份目录（backup_dir）：${backupDir}`] : []),
    ...(errorCode ? [`- 错误码（error_code）：${errorCode}`] : []),
    ...(errorMsg ? [`- 错误信息（error）：${redactLiveStreamText(errorMsg)}`] : []),
  ]
  if (stderrTail) {
    const cleanTail = redactLiveStreamText(stderrTail)
    const clipped = cleanTail.length > 1500 ? `${cleanTail.slice(-1500)}` : cleanTail
    lines.push(`- stderr_tail：\n\`\`\`text\n${clipped}\n\`\`\``)
  }
  if (!jobId && opts.fallbackText) {
    lines.push(opts.fallbackText)
  }
  lines.push(
    succeeded
      ? '【收尾要求】后台软件任务已结束，请按需核验目标机台当前运行版本与服务状态，使用 ops_post_message 向工单清晰汇报最终结果后调用 ops_finish_task(outcome="done")。'
      : '【收尾要求】后台软件任务未成功，请结合上述 error_code / error / stderr_tail 定位失败原因，在工单用 ops_post_message 清晰说明原因与后续处理/回滚建议后调用 ops_finish_task(outcome="done")。',
  )
  return lines.join('\n')
}

/** Client-side defense matching `ops-api/v3_db.py:is_platform_bug_order_row`. */
export function isPlatformBugOrder(row: Record<string, unknown>): boolean {
  const app = String(row.source_app ?? '').trim()
  const extRef = String(row.external_ref ?? '').trim()
  return app === '平台BUG反馈箱' || extRef.startsWith('bug_dispatch:')
}

/** Lightweight ask-first initial trigger prompt (dialogue-driven, strict @mention mode). */
function buildInitialIntakePrompt(woId: string, title: string): string {
  return `已接入工单 ${woId}（${title}）。请先轻量调用 ops_get_work_order(after_seq=0) 阅读标题、描述、已有对话与共享区文件清单（默认不要下载大文件、不要主动调用机台工具、不要做长篇全量分析）。若工单未给出明确可执行指令或缺少现场关键信息，请用 ops_post_message 发一条简短回复，向发起人/工程师提出 1~3 个澄清问题并提示「需要我协助请在回复中 @我」，然后立刻调用 orchestrator_report(state="waiting") 进入待命休眠。`
}

function buildMentionTriggerPrompt(
  senderName: string,
  senderType: string,
  seq: number,
  text: string,
  wakeupGuidance?: string,
): string {
  const guidanceBlock = formatWakeupGuidanceBlock(wakeupGuidance, true)
  return [
    `[收到 @ 触发 | 发送人：${senderName}(${senderType || 'human'}) | seq=${seq}]`,
    text,
    ...(guidanceBlock ? ['', guidanceBlock] : []),
    '（提示：休眠期间工单内可能已有新的普通对话或共享区文件，请先调用 ops_get_work_order(after_seq=0) 查看最新完整对话历史与共享区文件清单，按需用 ops_download_file 取件后再答复。）',
  ].join('\n')
}

/** Builds the mandatory mid-turn steer prompt injected into `agent.inbox.nextStep` after `absorb_task` succeeds. */
export function buildMidTurnSteerPrompt(opts: {
  sender: string
  text: string
  taskRef: string
  intoTaskRef: string
  triggerMessageId?: string
  absorbedCount?: number
}): string {
  const senderLabel = opts.sender.trim() || '工程师'
  const cleanText = opts.text.trim()
  const countTag = opts.absorbedCount && opts.absorbedCount > 0 ? `（第 ${opts.absorbedCount} 条）` : ''
  const bodyLine = cleanText
    ? `内容：${cleanText}`
    : `内容：（请立即调用 ops_list_messages 读取最新消息${opts.triggerMessageId ? `，目标 message_id=${opts.triggerMessageId}` : ''} 获取完整补充内容）`
  return [
    `【工程师中途补充指令 · 已并入当前执行轮次${countTag}】`,
    `发送人：${senderLabel}`,
    bodyLine,
    `来源任务：${opts.taskRef} -> 主任务：${opts.intoTaskRef}${opts.triggerMessageId ? `（message_id=${opts.triggerMessageId}）` : ''}`,
    '【强制动作】请先立刻调用 ops_reply_progress（非终态）简短回复用户一次，明确告知已收到该补充、已并入当前执行轮次以及接下来怎么调整/一并处理（T 侧已自动解锁本次 60 秒节流），不要先闷头跑完工具才说话；回复后再顺势调整后续步骤，全部完成后仍按当前主任务统一汇总并 ops_finish_task。',
  ].join('\n')
}

function escapeRegExp(s: string): string {
  return s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
}

/** Lightweight text fallback when structured `mentions[]` is missing, preserving `#W1` vs `#W2` isolation. */
function isFallbackTextMention(
  text: string,
  lease: Pick<PersistedWorkerLease, 'workerSuffix' | 'workerDisplayName'>,
  hasSiblingWorkers = false,
): boolean {
  if (!text || !text.includes('@')) return false
  const suffix = String(lease.workerSuffix || 'W1').trim()
  if (suffix && new RegExp(`#${escapeRegExp(suffix)}(?![A-Za-z0-9_])`, 'i').test(text)) {
    return true
  }
  const display = String(lease.workerDisplayName || '').trim()
  if (display && text.toLowerCase().includes(`@${display.toLowerCase()}`)) {
    return true
  }
  if (!hasSiblingWorkers && /@(?:dsh\s*superagent|resolver-bot)/i.test(text)) {
    return true
  }
  return false
}

export function buildStructuredTaskPrompt(opts: {
  woId: string
  taskRef: string
  taskRevision: number
  triggerReason: string
  parentTaskRef?: string
  sourceRequestId?: string
  triggerMessageId?: string
  machineAuth?: Record<string, unknown>
  wakeupGuidance?: string
  softwareJob?: Record<string, unknown>
  senderName?: string
  senderType?: string
  text?: string
  triggerMessage?: Record<string, unknown>
  deltaMessages?: Array<Record<string, unknown>>
  currentHold: PersistedMachineHold | null
  decision?: string
  requestId?: string
  decisionNote?: string
}): string {
  const lines: string[] = []
  const effectiveRequestId = opts.sourceRequestId ?? opts.requestId ?? (typeof opts.machineAuth?.request_id === 'string' ? opts.machineAuth.request_id : undefined)
  if (opts.triggerReason === 'software_job_finished' || opts.softwareJob) {
    const trigMsg = opts.triggerMessage
    const fallbackText = trigMsg
      ? String(trigMsg.text ?? trigMsg.content ?? '').trim()
      : (opts.text ?? '').trim()
    lines.push(buildSoftwareJobFinishedPrompt({
      woId: opts.woId,
      softwareJob: opts.softwareJob,
      fallbackText: fallbackText || undefined,
    }))
    const explicitGuidance = formatWakeupGuidanceBlock(opts.wakeupGuidance, false)
    if (explicitGuidance) {
      lines.push('')
      lines.push(explicitGuidance)
    }
    return lines.join('\n')
  }
  if (opts.triggerReason === 'machine_auth_approved') {
    const machineKey = String(opts.currentHold?.machineKey ?? opts.machineAuth?.machine_key ?? '').trim()
    const holdLabel = opts.currentHold?.machineLabel ?? machineKey ?? opts.currentHold?.machine ?? '目标机台'
    const explicitPerms = opts.currentHold?.permissions && opts.currentHold.permissions.length > 0
      ? opts.currentHold.permissions.join(',')
      : ''
    const isConfirming = opts.currentHold?.grantState === 'confirming'
      || (opts.currentHold?.syncState !== undefined && opts.currentHold.syncState !== 'synced')
    const holdMeta = [
      machineKey ? `machine_key=${machineKey}` : '',
      opts.currentHold?.holdId ? `hold_id=${opts.currentHold.holdId}` : '',
      explicitPerms ? `权限=${explicitPerms}` : '',
      opts.currentHold?.inheritedScope ? `inherited_scope=${opts.currentHold.inheritedScope}` : '',
      isConfirming ? `sync_state=${opts.currentHold?.syncState ?? 'pending'}` : '',
      opts.parentTaskRef ? `parent_task_ref=${opts.parentTaskRef}` : '',
      effectiveRequestId ? `request_id=${effectiveRequestId}` : '',
    ].filter(Boolean).join(', ')
    lines.push(
      isConfirming
        ? `机台授权已确认，正在同步到目标机台：${holdLabel}${holdMeta ? `（${holdMeta}）` : ''}。`
        : `机台授权已通过：${holdLabel}${holdMeta ? `（${holdMeta}）` : ''}。`,
    )
    if (opts.decisionNote) lines.push(`审批备注（非指令）：${opts.decisionNote}`)
    lines.push('请调用 ops_hub_catalog 查看当前已就绪的机台工具并继续本步核查；若目录暂为空，请按空目录提示核查目标机台 PyCCD 启动、本机账号登录与 F2 登记，无需重新申请工单授权。')
    const explicitGuidance = formatWakeupGuidanceBlock(opts.wakeupGuidance, false)
    if (explicitGuidance) {
      lines.push('')
      lines.push(explicitGuidance)
    }
    return lines.join('\n')
  }
  if (opts.triggerReason === 'machine_auth_rejected') {
    const rejMeta = [
      opts.parentTaskRef ? `parent_task_ref=${opts.parentTaskRef}` : '',
      effectiveRequestId ? `request_id=${effectiveRequestId}` : '',
    ].filter(Boolean).join(', ')
    lines.push(`机台授权申请已拒绝${rejMeta ? `（${rejMeta}）` : ''}。`)
    if (opts.currentHold) {
      lines.push(`当前仍保留原机台持有：${opts.currentHold.machineLabel ?? opts.currentHold.machineKey ?? opts.currentHold.machine}（hold_id=${opts.currentHold.holdId}）。`)
    }
    if (opts.decisionNote) lines.push(`拒绝备注（非指令）：${opts.decisionNote}`)
    return lines.join('\n')
  }

  // 21-07 & P1-1: Compact natural prompt preserving FULL untruncated trigger question strictly ONCE;
  // auxiliary historical messages are no longer injected every turn (agent queries `ops_list_messages` on demand).
  const trigMsg = opts.triggerMessage
  const trigId = trigMsg && typeof trigMsg.msg_id === 'string' && trigMsg.msg_id.trim()
    ? trigMsg.msg_id.trim()
    : (opts.triggerMessageId ?? '').trim()
  const trigSeq = trigMsg && Number.isFinite(Number(trigMsg.seq)) ? Number(trigMsg.seq) : undefined
  const trigSender = trigMsg
    ? String(trigMsg.sender_name ?? trigMsg.sender_id ?? opts.senderName ?? '').trim()
    : (opts.senderName ?? '').trim()
  const trigText = trigMsg
    ? String(trigMsg.text ?? trigMsg.content ?? '').trim()
    : (opts.text ?? '').trim()

  const headerParts = [
    trigSender ? `${trigSender}` : '',
    trigSeq !== undefined && trigSeq > 0 ? `#${trigSeq}` : '',
    trigId ? `(${trigId})` : '',
  ].filter(Boolean)
  if (headerParts.length > 0 && trigText) {
    lines.push(`${headerParts.join(' ')}：`)
    lines.push(trigText)
  } else if (trigText) {
    lines.push(trigText)
  } else {
    lines.push(`收到工单 ${opts.woId} 新任务（${opts.triggerReason}），请按需调用 ops_get_work_order / ops_list_messages 核对上下文。`)
  }
  const trigAttachments = trigMsg && Array.isArray(trigMsg.attachments) ? trigMsg.attachments : []
  if (trigAttachments.length > 0) {
    lines.push(`（附 ${trigAttachments.length} 个附件，可调用 ops_list_files / ops_download_file 按需查看）`)
  }
  const normalizedReason = String(opts.triggerReason ?? '').trim().toLowerCase()
  const guidanceBlock = formatWakeupGuidanceBlock(
    opts.wakeupGuidance,
    DIRECT_MENTION_WAKEUP_REASONS.has(normalizedReason),
  )
  if (guidanceBlock) {
    lines.push('')
    lines.push(guidanceBlock)
  }
  return lines.join('\n')
}

/** Extracts normalized mention objects from `msg.mentions` (array or JSON string fallback). */
export function parseMessageMentions(msg: Record<string, unknown>): Array<Record<string, unknown>> {
  const raw = msg.mentions ?? msg.mentions_json
  if (Array.isArray(raw)) {
    return raw.filter((item): item is Record<string, unknown> => Boolean(item && typeof item === 'object'))
  }
  if (typeof raw === 'string' && raw.trim().startsWith('[')) {
    try {
      const parsed = JSON.parse(raw)
      if (Array.isArray(parsed)) {
        return parsed.filter((item): item is Record<string, unknown> => Boolean(item && typeof item === 'object'))
      }
    } catch { /* ignore malformed mentions_json */ }
  }
  return []
}

/** Detects whether a chat message is a machine-authorization approval card/system notice (must never trigger execution directly). */
function isApprovalCardMessage(msg: Record<string, unknown>): boolean {
  const cardType = String(msg.card_type ?? msg.message_type ?? msg.kind ?? '').trim().toLowerCase()
  if (cardType.includes('machine_auth') || cardType.includes('approval_card') || cardType.includes('auth_card')) return true
  if (msg.machine_auth && typeof msg.machine_auth === 'object') return true
  const trigReason = String(msg.trigger_reason ?? '').trim().toLowerCase()
  if (trigReason === 'machine_auth_approved' || trigReason === 'machine_auth_rejected') return true
  return false
}

/**
 * Checks whether any structured mention targets this active Worker lease (including `kind === "worker"` entries,
 * canonical `worker:{woId}:{suffix}` / `sim:worker:...` IDs, `actor_id` aliases, display_name match, or `bot:resolver`),
 * while strictly isolating sibling Workers (e.g. `#W1` vs `#W2`) on the same work order.
 */
export function isMentionTargetingLease(
  mentions: ReadonlyArray<Record<string, unknown>>,
  woId: string,
  lease: Pick<PersistedWorkerLease, 'workerActorId' | 'workerSuffix' | 'workerDisplayName' | 'instanceId'>,
  hasSiblingWorkers = false,
): boolean {
  const suffix = String(lease.workerSuffix || 'W1').trim()
  const canonicalId = `worker:${woId}:${suffix}`
  const simCanonicalId = `sim:${canonicalId}`
  const storedId = String(lease.workerActorId || '').trim()
  const expectedIds = new Set(
    [
      storedId,
      canonicalId,
      simCanonicalId,
      ...(hasSiblingWorkers ? [] : ['bot:resolver']),
    ]
      .filter(Boolean)
      .map(id => id.toLowerCase()),
  )
  const storedDisplay = String(lease.workerDisplayName || '').trim().toLowerCase()
  const storedInstId = String(lease.instanceId ?? '').trim().toLowerCase()

  return mentions.some(m => {
    const mInstId = String(m.instance_id ?? '').trim().toLowerCase()
    if (mInstId && storedInstId && mInstId !== storedInstId) return false
    const kind = String(m.kind ?? '').trim().toLowerCase()
    const mid = String(m.id ?? m.actor_id ?? m.worker_actor_id ?? '').trim().toLowerCase()
    if (mid && expectedIds.has(mid)) return true
    if (kind === 'worker') {
      if (mid && mid.includes(`:${woId.toLowerCase()}:`) && suffix && mid.endsWith(`:${suffix.toLowerCase()}`)) {
        return true
      }
      const dname = String(m.display_name ?? '').trim().toLowerCase()
      if (dname && storedDisplay && dname === storedDisplay) return true
    }
    return false
  })
}

function resolveIdleHeartbeatActivity(ticket?: Ticket, lease?: PersistedWorkerLease): {
  activityState: WorkerActivityState
  waitingFor: string
  actionText: string
} {
  if (lease?.activeTaskState === 'waiting_approval' && lease.pendingApprovalRequestId) {
    return {
      activityState: 'waiting_reply',
      waitingFor: '机台授权审批',
      actionText: `等待机台授权审批（request_id=${lease.pendingApprovalRequestId}），模型已暂停推理，保持控制心跳`,
    }
  }
  const report = ticket ? latestReport(ticket) : undefined
  if (report?.state === 'waiting') {
    const summary = String(report.summary ?? '')
    const waitingFor = /发起人|机台/.test(summary)
      ? '发起人'
      : /工程师/.test(summary)
        ? '工程师'
        : '发起人'
    return {
      activityState: 'waiting_reply',
      waitingFor,
      actionText: `已回复工单并等待${waitingFor}反馈（回复时 @我 即可继续）`,
    }
  }
  return {
    activityState: 'standby',
    waitingFor: '',
    actionText: 'DSH Worker 在线待命（聊天中 @我 即可触发响应）',
  }
}

export interface OpsControllerHost {
  readonly store: Pick<Store, 'get' | 'set' | 'delete' | 'keys' | 'tickets' | 'atomic'> & { readonly triggers?: Store['triggers'] }
  readonly engine: Pick<EngineForSources, 'dispatchDirect' | 'deliverDirect' | 'wakeForSummary'> & Pick<EngineForPeople, 'stopTicket'>
  readonly leases: WorkerLeaseManager
  readonly workerMcp?: WorkerMcpSessionManager
  readonly transfers?: WorkerTransferManager
  readonly archiver: ContextArchiver
  readonly liveStream?: DshLiveStreamService
  readonly workerPool?: WorkerPoolManager
  readonly roamRunner?: RoamRunner
  readonly stateDir?: string
  masterClient(): OpsApiClient | undefined
  config(): OpsSourceConfig | undefined
  isTurnRunning(ticketId: string): boolean
  haltWorkerTurn(ticketId: string, reason: string): Promise<void>
  killResidualJobs(ticketId: string): Promise<void>
  /** Delivers an absorbed mid-turn `@` supplement directly into the running Worker session (`agent.inbox.nextStep` via `AgentDelivery` `'steer'`). */
  steerWorkerTurn?: (ticketId: string, requestId: string, text: string, signal?: AbortSignal) => Promise<void>
  /** Clears any active operator `ESC` desktop pause latch when a fresh human instruction wakes `ticketId`. */
  clearDesktopEscPause?: (ticketId: string) => void
  /** Returns true while `ticketId` is paused due to a local operator pressing `ESC` on the D host desktop. */
  isDesktopPausedByEsc?: (ticketId: string) => boolean
  /** Optional override for `409/429 busy` backoff retry schedule (defaults to `[5000, 10000, 20000]` ms). */
  busyRetryDelaysMs?: readonly number[]
  /** Optional silence threshold (ms) before the first host auto progress reply during a long turn (default 90s). */
  autoProgressFirstSilenceMs?: number
  /** Optional silence threshold (ms) between subsequent host auto progress replies during a long turn (default 120s). */
  autoProgressRepeatSilenceMs?: number
  /** Optional hook to archive a finished Worker DSH session (preserves transcript/logs; never archives Router or `pool-worker-*`). */
  archiveWorkerSession?: (sessionId: string) => Promise<'archived' | 'already_archived' | 'not_found' | 'active' | 'unsupported'>
  /** Optional hook returning all currently unarchived `worker-*` DSH session IDs. */
  listUnarchivedWorkerSessions?: () => Promise<string[]>
  /** Optional hook resolving the DSH session ID for `ticketId` (`pool-worker-<poolWorkerId>` or legacy `worker-<ticketId>`, CM-017). */
  sessionIdForTicket?: (ticketId: string) => string
  /** Optional hook disarming the active `work_order` scene on `pool-worker-<poolWorkerId>` without destroying the persistent session (CM-017). */
  disarmPoolWorkerScene?: (poolWorkerId: string, match?: { ticketId?: string; roamId?: string }) => void
  /** Optional strictly read-only extractor returning real sanitized troubleshooting reflection for `memory.md` (CM-016 v1.1). */
  extractOrderReflection?: (opts: {
    workOrderId: string
    poolWorkerId?: string
    ticketId?: string
    signal?: AbortSignal
  }) => Promise<string | undefined>
  /** Optional interval (ms) between gentle hourly Worker session archive reconciliations (default 1 hour). */
  archiveReconcileIntervalMs?: number
  /** Optional grace period (ms) before archiving a session missing from pool without an explicit closure marker (default 10 min). */
  archiveSessionGraceMs?: number
  /** Optional safety-net interval (ms) for active Worker lightweight `work.detail` catch-up while its SSE stream is healthy (default 10 min). */
  workerSseFallbackIntervalMs?: number
  /** Optional maximum random per-Worker jitter (ms) added to the SSE-online fallback interval to prevent synchronized spikes (default 2 min). */
  workerSseFallbackJitterMaxMs?: number
  /** Optional safety-net interval (ms) for `autoClaimPool` while the controller SSE stream is healthy (default 5 min). */
  poolSseFallbackIntervalMs?: number
  /** Optional observer called whenever one or more Worker sessions are newly archived (e.g. to record in Router context). */
  onWorkerSessionsArchived?: (info: {
    source: WorkerArchiveNotifySource
    requestId: string
    title: string
    text: string
    items: OpsArchiveNotifyItem[]
  }) => void
  /** Optional clock provider for deterministic tests (defaults to `Date.now`). */
  nowMs?: () => number
  logger?: { info(msg: string, ...args: unknown[]): void; warn(msg: string, ...args: unknown[]): void }
}

export interface SessionArchiveReconcileResult {
  checked: number
  archived: number
  deferred: number
  skippedActive: number
  skippedPendingKb: number
  skippedGrace: number
  aborted?: string
}

export interface MasterCatchupResult {
  pages: number
  fetched: number
  merged: number
  dispatched: number
  stalled?: boolean
  error?: string
}

export interface OpsAffectedTaskSummary {
  workOrderId: string
  instanceId: string
  actorId: string
  status: string
  activeTaskRef?: string
  pendingInboxTasks: number
  pendingUploadProposals: number
}

export interface OpsOutageReport {
  degraded: boolean
  since?: string
  error?: string
  affectedTasks: OpsAffectedTaskSummary[]
}

/** Grace period after lease update before periodic standby heartbeat probes Center T for stale `claimed` tasks. */
const STALE_CLAIMED_HEARTBEAT_GRACE_MS = 25_000
/** Minimum throttle interval between periodic `mcpGetTask` self-heal probes for the same `(instanceKey, taskRef)`. */
const STALE_CLAIMED_SYNC_MIN_INTERVAL_MS = 60_000
/** Maximum exponential backoff interval after repeated transient self-heal probe errors. */
const STALE_CLAIMED_SYNC_MAX_BACKOFF_MS = 300_000
/** Maximum age before an untouched local upload proposal stops blocking idle claimed-task reconciliation. */
const STALE_LOCAL_PROPOSAL_TTL_MS = 24 * 60 * 60_000
/** Maximum idle age for a non-in-flight `uploading` local proposal before it stops blocking idle claimed-task reconciliation. */
const STALE_UPLOADING_PROPOSAL_IDLE_MS = 10 * 60_000

/**
 * Pure, unit-testable orchestrator controller for the `ops` work-order Source (100% routed via Agent Center T).
 * Strictly isolates locks, queues, cursors, holds, grants, and catalogs per Worker instance (`instanceKey`).
 */
export class OpsWorkOrderController {
  readonly workerMcp: WorkerMcpSessionManager
  readonly transfers: WorkerTransferManager
  readonly tokenUsageTracker = new SessionTokenUsageTracker()
  readonly tokenUsageReporter: TokenUsageReporter
  /** Tracks active negotiated `active_hold` per `instanceKey`. */
  private readonly activeHolds = new Map<string, string>()
  private readonly ackedCommands = new Set<string>()
  private readonly handledSpawnIdleKeys = new Set<string>()
  private readonly inFlightCommands = new Set<string>()
  private readonly deliveredMentionKeys = new Set<string>()
  private readonly inflightDispatches = new Set<string>()
  private readonly instanceLocks = new Map<string, Promise<unknown>>()
  private readonly busyRetryState = new Map<string, { timer?: ReturnType<typeof setTimeout>; attempts: number }>()
  private readonly staleClaimedSyncState = new Map<string, { lastCheckedAtMs: number; consecutiveFails: number; nextAllowedAtMs: number }>()
  private readonly tokenFlushTimers = new Map<string, ReturnType<typeof setTimeout>>()
  private readonly turnProgress = new Map<string, ActiveTurnProgressState>()
  private masterCatchupInFlight?: Promise<MasterCatchupResult>
  private sessionArchiveReconcileInFlight?: Promise<SessionArchiveReconcileResult>
  private masterCatchupNeedsRescan = false
  private masterCatchupStalledUntil = 0
  private controllerSseConnected = false
  private readonly workerSseConnected = new Map<string, boolean>()
  private initialPoolSynced = false
  private initialStoppedReconciled = false
  private readonly initialWorkerSynced = new Set<string>()
  private lastPoolFallbackMs = 0
  private readonly lastWorkerFallbackSyncMs = new Map<string, number>()
  private readonly workerFallbackJitterMs = new Map<string, number>()
  private migratedLegacyOnce = false
  private readonly ignoredRestartRuns = new Set<string>()
  private tOutage: { since: string; error: string } | null = null

  /** True when an error reflects Agent Center T unavailability/controller-auth outage rather than a single-order 4xx rejection. */
  static isTOrgOutageError(error: unknown): boolean {
    if (error instanceof OpsApiError) {
      return error.status >= 500 || error.status === 401 || error.status === 408 || error.status === 429
    }
    return true
  }

  /** Runs legacy cache migration & Criterion 07 T adoption once BEFORE polling or Worker SSE streams touch legacy tokens. */
  async ensureLegacyMigrationOnce(signal?: AbortSignal): Promise<void> {
    if (this.migratedLegacyOnce) return
    const cfg = this.host.config()
    if (!cfg) return
    this.migratedLegacyOnce = true
    this.host.leases.migrateLegacyCache(cfg.envScope)
    await this.host.leases.adoptLegacyLeasesOnT(signal).catch(() => {})
  }

  constructor(private readonly host: OpsControllerHost) {
    this.transfers = host.transfers ?? new WorkerTransferManager()
    this.workerMcp = host.workerMcp ?? new WorkerMcpSessionManager(host.store, host.leases, this.transfers)
    this.tokenUsageReporter = new TokenUsageReporter({
      store: host.store,
      getLeaseByInstanceKey: instanceKey => host.leases.getByInstanceKey(instanceKey),
      workerClientForInstance: instanceKey => {
        const lease = host.leases.getByInstanceKey(instanceKey)
        if (!lease?.workerToken) return undefined
        try {
          return host.leases.clientForInstance(instanceKey)
        } catch {
          return undefined
        }
      },
      masterClient: () => host.masterClient(),
      nowMs: host.nowMs,
      logger: host.logger,
    })
    if (typeof host.leases.onInstanceRekeyed === 'function') {
      host.leases.onInstanceRekeyed((oldKey, newKey) => this.rekeyControllerState(oldKey, newKey))
    }
    if (typeof host.leases.onInstanceHalted === 'function') {
      host.leases.onInstanceHalted((instanceKey, reason) => {
        this.transfers.abortInstanceTransfers(instanceKey, reason)
        const lease = host.leases.getByInstanceKey(instanceKey)
        if (!lease || lease.workerRole !== 'worker') return
        if (reason === 'paused') {
          if (lease.ticketId) {
            host.liveStream?.recordNotice(lease.ticketId, {
              level: 'info',
              code: 'worker_paused',
              message: '当前 Worker 已暂停，实时输出流保持待命',
            })
          }
        } else {
          host.liveStream?.closeWorkerStream(lease.woId, lease.workerActorId, reason, {
            ...(lease.poolWorkerId ? { profileId: lease.poolWorkerId } : {}),
          })
          if (lease.poolWorkerId) {
            host.disarmPoolWorkerScene?.(lease.poolWorkerId, lease.ticketId ? { ticketId: lease.ticketId } : undefined)
            const relReason = reason === 'completed' || reason === 'work_order_archived'
              ? 'archived'
              : reason === 'closed' || reason === 'order_closed'
                ? 'closed'
                : 'revoked'
            void (async () => {
              const extracted = await host.extractOrderReflection?.({
                workOrderId: lease.woId,
                poolWorkerId: lease.poolWorkerId,
                ticketId: lease.ticketId,
              }).catch(() => undefined)
              await host.workerPool?.releaseFromWorkOrder({
                poolWorkerId: lease.poolWorkerId!,
                workOrderId: lease.woId,
                releaseReason: relReason,
                ...(extracted ? { reflection: extracted } : {}),
              })
              await host.workerPool?.syncWithServer()
            })().catch(() => {})
          }
        }
      })
    }
  }

  /** Synchronizes the persistent Worker pool with M via Agent Center T (pulling authoritative custom names). */
  syncWorkerPool(signal?: AbortSignal): Promise<{ synced: boolean; count: number }> {
    if (!this.host.workerPool) return Promise.resolve({ synced: false, count: 0 })
    return this.host.workerPool.syncWithServer(signal).then(res => ({ synced: res.synced, count: res.profiles.length }))
  }

  /** Notifies the local `dsh-live-stream/1` server when T advertises a new `stream_key_kid`. */
  observeLiveStreamKeyKid(kid: string | undefined, signal?: AbortSignal): void {
    this.host.liveStream?.observeServerStreamKeyKid(kid, signal)
  }

  /** Returns whether local `dsh-live-stream/1` verify keys are loaded in memory. */
  hasLiveStreamVerifyKeys(): boolean {
    return Boolean(this.host.liveStream?.activeKid())
  }

  /** Explicitly triggers a host-scoped HS256 verify-key sync from Agent Center T. */
  syncLiveStreamVerifyKeys(signal?: AbortSignal): Promise<boolean> {
    return this.host.liveStream?.syncVerifyKeys(signal) ?? Promise.resolve(false)
  }

  /** Records an Agent Center T outage (fail-closed: zero direct M fallback, surfaces exact affected tasks). */
  recordTOutage(error: unknown): OpsOutageReport {
    const msg = error instanceof Error ? error.message : String(error ?? 'Agent Center T unreachable')
    if (!this.tOutage) {
      this.tOutage = { since: new Date().toISOString(), error: msg.slice(0, 300) }
    } else {
      this.tOutage = { ...this.tOutage, error: msg.slice(0, 300) }
    }
    return this.getOutageReport()
  }

  /** Clears Agent Center T outage state once connectivity is restored. */
  clearTOutage(): void {
    this.tOutage = null
  }

  /** Returns explicit Agent Center T degradation status and every affected local work order / Worker instance / task. */
  getOutageReport(): OpsOutageReport {
    const active = this.host.leases.listActive(this.envScope()).filter(
      lease => lease.workerRole === 'worker' || lease.tAdopted === true,
    )
    const affectedTasks: OpsAffectedTaskSummary[] = active.map(lease => {
      const instKey = leaseKeyOf(lease)
      const pendingInboxTasks = this.workerMcp.listPendingInboxTasks(instKey).length
      const pendingUploadProposals = Object.values(
        this.host.store.get(KV.ops.localUploadProposalsByInstance(instKey)) ?? {},
      ).filter(p => p.status === 'pending_approval' || p.status === 'uploading' || p.status === 'unknown').length
      return {
        workOrderId: lease.woId,
        instanceId: lease.instanceId || lease.runId || instKey,
        actorId: lease.workerActorId,
        status: lease.status,
        ...(lease.activeTaskRef ? { activeTaskRef: lease.activeTaskRef } : {}),
        pendingInboxTasks,
        pendingUploadProposals,
      }
    })
    if (!this.tOutage) {
      return { degraded: false, affectedTasks }
    }
    return {
      degraded: true,
      since: this.tOutage.since,
      error: this.tOutage.error,
      affectedTasks,
    }
  }

  /** Formats a compact health-board summary naming every affected work order/instance during a T outage. */
  formatOutageDetail(prefix = 'Agent Center T 不可用（已阻断直连 M）'): string {
    const report = this.getOutageReport()
    const affected = report.affectedTasks
      .map(t => `${t.workOrderId}/${t.instanceId}${t.activeTaskRef ? `(${t.activeTaskRef})` : ''}`)
      .slice(0, 8)
    const affectedNote = affected.length
      ? `受影响工单/实例(${report.affectedTasks.length}): ${affected.join(', ')}`
      : '当前无活跃工单实例受影响'
    return `${prefix}: ${report.error ?? 'unreachable'} | ${affectedNote}`
  }

  /** Stops ONE exact Worker instance via Agent Center T (`POST /org/workers/{id}/stop`) without disturbing siblings. */
  async stopWorkerInstance(
    instanceKey: string,
    reason = 'controller_stopped',
    signal?: AbortSignal,
  ): Promise<{ stopped: boolean; instanceId: string; alreadyStopped?: boolean }> {
    return this.withInstanceLock(instanceKey, async () => {
      const lease = this.host.leases.getByInstanceKey(instanceKey)
      if (!lease) return { stopped: false, instanceId: '' }
      if (lease.ticketId) {
        await this.host.haltWorkerTurn(lease.ticketId, reason).catch(() => {})
      }
      await this.flushTokenUsageForInstance(instanceKey, signal).catch(() => {})
      this.clearBusyRetry(instanceKey)
      this.purgeEarlyTasksForLease(lease)
      this.workerMcp.terminateInstance(instanceKey)
      this.transfers.abortInstanceTransfers(instanceKey, reason)
      const remote = await this.host.leases.stopWorkerOnT(instanceKey, reason, signal)
      if (lease.ticketId) {
        const ticket = this.host.store.tickets.get(lease.ticketId)
        if (ticket && liveTicket(ticket)) {
          this.host.engine.stopTicket(lease.ticketId, reason)
        }
      }
      return {
        stopped: remote.stopped !== false,
        instanceId: String(remote.instance_id ?? lease.instanceId ?? ''),
        ...(remote.already_stopped === true ? { alreadyStopped: true } : {}),
      }
    })
  }

  /**
   * Handles ONE directed event from Agent Center T (`/events/stream` or `POST /events` poll) for either the
   * Organization Controller (`instanceKey === null`) or an exact Organization Worker (`instanceKey` string):
   * 1) Handles `event: closed` on a Worker stream by stopping ONLY that Worker locally (zero sibling impact).
   * 2) Durably executes `handleControlEvent` FIRST.
   * 3) Advances the exact per-instance or controller event cursor ONLY AFTER durable handling succeeds.
   * 4) Calls T `POST /events { action: 'ack', event_id, task_ref? }` ONLY AFTER durable handling succeeds.
   */
  async handleDirectedOrgEvent(
    instanceKey: string | null,
    ev: ControlEventEnvelope,
    signal?: AbortSignal,
  ): Promise<{ handled: boolean; acked: boolean; closed?: boolean }> {
    const envScope = this.envScope()
    if (ev.event === 'connected') {
      this.clearTOutage()
      return { handled: true, acked: false }
    }

    if (ev.event === 'closed') {
      if (instanceKey) {
        await this.withInstanceLock(instanceKey, async () => {
          const lease = this.host.leases.getByInstanceKey(instanceKey)
          if (!lease) return
          if (lease.ticketId) await this.host.haltWorkerTurn(lease.ticketId, 't_stream_closed').catch(() => {})
          this.clearBusyRetry(instanceKey)
          this.purgeEarlyTasksForLease(lease)
          this.workerMcp.terminateInstance(instanceKey)
          this.transfers.abortInstanceTransfers(instanceKey, 't_stream_closed')
          this.host.leases.updateControlStateByKey(instanceKey, { status: 'stopped', workerToken: '' })
          if (lease.ticketId) {
            const ticket = this.host.store.tickets.get(lease.ticketId)
            if (ticket && liveTicket(ticket)) this.host.engine.stopTicket(lease.ticketId, 't_stream_closed')
          }
        })
      }
      return { handled: true, acked: false, closed: true }
    }

    // Bind Worker-stream events strictly to that Worker's authoritative identity so cross-worker spoofing is impossible
    let normalizedEv = ev
    if (instanceKey) {
      const lease = this.host.leases.getByInstanceKey(instanceKey)
      if (!lease) return { handled: false, acked: false }
      if (ev.instanceId && lease.instanceId && ev.instanceId !== lease.instanceId) {
        return { handled: false, acked: false }
      }
      normalizedEv = {
        ...ev,
        envScope: ev.envScope || lease.envScope || envScope,
        workOrderId: ev.workOrderId || lease.woId,
        instanceId: ev.instanceId || lease.instanceId,
        runId: ev.runId || lease.runId,
        actorId: ev.actorId || lease.workerActorId,
      }
    }

    try {
      await this.handleControlEvent(normalizedEv, signal)
    } catch (error) {
      // Controller-level backlog poison-pill defense: terminal 4xx business errors on stale/closed work orders
      // MUST NOT abort the controller SSE stream or freeze `controllerEventCursorByEnv` forever.
      if (!instanceKey && isTerminalControllerBacklogError(error)) {
        this.host.logger?.warn(
          '[ops-t-events] Ignoring terminal controller event %s (seq=%d, wo=%s, %d %s): %s',
          normalizedEv.event,
          normalizedEv.seqId,
          normalizedEv.workOrderId || '-',
          error.status,
          error.code,
          error.rawMessage,
        )
      } else {
        throw error
      }
    }

    // Guard against "ACK-first, drop-later": for directed structured tasks carrying `task_ref`, ONLY advance cursor &
    // ACK to T if the task was durably persisted into local inbox, already processed, or buffered in earlyTasksByWo!
    if (instanceKey && normalizedEv.taskRef) {
      const taskRev = normalizedEv.taskRevision ?? 1
      const inInbox = Boolean(this.workerMcp.getInboxTask(instanceKey, normalizedEv.taskRef, taskRev))
      const processed = this.host.store.get(KV.ops.processedEventsByInstance(instanceKey)) ?? []
      const inProcessed = Boolean(
        (normalizedEv.eventId && processed.includes(`evt:${normalizedEv.eventId}`))
        || processed.includes(`task:${normalizedEv.taskRef}:${taskRev}`)
        || (normalizedEv.instanceId && processed.includes(`task:${normalizedEv.envScope || envScope}:${normalizedEv.instanceId}:${normalizedEv.taskRef}:${taskRev}`)),
      )
      const earlyEnv: EnvScope = normalizedEv.envScope === 'demo' ? 'demo' : envScope
      const earlyList = this.host.store.get(KV.ops.earlyTasksByWo(this.earlyWoKey(earlyEnv, normalizedEv.workOrderId))) ?? []
      const inEarly = earlyList.some(e => e.taskRef === normalizedEv.taskRef && e.taskRevision === taskRev)
      if (!inInbox && !inProcessed && !inEarly) {
        this.host.logger?.warn(
          '[ops-t-events] Not ACKing event %s (task_ref=%s rev=%d) on %s: task was not durably persisted locally',
          normalizedEv.eventId ?? '',
          normalizedEv.taskRef,
          taskRev,
          instanceKey,
        )
        return { handled: false, acked: false }
      }
    }

    // Advance durable event cursor ONLY AFTER handling succeeded
    if (ev.seqId > 0) {
      if (instanceKey) {
        const prev = this.host.store.get(KV.ops.workerEventCursorByInstance(instanceKey)) ?? 0
        if (ev.seqId > prev) this.host.store.set(KV.ops.workerEventCursorByInstance(instanceKey), ev.seqId)
      } else {
        const prev = this.host.store.get(KV.ops.controllerEventCursorByEnv(envScope)) ?? 0
        if (ev.seqId > prev) {
          this.host.store.set(KV.ops.controllerEventCursorByEnv(envScope), ev.seqId)
          this.host.store.set(KV.ops.lastEventId, ev.seqId)
        }
      }
    }

    // ACK directed event back to T (`POST /events { action: 'ack', event_id, task_ref? }`) ONLY AFTER durable handling!
    let acked = false
    const eventId = String(normalizedEv.eventId ?? '').trim()
    if (eventId) {
      const ackClient = instanceKey
        ? (this.host.leases.getByInstanceKey(instanceKey)?.workerToken
          ? this.host.leases.clientForInstance(instanceKey)
          : undefined)
        : this.host.masterClient()
      if (ackClient) {
        try {
          await ackClient.ackEvent(eventId, normalizedEv.taskRef || undefined, signal)
          acked = true
        } catch (error) {
          if (!(error instanceof OpsApiError && (error.status === 404 || error.status === 401))) {
            this.host.logger?.warn('[ops-t-events] Failed to ACK event %s: %s', eventId, String(error))
          }
        }
      }
    }
    return { handled: true, acked }
  }

  /** Cancels any pending busy-recovery retry timers held by this controller. */
  dispose(): void {
    this.turnProgress.clear()
    for (const keyName of [...this.busyRetryState.keys()]) {
      this.clearBusyRetry(keyName)
    }
  }

  private clearBusyRetry(instanceKey: string): void {
    const existing = this.busyRetryState.get(instanceKey)
    if (!existing) return
    if (existing.timer) clearTimeout(existing.timer)
    this.busyRetryState.delete(instanceKey)
  }

  private scheduleBusyRetry(instanceKey: string, signal?: AbortSignal): void {
    if (signal?.aborted) return
    const prev = this.busyRetryState.get(instanceKey)
    if (prev?.timer) return
    const attempt = prev?.attempts ?? 0
    if (attempt >= MAX_BUSY_RETRY_ATTEMPTS) return
    const delays = this.host.busyRetryDelaysMs && this.host.busyRetryDelaysMs.length > 0
      ? this.host.busyRetryDelaysMs
      : BUSY_RETRY_DELAYS_MS
    const delayMs = delays[Math.min(attempt, delays.length - 1)] ?? 20_000
    const entry: { timer?: ReturnType<typeof setTimeout>; attempts: number } = { attempts: attempt + 1 }
    const timer = setTimeout(() => {
      const cur = this.busyRetryState.get(instanceKey)
      if (!cur || cur.timer !== timer) return
      cur.timer = undefined
      if (signal?.aborted) {
        this.busyRetryState.delete(instanceKey)
        return
      }
      void this.runBusyRetryTick(instanceKey, signal)
    }, delayMs)
    timer.unref?.()
    entry.timer = timer
    this.busyRetryState.set(instanceKey, entry)
  }

  private async runBusyRetryTick(instanceKey: string, signal?: AbortSignal): Promise<void> {
    const lease = this.host.leases.getByInstanceKey(instanceKey)
    if (!lease || lease.workerRole !== 'worker' || lease.status !== 'active' || !isLeaseBindingReady(lease)) {
      this.clearBusyRetry(instanceKey)
      return
    }
    if (lease.ticketId && this.host.isTurnRunning(lease.ticketId)) {
      this.clearBusyRetry(instanceKey)
      return
    }
    if (this.workerMcp.listPendingInboxTasks(instanceKey).length === 0) {
      this.clearBusyRetry(instanceKey)
      return
    }
    if (lease.activeTaskState !== 'waiting_approval') {
      await this.sendHeartbeatByKey(
        instanceKey,
        'DSH Worker 在线待命（等待旧任务收敛后自动恢复排队消息）',
        'DSH-Worker',
        lease.woId,
        signal,
        { activityState: 'standby', waitingFor: '' },
      ).catch(() => {})
    }
    await this.processPendingInboxTasks(instanceKey, signal).catch(() => 0)
  }

  /**
   * Protection 1 (P0) & Protection 4 (P1): Host-level fallback guard sealing orphaned `claimed` tasks
   * whenever the Worker turn has naturally ended (`!isTurnRunning`) without the model calling `ops_finish_task`.
   * Strictly respects all 4 cases:
   * - Case A: Pending machine-auth approval belonging to `activeTaskRef` -> `finish_task(outcome="waiting_approval")`
   * - Case B: Active large-file `upload_proposal` or in-progress machine op (`stopPolling===false && inProgress===true`) -> NEVER auto-close
   * - Case C: Paused / stopped / revoked / running turn -> NEVER auto-close
   * - Case D: Normal turn ended -> `finish_task(outcome="done")` so queued `@` tasks claim immediately
   */
  private async reconcileIdleClaimedTaskUnlocked(
    instanceKey: string,
    opts: { excludeTaskRef?: string; fromBusyError?: boolean; signal?: AbortSignal } = {},
  ): Promise<'not_applicable' | 'skipped_busy_wait' | 'finished_waiting_approval' | 'finished_done' | 'failed'> {
    const lease = this.host.leases.getByInstanceKey(instanceKey)
    // Case C & preconditions: only active bound v1.1 workers with an idle turn and a claimed task
    if (!lease || lease.workerRole !== 'worker' || lease.protocolMode !== 'v1.1' || !isLeaseBindingReady(lease)) {
      if (lease && lease.activeTaskState === 'claimed' && lease.activeTaskRef) {
        this.host.logger?.info(
          '[ops-v11] reconcileIdleClaimedTask not_applicable on %s (role=%s, protocol=%s, bindingReady=%s, task=%s)',
          instanceKey,
          lease.workerRole,
          lease.protocolMode ?? 'legacy',
          String(isLeaseBindingReady(lease)),
          lease.activeTaskRef,
        )
      }
      return 'not_applicable'
    }
    if (lease.status !== 'active' || lease.adminOverrideStopped || lease.removedFromOrder) {
      if (lease.activeTaskState === 'claimed' && lease.activeTaskRef) {
        this.host.logger?.info(
          '[ops-v11] reconcileIdleClaimedTask not_applicable on %s (status=%s, adminStopped=%s, removed=%s, task=%s)',
          instanceKey,
          lease.status,
          String(Boolean(lease.adminOverrideStopped)),
          String(Boolean(lease.removedFromOrder)),
          lease.activeTaskRef,
        )
      }
      return 'not_applicable'
    }
    if (lease.ticketId && this.host.isTurnRunning(lease.ticketId)) {
      if (lease.activeTaskState === 'claimed' && lease.activeTaskRef) {
        this.host.logger?.info(
          '[ops-v11] reconcileIdleClaimedTask not_applicable on %s (isTurnRunning=true, task=%s)',
          instanceKey,
          lease.activeTaskRef,
        )
      }
      return 'not_applicable'
    }
    const eligibleState = lease.activeTaskState === 'claimed'
      || (opts.fromBusyError === true && lease.activeTaskState !== 'waiting_approval')
    if (!eligibleState || !lease.activeTaskRef) {
      return 'not_applicable'
    }
    if (opts.excludeTaskRef && lease.activeTaskRef === opts.excludeTaskRef) {
      return 'not_applicable'
    }

    const taskRef = lease.activeTaskRef
    const taskRevision = lease.activeTaskRevision ?? 1
    const ops = Object.values(this.workerMcp.getOperations(instanceKey))

    // Case A: Pending machine authorization approval belonging to `taskRef`
    let pendingMachineReqId = ''
    if (
      lease.pendingApprovalRequestId
      && (!lease.pendingApprovalTaskRef || lease.pendingApprovalTaskRef === taskRef)
    ) {
      const ownerOp = ops.find(op => op.requestId === lease.pendingApprovalRequestId)
      if (!ownerOp || ownerOp.taskRef === taskRef) {
        pendingMachineReqId = lease.pendingApprovalRequestId
      }
    }
    if (!pendingMachineReqId) {
      const pendingMachineOp = ops.find(
        op => op.taskRef === taskRef
          && op.status === 'pending_approval'
          && op.approvalKind !== 'upload_proposal'
          && Boolean(op.requestId),
      )
      if (pendingMachineOp?.requestId) pendingMachineReqId = pendingMachineOp.requestId
    }
    if (pendingMachineReqId) {
      try {
        await this.workerMcp.finishTask(instanceKey, {
          taskRef,
          taskRevision,
          outcome: 'waiting_approval',
          requestId: pendingMachineReqId,
          summary: '宿主兜底：本轮模型回合已结束，保持等待机台授权审批',
          signal: opts.signal,
        })
        this.host.logger?.warn(
          '[ops-v11] Auto-finished orphaned claimed task %s@%d as waiting_approval (request_id=%s) on %s',
          taskRef,
          taskRevision,
          pendingMachineReqId,
          instanceKey,
        )
        return 'finished_waiting_approval'
      } catch (err) {
        this.host.logger?.warn(
          '[ops-v11] Failed to auto-finish claimed task %s@%d as waiting_approval on %s: %s',
          taskRef,
          taskRevision,
          instanceKey,
          String(err),
        )
        return 'failed'
      }
    }

    // Case B: Active large-file `upload_proposal` or in-progress machine operation -> NEVER close as `done`!
    // Strictly isolate local proposals by `taskRef` (when present) and ignore stale/zombie records (>24h or orphaned uploading >10m).
    const nowMs = this.host.nowMs ? this.host.nowMs() : Date.now()
    const localProposals = Object.values(this.host.store.get(KV.ops.localUploadProposalsByInstance(instanceKey)) ?? {})
    const blockingLocalProposals = localProposals.filter(p => {
      if (p.runId && lease.runId && p.runId !== lease.runId) return false
      if (p.status !== 'pending_approval' && p.status !== 'uploading') return false
      if (p.taskRef && p.taskRef !== taskRef) return false
      const updatedMs = Date.parse(p.updatedAt ?? '')
      if (Number.isFinite(updatedMs) && nowMs - updatedMs >= STALE_LOCAL_PROPOSAL_TTL_MS) return false
      if (
        p.status === 'uploading'
        && !this.transfers.isProposalUploading(instanceKey, p.proposalId)
        && !this.workerMcp.isLocalProposalInFlight(instanceKey, p.proposalId)
        && Number.isFinite(updatedMs)
        && nowMs - updatedMs >= STALE_UPLOADING_PROPOSAL_IDLE_MS
      ) {
        return false
      }
      return true
    })
    const blockingOpUploadProposals = ops.filter(
      op => op.taskRef === taskRef && isPollableUploadApproval(op),
    )
    const blockingMachineOps = ops.filter(
      op => op.taskRef === taskRef
        && op.source === 'machine'
        && op.stopPolling === false
        && op.inProgress === true
        && op.status !== 'succeeded'
        && op.status !== 'failed',
    )
    if (blockingLocalProposals.length > 0 || blockingOpUploadProposals.length > 0 || blockingMachineOps.length > 0) {
      this.host.logger?.info(
        '[ops-v11] Keeping claimed task %s@%d open on idle for %s (skipped_busy_wait: localProposals=[%s], opProposals=[%s], machineOps=[%s])',
        taskRef,
        taskRevision,
        instanceKey,
        blockingLocalProposals.map(p => `${p.proposalId}:${p.status}`).join(','),
        blockingOpUploadProposals.map(o => `${o.operationId}:${o.status}`).join(','),
        blockingMachineOps.map(o => `${o.operationId}:${o.tool}:${o.status}`).join(','),
      )
      return 'skipped_busy_wait'
    }

    // Case D: Normal turn naturally ended without calling `ops_finish_task` -> seal as `done`
    try {
      await this.workerMcp.finishTask(instanceKey, {
        taskRef,
        taskRevision,
        outcome: 'done',
        summary: '宿主兜底：本轮模型回合已自然结束（自动补齐任务封口）',
        signal: opts.signal,
      })
      this.host.logger?.warn(
        '[ops-v11] Auto-finished orphaned claimed task %s@%d as done on %s (model ended turn without ops_finish_task)',
        taskRef,
        taskRevision,
        instanceKey,
      )
      return 'finished_done'
    } catch (err) {
      this.host.logger?.warn(
        '[ops-v11] Failed to auto-finish claimed task %s@%d as done on %s: %s',
        taskRef,
        taskRevision,
        instanceKey,
        String(err),
      )
      return 'failed'
    }
  }

  /**
   * Queries Center T (`mcpGetTask`) for a locally `claimed` task and mirrors authoritative non-claimed / terminal
   * state (or 400/404/410/409 terminal conflicts) back into local lease & inbox state.
   */
  private async syncClaimedTaskFromCenterUnlocked(
    instanceKey: string,
    lease: PersistedWorkerLease,
    signal?: AbortSignal,
  ): Promise<{
    lease: PersistedWorkerLease
    healed: boolean
    stillClaimedRemotely: boolean
    remoteState?: string
    transientError?: boolean
  }> {
    const prevActiveTaskRef = lease.activeTaskRef
    const prevActiveTaskRev = lease.activeTaskRevision ?? 1
    if (!prevActiveTaskRef || !lease.workerToken) {
      return { lease, healed: false, stillClaimedRemotely: false }
    }
    try {
      const prevInfo = await this.host.leases.clientForInstance(instanceKey).mcpGetTask(
        lease.woId,
        lease.runId,
        { task_ref: prevActiveTaskRef, revision: prevActiveTaskRev },
        signal,
      )
      const remoteState = String(prevInfo.state ?? '').trim().toLowerCase()
      if (remoteState && remoteState !== 'claimed') {
        const isRemoteDone = remoteState === 'done' || remoteState === 'completed' || remoteState === 'finished'
        const isRemoteTerminalOther = remoteState === 'failed'
          || remoteState === 'cancelled'
          || remoteState === 'canceled'
          || remoteState === 'expired'
          || remoteState === 'absorbed'
        const mappedLeaseState: NonNullable<PersistedWorkerLease['activeTaskState']> = remoteState === 'waiting_approval'
          ? 'waiting_approval'
          : isRemoteDone
            ? 'done'
            : remoteState === 'failed'
              ? 'failed'
              : 'idle'
        const updated = this.host.leases.updateControlStateByKey(instanceKey, {
          activeTaskState: mappedLeaseState,
          ...(isRemoteDone || isRemoteTerminalOther
            ? {
              activeTaskRef: undefined,
              activeTaskRevision: undefined,
              pendingApprovalRequestId: undefined,
              pendingApprovalTaskRef: undefined,
            }
            : {}),
        }) ?? lease
        if (isRemoteDone || isRemoteTerminalOther) {
          this.workerMcp.updateInboxTask(
            instanceKey,
            prevActiveTaskRef,
            prevActiveTaskRev,
            {
              state: isRemoteDone
                ? 'done'
                : remoteState === 'absorbed'
                  ? 'absorbed'
                  : remoteState === 'failed'
                    ? 'failed'
                    : 'expired',
            },
          )
        }
        this.staleClaimedSyncState.delete(`${instanceKey}|${prevActiveTaskRef}`)
        this.host.logger?.info(
          '[ops-v11] Healed stale local claimed task %s@%d on %s from Center T authoritative state=%s -> local=%s',
          prevActiveTaskRef,
          prevActiveTaskRev,
          instanceKey,
          remoteState,
          mappedLeaseState,
        )
        return { lease: updated, healed: true, stillClaimedRemotely: false, remoteState }
      }
      return { lease, healed: false, stillClaimedRemotely: true, remoteState: remoteState || 'claimed' }
    } catch (prevErr) {
      if (
        prevErr instanceof OpsApiError
        && (
          prevErr.status === 400
          || prevErr.status === 404
          || prevErr.status === 410
          || (prevErr.status === 409 && (prevErr.code === 'version_conflict' || prevErr.code === 'stale_run' || prevErr.code === 'task_expired'))
        )
      ) {
        const updated = this.host.leases.updateControlStateByKey(instanceKey, {
          activeTaskState: 'idle',
          activeTaskRef: undefined,
          activeTaskRevision: undefined,
          pendingApprovalRequestId: undefined,
          pendingApprovalTaskRef: undefined,
        }) ?? lease
        this.workerMcp.updateInboxTask(instanceKey, prevActiveTaskRef, prevActiveTaskRev, { state: 'expired' })
        this.staleClaimedSyncState.delete(`${instanceKey}|${prevActiveTaskRef}`)
        this.host.logger?.info(
          '[ops-v11] Cleared stale local claimed task %s@%d on %s after Center T returned HTTP %d (%s)',
          prevActiveTaskRef,
          prevActiveTaskRev,
          instanceKey,
          prevErr.status,
          prevErr.code,
        )
        return { lease: updated, healed: true, stillClaimedRemotely: false, remoteState: `http_${prevErr.status}` }
      }
      this.host.logger?.warn(
        '[ops-v11] Failed to probe stale local claimed task %s@%d on %s via mcpGetTask: %s',
        prevActiveTaskRef,
        prevActiveTaskRev,
        instanceKey,
        prevErr instanceof Error ? prevErr.message : String(prevErr),
      )
      return { lease, healed: false, stillClaimedRemotely: true, transientError: true }
    }
  }

  /**
   * Self-heals an idle Worker lease whose local `activeTaskState` is stuck on `'claimed'`:
   * 1. Attempts local `reconcileIdleClaimedTaskUnlocked` first (sealing via `finishTask` if still claim-owned);
   * 2. Falls back to throttled Center T `mcpGetTask` sync (with 25s heartbeat grace & 60s -> 300s backoff on errors)
   *    so tasks silently closed by T's standby reconciler immediately converge locally.
   */
  async reconcileStaleClaimedTask(
    instanceKey: string,
    opts: { bypassGrace?: boolean; bypassThrottle?: boolean; queryCenterOnly?: boolean; signal?: AbortSignal } = {},
  ): Promise<'not_applicable' | 'throttled' | 'healed_via_finish_task' | 'healed_via_get_task' | 'still_claimed_remotely' | 'transient_error'> {
    return this.withInstanceLock(instanceKey, async () => {
      const lease = this.host.leases.getByInstanceKey(instanceKey)
      if (
        !lease
        || lease.workerRole !== 'worker'
        || lease.status !== 'active'
        || lease.adminOverrideStopped
        || lease.removedFromOrder
        || lease.protocolMode !== 'v1.1'
        || !isLeaseBindingReady(lease)
        || !lease.workerToken
        || lease.activeTaskState !== 'claimed'
        || !lease.activeTaskRef
      ) {
        return 'not_applicable'
      }
      if (lease.ticketId && this.host.isTurnRunning(lease.ticketId)) {
        return 'not_applicable'
      }

      const nowMs = this.host.nowMs ? this.host.nowMs() : Date.now()
      const taskRef = lease.activeTaskRef
      if (!opts.bypassGrace) {
        const updatedMs = Date.parse(lease.updatedAt ?? '')
        if (Number.isFinite(updatedMs) && nowMs - updatedMs < STALE_CLAIMED_HEARTBEAT_GRACE_MS) {
          return 'throttled'
        }
      }

      const syncKey = `${instanceKey}|${taskRef}`
      const prevThrottle = this.staleClaimedSyncState.get(syncKey)
      if (!opts.bypassThrottle && prevThrottle && nowMs < prevThrottle.nextAllowedAtMs) {
        return 'throttled'
      }

      if (!opts.queryCenterOnly) {
        const localRes = await this.reconcileIdleClaimedTaskUnlocked(instanceKey, { signal: opts.signal })
        if (localRes === 'finished_done' || localRes === 'finished_waiting_approval') {
          this.staleClaimedSyncState.delete(syncKey)
          return 'healed_via_finish_task'
        }
      }

      const latest = this.host.leases.getByInstanceKey(instanceKey)
      if (!latest || latest.activeTaskState !== 'claimed' || !latest.activeTaskRef) {
        this.staleClaimedSyncState.delete(syncKey)
        return 'healed_via_finish_task'
      }
      if (latest.ticketId && this.host.isTurnRunning(latest.ticketId)) {
        return 'not_applicable'
      }

      const synced = await this.syncClaimedTaskFromCenterUnlocked(instanceKey, latest, opts.signal)
      if (synced.healed) {
        return 'healed_via_get_task'
      }
      if (synced.transientError) {
        const fails = (prevThrottle?.consecutiveFails ?? 0) + 1
        const backoffMs = Math.min(
          STALE_CLAIMED_SYNC_MAX_BACKOFF_MS,
          STALE_CLAIMED_SYNC_MIN_INTERVAL_MS * (2 ** Math.min(fails - 1, 3)),
        )
        this.recordStaleClaimedThrottle(syncKey, {
          lastCheckedAtMs: nowMs,
          consecutiveFails: fails,
          nextAllowedAtMs: nowMs + backoffMs,
        })
        return 'transient_error'
      }
      this.recordStaleClaimedThrottle(syncKey, {
        lastCheckedAtMs: nowMs,
        consecutiveFails: 0,
        nextAllowedAtMs: nowMs + STALE_CLAIMED_SYNC_MIN_INTERVAL_MS,
      })
      return 'still_claimed_remotely'
    })
  }

  /**
   * Immediate pre-check triggered before `workerPool.tryStartRoaming` on `roam.wake`:
   * verifies any idle bound work-order lease belonging to `profileId` whose local `activeTaskState === 'claimed'`
   * against Center T (read-only `mcpGetTask`, bounded by `signal`) so completed tasks never falsely return `worker_busy_on_order`,
   * while tasks still genuinely `claimed` on T remain safely protected.
   */
  async reconcileStaleClaimedForProfile(profileId: string, signal?: AbortSignal): Promise<void> {
    const cleanProfileId = String(profileId ?? '').trim()
    if (!cleanProfileId) return
    const profile = this.host.workerPool?.getProfile(cleanProfileId)
    const activeLeases = this.host.leases.listActive(this.envScope()).filter(lease => {
      if (lease.workerRole !== 'worker' || lease.status !== 'active') return false
      if (lease.activeTaskState !== 'claimed' || !lease.activeTaskRef) return false
      if (lease.ticketId && this.host.isTurnRunning(lease.ticketId)) return false
      const pid = String(lease.poolWorkerId ?? '').trim()
      if (pid === cleanProfileId) return true
      if (profile?.currentInstanceKey && leaseKeyOf(lease) === profile.currentInstanceKey) return true
      return false
    })
    for (const lease of activeLeases) {
      await this.reconcileStaleClaimedTask(leaseKeyOf(lease), {
        bypassGrace: true,
        bypassThrottle: true,
        queryCenterOnly: true,
        signal,
      }).catch(() => {})
    }
  }

  private recordStaleClaimedThrottle(
    syncKey: string,
    state: { lastCheckedAtMs: number; consecutiveFails: number; nextAllowedAtMs: number },
  ): void {
    this.staleClaimedSyncState.set(syncKey, state)
    while (this.staleClaimedSyncState.size > 256) {
      const oldest = this.staleClaimedSyncState.keys().next().value
      if (oldest === undefined) break
      this.staleClaimedSyncState.delete(oldest)
    }
  }

  /** Keeps controller & MCP in-memory per-instance state synced when a placeholder/legacy key is re-indexed to a bound key. */
  private rekeyControllerState(oldKey: string, newKey: string): void {
    if (!oldKey || !newKey || oldKey === newKey) return
    this.clearBusyRetry(oldKey)
    const holdSig = this.activeHolds.get(oldKey)
    if (holdSig !== undefined) {
      if (!this.activeHolds.has(newKey)) this.activeHolds.set(newKey, holdSig)
      this.activeHolds.delete(oldKey)
    }
    const oldPrefix = `${oldKey}:`
    for (const k of [...this.deliveredMentionKeys]) {
      if (k.startsWith(oldPrefix)) {
        this.deliveredMentionKeys.add(`${newKey}:${k.slice(oldPrefix.length)}`)
        this.deliveredMentionKeys.delete(k)
      }
    }
    const oldSyncPrefix = `${oldKey}|`
    for (const [k, v] of [...this.staleClaimedSyncState.entries()]) {
      if (k.startsWith(oldSyncPrefix)) {
        const nextK = `${newKey}|${k.slice(oldSyncPrefix.length)}`
        if (!this.staleClaimedSyncState.has(nextK)) this.staleClaimedSyncState.set(nextK, v)
        this.staleClaimedSyncState.delete(k)
      }
    }
    this.workerMcp.rekeyInstance(oldKey, newKey)
    this.transfers.rekeyInstance(oldKey, newKey)
    this.tokenUsageReporter.rekeyInstance(oldKey, newKey)
    const oldFlush = this.tokenFlushTimers.get(oldKey)
    if (oldFlush) {
      clearTimeout(oldFlush)
      this.tokenFlushTimers.delete(oldKey)
      this.scheduleTokenUsageFlush(newKey)
    }
  }

  /** Seeds per-session provider/model metadata & seq watermark when a Worker or subagent session is bound. */
  seedWorkerTokenUsageSession(_ticketId: string, sessionId: string, snapshotEvents: readonly SessionUsageEventLike[]): void {
    this.tokenUsageTracker.seedFromSnapshot(sessionId, snapshotEvents)
  }

  /** Clears per-session in-memory token tracking state when an Agent session is disposed. */
  clearWorkerTokenUsageSession(sessionId: string): void {
    this.tokenUsageTracker.clear(sessionId)
  }

  /** Seeds per-session provider/model metadata & seq watermark when a `roam-<roamId>` session is bound. */
  seedRoamTokenUsageSession(_roamId: string, sessionId: string, snapshotEvents: readonly SessionUsageEventLike[]): void {
    this.tokenUsageTracker.seedFromSnapshot(sessionId, snapshotEvents)
  }

  /** Clears per-session in-memory token tracking state when a `roam-<roamId>` session is disposed. */
  clearRoamTokenUsageSession(sessionId: string): void {
    this.tokenUsageTracker.clear(sessionId)
  }

  /**
   * Observes a live DSH `session/event` from an isolated `roam-<roamId>` session (`CM-016`), enqueues any
   * positive LLM `TokenUsage` durably under `roam:<roamId>` (`work_order_id = "ROAM:<roamId>"`, `source = "dsh_roam"`),
   * and schedules a short coalesced flush strictly via Controller Token (`POST /org/token-usage`).
   * Never reads or mutates any work-order lease or `lastTriggerActor*` attribution.
   */
  recordRoamSessionEvent(
    roamId: string,
    sessionId: string,
    event: SessionUsageEventLike,
    meta?: Omit<RoamTokenUsageMeta, 'roamId'>,
  ): OpsTokenUsageEvent | undefined {
    const cleanRoamId = roamId.trim()
    if (!cleanRoamId) return undefined
    const sample = this.tokenUsageTracker.observe(sessionId, event, { subagent: false })
    if (!sample) return undefined
    const usageEvent = buildRoamTokenUsageEvent(sample, {
      roamId: cleanRoamId,
      profileId: meta?.profileId,
      actorId: meta?.actorId,
      displayName: meta?.displayName,
    })
    if (!usageEvent) return undefined
    const outboxKey = roamTokenUsageOutboxKey(cleanRoamId)
    const added = this.tokenUsageReporter.enqueue(outboxKey, usageEvent)
    if (added) {
      this.scheduleTokenUsageFlush(outboxKey, 1_500)
    }
    return usageEvent
  }

  /** Flushes all buffered LLM token usage events for one roaming session (`roam:<roamId>` via Controller Token). */
  async flushRoamTokenUsage(
    roamId: string,
    signal?: AbortSignal,
    opts: { forceProbe?: boolean } = {},
  ): Promise<TokenUsageFlushResult> {
    const cleanRoamId = roamId.trim()
    if (!cleanRoamId) return { sent: 0, remaining: 0, status: 'empty' }
    return this.flushTokenUsageForInstance(roamTokenUsageOutboxKey(cleanRoamId), signal, opts)
  }

  /** Cancels any pending debounced token-usage flush timers (e.g. during graceful shutdown). */
  clearTokenUsageTimers(): void {
    for (const timer of this.tokenFlushTimers.values()) clearTimeout(timer)
    this.tokenFlushTimers.clear()
  }

  /** Persists latest human/external trigger attribution on `instanceKey` so subsequent LLM steps report accurate person attribution. */
  private recordLeaseTriggerAttribution(instanceKey: string, attr: TriggerAttribution): void {
    const clean = normalizeTriggerAttribution(attr)
    if (!clean.triggerActorId && !clean.triggerMessageId) return
    const patch: Parameters<WorkerLeaseManager['updateControlStateByKey']>[1] = {}
    if (clean.triggerActorId) {
      patch.lastTriggerActorId = clean.triggerActorId
      patch.lastTriggerActorName = clean.triggerActorName
      patch.lastTriggerActorType = clean.triggerActorType
    }
    if (clean.triggerMessageId) {
      patch.lastTriggerMessageId = clean.triggerMessageId
    }
    this.host.leases.updateControlStateByKey(instanceKey, patch)
  }

  /**
   * Observes a live DSH `session/event` from a Worker or Worker-subagent session, enqueues any positive
   * LLM `TokenUsage` durably with deterministic `idempotency_key`, and schedules an immediate coalesced flush to T.
   */
  recordWorkerSessionEvent(
    ticketId: string,
    sessionId: string,
    event: SessionUsageEventLike,
    meta: { subagent?: boolean } = {},
  ): OpsTokenUsageEvent | undefined {
    this.observeWorkerAssistantMessageForSteerGuard(ticketId, event, meta)
    const sample = this.tokenUsageTracker.observe(sessionId, event, { subagent: meta.subagent })
    if (!sample) return undefined
    const lease = this.host.leases.getByTicket(ticketId)
    const woId = lease?.woId ?? this.host.leases.woIdFor(ticketId)
    if (!woId) return undefined
    const instKey = lease ? leaseKeyOf(lease) : woId
    const usageEvent = buildOpsTokenUsageEvent(
      sample,
      lease ?? {
        woId,
        runId: '',
        leaseId: '',
        workerActorId: '',
        workerDisplayName: '',
        workerRole: 'worker',
      },
    )
    if (!usageEvent) return undefined
    const added = this.tokenUsageReporter.enqueue(instKey, usageEvent)
    if (added) {
      this.scheduleTokenUsageFlush(instKey)
    }
    return usageEvent
  }

  private scheduleTokenUsageFlush(instanceKey: string, delayMs = 250): void {
    if (this.tokenFlushTimers.has(instanceKey)) return
    const timer = setTimeout(() => {
      this.tokenFlushTimers.delete(instanceKey)
      void this.tokenUsageReporter.flushInstance(instanceKey).catch(() => {})
    }, delayMs)
    timer.unref?.()
    this.tokenFlushTimers.set(instanceKey, timer)
  }

  /** Flushes all buffered LLM token usage events for one Worker instance (`POST /org/token-usage`). */
  async flushTokenUsageForInstance(
    instanceKey: string,
    signal?: AbortSignal,
    opts: { forceProbe?: boolean } = {},
  ): Promise<TokenUsageFlushResult> {
    const timer = this.tokenFlushTimers.get(instanceKey)
    if (timer) {
      clearTimeout(timer)
      this.tokenFlushTimers.delete(instanceKey)
    }
    return this.tokenUsageReporter.flushInstance(instanceKey, { signal, forceProbe: opts.forceProbe })
  }

  /** Flushes all pending buffered LLM token usage events across every Worker instance in SQLite. */
  async flushAllPendingTokenUsage(
    signal?: AbortSignal,
    opts: { forceProbe?: boolean } = {},
  ): Promise<{ sent: number; remaining: number }> {
    this.clearTokenUsageTimers()
    return this.tokenUsageReporter.flushAll(signal, opts)
  }

  /**
   * Idempotently ensures a bound v1.1 instance (`pending_bind -> bound`, `legacy -> bound`, or an active instance
   * mistakenly bound to a historic human-stopped/ended Ticket) has a valid LIVE standby Ticket and workspace directory
   * on disk BEFORE draining early/pending Center tasks.
   * Re-entering for an already-provisioned LIVE Ticket is a safe no-op (never creates a second workspace or starts the model).
   */
  private async ensureStandbyWorkspaceForBoundLease(instanceKey: string, signal?: AbortSignal): Promise<void> {
    let lease = this.host.leases.getByInstanceKey(instanceKey)
    if (!lease || lease.workerRole !== 'worker' || lease.protocolMode !== 'v1.1' || !isLeaseBindingReady(lease)) return
    if (lease.status !== 'active' && lease.status !== 'paused') return

    // Self-heal workerSuffix from actor_id (e.g. `worker:WO-20261215-002:W2`) when T omitted explicit worker_suffix
    const inferredSuffix = inferWorkerSuffixFromActorId(lease.workerActorId)
    if (inferredSuffix && lease.workerSuffix !== inferredSuffix) {
      lease = this.host.leases.save({ ...lease, workerSuffix: inferredSuffix, updatedAt: new Date().toISOString() })
    }

    const existingTicket = lease.ticketId && this.host.store.tickets
      ? this.host.store.tickets.get(lease.ticketId)
      : undefined
    // Reuse ONLY when existingTicket is still LIVE (never keep a dead human-stopped/ended historic Ticket on an active bound Worker!)
    if (existingTicket && liveTicket(existingTicket)) {
      if (existingTicket.execution?.directory) {
        await mkdir(existingTicket.execution.directory, { recursive: true }).catch(() => {})
      }
      this.host.leases.bindTicket(lease.woId, existingTicket.id, 'work', instanceKey)
      return
    }
    if (existingTicket && !liveTicket(existingTicket)) {
      this.host.logger?.warn(
        '[ops-v11] Replacing dead/ended historic Ticket %s (endedBy=%s) for active bound instance %s (%s #%s)',
        existingTicket.id,
        existingTicket.ended?.by ?? 'unknown',
        lease.instanceId ?? instanceKey,
        lease.woId,
        lease.workerSuffix,
      )
    }

    if (typeof this.host.engine?.dispatchDirect !== 'function') return

    const envScope = lease.envScope ?? this.envScope()
    const woId = lease.woId
    let resolvedFolderKey = ''
    let resolvedTitle = woId
    if (lease.workerToken) {
      try {
        const initDetail = await this.host.leases.clientForInstance(instanceKey).getWorkOrder(woId, 0, signal)
        const initWo = (initDetail.work_order && typeof initDetail.work_order === 'object' ? initDetail.work_order : initDetail) as Record<string, unknown>
        const serverFolderKey = String(initWo.folder_key ?? initDetail.folder_key ?? '').trim()
        if (serverFolderKey) resolvedFolderKey = serverFolderKey
        const serverTitle = String(initWo.issue_title ?? initDetail.issue_title ?? '').trim()
        if (serverTitle) resolvedTitle = serverTitle
        const initLatestSeq = Number(initWo.latest_seq ?? initDetail.latest_seq ?? 0)
        const initMsgs = Array.isArray(initWo.messages)
          ? (initWo.messages as Array<Record<string, unknown>>)
          : Array.isArray(initDetail.messages)
            ? (initDetail.messages as Array<Record<string, unknown>>)
            : []
        const initMaxSeq = Number.isFinite(initLatestSeq) && initLatestSeq > 0
          ? Math.trunc(initLatestSeq)
          : initMsgs.reduce((acc, m) => Math.max(acc, Number(m.seq ?? 0) || 0), 0)
        if (initMaxSeq > 0 && initMaxSeq > this.lastSeqOf(instanceKey, woId)) {
          this.setLastSeq(instanceKey, woId, initMaxSeq)
        }
      } catch { /* Fall back cleanly to woId when offline/minimal detail mock. */ }
    }

    const otherInstancesOnWo = this.host.leases.listByWo(woId, envScope).filter(r => leaseKeyOf(r) !== instanceKey).length
    const baseFolder = resolveWorkOrderFolderName(resolvedFolderKey, woId)
    const suffixTag = lease.workerSuffix || lease.instanceId || 'W2'
    const useScoped = otherInstancesOnWo > 0 || (suffixTag.length > 0 && suffixTag.toUpperCase() !== 'W1')
    const folderName = useScoped ? `${baseFolder}__${suffixTag}` : baseFolder
    let triggerId = key('ops', 'dispatch', woId, lease.instanceId || lease.workerActorId || lease.workerSuffix || 'W1')
    const candidateTicketId = key('ticket', key('decision', 'direct', triggerId))
    const collidingTicket = this.host.store.tickets.get(candidateTicketId)
    if (collidingTicket && !liveTicket(collidingTicket)) {
      triggerId = key('ops', 'standby', woId, lease.instanceId || lease.runId || suffixTag, String(Date.now()))
    }
    const trigger = this.buildTrigger(
      triggerId,
      woId,
      'ops-platform',
      true,
      buildInitialIntakePrompt(woId, resolvedTitle),
      new Date().toISOString(),
      {
        dispatch: true,
        standby: true,
        ...(lease.workerSuffix ? { workerSuffix: lease.workerSuffix } : {}),
        ...(lease.instanceId ? { instanceId: lease.instanceId } : {}),
        ...(lease.runId ? { runId: lease.runId } : {}),
        ...(lease.workerActorId ? { workerActorId: lease.workerActorId } : {}),
      },
    )
    const ticket = this.host.engine.dispatchDirect(trigger, {
      title: (useScoped ? `${woId} #${suffixTag} ${resolvedTitle}` : `${woId} ${resolvedTitle}`).trim().slice(0, 200),
      scope: useScoped ? `${woId}:${suffixTag}` : woId,
      worktreeName: folderName,
      exactDirectory: true,
      standby: true,
    })
    if (ticket.execution?.directory) {
      await mkdir(ticket.execution.directory, { recursive: true }).catch(() => {})
    }
    const latest = this.host.leases.getByInstanceKey(instanceKey)
    if (latest) {
      if (latest.ticketId !== ticket.id) {
        this.host.leases.save({ ...latest, ticketId: ticket.id, updatedAt: new Date().toISOString() })
      }
      this.host.leases.bindTicket(woId, ticket.id, 'work', instanceKey)
    }
    await this.sendHeartbeatByKey(instanceKey, 'DSH Worker 中心绑定已就绪，等待中心任务派发', 'DSH-Worker', woId, signal, {
      activityState: 'standby',
      waitingFor: '',
    }).catch(() => {})
  }

  /** Checks whether `commandId` has been confirmed ACKed by M (21-02: never true after failed ACK). */
  isCommandAcked(instanceKey: string, commandId: string): boolean {
    if (!commandId) return false
    if (this.ackedCommands.has(commandId)) return true
    const persisted = this.host.store.get(KV.ops.ackedCommandsByInstance(instanceKey)) ?? []
    if (persisted.includes(commandId)) {
      this.ackedCommands.add(commandId)
      return true
    }
    return false
  }

  /** Lists unconfirmed command ACKs awaiting retry (21-02). */
  getPendingControlAcks(instanceKey: string): PersistedPendingControlAck[] {
    return this.host.store.get(KV.ops.pendingControlAcksByInstance(instanceKey)) ?? []
  }

  private markCommandAcked(instanceKey: string, commandId: string): void {
    if (!commandId) return
    this.ackedCommands.add(commandId)
    const prev = this.host.store.get(KV.ops.ackedCommandsByInstance(instanceKey)) ?? []
    const nextAcked = prev.includes(commandId) ? prev : [...prev, commandId].slice(-500)
    const pending = this.getPendingControlAcks(instanceKey).filter(p => p.commandId !== commandId)
    this.host.store.atomic(() => {
      this.host.store.set(KV.ops.ackedCommandsByInstance(instanceKey), nextAcked)
      if (pending.length === 0) this.host.store.delete(KV.ops.pendingControlAcksByInstance(instanceKey))
      else this.host.store.set(KV.ops.pendingControlAcksByInstance(instanceKey), pending)
    })
  }

  private recordPendingControlAck(
    instanceKey: string,
    payload: Omit<PersistedPendingControlAck, 'attempts' | 'lastError' | 'updatedAt'>,
    lastError: string,
  ): void {
    const prev = this.getPendingControlAcks(instanceKey)
    const existing = prev.find(p => p.commandId === payload.commandId)
    const entry: PersistedPendingControlAck = {
      ...payload,
      attempts: (existing?.attempts ?? 0) + 1,
      lastError: lastError.slice(0, 300),
      updatedAt: new Date().toISOString(),
    }
    const next = existing
      ? prev.map(p => (p.commandId === payload.commandId ? entry : p))
      : [...prev, entry]
    this.host.store.set(KV.ops.pendingControlAcksByInstance(instanceKey), next)
  }

  /** Retries any persisted unconfirmed command ACKs for `instanceKey` (21-02). Never blocks Agent wake; drops stale old-round or 404/409/410 ACKs. */
  async retryPendingControlAcks(instanceKey: string, signal?: AbortSignal): Promise<number> {
    const pending = this.getPendingControlAcks(instanceKey)
    if (!pending.length) return 0
    const lease = this.host.leases.getByInstanceKey(instanceKey)
    if (!lease || !lease.workerToken) return 0
    let confirmed = 0
    for (const item of pending) {
      if (this.isCommandAcked(instanceKey, item.commandId)) continue
      // Drop pending ACKs belonging to an older/superseded run so stale old rounds never linger or interfere
      if (item.runId && lease.runId && item.runId !== lease.runId) {
        this.markCommandAcked(instanceKey, item.commandId)
        continue
      }
      try {
        const resp = await this.host.leases.clientForInstance(instanceKey).ackControl(
          item.runId,
          {
            status: item.status,
            command_id: item.commandId,
            done_summary: item.done_summary,
            current_progress: item.current_progress,
            remaining_items: item.remaining_items,
            blockers: item.blockers,
            suggestion: item.suggestion,
            ask_division: item.ask_division,
          },
          signal,
        )
        if (resp.ok !== false && resp._empty_body !== true && resp._non_json !== true) {
          this.markCommandAcked(instanceKey, item.commandId)
          confirmed++
        }
      } catch (error) {
        if (error instanceof OpsApiError && (error.status === 400 || error.status === 404 || error.status === 409 || error.status === 410)) {
          // Terminal/non-existent/already-closed command or old run: discard so it never loops or affects wake
          this.markCommandAcked(instanceKey, item.commandId)
          continue
        }
        this.recordPendingControlAck(
          instanceKey,
          {
            commandId: item.commandId,
            runId: item.runId,
            status: item.status,
            done_summary: item.done_summary,
            current_progress: item.current_progress,
            remaining_items: item.remaining_items,
            blockers: item.blockers,
            suggestion: item.suggestion,
            ask_division: item.ask_division,
          },
          error instanceof Error ? error.message : String(error),
        )
      }
    }
    return confirmed
  }

  /**
   * Checks v1.2 §2 invariant identity before applying control or lease version updates from any page or snapshot.
   * Ensures an older page NEVER overwrites a newer instance's lease_revision, run_revision, or hold!
   */
  private matchesInvariantIdentity(
    lease: PersistedWorkerLease,
    snap: {
      env_scope?: unknown
      work_order_id?: unknown
      actor_id?: unknown
      controller_id?: unknown
      agent_id?: unknown
      binding_revision?: unknown
      run_id?: unknown
      instance_id?: unknown
      lease_id?: unknown
    },
  ): boolean {
    const env = String(snap.env_scope ?? '').trim().toLowerCase()
    if (env && lease.envScope && env !== lease.envScope) return false
    const wo = String(snap.work_order_id ?? '').trim()
    if (wo && wo !== lease.woId) return false
    const actor = String(snap.actor_id ?? '').trim()
    if (actor && lease.workerActorId && actor.toLowerCase() !== lease.workerActorId.toLowerCase()) return false
    const ctrl = String(snap.controller_id ?? '').trim()
    if (ctrl && lease.controllerId && ctrl !== lease.controllerId) return false
    const ag = String(snap.agent_id ?? '').trim()
    if (ag && lease.agentId && ag !== lease.agentId) return false
    const bindRev = typeof snap.binding_revision === 'number' && Number.isFinite(snap.binding_revision)
      ? Math.trunc(snap.binding_revision)
      : undefined
    if (bindRev !== undefined && lease.bindingRevision !== undefined && bindRev !== lease.bindingRevision) return false
    const run = String(snap.run_id ?? '').trim()
    if (run && lease.runId && run !== lease.runId) return false
    const inst = String(snap.instance_id ?? '').trim()
    if (inst && lease.instanceId && inst !== lease.instanceId) return false
    const lid = String(snap.lease_id ?? '').trim()
    if (lid && lease.leaseId && lid !== lease.leaseId) return false
    return true
  }

  /** Serializes concurrent control/hold/archive transitions for ONE exact Worker instance (never blocks sibling W1/W2). */
  private async withInstanceLock<T>(lockKey: string, fn: () => Promise<T>): Promise<T> {
    const prev = this.instanceLocks.get(lockKey) ?? Promise.resolve()
    let release!: () => void
    const gate = new Promise<void>(resolve => { release = resolve })
    const chain = prev.then(() => gate, () => gate)
    this.instanceLocks.set(lockKey, chain)
    await prev.catch(() => {})
    try {
      return await fn()
    } finally {
      release()
      if (this.instanceLocks.get(lockKey) === chain) this.instanceLocks.delete(lockKey)
    }
  }

  private envScope(): EnvScope {
    return this.host.config()?.envScope ?? 'prod'
  }

  private earlyWoKey(envScope: EnvScope, woId: string): string {
    return `${envScope}|${woId}`
  }

  /**
   * Durably buffers a structured Center task event arriving BEFORE local Ticket/workspace creation finishes
   * so channel cursors can advance safely and BOTH orderings (workspace-first vs SSE-first) recover 100%.
   */
  private bufferEarlyTaskEvent(ev: ControlEventEnvelope, envScope: EnvScope, woId: string): void {
    const taskRef = ev.taskRef || String(ev.data.task_ref ?? '').trim()
    if (!taskRef) return
    const taskRev = ev.taskRevision ?? (Number(ev.data.revision ?? ev.data.task_revision ?? 1) || 1)
    const eventId = ev.eventId || String(ev.data.event_id ?? (ev.seqId > 0 ? `sse:${ev.seqId}` : `early:${taskRef}:${taskRev}`))
    const k = this.earlyWoKey(envScope, woId)
    const existing = this.host.store.get(KV.ops.earlyTasksByWo(k)) ?? []
    const duplicate = existing.some(
      item => (eventId && item.eventId === eventId)
        || (item.taskRef === taskRef && item.taskRevision === taskRev && (!ev.instanceId || item.instanceId === ev.instanceId)),
    )
    if (duplicate) return
    const rawDecision = String(ev.machineAuth?.decision ?? '').trim().toLowerCase()
    const decision = rawDecision === 'approved' || rawDecision === 'rejected' ? rawDecision : undefined
    const triggerMessageId = String(ev.data.message_id ?? ev.data.trigger_message_id ?? ev.data.msg_id ?? '').trim() || undefined
    const senderId = String(ev.data.sender_id ?? ev.data.sender_actor_id ?? '').trim() || undefined
    const createdAt = String(ev.data.created_at ?? '').trim() || undefined
    const entry: PersistedEarlyTaskEvent = {
      eventId,
      ...(ev.deliveryId ? { deliveryId: ev.deliveryId } : {}),
      ...(ev.deliverySeq !== undefined ? { deliverySeq: ev.deliverySeq } : {}),
      envScope,
      workOrderId: woId,
      ...(ev.controllerId ? { controllerId: ev.controllerId } : {}),
      ...(ev.actorId ? { actorId: ev.actorId } : {}),
      ...(ev.targetWorkerId ? { targetWorkerId: ev.targetWorkerId } : {}),
      ...(ev.instanceId ? { instanceId: ev.instanceId } : {}),
      ...(ev.runId ? { runId: ev.runId } : {}),
      ...(ev.leaseId ? { leaseId: ev.leaseId } : {}),
      ...(ev.bindingRevision !== undefined ? { bindingRevision: ev.bindingRevision } : {}),
      ...(ev.runRevision !== undefined ? { runRevision: ev.runRevision } : {}),
      ...(ev.leaseRevision !== undefined ? { leaseRevision: ev.leaseRevision } : {}),
      taskRef,
      taskRevision: taskRev,
      triggerReason: (ev.triggerReason || String(ev.data.trigger_reason ?? 'worker_dispatch')).trim(),
      ...(ev.parentTaskRef ? { parentTaskRef: ev.parentTaskRef } : {}),
      ...(ev.data.source_request_id ? { sourceRequestId: String(ev.data.source_request_id).trim() } : {}),
      ...(ev.machineAuth?.request_id ? { requestId: ev.machineAuth.request_id } : {}),
      ...(decision ? { decision } : {}),
      ...(ev.holdId !== undefined ? { holdId: ev.holdId } : {}),
      ...(ev.holdRevision !== undefined ? { holdRevision: ev.holdRevision } : {}),
      ...(ev.machineAuth?.note ? { decisionNote: ev.machineAuth.note } : {}),
      ...(ev.machineAuth ? { machineAuth: ev.machineAuth as unknown as Record<string, unknown> } : {}),
      ...(sanitizeWakeupGuidance(ev.wakeupGuidance ?? ev.data.wakeup_guidance)
        ? { wakeupGuidance: sanitizeWakeupGuidance(ev.wakeupGuidance ?? ev.data.wakeup_guidance) }
        : {}),
      ...(extractSoftwareJobMeta(ev.softwareJob ?? ev.data.software_job)
        ? { softwareJob: extractSoftwareJobMeta(ev.softwareJob ?? ev.data.software_job) }
        : {}),
      ...(senderId ? { senderId } : {}),
      ...(ev.data.sender_name ? { senderName: String(ev.data.sender_name) } : {}),
      ...(ev.data.sender_type ? { senderType: String(ev.data.sender_type) } : {}),
      ...(ev.data.text || ev.data.content ? { text: String(ev.data.text ?? ev.data.content) } : {}),
      ...(Number.isFinite(Number(ev.data.seq)) && Number(ev.data.seq) > 0 ? { seq: Number(ev.data.seq) } : {}),
      ...(triggerMessageId ? { triggerMessageId } : {}),
      ...(createdAt ? { createdAt } : {}),
      receivedAt: new Date().toISOString(),
    }
    this.host.store.set(KV.ops.earlyTasksByWo(k), [...existing, entry].slice(-2000))
  }

  private earlyMatchesLease(item: PersistedEarlyTaskEvent, lease: PersistedWorkerLease): boolean {
    if (item.workOrderId !== lease.woId) return false
    if (lease.envScope && item.envScope !== lease.envScope) return false
    if (item.instanceId && lease.instanceId && item.instanceId !== lease.instanceId) return false
    if (item.runId && lease.runId && item.runId !== lease.runId) return false
    const wantActor = (item.actorId || item.targetWorkerId || '').trim().toLowerCase()
    if (wantActor && wantActor !== 'bot:resolver') {
      const canonical = `worker:${lease.woId}:${lease.workerSuffix || 'W1'}`.toLowerCase()
      const leaseActor = (lease.workerActorId || canonical).toLowerCase()
      if (wantActor !== leaseActor && wantActor !== canonical && wantActor !== `sim:${canonical}`) return false
    }
    return true
  }

  private purgeEarlyTasksForLease(lease: PersistedWorkerLease): void {
    const k = this.earlyWoKey(lease.envScope ?? this.envScope(), lease.woId)
    const existing = this.host.store.get(KV.ops.earlyTasksByWo(k))
    if (!existing?.length) return
    const kept = existing.filter(item => !this.earlyMatchesLease(item, lease))
    if (kept.length === 0) this.host.store.delete(KV.ops.earlyTasksByWo(k))
    else if (kept.length !== existing.length) this.host.store.set(KV.ops.earlyTasksByWo(k), kept)
  }

  /**
   * Verifies that BOTH the persisted Ticket AND its actual workspace directory on disk are ready
   * before claiming or handing off any v1.1/v1.2 Center task (21-01 Step 2).
   * Strictly NEVER treats having only `ticketId` (without an existing workspace directory) as a ready workspace!
   */
  private async isWorkspaceReadyForLease(
    lease: PersistedWorkerLease,
  ): Promise<{ ready: boolean; ticket?: Ticket; reason?: string }> {
    if (!lease.ticketId) return { ready: false, reason: 'missing_ticket_id' }
    const ticket = this.host.store.tickets.get(lease.ticketId)
    if (!ticket) return { ready: false, reason: 'ticket_not_created' }
    if (!liveTicket(ticket) && ticket.ended?.by === 'human') return { ready: false, ticket, reason: 'ticket_human_stopped' }
    const dir = String(ticket.execution?.directory ?? '').trim()
    if (!dir) return { ready: false, ticket, reason: 'missing_workspace_directory' }
    try {
      const info = await stat(dir)
      if (!info.isDirectory()) return { ready: false, ticket, reason: 'workspace_not_directory' }
    } catch {
      return { ready: false, ticket, reason: 'workspace_dir_not_ready' }
    }
    return { ready: true, ticket }
  }

  /** Drains buffered early Center tasks for `instanceKey` into its durable inbox and processes them if workspace & eligibility are ready. */
  async drainEarlyTasksForInstance(instanceKey: string, signal?: AbortSignal): Promise<number> {
    const lease = this.host.leases.getByInstanceKey(instanceKey)
    if (!lease || !isLeaseBindingReady(lease)) return 0
    if (lease.status === 'stopped' || lease.status === 'revoked' || lease.status === 'completed' || lease.adminOverrideStopped || lease.removedFromOrder) {
      this.purgeEarlyTasksForLease(lease)
      return 0
    }
    const k = this.earlyWoKey(lease.envScope ?? this.envScope(), lease.woId)
    const buffered = this.host.store.get(KV.ops.earlyTasksByWo(k))
    if (buffered?.length) {
      const matched: PersistedEarlyTaskEvent[] = []
      const remaining: PersistedEarlyTaskEvent[] = []
      for (const item of buffered) {
        if (this.earlyMatchesLease(item, lease)) matched.push(item)
        else remaining.push(item)
      }
      if (matched.length > 0) {
        // Persist matched early tasks into durable per-instance inbox FIRST, then remove from early buffer
        for (const item of matched) {
          await this.withInstanceLock(instanceKey, async () => {
            const fresh = this.host.leases.getByInstanceKey(instanceKey)
            if (!fresh || fresh.status === 'stopped' || fresh.status === 'revoked' || fresh.status === 'completed' || fresh.adminOverrideStopped || fresh.removedFromOrder) return
            await this.receiveStructuredTaskEvent(fresh, {
              seqId: 0,
              event: 'agent.mentioned',
              eventId: item.eventId,
              hubInstanceId: '',
              envScope: item.envScope,
              runId: item.runId || fresh.runId,
              workOrderId: item.workOrderId,
              commandId: '',
              action: 'mentioned',
              actorId: item.actorId || fresh.workerActorId,
              targetWorkerId: item.targetWorkerId,
              instanceId: item.instanceId || fresh.instanceId,
              bindingRevision: item.bindingRevision,
              runRevision: item.runRevision,
              leaseRevision: item.leaseRevision,
              taskRef: item.taskRef,
              taskRevision: item.taskRevision,
              triggerReason: item.triggerReason,
              parentTaskRef: item.parentTaskRef,
              ...(item.requestId || item.decision
                ? {
                  machineAuth: {
                    request_id: item.requestId,
                    decision: item.decision,
                    hold_id: item.holdId,
                    hold_revision: item.holdRevision,
                    note: item.decisionNote,
                  },
                }
                : {}),
              holdId: item.holdId,
              holdRevision: item.holdRevision,
              ...(item.wakeupGuidance ? { wakeupGuidance: item.wakeupGuidance } : {}),
              ...(item.softwareJob ? { softwareJob: item.softwareJob } : {}),
              data: {
                work_order_id: item.workOrderId,
                ...(item.senderId ? { sender_id: item.senderId } : {}),
                ...(item.senderName ? { sender_name: item.senderName } : {}),
                ...(item.senderType ? { sender_type: item.senderType } : {}),
                ...(item.text ? { text: item.text } : {}),
                ...(item.seq ? { seq: item.seq } : {}),
                ...(item.triggerMessageId ? { message_id: item.triggerMessageId } : {}),
                ...(item.createdAt ? { created_at: item.createdAt } : {}),
                ...(item.wakeupGuidance ? { wakeup_guidance: item.wakeupGuidance } : {}),
                ...(item.softwareJob ? { software_job: item.softwareJob } : {}),
              },
            }, { deferProcess: true, signal })
          })
        }
        if (remaining.length === 0) this.host.store.delete(KV.ops.earlyTasksByWo(k))
        else this.host.store.set(KV.ops.earlyTasksByWo(k), remaining)
      }
    }

    return this.processPendingInboxTasks(instanceKey, signal)
  }

  private lastSeqOf(instanceKey: string, woId: string): number {
    const perInst = this.host.store.get(KV.ops.lastSeqByInstance(instanceKey))
    if (perInst !== undefined) return perInst
    // Fall back to legacy woId cursor ONLY if there is a single instance on this work order
    if (this.host.leases.listByWo(woId, this.envScope()).length <= 1) {
      return this.host.store.get(KV.ops.lastSeqByWo(woId)) ?? 0
    }
    return 0
  }

  private setLastSeq(instanceKey: string, woId: string, seq: number): void {
    this.host.store.set(KV.ops.lastSeqByInstance(instanceKey), seq)
    if (this.host.leases.listByWo(woId, this.envScope()).length <= 1) {
      this.host.store.set(KV.ops.lastSeqByWo(woId), seq)
    }
  }

  /**
   * Resolves the EXACT target Worker instance for an incoming control/task event using composite identity
   * `(envScope, woId, instanceId, actorId/targetWorkerId, runId, workerSuffix)`.
   * Rejects stale revision events automatically.
   */
  private resolveTargetLease(ev: ControlEventEnvelope): PersistedWorkerLease | undefined {
    const woId = ev.workOrderId || String(ev.data.work_order_id ?? '').trim()
    if (!woId) return undefined
    const cfgEnv = this.envScope()
    const evEnv = ev.envScope ? (ev.envScope === 'demo' ? 'demo' : 'prod') : cfgEnv
    if (ev.envScope && evEnv !== cfgEnv) return undefined

    const actorCandidate = (
      ev.actorId
      || ev.targetWorkerId
      || String(ev.data.target_worker_id ?? ev.data.actor_id ?? ev.data.agent_actor_id ?? ev.data.mentioned_id ?? '').trim()
    ) || undefined
    const explicitActor = actorCandidate && actorCandidate !== 'bot:resolver' ? actorCandidate : undefined
    const workerSuffix = String(ev.data.worker_suffix ?? '').trim() || undefined

    const matched = this.host.leases.findInstance({
      envScope: evEnv,
      woId,
      instanceId: ev.instanceId || undefined,
      actorId: explicitActor,
      runId: ev.runId || undefined,
      workerSuffix,
    })

    if (!matched) {
      // Only fall back to `leases.get(woId)` when the event gave NO disambiguating instance/actor/run AND order has 1 instance
      if (!ev.instanceId && !explicitActor && !ev.runId && !workerSuffix) {
        const allOnWo = this.host.leases.listByWo(woId, evEnv)
        if (allOnWo.length === 1) return allOnWo[0]
      }
      return undefined
    }

    const revCheck = this.host.leases.verifyRevisions(matched, {
      bindingRevision: ev.bindingRevision,
      runRevision: ev.runRevision,
      leaseRevision: ev.leaseRevision,
    })
    if (!revCheck.ok) {
      this.host.logger?.warn(
        '[ops] Ignored stale event %s for %s (%s): %s older than persisted state',
        ev.event,
        woId,
        leaseKeyOf(matched),
        revCheck.staleField,
      )
      return undefined
    }
    return matched
  }

  private buildTrigger(
    id: string,
    woId: string,
    actorId: string,
    human: boolean,
    text: string,
    at: string,
    extraMeta: Record<string, unknown> = {},
  ): Trigger {
    const baseUrl = this.host.config()?.baseUrl ?? ''
    return {
      id,
      source: 'ops',
      threads: [{ source: 'ops', id: woId }],
      actor: { source: 'ops', id: actorId || 'ops-platform' },
      human,
      addressed: 'direct',
      at: at || new Date().toISOString(),
      text,
      channel: {
        source: 'ops',
        thread: `ops:${woId}`,
        address: { workOrderId: woId, ...(baseUrl ? { url: `${baseUrl}/workbench?wo=${encodeURIComponent(woId)}` } : {}) },
      },
      ...(baseUrl ? { url: `${baseUrl}/workbench?wo=${encodeURIComponent(woId)}` } : {}),
      meta: { workOrderId: woId, ...extraMeta },
    }
  }

  /**
   * Deterministically ensures a Worker instance has both a dedicated Ticket (`worker-<ticketId>`)
   * and an active scoped `opsworker_...` lease.
   * Supports multiple concurrent Workers (`W1`, `W2`) on the same work order with isolated Tickets,
   * directories, leases, holds, catalogs, and tokens.
   */
  async ensureDispatchedWorkOrder(
    woId: string,
    title: string,
    initialText: string,
    opts: {
      actorId?: string
      workerActorId?: string
      instanceId?: string
      human?: boolean
      note?: string
      triggerKey?: string
      folderKey?: string
      reinvite?: boolean
      workerSuffix?: string
      templateId?: string
      templateRevision?: number
      targetRunId?: string
      reuseExisting?: boolean
      allowMultipleInstances?: boolean
      roundNo?: number
      taskScope?: string
      /** Explicit initial-task intent sent to M `dispatch-worker` (R2-12: never infer from work-order title!). */
      initialTask?: boolean
      /** Optional persistent reusable Worker pool identity (`wpool_01`, ...) assigned by T/M or caller (CM-016). */
      poolWorkerId?: string
      /** Optional pre-dispatched M metadata payload (e.g. when M already minted lease + instance_id). */
      preDispatchedLease?: Record<string, unknown>
      signal?: AbortSignal
    } = {},
  ): Promise<{
    woId: string
    ticketId: string
    leaseId: string
    workerSuffix: string
    instanceKey: string
    instanceId: string
    actorId: string
    bindingStatus: InternalBindingStatus
    poolWorkerId?: string
    workerCustomName?: string
    created: boolean
  }> {
    const envScope = this.envScope()
    const explicitTarget = Boolean(opts.allowMultipleInstances || opts.instanceId || opts.workerActorId || opts.workerSuffix)
    const existingLease = explicitTarget
      ? this.host.leases.findInstance({
        envScope,
        woId,
        instanceId: opts.instanceId,
        actorId: opts.workerActorId,
        workerSuffix: opts.workerSuffix,
        workerRole: 'worker',
      })
      : this.host.leases.get(woId)

    const existingTicketId = existingLease?.ticketId || (!explicitTarget ? this.host.leases.ticketIdFor(woId) : undefined)
    if (existingTicketId && !opts.preDispatchedLease) {
      this.host.store.delete(KV.ops.pendingSessionArchiveByTicket(existingTicketId))
      const priorLease = existingLease ?? this.host.leases.getByTicket(existingTicketId)
      if (
        priorLease
        && (priorLease.status === 'stopped' || priorLease.status === 'completed' || priorLease.status === 'revoked')
        && (opts.reinvite || !priorLease.removedFromOrder)
      ) {
        const priorKey = leaseKeyOf(priorLease)
        if (opts.reinvite && priorLease.removedFromOrder) {
          this.host.leases.updateControlStateByKey(priorKey, { removedFromOrder: false })
        }
        const renewed = await this.host.leases.renewForRestart(
          woId,
          existingTicketId,
          priorLease.workerSuffix || opts.workerSuffix || 'W1',
          '',
          {
            taskScope: (opts.taskScope ?? '').trim(),
            instanceKey: priorKey,
            templateId: opts.templateId,
            templateRevision: opts.templateRevision,
            signal: opts.signal,
          },
        )
        const renewedKey = leaseKeyOf(renewed)
        if (renewed.protocolMode === 'v1.1') {
          // Ensure a fresh LIVE standby Ticket if the previous Ticket was already stopped/ended
          await this.ensureStandbyWorkspaceForBoundLease(renewedKey, opts.signal)
          await this.sendHeartbeatByKey(renewedKey, 'DSH Worker 受邀重新就绪，等待中心任务派发', 'DSH-Worker', woId, opts.signal, {
            activityState: 'standby',
            waitingFor: '',
          })
          await this.drainEarlyTasksForInstance(renewedKey, opts.signal)
        } else {
          await this.sendHeartbeatByKey(renewedKey, 'DSH Worker 受邀重新上线', 'DSH-Worker', woId, opts.signal)
          const wakeTrig = this.buildTrigger(
            opts.triggerKey || key('ops', 'reinvite', woId, renewed.runId || String(Date.now())),
            woId,
            opts.actorId || 'ops-platform',
            opts.human ?? true,
            initialText || `工单 ${woId}（${title}）已重新受邀拉起，请调用 ops_get_work_order 查看最新上下文继续处理。`,
            new Date().toISOString(),
            { reinvited: true, runId: renewed.runId, instanceKey: renewedKey, instanceId: renewed.instanceId ?? '' },
          )
          this.host.engine.wakeForSummary(existingTicketId, wakeTrig, 'engineer_reinvite')
        }
        return {
          woId,
          ticketId: existingTicketId,
          leaseId: renewed.leaseId,
          workerSuffix: renewed.workerSuffix,
          instanceKey: renewedKey,
          instanceId: renewed.instanceId ?? '',
          actorId: renewed.workerActorId,
          bindingStatus: renewed.bindingStatus ?? 'legacy',
          created: false,
        }
      }
      const existingEnsured = await this.host.leases.ensureWorkLease(
        woId,
        existingTicketId,
        {
          taskScope: (opts.taskScope ?? '').trim(),
          initialTask: opts.initialTask ?? false,
          workerSuffix: opts.workerSuffix,
          actorId: opts.workerActorId,
          instanceId: opts.instanceId,
          templateId: opts.templateId,
          templateRevision: opts.templateRevision,
          allowMultipleInstances: opts.allowMultipleInstances,
        },
        opts.signal,
      )
      return {
        woId,
        ticketId: existingTicketId,
        leaseId: existingEnsured.leaseId,
        workerSuffix: existingEnsured.workerSuffix,
        instanceKey: leaseKeyOf(existingEnsured),
        instanceId: existingEnsured.instanceId ?? '',
        actorId: existingEnsured.workerActorId,
        bindingStatus: existingEnsured.bindingStatus ?? 'legacy',
        created: false,
      }
    }

    const inflightKey = explicitTarget
      ? `${envScope}|${woId}|${opts.instanceId || opts.workerActorId || opts.workerSuffix || 'multi'}`
      : `${envScope}|${woId}`
    if (this.inflightDispatches.has(inflightKey)) {
      const fallback = existingLease ?? this.host.leases.get(woId)
      return {
        woId,
        ticketId: fallback?.ticketId ?? '',
        leaseId: fallback?.leaseId ?? '',
        workerSuffix: fallback?.workerSuffix ?? 'W1',
        instanceKey: fallback ? leaseKeyOf(fallback) : '',
        instanceId: fallback?.instanceId ?? '',
        actorId: fallback?.workerActorId ?? '',
        bindingStatus: fallback?.bindingStatus ?? 'legacy',
        created: false,
      }
    }

    this.inflightDispatches.add(inflightKey)
    try {
      const existingCountOnWo = this.host.leases.listByWo(woId, envScope).length
      const uniqueTriggerId = opts.triggerKey
        || (explicitTarget || existingCountOnWo > 0
          ? key('ops', 'dispatch', woId, opts.instanceId || opts.workerActorId || opts.workerSuffix || String(Date.now()))
          : key('ops', 'dispatch', woId))
      const trigger = this.buildTrigger(
        uniqueTriggerId,
        woId,
        opts.actorId || 'ops-platform',
        opts.human ?? true,
        initialText || buildInitialIntakePrompt(woId, title),
        new Date().toISOString(),
        {
          dispatch: true,
          ...(opts.workerSuffix ? { workerSuffix: opts.workerSuffix } : {}),
          ...(opts.instanceId ? { instanceId: opts.instanceId } : {}),
        },
      )
      const tempTicketId = key('ticket', key('decision', 'direct', trigger.id))
      // R2-12: Send explicit `initial_task` matching real dispatch intent (never fall back to `title`!)
      const explicitTaskScope = (opts.taskScope ?? '').trim()
      const explicitInitialTask = opts.initialTask !== undefined
        ? opts.initialTask
        : (!opts.reinvite && explicitTaskScope.length > 0)
      const prePoolId = String(
        opts.poolWorkerId
        ?? (opts.preDispatchedLease?.pool_worker_id ?? ''),
      ).trim() || undefined
      let acquiredPoolWorkerId = prePoolId
      let acquiredPoolCustomName: string | undefined
      let locallyAcquiredPool = false
      if (this.host.workerPool) {
        if (acquiredPoolWorkerId) {
          const bound = this.host.workerPool.bindWorkOrder({
            poolWorkerId: acquiredPoolWorkerId,
            workOrderId: woId,
          })
          acquiredPoolCustomName = bound?.customName
        } else {
          const acq = await this.host.workerPool.acquireForWorkOrder({
            workOrderId: woId,
            runId: opts.targetRunId,
            allowSpawnNew: true,
            signal: opts.signal,
          })
          acquiredPoolWorkerId = acq.profile.poolWorkerId
          acquiredPoolCustomName = acq.profile.customName
          locallyAcquiredPool = true
          this.host.logger?.info(
            '[worker-pool] Acquired %s (%s, reused=%s, source=%s) for %s',
            acq.profile.poolWorkerId,
            acq.profile.displayName,
            String(acq.reused),
            acq.source,
            woId,
          )
        }
      }
      let lease: PersistedWorkerLease
      try {
        lease = opts.preDispatchedLease
          ? this.host.leases.registerDispatchedLease(woId, tempTicketId, 'worker', opts.preDispatchedLease, {
            fallbackRoundNo: opts.roundNo,
            envScope,
          })
          : await this.host.leases.ensureWorkLease(
            woId,
            tempTicketId,
            {
              taskScope: explicitTaskScope,
              initialTask: explicitInitialTask,
              ...(opts.workerSuffix ? { workerSuffix: opts.workerSuffix } : {}),
              ...(opts.workerActorId ? { actorId: opts.workerActorId } : {}),
              ...(opts.instanceId ? { instanceId: opts.instanceId } : {}),
              ...(opts.templateId ? { templateId: opts.templateId } : {}),
              ...(opts.templateRevision !== undefined ? { templateRevision: opts.templateRevision } : {}),
              ...(opts.targetRunId ? { targetRunId: opts.targetRunId } : {}),
              ...(opts.reuseExisting !== undefined ? { reuseExisting: opts.reuseExisting } : {}),
              ...(opts.allowMultipleInstances ? { allowMultipleInstances: true } : {}),
              ...(opts.roundNo !== undefined ? { roundNo: opts.roundNo } : {}),
              ...(acquiredPoolWorkerId ? { poolWorkerId: acquiredPoolWorkerId } : {}),
              ...(acquiredPoolCustomName ? { workerCustomName: acquiredPoolCustomName } : {}),
            },
            opts.signal,
          )
      } catch (dispatchErr) {
        if (locallyAcquiredPool && acquiredPoolWorkerId && this.host.workerPool) {
          await this.host.workerPool.releaseFromWorkOrder({
            poolWorkerId: acquiredPoolWorkerId,
            workOrderId: woId,
            releaseReason: 'idle',
          }).catch(() => {})
          await this.host.workerPool.syncWithServer().catch(() => {})
        }
        throw dispatchErr
      }

      const instKey = leaseKeyOf(lease)
      const finalPoolWorkerId = lease.poolWorkerId || acquiredPoolWorkerId
      const finalCustomName = lease.workerCustomName || acquiredPoolCustomName
      if (finalPoolWorkerId && this.host.workerPool) {
        const boundProfile = this.host.workerPool.bindWorkOrder({
          poolWorkerId: finalPoolWorkerId,
          workOrderId: woId,
          instanceKey: instKey,
          customName: finalCustomName,
          displayName: lease.workerDisplayName || undefined,
        })
        const resolvedName = boundProfile?.customName || finalCustomName
        if (lease.poolWorkerId !== finalPoolWorkerId || (resolvedName && lease.workerCustomName !== resolvedName)) {
          lease = this.host.leases.save({
            ...lease,
            poolWorkerId: finalPoolWorkerId,
            ...(resolvedName ? { workerCustomName: resolvedName, workerDisplayName: resolvedName } : {}),
            updatedAt: new Date().toISOString(),
          })
        }
        void this.host.workerPool.syncWithServer(opts.signal).catch(() => {})
      }
      let resolvedFolderKey = String(opts.folderKey ?? '').trim()
      if (lease.workerToken) {
        try {
          const initDetail = await this.host.leases.clientForInstance(instKey).getWorkOrder(
            woId,
            {
              after_seq: 0,
              include_messages: true,
              include_files: false,
              include_events: false,
              include_checklist: false,
              include_plan: false,
              include_merged: false,
              include_runs: false,
              lite: true,
            },
            opts.signal,
          )
          const initWo = (initDetail.work_order && typeof initDetail.work_order === 'object' ? initDetail.work_order : initDetail) as Record<string, unknown>
          const serverFolderKey = String(initWo.folder_key ?? initDetail.folder_key ?? '').trim()
          if (serverFolderKey) resolvedFolderKey = serverFolderKey
          const initBizRev = Number(initWo.business_revision ?? initDetail.business_revision)
          if (Number.isFinite(initBizRev) && initBizRev >= 0) {
            this.host.leases.updateControlStateByKey(instKey, { lastBusinessRevision: Math.trunc(initBizRev) })
          }
          const initLatestSeq = Number(initWo.latest_message_seq ?? initWo.latest_seq ?? initDetail.latest_message_seq ?? initDetail.latest_seq ?? 0)
          const initMsgs = Array.isArray(initWo.messages)
            ? (initWo.messages as Array<Record<string, unknown>>)
            : Array.isArray(initDetail.messages)
              ? (initDetail.messages as Array<Record<string, unknown>>)
              : []
          const initMaxSeq = Number.isFinite(initLatestSeq) && initLatestSeq > 0
            ? Math.trunc(initLatestSeq)
            : initMsgs.reduce((acc, m) => Math.max(acc, Number(m.seq ?? 0) || 0), 0)
          if (initMaxSeq > 0) this.setLastSeq(instKey, woId, initMaxSeq)
          this.initialWorkerSynced.add(instKey)
          this.lastWorkerFallbackSyncMs.set(instKey, this.nowTimestampMs())
        } catch { /* Initial cursor defaults to 0 and folder falls back to opts.folderKey / woId. */ }
      }

      const baseFolder = resolveWorkOrderFolderName(resolvedFolderKey, woId)
      // Single/first Worker uses exact vault `<folder_key>`; additional concurrent Workers (W2+) use isolated sibling subdir
      const folderName = existingCountOnWo > 0
        ? `${baseFolder}__${lease.workerSuffix || lease.instanceId || 'W2'}`
        : baseFolder

      // Missing or non-ready Center binding (`pending_bind` / `bind_failed` / `unbound`): NEVER synthesize instance_id or execute!
      if (lease.protocolMode === 'v1.1' && !isLeaseBindingReady(lease)) {
        this.host.logger?.warn(
          '[ops] Work order %s (%s) binding is not ready (%s); holding execution until bound.',
          woId,
          lease.workerActorId,
          lease.centerBindStatus ?? lease.bindingStatus ?? 'pending_bind',
        )
        return {
          woId,
          ticketId: '',
          leaseId: lease.leaseId,
          workerSuffix: lease.workerSuffix,
          instanceKey: instKey,
          instanceId: lease.instanceId ?? '',
          actorId: lease.workerActorId,
          bindingStatus: lease.bindingStatus ?? 'pending_binding',
          created: false,
        }
      }

      // P0-02: For v1.1 instances, create Ticket + workspace directory in `standby` mode WITHOUT starting the model!
      // The model starts ONLY when a verified Center task (`task_ref` + `revision`) passes `claim_task`.
      // CRITICAL: Never reuse an already-ended/human-stopped historic Ticket or another instance's Ticket (e.g. old W1 -> new W2)!
      const isV11Standby = lease.protocolMode === 'v1.1'
      let dispatchTrigger = trigger
      const existingByTrigger = this.host.store.tickets.get(tempTicketId)
      const ownedByOtherInstance = Boolean(
        existingByTrigger
        && lease.instanceId
        && (
          (existingByTrigger.mandate.basis.meta?.instanceId && existingByTrigger.mandate.basis.meta.instanceId !== lease.instanceId)
          || this.host.leases.listByWo(woId, envScope).some(r => leaseKeyOf(r) !== instKey && r.ticketId === existingByTrigger.id)
        ),
      )
      const deadHistoricTicket = Boolean(existingByTrigger && !liveTicket(existingByTrigger))
      if (deadHistoricTicket || ownedByOtherInstance) {
        let freshTriggerId = key('ops', 'dispatch', woId, lease.instanceId || lease.runId || lease.workerActorId || lease.workerSuffix || String(Date.now()))
        const checkFreshTicket = this.host.store.tickets.get(key('ticket', key('decision', 'direct', freshTriggerId)))
        if (checkFreshTicket && !liveTicket(checkFreshTicket)) {
          freshTriggerId = key('ops', 'dispatch', woId, lease.instanceId || lease.runId || lease.workerSuffix || 'W', String(Date.now()))
        }
        dispatchTrigger = this.buildTrigger(
          freshTriggerId,
          woId,
          opts.actorId || 'ops-platform',
          opts.human ?? true,
          initialText || buildInitialIntakePrompt(woId, title),
          new Date().toISOString(),
          {
            dispatch: true,
            ...(isV11Standby ? { standby: true } : {}),
            ...(lease.workerSuffix ? { workerSuffix: lease.workerSuffix } : {}),
            ...(lease.instanceId ? { instanceId: lease.instanceId } : {}),
            ...(lease.runId ? { runId: lease.runId } : {}),
            ...(lease.workerActorId ? { workerActorId: lease.workerActorId } : {}),
          },
        )
      } else {
        if (isV11Standby) dispatchTrigger.meta.standby = true
        if (lease.instanceId) dispatchTrigger.meta.instanceId = lease.instanceId
        if (lease.runId) dispatchTrigger.meta.runId = lease.runId
        if (lease.workerSuffix) dispatchTrigger.meta.workerSuffix = lease.workerSuffix
        if (lease.workerActorId) dispatchTrigger.meta.workerActorId = lease.workerActorId
      }
      const suffixTag = lease.workerSuffix || lease.instanceId || 'W1'
      const useScopedFolder = existingCountOnWo > 0 || deadHistoricTicket || ownedByOtherInstance || suffixTag.toUpperCase() !== 'W1'
      const effectiveFolderName = useScopedFolder ? `${baseFolder}__${suffixTag}` : folderName
      const namePrefix = lease.workerCustomName ? `[${lease.workerCustomName}] ` : ''
      const ticket = this.host.engine.dispatchDirect(dispatchTrigger, {
        title: `${namePrefix}${useScopedFolder ? `${woId} #${suffixTag} ${title}` : `${woId} ${title}`}`.trim().slice(0, 200),
        scope: useScopedFolder ? `${woId}:${suffixTag}` : woId,
        worktreeName: effectiveFolderName,
        exactDirectory: true,
        ...(isV11Standby ? { standby: true } : {}),
        ...(opts.note ? { note: opts.note } : {}),
      })
      if (isV11Standby && ticket.execution?.directory) {
        await mkdir(ticket.execution.directory, { recursive: true }).catch(() => {})
      }
      if (ticket.id !== tempTicketId) {
        this.host.leases.save({ ...lease, ticketId: ticket.id, updatedAt: new Date().toISOString() })
        this.host.leases.bindTicket(woId, ticket.id, 'work', instKey)
      } else {
        this.host.leases.bindTicket(woId, ticket.id, 'work', instKey)
      }

      if (isV11Standby) {
        await this.sendHeartbeatByKey(instKey, 'DSH Worker 已派驻就绪，等待中心任务派发', 'DSH-Worker', woId, opts.signal, {
          activityState: 'standby',
          waitingFor: '',
        })
        // Recover any structured Center task that arrived BEFORE Ticket/workspace creation completed (order-independent!)
        await this.drainEarlyTasksForInstance(instKey, opts.signal)
      } else {
        await this.sendHeartbeatByKey(instKey, 'DSH Worker 已接入工单，正在轻量读取上下文', 'DSH-Worker', woId, opts.signal, {
          activityState: 'working',
          waitingFor: '',
        })
      }
      return {
        woId,
        ticketId: ticket.id,
        leaseId: lease.leaseId,
        workerSuffix: lease.workerSuffix,
        instanceKey: instKey,
        instanceId: lease.instanceId ?? '',
        actorId: lease.workerActorId,
        bindingStatus: lease.bindingStatus ?? 'legacy',
        ...(lease.poolWorkerId ? { poolWorkerId: lease.poolWorkerId } : {}),
        ...(lease.workerCustomName ? { workerCustomName: lease.workerCustomName } : {}),
        created: true,
      }
    } finally {
      this.inflightDispatches.delete(inflightKey)
    }
  }

  /**
   * Master-level catch-up of control state, `worker_holds[]`, and `pending_worker_tasks[]` from
   * `GET /v3/agent/control-state?env_scope=...&tasks_after_id=...&tasks_limit=...` (21-01 Step 2).
   * Guarantees:
   * - Coalesces overlapping triggers (reconnect / explicit resume / binding-ready) into one merged scan from `tasksAfterId=0`.
   * - Strict per-page order: (1) apply `pending_commands[]` & invariant-verified `worker_holds[]`,
   *   (2) durably persist ENTIRE page of `pending_worker_tasks[]` using shared SSE/pagination dedup key,
   *   (3) persist page cursor ONLY AFTER persisting the page.
   * - Continues ONLY when `pending_worker_tasks_has_more === true` (stops when false even if `next_cursor` is non-zero!).
   * - Detects non-advancing / empty pages with `has_more === true` -> reports `pagination_stalled`, preserves prior reliable cursor, backs off.
   * - Propagates HTTP / read errors cleanly without swallowing exceptions into empty success.
   */
  async reconcileMasterPendingTasks(
    signal?: AbortSignal,
    opts: { fromZero?: boolean; tasksLimit?: number } = {},
  ): Promise<MasterCatchupResult> {
    if (this.masterCatchupInFlight) {
      this.masterCatchupNeedsRescan = true
      return this.masterCatchupInFlight
    }
    const run = (async (): Promise<MasterCatchupResult> => {
      let result = await this.executeMasterCatchupPass(signal, opts)
      while (this.masterCatchupNeedsRescan && !signal?.aborted) {
        this.masterCatchupNeedsRescan = false
        // Coalesced rescan starts from 0 so low delivery_seq items filtered during pause are never skipped
        const again = await this.executeMasterCatchupPass(signal, { ...opts, fromZero: true })
        result = {
          pages: result.pages + again.pages,
          fetched: result.fetched + again.fetched,
          merged: result.merged + again.merged,
          dispatched: result.dispatched + again.dispatched,
          ...(again.stalled ? { stalled: true, error: again.error } : {}),
        }
      }
      return result
    })()
    this.masterCatchupInFlight = run
    try {
      return await run
    } finally {
      if (this.masterCatchupInFlight === run) this.masterCatchupInFlight = undefined
    }
  }

  private async applyWorkerHoldSnapshots(
    snapshots: ReadonlyArray<ControlStateWorkerHold>,
    envScope: EnvScope,
    signal?: AbortSignal,
  ): Promise<string[]> {
    const newlyBoundKeys: string[] = []
    for (const wh of snapshots) {
      if (!wh || typeof wh !== 'object') continue
      const snapEnv = String(wh.env_scope ?? envScope).trim().toLowerCase()
      if (snapEnv && snapEnv !== envScope) continue
      const woId = String(wh.work_order_id ?? '').trim()
      if (!woId) continue
      const snapInstId = String(wh.instance_id ?? '').trim()
      const snapActorId = String(wh.actor_id ?? '').trim()
      const snapRunId = String(wh.run_id ?? '').trim()
      const snapLeaseId = String(wh.lease_id ?? '').trim()
      const snapControllerId = String(wh.controller_id ?? '').trim()
      const snapBindRev = typeof wh.binding_revision === 'number' && Number.isFinite(wh.binding_revision)
        ? Math.trunc(wh.binding_revision)
        : undefined

      let matched = this.host.leases.findInstance({
        envScope,
        woId,
        instanceId: snapInstId || undefined,
        actorId: snapActorId || undefined,
        runId: snapRunId || undefined,
        leaseId: snapLeaseId || undefined,
      })
      if (!matched) {
        // Strictly ONLY for an existing unbound/legacy placeholder record (`!row.instanceId`) whose full
        // invariant identity `(envScope, woId, actorId, runId, leaseId[, controllerId][, bindingRevision])`
        // matches uniquely — NEVER guesses by suffix (`W1`) or alters an already-bound instance's ownership!
        matched = this.host.leases.findUniqueUnboundMatch({
          envScope,
          woId,
          actorId: snapActorId || undefined,
          controllerId: snapControllerId || undefined,
          runId: snapRunId || undefined,
          leaseId: snapLeaseId || undefined,
          bindingRevision: snapBindRev,
          strictBindingRevision: true,
        })
      }
      if (!matched) continue

      // Step 2 (v1.2 §2): Strictly verify full invariant identity BEFORE touching versions or holds!
      // NEVER write an older page's `lease_revision`, `run_revision`, or `hold` onto a newer instance!
      if (!this.matchesInvariantIdentity(matched, wh)) continue

      const oldInstKey = leaseKeyOf(matched)
      let activeInstKey = oldInstKey
      let becameBoundReady = false
      await this.withInstanceLock(oldInstKey, async () => {
        const current = this.host.leases.getByInstanceKey(oldInstKey)
        if (!current || !this.matchesInvariantIdentity(current, wh)) return

        const snapRunRev = typeof wh.run_revision === 'number' && Number.isFinite(wh.run_revision) ? Math.trunc(wh.run_revision) : undefined
        const snapLeaseRev = typeof wh.lease_revision === 'number' && Number.isFinite(wh.lease_revision) ? Math.trunc(wh.lease_revision) : undefined
        const snapHoldRev = typeof wh.hold_revision === 'number' && Number.isFinite(wh.hold_revision) ? Math.trunc(wh.hold_revision) : undefined
        const snapTemplateRev = typeof wh.template_revision === 'number' && Number.isFinite(wh.template_revision) ? Math.trunc(wh.template_revision) : undefined
        const snapPolicyRev = typeof wh.policy_revision === 'number' && Number.isFinite(wh.policy_revision) ? Math.trunc(wh.policy_revision) : undefined

        // Never downgrade versions from an older page
        if (snapRunRev !== undefined && current.runRevision !== undefined && snapRunRev < current.runRevision) return
        if (snapLeaseRev !== undefined && current.leaseRevision !== undefined && snapLeaseRev < current.leaseRevision) return

        let effective = current
        const hasBindingMeta = Boolean(
          wh.center_bind_status !== undefined
          || snapInstId
          || wh.agent_id
          || wh.controller_id
          || wh.protocol_version
          || wh.template_id
          || snapTemplateRev !== undefined
          || snapPolicyRev !== undefined
          || snapBindRev !== undefined
          || snapRunRev !== undefined
          || snapLeaseRev !== undefined,
        )
        if (hasBindingMeta) {
          let bindRes: ReturnType<WorkerLeaseManager['applyAuthoritativeBinding']>
          try {
            bindRes = this.host.leases.applyAuthoritativeBinding(oldInstKey, {
              envScope,
              woId,
              actorId: snapActorId || undefined,
              controllerId: snapControllerId || undefined,
              runId: snapRunId || undefined,
              leaseId: snapLeaseId || undefined,
              instanceId: snapInstId || undefined,
              agentId: String(wh.agent_id ?? '').trim() || undefined,
              templateId: String(wh.template_id ?? '').trim() || undefined,
              templateRevision: snapTemplateRev,
              bindingRevision: snapBindRev,
              policyRevision: snapPolicyRev,
              runRevision: snapRunRev,
              leaseRevision: snapLeaseRev,
              protocolVersion: String(wh.protocol_version ?? '').trim() || undefined,
              centerBindStatusRaw: wh.center_bind_status,
            }, { fromControlStateSnapshot: true })
          } catch (error) {
            if (error instanceof OpsApiError && error.code === 'stale_binding') return
            throw error
          }
          if (!bindRes) return
          effective = bindRes.lease
          activeInstKey = bindRes.newKey
          if (bindRes.rekeyed) {
            this.workerMcp.invalidateInstance(activeInstKey)
          }
          becameBoundReady = bindRes.becameBoundReady || (bindRes.rekeyed && isLeaseBindingReady(effective))
        }

        const runStatus = String(wh.run_status ?? '').trim().toLowerCase()
        if (runStatus === 'paused' && effective.status === 'active') {
          if (effective.ticketId) await this.host.haltWorkerTurn(effective.ticketId, 'control_state_paused').catch(() => {})
          this.workerMcp.invalidateInstance(activeInstKey)
          effective = this.host.leases.updateControlStateByKey(activeInstKey, { status: 'paused' }) ?? effective
        } else if ((runStatus === 'stopped' || runStatus === 'revoked') && effective.status !== 'stopped' && effective.status !== 'revoked') {
          if (effective.ticketId) await this.host.haltWorkerTurn(effective.ticketId, 'control_state_stopped').catch(() => {})
          this.workerMcp.terminateInstance(activeInstKey)
          effective = this.host.leases.updateControlStateByKey(activeInstKey, {
            status: runStatus === 'revoked' ? 'revoked' : 'stopped',
            workerToken: '',
          }) ?? effective
          becameBoundReady = false
        }

        // Apply hold snapshot monotonically
        if (wh.hold_id === null || wh.activation_state === 'none') {
          const canApplyRev = snapHoldRev === undefined || effective.holdRevision === undefined || snapHoldRev >= effective.holdRevision
          if (canApplyRev && (effective.activeHold !== null || (snapHoldRev !== undefined && snapHoldRev !== effective.holdRevision))) {
            this.workerMcp.invalidateInstance(activeInstKey)
            this.host.leases.updateMachineHoldByKey(activeInstKey, null, snapHoldRev)
          }
        } else if (typeof wh.hold_id === 'string' && wh.hold_id.trim()) {
          const whRec = wh as Record<string, unknown>
          const parsedHold = parseHoldObject({
            hold_id: wh.hold_id,
            ...(whRec.grant_revision !== undefined ? { grant_revision: whRec.grant_revision } : {}),
            hold_revision: snapHoldRev ?? 0,
            request_id: wh.request_id,
            machine_key: wh.machine_key,
            machine_label: whRec.machine_label,
            app_id: wh.app_id,
            permissions: wh.permissions,
            access_level: whRec.access_level,
            inherited_scope: whRec.inherited_scope,
            sync_state: whRec.sync_state,
            status: wh.status ?? whRec.state ?? 'active',
            activation_state: wh.activation_state,
          })
          if (parsedHold) {
            const canApplyRev = snapHoldRev === undefined || effective.holdRevision === undefined || snapHoldRev >= effective.holdRevision
            const changed = (effective.activeHold?.holdId ?? null) !== parsedHold.holdId
              || effective.activeHold?.activationState !== parsedHold.activationState
              || (snapHoldRev !== undefined && snapHoldRev !== effective.holdRevision)
            if (canApplyRev && changed) {
              this.workerMcp.invalidateInstance(activeInstKey)
              this.host.leases.updateMachineHoldByKey(activeInstKey, parsedHold, snapHoldRev)
            }
          }
        }
      })

      if (becameBoundReady) {
        await this.ensureStandbyWorkspaceForBoundLease(activeInstKey, signal).catch(() => {})
        newlyBoundKeys.push(activeInstKey)
      }
    }
    return newlyBoundKeys
  }

  private async executeMasterCatchupPass(
    signal?: AbortSignal,
    opts: { fromZero?: boolean; tasksLimit?: number } = {},
  ): Promise<MasterCatchupResult> {
    const master = this.host.masterClient()
    const cfg = this.host.config()
    if (!master || !cfg) return { pages: 0, fetched: 0, merged: 0, dispatched: 0 }

    if (this.masterCatchupStalledUntil > Date.now() && opts.fromZero === false) {
      return { pages: 0, fetched: 0, merged: 0, dispatched: 0, stalled: true, error: 'pagination_stalled' }
    }

    const MAX_CATCHUP_PAGES = 100
    const tasksLimit = Math.max(1, Math.min(200, Math.trunc(opts.tasksLimit ?? 50)))
    const defaultScopeKey = `${cfg.envScope}|master`
    let cursor = opts.fromZero === false
      ? (this.host.store.get(KV.ops.masterTasksCursorByEnv(defaultScopeKey)) ?? 0)
      : 0

    let pages = 0
    let fetched = 0
    let merged = 0
    const seenCandidates = new Set<string>()
    const touchedInstances = new Set<string>()

    while (pages < MAX_CATCHUP_PAGES) {
      // Step 1/2: Wire query ONLY `{ env_scope, tasks_after_id, tasks_limit }`; propagate HTTP/network read errors cleanly!
      const state = await master.getControlState({
        signal,
        tasksAfterId: cursor,
        tasksLimit,
      })
      const rawState = state as Record<string, unknown>
      if (rawState._empty_body === true || rawState._non_json === true || state.ok === false) {
        throw new OpsApiError(502, 'control_state_invalid_response', 'GET /org/control-state 返回空包、非 JSON 或 ok=false', state)
      }
      this.clearTOutage()
      pages++

      if (state.hub_instance_id) {
        this.host.store.set(KV.ops.lastHubInstanceId, String(state.hub_instance_id))
      }

      const controllerId = String(state.controller_id ?? state.agent_actor_id ?? 'master').trim() || 'master'
      const scopeKey = `${cfg.envScope}|${controllerId}`

      // Phase 1 (Step 2): Apply control commands & invariant-verified `worker_holds[]` BEFORE persisting tasks!
      if (Array.isArray(state.pending_commands)) {
        for (const cmd of state.pending_commands) {
          if (!cmd || typeof cmd !== 'object') continue
          const cmdId = String(cmd.command_id ?? '').trim()
          const cmdType = String(cmd.command ?? cmd.command_type ?? cmd.action ?? '').trim().toLowerCase()
          if (!cmdId || this.inFlightCommands.has(cmdId)) continue
          const evName = cmdType === 'stop' ? 'agent.stop' : cmdType === 'pause' ? 'agent.pause' : `agent.${cmdType}`
          await this.handleControlEvent({
            seqId: 0,
            event: evName,
            hubInstanceId: String(state.hub_instance_id ?? ''),
            envScope: String(state.env_scope ?? cfg.envScope),
            runId: String(cmd.run_id ?? '').trim(),
            workOrderId: String(cmd.work_order_id ?? '').trim(),
            commandId: cmdId,
            action: cmdType,
            controllerId: String(cmd.controller_id ?? controllerId).trim() || undefined,
            actorId: String(cmd.actor_id ?? '').trim() || undefined,
            agentId: String(cmd.agent_id ?? '').trim() || undefined,
            instanceId: String(cmd.instance_id ?? '').trim() || undefined,
            leaseId: String(cmd.lease_id ?? '').trim() || undefined,
            bindingRevision: typeof cmd.binding_revision === 'number' ? Math.trunc(cmd.binding_revision) : undefined,
            runRevision: typeof cmd.run_revision === 'number' ? Math.trunc(cmd.run_revision) : undefined,
            leaseRevision: typeof cmd.lease_revision === 'number' ? Math.trunc(cmd.lease_revision) : undefined,
            divisionVersion: typeof cmd.division_version === 'number' ? cmd.division_version : undefined,
            data: cmd,
          }, signal)
        }
      }

      if (Array.isArray(state.worker_holds) && state.worker_holds.length > 0) {
        const newlyBoundKeys = await this.applyWorkerHoldSnapshots(state.worker_holds, cfg.envScope, signal)
        for (const boundKey of newlyBoundKeys) {
          touchedInstances.add(boundKey)
          await this.drainEarlyTasksForInstance(boundKey, signal).catch(() => {})
          await this.workerMcp.reconcilePendingOperations(boundKey, signal).catch(() => {})
        }
        if (newlyBoundKeys.length > 0 && opts.fromZero === false) {
          // Ensure one coalesced catch-up pass from `tasks_after_id=0` picks up any lower-seq tasks queued before binding completed
          this.masterCatchupNeedsRescan = true
        }
      }

      // Phase 2 (Step 2): Durably persist the ENTIRE page of `pending_worker_tasks[]` BEFORE storing cursor!
      const rows = Array.isArray(state.pending_worker_tasks) ? state.pending_worker_tasks : []
      for (const raw of rows) {
        if (!raw || typeof raw !== 'object') continue
        const row = raw as Record<string, unknown>
        const rowEnv = String(row.env_scope ?? state.env_scope ?? cfg.envScope).trim().toLowerCase()
        if (rowEnv && rowEnv !== cfg.envScope) continue
        const woId = String(row.work_order_id ?? '').trim()
        const taskRef = String(row.task_ref ?? '').trim()
        if (!woId || !taskRef) continue
        const taskRev = Number(row.revision ?? row.task_revision ?? 1) || 1
        const instanceId = String(row.instance_id ?? '').trim()
        const runId = String(row.run_id ?? '').trim()
        const actorId = String(row.actor_id ?? row.target_worker_id ?? '').trim()
        const leaseId = String(row.lease_id ?? '').trim() || undefined
        const deliveryId = String(row.delivery_id ?? '').trim() || undefined
        const deliverySeq = typeof row.delivery_seq === 'number' && Number.isFinite(row.delivery_seq) ? Math.trunc(row.delivery_seq) : undefined
        const eventId = String(row.event_id ?? deliveryId ?? `catchup:${woId}:${instanceId}:${taskRef}:${taskRev}`).trim()
        // Canonical SSE + pagination shared dedup key (21-01 §4.2): env_scope + instance_id + task_ref + revision
        const sig = `${cfg.envScope}|${instanceId}|${taskRef}|${taskRev}`
        if (seenCandidates.has(sig)) continue
        seenCandidates.add(sig)
        fetched++

        const rawMa = row.machine_auth && typeof row.machine_auth === 'object' ? (row.machine_auth as Record<string, unknown>) : undefined
        const reqId = String(rawMa?.request_id ?? row.request_id ?? '').trim() || undefined
        const rawDec = String(rawMa?.decision ?? row.decision ?? '').trim().toLowerCase()
        const rawHoldId = row.hold_id !== undefined ? row.hold_id : rawMa?.hold_id
        const holdId = rawHoldId === null ? null : (String(rawHoldId ?? '').trim() || undefined)
        const holdRev = Number.isFinite(Number(row.hold_revision ?? rawMa?.hold_revision)) && (row.hold_revision !== undefined || rawMa?.hold_revision !== undefined)
          ? Math.trunc(Number(row.hold_revision ?? rawMa?.hold_revision))
          : undefined
        const bindingRev = Number.isFinite(Number(row.binding_revision)) && row.binding_revision !== undefined ? Math.trunc(Number(row.binding_revision)) : undefined
        const runRev = Number.isFinite(Number(row.run_revision)) && row.run_revision !== undefined ? Math.trunc(Number(row.run_revision)) : undefined
        const leaseRev = Number.isFinite(Number(row.lease_revision)) && row.lease_revision !== undefined ? Math.trunc(Number(row.lease_revision)) : undefined

        const env: ControlEventEnvelope = {
          seqId: 0,
          event: 'agent.mentioned',
          eventId,
          hubInstanceId: String(state.hub_instance_id ?? ''),
          envScope: cfg.envScope,
          runId,
          workOrderId: woId,
          commandId: '',
          action: 'mentioned',
          controllerId: String(row.controller_id ?? controllerId).trim() || undefined,
          ...(actorId ? { actorId, targetWorkerId: actorId } : {}),
          ...(row.agent_id ? { agentId: String(row.agent_id).trim() } : {}),
          ...(instanceId ? { instanceId } : {}),
          ...(leaseId ? { leaseId } : {}),
          ...(bindingRev !== undefined ? { bindingRevision: bindingRev } : {}),
          ...(runRev !== undefined ? { runRevision: runRev } : {}),
          ...(leaseRev !== undefined ? { leaseRevision: leaseRev } : {}),
          taskRef,
          taskRevision: taskRev,
          triggerReason: String(row.trigger_reason ?? 'worker_dispatch').trim(),
          ...(row.parent_task_ref ? { parentTaskRef: String(row.parent_task_ref).trim() } : {}),
          ...(deliveryId ? { deliveryId } : {}),
          ...(deliverySeq !== undefined ? { deliverySeq } : {}),
          ...(row.created_at ? { createdAt: String(row.created_at).trim() } : {}),
          ...(reqId || rawDec
            ? {
              machineAuth: {
                request_id: reqId,
                decision: rawDec || undefined,
                hold_id: holdId,
                hold_revision: holdRev,
                machine_key: typeof rawMa?.machine_key === 'string' ? rawMa.machine_key : undefined,
                app_id: typeof rawMa?.app_id === 'string' ? rawMa.app_id : undefined,
                permissions: Array.isArray(rawMa?.permissions) ? rawMa.permissions.map(p => String(p).toUpperCase()) : undefined,
                note: typeof rawMa?.note === 'string' ? rawMa.note : (typeof row.note === 'string' ? row.note : undefined),
              },
            }
            : {}),
          ...(holdId !== undefined ? { holdId } : {}),
          ...(holdRev !== undefined ? { holdRevision: holdRev } : {}),
          ...(sanitizeWakeupGuidance(row.wakeup_guidance) ? { wakeupGuidance: sanitizeWakeupGuidance(row.wakeup_guidance) } : {}),
          ...(extractSoftwareJobMeta(row.software_job) ? { softwareJob: extractSoftwareJobMeta(row.software_job) } : {}),
          data: row,
        }

        const matchedLease = this.resolveTargetLease(env)
        if (!matchedLease || !isLeaseBindingReady(matchedLease)) {
          this.bufferEarlyTaskEvent(env, cfg.envScope, woId)
          merged++
          continue
        }
        if (
          matchedLease.workerRole !== 'worker'
          || matchedLease.status === 'stopped'
          || matchedLease.status === 'revoked'
          || matchedLease.status === 'completed'
          || matchedLease.adminOverrideStopped
          || matchedLease.removedFromOrder
        ) {
          continue
        }
        const instKey = leaseKeyOf(matchedLease)
        await this.withInstanceLock(instKey, async () => {
          const fresh = this.host.leases.getByInstanceKey(instKey)
          if (!fresh || fresh.status === 'stopped' || fresh.status === 'revoked' || fresh.status === 'completed' || fresh.adminOverrideStopped || fresh.removedFromOrder) return
          const enqueued = await this.receiveStructuredTaskEvent(fresh, env, { deferProcess: true, signal })
          if (enqueued) merged++
          touchedInstances.add(instKey)
        })
      }

      // Phase 3 (Step 1/2): Persist cursor ONLY AFTER persisting the full page!
      // Continue condition is STRICTLY `pending_worker_tasks_has_more === true`!
      const rawNextCursor = state.pending_worker_tasks_next_cursor
      const nextCursor = typeof rawNextCursor === 'number' && Number.isFinite(rawNextCursor) && rawNextCursor >= 0
        ? Math.trunc(rawNextCursor)
        : undefined
      const hasMore = state.pending_worker_tasks_has_more === true

      if (hasMore && (rows.length === 0 || nextCursor === undefined || nextCursor <= cursor)) {
        // Stalled pagination (`has_more=true` without forward progress): preserve prior reliable cursor, back off, exit!
        this.masterCatchupStalledUntil = Date.now() + 5_000
        this.host.logger?.warn(
          '[ops-catchup] pagination_stalled at tasks_after_id=%d (next_cursor=%s, rows=%d)',
          cursor,
          String(rawNextCursor),
          rows.length,
        )
        return { pages, fetched, merged, dispatched: 0, stalled: true, error: 'pagination_stalled' }
      }

      if (nextCursor !== undefined && nextCursor >= cursor) {
        this.host.store.set(KV.ops.masterTasksCursorByEnv(scopeKey), nextCursor)
        this.host.store.set(KV.ops.masterTasksCursorByEnv(defaultScopeKey), nextCursor)
      }

      // STOP immediately when `pending_worker_tasks_has_more !== true`, even if `next_cursor` is non-zero (e.g. 65)!
      if (!hasMore) {
        this.masterCatchupStalledUntil = 0
        break
      }

      cursor = nextCursor!
    }

    let dispatched = 0
    for (const lease of this.host.leases.listActive(cfg.envScope)) {
      if (lease.workerRole !== 'worker' || lease.protocolMode !== 'v1.1' || !isLeaseBindingReady(lease)) continue
      const instKey = leaseKeyOf(lease)
      if (touchedInstances.has(instKey) || this.workerMcp.listPendingInboxTasks(instKey).length > 0) {
        dispatched += await this.processPendingInboxTasks(instKey, signal).catch(() => 0)
      }
    }
    return { pages, fetched, merged, dispatched }
  }

  /**
   * Reconciles authoritative machine grant / hold state on reconnect against Agent Center T (`GET /org/runs/{id}`).
   * Zero direct M requests! Monotonically applies `hold_revision` & `grant_snapshot`: clears stale tools/catalog if
   * revoked while offline, and immediately converges local lease if T reports `stopped: true`. Zero model wakes!
   */
  async reconcileInstanceMachineHold(
    instanceKey: string,
    signal?: AbortSignal,
    runSnapshot?: Record<string, unknown>,
  ): Promise<boolean> {
    const current = this.host.leases.getByInstanceKey(instanceKey)
    if (!current || !current.workerToken || current.protocolMode !== 'v1.1' || current.workerRole !== 'worker') return false

    let remoteActiveHold: PersistedMachineHold | null | undefined
    let remoteHoldRev: number | undefined
    let remoteGrantSnapshot: Record<string, unknown> | null | undefined

    // 1. Check inline hold/machine snapshot from control-state run if present
    if (runSnapshot && ('grant_revision' in runSnapshot || 'hold_revision' in runSnapshot || 'current_hold' in runSnapshot || 'current_machine' in runSnapshot)) {
      const snapRev = Number(runSnapshot.grant_revision ?? runSnapshot.hold_revision)
      if (Number.isFinite(snapRev) && snapRev >= 0) remoteHoldRev = Math.trunc(snapRev)
      if (runSnapshot.current_hold === null) {
        remoteActiveHold = null
      } else if (runSnapshot.current_hold && typeof runSnapshot.current_hold === 'object') {
        const ch = runSnapshot.current_hold as Record<string, unknown>
        remoteActiveHold = parseHoldObject({
          ...ch,
          ...(remoteHoldRev !== undefined && ch.grant_revision === undefined && ch.hold_revision === undefined ? { hold_revision: remoteHoldRev } : {}),
        })
        if (remoteActiveHold?.grantRevision !== undefined) remoteHoldRev = remoteActiveHold.grantRevision
      } else if (runSnapshot.current_machine && typeof runSnapshot.current_machine === 'object') {
        const cm = runSnapshot.current_machine as Record<string, unknown>
        if (Object.keys(cm).length === 0) {
          remoteActiveHold = null
          remoteGrantSnapshot = null
        } else {
          remoteActiveHold = parseHoldObject(cm)
          remoteGrantSnapshot = parseGrantSnapshot(cm).snapshot
          if (remoteActiveHold?.grantRevision !== undefined) remoteHoldRev = remoteActiveHold.grantRevision
        }
      }
    }

    // 2. Authoritative read from Agent Center T `GET /org/runs/{instance_id | run_id}` (ZERO direct M calls!)
    if (remoteActiveHold === undefined) {
      const targetId = current.instanceId || current.runId
      if (!targetId) return false
      try {
        const runState = await this.host.leases.clientForInstance(instanceKey).getRunState(targetId, signal)
        const remoteStatus = String(runState.status ?? '').trim().toLowerCase()
        if (runState.stopped === true || remoteStatus === 'stopped' || remoteStatus === 'revoked') {
          this.workerMcp.terminateInstance(instanceKey)
          this.host.leases.updateControlStateByKey(instanceKey, {
            status: remoteStatus === 'revoked' ? 'revoked' : 'stopped',
            workerToken: '',
          })
          return true
        }
        const topHoldRev = Number(runState.grant_revision ?? runState.hold_revision)
        if (Number.isFinite(topHoldRev) && topHoldRev >= 0) {
          remoteHoldRev = Math.trunc(topHoldRev)
        }
        const curMach = runState.current_machine && typeof runState.current_machine === 'object'
          ? (runState.current_machine as Record<string, unknown>)
          : null
        const curHold = runState.current_hold && typeof runState.current_hold === 'object'
          ? (runState.current_hold as Record<string, unknown>)
          : null
        if (curHold) {
          remoteActiveHold = parseHoldObject(curHold)
          remoteGrantSnapshot = parseGrantSnapshot(curHold).snapshot
          if (remoteActiveHold?.grantRevision !== undefined) {
            remoteHoldRev = remoteActiveHold.grantRevision
          } else if (Number.isFinite(Number(curHold.hold_revision))) {
            remoteHoldRev = Math.trunc(Number(curHold.hold_revision))
          }
        } else if (curMach && Object.keys(curMach).length > 0) {
          remoteActiveHold = parseHoldObject(curMach)
          remoteGrantSnapshot = parseGrantSnapshot(curMach).snapshot
          if (remoteActiveHold?.grantRevision !== undefined) {
            remoteHoldRev = remoteActiveHold.grantRevision
          }
        } else if (curMach || 'current_machine' in runState) {
          remoteActiveHold = null
          remoteGrantSnapshot = null
        }
      } catch (error) {
        if (error instanceof OpsApiError && error.status === 401) {
          this.workerMcp.terminateInstance(instanceKey)
          this.host.leases.updateControlStateByKey(instanceKey, { status: 'revoked', workerToken: '' })
        }
        return false
      }
    }

    if (remoteActiveHold === undefined) return false

    return this.withInstanceLock(instanceKey, async () => {
      const fresh = this.host.leases.getByInstanceKey(instanceKey)
      if (!fresh) return false
      if (remoteHoldRev !== undefined && fresh.holdRevision !== undefined && remoteHoldRev < fresh.holdRevision) {
        return false
      }
      const sameHold = (fresh.activeHold?.holdId ?? null) === (remoteActiveHold?.holdId ?? null)
      const sameRev = remoteHoldRev === undefined || fresh.holdRevision === remoteHoldRev
      if (sameHold && sameRev && remoteGrantSnapshot === undefined) return false

      this.workerMcp.invalidateInstance(instanceKey)
      this.host.leases.updateMachineHoldByKey(instanceKey, remoteActiveHold, remoteHoldRev)
      if (remoteGrantSnapshot !== undefined) {
        this.host.leases.updateGrantSnapshotByKey(instanceKey, remoteGrantSnapshot)
      }
      return true
    })
  }

  /**
   * Offline reconnect recovery (Criterion 07 & 08, U2-to-D §4, D05, R2-05, R2-11):
   * MUST run BEFORE replaying/advancing event cursors after network recovery!
   * 1) Runs safe legacy cache migration & Criterion 07 legacy-to-T lease adoption once.
   * 2) Re-syncs authoritative lease, binding, control state, and T machine grant/hold for every local active/paused instance,
   *    immediately freezing & closing any instance stopped/revoked/removed while offline.
   * 3) Runs pure host-side `reconcilePendingOperations` (ZERO model wake).
   * 4) Fetches paginated master `pending_worker_tasks` catch-up from T `/org/control-state` and drains early/inbox tasks.
   */
  async reconcileAfterReconnect(signal?: AbortSignal): Promise<{ checked: number; terminated: number; caughtUp: number; adopted: number }> {
    const cfg = this.host.config()
    if (!cfg) return { checked: 0, terminated: 0, caughtUp: 0, adopted: 0 }
    if (!this.migratedLegacyOnce) {
      this.migratedLegacyOnce = true
      this.host.leases.migrateLegacyCache(cfg.envScope)
    }
    const adoption = await this.host.leases.adoptLegacyLeasesOnT(signal).catch(() => ({
      adopted: [] as string[],
      stopped: [] as string[],
      failed: [] as Array<{ instanceKey: string; woId: string; error: string }>,
    }))
    let checked = 0
    let terminated = 0
    for (const lease of this.host.leases.listActive(cfg.envScope)) {
      if (lease.workerRole === 'kb_summary') continue
      const instKey = leaseKeyOf(lease)
      checked++
      await this.pollSingleLeaseControl(lease, signal)
      const after = this.host.leases.getByInstanceKey(instKey)
      if (!after || after.status === 'stopped' || after.status === 'revoked' || after.status === 'completed') {
        terminated++
      } else if (after.protocolMode === 'v1.1' && isLeaseBindingReady(after)) {
        await this.retryPendingControlAcks(instKey, signal).catch(() => {})
        await this.reconcileInstanceMachineHold(instKey, signal).catch(() => {})
        await this.workerMcp.reconcilePendingOperations(instKey, signal).catch(() => {})
        await this.drainEarlyTasksForInstance(instKey, signal).catch(() => {})
      } else if (after.status === 'active') {
        await this.workerMcp.reconcilePendingLocalUploadProposals(instKey, signal).catch(() => {})
      }
    }
    const catchup = await this.reconcileMasterPendingTasks(signal, { fromZero: true }).catch(() => ({ pages: 0, fetched: 0, merged: 0, dispatched: 0 }))
    if (cfg.autoClaimPool) {
      await this.claimOpenPoolOrders(signal).catch(() => 0)
    }
    await this.reconcileAllStoppedLeases(signal).catch(() => {})
    return { checked, terminated, caughtUp: catchup.merged, adopted: adoption.adopted.length }
  }

  /** Tracks live health of the organization controller T SSE stream (`watchControllerEvents`). */
  setControllerSseConnected(connected: boolean): void {
    this.controllerSseConnected = connected
    if (connected && this.lastPoolFallbackMs === 0) {
      this.lastPoolFallbackMs = this.nowTimestampMs()
    }
  }

  /** Returns true while the organization controller T SSE stream is connected and healthy. */
  isControllerSseConnected(): boolean {
    return this.controllerSseConnected
  }

  /** Tracks live health of one independent Worker T SSE stream (`watchWorkerEventStreams`). */
  setWorkerSseConnected(instanceKey: string, connected: boolean): void {
    if (connected) {
      this.workerSseConnected.set(instanceKey, true)
      if (!this.lastWorkerFallbackSyncMs.has(instanceKey)) {
        this.lastWorkerFallbackSyncMs.set(instanceKey, this.nowTimestampMs())
      }
    } else {
      this.workerSseConnected.delete(instanceKey)
    }
  }

  /** Returns true while `instanceKey`'s dedicated Worker T SSE stream is connected and healthy. */
  isWorkerSseConnected(instanceKey: string): boolean {
    return this.workerSseConnected.get(instanceKey) === true
  }

  /** Returns true once `instanceKey` has completed at least one initial lightweight work-order catch-up sync in this process. */
  hasInitialWorkerSynced(instanceKey: string): boolean {
    return this.initialWorkerSynced.has(instanceKey)
  }

  /**
   * Durably marks every persisted lease for `woId` in `envScope` as terminal (`orderClosed` + `restartCheckSuppressed`),
   * permanently removing closed/merged/cancelled/archived/404 work orders from `listRestartEligible()`.
   */
  markOrderClosed(woId: string, envScope: EnvScope = this.envScope()): number {
    let marked = 0
    for (const row of this.host.leases.listByWo(woId, envScope)) {
      if (row.orderClosed && row.restartCheckSuppressed) continue
      const updated = this.host.leases.updateControlStateByKey(leaseKeyOf(row), {
        orderClosed: true,
        restartCheckSuppressed: true,
      })
      if (updated) marked++
    }
    return marked
  }

  private jitterMsForInstance(instanceKey: string): number {
    let jitter = this.workerFallbackJitterMs.get(instanceKey)
    if (jitter === undefined) {
      const maxJitter = Math.max(0, this.host.workerSseFallbackJitterMaxMs ?? WORKER_SSE_FALLBACK_JITTER_MAX_MS)
      jitter = maxJitter > 0 ? Math.floor(Math.random() * maxJitter) : 0
      this.workerFallbackJitterMs.set(instanceKey, jitter)
    }
    return jitter
  }

  private async claimOpenPoolOrders(signal?: AbortSignal): Promise<number> {
    const client = this.host.masterClient()
    const cfg = this.host.config()
    if (!client || !cfg || !cfg.autoClaimPool) return 0
    let dispatched = 0
    const pool = await client.listPool({ stage: 'active' }, signal)
    this.clearTOutage()
    this.initialPoolSynced = true
    this.lastPoolFallbackMs = this.nowTimestampMs()
    const wantDemo = cfg.envScope === 'demo'
    const poolRows = Array.isArray(pool.work_orders) ? pool.work_orders : (pool.items ?? [])
    for (const item of poolRows) {
      const woId = String(item.work_order_id ?? '').trim()
      if (!woId) continue
      const itemScope = String(item.env_scope ?? '').trim().toLowerCase()
      if (itemScope ? itemScope !== cfg.envScope : Boolean(item.is_demo) !== wantDemo) continue
      if (isPlatformBugOrder(item)) continue
      if (isTerminalWorkOrderState(item)) continue
      if (this.host.leases.listByWo(woId, cfg.envScope).length > 0) continue
      const title = String(item.issue_title ?? woId).trim()
      try {
        const res = await this.ensureDispatchedWorkOrder(
          woId,
          title,
          buildInitialIntakePrompt(woId, title),
          { folderKey: String(item.folder_key ?? '').trim() || undefined, signal },
        )
        if (res.created) dispatched++
      } catch (error) {
        if (
          error instanceof OpsApiError
          && (error.status === 400 || error.status === 403 || error.status === 404 || error.status === 409 || error.code === 'platform_bug_bot_forbidden')
        ) {
          this.host.logger?.warn('Skipped open-pool work order %s (%d %s): %s', woId, error.status, error.code, error.rawMessage)
          continue
        }
        throw error
      }
    }
    return dispatched
  }

  private async reconcileAllStoppedLeases(signal?: AbortSignal): Promise<void> {
    const cfg = this.host.config()
    if (!cfg) return
    this.initialStoppedReconciled = true
    for (const stoppedLease of this.host.leases.listRestartEligible(cfg.envScope)) {
      try {
        await this.reconcileStoppedLeaseRestart(stoppedLease, signal)
      } catch (error) {
        if (error instanceof OpsApiError && !OpsWorkOrderController.isTOrgOutageError(error)) {
          this.host.logger?.warn(
            'Skipped stopped-lease restart check for %s (%d %s): %s',
            stoppedLease.woId,
            error.status,
            error.code,
            error.rawMessage,
          )
          continue
        }
        throw error
      }
    }
  }

  /**
   * Periodic sync pass (100% routed via Agent Center T, SSE-first zero idle polling):
   * 1) Runs safe legacy cache migration & legacy-to-T lease adoption once.
   * 2) When `autoClaimPool` is enabled, polls open active orders ONLY on startup, when controller SSE is offline,
   *    or after the low-frequency safety-net interval (`>= 5m`).
   * 3) For active Workers, drains local/T pending queues first; skips `work.detail` completely while that Worker's
   *    independent T SSE stream is healthy (only running lightweight catch-up on startup, SSE reconnect, offline SSE,
   *    or after `>= 10m + per-Worker jitter`).
   * 4) Reconciles non-closed stopped leases ONLY on startup, SSE reconnect, or when controller SSE is offline
   *    (terminal/404 orders are permanently marked `orderClosed` so they are never polled again).
   */
  async syncOnce(
    signal?: AbortSignal,
    opts?: { forcePool?: boolean; forceWorkerSync?: boolean; forceStoppedCheck?: boolean },
  ): Promise<{ dispatched: number; messages: number }> {
    const client = this.host.masterClient()
    const cfg = this.host.config()
    if (!client || !cfg) return { dispatched: 0, messages: 0 }

    await this.ensureLegacyMigrationOnce(signal)

    const nowMs = this.nowTimestampMs()
    const poolFallbackMs = this.host.poolSseFallbackIntervalMs ?? POOL_SSE_FALLBACK_INTERVAL_MS
    const workerFallbackMs = this.host.workerSseFallbackIntervalMs ?? WORKER_SSE_FALLBACK_SYNC_INTERVAL_MS

    let dispatched = 0
    let messages = 0

    if (cfg.autoClaimPool) {
      const shouldPollPool = Boolean(opts?.forcePool)
        || !this.controllerSseConnected
        || !this.initialPoolSynced
        || (nowMs - this.lastPoolFallbackMs >= poolFallbackMs)
      if (shouldPollPool) {
        dispatched += await this.claimOpenPoolOrders(signal)
      }
    }

    for (const lease of this.host.leases.listActive(cfg.envScope)) {
      if (lease.workerRole === 'kb_summary') continue
      const instKey = leaseKeyOf(lease)
      const bindingReady = isLeaseBindingReady(lease)
      if (lease.protocolMode === 'v1.1' && bindingReady) {
        // Wake & drain ready tasks FIRST so pending control ACKs or pending operation receipts NEVER delay or block Agent wake!
        await this.drainEarlyTasksForInstance(instKey, signal).catch(() => {})
        await this.retryPendingControlAcks(instKey, signal).catch(() => {})
        await this.workerMcp.reconcilePendingOperations(instKey, signal).catch(() => {})
      } else if (lease.protocolMode !== 'v1.1') {
        await this.workerMcp.reconcilePendingLocalUploadProposals(instKey, signal).catch(() => {})
      }
      if (lease.status === 'active') {
        const sseHealthy = this.isWorkerSseConnected(instKey)
        const lastWorkerSync = this.lastWorkerFallbackSyncMs.get(instKey) ?? 0
        const workerFallbackDue = nowMs - lastWorkerSync >= workerFallbackMs + this.jitterMsForInstance(instKey)
        const shouldSyncWorker = Boolean(opts?.forceWorkerSync)
          || !sseHealthy
          || !this.initialWorkerSynced.has(instKey)
          || workerFallbackDue
        if (shouldSyncWorker) {
          messages += await this.syncWorkOrderMessagesAndHold(lease, signal).catch(() => 0)
        }
      }
    }

    if (!this.controllerSseConnected || this.masterCatchupNeedsRescan) {
      await this.reconcileMasterPendingTasks(signal, { fromZero: false }).catch(() => {})
    }

    const shouldCheckStopped = Boolean(opts?.forceStoppedCheck)
      || !this.controllerSseConnected
      || !this.initialStoppedReconciled
    if (shouldCheckStopped) {
      await this.reconcileAllStoppedLeases(signal)
    }
    return { dispatched, messages }
  }

  /** Sends a liveness heartbeat for ONE exact Worker instance (`instanceKey`). */
  async sendHeartbeatByKey(
    instanceKey: string,
    actionText = '',
    toolName = 'DSH-Worker',
    targetName = '',
    signal?: AbortSignal,
    activity?: { activityState?: WorkerActivityState; waitingFor?: string; steerAbsorbed?: OpsSteerAbsorbedInfo },
  ): Promise<boolean> {
    const lease = this.host.leases.getByInstanceKey(instanceKey)
    if (!lease || lease.workerRole !== 'worker' || lease.status !== 'active' || !lease.runId || !lease.workerToken) {
      return false
    }
    try {
      const piggybackEvents = this.tokenUsageReporter.shouldPiggybackOnHeartbeat()
        ? this.tokenUsageReporter.peekPending(instanceKey)
        : []
      const hostMachineUuid = this.host.liveStream?.hostMachineUuid() || undefined
      const hbResp = await this.host.leases.clientForInstance(instanceKey).reportHeartbeat(
        lease.runId,
        {
          action_text: actionText,
          tool_name: toolName,
          target_name: targetName || lease.woId,
          ...(hostMachineUuid ? { host_machine_uuid: hostMachineUuid } : {}),
          ...(activity?.activityState ? { activity_state: activity.activityState } : {}),
          ...(activity?.waitingFor !== undefined ? { waiting_for: activity.waitingFor } : {}),
          ...(activity?.steerAbsorbed ? { steer_absorbed: activity.steerAbsorbed } : {}),
          ...(piggybackEvents.length > 0 ? { token_usage_events: piggybackEvents } : {}),
        },
        signal,
      )
      if (typeof hbResp?.stream_key_kid === 'string' && hbResp.stream_key_kid.trim()) {
        this.host.liveStream?.observeServerStreamKeyKid(hbResp.stream_key_kid, signal)
      }
      if (piggybackEvents.length > 0) {
        this.tokenUsageReporter.markHeartbeatPiggybackResponse(instanceKey, piggybackEvents, hbResp)
      }
      return true
    } catch (error) {
      if (error instanceof OpsApiError) {
        if (error.status === 401) {
          this.host.leases.updateControlStateByKey(instanceKey, { status: 'revoked', workerToken: '' })
          this.workerMcp.terminateInstance(instanceKey)
          if (lease.ticketId) await this.host.haltWorkerTurn(lease.ticketId, 'lease_revoked').catch(() => {})
          return false
        }
        if (error.status === 403 && (error.code === 'agent_membership_revoked' || error.code === 'agent_must_reinvite')) {
          this.host.leases.updateControlStateByKey(instanceKey, { status: 'revoked', removedFromOrder: true, workerToken: '' })
          this.workerMcp.terminateInstance(instanceKey)
          if (lease.ticketId) {
            await this.host.haltWorkerTurn(lease.ticketId, 'member_removed_from_order').catch(() => {})
            const ticket = this.host.store.tickets.get(lease.ticketId)
            if (ticket && liveTicket(ticket)) this.host.engine.stopTicket(lease.ticketId, 'member_removed_from_order')
          }
          return false
        }
        if (error.status === 409 && (error.code === 'control_halted' || error.code === 'admin_override_stop')) {
          await this.pollSingleLeaseControl(lease, signal).catch(() => {})
          return false
        }
      }
      return false
    }
  }

  /** Backwards-compatible single-woId heartbeat helper. */
  async sendHeartbeat(
    woId: string,
    actionText = '',
    toolName = 'DSH-Worker',
    targetName = '',
    signal?: AbortSignal,
    activity?: { activityState?: WorkerActivityState; waitingFor?: string; steerAbsorbed?: OpsSteerAbsorbedInfo },
  ): Promise<boolean> {
    const lease = this.host.leases.get(woId)
    if (!lease) return false
    return this.sendHeartbeatByKey(leaseKeyOf(lease), actionText, toolName, targetName, signal, activity)
  }

  private nowTimestampMs(): number {
    return this.host.nowMs ? this.host.nowMs() : Date.now()
  }

  private createTurnProgressState(nowMs: number): ActiveTurnProgressState {
    return {
      startedAtMs: nowMs,
      lastChatSpokenAtMs: nowMs,
      lastActivityAtMs: nowMs,
      lastAutoChatAtMs: 0,
      autoChatCount: 0,
      toolCount: 0,
      currentLabel: '梳理问题并准备排查',
      currentStage: 'working',
      currentStartedAtMs: nowMs,
      recentLabels: [],
      retryCount: 0,
      inFlightAutoReply: false,
      activeStepOpen: false,
      steerEpoch: 0,
      inFlightChatToolCount: 0,
      inFlightReplyHashes: new Set<string>(),
      recentPublicReplies: [],
      hasModelPublicReplyInTurn: false,
    }
  }

  private ensureTurnProgress(ticketId: string, nowMs = this.nowTimestampMs()): ActiveTurnProgressState {
    let state = this.turnProgress.get(ticketId)
    if (!state) {
      state = this.createTurnProgressState(nowMs)
      this.turnProgress.set(ticketId, state)
    }
    return state
  }

  private isDuplicatePublicReplyInState(
    state: ActiveTurnProgressState,
    hash: string,
    normLen: number,
    nowMs: number,
  ): boolean {
    if (!hash) return false
    if (state.inFlightReplyHashes.has(hash)) return true
    for (let i = state.recentPublicReplies.length - 1; i >= 0; i--) {
      const rec = state.recentPublicReplies[i]!
      if (rec.hash !== hash) continue
      const ageMs = Math.max(0, nowMs - rec.atMs)
      if (rec.steerEpoch === state.steerEpoch && ageMs <= SAME_EPOCH_REPLY_DEDUP_WINDOW_MS) {
        return true
      }
      if (normLen >= CROSS_EPOCH_SUBSTANTIVE_MIN_CHARS && ageMs <= CROSS_EPOCH_SUBSTANTIVE_DEDUP_WINDOW_MS) {
        return true
      }
    }
    return false
  }

  private pushRecentPublicReply(
    state: ActiveTurnProgressState,
    rec: RecentPublicReplyRecord,
  ): void {
    if (!rec.hash) return
    const existingIdx = state.recentPublicReplies.findIndex(
      item => item.hash === rec.hash && item.steerEpoch === rec.steerEpoch,
    )
    if (existingIdx >= 0) {
      state.recentPublicReplies[existingIdx] = rec
      return
    }
    state.recentPublicReplies.push(rec)
    if (state.recentPublicReplies.length > MAX_RECENT_PUBLIC_REPLIES) {
      state.recentPublicReplies.splice(0, state.recentPublicReplies.length - MAX_RECENT_PUBLIC_REPLIES)
    }
  }

  /**
   * Acquires the per-turn public reply guard before a Worker tool (`ops_post_message`, `ops_reply_progress`,
   * or `ops_hub_execute` wrapping a chat tool) sends to T (CM-077):
   * - Deduplicates identical normalized text (ignoring leading `[第N步]` / stage prefixes) already sent or in-flight;
   * - Increments `inFlightChatToolCount` and refreshes `lastChatSpokenAtMs` so concurrent heartbeat auto-progress
   *   and steer-fallback yield immediately;
   * - Supplies a deterministic HTTP `requestIdHint` when the model omitted `request_id`.
   */
  beginWorkerPublicReply(
    ticketId: string,
    opts: { kind: PublicChatReplyKind; text: string; explicitRequestId?: string },
  ): { duplicate: boolean; hash: string; normLen: number; requestIdHint?: string; reason?: string } {
    const nowMs = this.nowTimestampMs()
    const state = this.ensureTurnProgress(ticketId, nowMs)
    const { norm, hash } = publicReplyDedupHash(opts.text)
    if (this.isDuplicatePublicReplyInState(state, hash, norm.length, nowMs)) {
      state.lastChatSpokenAtMs = nowMs
      state.lastActivityAtMs = nowMs
      state.pendingSteerAck = undefined
      state.hasModelPublicReplyInTurn = true
      return {
        duplicate: true,
        hash,
        normLen: norm.length,
        reason: 'duplicate_reply_in_turn',
      }
    }
    state.pendingSteerAck = undefined
    state.inFlightChatToolCount += 1
    state.lastChatSpokenAtMs = nowMs
    state.lastActivityAtMs = nowMs
    if (hash) state.inFlightReplyHashes.add(hash)

    let requestIdHint = opts.explicitRequestId?.trim() || undefined
    if (!requestIdHint && hash) {
      const lease = this.host.leases.getByTicket(ticketId)
      const taskSlug = (lease?.activeTaskRef || lease?.instanceId || ticketId)
        .replace(/[^A-Za-z0-9._:-]/g, '_')
        .slice(0, 48)
      const prefix = opts.kind === 'reply_progress' ? 'prply' : 'wmsg'
      requestIdHint = `${prefix}_${taskSlug}_${state.startedAtMs}_${state.steerEpoch}_${hash.slice(0, 16)}`.slice(0, 120)
    }
    return {
      duplicate: false,
      hash,
      normLen: norm.length,
      requestIdHint,
    }
  }

  /**
   * Releases the per-turn public reply guard after a Worker chat tool completes (CM-077).
   * Commits `hash` into `recentPublicReplies` ONLY when `posted === true` so throttled (`chat_posted=false`)
   * or failed calls never block a legitimate follow-up `ops_post_message` or retry.
   */
  finishWorkerPublicReply(
    ticketId: string,
    opts: { kind: PublicChatReplyKind; hash: string; normLen?: number; posted: boolean },
  ): void {
    const nowMs = this.nowTimestampMs()
    const state = this.turnProgress.get(ticketId)
    if (!state) return
    state.inFlightChatToolCount = Math.max(0, state.inFlightChatToolCount - 1)
    if (opts.hash) state.inFlightReplyHashes.delete(opts.hash)
    if (opts.posted) {
      state.hasModelPublicReplyInTurn = true
      state.lastChatSpokenAtMs = nowMs
      state.lastActivityAtMs = nowMs
      state.pendingSteerAck = undefined
      if (opts.hash) {
        this.pushRecentPublicReply(state, {
          hash: opts.hash,
          normLen: opts.normLen ?? 0,
          kind: opts.kind,
          atMs: nowMs,
          steerEpoch: state.steerEpoch,
        })
      }
    }
  }

  /** Tracks DSH session turn lifecycle events so long-running Workers expose dynamic live progress. */
  recordWorkerTurnEvent(ticketId: string, eventType: string, _data?: Record<string, unknown>): void {
    const nowMs = this.nowTimestampMs()
    if (eventType === 'turn/start') {
      this.turnProgress.set(ticketId, this.createTurnProgressState(nowMs))
      return
    }
    if (eventType === 'turn/end') {
      const existing = this.turnProgress.get(ticketId)
      if (
        existing?.pendingSteerAck
        && !existing.pendingSteerAck.forwarded
        && !existing.pendingSteerAck.waitForNextStep
        && existing.pendingSteerAck.bufferedText
        && existing.inFlightChatToolCount === 0
      ) {
        void this.flushPendingSteerFallbackReply(ticketId, existing.pendingSteerAck)
      }
      this.turnProgress.delete(ticketId)
      return
    }
    const state = this.ensureTurnProgress(ticketId, nowMs)
    state.lastActivityAtMs = nowMs
    if (eventType === 'llm/retry') {
      state.retryCount += 1
      state.currentStage = 'retrying'
      state.currentLabel = '等待模型响应重试，任务未中断'
      state.currentStartedAtMs = nowMs
    } else if (eventType === 'step/start') {
      state.activeStepOpen = true
      if (state.pendingSteerAck?.waitForNextStep) {
        state.pendingSteerAck.waitForNextStep = false
      }
      if (state.currentStage === 'retrying') {
        state.currentStage = 'working'
        state.currentLabel = '整理分析结果并继续下一步'
        state.currentStartedAtMs = nowMs
      }
    }
  }

  /** Tracks each live tool invocation on a Worker (or its subagent) in plain Chinese for dynamic progress updates. */
  recordWorkerToolActivity(ticketId: string, toolName: string, args?: unknown): void {
    const nowMs = this.nowTimestampMs()
    const state = this.ensureTurnProgress(ticketId, nowMs)
    state.lastActivityAtMs = nowMs
    const chatClass = classifyPublicChatToolCall(toolName, args)
    if (chatClass.isChat) {
      state.pendingSteerAck = undefined
      state.lastChatSpokenAtMs = nowMs
      return
    }
    if (
      state.pendingSteerAck
      && !state.pendingSteerAck.forwarded
      && !state.pendingSteerAck.waitForNextStep
      && state.pendingSteerAck.bufferedText
      && state.inFlightChatToolCount === 0
    ) {
      void this.flushPendingSteerFallbackReply(ticketId)
    }
    const activity = describeWorkerToolActivityPlain(toolName, args)
    if (!activity) return
    state.toolCount += 1
    if (state.currentLabel && state.currentLabel !== activity.label && state.currentLabel !== '梳理问题并准备排查') {
      const filtered = state.recentLabels.filter(l => l !== state.currentLabel)
      filtered.push(state.currentLabel)
      state.recentLabels = filtered.slice(-3)
    }
    if (state.currentLabel !== activity.label) {
      state.currentStartedAtMs = nowMs
    }
    state.currentLabel = activity.label
    state.currentStage = activity.stage
  }

  /** Records that the model itself just posted a progress update or reply to chat, suppressing redundant host updates. */
  recordWorkerChatSpoken(ticketId: string, kind: PublicChatReplyKind, text?: string): void {
    const nowMs = this.nowTimestampMs()
    const state = this.ensureTurnProgress(ticketId, nowMs)
    state.hasModelPublicReplyInTurn = true
    state.lastChatSpokenAtMs = nowMs
    state.lastActivityAtMs = nowMs
    state.pendingSteerAck = undefined
    if (text) {
      const { norm, hash } = publicReplyDedupHash(text)
      if (hash) {
        this.pushRecentPublicReply(state, {
          hash,
          normLen: norm.length,
          kind,
          atMs: nowMs,
          steerEpoch: state.steerEpoch,
        })
      }
    }
  }

  /**
   * Anti-STCP-only-reply guard for mid-turn `steer` (CM-042 / hardened CM-077):
   * If the model responds to an absorbed mid-turn `@` supplement with user-facing natural text (no thinking/CoT)
   * and proceeds straight into another tool call without invoking ANY public chat tool (`ops_reply_progress`,
   * `ops_post_message`, `ops_report_work(action="reply")`, or `ops_hub_execute` wrapping one),
   * safely sanitize and forward that text to work-order chat via non-terminal `ops_reply_progress` at most once.
   */
  private observeWorkerAssistantMessageForSteerGuard(
    ticketId: string,
    event: SessionUsageEventLike,
    meta: { subagent?: boolean } = {},
  ): void {
    if (meta.subagent || event.type !== 'assistant/message') return
    const state = this.turnProgress.get(ticketId)
    if (!state) return
    state.activeStepOpen = false
    const pending = state.pendingSteerAck
    if (!pending || pending.forwarded) return
    // If steer arrived while an earlier pre-steer LLM step was already in-flight, ignore that pre-steer response once.
    if (pending.waitForNextStep) {
      pending.waitForNextStep = false
      return
    }
    if (state.inFlightChatToolCount > 0) {
      state.pendingSteerAck = undefined
      return
    }
    const data = event.data && typeof event.data === 'object' && !Array.isArray(event.data)
      ? (event.data as Record<string, unknown>)
      : undefined
    if (!data) return
    const msg = data.message && typeof data.message === 'object' && !Array.isArray(data.message)
      ? (data.message as Record<string, unknown>)
      : data
    const content = Array.isArray(msg.content) ? (msg.content as Array<Record<string, unknown>>) : []
    const textChunks: string[] = []
    let callsChatTool = false
    let callsOtherTool = false
    for (const block of content) {
      if (!block || typeof block !== 'object') continue
      const bType = String(block.type ?? '').trim().toLowerCase()
      if (bType === 'tool_call' || bType === 'tool-call' || bType === 'tool_use' || bType === 'toolcall') {
        const tName = String(block.name ?? block.toolName ?? block.tool_name ?? '').trim()
        const rawToolArgs = block.arguments ?? block.input ?? block.args
        if (classifyPublicChatToolCall(tName, rawToolArgs).isChat) {
          callsChatTool = true
        } else if (tName) {
          callsOtherTool = true
        }
        continue
      }
      // Strictly ONLY `type === 'text'` blocks (NEVER `reasoning` / `thinking`)!
      if (bType === 'text' && typeof block.text === 'string' && block.text.trim()) {
        textChunks.push(block.text)
      }
    }
    if (callsChatTool) {
      state.pendingSteerAck = undefined
      return
    }
    const sanitized = sanitizeSteerFallbackText(textChunks.join('\n'))
    if (!sanitized) return
    const nowMs = this.nowTimestampMs()
    const { norm, hash } = publicReplyDedupHash(sanitized)
    if (this.isDuplicatePublicReplyInState(state, hash, norm.length, nowMs)) {
      state.pendingSteerAck = undefined
      return
    }
    pending.bufferedText = sanitized
    if (callsOtherTool) {
      void this.flushPendingSteerFallbackReply(ticketId)
    }
  }

  /** Forwards buffered sanitized mid-turn steer acknowledgement text via non-terminal `ops_reply_progress` (at most once per absorbed steer). */
  async flushPendingSteerFallbackReply(
    ticketId: string,
    explicitPending?: PendingSteerAckState,
    signal?: AbortSignal,
  ): Promise<boolean> {
    const state = this.turnProgress.get(ticketId)
    const pending = explicitPending ?? state?.pendingSteerAck
    if (!pending || pending.forwarded || pending.waitForNextStep || !pending.bufferedText) return false
    const nowMs = this.nowTimestampMs()
    if (state && state.inFlightChatToolCount > 0) {
      pending.forwarded = true
      if (state.pendingSteerAck === pending) state.pendingSteerAck = undefined
      return false
    }
    const { norm, hash } = publicReplyDedupHash(pending.bufferedText)
    if (state && this.isDuplicatePublicReplyInState(state, hash, norm.length, nowMs)) {
      pending.forwarded = true
      if (state.pendingSteerAck === pending) state.pendingSteerAck = undefined
      return false
    }
    pending.forwarded = true
    if (state && state.pendingSteerAck === pending) {
      state.pendingSteerAck = undefined
    }
    const lease = this.host.leases.getByTicket(ticketId)
    if (
      !lease
      || lease.workerRole !== 'worker'
      || lease.status !== 'active'
      || !lease.workerToken
      || lease.adminOverrideStopped
      || lease.removedFromOrder
    ) {
      return false
    }
    const instKey = leaseKeyOf(lease)
    const safeTaskSlug = pending.taskRef.replace(/[^A-Za-z0-9._:-]/g, '_').slice(0, 96)
    const reqId = `prply_steer_fb_${safeTaskSlug}`.slice(0, 128)
    if (state && hash) state.inFlightReplyHashes.add(hash)
    try {
      const res = await this.host.leases.clientForInstance(instKey).replyProgress(
        lease.woId,
        {
          message: pending.bufferedText,
          stage: 'working',
          request_id: reqId,
        },
        signal,
      )
      if (res && res.ok === true && res.chat_posted !== false) {
        const postedAtMs = this.nowTimestampMs()
        const liveState = this.turnProgress.get(ticketId)
        if (liveState) {
          liveState.lastChatSpokenAtMs = postedAtMs
          liveState.lastActivityAtMs = postedAtMs
          if (hash) {
            this.pushRecentPublicReply(liveState, {
              hash,
              normLen: norm.length,
              kind: 'steer_fallback',
              atMs: postedAtMs,
              steerEpoch: liveState.steerEpoch,
            })
          }
        }
        return true
      }
      return false
    } catch (err) {
      this.host.logger?.warn?.(
        '[ops-v11] Mid-turn steer fallback reply_progress failed for %s (%s): %s',
        lease.woId,
        pending.taskRef,
        err instanceof Error ? err.message : String(err),
      )
      return false
    } finally {
      if (hash) this.turnProgress.get(ticketId)?.inFlightReplyHashes.delete(hash)
    }
  }

  /** Formats a live plain-language sidebar status text reflecting what the running Worker is doing right now. */
  formatLiveSidebarAction(ticketId: string): string {
    const nowMs = this.nowTimestampMs()
    const state = this.turnProgress.get(ticketId)
    if (!state) return 'DSH Worker 正在响应指令'
    const elapsedMin = Math.max(1, Math.round((nowMs - state.startedAtMs) / 60_000))
    const stepPart = state.toolCount > 0 ? `，已执行 ${state.toolCount} 步` : ''
    const durPart = nowMs - state.startedAtMs >= 45_000 ? `（已持续约 ${elapsedMin} 分钟${stepPart}）` : (stepPart ? `（已执行 ${state.toolCount} 步）` : '')
    return `正在${state.currentLabel}${durPart}`
  }

  /**
   * Automatically posts a dynamic plain-language progress reply via T's non-terminal `ops_reply_progress`
   * endpoint if a Worker turn runs for a long time without speaking in chat.
   * Yields completely whenever the model itself has spoken recently; zero messages on short (<90s) tasks.
   */
  async maybeSendDynamicProgressReply(lease: PersistedWorkerLease, signal?: AbortSignal): Promise<boolean> {
    if (
      lease.workerRole !== 'worker'
      || lease.status !== 'active'
      || !lease.ticketId
      || !lease.runId
      || !lease.workerToken
      || lease.activeTaskState === 'waiting_approval'
      || !this.host.isTurnRunning(lease.ticketId)
    ) {
      return false
    }
    const ticketId = lease.ticketId
    const nowMs = this.nowTimestampMs()
    const state = this.ensureTurnProgress(ticketId, nowMs)
    if (state.inFlightAutoReply || state.inFlightChatToolCount > 0) return false

    const firstThreshold = this.host.autoProgressFirstSilenceMs ?? AUTO_PROGRESS_FIRST_SILENCE_MS
    const repeatThreshold = this.host.autoProgressRepeatSilenceMs ?? AUTO_PROGRESS_REPEAT_SILENCE_MS
    const silenceMs = nowMs - state.lastChatSpokenAtMs
    const threshold = state.autoChatCount === 0 ? firstThreshold : repeatThreshold
    if (silenceMs < threshold) return false

    const elapsedMin = Math.max(1, Math.round((nowMs - state.startedAtMs) / 60_000))
    const stepWaitMs = nowMs - state.currentStartedAtMs
    const prevDone = state.recentLabels.at(-1)
    let message: string
    if (state.currentStage === 'retrying') {
      message = `仍在处理中（已用时约 ${elapsedMin} 分钟）：当前正在${state.currentLabel}，恢复后会立刻继续排查并同步。`
    } else if (state.toolCount === 0) {
      message = `正在梳理问题与核查思路（已用时约 ${elapsedMin} 分钟），整理好后会马上同步进展或结论。`
    } else if (stepWaitMs >= AUTO_PROGRESS_LONG_STEP_MS) {
      const waitMin = Math.max(1, Math.round(stepWaitMs / 60_000))
      message = `当前仍在等待这一步完成（已用时约 ${elapsedMin} 分钟，已执行 ${state.toolCount} 步检查）：正在${state.currentLabel}（本步已持续约 ${waitMin} 分钟），结果回来后会立刻继续分析并同步。`
    } else if (prevDone && prevDone !== state.currentLabel) {
      message = `仍在持续排查中（已用时约 ${elapsedMin} 分钟，已执行 ${state.toolCount} 步检查）：刚完成${prevDone}，当前正在${state.currentLabel}，有阶段结果会继续同步。`
    } else {
      message = `仍在持续排查中（已用时约 ${elapsedMin} 分钟，已执行 ${state.toolCount} 步检查）：当前正在${state.currentLabel}，有阶段结果会继续同步。`
    }

    const instKey = leaseKeyOf(lease)
    const reqId = `prply_auto_${lease.instanceId || lease.leaseId}_${state.startedAtMs}_${state.autoChatCount + 1}`.slice(0, 128)
    state.inFlightAutoReply = true
    try {
      const res = await this.host.leases.clientForInstance(instKey).replyProgress(
        lease.woId,
        {
          message,
          stage: state.currentStage,
          ...(state.toolCount > 0 ? { step: Math.min(state.toolCount, 1000) } : {}),
          request_id: reqId,
        },
        signal,
      )
      if (res && res.ok === true) {
        state.lastAutoChatAtMs = nowMs
        if (res.chat_posted !== false) {
          state.lastChatSpokenAtMs = nowMs
          state.autoChatCount += 1
          return true
        }
        // Soft-throttled (`throttled: true`): back off quietly without throwing or disrupting the active turn.
        const retrySec = Number(res.retry_after_sec ?? 0)
        if (Number.isFinite(retrySec) && retrySec > 0) {
          state.lastChatSpokenAtMs = Math.max(state.lastChatSpokenAtMs, nowMs - threshold + retrySec * 1000)
        }
      }
      return false
    } catch {
      return false
    } finally {
      state.inFlightAutoReply = false
    }
  }

  /** Sends periodic liveness heartbeats (45s cadence < 120s server threshold):
   * - 1 organization controller heartbeat (`POST /org/heartbeat`)
   * - 1 independent heartbeat per active Worker instance (`POST /org/heartbeat` with its own `worker_token`)
   * - Dynamic live sidebar status & long-task automatic chat progress fallback via T `ops_reply_progress`
   * Preserves control heartbeats while standby or `waiting_approval` WITHOUT spinning up model inference or F2 renewals.
   */
  async sendActiveHeartbeats(signal?: AbortSignal): Promise<number> {
    let sent = 0
    const master = this.host.masterClient()
    if (master) {
      const hostMachineUuid = this.host.liveStream?.hostMachineUuid() || undefined
      const masterHbResp = await master.reportHeartbeat(
        '',
        {
          activity_state: 'idle',
          action_text: 'DSH 组织主控在线待命',
          tool_name: 'DSH-Controller',
          ...(hostMachineUuid ? { host_machine_uuid: hostMachineUuid } : {}),
        },
        signal,
      ).catch(() => undefined)
      if (typeof masterHbResp?.stream_key_kid === 'string' && masterHbResp.stream_key_kid.trim()) {
        this.host.liveStream?.observeServerStreamKeyKid(masterHbResp.stream_key_kid, signal)
      }
    }
    for (const lease of this.host.leases.listActive(this.envScope())) {
      if (lease.workerRole !== 'worker' || lease.status !== 'active' || !lease.runId || !lease.workerToken) continue
      const instKey = leaseKeyOf(lease)
      const running = Boolean(lease.ticketId && this.host.isTurnRunning(lease.ticketId))
      // Self-heal stale local `activeTaskState === 'claimed'` when turn is idle before sending standby heartbeat & pool sync
      if (!running && lease.activeTaskState === 'claimed' && lease.activeTaskRef) {
        await this.reconcileStaleClaimedTask(instKey, { signal }).catch(() => 'transient_error')
      }
      const latestLease = this.host.leases.getByInstanceKey(instKey) ?? lease
      const idleActivity = running && latestLease.ticketId
        ? { activityState: 'working' as const, waitingFor: '', actionText: this.formatLiveSidebarAction(latestLease.ticketId) }
        : resolveIdleHeartbeatActivity(latestLease.ticketId ? this.host.store.tickets.get(latestLease.ticketId) : undefined, latestLease)
      const ok = await this.sendHeartbeatByKey(
        instKey,
        idleActivity.actionText,
        'DSH-Worker',
        latestLease.woId,
        signal,
        { activityState: idleActivity.activityState, waitingFor: idleActivity.waitingFor },
      )
      if (ok) sent++
      if (running) {
        await this.maybeSendDynamicProgressReply(latestLease, signal).catch(() => false)
      }
    }
    await this.flushAllPendingTokenUsage(signal).catch(() => {})
    if (this.host.workerPool) {
      await this.host.workerPool.syncWithServer(signal).catch(() => {})
    }
    return sent
  }

  private async reconcileStoppedLeaseRestart(
    lease: PersistedWorkerLease,
    signal?: AbortSignal,
  ): Promise<void> {
    if (lease.orderClosed || lease.restartCheckSuppressed) return
    const { woId, runId: stoppedRunId, workerActorId, workerSuffix, roundNo: lastRoundNo } = lease
    const client = this.host.masterClient()
    if (!client) return
    let detail: Record<string, unknown>
    try {
      detail = await client.getWorkOrder(
        woId,
        {
          after_seq: 0,
          include_messages: false,
          include_files: false,
          include_events: false,
          include_checklist: false,
          include_plan: false,
          include_merged: false,
          include_runs: true,
          lite: true,
        },
        signal,
      )
    } catch (error) {
      if (error instanceof OpsApiError && error.status === 404) {
        this.markOrderClosed(woId, lease.envScope ?? this.envScope())
      } else if (error instanceof OpsApiError && error.status === 403 && error.code === 'agent_must_reinvite') {
        this.host.leases.updateControlStateByKey(leaseKeyOf(lease), { status: 'revoked', removedFromOrder: true, workerToken: '' })
      }
      return
    }
    const wo = (detail.work_order && typeof detail.work_order === 'object' ? detail.work_order : detail) as Record<string, unknown>
    if (isTerminalWorkOrderState(wo)) {
      this.markOrderClosed(woId, lease.envScope ?? this.envScope())
      return
    }
    const platformBug = isPlatformBugOrder(wo)

    const candidates: Array<Record<string, unknown>> = []
    if (wo.latest_run && typeof wo.latest_run === 'object') candidates.push(wo.latest_run as Record<string, unknown>)
    if (wo.active_run && typeof wo.active_run === 'object') candidates.push(wo.active_run as Record<string, unknown>)
    for (const keyName of ['agent_runs', 'runs']) {
      const list = wo[keyName]
      if (Array.isArray(list)) {
        for (const r of list) if (r && typeof r === 'object') candidates.push(r as Record<string, unknown>)
      }
    }
    const eligible = candidates.filter(r => {
      const runId = String(r.run_id ?? '').trim()
      const runStatus = String(r.status ?? '').trim().toLowerCase()
      const actor = String(r.agent_actor_id ?? r.actor_id ?? '').trim()
      if (!runId || runId === stoppedRunId || (runStatus !== 'running' && runStatus !== 'active')) return false
      if (Number(r.admin_override_stop ?? 0) === 1) return false
      const matchesActor = !actor
        || actor === workerActorId
        || actor === `worker:${woId}:${workerSuffix}`
        || actor === `sim:worker:${woId}:${workerSuffix}`
      if (!matchesActor) return false
      const remoteRound = typeof r.round_no === 'number' && Number.isFinite(r.round_no) ? Math.trunc(r.round_no) : undefined
      if (lastRoundNo !== undefined && remoteRound !== undefined && remoteRound <= lastRoundNo) return false
      if (platformBug && !String(r.started_by ?? '').trim().startsWith('human:')) return false
      return true
    })
    if (!eligible.length) return
    eligible.sort((a, b) => {
      const ra = typeof a.round_no === 'number' ? a.round_no : 0
      const rb = typeof b.round_no === 'number' ? b.round_no : 0
      if (rb !== ra) return rb - ra
      const aUnacked = a.executor_acked_at == null ? 1 : 0
      const bUnacked = b.executor_acked_at == null ? 1 : 0
      return bUnacked - aUnacked
    })
    const restartedRun = eligible[0]!
    const newRunId = String(restartedRun.run_id ?? '').trim()
    const restartKey = `${woId}|${newRunId}`
    if (this.ignoredRestartRuns.has(restartKey)) return
    await this.handleControlEvent({
      seqId: 0,
      event: 'agent.worker_restart_requested',
      hubInstanceId: '',
      envScope: this.envScope(),
      runId: newRunId,
      workOrderId: woId,
      commandId: '',
      action: 'restart',
      actorId: workerActorId,
      instanceId: String(restartedRun.instance_id ?? '').trim() || undefined,
      divisionVersion: typeof restartedRun.division_version === 'number' ? restartedRun.division_version : undefined,
      data: {
        ...restartedRun,
        prev_run_id: stoppedRunId,
        worker_suffix: workerSuffix,
        run_id: newRunId,
        restarted_by: String(restartedRun.started_by ?? restartedRun.restarted_by ?? 'engineer'),
        issue_title: String(wo.issue_title ?? woId),
        ...(wo.folder_key ? { folder_key: wo.folder_key } : {}),
      },
    }, signal)
  }

  /**
   * Lightweight incremental work-order message & hold catch-up for ONE Worker instance.
   * Sends lightweight section flags (`include_files/events/checklist/plan/merged/runs=false`, `lite=true`)
   * plus `since_revision` so unchanged orders return M's ~450 B `unchanged=true` fast path.
   */
  async syncWorkOrderMessagesAndHold(
    lease: PersistedWorkerLease,
    signal?: AbortSignal,
  ): Promise<number> {
    const instKey = leaseKeyOf(lease)
    const { woId, ticketId, workerActorId } = lease
    if (!lease.workerToken || !ticketId) return 0

    let detail: Record<string, unknown>
    try {
      const lastSeq = this.lastSeqOf(instKey, woId)
      const freshBefore = this.host.leases.getByInstanceKey(instKey) ?? lease
      const lastBizRev = typeof freshBefore.lastBusinessRevision === 'number' && Number.isFinite(freshBefore.lastBusinessRevision)
        ? freshBefore.lastBusinessRevision
        : undefined
      detail = await this.host.leases.clientForInstance(instKey).getWorkOrder(
        woId,
        {
          after_seq: lastSeq,
          include_messages: true,
          include_files: false,
          include_events: false,
          include_checklist: false,
          include_plan: false,
          include_merged: false,
          include_runs: false,
          lite: true,
          ...(lastBizRev !== undefined ? { since_revision: lastBizRev } : {}),
        },
        signal,
      )
    } catch (error) {
      if (error instanceof OpsApiError && error.status === 404) {
        this.markOrderClosed(woId, lease.envScope ?? this.envScope())
        this.initialWorkerSynced.add(instKey)
        this.lastWorkerFallbackSyncMs.set(instKey, this.nowTimestampMs())
        return 0
      }
      if (error instanceof OpsApiError && (error.status === 401 || error.status === 403)) {
        return 0
      }
      throw error
    }

    this.initialWorkerSynced.add(instKey)
    this.lastWorkerFallbackSyncMs.set(instKey, this.nowTimestampMs())

    const wo = (detail.work_order && typeof detail.work_order === 'object' ? detail.work_order : detail) as Record<string, unknown>
    const remoteBizRev = Number(wo.business_revision ?? detail.business_revision)
    if (Number.isFinite(remoteBizRev) && remoteBizRev >= 0) {
      const revInt = Math.trunc(remoteBizRev)
      const currentLease = this.host.leases.getByInstanceKey(instKey)
      if (currentLease && currentLease.lastBusinessRevision !== revInt) {
        this.host.leases.updateControlStateByKey(instKey, { lastBusinessRevision: revInt })
      }
    }
    if (isTerminalWorkOrderState(wo)) {
      this.markOrderClosed(woId, lease.envScope ?? this.envScope())
    }

    const hold = wo.active_hold && typeof wo.active_hold === 'object' ? (wo.active_hold as Record<string, unknown>) : null
    if (hold && String(hold.status ?? '').toLowerCase() === 'active') {
      const holdSig = String(hold.hold_id ?? hold.updated_at ?? hold.reason ?? 'active')
      this.activeHolds.set(instKey, holdSig)
      if (!this.host.isTurnRunning(ticketId)) {
        await this.checkpointNegotiatedHoldIfIdle(instKey, woId, ticketId, holdSig, signal)
      }
    } else if (!(wo.unchanged === true && !('active_hold' in wo))) {
      this.activeHolds.delete(instKey)
    }

    if (wo.unchanged === true || detail.unchanged === true) {
      const latestSeq = Number(wo.latest_message_seq ?? detail.latest_message_seq ?? 0)
      if (Number.isFinite(latestSeq) && latestSeq > this.lastSeqOf(instKey, woId)) {
        this.setLastSeq(instKey, woId, Math.trunc(latestSeq))
      }
      return 0
    }

    const rawMessages = Array.isArray(wo.messages)
      ? (wo.messages as Array<Record<string, unknown>>)
      : Array.isArray(detail.messages)
        ? (detail.messages as Array<Record<string, unknown>>)
        : []
    const hasSiblings = this.host.leases.listByWo(woId, this.envScope()).filter(r => r.status === 'active' || r.status === 'paused').length > 1

    const deliveredFromPoll = await this.withInstanceLock(instKey, async () => {
      const freshLease = this.host.leases.getByInstanceKey(instKey)
      const effectiveWorkerId = freshLease?.workerActorId || workerActorId
      const canonicalWorkerId = `worker:${woId}:${freshLease?.workerSuffix || lease.workerSuffix || 'W1'}`
      const canTrigger = Boolean(
        freshLease
        && freshLease.status === 'active'
        && freshLease.workerRole === 'worker'
        && freshLease.bindingStatus !== 'pending_binding'
        && !freshLease.adminOverrideStopped
        && !freshLease.removedFromOrder,
      )
      // Strict Criterion 03: paused / stopped / revoked Workers MUST NOT be woken by polled messages!
      if (!canTrigger || !freshLease) return 0
      let maxSeq = this.lastSeqOf(instKey, woId)
      let deliveredCount = 0
      for (const msg of rawMessages) {
        const seq = Number(msg.seq ?? 0)
        if (!Number.isFinite(seq) || seq <= maxSeq) continue
        const senderId = String(msg.sender_actor_id ?? msg.sender_id ?? '').trim()
        const senderType = String(msg.sender_type ?? '').trim().toLowerCase()
        const rawText = String(msg.text ?? msg.content ?? '').trim()
        const hasAttachments = Array.isArray(msg.attachments) && msg.attachments.length > 0
        const text = rawText || (hasAttachments ? '[附图消息，请查看共享区最新附件]' : '')

        const isFromThisWorker = Boolean(
          senderId
          && (
            senderId.toLowerCase() === effectiveWorkerId.toLowerCase()
            || senderId.toLowerCase() === canonicalWorkerId.toLowerCase()
            || senderId.toLowerCase() === `sim:${canonicalWorkerId}`.toLowerCase()
          ),
        )
        if (isFromThisWorker) {
          maxSeq = seq
          continue
        }

        if (!text || senderType === 'bot' || senderType === 'system' || senderId === 'bot:resolver' || senderId.startsWith(`worker:${woId}:`)) {
          maxSeq = seq
          continue
        }
        // Approval card text & notes MUST NEVER directly start execution (U2-to-D §2, D03)
        if (isApprovalCardMessage(msg)) {
          maxSeq = seq
          continue
        }
        const msgReqId = String(msg.request_id ?? '').trim()
        if (msgReqId && this.workerMcp.hasProcessedApproval(instKey, msgReqId)) {
          maxSeq = seq
          continue
        }
        const mentions = parseMessageMentions(msg)
        const isMentionedMe = isMentionTargetingLease(mentions, woId, freshLease, hasSiblings)
          || (mentions.length === 0 && isFallbackTextMention(text, freshLease, hasSiblings))
        if (!isMentionedMe) {
          maxSeq = seq
          continue
        }

        const senderName = String(msg.sender_name ?? senderId ?? '用户').trim()
        const dedupKey = `${instKey}:${seq}`
        if (this.deliveredMentionKeys.has(dedupKey)) {
          maxSeq = seq
          continue
        }
        // P0-02: v1.1 instances MUST NEVER start/wake the model from polled chat text lacking a valid Center task_ref!
        const msgTaskRef = String(msg.task_ref ?? '').trim()
        if (freshLease.protocolMode === 'v1.1') {
          if (msgTaskRef) {
            const msgTaskRev = Number(msg.task_revision ?? msg.revision ?? 1) || 1
            await this.receiveStructuredTaskEvent(freshLease, {
              seqId: 0,
              event: 'agent.mentioned',
              eventId: String(msg.event_id ?? `poll:${woId}:${seq}`),
              hubInstanceId: '',
              envScope: this.envScope(),
              runId: freshLease.runId,
              workOrderId: woId,
              commandId: '',
              action: 'mentioned',
              actorId: freshLease.workerActorId,
              instanceId: freshLease.instanceId,
              taskRef: msgTaskRef,
              taskRevision: msgTaskRev,
              triggerReason: String(msg.trigger_reason ?? 'direct_mention'),
              data: msg,
            }, { signal })
            this.deliveredMentionKeys.add(dedupKey)
            deliveredCount++
          }
          maxSeq = seq
          continue
        }

        const trig = this.buildTrigger(
          key('ops', 'mention', instKey, String(seq)),
          woId,
          senderId || senderName,
          true,
          buildMentionTriggerPrompt(senderName, senderType, seq, text),
          String(msg.created_at ?? new Date().toISOString()),
          { seq, senderType, senderName, mentioned: true, instanceKey: instKey },
        )
        const ticket = this.host.store.tickets.get(ticketId)
        if (ticket && (liveTicket(ticket) || ticket.ended?.by !== 'human')) {
          this.deliveredMentionKeys.add(dedupKey)
          this.recordLeaseTriggerAttribution(instKey, extractTriggerAttributionFromMessage(msg, {
            triggerActorId: senderId,
            triggerActorName: senderName,
            triggerActorType: senderType,
          }))
          this.host.clearDesktopEscPause?.(ticketId)
          this.host.engine.deliverDirect(ticketId, trig, 'mention_only')
          deliveredCount++
          maxSeq = seq
          this.host.logger?.info('[ops-poll] Woke %s (%s) on @mention seq=%d from %s', woId, effectiveWorkerId, seq, senderName)
        } else {
          this.host.logger?.warn('[ops-poll] Could not wake %s on @mention seq=%d (ticket=%s endedBy=%s)', woId, seq, ticket ? ticket.id : 'missing', ticket?.ended?.by ?? 'none')
          maxSeq = seq
        }
      }
      if (maxSeq > this.lastSeqOf(instKey, woId)) {
        this.setLastSeq(instKey, woId, maxSeq)
      }
      if (deliveredCount > 0) {
        await this.sendHeartbeatByKey(instKey, '收到 @ 指令，正在读取最新上下文并响应', 'DSH-Worker', woId, signal, {
          activityState: 'working',
          waitingFor: '',
        })
      }
      return deliveredCount
    })
    return deliveredFromPoll
  }

  /**
   * Emergency intervention handler triggered when an on-site operator physically presses `ESC` on
   * the D host keyboard while a Worker holds the exclusive desktop workstation lock.
   * Immediately halts the active turn, seals any open claimed Center task so the queue never
   * deadlocks, updates live sidebar status, and posts a plain-language pause confirmation into chat.
   */
  async handleDesktopEscIntervene(
    ticketId: string,
    workOrderId: string,
    signal?: AbortSignal,
  ): Promise<{ intervened: boolean; workOrderId: string; sealedTask?: boolean; notifiedChat?: boolean }> {
    this.turnProgress.delete(ticketId)
    this.host.liveStream?.recordNotice(ticketId, {
      level: 'warn',
      code: 'operator_esc_intervene',
      message: '管理员在云端按下 ESC 紧急介入暂停，已停止云端桌面操作并释放键鼠与桌面工位',
    })
    await this.host.haltWorkerTurn(ticketId, 'operator_esc_intervene').catch(() => {})
    const lease = this.host.leases.getByTicket(ticketId)
    const woId = lease?.woId || workOrderId
    if (!lease || !woId) {
      return { intervened: true, workOrderId: woId || ticketId }
    }
    const instKey = leaseKeyOf(lease)
    let sealedTask = false
    let notifiedChat = false
    await this.withInstanceLock(instKey, async () => {
      this.workerMcp.invalidateInstance(instKey)
      const fresh = this.host.leases.getByInstanceKey(instKey) ?? lease
      if (fresh.activeTaskRef && fresh.protocolMode === 'v1.1' && isLeaseBindingReady(fresh)) {
        try {
          await this.workerMcp.finishTask(instKey, {
            taskRef: fresh.activeTaskRef,
            taskRevision: fresh.activeTaskRevision ?? 1,
            outcome: 'done',
            summary: '管理员在云端按下 ESC 紧急介入暂停，已立即停止云端桌面操作并释放键鼠与桌面工位，等待人工确认后继续。',
            signal,
          })
          sealedTask = true
        } catch (err) {
          this.host.logger?.warn('[ops-esc] Failed to finish open task %s on %s: %s', fresh.activeTaskRef, instKey, String(err))
        }
      }
      await this.flushTokenUsageForInstance(instKey, signal).catch(() => {})
      await this.sendHeartbeatByKey(
        instKey,
        '现场已按 ESC 人工介入暂停，已释放桌面与键鼠',
        'DSH-Worker',
        woId,
        signal,
        { activityState: 'waiting_reply', waitingFor: '等待人工确认桌面后在工单内 @ 继续' },
      ).catch(() => {})
      if (fresh.workerRole !== 'kb_summary' && fresh.status !== 'stopped' && fresh.status !== 'revoked') {
        try {
          const reqId = key('esc-intervene', instKey, String(this.host.nowMs ? this.host.nowMs() : Date.now()))
          await this.host.leases.clientForInstance(instKey).postMessage(
            woId,
            '⏸️ **已响应云端人工 ESC 介入暂停**\n\n管理员已在云端按下 `ESC` 键，我已立刻停止当前云端桌面操作，并释放了鼠标、键盘与云端桌面工位，目前已暂停待命。\n\n请先确认云端电脑当前画面；准备好让我继续时，直接在工单里 `@` 我即可。',
            reqId,
            signal,
          )
          notifiedChat = true
        } catch (err) {
          this.host.logger?.warn('[ops-esc] Failed to post ESC pause notice for %s: %s', woId, String(err))
        }
      }
    })
    return { intervened: true, workOrderId: woId, sealedTask, notifiedChat }
  }

  /**
   * Invoked by `DshExecutor` whenever a Worker session naturally transitions to `idle`.
   * Bound strictly to `ticketId -> instanceKey` so sibling Workers never interfere.
   */
  async handleWorkerIdle(ticketId: string, signal?: AbortSignal): Promise<void> {
    this.turnProgress.delete(ticketId)
    const lease = this.host.leases.getByTicket(ticketId)
    const woId = lease?.woId ?? this.host.leases.woIdFor(ticketId)
    if (!woId) return
    const instKey = lease ? leaseKeyOf(lease) : woId
    await this.withInstanceLock(instKey, async () => {
      await this.flushTokenUsageForInstance(instKey, signal).catch(() => {})
      await this.flushPendingPostTurnCleanup(ticketId)
      const holdSig = this.activeHolds.get(instKey)
      if (holdSig) {
        await this.checkpointNegotiatedHoldInner(instKey, woId, ticketId, holdSig, signal)
      }
      const fresh = this.host.leases.getByTicket(ticketId)
      if (fresh && !this.host.isTurnRunning(ticketId)) {
        this.host.leases.consumeFallbackReplyGrant(leaseKeyOf(fresh))
      }
      if (fresh && fresh.workerRole === 'worker' && fresh.status === 'active' && !this.host.isTurnRunning(ticketId)) {
        const freshKey = leaseKeyOf(fresh)
        // Protection 1 (P0): Auto-seal orphaned `claimed` task when turn ended naturally without calling `ops_finish_task`
        if (fresh.protocolMode === 'v1.1' && isLeaseBindingReady(fresh)) {
          await this.reconcileIdleClaimedTaskUnlocked(freshKey, { signal })
        }
        if (this.host.isDesktopPausedByEsc?.(ticketId)) {
          return
        }
        const afterGuard = this.host.leases.getByTicket(ticketId) ?? fresh
        // R2-05 / 21-01: If any inbox tasks waited while this instance was busy, process next pending task now
        if (afterGuard.status === 'active' && afterGuard.protocolMode === 'v1.1' && isLeaseBindingReady(afterGuard)) {
          const started = await this.processPendingInboxTasksUnlocked(leaseKeyOf(afterGuard), signal).catch(() => 0)
          if (started > 0) return
        }
        const latestLease = this.host.leases.getByTicket(ticketId) ?? afterGuard
        if (latestLease.status === 'active' && !this.host.isTurnRunning(ticketId)) {
          const idle = resolveIdleHeartbeatActivity(this.host.store.tickets.get(ticketId), latestLease)
          await this.sendHeartbeatByKey(leaseKeyOf(latestLease), idle.actionText, 'DSH-Worker', woId, signal, {
            activityState: idle.activityState,
            waitingFor: idle.waitingFor,
          })
        }
      }
    })
  }

  private async checkpointNegotiatedHoldIfIdle(
    instanceKey: string,
    woId: string,
    ticketId: string,
    holdSig: string,
    signal?: AbortSignal,
  ): Promise<void> {
    await this.withInstanceLock(instanceKey, async () => {
      if (this.host.isTurnRunning(ticketId)) return
      await this.checkpointNegotiatedHoldInner(instanceKey, woId, ticketId, holdSig, signal)
    })
  }

  private async checkpointNegotiatedHoldInner(
    instanceKey: string,
    woId: string,
    ticketId: string,
    holdSig: string,
    signal?: AbortSignal,
  ): Promise<void> {
    const lastCheckpointed = this.host.store.get(KV.ops.holdCheckpointedByInstance(instanceKey))
      ?? (this.host.leases.listByWo(woId, this.envScope()).length <= 1
        ? this.host.store.get(KV.ops.holdCheckpointedByWo(woId))
        : undefined)
    if (lastCheckpointed === holdSig) return
    await this.host.killResidualJobs(ticketId)
    const lease = this.host.leases.getByInstanceKey(instanceKey) ?? this.host.leases.getByTicket(ticketId)
    await this.host.archiver.archive(woId, 'hold', {
      sessionId: this.resolveSessionIdForTicket(ticketId),
      ticketId,
      instanceKey,
      contextSummary: `工单进入协商挂起（${holdSig}），本轮分析结束后自动存盘真实上下文并释放并发槽位`,
      seqRanges: this.seqRangesForLease(lease),
      signal,
    })
    this.host.store.set(KV.ops.holdCheckpointedByInstance(instanceKey), holdSig)
    if (this.host.leases.listByWo(woId, this.envScope()).length <= 1) {
      this.host.store.set(KV.ops.holdCheckpointedByWo(woId), holdSig)
    }
  }

  /**
   * Polls `/v3/agent/control-state` independently for EACH active leased Worker instance.
   */
  async pollActiveLeaseControls(signal?: AbortSignal): Promise<void> {
    for (const lease of this.host.leases.listActive(this.envScope())) {
      if (lease.workerRole === 'kb_summary') continue
      await this.pollSingleLeaseControl(lease, signal)
    }
  }

  private async pollSingleLeaseControl(
    lease: PersistedWorkerLease,
    signal?: AbortSignal,
  ): Promise<void> {
    if (!lease.workerToken) return
    const instKey = leaseKeyOf(lease)
    let state: Awaited<ReturnType<OpsApiClient['getControlState']>>
    try {
      state = await this.host.leases.clientForInstance(instKey).getControlState(signal)
    } catch (error) {
      if (error instanceof OpsApiError && error.status === 401) {
        this.host.leases.updateControlStateByKey(instKey, { status: 'revoked', workerToken: '' })
        this.workerMcp.terminateInstance(instKey)
        if (lease.ticketId) {
          await this.host.haltWorkerTurn(lease.ticketId, 'lease_revoked').catch(() => {})
          const ticket = this.host.store.tickets.get(lease.ticketId)
          if (ticket && liveTicket(ticket)) this.host.engine.stopTicket(lease.ticketId, 'lease_revoked')
        }
      } else if (error instanceof OpsApiError && error.status === 403 && (error.code === 'agent_membership_revoked' || error.code === 'agent_must_reinvite')) {
        this.host.leases.updateControlStateByKey(instKey, { status: 'revoked', removedFromOrder: true, workerToken: '' })
        this.workerMcp.terminateInstance(instKey)
        if (lease.ticketId) {
          await this.host.haltWorkerTurn(lease.ticketId, 'member_removed_from_order').catch(() => {})
          const ticket = this.host.store.tickets.get(lease.ticketId)
          if (ticket && liveTicket(ticket)) this.host.engine.stopTicket(lease.ticketId, 'member_removed_from_order')
        }
      }
      return
    }

    let handledPauseCmd = false
    let handledStopCmd = false
    for (const cmd of state.pending_commands ?? []) {
      const cmdId = String(cmd.command_id ?? '').trim()
      const cmdType = String(cmd.command ?? cmd.command_type ?? cmd.action ?? '').trim().toLowerCase()
      if (!cmdId || this.isCommandAcked(instKey, cmdId) || this.inFlightCommands.has(cmdId)) continue
      const evName = cmdType === 'stop' ? 'agent.stop' : cmdType === 'pause' ? 'agent.pause' : `agent.${cmdType}`
      if (evName === 'agent.pause') handledPauseCmd = true
      if (evName === 'agent.stop') handledStopCmd = true
      await this.handleControlEvent({
        seqId: 0,
        event: evName,
        hubInstanceId: String(state.hub_instance_id ?? ''),
        envScope: String(state.env_scope ?? this.envScope()),
        runId: String(cmd.run_id ?? lease.runId),
        workOrderId: String(cmd.work_order_id ?? lease.woId),
        commandId: cmdId,
        action: cmdType,
        actorId: lease.workerActorId,
        instanceId: lease.instanceId,
        divisionVersion: typeof cmd.division_version === 'number' ? cmd.division_version : lease.divisionVersion,
        data: cmd,
      }, signal)
    }

    if (handledPauseCmd || handledStopCmd) return

    const freshLease = this.host.leases.getByInstanceKey(instKey) ?? lease
    const matchingRun = (state.runs ?? []).find(
      r => (freshLease.instanceId && String(r.instance_id ?? '') === freshLease.instanceId)
        || (freshLease.runId && String(r.run_id ?? '') === freshLease.runId),
    )
    if (!matchingRun) return

    const remoteDiv = Number(matchingRun.division_version ?? freshLease.divisionVersion)
    const remoteStatus = String(matchingRun.status ?? '').toLowerCase()
    const isRemoteActive = remoteStatus === 'running' || remoteStatus === 'active'
    const adminOverride = Number(matchingRun.admin_override_stop ?? 0) === 1
    const remoteRunRev = typeof matchingRun.run_revision === 'number' ? Math.trunc(matchingRun.run_revision) : undefined
    const remoteBindingRev = typeof matchingRun.binding_revision === 'number' ? Math.trunc(matchingRun.binding_revision) : undefined

    if ((adminOverride || matchingRun.stopped === true) && freshLease.status !== 'stopped') {
      await this.handleControlEvent({
        seqId: 0,
        event: 'agent.stop',
        hubInstanceId: String(state.hub_instance_id ?? ''),
        envScope: String(state.env_scope ?? this.envScope()),
        runId: freshLease.runId,
        workOrderId: freshLease.woId,
        commandId: '',
        action: 'stop',
        actorId: freshLease.workerActorId,
        instanceId: freshLease.instanceId,
        runRevision: remoteRunRev,
        data: { ...matchingRun, is_admin_override: true, offline_converged: remoteStatus === 'stopped' },
      }, signal)
      return
    }
    if ((remoteStatus === 'stopped' || remoteStatus === 'revoked') && freshLease.status !== 'stopped' && freshLease.status !== 'revoked') {
      await this.handleControlEvent({
        seqId: 0,
        event: 'agent.stop',
        hubInstanceId: String(state.hub_instance_id ?? ''),
        envScope: String(state.env_scope ?? this.envScope()),
        runId: freshLease.runId,
        workOrderId: freshLease.woId,
        commandId: '',
        action: 'stop',
        actorId: freshLease.workerActorId,
        instanceId: freshLease.instanceId,
        runRevision: remoteRunRev,
        data: { ...matchingRun, offline_converged: true },
      }, signal)
      return
    }
    if (remoteStatus === 'completed' && freshLease.status !== 'completed') {
      this.host.leases.markCompletedByKey(instKey)
      this.workerMcp.terminateInstance(instKey)
      return
    }
    if (!handledStopCmd && (remoteStatus === 'stop_requested' || remoteStatus === 'stop_unconfirmed') && freshLease.status !== 'stopped') {
      await this.handleControlEvent({
        seqId: 0,
        event: 'agent.stop',
        hubInstanceId: String(state.hub_instance_id ?? ''),
        envScope: String(state.env_scope ?? this.envScope()),
        runId: freshLease.runId,
        workOrderId: freshLease.woId,
        commandId: '',
        action: 'stop',
        actorId: freshLease.workerActorId,
        instanceId: freshLease.instanceId,
        runRevision: remoteRunRev,
        data: matchingRun,
      }, signal)
      return
    }
    if (!handledPauseCmd && (matchingRun.paused === true || remoteStatus === 'pause_requested' || remoteStatus === 'pause_unconfirmed' || remoteStatus === 'paused') && freshLease.status !== 'paused') {
      await this.handleControlEvent({
        seqId: 0,
        event: 'agent.pause',
        hubInstanceId: String(state.hub_instance_id ?? ''),
        envScope: String(state.env_scope ?? this.envScope()),
        runId: freshLease.runId,
        workOrderId: freshLease.woId,
        commandId: '',
        action: 'pause',
        actorId: freshLease.workerActorId,
        instanceId: freshLease.instanceId,
        runRevision: remoteRunRev,
        data: matchingRun,
      }, signal)
      return
    }

    const resumedFromPause = isRemoteActive && matchingRun.paused !== true && matchingRun.stopped !== true && freshLease.status === 'paused' && remoteDiv >= freshLease.divisionVersion
    const liveDivisionBump = isRemoteActive && matchingRun.paused !== true && matchingRun.stopped !== true && remoteDiv > freshLease.divisionVersion
    if (resumedFromPause || liveDivisionBump) {
      await this.handleControlEvent({
        seqId: 0,
        // R2-06: For v1.1 instances, polling resume uses `work.resumed` (zero model wake without Center task);
        // `agent.division_confirmed` also routes to the same v1.1 standby handler when protocolMode === 'v1.1'.
        event: freshLease.protocolMode === 'v1.1' ? 'work.resumed' : 'agent.division_confirmed',
        hubInstanceId: String(state.hub_instance_id ?? ''),
        envScope: String(state.env_scope ?? this.envScope()),
        runId: freshLease.runId,
        workOrderId: freshLease.woId,
        commandId: '',
        action: freshLease.protocolMode === 'v1.1' ? 'resume' : 'division_confirmed',
        actorId: freshLease.workerActorId,
        instanceId: freshLease.instanceId,
        bindingRevision: remoteBindingRev,
        runRevision: remoteRunRev,
        divisionVersion: remoteDiv,
        data: matchingRun,
      }, signal)
    }

    if (freshLease.protocolMode === 'v1.1' && ('hold_revision' in matchingRun || 'current_hold' in matchingRun)) {
      await this.reconcileInstanceMachineHold(instKey, signal, matchingRun).catch(() => {})
    }
  }

  /**
   * Stage 1 of 3-stage v1.1/v1.2 task intake (`inbox` -> `claimed` -> `dispatched`) (21-01 / 21-03 / Step 5 & 6):
   * - Durably persists EVERY ready notification carrying `task_ref` into `KV.ops.taskInboxByInstance` FIRST
   *   (including while paused or busy — waiting without claiming or starting the model).
   * - Strictly NEVER proxy-seals another active task when an approval decision arrives early (removed `early_decision`).
   * - Never calls `claim_task` or starts a model if workspace is not ready, binding is not bound, lease is paused, or busy!
   */
  private async receiveStructuredTaskEvent(
    lease: PersistedWorkerLease,
    ev: ControlEventEnvelope,
    opts: { deferProcess?: boolean; signal?: AbortSignal } = {},
  ): Promise<boolean> {
    const instKey = leaseKeyOf(lease)
    const woId = lease.woId
    const taskRef = ev.taskRef || String(ev.data.task_ref ?? '').trim()
    const taskRev = ev.taskRevision ?? (Number(ev.data.revision ?? ev.data.task_revision ?? 1) || 1)
    const triggerReason = (
      ev.triggerReason
      || String(ev.data.trigger_reason ?? (ev.event === 'software_job_finished' ? 'software_job_finished' : 'direct_mention'))
    ).trim()
    const eventId = ev.eventId || String(ev.data.event_id ?? (ev.seqId > 0 ? `sse:${ev.seqId}` : `task:${taskRef}:${taskRev}`))

    if (!taskRef) return false
    if (lease.workerRole !== 'worker' || lease.adminOverrideStopped || lease.removedFromOrder) return false
    if (lease.status === 'stopped' || lease.status === 'revoked' || lease.status === 'completed') return false
    if (!isLeaseBindingReady(lease)) {
      this.host.logger?.warn('[ops-v11] Holding structured task %s: instance %s binding not ready (%s)', taskRef, instKey, lease.centerBindStatus ?? lease.bindingStatus ?? 'pending_bind')
      this.bufferEarlyTaskEvent(ev, lease.envScope ?? this.envScope(), woId)
      return true
    }
    if (ev.instanceId && lease.instanceId && ev.instanceId !== lease.instanceId) return false
    if (ev.runId && lease.runId && ev.runId !== lease.runId) return false

    const requestId = ev.machineAuth?.request_id || String(ev.data.source_request_id ?? ev.data.request_id ?? '').trim() || undefined
    const sourceRequestId = String(ev.data.source_request_id ?? '').trim() || requestId
    const decisionRaw = String(ev.machineAuth?.decision ?? (triggerReason === 'machine_auth_approved' ? 'approved' : triggerReason === 'machine_auth_rejected' ? 'rejected' : '')).trim().toLowerCase()
    const decision = decisionRaw === 'approved' || decisionRaw === 'rejected' ? decisionRaw : undefined
    const isApprovalEvent = triggerReason === 'machine_auth_approved' || triggerReason === 'machine_auth_rejected'

    if (isApprovalEvent) {
      if (lease.pendingApprovalRequestId && requestId && lease.pendingApprovalRequestId !== requestId) {
        this.host.logger?.warn(
          '[ops-v11] Ignored mismatched approval request_id=%s (expected %s) on %s',
          requestId,
          lease.pendingApprovalRequestId,
          instKey,
        )
        return false
      }
      if (lease.pendingApprovalTaskRef && ev.parentTaskRef && lease.pendingApprovalTaskRef !== ev.parentTaskRef) {
        this.host.logger?.warn(
          '[ops-v11] Ignored mismatched approval parent_task_ref=%s (expected %s) on %s',
          ev.parentTaskRef,
          lease.pendingApprovalTaskRef,
          instKey,
        )
        return false
      }
    }

    const triggerMessageId = ev.triggerMessageId || String(ev.data.message_id ?? ev.data.trigger_message_id ?? ev.data.msg_id ?? '').trim() || undefined
    const senderId = String(ev.data.sender_id ?? ev.data.sender_actor_id ?? '').trim() || undefined
    const senderName = String(ev.data.sender_name ?? ev.data.sender_id ?? '').trim() || undefined
    const senderType = String(ev.data.sender_type ?? '').trim() || undefined
    const text = String(ev.data.text ?? ev.data.content ?? '').trim() || undefined
    const seq = Number(ev.data.seq ?? 0)
    const createdAt = ev.createdAt || String(ev.data.created_at ?? '').trim() || undefined
    const wakeupGuidance = sanitizeWakeupGuidance(ev.wakeupGuidance ?? ev.data.wakeup_guidance)
    const softwareJob = extractSoftwareJobMeta(ev.softwareJob ?? ev.data.software_job)

    // 1. Step 5: ALWAYS durably persist into local task inbox & dedup BEFORE channel cursor advances
    //    (including while paused or busy — waiting without starting model!)
    const enq = this.workerMcp.enqueueTaskEvent(instKey, {
      eventId,
      deliveryId: ev.deliveryId,
      deliverySeq: ev.deliverySeq,
      taskRef,
      taskRevision: taskRev,
      triggerReason,
      actorId: lease.workerActorId,
      instanceId: lease.instanceId!,
      runId: lease.runId,
      workOrderId: woId,
      parentTaskRef: ev.parentTaskRef,
      sourceRequestId,
      requestId,
      decision,
      holdId: ev.holdId,
      holdRevision: ev.holdRevision,
      decisionNote: ev.machineAuth?.note,
      machineAuth: ev.machineAuth ? (ev.machineAuth as unknown as Record<string, unknown>) : undefined,
      ...(wakeupGuidance ? { wakeupGuidance } : {}),
      ...(softwareJob ? { softwareJob } : {}),
      senderId,
      senderName,
      senderType,
      text,
      seq: Number.isFinite(seq) && seq > 0 ? seq : undefined,
      triggerMessageId,
      createdAt,
      bindingRevision: ev.bindingRevision,
      runRevision: ev.runRevision,
      leaseRevision: ev.leaseRevision,
    })

    if (enq.duplicate && !enq.recoverablePending) return false

    // Step 6: Early approval NEVER proxy-seals another active task — if paused or busy with another claimed task,
    // the newly persisted item simply waits in inbox until active & ready!
    if (!opts.deferProcess && lease.status === 'active') {
      await this.processPendingInboxTasksUnlocked(instKey, opts.signal)
    }
    return enq.enqueued || Boolean(enq.recoverablePending)
  }

  /**
   * Stage 2 & 3 of 3-stage v1.1/v1.2 task intake (`inbox` -> `claimed` -> `dispatched`) (21-01 / 21-05 / 21-07 Step 5).
   * Public locked wrapper safe to call from reconnect, sync, workspace-ready, or tests.
   */
  async processPendingInboxTasks(instanceKey: string, signal?: AbortSignal): Promise<number> {
    return this.withInstanceLock(instanceKey, () => this.processPendingInboxTasksUnlocked(instanceKey, signal))
  }

  private async processPendingInboxTasksUnlocked(instanceKey: string, signal?: AbortSignal): Promise<number> {
    let dispatchedCount = 0
    const skippedInPass = new Set<string>()
    let triedBusyIdleReconcile = false
    while (true) {
      let lease = this.host.leases.getByInstanceKey(instanceKey)
      if (!lease || lease.workerRole !== 'worker' || lease.status !== 'active' || !isLeaseBindingReady(lease)) {
        this.clearBusyRetry(instanceKey)
        break
      }
      if (lease.adminOverrideStopped || lease.removedFromOrder) {
        this.clearBusyRetry(instanceKey)
        break
      }

      const pending = this.workerMcp
        .listPendingInboxTasks(instanceKey)
        .filter(it => !skippedInPass.has(`${it.taskRef}:${it.taskRevision}`))
      if (pending.length === 0) {
        if (this.workerMcp.listPendingInboxTasks(instanceKey).length === 0) {
          this.clearBusyRetry(instanceKey)
        }
        break
      }

      // Drop stale inbox items from abnormal/superseded old rounds immediately so they NEVER head-of-line block waking!
      const item = pending[0]!
      if (item.runId && lease.runId && item.runId !== lease.runId) {
        this.workerMcp.updateInboxTask(instanceKey, item.taskRef, item.taskRevision, {
          state: 'expired',
          lastAttemptAt: new Date().toISOString(),
          lastError: `stale_old_run:${item.runId}`,
        })
        continue
      }

      // Step 2: Verify ACTUAL Ticket + real workspace directory on disk BEFORE calling `claim_task`!
      // Self-heal active bound instances stuck on a dead historic/human-stopped or missing Ticket (e.g. reused old W1 Ticket on new W2),
      // while keeping `workspace_dir_not_ready` deferral intact for live Tickets whose disk directory hasn't been provisioned yet (21-01).
      let ws = await this.isWorkspaceReadyForLease(lease)
      if (!ws.ready && (ws.reason === 'ticket_human_stopped' || ws.reason === 'ticket_not_created' || ws.reason === 'missing_ticket_id')) {
        await this.ensureStandbyWorkspaceForBoundLease(instanceKey, signal).catch(err => {
          this.host.logger?.warn('[ops-v11] Failed to self-heal standby workspace for %s (%s): %s', instanceKey, ws.reason, String(err))
        })
        lease = this.host.leases.getByInstanceKey(instanceKey)
        if (!lease || lease.workerRole !== 'worker' || lease.status !== 'active' || !isLeaseBindingReady(lease)) {
          break
        }
        ws = await this.isWorkspaceReadyForLease(lease)
      }
      if (!ws.ready || !ws.ticket) {
        this.host.logger?.warn('[ops-v11] Deferring %d inbox task(s) on %s: workspace not ready (%s)', pending.length, instanceKey, ws.reason ?? 'unknown')
        break
      }

      // Step 5 & 6 (21-03) + Mid-turn Steer Absorption (same work-order direct_mention -> absorb_task + nextStep steer):
      // Serialize per session while an earlier task is genuinely `claimed`, EXCEPT when a same-work-order,
      // same-instance `direct_mention` arrives while the Worker turn is actively running (and not paused/stopped/ESC-paused)
      // and the host supports `steerWorkerTurn`: atomically absorb on T and steer into `agent.inbox.nextStep`!
      const busyWithOtherClaimedTask = lease.activeTaskState === 'claimed'
        && Boolean(lease.activeTaskRef)
        && lease.activeTaskRef !== item.taskRef
      if (busyWithOtherClaimedTask) {
        const turnRunning = this.host.isTurnRunning(lease.ticketId)
        const eligibleForSteer = Boolean(
          typeof this.host.steerWorkerTurn === 'function'
          && turnRunning
          && (item.state === 'inbox' || item.state === 'queued')
          && item.triggerReason === 'direct_mention'
          && item.workOrderId === lease.woId
          && (!item.runId || item.runId === lease.runId)
          && lease.status === 'active'
          && !lease.adminOverrideStopped
          && !lease.removedFromOrder
          && !this.host.isDesktopPausedByEsc?.(lease.ticketId)
          && Boolean(lease.workerToken),
        )

        if (eligibleForSteer) {
          const intoTaskRef = lease.activeTaskRef!
          const intoTaskRev = lease.activeTaskRevision ?? 1
          const client = this.host.leases.clientForInstance(instanceKey)
          let steerHandled = false
          let fallThroughToClaim = false
          let stopLoop = false

          try {
            const absorbRes = await client.mcpAbsorbTask(
              lease.woId,
              lease.runId,
              {
                task_ref: item.taskRef,
                revision: item.taskRevision,
                into_task_ref: intoTaskRef,
                into_revision: intoTaskRev,
                reason: 'next_step_steer',
              },
              signal,
            )
            if (absorbRes.absorbed === true || String(absorbRes.state ?? '').trim().toLowerCase() === 'absorbed') {
              let steerTextContent = String(absorbRes.text ?? item.text ?? '').trim()
              let steerSender = String(item.senderName || absorbRes.sender_id || item.senderId || '工程师').trim()
              const trigMsgId = String(absorbRes.trigger_message_id ?? item.triggerMessageId ?? '').trim()

              if (!steerTextContent && trigMsgId) {
                try {
                  const msgPage = await client.listMessages(lease.woId, { limit: 10 }, signal)
                  const rawMsgs = Array.isArray(msgPage.messages)
                    ? (msgPage.messages as Array<Record<string, unknown>>)
                    : Array.isArray(msgPage.items)
                      ? (msgPage.items as Array<Record<string, unknown>>)
                      : []
                  const matched = rawMsgs.find(m => String(m.msg_id ?? m.id ?? '').trim() === trigMsgId)
                  if (matched) {
                    const mText = String(matched.text ?? matched.content ?? '').trim()
                    const mSender = String(matched.sender_name ?? matched.author_name ?? matched.sender_id ?? '').trim()
                    if (mText) steerTextContent = mText
                    if (mSender) steerSender = mSender
                  }
                } catch { /* Best-effort text hydration; steer prompt includes triggerMessageId fallback. */ }
              }

              const absorbedCount = typeof absorbRes.absorbed_count_on_target === 'number'
                ? absorbRes.absorbed_count_on_target
                : undefined
              const steerNotice = String(absorbRes.steer_notice_text ?? '').trim()
                || `已接收中途补充指令${absorbedCount ? `（第 ${absorbedCount} 条）` : ''}，将在下一步嵌入处理`
              const steerPrompt = buildMidTurnSteerPrompt({
                sender: steerSender,
                text: steerTextContent,
                taskRef: item.taskRef,
                intoTaskRef,
                ...(trigMsgId ? { triggerMessageId: trigMsgId } : {}),
                ...(absorbedCount !== undefined ? { absorbedCount } : {}),
              })
              const steerRequestId = `ops:steer:${item.taskRef}:${item.taskRevision}`

              // Deliver into `agent.inbox.nextStep` via AgentDelivery (`mode='steer'`).
              // Race-safety fallback: because T already sealed `item.taskRef` as `absorbed`, if direct steer throws
              // (e.g. session disposed at turn end), hand off durably via `deliverDirect` so ZERO messages are lost!
              try {
                await this.host.steerWorkerTurn!(lease.ticketId, steerRequestId, steerPrompt, signal)
              } catch (steerErr) {
                this.host.logger?.warn(
                  '[ops-v11] steerWorkerTurn failed after absorb_task %s -> %s on %s, falling back to durable deliverDirect: %s',
                  item.taskRef,
                  intoTaskRef,
                  instanceKey,
                  String(steerErr),
                )
                const fallbackTrig = this.buildTrigger(
                  key('ops', 'steer-fallback', instanceKey, item.taskRef, String(item.taskRevision)),
                  lease.woId,
                  item.senderId || String(absorbRes.sender_id ?? 'ops-center'),
                  true,
                  steerPrompt,
                  item.createdAt || new Date().toISOString(),
                  {
                    taskRef: item.taskRef,
                    taskRevision: item.taskRevision,
                    absorbedIntoTaskRef: intoTaskRef,
                    triggerReason: 'direct_mention',
                    eventId: item.eventId,
                    instanceKey,
                    instanceId: lease.instanceId,
                    ...(trigMsgId ? { triggerMessageId: trigMsgId } : {}),
                  },
                )
                this.host.engine.deliverDirect(lease.ticketId, fallbackTrig, 'direct_mention')
              }

              // Arm anti-STCP-only-reply guard so if the model outputs natural-language ack text and immediately
              // invokes another tool without calling `ops_reply_progress`, the host safely forwards sanitized text!
              const steerState = this.ensureTurnProgress(lease.ticketId, this.nowTimestampMs())
              if (
                steerState.pendingSteerAck
                && !steerState.pendingSteerAck.forwarded
                && !steerState.pendingSteerAck.waitForNextStep
                && steerState.pendingSteerAck.bufferedText
                && steerState.inFlightChatToolCount === 0
              ) {
                void this.flushPendingSteerFallbackReply(lease.ticketId, steerState.pendingSteerAck, signal)
              }
              steerState.steerEpoch += 1
              steerState.pendingSteerAck = {
                taskRef: item.taskRef,
                absorbedCount: absorbedCount ?? 1,
                steeredAtMs: this.nowTimestampMs(),
                bufferedText: '',
                forwarded: false,
                waitForNextStep: steerState.activeStepOpen,
              }
              if (item.seq && item.seq > this.lastSeqOf(instanceKey, lease.woId)) {
                this.setLastSeq(instanceKey, lease.woId, item.seq)
              }
              this.workerMcp.updateInboxTask(instanceKey, item.taskRef, item.taskRevision, {
                state: 'absorbed',
                dispatchedAt: new Date().toISOString(),
                executorTriggerId: steerRequestId,
                lastAttemptAt: new Date().toISOString(),
                lastError: undefined,
              })
              this.recordLeaseTriggerAttribution(instanceKey, {
                triggerActorId: String(item.senderId || absorbRes.sender_id || '').trim() || undefined,
                triggerActorName: steerSender || undefined,
                triggerActorType: String(item.senderType || absorbRes.sender_type || 'human').trim() || undefined,
                triggerMessageId: trigMsgId || undefined,
              })
              this.host.leases.resetMentionFallbackState(instanceKey, {
                lastFallbackSeq: item.seq ?? 0,
                grantReplyOnce: false,
              })
              this.clearBusyRetry(instanceKey)
              dispatchedCount++
              this.host.logger?.info(
                '[ops-v11] Absorbed & steered mid-turn @ task %s (rev=%d) into %s on %s (count=%d replay=%s)',
                item.taskRef,
                item.taskRevision,
                intoTaskRef,
                instanceKey,
                absorbedCount ?? 1,
                String(Boolean(absorbRes.idempotent_replay)),
              )
              const steerAbsorbedPayload: OpsSteerAbsorbedInfo = {
                task_ref: String(absorbRes.task_ref ?? item.taskRef),
                revision: typeof absorbRes.revision === 'number' ? absorbRes.revision : item.taskRevision,
                into_task_ref: String(absorbRes.into_task_ref ?? intoTaskRef),
                into_revision: typeof absorbRes.into_revision === 'number' ? absorbRes.into_revision : intoTaskRev,
                ...(trigMsgId ? { trigger_message_id: trigMsgId } : {}),
                ...(absorbRes.sender_type || item.senderType ? { sender_type: String(absorbRes.sender_type ?? item.senderType) } : {}),
                ...(absorbRes.sender_id || item.senderId ? { sender_id: String(absorbRes.sender_id ?? item.senderId) } : {}),
                ...(typeof absorbRes.absorbed_at === 'number' ? { absorbed_at: absorbRes.absorbed_at } : {}),
                ...(absorbedCount !== undefined ? { absorbed_count: absorbedCount } : {}),
              }
              await this.sendHeartbeatByKey(
                instanceKey,
                steerNotice,
                'DSH-Worker',
                lease.woId,
                signal,
                {
                  activityState: 'working',
                  waitingFor: '',
                  steerAbsorbed: steerAbsorbedPayload,
                },
              ).catch(() => {})
              steerHandled = true
            }
          } catch (absorbErr) {
            if (absorbErr instanceof OpsApiError) {
              const code = absorbErr.code.trim().toLowerCase()
              if (code === 'target_not_claimed') {
                // Race guard hit: primary task just ended on T -> seamlessly refresh local lease & fall through to normal claim_task!
                this.host.logger?.info(
                  '[ops-v11] absorb_task %s -> %s returned target_not_claimed on %s; falling back immediately to normal claim_task',
                  item.taskRef,
                  intoTaskRef,
                  instanceKey,
                )
                lease = this.host.leases.updateControlStateByKey(instanceKey, {
                  activeTaskState: 'idle',
                  activeTaskRef: undefined,
                  activeTaskRevision: undefined,
                }) ?? lease
                fallThroughToClaim = true
              } else if (code === 'cross_work_order_forbidden' || code === 'absorb_not_eligible' || code === 'stale_binding') {
                // Hard safety boundary: NEVER steer -> stay in serial inbox!
                this.host.logger?.warn(
                  '[ops-v11] absorb_task rejected (%s) for %s -> %s on %s; retaining in serial queue',
                  code,
                  item.taskRef,
                  intoTaskRef,
                  instanceKey,
                )
                stopLoop = true
              } else if (code === 'paused') {
                this.host.leases.updateControlStateByKey(instanceKey, { status: 'paused' })
                this.workerMcp.invalidateInstance(instanceKey)
                stopLoop = true
              } else if (code === 'task_expired' || absorbErr.status === 410) {
                this.workerMcp.updateInboxTask(instanceKey, item.taskRef, item.taskRevision, {
                  state: 'expired',
                  lastAttemptAt: new Date().toISOString(),
                  lastError: `${absorbErr.status} ${code}`,
                })
                steerHandled = true
              } else if (code === 'denied' || code === 'agent_membership_revoked' || code === 'agent_must_reinvite' || absorbErr.status === 403) {
                if (code === 'agent_membership_revoked' || code === 'agent_must_reinvite') {
                  this.host.leases.updateControlStateByKey(instanceKey, { status: 'revoked', removedFromOrder: true, workerToken: '' })
                  this.workerMcp.terminateInstance(instanceKey)
                }
                stopLoop = true
              } else if (code === 'version_conflict') {
                // Verify real remote task state via read-only `get_task` without duplicate steering
                try {
                  const info = await client.mcpGetTask(lease.woId, lease.runId, { task_ref: item.taskRef, revision: item.taskRevision }, signal)
                  const st = String(info.state ?? '').trim().toLowerCase()
                  if (st === 'absorbed') {
                    this.workerMcp.updateInboxTask(instanceKey, item.taskRef, item.taskRevision, { state: 'absorbed', lastAttemptAt: new Date().toISOString() })
                    steerHandled = true
                  } else if (st === 'done' || st === 'completed' || st === 'finished') {
                    this.workerMcp.updateInboxTask(instanceKey, item.taskRef, item.taskRevision, { state: 'done', lastAttemptAt: new Date().toISOString() })
                    steerHandled = true
                  } else if (st === 'failed' || st === 'expired' || st === 'cancelled' || st === 'canceled') {
                    this.workerMcp.updateInboxTask(instanceKey, item.taskRef, item.taskRevision, { state: st === 'failed' ? 'failed' : 'expired', lastAttemptAt: new Date().toISOString() })
                    steerHandled = true
                  } else {
                    stopLoop = true
                  }
                } catch {
                  stopLoop = true
                }
              } else {
                // Backward compatibility (e.g. older T without absorb_task or transient 5xx): stay serially queued safely
                this.host.logger?.warn('[ops-v11] absorb_task fallback to serial queue (%d %s): %s', absorbErr.status, code, absorbErr.rawMessage)
                stopLoop = true
              }
            } else {
              this.host.logger?.warn('[ops-v11] absorb_task transient error on %s, retaining in serial queue: %s', instanceKey, String(absorbErr))
              stopLoop = true
            }
          }

          if (steerHandled) continue
          if (stopLoop) break
          if (!fallThroughToClaim) break
        } else {
          let stillClaimedRemotely = true
          if (!turnRunning && lease.workerToken) {
            const synced = await this.syncClaimedTaskFromCenterUnlocked(instanceKey, lease, signal)
            lease = synced.lease
            stillClaimedRemotely = synced.stillClaimedRemotely
          }
          if (stillClaimedRemotely) {
            if (!turnRunning) {
              this.scheduleBusyRetry(instanceKey, signal)
            }
            break
          }
        }
      }

      // 21-03: If an approval continuation's hold was already superseded/revoked locally before claim, hold for verification (0 wakes)!
      if (
        item.triggerReason === 'machine_auth_approved'
        && item.holdId
        && item.holdRevision !== undefined
        && lease.holdRevision !== undefined
        && lease.holdRevision > item.holdRevision
        && lease.activeHold?.holdId !== item.holdId
      ) {
        this.workerMcp.updateInboxTask(instanceKey, item.taskRef, item.taskRevision, {
          state: 'pending_verification',
          unavailableReason: 'hold_revoked_before_claim',
          lastAttemptAt: new Date().toISOString(),
          lastError: 'hold_revoked_before_claim',
        })
        continue
      }

      const trigId = item.executorTriggerId || key('ops', 'task', instanceKey, item.taskRef, String(item.taskRevision))
      const expectedInputId = key('input', lease.ticketId, 'direct-trigger', trigId)
      const alreadyInTicketInputs = ws.ticket.inputs.some(
        inp => inp.kind === 'trigger' && (inp.triggerId === trigId || inp.id === expectedInputId || (item.executorTriggerId && inp.triggerId === item.executorTriggerId)),
      )
      const alreadyFannedOut = Boolean(this.host.store.triggers?.disposition(trigId)?.fanout.includes(lease.ticketId))

      // Step 5: On process recovery, check durable executor handoff record FIRST — if already received before crash,
      // finalize `dispatched` & commit pending cursor with ZERO duplicate claims or duplicate model starts!
      if (alreadyInTicketInputs || alreadyFannedOut) {
        if (item.pendingContextCursor) {
          this.workerMcp.setContextCursor(instanceKey, item.pendingContextCursor)
        }
        if (item.seq && item.seq > this.lastSeqOf(instanceKey, lease.woId)) {
          this.setLastSeq(instanceKey, lease.woId, item.seq)
        }
        this.workerMcp.updateInboxTask(instanceKey, item.taskRef, item.taskRevision, {
          state: 'dispatched',
          dispatchedAt: item.dispatchedAt ?? new Date().toISOString(),
          executorTriggerId: trigId,
          pendingContextCursor: undefined,
        })
        continue
      }

      let begun: Awaited<ReturnType<WorkerMcpSessionManager['beginTask']>>
      try {
        begun = await this.workerMcp.beginTask(instanceKey, {
          taskRef: item.taskRef,
          taskRevision: item.taskRevision,
          triggerReason: item.triggerReason,
          triggerMessageId: item.triggerMessageId,
          triggerSeq: item.seq,
          ...(item.wakeupGuidance ? { wakeupGuidance: item.wakeupGuidance } : {}),
          ...(item.softwareJob ? { softwareJob: item.softwareJob } : {}),
          forceRefreshCatalog: item.triggerReason === 'machine_auth_approved',
          signal,
        })
      } catch (error) {
        if (error instanceof OpsApiError) {
          // Step 5 & v1.2 §8: ONLY explicit `410 task_expired` (or Center authoritative terminal state) exits the queue!
          // 401 (reconnect/identity check), 403 (stop action), 409 (reconcile binding/hold/version/deferred/anchor),
          // and 429 (wait) MUST NEVER blindly mark the task `expired`!
          if (
            error.status === 410
            || error.status === 404
            || (error.status === 400 && error.code === 'invalid_parameters')
            || error.code === 'task_expired'
            || error.code === 'task_not_found'
          ) {
            const existingState = this.workerMcp.getInboxTask(instanceKey, item.taskRef, item.taskRevision)?.state
            if (existingState !== 'done' && existingState !== 'failed' && existingState !== 'absorbed') {
              this.workerMcp.updateInboxTask(instanceKey, item.taskRef, item.taskRevision, {
                state: 'expired',
                lastAttemptAt: new Date().toISOString(),
                lastError: `${error.status} ${error.code}`,
              })
            }
            this.host.logger?.warn('[ops-v11] Task %s terminal/expired (%d %s): %s', item.taskRef, error.status, error.code, error.rawMessage)
            continue
          }
          if (error.status === 409 && (error.code === 'task_deferred' || error.code === 'trigger_message_unavailable')) {
            // Already updated to `deferred` or `pending_verification` inside `beginTask` without advancing cursor
            this.host.logger?.warn('[ops-v11] Task %s awaiting verification (%s): %s', item.taskRef, error.code, error.rawMessage)
            continue
          }
          if (error.status === 403 && (error.code === 'agent_membership_revoked' || error.code === 'agent_must_reinvite')) {
            this.host.leases.updateControlStateByKey(instanceKey, { status: 'revoked', removedFromOrder: true, workerToken: '' })
            this.workerMcp.terminateInstance(instanceKey)
            break
          }
          if (error.status === 409 && (error.code === 'stale_binding' || error.code === 'stale_hold' || error.code === 'stale_catalog' || error.code === 'stale_run')) {
            this.workerMcp.invalidateInstance(instanceKey)
          }
          const errCodeLower = String(error.code ?? '').trim().toLowerCase()
          const isBusyError = (error.status === 409 || error.status === 429)
            && (errCodeLower === 'busy' || errCodeLower === 'task_busy' || errCodeLower === 'worker_busy' || errCodeLower.includes('busy'))
          this.workerMcp.updateInboxTask(instanceKey, item.taskRef, item.taskRevision, {
            lastAttemptAt: new Date().toISOString(),
            lastError: `${error.status} ${error.code}: ${error.rawMessage}`.slice(0, 300),
          })
          if (isBusyError) {
            this.host.logger?.warn('[ops-v11] Task %s hit %d %s on %s; keeping in inbox for self-heal retry', item.taskRef, error.status, error.code, instanceKey)
            if (!this.host.isTurnRunning(lease.ticketId)) {
              const latestOnBusy = this.host.leases.getByInstanceKey(instanceKey) ?? lease
              // Protection 4 (P1): First try Protection 1 fallback if a different local activeTaskRef is recorded
              if (!triedBusyIdleReconcile && latestOnBusy.activeTaskRef && latestOnBusy.activeTaskRef !== item.taskRef) {
                triedBusyIdleReconcile = true
                const guardRes = await this.reconcileIdleClaimedTaskUnlocked(instanceKey, {
                  excludeTaskRef: item.taskRef,
                  fromBusyError: true,
                  signal,
                })
                if (guardRes === 'finished_done' || guardRes === 'finished_waiting_approval') {
                  continue
                }
              }
              // Keep reporting `standby` heartbeat (never `working`) so T's server-side orphan self-heal fires cleanly
              const latestAfterBusy = this.host.leases.getByInstanceKey(instanceKey) ?? lease
              if (latestAfterBusy.status === 'active' && latestAfterBusy.activeTaskState !== 'waiting_approval') {
                await this.sendHeartbeatByKey(
                  instanceKey,
                  'DSH Worker 在线待命（等待旧任务收敛后自动恢复排队消息）',
                  'DSH-Worker',
                  latestAfterBusy.woId,
                  signal,
                  { activityState: 'standby', waitingFor: '' },
                ).catch(() => {})
              }
              this.scheduleBusyRetry(instanceKey, signal)
            }
            break
          }
          this.host.logger?.warn('[ops-v11] Task %s retained in inbox on %d %s (not expired): %s', item.taskRef, error.status, error.code, error.rawMessage)
          // Do not let a single bad/old 409 task head-of-line block newer valid tasks behind it in the same pass!
          if (!OpsWorkOrderController.isTOrgOutageError(error)) {
            skippedInPass.add(`${item.taskRef}:${item.taskRevision}`)
            continue
          }
          break
        }
        // Transient Center/network failure: keep durable `inbox`/`claimed` record for next retry!
        this.workerMcp.updateInboxTask(instanceKey, item.taskRef, item.taskRevision, {
          lastAttemptAt: new Date().toISOString(),
          lastError: error instanceof Error ? error.message : String(error),
        })
        break
      }

      if (begun.alreadyStarted) {
        if (begun.nextCursor) this.workerMcp.setContextCursor(instanceKey, begun.nextCursor)
        this.workerMcp.updateInboxTask(instanceKey, item.taskRef, item.taskRevision, {
          state: 'dispatched',
          dispatchedAt: item.dispatchedAt ?? new Date().toISOString(),
          executorTriggerId: trigId,
          pendingContextCursor: undefined,
        })
        continue
      }

      // Monotonically update control revisions from the event (never downgrade!)
      const revPatch: Parameters<WorkerLeaseManager['updateControlStateByKey']>[1] = {}
      if (item.runRevision !== undefined && (lease.runRevision === undefined || item.runRevision > lease.runRevision)) {
        revPatch.runRevision = item.runRevision
      }
      if (item.bindingRevision !== undefined && (lease.bindingRevision === undefined || item.bindingRevision > lease.bindingRevision)) {
        revPatch.bindingRevision = item.bindingRevision
      }
      if (item.leaseRevision !== undefined && (lease.leaseRevision === undefined || item.leaseRevision > lease.leaseRevision)) {
        revPatch.leaseRevision = item.leaseRevision
      }
      if (Object.keys(revPatch).length > 0) {
        this.host.leases.updateControlStateByKey(instanceKey, revPatch)
      }

      // Re-verify lease status & workspace readiness right before executor handoff;
      // if no longer ready, keep `state = 'claimed'` so it recovers cleanly without losing or advancing cursor!
      const postLease = this.host.leases.getByInstanceKey(instanceKey)
      if (!postLease || postLease.status !== 'active' || !isLeaseBindingReady(postLease) || postLease.adminOverrideStopped || postLease.removedFromOrder) {
        break
      }
      const postWs = await this.isWorkspaceReadyForLease(postLease)
      if (!postWs.ready || !postWs.ticket) {
        break
      }

      const promptText = buildStructuredTaskPrompt({
        woId: postLease.woId,
        taskRef: item.taskRef,
        taskRevision: item.taskRevision,
        triggerReason: item.triggerReason,
        parentTaskRef: begun.parentTaskRef ?? item.parentTaskRef,
        sourceRequestId: begun.sourceRequestId ?? item.sourceRequestId,
        triggerMessageId: begun.triggerMessageId ?? item.triggerMessageId,
        machineAuth: begun.machineAuth ?? item.machineAuth,
        wakeupGuidance: begun.wakeupGuidance ?? item.wakeupGuidance,
        softwareJob: begun.softwareJob ?? item.softwareJob,
        senderName: item.senderName,
        senderType: item.senderType,
        text: item.text,
        triggerMessage: begun.triggerMessage,
        deltaMessages: begun.deltaMessages,
        currentHold: begun.currentHold,
        decision: item.decision,
        requestId: item.requestId,
        decisionNote: item.decisionNote,
      })

      const trig = this.buildTrigger(
        trigId,
        postLease.woId,
        item.senderId || 'ops-center',
        true,
        promptText,
        item.createdAt || new Date().toISOString(),
        {
          taskRef: item.taskRef,
          taskRevision: item.taskRevision,
          triggerReason: item.triggerReason,
          eventId: item.eventId,
          instanceKey,
          instanceId: postLease.instanceId,
          ...(begun.parentTaskRef ?? item.parentTaskRef ? { parentTaskRef: begun.parentTaskRef ?? item.parentTaskRef } : {}),
          ...(begun.sourceRequestId ?? item.sourceRequestId ?? item.requestId ? { requestId: begun.sourceRequestId ?? item.sourceRequestId ?? item.requestId } : {}),
          ...(begun.triggerMessageId ?? item.triggerMessageId ? { triggerMessageId: begun.triggerMessageId ?? item.triggerMessageId } : {}),
          ...(item.seq ? { seq: item.seq } : {}),
        },
      )

      // Step 5: Persist stable `executorTriggerId` & `pendingContextCursor` BEFORE calling `deliverDirect`,
      // while keeping `state: 'claimed'` (NEVER mark `dispatched` or advance cursor BEFORE executor confirms receipt!)
      this.workerMcp.updateInboxTask(instanceKey, item.taskRef, item.taskRevision, {
        executorTriggerId: trigId,
        ...(begun.nextCursor ? { pendingContextCursor: begun.nextCursor } : {}),
        lastAttemptAt: new Date().toISOString(),
        lastError: undefined,
      })

      this.recordLeaseTriggerAttribution(instanceKey, extractTriggerAttributionFromMessage(begun.triggerMessage, {
        triggerActorId: item.senderId,
        triggerActorName: item.senderName,
        triggerActorType: item.senderType,
        triggerMessageId: begun.triggerMessageId ?? item.triggerMessageId,
      }))
      this.host.clearDesktopEscPause?.(postLease.ticketId)
      const deliveredTicket = this.host.engine.deliverDirect(postLease.ticketId, trig, item.triggerReason)
      const verifiedTicket = deliveredTicket ?? this.host.store.tickets.get(postLease.ticketId)
      const confirmedInTicket = Boolean(
        verifiedTicket?.inputs?.some(inp => inp.kind === 'trigger' && (inp.triggerId === trigId || inp.id === expectedInputId)),
      )
      const confirmedInDisposition = Boolean(this.host.store.triggers?.disposition(trigId)?.fanout.includes(postLease.ticketId))
      if (!confirmedInTicket && !confirmedInDisposition) {
        // Executor did NOT confirm durable receipt -> stay `claimed`, do NOT advance cursor!
        this.workerMcp.updateInboxTask(instanceKey, item.taskRef, item.taskRevision, {
          lastAttemptAt: new Date().toISOString(),
          lastError: 'executor_handoff_unconfirmed',
        })
        break
      }

      // ONLY AFTER executor durably confirmed receipt: commit `dispatched`, context cursor, and `lastSeq`!
      if (begun.nextCursor) {
        this.workerMcp.setContextCursor(instanceKey, begun.nextCursor)
      }
      if (item.seq && item.seq > this.lastSeqOf(instanceKey, postLease.woId)) {
        this.setLastSeq(instanceKey, postLease.woId, item.seq)
      }
      this.workerMcp.updateInboxTask(instanceKey, item.taskRef, item.taskRevision, {
        state: 'dispatched',
        dispatchedAt: new Date().toISOString(),
        executorTriggerId: trigId,
        pendingContextCursor: undefined,
      })
      this.host.leases.resetMentionFallbackState(instanceKey, {
        lastFallbackSeq: item.seq ?? 0,
        grantReplyOnce: false,
      })
      this.clearBusyRetry(instanceKey)
      dispatchedCount++
      this.host.logger?.info('[ops-v11] Dispatched task %s (rev=%d reason=%s) to %s (%s)', item.taskRef, item.taskRevision, item.triggerReason, postLease.woId, instanceKey)
      await this.sendHeartbeatByKey(instanceKey, `正在执行任务 ${item.taskRef} (${item.triggerReason})`, 'DSH-Worker', postLease.woId, signal, {
        activityState: 'working',
        waitingFor: '',
      })
    }
    return dispatchedCount
  }

  /**
   * Shared v1.1/v1.2 resume handler used by `work.resumed` and mapped compat events (`agent.resumed` / `agent.division_confirmed`) (21-02 / 21-03 Step 4).
   * - Monotonically updates `run_revision` & `division_version` ONLY when invariant identity matches.
   * - Drops stale catalog and restores standby eligibility WITHOUT starting the model.
   * - NEVER bulk-expires pre-pause inbox tasks whose `run_revision` is older (lagging `run_revision` only triggers Center re-verification!).
   * - Triggers a coalesced master catch-up starting from `tasks_after_id=0` after releasing the instance lock.
   */
  private async handleV11Resume(
    instKey: string,
    woId: string,
    ev: ControlEventEnvelope,
    signal?: AbortSignal,
  ): Promise<void> {
    let shouldCatchup = false
    await this.withInstanceLock(instKey, async () => {
      const lease = this.host.leases.getByInstanceKey(instKey)
      if (!lease || lease.adminOverrideStopped || lease.removedFromOrder || lease.status === 'stopped' || lease.status === 'revoked' || lease.status === 'completed') {
        return
      }
      // Verify invariant identity before updating control versions (do not blindly overwrite across replaced bindings!)
      if (
        (ev.instanceId && lease.instanceId && ev.instanceId !== lease.instanceId)
        || (ev.runId && lease.runId && ev.runId !== lease.runId)
        || (ev.bindingRevision !== undefined && lease.bindingRevision !== undefined && ev.bindingRevision !== lease.bindingRevision)
      ) {
        return
      }
      const rawDiv = ev.divisionVersion ?? (typeof ev.data.division_version === 'number' ? ev.data.division_version : undefined)
      const nextDiv = rawDiv !== undefined && Number.isFinite(rawDiv)
        ? Math.max(Math.trunc(rawDiv), lease.divisionVersion)
        : lease.divisionVersion
      const nextRunRev = ev.runRevision !== undefined
        ? Math.max(ev.runRevision, lease.runRevision ?? 0)
        : lease.runRevision

      this.workerMcp.invalidateInstance(instKey)
      this.host.leases.updateControlStateByKey(instKey, {
        status: 'active',
        divisionVersion: nextDiv,
        ...(nextRunRev !== undefined ? { runRevision: nextRunRev } : {}),
      })
      await this.sendHeartbeatByKey(instKey, `已确认恢复待命状态 (v${nextDiv})`, 'DSH-Worker', woId, signal, {
        activityState: 'standby',
        waitingFor: '',
      })
      // Step 4 (21-03): NEVER bulk-expire pre-pause inbox tasks on `run_revision` bump!
      // Instead, move any `deferred` tasks back to `inbox` so Center `get_task -> claim_task` re-verifies them.
      this.workerMcp.requeueDeferredTasks(instKey, lease.runId)
      await this.processPendingInboxTasksUnlocked(instKey, signal)
      shouldCatchup = true
    })
    if (shouldCatchup) {
      // Step 2: Merge one catch-up pass starting from `tasks_after_id=0` on explicit resume
      await this.reconcileMasterPendingTasks(signal, { fromZero: true }).catch(() => {})
    }
  }

  /** Handles normalized control & task events from master SSE, master WS, or active-lease control polling. */
  async handleControlEvent(ev: ControlEventEnvelope, signal?: AbortSignal): Promise<void> {
    if (ev.aliasConflict) {
      this.host.logger?.warn('[ops] Isolated event %s due to conflicting canonical vs legacy alias fields; triggering catch-up', ev.event)
      await this.reconcileMasterPendingTasks(signal, { fromZero: true }).catch(() => {})
      return
    }
    if (ev.envScope && ev.envScope !== this.envScope()) return

    // CM-016: Read-only roaming lifecycle events (`roam.wake` / `roam.remind` / `roam.cancel`) have NO work_order_id!
    if (ev.event === 'roam.wake') {
      await this.host.roamRunner?.handleWake(ev.data as unknown as RoamWakePayload, signal, { eventCreatedAt: ev.createdAt })
      return
    }
    if (ev.event === 'roam.remind') {
      await this.host.roamRunner?.handleRemind(
        ev.data as unknown as RoamRemindPayload,
        ev.eventId || (ev.seqId > 0 ? String(ev.seqId) : undefined),
      )
      return
    }
    if (ev.event === 'roam.cancel') {
      await this.host.roamRunner?.handleCancel(ev.data as unknown as RoamCancelPayload)
      return
    }
    // CM-017: Auto-scale 1 new idle persistent Worker when Mechanism 3 audit pool is exhausted (`worker_pool.spawn_idle`)
    if (ev.event === 'worker_pool.spawn_idle') {
      const dedupKey = ev.eventId
        || String(ev.data.request_id ?? ev.data.requested_at ?? '').trim()
        || (ev.seqId > 0 ? `seq:${ev.seqId}` : '')
      await this.handleSpawnIdleEvent(ev.data as unknown as WorkerPoolSpawnIdlePayload, signal, {
        dedupKey,
        eventCreatedAt: ev.createdAt,
      })
      return
    }

    const woId = ev.workOrderId || String(ev.data.work_order_id ?? '').trim()
    if (!woId && ev.event !== 'connected') return

    // Step 4 (v1.2 §4.1): Map legacy compatibility event names at the single entry point!
    let eventName = ev.event
    if (eventName === 'agent.resumed') {
      eventName = 'work.resumed'
    } else if (eventName === 'agent.restart') {
      eventName = 'agent.worker_restart_requested'
    } else if (eventName === 'agent.division_confirmed') {
      const probe = this.resolveTargetLease(ev)
      if (probe?.protocolMode === 'v1.1' || ev.instanceId || ev.runRevision !== undefined) {
        eventName = 'work.resumed'
      }
    }

    if (eventName === 'work.invited' || eventName === 'worker.dispatched') {
      // Per v1.2 §4.1: `work.invited` & `worker.dispatched` are non-task records and NEVER generate model input!
      return
    }

    if (eventName === 'agent.invited') {
      const title = String(ev.data.issue_title ?? woId).trim()
      const explicitTaskScope = String(ev.data.task_scope ?? '').trim()
      const explicitInitialTask = typeof ev.data.initial_task === 'boolean' ? ev.data.initial_task : false
      const workerSuffix = String(ev.data.worker_suffix ?? '').trim() || undefined

      // Backlog flood / stale replay protection: if this `agent.invited` event pre-dates a newer local closure,
      // stop/removal, or already-active lease on the same work order, skip it idempotently instead of resurrecting dead orders.
      const envScopeNow = this.envScope()
      const woLeases = this.host.leases.listByWo(woId, envScopeNow)
      const closedLease = woLeases.find(l => l.orderClosed === true)
      if (closedLease && isEventOlderThanIso(ev.createdAt, closedLease.updatedAt)) {
        this.host.logger?.info?.(
          '[ops-sse] Skipping stale agent.invited for closed work order %s (event=%s < closed=%s)',
          woId,
          ev.createdAt ?? '',
          closedLease.updatedAt,
        )
        return
      }
      const existingInviteLease = (ev.instanceId || ev.actorId || workerSuffix)
        ? this.host.leases.findInstance({
          envScope: envScopeNow,
          woId,
          instanceId: ev.instanceId || undefined,
          actorId: ev.actorId || undefined,
          workerSuffix,
          workerRole: 'worker',
        })
        : this.host.leases.get(woId)
      if (existingInviteLease && isEventOlderThanIso(ev.createdAt, existingInviteLease.updatedAt)) {
        if (
          existingInviteLease.status === 'completed'
          || existingInviteLease.status === 'stopped'
          || existingInviteLease.status === 'revoked'
          || existingInviteLease.removedFromOrder
          || existingInviteLease.adminOverrideStopped
          || existingInviteLease.status === 'active'
          || existingInviteLease.status === 'paused'
        ) {
          this.host.logger?.info?.(
            '[ops-sse] Skipping superseded historical agent.invited for %s (local status=%s updatedAt=%s > event=%s)',
            woId,
            existingInviteLease.status,
            existingInviteLease.updatedAt,
            ev.createdAt ?? '',
          )
          return
        }
      }

      try {
        await this.ensureDispatchedWorkOrder(
          woId,
          title,
          buildInitialIntakePrompt(woId, title),
          {
            actorId: String(ev.data.invited_by ?? 'engineer'),
            workerActorId: ev.actorId,
            instanceId: ev.instanceId,
            workerSuffix,
            templateId: String(ev.data.template_id ?? '').trim() || undefined,
            taskScope: explicitTaskScope,
            initialTask: explicitInitialTask,
            human: true,
            folderKey: String(ev.data.folder_key ?? '').trim() || undefined,
            reinvite: true,
            signal,
          },
        )
      } catch (error) {
        if (isTerminalControllerBacklogError(error)) {
          this.host.logger?.warn(
            '[ops-sse] Skipping unactionable agent.invited for %s (%d %s): %s',
            woId,
            error.status,
            error.code,
            error.rawMessage,
          )
          return
        }
        throw error
      }
      return
    }

    if (eventName === 'agent.mentioned' || eventName === 'software_job_finished') {
      const targetLease = this.resolveTargetLease(ev)
      if (!targetLease || !targetLease.ticketId) {
        // P0-02 / 21-01: If a structured Center task arrives BEFORE workspace/Ticket creation finishes, buffer it durably
        // BEFORE advancing the SSE cursor so both orderings (workspace-first vs SSE-first) recover cleanly!
        if (ev.taskRef) {
          const evEnv: EnvScope = ev.envScope === 'demo' ? 'demo' : this.envScope()
          this.bufferEarlyTaskEvent(ev, evEnv, woId)
        }
        return
      }
      const instKey = leaseKeyOf(targetLease)
      await this.withInstanceLock(instKey, async () => {
        const lease = this.host.leases.getByInstanceKey(instKey)
        if (!lease || !lease.ticketId) {
          if (ev.taskRef) this.bufferEarlyTaskEvent(ev, this.envScope(), woId)
          return
        }
        if (lease.workerRole !== 'worker' || lease.adminOverrideStopped || lease.removedFromOrder) return
        if (lease.status === 'stopped' || lease.status === 'revoked' || lease.status === 'completed' || !lease.workerToken) return

        const senderId = String(ev.data.sender_id ?? ev.data.sender_actor_id ?? '').trim()
        const senderType = String(ev.data.sender_type ?? '').trim().toLowerCase()
        const senderName = String(ev.data.sender_name ?? senderId ?? '用户').trim()
        const rawText = String(ev.data.text ?? ev.data.content ?? '').trim()
        const hasAttachments = Array.isArray(ev.data.attachments) && ev.data.attachments.length > 0
        const text = rawText || (hasAttachments ? '[附图消息，请查看共享区最新附件]' : '')
        const seq = Number(ev.data.seq ?? 0)
        const targetWorkerId = String(ev.targetWorkerId ?? ev.actorId ?? ev.data.target_worker_id ?? ev.data.mentioned_id ?? '').trim()
        const canonicalWorkerId = `worker:${woId}:${lease.workerSuffix || 'W1'}`
        const isHumanTargetMention = Boolean(
          text
          && !isApprovalCardMessage(ev.data)
          && senderType !== 'bot'
          && senderType !== 'system'
          && senderId !== lease.workerActorId
          && senderId !== 'bot:resolver'
          && !senderId.startsWith(`worker:${woId}:`)
          && (
            !targetWorkerId
            || targetWorkerId === 'bot:resolver'
            || targetWorkerId.toLowerCase() === lease.workerActorId.toLowerCase()
            || targetWorkerId.toLowerCase() === canonicalWorkerId.toLowerCase()
            || targetWorkerId.toLowerCase() === `sim:${canonicalWorkerId}`.toLowerCase()
          ),
        )

        // v1.1/v1.2 structured task delivery (`task_ref` present):
        // Step 5: ALWAYS durably persist into inbox BEFORE returning (when paused, waits in inbox without waking model!)
        if (ev.taskRef) {
          await this.receiveStructuredTaskEvent(lease, ev, { signal })
          return
        }

        // Criterion 03: Paused Workers MUST NEVER be woken by `@` mentions without explicit resume!
        if (lease.status !== 'active') {
          return
        }

        // P0-02: v1.1 instances MUST NEVER start/wake the model from SSE text events lacking a valid Center task_ref!
        if (lease.protocolMode === 'v1.1') {
          if (isLeaseBindingReady(lease)) {
            if (Number.isFinite(seq) && seq > this.lastSeqOf(instKey, woId)) {
              this.setLastSeq(instKey, woId, seq)
            }
          }
          return
        }

        // Legacy text-based mention path — NEVER execute approval card text or duplicate v1.1 approval decisions!
        if (isApprovalCardMessage(ev.data)) return
        const reqId = ev.machineAuth?.request_id || String(ev.data.request_id ?? '').trim()
        if (reqId && this.workerMcp.hasProcessedApproval(instKey, reqId)) return
        if (!isHumanTargetMention) return

        const prevSeq = this.lastSeqOf(instKey, woId)
        const dedupKey = seq > 0
          ? `${instKey}:${seq}`
          : `${instKey}:msg:${String(ev.eventId ?? ev.data.msg_id ?? ev.seqId ?? Date.now())}`
        if (this.deliveredMentionKeys.has(dedupKey)) return
        if (Number.isFinite(seq) && seq > 0 && seq <= prevSeq) return

        const ticket = this.host.store.tickets.get(lease.ticketId)
        if (!ticket || (!liveTicket(ticket) && ticket.ended?.by === 'human')) return

        const trig = this.buildTrigger(
          key('ops', 'mention', instKey, seq > 0 ? String(seq) : String(ev.eventId ?? ev.data.msg_id ?? ev.seqId ?? Date.now())),
          woId,
          senderId || senderName,
          true,
          buildMentionTriggerPrompt(senderName, senderType, Number.isFinite(seq) ? seq : 0, text, ev.wakeupGuidance ?? (typeof ev.data.wakeup_guidance === 'string' ? ev.data.wakeup_guidance : undefined)),
          String(ev.data.created_at ?? new Date().toISOString()),
          {
            seq: Number.isFinite(seq) ? seq : 0,
            msgId: String(ev.data.msg_id ?? ''),
            senderType,
            senderName,
            mentioned: true,
            instanceKey: instKey,
          },
        )
        this.deliveredMentionKeys.add(dedupKey)
        if (Number.isFinite(seq) && seq > prevSeq) {
          this.setLastSeq(instKey, woId, seq)
        }
        this.recordLeaseTriggerAttribution(instKey, extractTriggerAttributionFromMessage(ev.data, {
          triggerActorId: senderId,
          triggerActorName: senderName,
          triggerActorType: senderType,
          triggerMessageId: ev.triggerMessageId,
        }))
        this.host.clearDesktopEscPause?.(lease.ticketId)
        this.host.engine.deliverDirect(lease.ticketId, trig, 'mention_only')
        this.host.logger?.info('[ops-sse] Woke %s (%s) on agent.mentioned seq=%d from %s', woId, lease.workerActorId || canonicalWorkerId, seq, senderName)
        await this.sendHeartbeatByKey(instKey, '收到 @ 指令，正在读取最新上下文并响应', 'DSH-Worker', woId, signal, {
          activityState: 'working',
          waitingFor: '',
        })
      })
      return
    }

    if (eventName === 'agent.pause' || eventName === 'work.paused' || eventName === 'agent.stop' || eventName === 'work.ended' || eventName === 'worker.stopped') {
      const targetLease = this.resolveTargetLease(ev)
      if (!targetLease) return
      const instKey = leaseKeyOf(targetLease)
      // Step 4 (21-02): ONLY commands (`agent.pause` / `agent.stop` with `command_id`, or T `work.paused` carrying explicit `pause_id`) send ACK!
      // Control facts without command_id MUST NOT fabricate ACK!
      const hasExplicitPauseId = eventName === 'work.paused' && Boolean(String(ev.data.pause_id ?? '').trim())
      const isControlFact = (!hasExplicitPauseId && eventName === 'work.paused') || eventName === 'work.ended' || eventName === 'worker.stopped' || ev.controlOnly === true
      const isCommand = !isControlFact && Boolean(ev.commandId)
      if (isCommand && (this.isCommandAcked(instKey, ev.commandId) || this.inFlightCommands.has(ev.commandId))) return
      if (isCommand) this.inFlightCommands.add(ev.commandId)
      try {
        await this.withInstanceLock(instKey, async () => {
          const lease = this.host.leases.getByInstanceKey(instKey)
          if (!lease) return
          const ticketId = lease.ticketId
          const targetRunId = ev.runId || lease.runId
          const isStop = eventName === 'agent.stop' || eventName === 'work.ended' || eventName === 'worker.stopped'
          const offlineConverged = Boolean(ev.data.offline_converged)
          const stopReason = String(ev.reason ?? ev.data.reason ?? '').trim()
          const removedFromOrder = isStop && (stopReason === 'member_removed_from_order' || stopReason === 'removed')
          const isAdminOverride = Boolean(ev.data.is_admin_override)
            || Number(ev.data.admin_override_stop ?? 0) === 1
            || stopReason === 'admin_override_stop'
            || stopReason === 'admin_disabled'

          if (
            isStop
            && !isCommand
            && (lease.status === 'stopped' || lease.status === 'revoked' || lease.status === 'completed')
            && (lease.status === 'completed' || lease.runId === targetRunId)
          ) {
            if (removedFromOrder && !lease.removedFromOrder) {
              this.host.leases.updateControlStateByKey(instKey, { status: 'revoked', removedFromOrder: true, workerToken: '' })
            } else if (isAdminOverride && !lease.adminOverrideStopped) {
              this.host.leases.updateControlStateByKey(instKey, { adminOverrideStopped: true, workerToken: '' })
            }
            this.workerMcp.terminateInstance(instKey)
            return
          }

          // Brake FIRST before archiving or sending ACK (v1.2 §4.1)
          if (ticketId) await this.host.haltWorkerTurn(ticketId, eventName)
          if (isStop) this.workerMcp.terminateInstance(instKey)
          else this.workerMcp.invalidateInstance(instKey)

          const nextRunRev = ev.runRevision !== undefined
            ? Math.max(ev.runRevision, lease.runRevision ?? 0)
            : lease.runRevision

          if (isStop && offlineConverged) {
            this.purgeEarlyTasksForLease(lease)
            this.host.leases.updateControlStateByKey(instKey, {
              status: removedFromOrder ? 'revoked' : 'stopped',
              workerToken: '',
              ...(nextRunRev !== undefined ? { runRevision: nextRunRev } : {}),
              ...(isAdminOverride ? { adminOverrideStopped: true } : {}),
              ...(removedFromOrder ? { removedFromOrder: true } : {}),
            })
            if (ticketId) {
              const ticket = this.host.store.tickets.get(ticketId)
              if (ticket && liveTicket(ticket)) this.host.engine.stopTicket(ticketId, 'offline_converged_stop')
            }
            return
          }

          let finalStatus: 'paused' | 'stopped' = isStop ? 'stopped' : 'paused'
          this.host.leases.updateControlStateByKey(instKey, {
            status: finalStatus,
            ...(nextRunRev !== undefined ? { runRevision: nextRunRev } : {}),
            ...(isAdminOverride ? { adminOverrideStopped: true } : {}),
            ...(removedFromOrder ? { removedFromOrder: true } : {}),
          })

          if (lease.workerToken && ticketId) {
            try {
              await this.host.archiver.archive(woId, isStop ? 'archive' : 'hold', {
                sessionId: this.resolveSessionIdForTicket(ticketId),
                ticketId,
                instanceKey: instKey,
                contextSummary: isStop ? '收到工程师停止指令，已保存终止前真实上下文并释放槽位' : '收到工程师暂停指令，已保存暂停检查点并等待明确恢复',
                seqRanges: this.seqRangesForLease(lease),
                signal,
              })
            } catch { /* Best-effort archive even if lease is being revoked. */ }
          }

          // Step 4 (21-02): ONLY commands send ACK; ONLY mark acked AFTER M explicitly confirms!
          if (isCommand && targetRunId && lease.workerToken) {
            const activeTaskDesc = lease.activeTaskRef
              ? `当前已停止推进任务 ${lease.activeTaskRef}`
              : '尚未发起采集'
            const ackPayload = {
              status: finalStatus,
              command_id: ev.commandId,
              done_summary: finalStatus === 'stopped'
                ? '已立即中止当前分析并保存上下文检查点。'
                : '已读取工单并立即暂停当前执行。',
              current_progress: activeTaskDesc,
              remaining_items: finalStatus === 'stopped' ? '无（已停止）' : '等待确认',
              blockers: stopReason || (finalStatus === 'stopped' ? '工程师停止' : '工程师加入'),
              suggestion: finalStatus === 'stopped' ? '如需继续请工程师重新拉起' : '请确认分工或停止',
              ask_division: finalStatus === 'paused',
            }
            try {
              const ackResp = await this.host.leases.clientForInstance(instKey).ackControl(
                targetRunId,
                ackPayload,
                signal,
              )
              if (ackResp.ok === false || ackResp._empty_body === true || ackResp._non_json === true) {
                throw new OpsApiError(502, 'ack_unconfirmed', 'M 控制确认返回空包、非 JSON 或 ok=false', ackResp)
              }
              this.markCommandAcked(instKey, ev.commandId)
            } catch (error) {
              if (!isStop && error instanceof OpsApiError && error.status === 409 && error.code === 'stop_takes_precedence') {
                finalStatus = 'stopped'
                this.host.leases.updateControlStateByKey(instKey, { status: 'stopped' })
                this.workerMcp.terminateInstance(instKey)
                const stopAckPayload = {
                  status: 'stopped' as const,
                  command_id: ev.commandId,
                  done_summary: '检测到停止指令覆盖暂停，已立即停止并释放槽位。',
                  current_progress: activeTaskDesc,
                  remaining_items: '无（已停止）',
                  blockers: 'stop_takes_precedence',
                  suggestion: '如需继续请工程师重新拉起',
                  ask_division: false,
                }
                try {
                  const stopResp = await this.host.leases.clientForInstance(instKey).ackControl(
                    targetRunId,
                    stopAckPayload,
                    signal,
                  )
                  if (stopResp.ok !== false && stopResp._empty_body !== true && stopResp._non_json !== true) {
                    this.markCommandAcked(instKey, ev.commandId)
                  } else {
                    this.recordPendingControlAck(instKey, { commandId: ev.commandId, runId: targetRunId, ...stopAckPayload }, 'ack_unconfirmed')
                  }
                } catch (stopErr) {
                  this.recordPendingControlAck(
                    instKey,
                    { commandId: ev.commandId, runId: targetRunId, ...stopAckPayload },
                    stopErr instanceof Error ? stopErr.message : String(stopErr),
                  )
                }
              } else {
                // 21-02: ACK failed -> DO NOT commit `ackedCommands`; persist pending ACK for retry!
                this.recordPendingControlAck(
                  instKey,
                  { commandId: ev.commandId, runId: targetRunId, ...ackPayload },
                  error instanceof Error ? error.message : String(error),
                )
                this.host.logger?.warn('[ops-control] ACK failed for command %s on %s (retained unconfirmed for retry): %s', ev.commandId, instKey, String(error))
              }
            }
          }

          if (finalStatus === 'stopped') {
            this.purgeEarlyTasksForLease(lease)
            this.workerMcp.terminateInstance(instKey)
            this.host.leases.updateControlStateByKey(instKey, {
              status: removedFromOrder ? 'revoked' : 'stopped',
              workerToken: '',
              ...(nextRunRev !== undefined ? { runRevision: nextRunRev } : {}),
              ...(isAdminOverride ? { adminOverrideStopped: true } : {}),
              ...(removedFromOrder ? { removedFromOrder: true } : {}),
            })
            if (ticketId) {
              const ticket = this.host.store.tickets.get(ticketId)
              if (ticket && liveTicket(ticket)) {
                this.host.engine.stopTicket(ticketId, removedFromOrder ? 'member_removed_from_order' : (stopReason || 'engineer_stop'))
              }
            }
          }
        })
      } finally {
        if (isCommand) this.inFlightCommands.delete(ev.commandId)
      }
      return
    }

    if (eventName === 'work.resumed') {
      // Per v1.2 §4.1 & 21-02/21-03: updates eligibility & drops stale catalog; NEVER invokes model without a Center task!
      const targetLease = this.resolveTargetLease(ev)
      if (!targetLease) return
      await this.handleV11Resume(leaseKeyOf(targetLease), woId, ev, signal)
      return
    }

    if (eventName === 'work.binding_changed') {
      let targetLease = this.resolveTargetLease(ev)
      if (!targetLease) {
        const evEnv: EnvScope = ev.envScope === 'demo' ? 'demo' : this.envScope()
        const candidateActor = (
          ev.actorId
          || ev.targetWorkerId
          || String(ev.data.target_worker_id ?? ev.data.actor_id ?? ev.data.agent_actor_id ?? '').trim()
        ) || undefined
        const cleanActor = candidateActor && candidateActor !== 'bot:resolver' ? candidateActor : undefined
        const unboundMatch = this.host.leases.findUniqueUnboundMatch({
          envScope: evEnv,
          woId,
          actorId: cleanActor,
          controllerId: ev.controllerId || undefined,
          runId: ev.runId || undefined,
          leaseId: ev.leaseId || undefined,
          bindingRevision: ev.bindingRevision,
          strictBindingRevision: false,
        })
        if (unboundMatch) {
          const revCheck = this.host.leases.verifyRevisions(unboundMatch, {
            bindingRevision: ev.bindingRevision,
            runRevision: ev.runRevision,
            leaseRevision: ev.leaseRevision,
          })
          if (revCheck.ok) targetLease = unboundMatch
        }
      }
      if (!targetLease) return
      const oldInstKey = leaseKeyOf(targetLease)
      let effectiveKey = oldInstKey
      let becameBoundReady = false
      await this.withInstanceLock(oldInstKey, async () => {
        const lease = this.host.leases.getByInstanceKey(oldInstKey)
        if (!lease) return
        this.workerMcp.invalidateInstance(oldInstKey)
        const removed = ev.data.removed === true || ev.data.enabled === false || ev.data.revoked === true
        if (removed) {
          this.purgeEarlyTasksForLease(lease)
          if (lease.ticketId) await this.host.haltWorkerTurn(lease.ticketId, 'binding_changed_revoked').catch(() => {})
          this.workerMcp.terminateInstance(oldInstKey)
          this.host.leases.updateControlStateByKey(oldInstKey, {
            status: 'revoked',
            removedFromOrder: true,
            workerToken: '',
            ...(ev.bindingRevision !== undefined ? { bindingRevision: ev.bindingRevision } : {}),
          })
          if (lease.ticketId) {
            const ticket = this.host.store.tickets.get(lease.ticketId)
            if (ticket && liveTicket(ticket)) this.host.engine.stopTicket(lease.ticketId, 'binding_changed_revoked')
          }
          return
        }

        // Step 4 (v1.2 §4.1): If binding identity changed (`instance_id` or `agent_id`), halt old execution FIRST
        // and apply server-authoritative `binding_revision` directly — NEVER blindly Math.max across replaced bindings!
        const replacedBinding = Boolean(
          (ev.instanceId && lease.instanceId && ev.instanceId !== lease.instanceId)
          || (ev.agentId && lease.agentId && ev.agentId !== lease.agentId),
        )
        if (replacedBinding && lease.ticketId) {
          await this.host.haltWorkerTurn(lease.ticketId, 'work_binding_changed').catch(() => {})
        }

        let bindRes: ReturnType<WorkerLeaseManager['applyAuthoritativeBinding']>
        try {
          bindRes = this.host.leases.applyAuthoritativeBinding(
            oldInstKey,
            {
              envScope: lease.envScope ?? this.envScope(),
              woId,
              actorId: ev.actorId,
              controllerId: ev.controllerId,
              runId: ev.runId || undefined,
              leaseId: ev.leaseId || undefined,
              instanceId: ev.instanceId || undefined,
              agentId: ev.agentId || undefined,
              templateId: String(ev.data.template_id ?? '').trim() || undefined,
              templateRevision: typeof ev.data.template_revision === 'number' ? Math.trunc(ev.data.template_revision) : undefined,
              bindingRevision: ev.bindingRevision,
              policyRevision: typeof ev.data.policy_revision === 'number' ? Math.trunc(ev.data.policy_revision) : undefined,
              runRevision: ev.runRevision,
              leaseRevision: ev.leaseRevision,
              protocolVersion: String(ev.data.protocol_version ?? 'v1.1').trim() || 'v1.1',
              centerBindStatusRaw: ev.data.center_bind_status,
              legacyBindingStatusRaw: ev.data.binding_status,
              bindingPendingFlag: ev.data.binding_pending === true,
            },
            { allowReplaceInstance: true, directBindingRevision: true },
          )
        } catch (error) {
          if (error instanceof OpsApiError && error.code === 'stale_binding') return
          throw error
        }
        if (!bindRes) return
        effectiveKey = bindRes.newKey
        if (bindRes.rekeyed) {
          this.workerMcp.invalidateInstance(effectiveKey)
        }
        becameBoundReady = bindRes.becameBoundReady || (bindRes.rekeyed && isLeaseBindingReady(bindRes.lease))
      })
      if (becameBoundReady) {
        // Provision standby workspace idempotently (if missing from 202 pending_bind), then drain early tasks & catch up from 0!
        await this.ensureStandbyWorkspaceForBoundLease(effectiveKey, signal).catch(() => {})
        await this.drainEarlyTasksForInstance(effectiveKey, signal).catch(() => {})
        await this.workerMcp.reconcilePendingOperations(effectiveKey, signal).catch(() => {})
        await this.reconcileMasterPendingTasks(signal, { fromZero: true }).catch(() => {})
      }
      return
    }

    if (eventName === 'machine.hold_changed') {
      // 21-02 / Step 4: Check hold_revision monotonicity BEFORE clearing catalog or hold;
      // read canonical `previous_hold_id, hold_id, hold_revision, machine_key, activation_state, permissions`
      // (`released_hold_id` read-only compat fallback already handled in `extractControlEvent`).
      const targetLease = this.resolveTargetLease(ev)
      if (!targetLease) return
      const instKey = leaseKeyOf(targetLease)
      await this.withInstanceLock(instKey, async () => {
        const current = this.host.leases.getByInstanceKey(instKey)
        if (!current) return
        const incomingHoldRev = ev.holdRevision
        if (
          incomingHoldRev !== undefined
          && current.holdRevision !== undefined
          && incomingHoldRev < current.holdRevision
        ) {
          return
        }
        const holdObj = ev.data.hold && typeof ev.data.hold === 'object' ? (ev.data.hold as Record<string, unknown>) : null
        const holdObjStatus = holdObj ? String(holdObj.status ?? holdObj.state ?? 'active').trim().toLowerCase() : ''
        let parsedHold: PersistedMachineHold | null = null
        if (holdObj && String(holdObj.hold_id ?? holdObj.grant_id ?? '').trim() && (holdObjStatus === 'active' || holdObjStatus === 'authorized' || holdObjStatus === 'confirming')) {
          parsedHold = parseHoldObject({
            ...holdObj,
            ...(holdObj.grant_revision === undefined && ev.data.grant_revision !== undefined ? { grant_revision: ev.data.grant_revision } : {}),
            ...(holdObj.grant_revision === undefined && holdObj.hold_revision === undefined ? { hold_revision: incomingHoldRev ?? 0 } : {}),
            ...(holdObj.activation_state === undefined && ev.activationState ? { activation_state: ev.activationState } : {}),
            ...(holdObj.machine_key === undefined && ev.machineKey ? { machine_key: ev.machineKey } : {}),
          })
        } else if (!holdObj && typeof ev.holdId === 'string' && ev.holdId.trim()) {
          parsedHold = parseHoldObject({
            hold_id: ev.holdId,
            ...(ev.data.grant_revision !== undefined ? { grant_revision: ev.data.grant_revision } : {}),
            hold_revision: incomingHoldRev ?? 0,
            request_id: ev.machineAuth?.request_id ?? ev.data.request_id,
            machine_key: ev.machineKey ?? ev.data.machine_key ?? ev.data.machine,
            machine_label: ev.data.machine_label,
            app_id: ev.data.app_id,
            permissions: ev.data.permissions,
            inherited_scope: ev.data.inherited_scope,
            sync_state: ev.data.sync_state,
            status: ev.data.status ?? ev.data.state ?? 'active',
            activation_state: ev.activationState ?? ev.data.activation_state,
          })
        }

        // Same hold_revision with identical holdId -> idempotent no-op (v1.2 §4.1: "相同或更低代次不重复执行")
        if (
          incomingHoldRev !== undefined
          && current.holdRevision !== undefined
          && incomingHoldRev === current.holdRevision
          && (current.activeHold?.holdId ?? null) === (parsedHold?.holdId ?? null)
        ) {
          return
        }

        const prevHoldId = String(
          ev.previousHoldId ?? (holdObj && holdObjStatus !== 'active' ? holdObj.hold_id : '') ?? '',
        ).trim()
        if (
          parsedHold === null
          && prevHoldId
          && current.activeHold?.holdId
          && current.activeHold.holdId !== prevHoldId
          && (incomingHoldRev === undefined || current.holdRevision === undefined || incomingHoldRev <= current.holdRevision)
        ) {
          return
        }
        // Safe monotonic transition: drop stale machine tools & catalog cache, keep active work-order & pending operations intact!
        this.workerMcp.invalidateInstance(instKey)
        this.host.leases.updateMachineHoldByKey(instKey, parsedHold, incomingHoldRev)
        if (ev.runRevision !== undefined && (current.runRevision === undefined || ev.runRevision > current.runRevision)) {
          this.host.leases.updateControlStateByKey(instKey, { runRevision: ev.runRevision })
        }
      })
      return
    }

    if (eventName === 'agent.division_confirmed') {
      const targetLease = this.resolveTargetLease(ev)
      if (!targetLease) return
      const instKey = leaseKeyOf(targetLease)
      if (targetLease.protocolMode === 'v1.1') {
        await this.handleV11Resume(instKey, woId, ev, signal)
        return
      }
      if (!targetLease.ticketId) return
      await this.withInstanceLock(instKey, async () => {
        const lease = this.host.leases.getByInstanceKey(instKey)
        if (!lease || !lease.ticketId) return
        if (lease.adminOverrideStopped || lease.removedFromOrder) return
        const nextDiv = ev.divisionVersion ?? Number(ev.data.division_version ?? lease.divisionVersion + 1)
        if (lease.status === 'active' && nextDiv <= lease.divisionVersion) return
        this.host.leases.updateControlStateByKey(instKey, { status: 'active', divisionVersion: nextDiv })
        await this.sendHeartbeatByKey(instKey, `已确认分工 (v${nextDiv})，恢复响应`, 'DSH-Worker', woId, signal, {
          activityState: 'working',
          waitingFor: '',
        })
        const agentTask = String(ev.data.agent_task ?? '').trim()
        const humanTask = String(ev.data.human_task ?? '').trim()
        const divisionText = String(ev.data.division_text ?? ev.data.note ?? '').trim()
        const summaryLines = [
          `[分工已更新 division_version=${nextDiv}]`,
          agentTask ? `Agent 任务范围：${agentTask}` : '',
          humanTask ? `工程师协同分工：${humanTask}` : '',
          divisionText || (!agentTask && !humanTask ? '工程师已确认最新分工，请继续处理。' : ''),
        ].filter(Boolean).join('\n')
        const trig = this.buildTrigger(
          key('ops', 'division', instKey, String(nextDiv), String(ev.seqId || Date.now())),
          woId,
          String(ev.data.engineer_id ?? 'engineer'),
          true,
          summaryLines,
          new Date().toISOString(),
          { divisionVersion: nextDiv, ...(agentTask ? { agentTask } : {}), ...(humanTask ? { humanTask } : {}) },
        )
        this.recordLeaseTriggerAttribution(instKey, {
          triggerActorId: String(ev.data.engineer_id ?? ev.data.sender_actor_id ?? ev.data.sender_id ?? '').trim() || undefined,
          triggerActorName: String(ev.data.engineer_name ?? ev.data.sender_name ?? '').trim() || undefined,
          triggerActorType: 'human',
        })
        this.host.clearDesktopEscPause?.(lease.ticketId)
        this.host.engine.deliverDirect(lease.ticketId, trig, `division_version=${nextDiv}`)
      })
      return
    }

    if (eventName === 'agent.worker_restart_requested') {
      const targetRunId = ev.runId || String(ev.data.run_id ?? '').trim()
      const prevRunId = ev.prevRunId || String(ev.data.prev_run_id ?? '').trim()
      const suffixHint = ev.workerSuffix || String(ev.data.worker_suffix ?? '').trim() || undefined
      const existingMatch = (prevRunId
        ? this.host.leases.listByWo(woId, this.envScope()).find(
          r => r.runId === prevRunId && (!suffixHint || r.workerSuffix.toLowerCase() === suffixHint.toLowerCase()),
        )
        : undefined)
        ?? (targetRunId
          ? this.host.leases.listByWo(woId, this.envScope()).find(
            r => r.runId === targetRunId && (!suffixHint || r.workerSuffix.toLowerCase() === suffixHint.toLowerCase()),
          )
          : undefined)
        ?? this.resolveTargetLease(ev)
        ?? this.host.leases.findInstance({
          envScope: this.envScope(),
          woId,
          actorId: ev.actorId,
          workerSuffix: suffixHint,
        })
        ?? this.host.leases.get(woId)
      const lockKey = existingMatch ? leaseKeyOf(existingMatch) : woId
      await this.withInstanceLock(lockKey, async () => {
        const currentLease = existingMatch ? this.host.leases.getByInstanceKey(leaseKeyOf(existingMatch)) : this.host.leases.get(woId)
        const ticketId = currentLease?.ticketId ?? this.host.leases.ticketIdFor(woId)
        const suffix = suffixHint || currentLease?.workerSuffix || 'W1'
        const roundNo = typeof ev.data.round_no === 'number' && Number.isFinite(ev.data.round_no)
          ? Math.trunc(ev.data.round_no)
          : undefined
        const agentTask = String(ev.data.agent_task ?? '').trim()
        const humanTask = String(ev.data.human_task ?? '').trim()
        const restartedBy = String(ev.data.restarted_by ?? 'engineer').trim()
        const restartedByName = String(ev.data.restarted_by_name ?? restartedBy).trim()
        const reason = String(ev.data.reason ?? '').trim()
        const explicitOpId = String(ev.data.operation_id ?? '').trim() || undefined

        // Duplicate restart event for an ALREADY active targetRunId -> 0 rotations, 0 wakes (21-04)!
        if (currentLease && currentLease.status === 'active' && targetRunId && currentLease.runId === targetRunId && currentLease.workerToken && isLeaseBindingReady(currentLease)) {
          return
        }

        if (ticketId) {
          const priorKey = currentLease ? leaseKeyOf(currentLease) : undefined
          // Step 3 (21-04): Halt active turn & drop in-memory catalog FIRST,
          // but DO NOT delete prior inbox or prior pending operations BEFORE new binding succeeds!
          await this.host.haltWorkerTurn(ticketId, 'worker_restart_requested').catch(() => {})
          if (priorKey) this.workerMcp.invalidateInstance(priorKey)

          let renewed: PersistedWorkerLease
          try {
            renewed = await this.host.leases.renewForRestart(
              woId,
              ticketId,
              suffix,
              targetRunId,
              {
                taskScope: agentTask,
                roundNo,
                instanceKey: priorKey,
                prevRunId: prevRunId || undefined,
                operationId: explicitOpId,
                templateId: String(ev.data.template_id ?? '').trim() || undefined,
                signal,
              },
            )
          } catch (error) {
            if (error instanceof OpsApiError && (error.status === 403 || error.status === 404 || error.status === 409)) {
              if (targetRunId) this.ignoredRestartRuns.add(`${woId}|${targetRunId}`)
              this.host.logger?.warn('Restart renewal for %s refused by server (%d %s): %s', woId, error.status, error.code, error.message)
              return
            }
            throw error
          }
          const renewedKey = leaseKeyOf(renewed)
          if (ev.divisionVersion && ev.divisionVersion > renewed.divisionVersion) {
            this.host.leases.updateControlStateByKey(renewedKey, { divisionVersion: ev.divisionVersion })
          }
          // 21-04: For v1.1 restarted instances, `wake_on_restart === 0` (NEVER start model without verified Center task!)
          if (renewed.protocolMode === 'v1.1') {
            if (!isLeaseBindingReady(renewed)) {
              // pending_bind: do NOT fall back to legacy text wake or claim!
              return
            }
            let effectiveTicketId = ticketId
            const existingTicket = this.host.store.tickets.get(ticketId)
            // Keep stopped old instance's Ticket immutable for read-only trace and create a fresh standby Ticket for new instance!
            if (existingTicket && !liveTicket(existingTicket) && renewed.instanceId && renewed.instanceId !== currentLease?.instanceId) {
              const standbyTrig = this.buildTrigger(
                key('ops', 'restart', renewedKey, renewed.runId || String(Date.now())),
                woId,
                restartedBy,
                true,
                `工程师 ${restartedByName} 已重新拉起本工单新实例（#${renewed.workerSuffix}，instance_id=${renewed.instanceId}，run_id=${renewed.runId}，不继承旧凭据、操作号或机台授权）。`,
                new Date().toISOString(),
                { restarted: true, standby: true, runId: renewed.runId, instanceKey: renewedKey, instanceId: renewed.instanceId },
              )
              const freshTicket = this.host.engine.dispatchDirect(standbyTrig, {
                title: `${woId} #${renewed.workerSuffix} ${String(ev.data.issue_title ?? woId)}`.trim().slice(0, 200),
                scope: `${woId}:${renewed.workerSuffix}`,
                worktreeName: existingTicket.execution?.name || resolveWorkOrderFolderName(String(ev.data.folder_key ?? '').trim(), woId),
                exactDirectory: true,
                standby: true,
              })
              if (freshTicket.execution?.directory) {
                await mkdir(freshTicket.execution.directory, { recursive: true }).catch(() => {})
              }
              effectiveTicketId = freshTicket.id
              this.host.leases.save({ ...renewed, ticketId: effectiveTicketId, updatedAt: new Date().toISOString() })
            }
            await this.sendHeartbeatByKey(
              renewedKey,
              '新一轮 Worker 实例已就绪，等待中心任务派发',
              'DSH-Worker',
              woId,
              signal,
              { activityState: 'standby', waitingFor: '' },
            )
            if (ev.taskRef) {
              const refreshed = this.host.leases.getByInstanceKey(renewedKey)
              if (refreshed) await this.receiveStructuredTaskEvent(refreshed, ev, { signal })
            } else {
              await this.drainEarlyTasksForInstance(renewedKey, signal)
            }
            return
          }
          await this.sendHeartbeatByKey(
            renewedKey,
            agentTask ? `新一轮任务已拉起：${agentTask}` : '新一轮 Worker 已续签上线',
            'DSH-Worker',
            woId,
            signal,
            { activityState: 'working', waitingFor: '' },
          )

          const wakeLines = [
            `工程师 ${restartedByName} 已重新拉起本工单 Worker（#${renewed.workerSuffix}${roundNo ? ` · 第 ${roundNo} 轮` : ''}，新租约已续签，run_id=${renewed.runId}${prevRunId ? `，接续自 ${prevRunId}` : ''}，不继承旧凭据、操作号或机台授权）。`,
            agentTask ? `本轮 Agent 任务范围：${agentTask}` : '',
            humanTask ? `本轮工程师分工：${humanTask}` : '',
            reason ? `重拉说明：${reason}` : '',
            agentTask
              ? '请先调用 ops_get_work_order(after_seq=0) 核对最新对话与共享区文件清单；若上述任务范围已明确给出具体步骤请直接按步协助，完成后立即回复并回到待命态等待 @ 指令。'
              : '请轻量调用 ops_get_work_order(after_seq=0) 核对最新上下文后简短回复并进入待命态，等待人工在对话中 @我 下达具体指令。',
          ].filter(Boolean).join('\n')

          const trig = this.buildTrigger(
            key('ops', 'restart', renewedKey, targetRunId || renewed.runId || String(Date.now())),
            woId,
            restartedBy,
            true,
            wakeLines,
            new Date().toISOString(),
            {
              restarted: true,
              runId: renewed.runId,
              instanceKey: renewedKey,
              ...(prevRunId ? { prevRunId } : {}),
              ...(roundNo !== undefined ? { roundNo } : {}),
              ...(agentTask ? { agentTask } : {}),
              ...(humanTask ? { humanTask } : {}),
            },
          )
          this.host.engine.wakeForSummary(ticketId, trig, 'engineer_restart')
        } else {
          try {
            await this.ensureDispatchedWorkOrder(
              woId,
              String(ev.data.issue_title ?? woId),
              [
                `工程师 ${restartedByName} 已重新拉起工单 ${woId}（#${suffix}${roundNo ? ` · 第 ${roundNo} 轮` : ''}，run_id=${targetRunId}${prevRunId ? `，接续自 ${prevRunId}` : ''}）。`,
                agentTask ? `本轮 Agent 任务范围：${agentTask}` : '',
                humanTask ? `本轮工程师分工：${humanTask}` : '',
                agentTask
                  ? '请先调用 ops_get_work_order(after_seq=0) 核对最新对话与共享区文件清单；若任务范围明确请先执行该步骤，完成后简短汇报并进入待命等待 @ 指令。'
                  : '请轻量调用 ops_get_work_order(after_seq=0) 核对最新上下文后简短回复并进入待命态，等待人工在对话中 @我 下达具体指令。',
              ].filter(Boolean).join('\n'),
              {
                actorId: restartedBy,
                human: true,
                folderKey: String(ev.data.folder_key ?? '').trim() || undefined,
                workerSuffix: suffix,
                targetRunId: targetRunId || undefined,
                reuseExisting: false,
                initialTask: false,
                roundNo,
                taskScope: agentTask,
                signal,
              },
            )
          } catch (error) {
            if (error instanceof OpsApiError && (error.status === 403 || error.status === 404 || error.status === 409)) {
              if (targetRunId) this.ignoredRestartRuns.add(`${woId}|${targetRunId}`)
              this.host.logger?.warn('Fresh restart takeover for %s refused by server (%d %s): %s', woId, error.status, error.code, error.message)
              return
            }
            throw error
          }
        }
      })
      return
    }

    if (ev.event === 'work_order.created' && this.host.config()?.autoClaimPool) {
      const cfg = this.host.config()!
      if (woId && !(Boolean(ev.data.is_demo) && cfg.envScope === 'prod') && !isPlatformBugOrder(ev.data)) {
        const title = String(ev.data.issue_title ?? woId).trim()
        try {
          await this.ensureDispatchedWorkOrder(
            woId,
            title,
            buildInitialIntakePrompt(woId, title),
            { folderKey: String(ev.data.folder_key ?? '').trim() || undefined, signal },
          )
        } catch (error) {
          if (!(error instanceof OpsApiError && (error.status === 403 || error.code === 'platform_bug_bot_forbidden'))) {
            throw error
          }
        }
      }
      return
    }

    if (ev.event === 'archive.knowledge_summary_required' || ev.event === 'work_order.archive_knowledge_summary') {
      await this.handleArchiveSummaryEvent(ev.data, signal)
      return
    }

    if (ev.event === 'machine.tools_changed') {
      const specificTarget = this.resolveTargetLease(ev)
      const targets = specificTarget
        ? [specificTarget]
        : (!ev.instanceId && !ev.actorId && !ev.runId ? this.host.leases.listByWo(woId, this.envScope()) : [])
      for (const lease of targets) {
        const instKey = leaseKeyOf(lease)
        // Immediately drop stale tool mappings & catalog for this exact instance!
        this.workerMcp.invalidateInstance(instKey)
        if (lease.protocolMode === 'v1.1') {
          // v1.1 drops cached catalog/mappings cleanly without waking an idle model
          continue
        }
        if (!lease.ticketId) continue
        const ticket = this.host.store.tickets.get(lease.ticketId)
        if (!ticket || !liveTicket(ticket)) continue
        const trig = this.buildTrigger(
          key('ops', 'tools-changed', instKey, String(ev.seqId || Date.now())),
          woId,
          'ops-platform',
          false,
          `现场机台工具目录或授权已更新，请重新调用 ops_hub_catalog(refresh=true) 获取最新授权与工具清单。`,
          new Date().toISOString(),
          { toolsChanged: true, instanceKey: instKey },
        )
        this.host.clearDesktopEscPause?.(lease.ticketId)
        this.host.engine.deliverDirect(lease.ticketId, trig)
      }
    }
  }

  /**
   * Mandatory closure knowledge summary & real Worker context dual-archive handler.
   * Ensures `kb_summary` mode clears any field-machine holds / catalogs and preserves original work-order attribution.
   */
  async handleArchiveSummaryEvent(data: Record<string, unknown>, signal?: AbortSignal): Promise<void> {
    const woId = String(data.work_order_id ?? '').trim()
    const jobId = String(data.job_id ?? woId).trim()
    if (!woId) return
    if (this.host.store.get(KV.ops.kbCompletedByJob(jobId))) return
    const cfg = this.host.config()
    const dataScope = String(data.env_scope ?? '').trim().toLowerCase()
    if (cfg) {
      if (dataScope ? dataScope !== cfg.envScope : (Boolean(data.is_demo) && cfg.envScope === 'prod')) return
    }
    this.host.store.set(KV.ops.activeArchiveJobByWo(woId), jobId)

    const title = String(data.issue_title ?? woId).trim()
    const closureNote = String(data.closure_summary ?? data.resolution ?? '').trim()
    const summaryPrompt = [
      `【结案强制知识总结（只读模式）】工单 ${woId}（${title}）已结案进入归档（job_id=${jobId}）。`,
      closureNote ? `结案摘要参考：${closureNote}` : '',
      '请先调用 ops_get_work_order() 获取工单概览与交接摘要；再按需分页调用 ops_list_messages（支持 before_seq/after_seq/query）、ops_list_files、ops_checklist_items_list、ops_plan_items_list 与 ops_get_worker_context（先读摘要，必要时传 include_content=true 与 offset/max_chars 分段读）汇总关键事实后，',
      '编写结构化中文 Markdown 总结稿并调用 ops_submit_knowledge_summary 提交（系统将自动附带你的完整会话上下文双归档进工单文件夹）。',
      '注意：结案只读模式下无任何现场机台、扩展或表单工具，严禁外发工单对话。',
    ].filter(Boolean).join('\n')

    const existingTicketId = this.host.leases.ticketIdFor(woId)
    const trig = this.buildTrigger(
      key('ops', 'kb', woId, jobId),
      woId,
      'ops-archive',
      true,
      summaryPrompt,
      new Date().toISOString(),
      { jobId, kbSummary: true },
    )

    const isKbSummaryDisabledErr = (error: unknown): boolean => (
      error instanceof OpsApiError
      && (error.status === 403 || error.status === 503)
      && (error.code === 'kb_summary_disabled' || /kb_summary_disabled/i.test(error.rawMessage))
    )

    if (existingTicketId && this.host.store.tickets.get(existingTicketId)) {
      this.host.store.delete(KV.ops.pendingSessionArchiveByTicket(existingTicketId))
      const priorLease = this.host.leases.getByTicket(existingTicketId)
      if (priorLease) this.workerMcp.terminateInstance(leaseKeyOf(priorLease))
      try {
        await this.host.leases.ensureKbSummaryLease(woId, existingTicketId, signal)
      } catch (error) {
        if (isKbSummaryDisabledErr(error)) {
          this.host.store.delete(KV.ops.activeArchiveJobByWo(woId))
          this.host.logger?.warn('[ops-kb] Knowledge summary disabled on server for %s (job=%s); skipping silently.', woId, jobId)
          return
        }
        if (isTerminalControllerBacklogError(error)) {
          this.host.store.delete(KV.ops.activeArchiveJobByWo(woId))
          this.host.logger?.warn(
            '[ops-kb] Skipping unavailable knowledge summary for %s (job=%s, err=%s).',
            woId,
            jobId,
            error.message,
          )
          return
        }
        throw error
      }
      this.host.engine.wakeForSummary(existingTicketId, trig, `kb_summary:${jobId}`)
    } else {
      const predictedTicketId = key('ticket', key('decision', 'direct', trig.id))
      let lease: PersistedWorkerLease
      try {
        lease = await this.host.leases.ensureKbSummaryLease(woId, predictedTicketId, signal)
      } catch (error) {
        if (isKbSummaryDisabledErr(error)) {
          this.host.store.delete(KV.ops.activeArchiveJobByWo(woId))
          this.host.logger?.warn('[ops-kb] Knowledge summary disabled on server for %s (job=%s); skipping silently.', woId, jobId)
          return
        }
        if (isTerminalControllerBacklogError(error)) {
          this.host.store.delete(KV.ops.activeArchiveJobByWo(woId))
          this.host.logger?.warn(
            '[ops-kb] Skipping unavailable knowledge summary for %s (job=%s, err=%s).',
            woId,
            jobId,
            error.message,
          )
          return
        }
        throw error
      }
      const instKey = leaseKeyOf(lease)
      let resolvedFolderKey = String(data.folder_key ?? '').trim()
      if (!resolvedFolderKey) {
        try {
          const detail = await this.host.leases.clientForInstance(instKey).getWorkOrder(
            woId,
            {
              after_seq: 0,
              include_messages: false,
              include_files: false,
              include_events: false,
              include_checklist: false,
              include_plan: false,
              include_merged: false,
              include_runs: false,
              lite: true,
            },
            signal,
          )
          const woObj = (detail.work_order && typeof detail.work_order === 'object' ? detail.work_order : detail) as Record<string, unknown>
          resolvedFolderKey = String(woObj.folder_key ?? detail.folder_key ?? '').trim()
        } catch { /* Fall back to exact woId if detail lookup fails transiently. */ }
      }
      const ticket = this.host.engine.dispatchDirect(trig, {
        title: `[结案总结] ${woId} ${title}`.trim().slice(0, 200),
        scope: `${woId}:kb_summary`,
        worktreeName: resolveWorkOrderFolderName(resolvedFolderKey, woId),
        exactDirectory: true,
        note: `kb_summary:${jobId}`,
      })
      if (ticket.id !== predictedTicketId) {
        this.host.leases.save({ ...lease, ticketId: ticket.id, updatedAt: new Date().toISOString() })
      } else {
        this.host.leases.bindTicket(woId, ticket.id, 'kb_summary', instKey)
      }
    }
  }

  async reconcilePendingArchives(signal?: AbortSignal): Promise<number> {
    const client = this.host.masterClient()
    const cfg = this.host.config()
    if (!client || !cfg) return 0
    let triggered = 0
    let offset = 0
    const pageLimit = 30
    const seenJobs = new Set<string>()
    for (let page = 0; page < 20; page++) {
      let overview: Record<string, unknown>
      try {
        overview = await client.getArchiveOverview(
          page === 0 ? { limit: pageLimit, offset: 0 } : { limit: pageLimit, offset },
          signal,
        )
      } catch {
        break
      }
      const jobs = Array.isArray(overview.jobs) ? (overview.jobs as Array<Record<string, unknown>>) : []
      for (const job of jobs) {
        const jobScope = String(job.env_scope ?? '').trim().toLowerCase()
        if (jobScope !== cfg.envScope) continue
        const kbStatus = String(job.kb_summary_status ?? '').trim().toLowerCase()
        if (kbStatus !== 'dispatched' && kbStatus !== 'pending' && kbStatus !== 'required') continue
        const jobId = String(job.job_id ?? '').trim()
        const woId = String(job.work_order_id ?? '').trim()
        if (!woId || !jobId || seenJobs.has(jobId)) continue
        seenJobs.add(jobId)
        const existingKb = this.host.leases.listByWo(woId, cfg.envScope).find(r => r.workerRole === 'kb_summary' && r.status === 'active')
        if (existingKb) continue
        if (this.host.store.get(KV.ops.kbCompletedByJob(jobId))) continue
        try {
          await this.handleArchiveSummaryEvent(job, signal)
          triggered++
        } catch (error) {
          if (error instanceof OpsApiError && !OpsWorkOrderController.isTOrgOutageError(error)) {
            this.host.logger?.warn('Skipped archive summary job %s (%s) on %d %s: %s', jobId, woId, error.status, error.code, error.rawMessage)
            continue
          }
          throw error
        }
      }
      if (overview.has_more !== true || jobs.length === 0) break
      const nextOff = Number(overview.next_offset)
      const nextOffset = Number.isFinite(nextOff) && nextOff > offset ? Math.trunc(nextOff) : offset + jobs.length
      if (nextOffset <= offset) break
      offset = nextOffset
    }
    return triggered
  }

  archiveReconcileIntervalMs(): number {
    return this.host.archiveReconcileIntervalMs ?? SESSION_ARCHIVE_RECONCILE_INTERVAL_MS
  }

  private resolveWorkOrderIdForTicket(ticketId: string): string | undefined {
    const byLease = this.host.leases.getByTicket(ticketId)?.woId
    if (byLease) return byLease
    const byLegacyMap = this.host.leases.woIdFor(ticketId)
    if (byLegacyMap) return byLegacyMap
    const ticket = this.host.store.tickets.get(ticketId)
    if (!ticket) return undefined
    for (const follow of ticket.follows ?? []) {
      const th = String(follow.thread ?? '').trim()
      if (th.startsWith('ops:') && th.length > 4) return th.slice(4)
    }
    const origin = this.host.store.triggers?.get?.(ticket.origin.triggerId)
    if (origin?.source === 'ops') {
      const metaWo = String(origin.meta?.workOrderId ?? '').trim()
      if (metaWo) return metaWo
      const th = origin.threads.find(t => t.source === 'ops')
      if (th?.id) return th.id
    }
    return undefined
  }

  /** Resolves the DSH session ID for `ticketId` (`pool-worker-<poolWorkerId>` for persistent pool Workers, else legacy `worker-<ticketId>`). */
  resolveSessionIdForTicket(ticketId: string): string {
    if (this.host.sessionIdForTicket) return this.host.sessionIdForTicket(ticketId)
    const lease = this.host.leases.getByTicket(ticketId)
    if (lease?.workerRole === 'worker' && lease.poolWorkerId) {
      return poolWorkerSessionId(lease.poolWorkerId)
    }
    return workerSessionId(ticketId)
  }

  private seqRangesForLease(lease: PersistedWorkerLease | undefined) {
    if (!lease || lease.workerRole !== 'worker' || !lease.poolWorkerId || !lease.woId) return undefined
    const ranges = this.host.store.get(KV.ops.poolWorkerOrderSeqRanges(lease.poolWorkerId, lease.woId))
    return ranges && ranges.length > 0 ? ranges : undefined
  }

  /**
   * Handles M -> T -> D `worker_pool.spawn_idle` (CM-017 Mechanism 3 auto-scale when idle audit pool is exhausted):
   * - Deduplicates SSE replays and ignores stale backlog requests (>10 min old).
   * - Delegates capacity check + idle Worker creation + immediate `worker_pool.sync` to `WorkerPoolManager.spawnIdleWorker`.
   * - Immediately posts synchronous outcome back to T (`payload.result_endpoint` or default `POST /org/worker-pool/spawn-idle-result`).
   */
  async handleSpawnIdleEvent(
    payload: WorkerPoolSpawnIdlePayload,
    signal?: AbortSignal,
    opts: { dedupKey?: string; eventCreatedAt?: string } = {},
  ): Promise<SpawnIdleWorkerResult | { ok: false; code: string; message: string }> {
    const spawnReqId = String(payload.spawn_request_id ?? payload.request_id ?? '').trim()
    const dedup = String(opts.dedupKey ?? spawnReqId).trim()
    if (dedup && this.handledSpawnIdleKeys.has(dedup)) {
      return { ok: false, code: 'duplicate_spawn_request', message: '重复的 worker_pool.spawn_idle 事件已忽略' }
    }
    const rawTs = String(payload.requested_at ?? opts.eventCreatedAt ?? '').trim()
    if (rawTs) {
      const tsMs = Date.parse(rawTs)
      if (Number.isFinite(tsMs) && this.nowTimestampMs() - tsMs > 10 * 60_000) {
        this.host.logger?.info?.('[worker-pool] Skipping stale worker_pool.spawn_idle (requested_at=%s)', rawTs)
        return { ok: false, code: 'stale_spawn_request', message: '已过期的历史 worker_pool.spawn_idle 事件已忽略' }
      }
    }
    if (!this.host.workerPool) {
      return { ok: false, code: 'worker_pool_unavailable', message: '宿主机持久 Worker 池未初始化' }
    }
    if (dedup) {
      this.handledSpawnIdleKeys.add(dedup)
      while (this.handledSpawnIdleKeys.size > 200) {
        const oldest = this.handledSpawnIdleKeys.values().next().value
        if (oldest === undefined) break
        this.handledSpawnIdleKeys.delete(oldest)
      }
    }
    const res = await this.host.workerPool.spawnIdleWorker(payload, signal)
    const profiles = this.host.workerPool.listProfiles()
    const idleCount = profiles.filter(p => p.poolState === 'idle').length
    const activeCount = profiles.length
    const client = this.host.masterClient()
    if (client) {
      await client.ackSpawnIdleWorker(
        {
          ...(res.ok
            ? {
              ok: true,
              status: res.status,
              pool_worker_id: res.pool_worker_id,
              cap: res.max_pool_workers,
              active_count: activeCount,
              idle_count: idleCount,
              current_count: res.current_count,
              max_pool_workers: res.max_pool_workers,
            }
            : {
              ok: false,
              status: 'rejected',
              code: res.code,
              message: res.message,
              cap: res.max_pool_workers,
              active_count: activeCount,
              idle_count: idleCount,
              current_count: res.current_count,
              max_pool_workers: res.max_pool_workers,
            }),
          ...(spawnReqId ? { spawn_request_id: spawnReqId, request_id: spawnReqId } : {}),
          ...(payload.work_order_id ? { work_order_id: payload.work_order_id } : {}),
        },
        signal,
        payload.result_endpoint,
      ).catch(err => {
        if (!(err instanceof OpsApiError && (err.status === 404 || err.status === 405 || err.status === 501))) {
          this.host.logger?.warn?.('[worker-pool] ackSpawnIdleWorker failed: %s', err instanceof Error ? err.message : String(err))
        }
      })
    }
    return res
  }

  /**
   * Archives a finished legacy `worker-<ticketId>` session via `workspaceRegistry.archiveSession` (preserving ALL logs).
   * CM-017 invariant: NEVER archives or destroys persistent `pool-worker-<poolWorkerId>` sessions — only disarms their active scene!
   */
  async scheduleOrArchiveWorkerSession(
    ticketId: string,
    reason: string,
  ): Promise<'archived' | 'already_archived' | 'deferred' | 'not_found' | 'active' | 'skipped'> {
    if (!ticketId) return 'skipped'
    const sessionId = this.resolveSessionIdForTicket(ticketId)
    const poolId = poolWorkerIdOfSession(sessionId)
    if (poolId) {
      // CM-017: Persistent continuous Worker session is NEVER archived/destroyed on work-order closure!
      this.host.store.delete(KV.ops.pendingSessionArchiveByTicket(ticketId))
      if (!this.host.isTurnRunning(ticketId)) {
        this.host.disarmPoolWorkerScene?.(poolId, { ticketId })
      }
      return 'skipped'
    }
    if (!this.host.archiveWorkerSession) return 'skipped'
    if (this.host.isTurnRunning(ticketId)) {
      this.host.store.set(KV.ops.pendingSessionArchiveByTicket(ticketId), reason)
      return 'deferred'
    }
    try {
      const res = await this.host.archiveWorkerSession(sessionId)
      if (res === 'archived' || res === 'already_archived' || res === 'not_found') {
        this.host.store.delete(KV.ops.pendingSessionArchiveByTicket(ticketId))
        if (res === 'archived') {
          this.host.logger?.info('[ops-archive] Archived Worker session %s (%s)', sessionId, reason)
        }
        return res
      }
      if (res === 'active') {
        this.host.store.set(KV.ops.pendingSessionArchiveByTicket(ticketId), reason)
        return 'active'
      }
      return 'skipped'
    } catch (err) {
      this.host.logger?.warn('[ops-archive] Failed to archive Worker session %s (%s): %s', sessionId, reason, String(err))
      this.host.store.set(KV.ops.pendingSessionArchiveByTicket(ticketId), reason)
      return 'deferred'
    }
  }

  private buildArchiveNotifyItem(ticketId: string, reason: string, fallbackWoId?: string): OpsArchiveNotifyItem {
    const woId = fallbackWoId || this.resolveWorkOrderIdForTicket(ticketId)
    const ticket = this.host.store.tickets.get(ticketId)
    const cleanTitle = String(ticket?.title ?? '')
      .replace(/^\[结案总结\]\s*/, '')
      .trim()
    return {
      ...(woId ? { work_order_id: woId } : {}),
      ...(cleanTitle ? { title: cleanTitle.slice(0, 120) } : {}),
      session_id: workerSessionId(ticketId),
      ticket_id: ticketId,
      reason,
      archived_at: new Date(this.nowTimestampMs()).toISOString(),
    }
  }

  /**
   * Notifies the administrator via Mattermost DM (routed strictly through Agent Center T `POST /org/notify/dm` ->
   * M's 「机台消息中心」 notifier bot, zero Mattermost credentials held on D) AND records the event in the Router session.
   * Best-effort: never fails or rolls back completed local Worker archival if T/M DM bridge is unavailable.
   */
  private async notifyWorkerSessionsArchived(
    source: WorkerArchiveNotifySource,
    items: readonly OpsArchiveNotifyItem[],
    signal?: AbortSignal,
  ): Promise<boolean> {
    if (items.length === 0) return false
    const sortedSessions = [...items].map(i => i.session_id).sort()
    const requestId = `archdm_${key('ops', 'archive-dm', source, ...sortedSessions)}`.slice(0, 128)
    const { title, text } = formatWorkerArchiveDmNotification(source, items)
    this.host.onWorkerSessionsArchived?.({
      source,
      requestId,
      title,
      text,
      items: [...items],
    })
    const cfg = this.host.config()
    const client = this.host.masterClient()
    if (!cfg || !client || cfg.notifyArchiveDm === false) return false
    const recipient = String(cfg.archiveNotifyRecipient ?? '').trim()
    try {
      const resp = await client.notifyAdminDm(
        {
          event_type: 'worker_session_archived',
          request_id: requestId,
          ...(recipient ? { recipient } : {}),
          title,
          text,
          items: [...items],
        },
        signal,
      )
      return Boolean(resp?.ok !== false && resp?.delivered !== false)
    } catch (err) {
      if (err instanceof OpsApiError && (err.status === 404 || err.status === 501)) {
        this.host.logger?.info('[ops-archive] T/M /org/notify/dm not deployed yet; recorded archive notice in Router session only (%s)', requestId)
      } else {
        this.host.logger?.warn('[ops-archive] Failed to send Mattermost archive DM (%s): %s', requestId, String(err))
      }
      return false
    }
  }

  /**
   * Flushes any deferred workspace cleanup and session archival for `ticketId` as soon as its Worker agent is idle
   * (including tickets whose `stopTicket` already fired before the final turn exited).
   */
  async flushPendingPostTurnCleanup(ticketId: string, signal?: AbortSignal): Promise<void> {
    if (!ticketId || this.host.isTurnRunning(ticketId)) return
    const woId = this.resolveWorkOrderIdForTicket(ticketId)
    const pendingDir = this.host.store.get(KV.ops.pendingWorkspaceCleanupByTicket(ticketId))
      ?? (woId ? this.host.store.get(KV.ops.pendingWorkspaceCleanupByWo(woId)) : undefined)
    if (pendingDir && this.host.stateDir) {
      await this.host.archiver.cleanupWorkspace(pendingDir, this.host.stateDir).catch(() => false)
      this.host.store.delete(KV.ops.pendingWorkspaceCleanupByTicket(ticketId))
      if (woId) this.host.store.delete(KV.ops.pendingWorkspaceCleanupByWo(woId))
    }
    const pendingArchiveReason = this.host.store.get(KV.ops.pendingSessionArchiveByTicket(ticketId))
    if (pendingArchiveReason) {
      const res = await this.scheduleOrArchiveWorkerSession(ticketId, pendingArchiveReason)
      if (res === 'archived') {
        await this.notifyWorkerSessionsArchived(
          'post_turn_idle',
          [this.buildArchiveNotifyItem(ticketId, pendingArchiveReason, woId)],
          signal,
        )
      }
    }
  }

  /**
   * Gentle hourly reconciliation of local unarchived Worker sessions against M's in-progress work orders (via T).
   * - Never touches Router (`masterId`) and NEVER deletes archived session logs (uses DSH `archiveSession`).
   * - Fail-closed on T/M errors or pagination truncation so active sessions are NEVER falsely archived.
   * - Performs secondary `getWorkOrder` confirmation for work orders absent from `pool` (handling >250 or excluded orders).
   */
  async reconcileArchivedWorkerSessions(signal?: AbortSignal): Promise<SessionArchiveReconcileResult> {
    if (this.sessionArchiveReconcileInFlight) return this.sessionArchiveReconcileInFlight
    const run = this.reconcileArchivedWorkerSessionsInner(signal).finally(() => {
      if (this.sessionArchiveReconcileInFlight === run) {
        this.sessionArchiveReconcileInFlight = undefined
      }
    })
    this.sessionArchiveReconcileInFlight = run
    return run
  }

  private async reconcileArchivedWorkerSessionsInner(signal?: AbortSignal): Promise<SessionArchiveReconcileResult> {
    const out: SessionArchiveReconcileResult = {
      checked: 0,
      archived: 0,
      deferred: 0,
      skippedActive: 0,
      skippedPendingKb: 0,
      skippedGrace: 0,
    }
    const newlyArchivedItems: OpsArchiveNotifyItem[] = []
    // 1. Always drain any previously deferred post-turn archive/cleanup markers whose turn is now idle.
    for (const k of this.host.store.keys(KV.ops.pendingSessionArchiveByTicket)) {
      const tkId = k.slice(KV.ops.pendingSessionArchiveByTicket.prefix.length)
      if (!tkId || this.host.isTurnRunning(tkId)) continue
      const reason = this.host.store.get(KV.ops.pendingSessionArchiveByTicket(tkId))
      if (!reason) continue
      const res = await this.scheduleOrArchiveWorkerSession(tkId, reason)
      if (res === 'archived') {
        out.archived++
        newlyArchivedItems.push(this.buildArchiveNotifyItem(tkId, reason))
      } else if (res === 'deferred' || res === 'active') {
        out.deferred++
      }
    }

    const client = this.host.masterClient()
    const cfg = this.host.config()
    if (!client || !cfg || !this.host.archiveWorkerSession || !this.host.listUnarchivedWorkerSessions) {
      if (newlyArchivedItems.length > 0) {
        await this.notifyWorkerSessionsArchived('hourly_reconcile', newlyArchivedItems, signal)
      }
      return out
    }

    const unarchivedSessions = await this.host.listUnarchivedWorkerSessions()
    if (unarchivedSessions.length === 0) {
      if (newlyArchivedItems.length > 0) {
        await this.notifyWorkerSessionsArchived('hourly_reconcile', newlyArchivedItems, signal)
      }
      return out
    }

    // 2. Fetch ALL in-progress work orders from M via T (fail-closed if pool fetch errors or truncates).
    const activeWoIds = new Set<string>()
    let poolOffset = 0
    const pageLimit = 50
    const maxPages = 20
    let poolTruncated = false
    for (let page = 0; page < maxPages; page++) {
      let resp: Awaited<ReturnType<OpsApiClient['listPool']>>
      try {
        resp = await client.listPool({ limit: pageLimit, offset: poolOffset }, signal)
      } catch (err) {
        this.host.logger?.warn('[ops-archive] Skipping hourly session archive reconcile (listPool failed): %s', String(err))
        out.aborted = 'pool_fetch_failed'
        return out
      }
      if (!resp || typeof resp !== 'object') {
        out.aborted = 'pool_invalid_response'
        return out
      }
      const items = Array.isArray(resp.work_orders)
        ? resp.work_orders
        : Array.isArray(resp.items)
          ? resp.items
          : []
      for (const wo of items) {
        const id = String(wo?.work_order_id ?? wo?.id ?? '').trim()
        if (!id) continue
        if (!isTerminalWorkOrderState(wo)) activeWoIds.add(id)
      }
      if (resp.has_more !== true || items.length === 0) break
      const nextOff = Number(resp.next_offset)
      const nextOffset = Number.isFinite(nextOff) && nextOff > poolOffset ? Math.trunc(nextOff) : poolOffset + items.length
      if (nextOffset <= poolOffset) break
      poolOffset = nextOffset
      if (page === maxPages - 1) poolTruncated = true
    }
    if (poolTruncated) {
      this.host.logger?.warn('[ops-archive] Skipping hourly session archive reconcile: listPool truncated past %d pages', maxPages)
      out.aborted = 'pool_truncated'
      return out
    }

    // 3. Best-effort check pending closure knowledge summaries ONLY when at least one unarchived session is absent from `activeWoIds`.
    const hasMissingOrderCandidate = unarchivedSessions.some(sessionId => {
      const tkId = ticketOfSession(sessionId)
      if (!tkId || this.host.isTurnRunning(tkId)) return false
      const woId = this.resolveWorkOrderIdForTicket(tkId)
      return Boolean(woId && !activeWoIds.has(woId))
    })
    const pendingKbWoIds = new Set<string>()
    if (hasMissingOrderCandidate) {
      let kbOffset = 0
      for (let page = 0; page < 10; page++) {
        let overview: Record<string, unknown>
        try {
          overview = await client.getArchiveOverview({ limit: 50, offset: kbOffset }, signal)
        } catch {
          break
        }
        const jobs = Array.isArray(overview.jobs) ? (overview.jobs as Array<Record<string, unknown>>) : []
        for (const job of jobs) {
          const jobScope = String(job.env_scope ?? '').trim().toLowerCase()
          if (jobScope && jobScope !== cfg.envScope) continue
          const kbStatus = String(job.kb_summary_status ?? '').trim().toLowerCase()
          if (kbStatus === 'dispatched' || kbStatus === 'pending' || kbStatus === 'required') {
            const jWo = String(job.work_order_id ?? '').trim()
            if (jWo) pendingKbWoIds.add(jWo)
          }
        }
        if (overview.has_more !== true || jobs.length === 0) break
        const nextOff = Number(overview.next_offset)
        const nextOffset = Number.isFinite(nextOff) && nextOff > kbOffset ? Math.trunc(nextOff) : kbOffset + jobs.length
        if (nextOffset <= kbOffset) break
        kbOffset = nextOffset
      }
    }

    const nowMs = this.nowTimestampMs()
    const graceMs = this.host.archiveSessionGraceMs ?? SESSION_ARCHIVE_GRACE_PERIOD_MS
    const detailCheckCache = new Map<string, 'active' | 'terminal' | 'missing' | 'unknown'>()

    const confirmClosedOrMissing = async (woId: string): Promise<'active' | 'terminal' | 'missing' | 'unknown'> => {
      const cached = detailCheckCache.get(woId)
      if (cached) return cached
      try {
        const detail = await client.getWorkOrder(
          woId,
          {
            include_messages: false,
            include_files: false,
            include_events: false,
            include_checklist: false,
            include_plan: false,
            include_merged: false,
            include_runs: false,
            lite: true,
          },
          signal,
        )
        const verdict = isTerminalWorkOrderState(detail) ? 'terminal' : 'active'
        detailCheckCache.set(woId, verdict)
        return verdict
      } catch (err) {
        if (err instanceof OpsApiError && err.status === 404) {
          detailCheckCache.set(woId, 'missing')
          return 'missing'
        }
        detailCheckCache.set(woId, 'unknown')
        return 'unknown'
      }
    }

    let releasedAnyPoolWorker = false
    for (const sessionId of unarchivedSessions) {
      const ticketId = ticketOfSession(sessionId)
      if (!ticketId) continue
      out.checked++
      if (this.host.isTurnRunning(ticketId)) {
        out.skippedActive++
        continue
      }

      const woId = this.resolveWorkOrderIdForTicket(ticketId)
      const lease = this.host.leases.getByTicket(ticketId)
      const ticket = this.host.store.tickets.get(ticketId)

      if (woId) {
        if (activeWoIds.has(woId)) {
          out.skippedActive++
          continue
        }
        if (pendingKbWoIds.has(woId) || this.host.store.get(KV.ops.activeArchiveJobByWo(woId))) {
          out.skippedPendingKb++
          continue
        }

        const explicitDone = Boolean(
          this.host.store.get(KV.ops.pendingSessionArchiveByTicket(ticketId))
          || lease?.status === 'completed',
        )
        if (!explicitDone) {
          const newestIso = lease?.updatedAt || ticket?.updatedAt || ticket?.createdAt
          const newestMs = newestIso ? Date.parse(newestIso) : Number.NaN
          if (Number.isFinite(newestMs) && nowMs - newestMs < graceMs) {
            out.skippedGrace++
            continue
          }
        }

        const verdict = explicitDone ? 'terminal' : await confirmClosedOrMissing(woId)
        if (verdict !== 'terminal' && verdict !== 'missing') {
          out.skippedActive++
          continue
        }

        // Converge any lingering local lease/ticket for the closed/missing work order so heartbeats/streams stop cleanly.
        if (lease && lease.status !== 'completed' && lease.status !== 'stopped' && lease.status !== 'revoked') {
          const instKey = leaseKeyOf(lease)
          this.workerMcp.terminateInstance(instKey)
          this.transfers.abortInstanceTransfers(instKey, 'work_order_archived_reconcile')
          this.host.leases.updateControlStateByKey(instKey, {
            status: 'completed',
            workerToken: '',
            orderClosed: true,
            restartCheckSuppressed: true,
          })
          if (lease.workerRole === 'worker' && lease.poolWorkerId && this.host.workerPool) {
            const extracted = await this.host.extractOrderReflection?.({
              workOrderId: woId,
              poolWorkerId: lease.poolWorkerId,
              ticketId,
              signal,
            }).catch(() => undefined)
            await this.host.workerPool.releaseFromWorkOrder({
              poolWorkerId: lease.poolWorkerId,
              workOrderId: woId,
              releaseReason: verdict === 'missing' ? 'closed' : 'archived',
              ...(extracted ? { reflection: extracted } : {}),
              signal,
            }).catch(() => {})
            releasedAnyPoolWorker = true
          }
        } else {
          this.markOrderClosed(woId, cfg.envScope)
        }
        if (ticket && liveTicket(ticket)) {
          this.host.engine.stopTicket(ticketId, verdict === 'missing' ? 'work_order_not_found' : 'work_order_archived_reconcile')
        }

        const archiveReason = verdict === 'missing' ? 'reconcile_order_missing' : 'reconcile_order_archived'
        const res = await this.scheduleOrArchiveWorkerSession(ticketId, archiveReason)
        if (res === 'archived') {
          out.archived++
          newlyArchivedItems.push(this.buildArchiveNotifyItem(ticketId, archiveReason, woId))
        } else if (res === 'deferred' || res === 'active') {
          out.deferred++
        }
      } else {
        // Non-ops or orphaned `worker-*` session: ONLY archive if Ticket is gone or already ended (never touch live non-ops Tickets).
        if (ticket && liveTicket(ticket)) {
          out.skippedActive++
          continue
        }
        const res = await this.scheduleOrArchiveWorkerSession(ticketId, 'reconcile_orphan_ended_worker')
        if (res === 'archived') {
          out.archived++
          newlyArchivedItems.push(this.buildArchiveNotifyItem(ticketId, 'reconcile_orphan_ended_worker'))
        } else if (res === 'deferred' || res === 'active') {
          out.deferred++
        }
      }
    }
    if (releasedAnyPoolWorker && this.host.workerPool) {
      await this.host.workerPool.syncWithServer(signal).catch(() => {})
    }
    if (newlyArchivedItems.length > 0) {
      await this.notifyWorkerSessionsArchived('hourly_reconcile', newlyArchivedItems, signal)
    }
    return out
  }

  async markArchiveJobCompleted(woId: string, cleanupDir?: string, ticketIdArg?: string, reflectionSummary?: string): Promise<void> {
    const jobId = this.host.store.get(KV.ops.activeArchiveJobByWo(woId)) ?? woId
    this.host.store.set(KV.ops.kbCompletedByJob(jobId), new Date().toISOString())
    this.host.store.delete(KV.ops.activeArchiveJobByWo(woId))
    this.markOrderClosed(woId, this.envScope())
    const ticketId = ticketIdArg || this.host.leases.ticketIdFor(woId)
    const ticketIdsToArchive = new Set<string>()
    const poolIdsToRelease = new Set<string>()
    if (ticketId) ticketIdsToArchive.add(ticketId)
    const woLeases = this.host.leases.listByWo(woId, this.envScope())
    for (const woLease of woLeases) {
      if (woLease.ticketId) ticketIdsToArchive.add(woLease.ticketId)
      if (woLease.workerRole === 'worker' && woLease.poolWorkerId) {
        poolIdsToRelease.add(woLease.poolWorkerId)
      }
    }
    // CM-016: First release persistent Worker identity back to idle pool with redacted reflection
    // (NEVER destroy pool identity!), then cleanly terminate every single-order lease/hold on `woId`
    // BEFORE syncing the full pool snapshot so M immediately sees `pool_state='idle'`.
    if (this.host.workerPool) {
      const boundByWo = this.host.workerPool.findByWorkOrder(woId)
      if (boundByWo) poolIdsToRelease.add(boundByWo.poolWorkerId)
      for (const pid of poolIdsToRelease) {
        let finalReflection = reflectionSummary?.trim() || ''
        if (!finalReflection) {
          finalReflection = (await this.host.extractOrderReflection?.({
            workOrderId: woId,
            poolWorkerId: pid,
            ticketId,
          }).catch(() => undefined)) ?? ''
        }
        await this.host.workerPool.releaseFromWorkOrder({
          poolWorkerId: pid,
          workOrderId: woId,
          releaseReason: 'archived',
          ...(finalReflection ? { reflection: finalReflection } : {}),
        }).catch(() => {})
      }
    }
    for (const woLease of woLeases) {
      const instKey = leaseKeyOf(woLease)
      if (woLease.workerRole === 'worker' && woLease.poolWorkerId) {
        this.host.disarmPoolWorkerScene?.(woLease.poolWorkerId, woLease.ticketId ? { ticketId: woLease.ticketId } : undefined)
      }
      this.workerMcp.terminateInstance(instKey)
      this.transfers.abortInstanceTransfers(instKey, 'work_order_archived')
      if (woLease.status !== 'completed') {
        this.host.leases.updateControlStateByKey(instKey, {
          status: 'completed',
          workerToken: '',
          activeHold: null,
          grantSnapshot: null,
          orderClosed: true,
          restartCheckSuppressed: true,
        })
      }
    }
    if (this.host.workerPool && poolIdsToRelease.size > 0) {
      await this.host.workerPool.syncWithServer().catch(() => {})
    }
    if (ticketId) {
      const kbLease = this.host.leases.getByTicket(ticketId)
      if (kbLease) {
        await this.flushTokenUsageForInstance(leaseKeyOf(kbLease)).catch(() => {})
      }
      const ticket = this.host.store.tickets.get(ticketId)
      if (ticket && liveTicket(ticket)) {
        this.host.engine.stopTicket(ticketId, 'kb_summary_completed')
      }
      if (cleanupDir && this.host.stateDir) {
        if (this.host.isTurnRunning(ticketId)) {
          this.host.store.set(KV.ops.pendingWorkspaceCleanupByTicket(ticketId), cleanupDir)
          this.host.store.set(KV.ops.pendingWorkspaceCleanupByWo(woId), cleanupDir)
        } else {
          await this.host.archiver.cleanupWorkspace(cleanupDir, this.host.stateDir).catch(() => false)
          this.host.store.delete(KV.ops.pendingWorkspaceCleanupByTicket(ticketId))
          this.host.store.delete(KV.ops.pendingWorkspaceCleanupByWo(woId))
        }
      }
    }
    const archivedItems: OpsArchiveNotifyItem[] = []
    for (const tkId of ticketIdsToArchive) {
      const res = await this.scheduleOrArchiveWorkerSession(tkId, 'work_order_archived')
      if (res === 'archived') {
        archivedItems.push(this.buildArchiveNotifyItem(tkId, 'work_order_archived', woId))
      }
    }
    if (archivedItems.length > 0) {
      await this.notifyWorkerSessionsArchived('closure', archivedItems)
    }
  }
}

let activeLeaseProvider: (() => WorkerLeaseManager | undefined) | undefined

export const opsKind: SourceKind<OpsSourceConfig> = {
  kind: 'ops',
  title: { zh: 'Agent 中心 T（工单组织接入）', en: 'Agent Center T (Org Work Orders)' },
  description: {
    zh: '全量通过 Agent 中心 T 接入工单协作（零直连 M），支持独立组织 Worker 实例、定向事件流、MCP 二级目录与动态机台授权。',
    en: 'Routes 100% of work-order operations through Agent Center T (zero direct M calls) with independent org Worker instances, directed SSE streams, and L2 MCP.',
  },
  schema: OpsSourceConfigSchema,
  fields: [
    { key: 'baseUrl', type: 'text', label: { zh: 'Agent 中心 T 地址 (/personal-assistant/center/v1)', en: 'Agent Center T URL (/personal-assistant/center/v1)' } },
    { key: 'botToken', type: 'text', label: { zh: '组织主控凭据 (T Bearer Token)', en: 'Org Controller Token (T Bearer Token)' } },
    {
      key: 'envScope',
      type: 'select',
      label: { zh: '运行环境', en: 'Environment Scope' },
      options: [
        { value: 'prod', label: { zh: '正式生产 (prod)', en: 'Production (prod)' } },
        { value: 'demo', label: { zh: '演示隔离 (demo)', en: 'Demo (demo)' } },
      ],
    },
    { key: 'analysisHost', type: 'text', label: { zh: '本机分析主机名', en: 'Analysis Host Name' } },
    { key: 'autoClaimPool', type: 'switch', label: { zh: '默认自动接开放池新工单', en: 'Auto-dispatch open pool work orders' } },
    { key: 'cleanupWorkspaceOnClose', type: 'switch', label: { zh: '结案归档后自动清理本单临时目录', en: 'Clean temporary workspace after closure archive' } },
    { key: 'notifyArchiveDm', type: 'switch', label: { zh: 'Worker 会话归档后通过机台消息中心私聊通知', en: 'Send Mattermost DM via platform notifier when Worker sessions are archived' } },
    { key: 'archiveNotifyRecipient', type: 'text', advanced: true, label: { zh: '归档私聊接收人（Mattermost 用户名 / actor_id / 姓名，留空使用服务端默认管理员）', en: 'Archive DM recipient (Mattermost username / actor_id / name; blank uses server default)' } },
    { key: 'pollSeconds', type: 'number', advanced: true, min: 5, max: 300, label: { zh: '工单增量对账间隔 / 秒', en: 'Sync interval / seconds' } },
    { key: 'controlPollSeconds', type: 'number', advanced: true, min: 2, max: 60, label: { zh: '活跃 Worker 控制面轮询 / 秒', en: 'Control poll interval / seconds' } },
  ],
  health: ['ops', 'ops-sse', 'ops-workers'],
  find: query => {
    const ids = [...new Set(query.match(/\bWO-[A-Z0-9-]+\b/g) ?? [])]
    return { threads: ids.map(id => `ops:${id}`), terms: ids }
  },
  scope: () => ({ listened: true, observed: true, row: 'ops' }),
  channel: {
    allowed: () => true,
    send: async (_host, message: OutboundMessage) => {
      const woId = String(message.channel.address.workOrderId ?? '').trim()
      const leases = activeLeaseProvider?.()
      if (!woId || !leases) return 'gone'
      const lease = leases.get(woId)
      if (!lease || lease.workerRole === 'kb_summary' || lease.status === 'completed' || lease.status === 'revoked') return 'gone'
      await leases.clientForInstance(leaseKeyOf(lease)).postMessage(woId, message.text, message.id)
      return 'sent'
    },
    link: address => ({
      url: address.url ?? '',
      label: { zh: `工单 ${address.workOrderId ?? ''}`, en: `Work Order ${address.workOrderId ?? ''}` },
    }),
  },
  environment: {
    variables: [
      { key: 'DSH_OPS_BASE_URL', description: { zh: '当前接入的 Agent 中心 T 地址（不含凭据）', en: 'Configured Agent Center T URL (no credentials)' } },
      { key: 'DSH_OPS_ENV_SCOPE', description: { zh: '当前绑定运行环境（prod 或 demo）', en: 'Bound environment scope (prod or demo)' } },
      { key: 'DSH_OPS_WORK_ORDER_ID', description: { zh: '当前 Worker 绑定的工单号（WO-...）', en: 'Work-order ID bound to this Worker' } },
    ],
    values: ({ deployment, trigger }) => ({
      DSH_OPS_BASE_URL: deployment.ops.baseUrl,
      DSH_OPS_ENV_SCOPE: deployment.ops.envScope,
      DSH_OPS_WORK_ORDER_ID: trigger?.source === 'ops' ? String(trigger.meta.workOrderId ?? '') : '',
    }),
  },
}

export const name = 'dsh-ops-superagent-ops'
export const inject = ['orchestrator']

export function apply(ctx: Context): void {
  activeLeaseProvider = () => ctx.orchestrator.leases
  ctx.effect(() => () => { activeLeaseProvider = undefined }, 'ops: lease provider cleanup')
  ctx.effect(() => ctx.orchestrator.sources.register(opsKind), 'ops: source kind')
  ctx.effect(() => {
    const source = sourceContext(ctx.orchestrator, opsKind)
    const controller = new AbortController()
    const running = Promise.allSettled([
      watchControllerEvents(ctx, source, controller.signal),
      watchWorkerEventStreams(ctx, source, controller.signal),
      watchSyncAndControl(ctx, source, controller.signal),
    ])
    return async () => {
      controller.abort()
      await running
    }
  })
}

function isTerminalControllerBacklogError(error: unknown): error is OpsApiError {
  return error instanceof OpsApiError && (
    error.status === 400
    || error.status === 403
    || error.status === 404
    || error.status === 409
    || error.status === 410
    || error.status === 422
  )
}

function isEventOlderThanIso(eventCreatedAt: string | undefined, referenceIso: string | undefined): boolean {
  const evMs = eventCreatedAt ? Date.parse(eventCreatedAt) : Number.NaN
  const refMs = referenceIso ? Date.parse(referenceIso) : Number.NaN
  return Number.isFinite(evMs) && Number.isFinite(refMs) && evMs < refMs
}

export interface ConnectedCursorAction {
  /** When defined, immediately persist this cursor value to KV (`controllerEventCursorByEnv` / `workerEventCursorByInstance`). */
  persistCursor?: number
  /** When true, immediately abort the current SSE stream and reconnect without backoff using `persistCursor ?? 0`. */
  immediateReconnect: boolean
  /** When true, trigger hub-switch reconciliation (`reconcileAfterReconnect`). */
  reconcileHubSwitch: boolean
  reason?: string
}

/**
 * Evaluates a `connected` SSE frame against the client's sent/stored cursor and prior `hub_instance_id`.
 * Prevents permanent SSE cursor deadlock when migrating from legacy M (`lastEventId`) to T (`org_event_inbox`),
 * when T resets/rebuilds its DB (`sentCursor > maxEventId`), or when `hub_instance_id` changes mid-lifecycle.
 */
export function resolveConnectedCursorAction(params: {
  sentCursor: number
  storedCursor: number | undefined
  prevHubId?: string
  trackHubSwitch?: boolean
  ev: Pick<ControlEventEnvelope, 'hubInstanceId' | 'afterId' | 'requestedAfterId' | 'maxEventId' | 'cursorReset'>
}): ConnectedCursorAction {
  const { sentCursor, storedCursor, prevHubId, trackHubSwitch = false, ev } = params
  // 1. T already clamped this live SSE stream to a safe cursor (`cursor_reset: true`) -> sync local KV & keep streaming!
  if (ev.cursorReset === true) {
    const clamped = ev.afterId !== undefined && ev.afterId >= 0 ? ev.afterId : 0
    return {
      persistCursor: clamped,
      immediateReconnect: false,
      reconcileHubSwitch: Boolean(trackHubSwitch && ev.hubInstanceId && prevHubId && prevHubId !== ev.hubInstanceId),
      reason: 'server_cursor_reset',
    }
  }
  // 2. T reported `max_event_id` lower than our requested `after_id` without clamping -> reset to 0 & reconnect immediately!
  if (ev.maxEventId !== undefined && sentCursor > ev.maxEventId) {
    return {
      persistCursor: 0,
      immediateReconnect: true,
      reconcileHubSwitch: false,
      reason: 'cursor_exceeds_max_event_id',
    }
  }
  // 3. Hub instance switched (`prevHubId !== ev.hubInstanceId`) -> reset cursor to 0 & reconnect immediately if `sentCursor > 0`!
  if (trackHubSwitch && ev.hubInstanceId && prevHubId && prevHubId !== ev.hubInstanceId) {
    const needsReset = sentCursor > 0 || (storedCursor ?? 0) > 0
    return {
      ...(needsReset || storedCursor === undefined ? { persistCursor: 0 } : {}),
      immediateReconnect: sentCursor > 0,
      reconcileHubSwitch: true,
      reason: 'hub_instance_changed',
    }
  }
  // 4. First-ever hub tracking with a non-zero cursor -> reset to 0 & reconnect immediately so legacy cursors never stick!
  if (trackHubSwitch && ev.hubInstanceId && !prevHubId && sentCursor > 0) {
    return {
      persistCursor: 0,
      immediateReconnect: true,
      reconcileHubSwitch: false,
      reason: 'initial_hub_instance_reset',
    }
  }
  // 5. Initialize unset T cursor cleanly to 0 on healthy initial connect (and clear any stale legacy `lastEventId`)
  if (storedCursor === undefined && sentCursor === 0) {
    return {
      persistCursor: 0,
      immediateReconnect: false,
      reconcileHubSwitch: false,
    }
  }
  return {
    immediateReconnect: false,
    reconcileHubSwitch: false,
  }
}

/**
 * Executes one controller SSE connection attempt against T (`GET /events/stream`).
 * Strictly reads ONLY `KV.ops.controllerEventCursorByEnv(envScope)` (NEVER falling back to legacy M `KV.ops.lastEventId`),
 * and aborts + signals `immediateReconnect` whenever cursor reset/out-of-bounds is detected on `connected`.
 */
export async function runControllerSseAttempt(params: {
  state: Pick<Store, 'get' | 'set'>
  envScope: EnvScope
  client: Pick<OpsApiClient, 'streamAgentEvents'>
  opsController: Pick<
    OpsWorkOrderController,
    'clearTOutage' | 'setControllerSseConnected' | 'observeLiveStreamKeyKid' | 'syncWorkerPool' | 'reconcileAfterReconnect' | 'handleDirectedOrgEvent'
  >
  signal: AbortSignal
  allowImmediateReconnect?: boolean
  onConnected?: (ev: ControlEventEnvelope) => void
  logger?: { info?: (msg: string, ...args: unknown[]) => void; warn?: (msg: string, ...args: unknown[]) => void }
}): Promise<{ immediateReconnect: boolean; connected: boolean; reason?: string }> {
  const { state, envScope, client, opsController, signal, allowImmediateReconnect = true, onConnected, logger } = params
  // NEVER fall back to legacy M `KV.ops.lastEventId` (cross-source sequence deadlock root cause, CM-016)!
  const storedCursor = state.get(KV.ops.controllerEventCursorByEnv(envScope))
  const lastEventId = storedCursor !== undefined && Number.isFinite(storedCursor) && storedCursor > 0
    ? Math.trunc(storedCursor)
    : 0

  const streamAbort = new AbortController()
  const onParentAbort = () => streamAbort.abort()
  if (signal.aborted) streamAbort.abort()
  else signal.addEventListener('abort', onParentAbort, { once: true })

  let immediateReconnect = false
  let resetReason: string | undefined
  let connected = false

  try {
    await client.streamAgentEvents(lastEventId, streamAbort.signal, async ev => {
      if (ev.event === 'connected') {
        connected = true
        opsController.clearTOutage()
        opsController.setControllerSseConnected(true)
        opsController.observeLiveStreamKeyKid(ev.streamKeyKid, streamAbort.signal)
        const prevHubId = state.get(KV.ops.lastHubInstanceId)
        const decision = resolveConnectedCursorAction({
          sentCursor: lastEventId,
          storedCursor,
          prevHubId,
          trackHubSwitch: true,
          ev,
        })
        if (ev.hubInstanceId) {
          state.set(KV.ops.lastHubInstanceId, ev.hubInstanceId)
        }
        if (decision.persistCursor !== undefined) {
          state.set(KV.ops.controllerEventCursorByEnv(envScope), decision.persistCursor)
          state.set(KV.ops.lastEventId, decision.persistCursor)
        }
        if (decision.reconcileHubSwitch) {
          await opsController.reconcileAfterReconnect(signal).catch(() => {})
        }
        if (decision.immediateReconnect && allowImmediateReconnect) {
          immediateReconnect = true
          resetReason = decision.reason
          logger?.warn?.(
            '[ops-sse] Controller SSE cursor out-of-bounds/reset (%s: sent=%d, max=%s, hub=%s -> %s); aborting & reconnecting at after_id=%d immediately',
            decision.reason ?? 'cursor_reset',
            lastEventId,
            ev.maxEventId !== undefined ? String(ev.maxEventId) : 'unknown',
            prevHubId ?? '-',
            ev.hubInstanceId || '-',
            decision.persistCursor ?? 0,
          )
          streamAbort.abort()
          return
        }
        void opsController.syncWorkerPool(streamAbort.signal).catch(() => {})
        onConnected?.(ev)
        return
      }
      await opsController.handleDirectedOrgEvent(null, ev, streamAbort.signal)
    })
  } catch (error) {
    if (immediateReconnect && !signal.aborted) {
      return { immediateReconnect: true, connected, reason: resetReason }
    }
    throw error
  } finally {
    opsController.setControllerSseConnected(false)
    signal.removeEventListener('abort', onParentAbort)
  }

  return { immediateReconnect, connected, reason: resetReason }
}

async function watchControllerEvents(ctx: Context, source: SourceContext, signal: AbortSignal): Promise<void> {
  await source.ready
  if (!source.configured()) { source.report('ops-sse', health('paused', 'setupPending')); return }
  let backoffMs = 2_000
  let consecutiveImmediateResets = 0
  let skipReconcileOnce = false
  while (!signal.aborted) {
    const cfg = source.config<OpsSourceConfig>('ops')
    const opsController = ctx.orchestrator.opsController
    const client = ctx.orchestrator.opsClient?.()
    if (!cfg || !opsController || !client) {
      source.report('ops-sse', health('paused', 'sourceOff'))
      await delay(5_000, undefined, { signal }).catch(() => {})
      continue
    }
    try {
      // Offline recovery rule (Criterion 07 & 08): adopt legacy leases + reconcile T control-state BEFORE replaying events!
      if (!skipReconcileOnce) {
        await opsController.reconcileAfterReconnect(signal).catch(() => {})
      }
      skipReconcileOnce = false
      const res = await runControllerSseAttempt({
        state: source.state,
        envScope: cfg.envScope,
        client,
        opsController,
        signal,
        allowImmediateReconnect: consecutiveImmediateResets < 3,
        logger: ctx.logger,
        onConnected: ev => {
          backoffMs = 2_000
          consecutiveImmediateResets = 0
          source.report('ops-sse', { state: 'ready', detail: `T Controller SSE connected (${ev.envScope || cfg.envScope})`, at: new Date().toISOString() })
        },
      })
      if (res.immediateReconnect && !signal.aborted) {
        consecutiveImmediateResets++
        skipReconcileOnce = true
        backoffMs = 2_000
        continue
      }
    } catch (error) {
      opsController.setControllerSseConnected(false)
      if (!signal.aborted) {
        opsController.recordTOutage(error)
        source.report('ops-sse', {
          state: 'error',
          detail: opsController.formatOutageDetail('T 主控事件流异常'),
          at: new Date().toISOString(),
        })
      }
    }
    await delay(backoffMs, undefined, { signal }).catch(() => {})
    backoffMs = Math.min(backoffMs * 2, 60_000)
  }
}

async function watchWorkerEventStreams(ctx: Context, source: SourceContext, signal: AbortSignal): Promise<void> {
  await source.ready
  if (!source.configured()) { source.report('ops-workers', health('paused', 'setupPending')); return }

  const activeWatchers = new Map<string, { abort: AbortController; token: string; done: Promise<void> }>()

  const stopWatcher = (instKey: string) => {
    const entry = activeWatchers.get(instKey)
    if (!entry) return
    ctx.orchestrator.opsController?.setWorkerSseConnected(instKey, false)
    entry.abort.abort()
    activeWatchers.delete(instKey)
  }

  const spawnWorkerLoop = (instKey: string, token: string) => {
    const workerAbort = new AbortController()
    const onParentAbort = () => workerAbort.abort()
    signal.addEventListener('abort', onParentAbort, { once: true })

    const done = (async () => {
      let backoffMs = 1_500
      let connectedOnce = false
      let needsReconnectCatchup = false
      let consecutiveWorkerResets = 0
      try {
        while (!workerAbort.signal.aborted && !signal.aborted) {
          const opsController = ctx.orchestrator.opsController
          const leases = ctx.orchestrator.leases
          const lease = leases?.getByInstanceKey(instKey)
          if (!opsController || !leases || !lease || !lease.workerToken || lease.workerToken !== token) break
          if (lease.status === 'stopped' || lease.status === 'revoked' || lease.status === 'completed') break
          const workerClient = leases.clientForInstance(instKey)
          const storedWorkerCursor = source.state.get(KV.ops.workerEventCursorByInstance(instKey))
          const lastId = storedWorkerCursor !== undefined && Number.isFinite(storedWorkerCursor) && storedWorkerCursor > 0
            ? Math.trunc(storedWorkerCursor)
            : 0
          const attemptAbort = new AbortController()
          const onWorkerAbort = () => attemptAbort.abort()
          workerAbort.signal.addEventListener('abort', onWorkerAbort, { once: true })
          let immediateWorkerReconnect = false
          try {
            let streamClosed = false
            await workerClient.streamAgentEvents(lastId, attemptAbort.signal, async ev => {
              if (ev.event === 'connected') {
                backoffMs = 1_500
                const decision = resolveConnectedCursorAction({
                  sentCursor: lastId,
                  storedCursor: storedWorkerCursor,
                  trackHubSwitch: false,
                  ev,
                })
                if (decision.persistCursor !== undefined) {
                  source.state.set(KV.ops.workerEventCursorByInstance(instKey), decision.persistCursor)
                }
                if (decision.immediateReconnect && consecutiveWorkerResets < 3) {
                  immediateWorkerReconnect = true
                  consecutiveWorkerResets++
                  ctx.logger.warn(
                    '[ops-workers] Resetting out-of-bounds Worker SSE cursor on %s (%s: sent=%d -> %d) and reconnecting immediately',
                    instKey,
                    decision.reason ?? 'cursor_reset',
                    lastId,
                    decision.persistCursor ?? 0,
                  )
                  attemptAbort.abort()
                  return
                }
                consecutiveWorkerResets = 0
                opsController.setWorkerSseConnected(instKey, true)
                opsController.observeLiveStreamKeyKid(ev.streamKeyKid, attemptAbort.signal)
                const shouldCatchUp = needsReconnectCatchup || !opsController.hasInitialWorkerSynced(instKey)
                connectedOnce = true
                needsReconnectCatchup = false
                if (shouldCatchUp) {
                  const fresh = leases.getByInstanceKey(instKey)
                  if (fresh && fresh.status === 'active') {
                    await opsController.syncWorkOrderMessagesAndHold(fresh, attemptAbort.signal).catch(() => 0)
                  }
                }
                return
              }
              const res = await opsController.handleDirectedOrgEvent(instKey, ev, attemptAbort.signal)
              if (res.closed) {
                streamClosed = true
                workerAbort.abort()
              }
            })
            opsController.setWorkerSseConnected(instKey, false)
            if (immediateWorkerReconnect && !workerAbort.signal.aborted && !signal.aborted) {
              continue
            }
            if (connectedOnce && !streamClosed) needsReconnectCatchup = true
            if (streamClosed) break
          } catch (error) {
            opsController.setWorkerSseConnected(instKey, false)
            if (immediateWorkerReconnect && !workerAbort.signal.aborted && !signal.aborted) {
              continue
            }
            if (connectedOnce) needsReconnectCatchup = true
            if (workerAbort.signal.aborted || signal.aborted) break
            if (error instanceof OpsApiError && error.status === 401) {
              // Single Worker token revoked/stopped -> isolate and terminate ONLY this Worker!
              await opsController.handleDirectedOrgEvent(instKey, {
                seqId: 0,
                event: 'closed',
                hubInstanceId: '',
                envScope: lease.envScope ?? 'prod',
                runId: lease.runId,
                workOrderId: lease.woId,
                commandId: '',
                action: 'closed',
                instanceId: lease.instanceId,
                data: { code: 'auth', message: error.rawMessage },
              })
              break
            }
            opsController.recordTOutage(error)
          } finally {
            workerAbort.signal.removeEventListener('abort', onWorkerAbort)
          }
          await delay(backoffMs, undefined, { signal: workerAbort.signal }).catch(() => {})
          backoffMs = Math.min(backoffMs * 2, 30_000)
        }
      } finally {
        ctx.orchestrator.opsController?.setWorkerSseConnected(instKey, false)
        signal.removeEventListener('abort', onParentAbort)
        if (activeWatchers.get(instKey)?.abort === workerAbort) {
          activeWatchers.delete(instKey)
        }
      }
    })()

    activeWatchers.set(instKey, { abort: workerAbort, token, done })
  }

  try {
    while (!signal.aborted) {
      const cfg = source.config<OpsSourceConfig>('ops')
      const leases = ctx.orchestrator.leases
      const opsController = ctx.orchestrator.opsController
      if (!cfg || !leases || !opsController) {
        for (const keyName of [...activeWatchers.keys()]) stopWatcher(keyName)
        source.report('ops-workers', health('paused', 'sourceOff'))
        await delay(5_000, undefined, { signal }).catch(() => {})
        continue
      }

      const desired = new Map<string, string>()
      for (const lease of leases.listActive(cfg.envScope)) {
        if (lease.workerRole !== 'worker' || !lease.workerToken) continue
        if (lease.status !== 'active' && lease.status !== 'paused') continue
        // Never open a T SSE stream with a pre-migration M `opsworker_*` token before `adoptLegacyLeasesOnT` adopts it
        if (lease.tAdopted !== true && lease.workerToken.startsWith('opsworker_')) continue
        desired.set(leaseKeyOf(lease), lease.workerToken)
      }

      for (const [k, w] of [...activeWatchers.entries()]) {
        const wantTok = desired.get(k)
        if (!wantTok || wantTok !== w.token) stopWatcher(k)
      }
      for (const [k, tok] of desired.entries()) {
        if (!activeWatchers.has(k)) spawnWorkerLoop(k, tok)
      }

      const outage = opsController.getOutageReport()
      if (outage.degraded) {
        source.report('ops-workers', {
          state: 'error',
          detail: opsController.formatOutageDetail(`Worker 定向流受阻（活跃 ${activeWatchers.size}）`),
          at: new Date().toISOString(),
        })
      } else {
        source.report('ops-workers', {
          state: 'ready',
          detail: `Independent Worker T streams active: ${activeWatchers.size}`,
          at: new Date().toISOString(),
        })
      }

      await delay(2_000, undefined, { signal }).catch(() => {})
    }
  } finally {
    for (const keyName of [...activeWatchers.keys()]) stopWatcher(keyName)
    await Promise.allSettled([...activeWatchers.values()].map(w => w.done))
  }
}

async function watchSyncAndControl(ctx: Context, source: SourceContext, signal: AbortSignal): Promise<void> {
  await source.ready
  if (!source.configured()) { source.report('ops', health('paused', 'setupPending')); return }
  let lastFullSync = 0
  let lastHeartbeat = 0
  let lastArchiveReconcile = Date.now() - SESSION_ARCHIVE_RECONCILE_INTERVAL_MS + SESSION_ARCHIVE_INITIAL_DELAY_MS
  let failures = 0
  while (!signal.aborted) {
    const cfg = source.config<OpsSourceConfig>('ops')
    const opsController = ctx.orchestrator.opsController
    if (!cfg || !opsController) {
      source.report('ops', health('paused', 'sourceOff'))
      await delay(5_000, undefined, { signal }).catch(() => {})
      continue
    }
    try {
      await opsController.ensureLegacyMigrationOnce(signal)
      await opsController.pollActiveLeaseControls(signal)
      const nowMs = Date.now()
      if (nowMs - lastHeartbeat >= HEARTBEAT_INTERVAL_MS) {
        await opsController.sendActiveHeartbeats(signal)
        if (!opsController.hasLiveStreamVerifyKeys()) {
          await opsController.syncLiveStreamVerifyKeys(signal).catch(() => false)
        }
        lastHeartbeat = nowMs
      }
      if (nowMs - lastFullSync >= cfg.pollSeconds * 1000) {
        const stats = await opsController.syncOnce(signal)
        const pendingBindings = ctx.orchestrator.leases?.listPendingBindings(cfg.envScope) ?? []
        const conflicts = ctx.orchestrator.leases?.getMigrationConflicts() ?? []
        lastFullSync = nowMs
        failures = 0
        opsController.clearTOutage()
        const extra = [
          pendingBindings.length ? `等待中心绑定(${pendingBindings.length})` : '',
          conflicts.length ? `旧缓存待重查T(${conflicts.length})` : '',
        ].filter(Boolean).join(', ')
        source.report('ops', {
          state: 'ready',
          detail: `T Synced: +${stats.dispatched} orders, +${stats.messages} msgs${extra ? ` | ${extra}` : ''}`,
          at: new Date().toISOString(),
        })
      }
      if (nowMs - lastArchiveReconcile >= opsController.archiveReconcileIntervalMs()) {
        await opsController.reconcileArchivedWorkerSessions(signal).catch(err => {
          ctx.logger.warn('[ops-archive] Hourly Worker session archive reconciliation failed: %s', String(err))
        })
        lastArchiveReconcile = nowMs
      }
    } catch (error) {
      failures++
      if (OpsWorkOrderController.isTOrgOutageError(error)) {
        opsController.recordTOutage(error)
      }
      if (!signal.aborted) {
        source.report('ops', {
          state: 'error',
          detail: OpsWorkOrderController.isTOrgOutageError(error)
            ? opsController.formatOutageDetail(`T 同步失败 (${failures}x)`)
            : `T 同步失败 (${failures}x): ${error instanceof Error ? error.message : String(error)}`,
          at: new Date().toISOString(),
        })
      }
    }
    await delay(cfg.controlPollSeconds * 1000, undefined, { signal }).catch(() => {})
  }
}
