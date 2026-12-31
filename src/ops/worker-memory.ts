/**
 * Strictly Read-Only Work-Order Memory Extractor (`CM-016 v1.1`).
 *
 * Reads a persistent Worker's own local DSH `worker-*` session transcripts (both live in-memory
 * standby sessions and persisted/archived JSONL sessions) WITHOUT EVER writing back to or mutating
 * any work-order session, distills key symptoms, diagnostic tools, pitfalls, and real conclusions,
 * aggressively sanitizes all credentials/secrets/base64 images via `sanitizePoolMemoryText`, and
 * produces bounded Markdown digests for:
 * 1. `roam-<roamId>` initial context injection (current standby order + up to 2 recent orders, or
 *    1–3 recent historical orders for idle pool Workers).
 * 2. Substantive `memory.md` reflections on work-order archive/release and legacy Worker backfill.
 */
import type { SessionEvent } from '@deepseek-ai/dsh-session'
import { existsSync, readFileSync, statSync } from 'node:fs'
import { join, resolve } from 'node:path'
import { workerSessionId } from '../executor/dsh.ts'
import type { PersistedPoolWorkerProfile, PersistedSessionSeqRange, PersistedWorkerLease } from '../kv.ts'
import { filterEventsBySeqRanges } from './context-archive.ts'
import { poolWorkerSessionId, sanitizePoolMemoryText } from './worker-pool.ts'

const SAFE_SESSION_ID_RE = /^[A-Za-z0-9._-]{1,160}$/
const MAX_JSONL_READ_BYTES = 2 * 1024 * 1024
const DEFAULT_ROAM_TOTAL_CHARS = 7200
const DEFAULT_CURRENT_ORDER_CHARS = 3800
const DEFAULT_HISTORY_ORDER_CHARS = 1600
const DEFAULT_REFLECTION_CHARS = 1350

const BOOKKEEPING_TOOLS = new Set([
  'orchestrator_report',
  'ops_report_progress',
  'ops_finish_task',
  'ops_ack_control',
  'ops_reply_progress',
])

const PITFALL_PATTERN = /(?:失败|超时|报错|错误|异常|拒绝|无法|未通过|阻塞|卡住|权限不足|cancelled|timeout|timed out|denied|failed|error|401|403|404|409|500|502|503)/i

export interface WorkerMemoryTicketInfo {
  readonly id: string
  readonly title?: string
  readonly createdAt?: string
  readonly updatedAt?: string
}

export interface WorkerMemoryExtractorDeps {
  /** Strictly read-only reader returning events for a local DSH session ID (live or persisted/archived). */
  readonly readSessionEvents: (sessionId: string, signal?: AbortSignal) => Promise<readonly SessionEvent[]>
  /** Returns all known local work-order leases (active, paused, and historical terminal). */
  readonly listLeases: () => ReadonlyArray<PersistedWorkerLease>
  /** Optional lookup for local Ticket metadata (e.g. human-readable title). */
  readonly getTicket?: (ticketId: string) => WorkerMemoryTicketInfo | undefined
  /** Optional lookup for persistent Worker profile metadata. */
  readonly getProfile?: (poolWorkerId: string) => PersistedPoolWorkerProfile | undefined
  /** Optional lookup for per-(poolWorkerId, woId) session seq slices on unified `pool-worker-*` sessions (CM-017). */
  readonly getOrderSeqRanges?: (poolWorkerId: string, workOrderId: string) => readonly PersistedSessionSeqRange[] | undefined
  /** Optional extra directories to inspect read-only for `<sessionId>.jsonl` cold archives. */
  readonly extraJsonlDirs?: () => readonly string[]
}

export interface DistilledWorkOrderDigest {
  readonly workOrderId: string
  readonly title?: string
  readonly isCurrent: boolean
  readonly updatedAt?: string
  readonly eventCount: number
  readonly initialAsk?: string
  readonly recentUserTurns: string[]
  readonly toolsUsed: Array<{ name: string; count: number }>
  readonly pitfalls: string[]
  readonly kbSummary?: string
  readonly conclusions: string[]
}

export interface RoamWorkOrderMemoryResult {
  readonly markdown: string
  readonly workOrderIds: string[]
  readonly currentWorkOrderId?: string
  readonly orderCount: number
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined
}

function compareIsoDesc(a?: string, b?: string): number {
  const sa = String(a ?? '').trim()
  const sb = String(b ?? '').trim()
  if (sa === sb) return 0
  if (!sa) return 1
  if (!sb) return -1
  const ta = Date.parse(sa)
  const tb = Date.parse(sb)
  if (Number.isFinite(ta) && Number.isFinite(tb) && ta !== tb) {
    return tb - ta
  }
  return sb.localeCompare(sa)
}

function compactText(raw: string, maxChars: number): string {
  const sanitized = sanitizePoolMemoryText(raw)
    .replace(/\r\n/g, '\n')
    .replace(/[ \t]+\n/g, '\n')
    .replace(/\n{3,}/g, '\n\n')
    .trim()
  if (!sanitized) return ''
  if (sanitized.length <= maxChars) return sanitized
  return `${sanitized.slice(0, Math.max(24, maxChars - 1)).trimEnd()}…`
}

function stripSyntheticTriggerWrapper(text: string): string {
  const trimmed = text.trim()
  // Skip pure ask-first intake boilerplate if there's no real question beyond the template
  if (/^已接入工单\s+\S+.*请先轻量调用\s+ops_get_work_order/.test(trimmed)) {
    return ''
  }
  // Unwrap `[收到 @ 触发 | ...] <real message> （提示：休眠期间...）`
  let out = trimmed
    .replace(/^\[收到\s*@\s*触发[^\]]*\]\s*/m, '')
    .replace(/（提示：休眠期间工单内可能已有新的普通对话或共享区文件[^）]*）\s*$/m, '')
    .replace(/^【结案强制知识总结（只读模式）】[\s\S]*$/m, '')
    .trim()
  if (/^机台授权已(?:通过|确认|拒绝)/.test(out) && out.length < 220) {
    return ''
  }
  return out
}

function extractTextFromContent(content: unknown): string {
  if (typeof content === 'string') return content.trim()
  if (!Array.isArray(content)) return ''
  const parts: string[] = []
  for (const item of content) {
    const rec = asRecord(item)
    if (!rec) continue
    const btype = String(rec.type ?? '').trim().toLowerCase()
    if (btype === 'reasoning' || btype === 'image') continue
    if (btype === 'text' && typeof rec.text === 'string' && rec.text.trim()) {
      parts.push(rec.text.trim())
    }
  }
  return parts.join('\n').trim()
}

function tryParseArgs(raw: unknown): Record<string, unknown> {
  if (raw && typeof raw === 'object' && !Array.isArray(raw)) {
    return raw as Record<string, unknown>
  }
  if (typeof raw === 'string' && raw.trim().startsWith('{')) {
    try {
      const parsed = JSON.parse(raw)
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
        return parsed as Record<string, unknown>
      }
    } catch {
      // ignore non-JSON args
    }
  }
  return {}
}

/**
 * Strictly read-only JSONL fallback for cold/archived session logs on disk (`<dir>/<sessionId>.jsonl`).
 * Never writes, creates, or modifies any file, and strictly blocks path traversal.
 */
export function readColdSessionJsonlReadOnly(
  sessionId: string,
  dirs: readonly string[],
): SessionEvent[] {
  const cleanId = String(sessionId ?? '').trim()
  if (!cleanId || !SAFE_SESSION_ID_RE.test(cleanId)) return []
  for (const rawDir of dirs) {
    const baseDir = String(rawDir ?? '').trim()
    if (!baseDir) continue
    const root = resolve(baseDir)
    const candidates = [
      resolve(join(root, `${cleanId}.jsonl`)),
      resolve(join(root, 'archived', `${cleanId}.jsonl`)),
    ]
    for (const filePath of candidates) {
      if (!filePath.startsWith(root) || !existsSync(filePath)) continue
      try {
        const st = statSync(filePath)
        if (!st.isFile() || st.size <= 0) continue
        let raw = readFileSync(filePath, 'utf8')
        if (st.size > MAX_JSONL_READ_BYTES) {
          // Keep head (initial user context) + tail (latest conclusions)
          raw = `${raw.slice(0, 260_000)}\n${raw.slice(-760_000)}`
        }
        const events: SessionEvent[] = []
        for (const line of raw.split(/\r?\n/)) {
          const trimmed = line.trim()
          if (!trimmed || !trimmed.startsWith('{')) continue
          try {
            const parsed = JSON.parse(trimmed) as Record<string, unknown>
            const candidate = (parsed.event && typeof parsed.event === 'object' && !Array.isArray(parsed.event))
              ? (parsed.event as Record<string, unknown>)
              : parsed
            if (typeof candidate.type === 'string' && candidate.type) {
              events.push(candidate as unknown as SessionEvent)
            }
          } catch {
            // Skip malformed or partially sliced boundary lines
          }
        }
        if (events.length > 0) return events
      } catch {
        // Non-fatal; continue to next candidate
      }
    }
  }
  return []
}

/** Distills one work order's DSH `SessionEvent[]` stream(s) into a compact, sanitized troubleshooting digest. */
export function distillWorkOrderEvents(
  workOrderId: string,
  events: readonly SessionEvent[],
  meta: { title?: string; isCurrent?: boolean; updatedAt?: string } = {},
): DistilledWorkOrderDigest {
  let initialAsk: string | undefined
  const userTurns: string[] = []
  const toolCounts = new Map<string, number>()
  const pitfalls: string[] = []
  const seenPitfalls = new Set<string>()
  const outgoingMessages: string[] = []
  const assistantTexts: string[] = []
  let kbSummary: string | undefined

  const recordTool = (rawName: string, args: Record<string, unknown>) => {
    const base = String(rawName ?? '').trim()
    if (!base || BOOKKEEPING_TOOLS.has(base)) return
    let label = base
    if (base === 'ops_hub_execute' || base === 'f2_call' || base === 'f2_machine_call_tool') {
      const inner = String(args.tool ?? args.tool_name ?? '').trim()
      if (inner) label = `${base}(${inner.slice(0, 48)})`
    }
    toolCounts.set(label, (toolCounts.get(label) ?? 0) + 1)
  }

  const pushPitfall = (label: string, snippet: string) => {
    const clean = compactText(snippet, 160)
    if (!clean) return
    const formatted = label ? `${label}：${clean}` : clean
    const normKey = formatted.slice(0, 60)
    if (seenPitfalls.has(normKey) || pitfalls.length >= 3) return
    seenPitfalls.add(normKey)
    pitfalls.push(formatted)
  }

  for (const rawEv of events) {
    const ev = asRecord(rawEv)
    if (!ev) continue
    const etype = String(ev.type ?? '').trim()
    const data = asRecord(ev.data) ?? {}

    if (etype === 'user/message') {
      const msg = asRecord(data.message) ?? data
      const rawText = extractTextFromContent(msg.content ?? msg.text)
      const cleaned = stripSyntheticTriggerWrapper(rawText)
      const sanitized = compactText(cleaned, 320)
      if (!sanitized) continue
      if (!initialAsk) {
        initialAsk = sanitized
      } else if (userTurns.at(-1) !== sanitized) {
        userTurns.push(sanitized)
      }
      continue
    }

    if (etype === 'assistant/message') {
      const msg = asRecord(data.message) ?? data
      const content = msg.content
      if (Array.isArray(content)) {
        const textParts: string[] = []
        for (const item of content) {
          const block = asRecord(item)
          if (!block) continue
          const btype = String(block.type ?? '').trim().toLowerCase()
          if (btype === 'reasoning' || btype === 'image') continue
          if (btype === 'text' && typeof block.text === 'string' && block.text.trim()) {
            textParts.push(block.text.trim())
            continue
          }
          if (btype === 'tool_use' || btype === 'tool-call' || btype === 'tool_call') {
            const tname = String(block.name ?? block.toolName ?? '').trim()
            const args = tryParseArgs(block.input ?? block.arguments)
            recordTool(tname, args)
            if (tname === 'ops_post_message' && typeof args.text === 'string') {
              const postText = compactText(args.text, 550)
              if (postText) outgoingMessages.push(postText)
            } else if (tname === 'ops_submit_knowledge_summary') {
              const title = typeof args.title === 'string' ? compactText(args.title, 120) : ''
              const md = typeof args.markdown_content === 'string' ? compactText(args.markdown_content, 680) : ''
              const combined = [title ? `总结标题：${title}` : '', md].filter(Boolean).join('\n')
              if (combined) kbSummary = combined
            }
          }
        }
        const joined = compactText(textParts.join('\n'), 450)
        if (joined && joined.length >= 16) assistantTexts.push(joined)
      } else if (typeof content === 'string') {
        const text = compactText(content, 450)
        if (text && text.length >= 16) assistantTexts.push(text)
      }
      continue
    }

    if (etype === 'tool/result') {
      const msg = asRecord(data.message) ?? data
      const tname = String(data.toolName ?? data.name ?? msg.name ?? '').trim()
      const isErr = data.isError === true || msg.isError === true
      let bodyText = ''
      if (typeof msg.content === 'string') {
        bodyText = msg.content
      } else if (Array.isArray(msg.content)) {
        const chunks: string[] = []
        for (const item of msg.content) {
          const block = asRecord(item)
          if (!block) continue
          if (block.type === 'text' && typeof block.text === 'string') chunks.push(block.text)
          else if ((block.type === 'tool_result' || block.type === 'tool-result') && block.content !== undefined) {
            chunks.push(typeof block.content === 'string' ? block.content : JSON.stringify(block.content))
          }
        }
        bodyText = chunks.join(' ')
      } else if (data.output !== undefined) {
        bodyText = typeof data.output === 'string' ? data.output : JSON.stringify(data.output)
      }
      if (!bodyText) continue
      const lower = bodyText.toLowerCase()
      const looksLikeError = isErr
        || lower.includes('"ok":false')
        || lower.includes('"ok": false')
        || lower.includes('"status":"failed"')
        || lower.includes('"status": "failed"')
        || (PITFALL_PATTERN.test(bodyText) && bodyText.length < 1800)
      if (looksLikeError && tname !== 'ops_reply_progress') {
        pushPitfall(tname || '工具调用', bodyText)
      }
    }
  }

  const toolsUsed = [...toolCounts.entries()]
    .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
    .slice(0, 10)
    .map(([name, count]) => ({ name, count }))

  // Prefer actual outgoing `ops_post_message` replies as conclusions; fall back to assistant text blocks
  const rawConclusions = outgoingMessages.length > 0 ? outgoingMessages : assistantTexts
  const dedupedConclusions: string[] = []
  for (const item of rawConclusions.slice(-3)) {
    if (!dedupedConclusions.includes(item)) dedupedConclusions.push(item)
  }

  return {
    workOrderId,
    ...(meta.title ? { title: compactText(meta.title, 120) } : {}),
    isCurrent: Boolean(meta.isCurrent),
    ...(meta.updatedAt ? { updatedAt: meta.updatedAt } : {}),
    eventCount: events.length,
    ...(initialAsk ? { initialAsk } : {}),
    recentUserTurns: userTurns.slice(-2),
    toolsUsed,
    pitfalls,
    ...(kbSummary ? { kbSummary } : {}),
    conclusions: dedupedConclusions,
  }
}

/** Formats a distilled work-order digest into a concise substantive reflection for `memory.md` and `memory_summary_md`. */
export function formatOrderReflectionDigest(
  digest: DistilledWorkOrderDigest,
  maxChars = DEFAULT_REFLECTION_CHARS,
): string | undefined {
  const hasRealContent = Boolean(
    digest.kbSummary
    || digest.conclusions.length > 0
    || digest.initialAsk
    || digest.toolsUsed.length > 0
    || digest.pitfalls.length > 0,
  )
  if (!hasRealContent) return undefined

  const lines: string[] = []
  if (digest.title) lines.push(`- 工单主题：${digest.title}`)
  if (digest.initialAsk) lines.push(`- 现场现象/诉求：${compactText(digest.initialAsk, 240)}`)
  if (digest.toolsUsed.length > 0) {
    lines.push(`- 关键排查工具：${digest.toolsUsed.slice(0, 6).map(t => `${t.name}×${t.count}`).join('、')}`)
  }
  if (digest.pitfalls.length > 0) {
    lines.push(`- 踩坑/阻塞记录：${digest.pitfalls.slice(0, 2).join('；')}`)
  }
  if (digest.kbSummary) {
    lines.push(`- 结案知识总结摘录：\n${compactText(digest.kbSummary, 550)}`)
  } else if (digest.conclusions.length > 0) {
    const latest = digest.conclusions.at(-1)!
    lines.push(`- 排查结论与处理要点：${compactText(latest, 520)}`)
  }
  return compactText(lines.join('\n'), maxChars) || undefined
}

/** Formats a distilled work-order digest into a rich read-only context card for `roam-<roamId>` prompt injection. */
export function formatRoamOrderContextCard(
  digest: DistilledWorkOrderDigest,
  maxChars: number,
): string | undefined {
  const hasRealContent = Boolean(
    digest.kbSummary
    || digest.conclusions.length > 0
    || digest.initialAsk
    || digest.recentUserTurns.length > 0
    || digest.toolsUsed.length > 0
    || digest.pitfalls.length > 0,
  )
  if (!hasRealContent) return undefined

  const roleTag = digest.isCurrent ? '当前在办待命' : '历史经手工单'
  const titlePart = digest.title ? ` — ${digest.title}` : ''
  const lines: string[] = [`### ${digest.workOrderId}（${roleTag}）${titlePart}`]
  if (digest.initialAsk) {
    lines.push(`- **现象与诉求**：${compactText(digest.initialAsk, 320)}`)
  }
  if (digest.toolsUsed.length > 0) {
    lines.push(`- **排查手段与工具**：${digest.toolsUsed.map(t => `${t.name}×${t.count}`).join('、')}`)
  }
  if (digest.pitfalls.length > 0) {
    lines.push(`- **遇到的卡点/踩坑**：${digest.pitfalls.join('；')}`)
  }
  if (digest.recentUserTurns.length > 0) {
    lines.push(`- **近期工程师追问/互动**：${digest.recentUserTurns.map(t => compactText(t, 180)).join(' | ')}`)
  }
  if (digest.kbSummary) {
    lines.push(`- **结案总结摘录**：${compactText(digest.kbSummary, 600)}`)
  }
  if (digest.conclusions.length > 0) {
    lines.push('- **你近期的对外回复与结论**：')
    for (const c of digest.conclusions.slice(-2)) {
      lines.push(`  - ${compactText(c, 480).replace(/\n+/g, ' / ')}`)
    }
  }
  return compactText(lines.join('\n'), maxChars) || undefined
}

/**
 * Coordinates strictly read-only extraction of a persistent Worker's real local work-order session memory
 * (live standby sessions + archived persisted sessions + cold JSONL fallback) for both roaming injection
 * and substantive `memory.md` reflections/backfill.
 */
export class WorkerMemoryExtractor {
  constructor(private readonly deps: WorkerMemoryExtractorDeps) {}

  private async readEventsForSession(sessionId: string, signal?: AbortSignal): Promise<readonly SessionEvent[]> {
    const cleanId = String(sessionId ?? '').trim()
    if (!cleanId) return []
    try {
      const liveOrPersisted = await this.deps.readSessionEvents(cleanId, signal)
      if (liveOrPersisted && liveOrPersisted.length > 0) {
        return liveOrPersisted
      }
    } catch {
      // Fall through to cold JSONL read-only fallback
    }
    const extraDirs = this.deps.extraJsonlDirs?.() ?? []
    if (extraDirs.length > 0) {
      return readColdSessionJsonlReadOnly(cleanId, extraDirs)
    }
    return []
  }

  /** Resolves all local leases belonging to `workOrderId` for `poolWorkerId` (never stealing another Worker's leases). */
  private findLeasesForOrder(workOrderId: string, poolWorkerId?: string): PersistedWorkerLease[] {
    const wo = String(workOrderId ?? '').trim()
    if (!wo) return []
    const pid = String(poolWorkerId ?? '').trim()
    const matching = this.deps.listLeases().filter(l => l.woId === wo)
    if (matching.length === 0) return []
    // Prefer leases explicitly bound to `pid`, then unbound legacy worker leases, plus optional `kb_summary` on same order
    const owned = matching.filter(l => l.workerRole === 'worker' && pid && l.poolWorkerId === pid)
    const unbound = matching.filter(l => l.workerRole === 'worker' && !l.poolWorkerId)
    const kb = matching.filter(l => l.workerRole === 'kb_summary')
    const primary = owned.length > 0 ? owned : (pid ? unbound : matching.filter(l => l.workerRole === 'worker'))
    return [...primary, ...kb].sort((a, b) => compareIsoDesc(a.updatedAt, b.updatedAt))
  }

  /** Extracts a distilled digest for a single work order from its local `worker-*` session(s). */
  async extractWorkOrderDigest(opts: {
    workOrderId: string
    poolWorkerId?: string
    ticketId?: string
    isCurrent?: boolean
    signal?: AbortSignal
  }): Promise<DistilledWorkOrderDigest | undefined> {
    const woId = String(opts.workOrderId ?? '').trim()
    if (!woId || woId.startsWith('ROAM:')) return undefined

    const candidateTicketIds: string[] = []
    const pushTicket = (tid: string | undefined) => {
      const clean = String(tid ?? '').trim()
      if (clean && !candidateTicketIds.includes(clean)) candidateTicketIds.push(clean)
    }
    pushTicket(opts.ticketId)
    const leases = this.findLeasesForOrder(woId, opts.poolWorkerId)
    for (const lease of leases) pushTicket(lease.ticketId)

    let title: string | undefined
    let updatedAt: string | undefined = leases[0]?.updatedAt
    const mergedEvents: SessionEvent[] = []
    const effectivePoolId = String(opts.poolWorkerId ?? leases.find(l => l.poolWorkerId)?.poolWorkerId ?? '').trim()
    if (effectivePoolId && this.deps.getOrderSeqRanges) {
      const seqRanges = this.deps.getOrderSeqRanges(effectivePoolId, woId)
      if (seqRanges && seqRanges.length > 0) {
        const poolEvents = await this.readEventsForSession(poolWorkerSessionId(effectivePoolId), opts.signal)
        const sliced = filterEventsBySeqRanges(poolEvents as ReadonlyArray<SessionEvent & { seq?: unknown }>, seqRanges)
        if (sliced.length > 0) mergedEvents.push(...sliced)
      }
    }
    for (const tid of candidateTicketIds.slice(0, 3)) {
      const ticket = this.deps.getTicket?.(tid)
      if (!title && ticket?.title) title = ticket.title
      if (!updatedAt && ticket?.updatedAt) updatedAt = ticket.updatedAt
      const evs = await this.readEventsForSession(workerSessionId(tid), opts.signal)
      if (evs.length > 0) mergedEvents.push(...evs)
    }
    if (mergedEvents.length === 0) return undefined

    return distillWorkOrderEvents(woId, mergedEvents, {
      title,
      isCurrent: opts.isCurrent,
      updatedAt,
    })
  }

  /** Extracts a substantive sanitized troubleshooting reflection for `memory.md` / `releaseFromWorkOrder` / legacy backfill. */
  async extractOrderReflection(opts: {
    workOrderId: string
    poolWorkerId?: string
    ticketId?: string
    signal?: AbortSignal
  }): Promise<string | undefined> {
    const digest = await this.extractWorkOrderDigest(opts)
    if (!digest) return undefined
    return formatOrderReflectionDigest(digest, DEFAULT_REFLECTION_CHARS)
  }

  /**
   * Builds bounded, sanitized real work-order memory Markdown for `roam-<roamId>` prompt injection:
   * - Standby bound Worker: prioritizes its active work order + up to 2 recent historical orders.
   * - Idle pool Worker: loads 1–3 most recently served historical orders (including archived JSONL sessions).
   */
  async buildRoamWorkOrderMemory(opts: {
    profileId: string
    currentWorkOrderId?: string
    recentWorkOrderIds?: readonly string[]
    maxOrders?: number
    maxTotalChars?: number
    signal?: AbortSignal
  }): Promise<RoamWorkOrderMemoryResult> {
    const profileId = String(opts.profileId ?? '').trim()
    if (!profileId) return { markdown: '', workOrderIds: [], orderCount: 0 }

    const maxOrders = Math.max(1, Math.min(3, opts.maxOrders ?? 3))
    const maxTotalChars = Math.max(1200, opts.maxTotalChars ?? DEFAULT_ROAM_TOTAL_CHARS)
    const profile = this.deps.getProfile?.(profileId)
    const allLeases = this.deps.listLeases()
    const ownedWorkerLeases = allLeases
      .filter(l => l.workerRole === 'worker' && l.poolWorkerId === profileId && Boolean(l.woId))
      .sort((a, b) => compareIsoDesc(a.updatedAt, b.updatedAt))

    const liveStandbyLease = ownedWorkerLeases.find(
      l => (l.status === 'active' || l.status === 'paused') && !l.removedFromOrder && !l.adminOverrideStopped,
    )
    const currentWoId = String(
      opts.currentWorkOrderId?.trim()
      || liveStandbyLease?.woId
      || profile?.currentWorkOrderId
      || '',
    ).trim() || undefined

    const orderedWoIds: string[] = []
    const pushWo = (wo: string | undefined) => {
      const clean = String(wo ?? '').trim()
      if (!clean || clean.startsWith('ROAM:') || orderedWoIds.includes(clean)) return
      orderedWoIds.push(clean)
    }
    // Priority 1: active standby work order
    pushWo(currentWoId)
    // Priority 2: M/T wake/context hints
    for (const wo of opts.recentWorkOrderIds ?? []) pushWo(wo)
    // Priority 3: local leases owned by `profileId` (newest first)
    for (const l of ownedWorkerLeases) pushWo(l.woId)
    // Priority 4: persisted profile `recentWorkOrderIds`
    for (const wo of profile?.recentWorkOrderIds ?? []) pushWo(wo)

    const cards: string[] = []
    const loadedWoIds: string[] = []
    let remainingChars = maxTotalChars

    for (const woId of orderedWoIds) {
      if (cards.length >= maxOrders || remainingChars < 400) break
      if (opts.signal?.aborted) break
      const isCurrent = Boolean(currentWoId && woId === currentWoId)
      const digest = await this.extractWorkOrderDigest({
        workOrderId: woId,
        poolWorkerId: profileId,
        ticketId: isCurrent ? liveStandbyLease?.ticketId : undefined,
        isCurrent,
        signal: opts.signal,
      })
      if (!digest) continue
      const cardBudget = Math.min(
        remainingChars,
        isCurrent ? DEFAULT_CURRENT_ORDER_CHARS : DEFAULT_HISTORY_ORDER_CHARS,
      )
      const card = formatRoamOrderContextCard(digest, cardBudget)
      if (!card) continue
      cards.push(card)
      loadedWoIds.push(woId)
      remainingChars -= card.length + 2
    }

    return {
      markdown: cards.join('\n\n'),
      workOrderIds: loadedWoIds,
      ...(currentWoId ? { currentWorkOrderId: currentWoId } : {}),
      orderCount: cards.length,
    }
  }
}
