/**
 * Extracts real DSH Worker session transcripts (`snapshotEvents()` / `sessionController.inspect()`),
 * redacts all credential-like patterns, formats JSON + Markdown payloads, uploads them to
 * Agent Center T (`POST /org/work-orders/{wo_id}/worker-context`), and safely cleans up temporary work directories.
 */
import type { Context } from '@deepseek-ai/cordis'
import type { SessionId } from '@deepseek-ai/dsh-session'
import { rm } from 'node:fs/promises'
import { relative, resolve } from 'node:path'
import { readSessionEvents } from '../app/model-catalog.ts'
import { workRoot } from '../infra/environment.ts'
import type { PersistedSessionSeqRange } from '../kv.ts'
import type { WorkerLeaseManager } from './leases.ts'

const SECRET_PATTERNS: ReadonlyArray<RegExp> = [
  /\bopsbot_[A-Za-z0-9_.-]{4,}/g,
  /\bopsworker_[A-Za-z0-9_.-]{4,}/g,
  /\b(?:ctl|owk)_[A-Za-z0-9_.-]{6,}/g,
  /\bBearer\s+[A-Za-z0-9._~+/=-]{6,}/gi,
  /((?:X-Bot-Token|X-Agent-Session|Authorization)\s*[:=]\s*)\S+/gi,
  /-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----/g,
]

/** Replaces any token/bearer/private-key patterns with `[REDACTED]`. */
export function redactSecrets(input: string): string {
  let text = String(input ?? '')
  for (const pattern of SECRET_PATTERNS) {
    text = text.replace(pattern, (match, prefix?: string) => {
      if (typeof prefix === 'string' && /^(?:x-bot-token|x-agent-session|authorization)/i.test(prefix)) {
        return `${prefix}[REDACTED]`
      }
      if (/^bearer\s+/i.test(match)) return 'Bearer [REDACTED]'
      return '[REDACTED]'
    })
  }
  return text
}

function redactDeep(value: unknown): unknown {
  if (typeof value === 'string') return redactSecrets(value)
  if (Array.isArray(value)) return value.map(redactDeep)
  if (value && typeof value === 'object') {
    const out: Record<string, unknown> = {}
    for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
      out[k] = /token|secret|password|authorization/i.test(k) ? '[REDACTED]' : redactDeep(v)
    }
    return out
  }
  return value
}

export interface ArchivedMessageEntry {
  index: number
  type: string
  role: string
  text: string
  tools?: string[]
}

export interface ArchivedSessionSnapshot {
  sessionId: string
  capturedAt: string
  eventCount: number
  toolCallsCount: number
  entries: ArchivedMessageEntry[]
  jsonPayload: Record<string, unknown>
  markdown: string
}

function renderBlocks(content: unknown): { text: string; tools: string[] } {
  if (typeof content === 'string') return { text: redactSecrets(content), tools: [] }
  if (!Array.isArray(content)) return { text: '', tools: [] }
  const parts: string[] = []
  const tools: string[] = []
  for (const raw of content) {
    if (!raw || typeof raw !== 'object') continue
    const block = raw as Record<string, unknown>
    const btype = String(block.type ?? '')
    if (btype === 'reasoning') continue
    if (btype === 'text' && typeof block.text === 'string') {
      parts.push(redactSecrets(block.text))
    } else if (btype === 'tool_use' || btype === 'tool-call' || btype === 'tool_call') {
      const name = String(block.name ?? block.toolName ?? 'tool')
      tools.push(name)
      const argsPreview = redactSecrets(JSON.stringify(redactDeep(block.input ?? block.arguments ?? {}))).slice(0, 400)
      parts.push(`[Tool Call: ${name}] ${argsPreview}`)
    } else if (btype === 'tool_result' || btype === 'tool-result') {
      const name = String(block.name ?? block.toolName ?? 'tool')
      const body = typeof block.content === 'string'
        ? redactSecrets(block.content)
        : redactSecrets(JSON.stringify(redactDeep(block.content ?? block.output ?? '')))
      parts.push(`[Tool Result: ${name}] ${body.slice(0, 1000)}`)
    } else if (btype === 'image') {
      parts.push('[Image Attachment]')
    }
  }
  return { text: parts.join('\n').trim(), tools }
}

/** Filters session events strictly to those whose numeric `seq` falls inside one of `seqRanges` (CM-017 cross-order archive isolation). */
export function filterEventsBySeqRanges<T extends { seq?: unknown }>(
  events: readonly T[],
  seqRanges?: readonly PersistedSessionSeqRange[],
): T[] {
  if (!seqRanges || seqRanges.length === 0) return [...events]
  return events.filter(ev => {
    const seq = typeof ev?.seq === 'number' && Number.isFinite(ev.seq) ? ev.seq : Number.NaN
    if (!Number.isFinite(seq)) return false
    return seqRanges.some(r => seq >= r.fromSeq && (r.toSeq === undefined || seq <= r.toSeq))
  })
}

/** Extracts, redacts, archives, and cleans up per-work-order Worker conversation transcripts and workspaces. */
export class ContextArchiver {
  constructor(
    private readonly ctx: Pick<Partial<Context>, 'agents' | 'sessionController' | 'sessionPersistence'>,
    private readonly leases: WorkerLeaseManager,
  ) {}

  async extractSnapshot(
    sessionId: string,
    opts: { seqRanges?: readonly PersistedSessionSeqRange[] } = {},
  ): Promise<ArchivedSessionSnapshot> {
    const allEvents = await readSessionEvents(this.ctx, sessionId as SessionId)
    const rawEvents = opts.seqRanges && opts.seqRanges.length > 0
      ? filterEventsBySeqRanges(allEvents as ReadonlyArray<{ seq?: unknown }>, opts.seqRanges)
      : allEvents

    const entries: ArchivedMessageEntry[] = []
    let toolCallsCount = 0
    for (let i = 0; i < rawEvents.length; i++) {
      const ev = rawEvents[i] as unknown as Record<string, unknown>
      const etype = String(ev?.type ?? '')
      if (etype !== 'user/message' && etype !== 'assistant/message' && etype !== 'tool/result') continue
      const data = (ev.data ?? {}) as Record<string, unknown>
      const msg = (etype === 'user/message' ? data : (data.message ?? data)) as Record<string, unknown>
      const role = String(msg.role ?? (etype === 'user/message' ? 'user' : etype === 'tool/result' ? 'tool' : 'assistant'))
      const { text, tools } = renderBlocks(msg.content ?? msg.text)
      toolCallsCount += tools.length
      if (!text) continue
      entries.push({
        index: i,
        type: etype,
        role,
        text,
        ...(tools.length ? { tools } : {}),
      })
    }

    const capturedAt = new Date().toISOString()
    const mdLines = [
      `# DSH Worker 上下文归档`,
      ``,
      `- Session ID: \`${sessionId}\``,
      `- 采集时间: \`${capturedAt}\``,
      `- 有效消息条目: ${entries.length}（原始事件 ${rawEvents.length}，工具调用 ${toolCallsCount} 次）`,
      ``,
      ...entries.map((entry, idx) => `## #${idx + 1} [${entry.role}] (${entry.type})\n\n${entry.text}\n`),
    ]

    const jsonPayload: Record<string, unknown> = {
      source: 'dsh-ops-superagent',
      session_id: sessionId,
      captured_at: capturedAt,
      raw_event_count: rawEvents.length,
      entry_count: entries.length,
      tool_calls_count: toolCallsCount,
      entries,
    }

    return {
      sessionId,
      capturedAt,
      eventCount: entries.length,
      toolCallsCount,
      entries,
      jsonPayload,
      markdown: mdLines.join('\n'),
    }
  }

  async archive(
    woId: string,
    checkpointReason: 'hold' | 'archive' | 'handoff' | 'manual',
    opts: {
      sessionId: string
      ticketId?: string
      instanceKey?: string
      contextSummary?: string
      seqRanges?: readonly PersistedSessionSeqRange[]
      signal?: AbortSignal
    },
  ): Promise<Record<string, unknown>> {
    const lease = (opts.instanceKey ? this.leases.getByInstanceKey(opts.instanceKey) : undefined)
      ?? (opts.ticketId ? this.leases.getByTicket(opts.ticketId) : undefined)
      ?? this.leases.get(woId)
    const snapshot = await this.extractSnapshot(opts.sessionId, { seqRanges: opts.seqRanges })
    const summary = redactSecrets(
      opts.contextSummary?.trim()
      || `DSH Worker (${opts.sessionId}) ${checkpointReason} 检查点：共 ${snapshot.eventCount} 条对话、${snapshot.toolCallsCount} 次工具调用`,
    )
    const client = opts.instanceKey
      ? this.leases.clientForInstance(opts.instanceKey)
      : opts.ticketId
        ? this.leases.clientForTicket(opts.ticketId)
        : this.leases.clientFor(woId)
    return client.archiveWorkerContext(
      woId,
      {
        checkpoint_reason: checkpointReason,
        worker_session_id: opts.sessionId,
        context_summary: summary,
        worker_context_json: snapshot.jsonPayload,
        worker_context_markdown: snapshot.markdown,
        run_id: lease?.runId ?? '',
      },
      opts.signal,
    )
  }

  /**
   * Safely deletes a closed Ticket's temporary workspace directory ONLY when it is a strict child
   * of `<stateDir>/work` (never deletes `<stateDir>`, `<stateDir>/work`, or external paths).
   */
  async cleanupWorkspace(directory: string, stateDir: string): Promise<boolean> {
    if (!directory || !stateDir) return false
    const root = resolve(workRoot(stateDir))
    const target = resolve(directory)
    const rel = relative(root, target)
    if (!rel || rel.startsWith('..') || rel.includes(':\\') || rel.startsWith('/')) {
      return false
    }
    await rm(target, { recursive: true, force: true })
    return true
  }
}
