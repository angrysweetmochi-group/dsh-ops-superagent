/**
 * Shared public work-order reply classification & deduplication helpers (CM-077).
 *
 * Prevents double-posting across direct tools (`ops_post_message`, `ops_reply_progress`,
 * `ops_report_work`), `ops_hub_execute`-wrapped chat tools, mid-turn steer fallback forwarding,
 * and concurrent dynamic progress replies — including when T/M prepends `[第N步]` / stage prefixes.
 */
import { createHash } from 'node:crypto'

export type PublicChatReplyKind = 'post_message' | 'reply_progress'

export interface PublicChatToolClassification {
  readonly isChat: boolean
  readonly kind?: PublicChatReplyKind
  readonly extractedText?: string
  readonly effectiveTool?: string
}

/**
 * Leading step/stage bracket tags prepended by T/M or models (e.g. `[第15步]`, `[第15/20步 · 等待工具]`,
 * `[step 3]`, `[等待工具]`, `[处理中]`, `[working]`). Deliberately excludes user-facing tags such as
 * `[表情:名称]` or `【根因分析】`.
 */
const LEADING_STEP_OR_STAGE_PREFIX_RE =
  /^(?:\s*[[【]\s*(?:第\s*\d+(?:\s*\/\s*\d+)?\s*步|step\s*\d+(?:\s*\/\s*\d+)?|处理中|等待工具|等待审批|重试中|阻塞|阶段进度|进度更新|进度同步|working|waiting_tool|waiting_approval|retrying|blocked)(?:\s*[·•|:\-：]\s*[^\]】]{0,40})?\s*[\]】])+\s*/i

/**
 * Normalizes a public work-order reply for duplicate detection:
 * strips leading `[第N步]` / stage prefixes, unifies line endings, and collapses whitespace so
 * `[第15步] 正文` and `正文` produce the exact same fingerprint.
 */
export function normalizePublicReplyTextForDedup(raw: string): string {
  if (typeof raw !== 'string') return ''
  let text = raw.replace(/\r\n?/g, '\n').trim()
  if (!text) return ''
  text = text.replace(LEADING_STEP_OR_STAGE_PREFIX_RE, '').trim()
  if (!text) return ''
  return text
    .replace(/[ \t]+\n/g, '\n')
    .replace(/\n[ \t]+/g, '\n')
    .replace(/[ \t]{2,}/g, ' ')
    .replace(/\n{3,}/g, '\n\n')
    .trim()
}

/** Computes normalized text and a stable 24-hex SHA-256 fingerprint for same-turn duplicate detection. */
export function publicReplyDedupHash(raw: string): { norm: string; hash: string } {
  const norm = normalizePublicReplyTextForDedup(raw)
  if (!norm) return { norm: '', hash: '' }
  const hash = createHash('sha256').update(norm, 'utf8').digest('hex').slice(0, 24)
  return { norm, hash }
}

function parseArgsRecord(rawArgs: unknown): Record<string, unknown> | undefined {
  if (rawArgs && typeof rawArgs === 'object' && !Array.isArray(rawArgs)) {
    return rawArgs as Record<string, unknown>
  }
  if (typeof rawArgs === 'string') {
    const trimmed = rawArgs.trim()
    if (!trimmed.startsWith('{')) return undefined
    try {
      const parsed = JSON.parse(trimmed)
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
        return parsed as Record<string, unknown>
      }
    } catch {
      return undefined
    }
  }
  return undefined
}

function extractChatText(args: Record<string, unknown> | undefined, kind: PublicChatReplyKind): string | undefined {
  if (!args) return undefined
  if (kind === 'reply_progress') {
    const primary = typeof args.message === 'string' && args.message.trim()
      ? args.message.trim()
      : (typeof args.text === 'string' && args.text.trim() ? args.text.trim() : '')
    if (!primary) return undefined
    const nextStep = typeof args.next_step === 'string' && args.next_step.trim() ? args.next_step.trim() : ''
    return nextStep ? `${primary}\n${nextStep}` : primary
  }
  const text = typeof args.text === 'string' && args.text.trim()
    ? args.text.trim()
    : (typeof args.message === 'string' && args.message.trim() ? args.message.trim() : '')
  return text || undefined
}

/**
 * Classifies whether a tool invocation posts a public message into the work-order chat stream.
 * Recognizes direct tools (`ops_post_message`, `ops_reply_progress`, `ops_report_work(action="reply")`,
 * `workorder_*` aliases) AND indirect `ops_hub_execute` calls wrapping any of those tools.
 */
export function classifyPublicChatToolCall(
  toolName: string,
  rawArgs?: unknown,
  depth = 0,
): PublicChatToolClassification {
  const lower = String(toolName ?? '').trim().toLowerCase()
  if (!lower || depth > 2) return { isChat: false }
  const args = parseArgsRecord(rawArgs)

  if (lower === 'ops_hub_execute') {
    const innerTool = typeof args?.tool === 'string' ? args.tool.trim() : ''
    if (!innerTool) return { isChat: false }
    return classifyPublicChatToolCall(innerTool, args?.arguments, depth + 1)
  }

  if (lower === 'ops_post_message' || lower === 'workorder_post_message') {
    return {
      isChat: true,
      kind: 'post_message',
      effectiveTool: lower,
      extractedText: extractChatText(args, 'post_message'),
    }
  }

  if (lower === 'ops_reply_progress' || lower === 'workorder_reply_progress') {
    return {
      isChat: true,
      kind: 'reply_progress',
      effectiveTool: lower,
      extractedText: extractChatText(args, 'reply_progress'),
    }
  }

  if (lower === 'ops_report_work' || lower === 'workorder_report_work') {
    const action = typeof args?.action === 'string' ? args.action.trim().toLowerCase() : ''
    if (action === 'reply') {
      return {
        isChat: true,
        kind: 'post_message',
        effectiveTool: lower,
        extractedText: extractChatText(args, 'post_message'),
      }
    }
    return { isChat: false }
  }

  return { isChat: false }
}
