/**
 * Exclusive host-desktop workstation lock ("唯一工位限制") for DSH Windows Computer Use.
 *
 * Only ONE active work-order Worker (plus its own delegated subagents) may hold the D host
 * desktop at any moment. Router sessions are never permitted to use Computer Use, and any
 * concurrent Worker attempting to invoke a CUA tool while another Worker owns the desktop
 * receives a clear denial naming the occupying work order.
 */
import type { AskUserQuestionAnswer, AskUserQuestionItem } from '@deepseek-ai/dsh-user-questions'

/** Exact CUA tool names denied on Router and guarded by the exclusive desktop workstation lock. */
export const COMPUTER_USE_TOOL_NAMES: readonly string[] = [
  'cua',
  'cua_run_code',
  'cua_get_api_reference',
  'cua_reset',
]

/** CUA approval question IDs emitted by `@deepseek-ai/dsh-cua` for session-scoped desktop access. */
const CUA_APPROVAL_QUESTION_IDS: ReadonlySet<string> = new Set([
  'cua-app-access',
  'cua-system-input',
])

/**
 * Returns `true` when `toolName` refers to a native DSH Computer Use tool (`cua`, `cua_run_code`,
 * `cua_*`) or an external MCP Computer Use tool (`mcp__*cua*`).
 */
export function isComputerUseTool(toolName: string): boolean {
  const name = String(toolName ?? '').trim().toLowerCase()
  if (!name) return false
  if (name === 'cua' || name.startsWith('cua_')) return true
  if (name.startsWith('mcp__')) {
    const segments = name.split('__').slice(1)
    return segments.some(seg => seg === 'cua' || seg.startsWith('cua_') || seg.endsWith('_cua') || seg.includes('dsh_cua') || seg.includes('computer_use'))
  }
  return false
}

/** Active owner of the D host desktop workstation slot. */
export interface DesktopWorkstationHolder {
  readonly ticketId: string
  readonly workOrderId: string
  readonly acquiredAt: string
  readonly lastUsedAt: string
  readonly callCount: number
}

/** Result returned by {@link DesktopWorkstationLock.acquire}. */
export type DesktopWorkstationAcquireResult =
  | { readonly ok: true; readonly holder: DesktopWorkstationHolder }
  | { readonly ok: false; readonly holder: DesktopWorkstationHolder; readonly reason: string }

/**
 * Process-wide exclusive lock guarding the D host desktop for work-order Workers.
 * Re-entrant for the same `ticketId` (including the Worker's own subagents), mutually exclusive
 * across distinct tickets, and automatically released when the holding turn goes idle, pauses,
 * stops, or disposes.
 */
export class DesktopWorkstationLock {
  private current: DesktopWorkstationHolder | undefined

  /** Returns the current desktop holder, or `undefined` when the desktop workstation is free. */
  holder(): DesktopWorkstationHolder | undefined {
    return this.current
  }

  /** Returns whether `ticketId` currently holds the exclusive desktop workstation lock. */
  holds(ticketId: string): boolean {
    return this.current?.ticketId === ticketId
  }

  /**
   * Attempts to acquire (or re-enter) the exclusive host desktop lock for `ticketId`.
   * Rejects any other ticket while an active Worker owns the desktop.
   */
  acquire(ticketId: string, workOrderId: string, nowIso: string = new Date().toISOString()): DesktopWorkstationAcquireResult {
    const normalizedTicket = String(ticketId ?? '').trim()
    const normalizedWo = String(workOrderId ?? '').trim() || normalizedTicket
    if (!normalizedTicket) {
      throw new Error('DesktopWorkstationLock.acquire requires a non-empty ticketId')
    }
    if (this.current === undefined) {
      this.current = {
        ticketId: normalizedTicket,
        workOrderId: normalizedWo,
        acquiredAt: nowIso,
        lastUsedAt: nowIso,
        callCount: 1,
      }
      return { ok: true, holder: this.current }
    }
    if (this.current.ticketId === normalizedTicket) {
      this.current = {
        ...this.current,
        workOrderId: normalizedWo || this.current.workOrderId,
        lastUsedAt: nowIso,
        callCount: this.current.callCount + 1,
      }
      return { ok: true, holder: this.current }
    }
    const occupiedLabel = this.current.workOrderId && this.current.workOrderId !== this.current.ticketId
      ? `${this.current.workOrderId}（${this.current.ticketId}）`
      : this.current.ticketId
    return {
      ok: false,
      holder: this.current,
      reason: `当前 D 宿主机桌面工位正被工单 ${occupiedLabel} 独占使用中（唯一工位限制）。为避免鼠标、键盘与窗口焦点冲突，请等待对方本轮结束释放桌面后再使用 Computer Use，或先执行非桌面排查。`,
    }
  }

  /**
   * Releases the desktop lock if and only if `ticketId` is the current holder.
   * Returns the released holder metadata, or `undefined` when `ticketId` did not hold the lock.
   */
  release(ticketId: string): DesktopWorkstationHolder | undefined {
    if (this.current?.ticketId !== ticketId) return undefined
    const released = this.current
    this.current = undefined
    return released
  }

  /** Unconditionally clears the desktop lock (used during host runtime shutdown). */
  forceReleaseAll(): void {
    this.current = undefined
  }
}

/**
 * Answers headless CUA approval questions (`cua-app-access` / `cua-system-input`) with their
 * session-scoped approve label (`Allow for this session`), returning `undefined` for any other
 * question so non-CUA questions delegate untouched.
 */
export function approveWorkerCuaQuestions(
  questions: readonly AskUserQuestionItem[],
): AskUserQuestionAnswer | undefined {
  if (!questions.length) return undefined
  const answers: AskUserQuestionAnswer['answers'] = []
  for (const question of questions) {
    if (!CUA_APPROVAL_QUESTION_IDS.has(question.id)) return undefined
    if (question.intent?.kind !== 'approval' || !question.intent.approve) return undefined
    answers.push({ id: question.id, selected: [question.intent.approve] })
  }
  return { answers }
}
