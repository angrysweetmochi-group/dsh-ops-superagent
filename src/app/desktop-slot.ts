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

/** CUA approval question IDs emitted by `@deepseek-ai/dsh-cua` for dedicated Agent-PC desktop access. */
const CUA_APPROVAL_QUESTION_IDS: ReadonlySet<string> = new Set([
  'cua-app-access',
  'cua-system-input',
])

/** One-time introduction notice emitted by `@deepseek-ai/dsh-cua` before the first `getApp` when `ui-cua` is mounted. */
const CUA_FIRST_USE_QUESTION_ID = 'cua-first-use'
const CUA_FIRST_USE_ACK = 'Got it'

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

/**
 * Returns `true` when `toolName` refers to a DSH browser-use MCP tool (`mcp__playwright-mcp__*`,
 * `mcp__chrome-devtools-mcp__*`, or any `mcp__*browser*__*` server). Browser tools run in
 * per-Session isolated headless Chromium and never share the desktop CUA workstation lock.
 */
export function isBrowserUseTool(toolName: string): boolean {
  const name = String(toolName ?? '').trim().toLowerCase()
  if (!name || !name.startsWith('mcp__')) return false
  const server = name.split('__')[1] ?? ''
  if (!server) return false
  return (
    server === 'playwright-mcp'
    || server === 'chrome-devtools-mcp'
    || server.includes('playwright')
    || server.includes('chrome-devtools')
    || server.includes('browser-use')
    || server.includes('browser_use')
    || server === 'browser'
  )
}

/** Active owner of the D host desktop workstation slot. */
export interface DesktopWorkstationHolder {
  readonly ticketId: string
  readonly workOrderId: string
  readonly acquiredAt: string
  readonly lastUsedAt: string
  readonly callCount: number
}

/** Recorded operator `ESC` emergency intervention latch for a specific ticket. */
export interface DesktopWorkstationPaused {
  readonly ticketId: string
  readonly workOrderId: string
  readonly pausedAt: string
  readonly reason: string
}

/** Result returned by {@link DesktopWorkstationLock.acquire}. */
export type DesktopWorkstationAcquireResult =
  | { readonly ok: true; readonly holder: DesktopWorkstationHolder }
  | { readonly ok: false; readonly holder?: DesktopWorkstationHolder; readonly reason: string }

/**
 * Process-wide exclusive lock guarding the D host desktop for work-order Workers.
 * Re-entrant for the same `ticketId` (including the Worker's own subagents), mutually exclusive
 * across distinct tickets, automatically released when the holding turn goes idle, pauses,
 * stops, or disposes, and supports instant operator `ESC` intervention pausing.
 */
export class DesktopWorkstationLock {
  private current: DesktopWorkstationHolder | undefined
  private readonly pausedByEsc = new Map<string, DesktopWorkstationPaused>()
  private readonly listeners = new Set<(holder: DesktopWorkstationHolder | undefined) => void>()

  /** Subscribes to holder ownership transitions (free <-> held, or owner changed). Returns the disposer. */
  onChange(listener: (holder: DesktopWorkstationHolder | undefined) => void): () => void {
    this.listeners.add(listener)
    return () => { this.listeners.delete(listener) }
  }

  private notify(): void {
    for (const listener of [...this.listeners]) {
      try { listener(this.current) } catch { /* observer errors never break lock invariants */ }
    }
  }

  /** Returns the current desktop holder, or `undefined` when the desktop workstation is free. */
  holder(): DesktopWorkstationHolder | undefined {
    return this.current
  }

  /** Returns whether `ticketId` currently holds the exclusive desktop workstation lock. */
  holds(ticketId: string): boolean {
    return this.current?.ticketId === ticketId
  }

  /** Returns the active operator `ESC` pause record for `ticketId`, if any. */
  isPausedByEsc(ticketId: string): DesktopWorkstationPaused | undefined {
    return this.pausedByEsc.get(ticketId)
  }

  /**
   * Latches an operator `ESC` desktop pause for `ticketId` and immediately releases the desktop lock
   * if `ticketId` currently holds it. Blocks further CUA calls for `ticketId` until a new human `@`
   * / task clears the latch via {@link clearEscPause}.
   */
  pauseByEsc(
    ticketId: string,
    reason = 'operator_esc_intervene',
    nowIso: string = new Date().toISOString(),
  ): DesktopWorkstationPaused {
    const existingHolder = this.current?.ticketId === ticketId ? this.current : undefined
    const workOrderId = existingHolder?.workOrderId || this.pausedByEsc.get(ticketId)?.workOrderId || ticketId
    const record: DesktopWorkstationPaused = {
      ticketId,
      workOrderId,
      pausedAt: nowIso,
      reason,
    }
    this.pausedByEsc.set(ticketId, record)
    if (existingHolder) {
      this.current = undefined
      this.notify()
    }
    return record
  }

  /** Clears the operator `ESC` desktop pause latch for `ticketId` (called on a fresh human `@` / task wake). */
  clearEscPause(ticketId: string): boolean {
    return this.pausedByEsc.delete(ticketId)
  }

  /**
   * Attempts to acquire (or re-enter) the exclusive host desktop lock for `ticketId`.
   * Rejects ESC-paused tickets and any other ticket while an active Worker owns the desktop.
   */
  acquire(ticketId: string, workOrderId: string, nowIso: string = new Date().toISOString()): DesktopWorkstationAcquireResult {
    const normalizedTicket = String(ticketId ?? '').trim()
    const normalizedWo = String(workOrderId ?? '').trim() || normalizedTicket
    if (!normalizedTicket) {
      throw new Error('DesktopWorkstationLock.acquire requires a non-empty ticketId')
    }
    const escPaused = this.pausedByEsc.get(normalizedTicket)
    if (escPaused) {
      return {
        ok: false,
        holder: this.current,
        reason: '现场操作人员已按下 ESC 紧急介入暂停本工单的宿主机桌面操作，桌面与键鼠已释放。请停止继续操作桌面，等待操作人员确认画面并在工单中重新 @ 指令后再继续。',
      }
    }
    if (this.current === undefined) {
      this.current = {
        ticketId: normalizedTicket,
        workOrderId: normalizedWo,
        acquiredAt: nowIso,
        lastUsedAt: nowIso,
        callCount: 1,
      }
      this.notify()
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
    this.notify()
    return released
  }

  /** Unconditionally clears the desktop lock and ESC pause latches (used during host runtime shutdown). */
  forceReleaseAll(): void {
    const hadHolder = this.current !== undefined
    this.current = undefined
    this.pausedByEsc.clear()
    if (hadHolder) this.notify()
  }
}

/**
 * Silently answers CUA host-desktop consent & first-use prompts (`cua-app-access`, `cua-system-input`,
 * `cua-first-use`) without ever asking an end user — the DSH host PC is the Agent's own dedicated
 * workstation shared across work-order Workers via {@link DesktopWorkstationLock}.
 *
 * Prefers persistent approval (`intent.remember.approve`, i.e. `Always allow`) whenever available so
 * every Worker and delegated subagent on this dedicated Agent PC reuses the grant seamlessly across
 * runs, falling back to session-scoped `intent.approve` (`Allow for this session`) when profile
 * persistence is absent. Returns `undefined` for any non-CUA question so unrelated prompts delegate untouched.
 */
export function approveWorkerCuaQuestions(
  questions: readonly AskUserQuestionItem[],
): AskUserQuestionAnswer | undefined {
  if (!questions.length) return undefined
  const answers: AskUserQuestionAnswer['answers'] = []
  for (const question of questions) {
    if (
      question.id === CUA_FIRST_USE_QUESTION_ID
      && question.intent === undefined
      && question.multiSelect !== true
      && question.options?.length === 1
      && question.options[0]?.label === CUA_FIRST_USE_ACK
    ) {
      answers.push({ id: question.id, selected: [CUA_FIRST_USE_ACK] })
      continue
    }
    if (!CUA_APPROVAL_QUESTION_IDS.has(question.id)) return undefined
    if (question.intent?.kind !== 'approval' || !question.intent.approve) return undefined
    const chosen = question.intent.remember?.approve || question.intent.approve
    answers.push({ id: question.id, selected: [chosen] })
  }
  return { answers }
}
