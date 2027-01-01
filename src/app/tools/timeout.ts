/**
 * Unbypassable outer hard-timeout safety net for every cloud Agent tool call (`CM-067`).
 *
 * Guarantees that NO tool invocation (whether `ops_*`, `f2_*`, `orchestrator_*`, dynamic `roam_*`,
 * or built-in/inherited `pwsh`/`bash`/`cua_run_code`/`web_search`/`mcp__*`/`read`/`write`/`subagent`)
 * can ever leave a Promise permanently pending — even if an inner `fetch`, stream reader, lock,
 * or child process ignores `AbortSignal`.
 */

export const DEFAULT_TOOL_HARD_TIMEOUT_MS = 90_000
export const OPS_HUB_EXECUTE_HARD_TIMEOUT_MS = 105_000
export const OPS_ARCHIVE_HARD_TIMEOUT_MS = 120_000
export const F2_DISCOVER_HARD_TIMEOUT_MS = 45_000
export const F2_CALL_HARD_TIMEOUT_MS = 195_000
export const BUILTIN_SHELL_HARD_TIMEOUT_MS = 180_000
export const BUILTIN_CUA_HARD_TIMEOUT_MS = 120_000
export const BUILTIN_MCP_HARD_TIMEOUT_MS = 120_000
export const BUILTIN_WEB_HARD_TIMEOUT_MS = 60_000
export const BUILTIN_FS_HARD_TIMEOUT_MS = 60_000
export const BUILTIN_SUBAGENT_HARD_TIMEOUT_MS = 600_000
export const BUILTIN_FALLBACK_HARD_TIMEOUT_MS = 120_000
export const DEFAULT_ABORT_SETTLE_GRACE_MS = 2_000

const BUILTIN_SHELL_TOOLS = new Set(['bash', 'pwsh', 'powershell', 'shell', 'run_command'])
const BUILTIN_CUA_TOOLS = new Set(['cua', 'cua_run_code', 'computer_use'])
const BUILTIN_WEB_TOOLS = new Set(['web_search', 'web_fetch'])
const BUILTIN_FS_TOOLS = new Set([
  'read', 'read_file', 'write', 'write_file', 'edit', 'edit_file',
  'glob', 'grep', 'list_dir', 'job_output', 'job_kill',
])
const BUILTIN_SUBAGENT_TOOLS = new Set(['subagent', 'delegation'])

export interface ToolTimeoutResult {
  readonly ok: false
  readonly error: 'tool_timeout'
  readonly code: 'tool_timeout'
  readonly tool: string
  readonly timeout_ms: number
  readonly retryable: false
  readonly message: string
}

/** Resolves the finite unbypassable outer hard timeout (ms) for any tool name and optional raw arguments. */
export function resolveToolHardTimeoutMs(toolName: string, args?: unknown): number {
  const clean = String(toolName ?? '').trim().toLowerCase()
  if (!clean) return DEFAULT_TOOL_HARD_TIMEOUT_MS

  if (clean === 'ops_hub_execute') return OPS_HUB_EXECUTE_HARD_TIMEOUT_MS
  if (clean === 'ops_archive_context' || clean === 'ops_submit_knowledge_summary') {
    return OPS_ARCHIVE_HARD_TIMEOUT_MS
  }
  if (clean === 'f2_discover' || clean === 'mcp__f2__f2_discover') return F2_DISCOVER_HARD_TIMEOUT_MS
  if (clean === 'f2_call' || clean === 'mcp__f2__f2_call') return F2_CALL_HARD_TIMEOUT_MS
  if (clean.startsWith('ops_') || clean.startsWith('orchestrator_') || clean.startsWith('roam_')) {
    return DEFAULT_TOOL_HARD_TIMEOUT_MS
  }

  if (BUILTIN_SHELL_TOOLS.has(clean)) {
    const argObj = args && typeof args === 'object' && !Array.isArray(args)
      ? (args as Record<string, unknown>)
      : undefined
    const explicitMs = Number(argObj?.timeoutMs ?? argObj?.timeout_ms)
    if (Number.isFinite(explicitMs) && explicitMs > 0) {
      return Math.max(5_000, Math.min(BUILTIN_SHELL_HARD_TIMEOUT_MS, Math.trunc(explicitMs) + 15_000))
    }
    return BUILTIN_SHELL_HARD_TIMEOUT_MS
  }
  if (BUILTIN_CUA_TOOLS.has(clean)) return BUILTIN_CUA_HARD_TIMEOUT_MS
  if (clean.startsWith('mcp__')) return BUILTIN_MCP_HARD_TIMEOUT_MS
  if (BUILTIN_WEB_TOOLS.has(clean)) return BUILTIN_WEB_HARD_TIMEOUT_MS
  if (BUILTIN_FS_TOOLS.has(clean)) return BUILTIN_FS_HARD_TIMEOUT_MS
  if (BUILTIN_SUBAGENT_TOOLS.has(clean)) return BUILTIN_SUBAGENT_HARD_TIMEOUT_MS
  return BUILTIN_FALLBACK_HARD_TIMEOUT_MS
}

/** Builds a canonical structured timeout payload returned to the LLM when a tool hits its hard deadline. */
export function buildToolTimeoutResult(toolName: string, timeoutMs: number): ToolTimeoutResult {
  const safeMs = Math.max(1, Math.trunc(timeoutMs))
  return {
    ok: false,
    error: 'tool_timeout',
    code: 'tool_timeout',
    tool: toolName,
    timeout_ms: safeMs,
    retryable: false,
    message: `工具 ${toolName} 超过外层硬超时上限（${safeMs}ms）已被强制中止；切勿死等，如涉及写操作或机台任务请先核对原操作状态再决定下一步。`,
  }
}

function makeAbortError(signal?: AbortSignal): Error {
  const reason = signal?.reason
  if (reason instanceof Error) return reason
  const msg = typeof reason === 'string' && reason.trim() ? reason : 'Tool execution aborted'
  const err = new Error(msg)
  err.name = 'AbortError'
  return err
}

/**
 * Executes `fn` behind an unbypassable hard deadline + cooperative `AbortSignal`.
 * - If `externalSignal` is already aborted, rejects immediately without invoking `fn`.
 * - If `timeoutMs` elapses first, aborts the inner signal AND immediately resolves to
 *   `{ ok: false, error: 'tool_timeout', code: 'tool_timeout', tool, timeout_ms, retryable: false, message }`
 *   even when `fn` completely ignores `AbortSignal`.
 * - If `externalSignal` aborts mid-call, aborts the inner signal and guarantees rejection within
 *   `abortGraceMs` (default 2s) even if `fn` fails to settle after abort.
 */
export function executeWithHardTimeout<T>(
  toolName: string,
  fn: (signal: AbortSignal) => Promise<T>,
  externalSignal?: AbortSignal,
  timeoutMs?: number,
  opts: { abortGraceMs?: number } = {},
): Promise<T | ToolTimeoutResult> {
  if (externalSignal?.aborted) {
    return Promise.reject(makeAbortError(externalSignal))
  }
  const effectiveMs = Math.max(
    1,
    Math.trunc(
      typeof timeoutMs === 'number' && Number.isFinite(timeoutMs) && timeoutMs > 0
        ? timeoutMs
        : resolveToolHardTimeoutMs(toolName),
    ),
  )
  const abortGraceMs = Math.max(
    1,
    Math.trunc(
      typeof opts.abortGraceMs === 'number' && Number.isFinite(opts.abortGraceMs) && opts.abortGraceMs > 0
        ? opts.abortGraceMs
        : DEFAULT_ABORT_SETTLE_GRACE_MS,
    ),
  )

  return new Promise<T | ToolTimeoutResult>((resolve, reject) => {
    const innerAbort = new AbortController()
    let settled = false
    let hardTimer: ReturnType<typeof setTimeout> | undefined
    let abortGraceTimer: ReturnType<typeof setTimeout> | undefined

    const cleanup = () => {
      if (hardTimer !== undefined) {
        clearTimeout(hardTimer)
        hardTimer = undefined
      }
      if (abortGraceTimer !== undefined) {
        clearTimeout(abortGraceTimer)
        abortGraceTimer = undefined
      }
      externalSignal?.removeEventListener('abort', onExternalAbort)
    }

    const onExternalAbort = () => {
      if (settled) return
      const err = makeAbortError(externalSignal)
      try { innerAbort.abort(err) } catch { /* ignore */ }
      if (abortGraceTimer === undefined) {
        abortGraceTimer = setTimeout(() => {
          if (settled) return
          settled = true
          cleanup()
          reject(err)
        }, abortGraceMs)
        abortGraceTimer.unref?.()
      }
    }

    externalSignal?.addEventListener('abort', onExternalAbort, { once: true })

    hardTimer = setTimeout(() => {
      if (settled) return
      settled = true
      cleanup()
      try {
        innerAbort.abort(new Error(`Tool ${toolName} exceeded hard timeout (${effectiveMs}ms)`))
      } catch { /* ignore */ }
      resolve(buildToolTimeoutResult(toolName, effectiveMs))
    }, effectiveMs)
    hardTimer.unref?.()

    let task: Promise<T>
    try {
      task = Promise.resolve().then(() => fn(innerAbort.signal))
    } catch (syncErr) {
      if (!settled) {
        settled = true
        cleanup()
        reject(syncErr)
      }
      return
    }

    task.then(
      value => {
        if (settled) return
        settled = true
        cleanup()
        resolve(value)
      },
      err => {
        if (settled) return
        settled = true
        cleanup()
        reject(err)
      },
    )
  })
}
