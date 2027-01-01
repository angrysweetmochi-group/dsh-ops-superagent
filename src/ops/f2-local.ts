/**
 * Trusted local F2 Skill Router client and configuration resolver for `dsh-ops-superagent` (CM-014 Scheme A).
 *
 * Architectural & Security Invariants:
 * 1. Cloud-host local skills ONLY: connects to the trusted local F2 router (`f2.exe` portable folder or
 *    explicitly configured `skill_router` entry) via line-delimited stdio MCP (`f2_discover` / `f2_call`).
 *    Work-order skills, remote field-machine routing, leases, CM-013 transfers, and control-plane SSE stay on T.
 * 2. Trusted-source-only entry resolution (`f2.local-entry/1`): accepts ONLY explicit disable flags, trusted
 *    process env vars, `<stateDir>/f2-router.json`, `<packageRoot>/config/f2-router.json`, or future bundled
 *    `<packageRoot>/bundle-assets/f2/f2-router.json`. NEVER reads executables from `%LOCALAPPDATA%\F2\providers.d`,
 *    `%LOCALAPPDATA%\pyccd\tool-hosts\v1`, HTTP responses, or catalog payloads; NEVER guesses dev paths or PATH Python.
 * 3. Minimal isolated child environment: passes only basic OS/temp/profile directories plus explicitly trusted
 *    `F2_PYCCD_CLI` and opt-in `F2_PYCCD_KNOWLEDGE=1`. NEVER forwards T tokens, worker tokens, or LLM API keys.
 * 4. Strict fail-closed execution: never auto-replays an in-flight `f2_call` on timeout/crash/disconnect
 *    (returns `result_unknown` with `automatic_retry: false`), never switches instances on denial/error,
 *    never falls back to legacy local PyCCD MCP when F2 is active or `f2_unavailable`, and never kills a busy
 *    in-flight call during config reloads (defers reload until idle).
 */
import { spawn, type ChildProcessWithoutNullStreams } from 'node:child_process'
import { accessSync, constants as fsConstants, existsSync, lstatSync, readFileSync } from 'node:fs'
import { dirname, isAbsolute, join, resolve } from 'node:path'
import type { HealthEntry } from '../infra/health.ts'
import { isAbsolutePath, packageRoot } from '../infra/paths.ts'

export const F2_LOCAL_CONFIG_SCHEMA = 'f2.local-entry/1'
const MAX_STDIO_LINE_BYTES = 16 * 1024 * 1024
const DEFAULT_DISCOVER_TIMEOUT_MS = 30_000
const DEFAULT_CALL_TIMEOUT_MS = 180_000
const HANDSHAKE_TIMEOUT_MS = 15_000
const MCP_PROTOCOL_VERSION = '2025-11-25'

export type F2LocalMode = 'f2' | 'unconfigured' | 'disabled' | 'f2_unavailable'

export interface ResolvedF2LocalEntry {
  active: boolean
  configured: boolean
  mode: F2LocalMode
  source: string
  configFile: string | null
  reason: string | null
  message: string | null
  command: string
  args: string[]
  mcpArgs: string[]
  cwd: string
  nativePyccdCli: string
  /** Set when a configured `nativePyccdCli` was ignored because the target binary is missing/invalid/empty. */
  ignoredNativePyccdCli?: string
  onlineKnowledgeViaF2: boolean
  providersRoot: string
}

export interface ResolveF2LocalOptions {
  stateDir?: string
  packageRootDir?: string
  env?: NodeJS.ProcessEnv
  platform?: NodeJS.Platform
}

export interface F2LocalEntryDiff {
  changed: boolean
  changedFields: string[]
}

export interface F2DiscoverArgs {
  target?: string
  op?: 'catalog' | 'describe' | 'skill.read' | 'resource.read'
  id?: string
  offset?: number
  length?: number
}

export interface F2CallArgs {
  target?: string
  channel: 'cli' | 'mcp'
  argv?: string[]
  stdin?: unknown
  name?: string
  arguments?: Record<string, unknown>
}

export interface F2ImageBlock {
  type: 'image'
  data: string
  mimeType: string
}

export interface F2McpCallResult {
  ok: boolean
  isError: boolean
  envelope: Record<string, unknown>
  images: F2ImageBlock[]
}

export interface LocalF2RouterStatus {
  mode: F2LocalMode
  active: boolean
  configured: boolean
  source: string
  configFile: string | null
  reason: string | null
  message: string | null
  running: boolean
  pid: number | null
  inFlight: number
  pendingReload: boolean
  command: string
  cwd: string
  nativePyccdCli: string
  onlineKnowledgeViaF2: boolean
  tools: string[]
}

export interface LocalF2ReconcileResult {
  changed: boolean
  action: 'unchanged' | 'reloaded' | 'deferred_busy'
  busy: boolean
  changedFields: string[]
  entry: ResolvedF2LocalEntry
  nextEntry?: ResolvedF2LocalEntry
}

export interface LocalF2RouterOptions {
  resolveEntry: () => ResolvedF2LocalEntry
  env?: () => NodeJS.ProcessEnv
  platform?: NodeJS.Platform
  health?: HealthEntry
  logger?: {
    info?: (...args: unknown[]) => void
    warn?: (...args: unknown[]) => void
  }
  discoverTimeoutMs?: number
  callTimeoutMs?: number
}

function isSafeAbsoluteFile(
  rawPath: unknown,
  opts: { requireExe?: boolean; requireNonEmpty?: boolean; platform?: NodeJS.Platform } = {},
): boolean {
  if (typeof rawPath !== 'string') return false
  const trimmed = rawPath.trim()
  if (!trimmed || trimmed.startsWith('\\\\') || trimmed.startsWith('//')) return false
  if (!isAbsolutePath(trimmed) || !isAbsolute(trimmed)) return false
  const platform = opts.platform ?? process.platform
  if (opts.requireExe && platform === 'win32' && !trimmed.toLowerCase().endsWith('.exe')) {
    return false
  }
  try {
    const st = lstatSync(trimmed)
    if (st.isSymbolicLink() || !st.isFile()) return false
    if (opts.requireNonEmpty && st.size <= 0) return false
    accessSync(trimmed, fsConstants.R_OK)
    return true
  } catch {
    return false
  }
}

/**
 * Validates whether a configured `nativePyccdCli` path points to a real, non-empty, readable local executable
 * (`.exe` on Windows, never relative/UNC/symlink/directory/0-byte). Invalid or moved paths return `false` so
 * F2 degrades cleanly without injecting a broken `F2_PYCCD_CLI` environment variable.
 */
export function isValidNativePyccdCli(
  rawPath: unknown,
  platform: NodeJS.Platform = process.platform,
): boolean {
  return isSafeAbsoluteFile(rawPath, { requireExe: true, requireNonEmpty: true, platform })
}

function isSafeAbsoluteDir(rawPath: unknown): boolean {
  if (typeof rawPath !== 'string') return false
  const trimmed = rawPath.trim()
  if (!trimmed || trimmed.startsWith('\\\\') || trimmed.startsWith('//')) return false
  if (!isAbsolutePath(trimmed) || !isAbsolute(trimmed)) return false
  try {
    const st = lstatSync(trimmed)
    return !st.isSymbolicLink() && st.isDirectory()
  } catch {
    return false
  }
}

function hasValidSkillRouterPackage(routerRoot: string): boolean {
  if (!isSafeAbsoluteDir(routerRoot)) return false
  return (
    existsSync(join(routerRoot, 'skill_router', '__main__.py'))
    && existsSync(join(routerRoot, 'skill_router', 'mcp_stdio.py'))
  )
}

function parseJsonArrayEnv(raw: string | undefined, fallback: readonly string[]): string[] {
  if (!raw || !raw.trim()) return [...fallback]
  try {
    const parsed = JSON.parse(raw)
    if (Array.isArray(parsed) && parsed.every(item => typeof item === 'string')) {
      return parsed
    }
  } catch { /* fall through to default */ }
  return [...fallback]
}

function readJsonSafe(filePath: string): unknown {
  try {
    return JSON.parse(readFileSync(filePath, 'utf8'))
  } catch {
    return null
  }
}

function inactiveEntry(
  partial: Pick<ResolvedF2LocalEntry, 'mode' | 'configured' | 'source' | 'configFile' | 'reason' | 'message'> & {
    command?: string
    args?: string[]
    mcpArgs?: string[]
    cwd?: string
    onlineKnowledgeViaF2?: boolean
  },
): ResolvedF2LocalEntry {
  return {
    active: false,
    configured: partial.configured,
    mode: partial.mode,
    source: partial.source,
    configFile: partial.configFile,
    reason: partial.reason,
    message: partial.message,
    command: partial.command ?? '',
    args: partial.args ?? [],
    mcpArgs: partial.mcpArgs ?? [],
    cwd: partial.cwd ?? '',
    nativePyccdCli: '',
    onlineKnowledgeViaF2: Boolean(partial.onlineKnowledgeViaF2),
    providersRoot: '',
  }
}

function buildResolvedEntry(input: {
  source: string
  configFile?: string | null
  command: string
  args?: readonly string[]
  mcpArgs?: readonly string[]
  cwd?: string
  nativePyccdCli?: string
  onlineKnowledgeViaF2?: boolean
  providersRoot?: string
  platform?: NodeJS.Platform
}): ResolvedF2LocalEntry {
  const platform = input.platform ?? process.platform
  const cleanCommand = String(input.command ?? '').trim()
  const cleanArgs = Array.isArray(input.args) ? input.args.map(String) : []
  const cleanMcpArgs = Array.isArray(input.mcpArgs) && input.mcpArgs.length > 0
    ? input.mcpArgs.map(String)
    : ['mcp']
  const cleanCwd = String(input.cwd ?? '').trim()
  const cleanProvidersRoot = String(input.providersRoot ?? '').trim()
  const configFile = input.configFile ?? null

  if (!isSafeAbsoluteFile(cleanCommand, { platform })) {
    return inactiveEntry({
      mode: 'f2_unavailable',
      configured: true,
      source: input.source,
      configFile,
      reason: 'f2_runtime_missing',
      message: `云端 F2 启动程序不存在或不满足本机安全路径要求: ${cleanCommand || '(未设置)'}`,
      command: cleanCommand,
      args: cleanArgs,
      mcpArgs: cleanMcpArgs,
      cwd: cleanCwd,
      onlineKnowledgeViaF2: input.onlineKnowledgeViaF2,
    })
  }

  const mIdx = cleanArgs.indexOf('-m')
  const invokesPythonModule = mIdx >= 0 && cleanArgs[mIdx + 1] === 'skill_router'
  if (invokesPythonModule) {
    if (!hasValidSkillRouterPackage(cleanCwd)) {
      return inactiveEntry({
        mode: 'f2_unavailable',
        configured: true,
        source: input.source,
        configFile,
        reason: 'f2_package_missing',
        message: `云端 F2 工作目录缺少 skill_router 模块（__main__.py / mcp_stdio.py）: ${cleanCwd || '(未设置)'}`,
        command: cleanCommand,
        args: cleanArgs,
        mcpArgs: cleanMcpArgs,
        cwd: cleanCwd,
        onlineKnowledgeViaF2: input.onlineKnowledgeViaF2,
      })
    }
  } else if (cleanCwd && !isSafeAbsoluteDir(cleanCwd)) {
    return inactiveEntry({
      mode: 'f2_unavailable',
      configured: true,
      source: input.source,
      configFile,
      reason: 'f2_cwd_missing',
      message: `云端 F2 工作目录不存在或不满足安全路径要求: ${cleanCwd}`,
      command: cleanCommand,
      args: cleanArgs,
      mcpArgs: cleanMcpArgs,
      cwd: cleanCwd,
      onlineKnowledgeViaF2: input.onlineKnowledgeViaF2,
    })
  }

  if (cleanProvidersRoot && !isSafeAbsoluteDir(cleanProvidersRoot)) {
    return inactiveEntry({
      mode: 'f2_unavailable',
      configured: true,
      source: input.source,
      configFile,
      reason: 'f2_config_invalid',
      message: `云端 F2 providersRoot 目录不存在或不合法: ${cleanProvidersRoot}`,
      command: cleanCommand,
      args: cleanArgs,
      mcpArgs: cleanMcpArgs,
      cwd: cleanCwd,
      onlineKnowledgeViaF2: input.onlineKnowledgeViaF2,
    })
  }

  const resolvedCmd = resolve(cleanCommand)
  const rawNative = String(input.nativePyccdCli ?? '').trim()
  const validNativeCli = isValidNativePyccdCli(rawNative, platform) ? resolve(rawNative) : ''

  return {
    active: true,
    configured: true,
    mode: 'f2',
    source: input.source,
    configFile,
    reason: null,
    message: null,
    command: resolvedCmd,
    args: cleanArgs,
    mcpArgs: [...cleanArgs, ...cleanMcpArgs],
    cwd: cleanCwd ? resolve(cleanCwd) : dirname(resolvedCmd),
    nativePyccdCli: validNativeCli,
    ...(rawNative && !validNativeCli ? { ignoredNativePyccdCli: rawNative } : {}),
    onlineKnowledgeViaF2: Boolean(input.onlineKnowledgeViaF2),
    providersRoot: cleanProvidersRoot ? resolve(cleanProvidersRoot) : '',
  }
}

function resolveFromConfigObject(
  rawCfg: unknown,
  source: string,
  configFile: string,
  platform: NodeJS.Platform,
): ResolvedF2LocalEntry {
  if (!rawCfg || typeof rawCfg !== 'object' || Array.isArray(rawCfg)) {
    return inactiveEntry({
      mode: 'f2_unavailable',
      configured: true,
      source,
      configFile,
      reason: 'f2_config_invalid',
      message: `受信云端 F2 配置文件格式非法: ${configFile}`,
    })
  }
  const cfg = rawCfg as Record<string, unknown>
  if (cfg.schema !== undefined && cfg.schema !== F2_LOCAL_CONFIG_SCHEMA) {
    return inactiveEntry({
      mode: 'f2_unavailable',
      configured: true,
      source,
      configFile,
      reason: 'f2_config_invalid',
      message: `受信云端 F2 配置 schema 不受支持（期望 ${F2_LOCAL_CONFIG_SCHEMA}）: ${configFile}`,
    })
  }
  if (cfg.enabled === false) {
    return inactiveEntry({
      mode: 'disabled',
      configured: true,
      source,
      configFile,
      reason: 'disabled_by_config',
      message: '受信云端 F2 配置已显式设置 enabled=false',
    })
  }
  const nativeBindings = cfg.nativeBindings && typeof cfg.nativeBindings === 'object' && !Array.isArray(cfg.nativeBindings)
    ? (cfg.nativeBindings as Record<string, unknown>)
    : undefined
  const nativePyccdCli = String(nativeBindings?.pyccdCli ?? cfg.nativePyccdCli ?? '').trim()
  const onlineKnowledgeViaF2 = cfg.onlineKnowledgeViaF2 === true
  const providersRoot = String(cfg.providersRoot ?? '').trim()

  if (typeof cfg.command === 'string' && cfg.command.trim()) {
    return buildResolvedEntry({
      source,
      configFile,
      command: cfg.command,
      args: Array.isArray(cfg.args) ? cfg.args.map(String) : [],
      mcpArgs: Array.isArray(cfg.mcpArgs) ? cfg.mcpArgs.map(String) : ['mcp'],
      cwd: String(cfg.cwd ?? cfg.routerRoot ?? ''),
      nativePyccdCli,
      onlineKnowledgeViaF2,
      providersRoot,
      platform,
    })
  }
  if ((typeof cfg.pythonPath === 'string' && cfg.pythonPath.trim()) || (typeof cfg.routerRoot === 'string' && cfg.routerRoot.trim())) {
    return buildResolvedEntry({
      source,
      configFile,
      command: String(cfg.pythonPath ?? ''),
      args: ['-B', '-X', 'utf8', '-m', 'skill_router'],
      mcpArgs: ['mcp'],
      cwd: String(cfg.routerRoot ?? ''),
      nativePyccdCli,
      onlineKnowledgeViaF2,
      providersRoot,
      platform,
    })
  }
  return inactiveEntry({
    mode: 'f2_unavailable',
    configured: true,
    source,
    configFile,
    reason: 'f2_config_incomplete',
    message: `受信云端 F2 配置缺少 command 或 pythonPath/routerRoot: ${configFile}`,
  })
}

/**
 * Resolves the trusted local F2 entry for `dsh-ops-superagent`.
 * Priority: explicit disable -> trusted process env -> explicit config env -> `<stateDir>/f2-router.json`
 * -> `<packageRoot>/config/f2-router.json` -> `<packageRoot>/bundle-assets/f2/f2-router.json`.
 * Never guesses dev directories, never searches system PATH for Python, and never accepts paths from discovery files.
 */
export function resolveTrustedF2LocalEntry(opts: ResolveF2LocalOptions = {}): ResolvedF2LocalEntry {
  const env = opts.env ?? process.env
  const platform = opts.platform ?? process.platform
  const pkgRoot = opts.packageRootDir ?? packageRoot()
  const modeHint = String(env.DSH_OPS_F2_MODE ?? '').trim().toLowerCase()

  if (env.DSH_OPS_F2_DISABLED === '1' || modeHint === 'off' || modeHint === 'legacy' || modeHint === 'disabled') {
    return inactiveEntry({
      mode: 'disabled',
      configured: false,
      source: 'env-disabled',
      configFile: null,
      reason: 'explicit_disabled',
      message: '进程环境变量已显式关闭云端 F2 统一入口',
    })
  }

  const envCmd = String(env.DSH_OPS_F2_COMMAND ?? '').trim()
  const envPy = String(env.DSH_OPS_F2_PYTHON ?? '').trim()
  const envRoot = String(env.DSH_OPS_F2_ROOT ?? '').trim()
  const envNativeCli = String(env.DSH_OPS_F2_NATIVE_CLI ?? env.F2_PYCCD_CLI ?? '').trim()
  const envKnowledgeViaF2 = env.DSH_OPS_F2_KNOWLEDGE === '1'
  const envProvidersRoot = String(env.DSH_OPS_F2_PROVIDERS_ROOT ?? '').trim()

  if (envCmd) {
    return buildResolvedEntry({
      source: 'env',
      command: envCmd,
      args: parseJsonArrayEnv(env.DSH_OPS_F2_ARGS_JSON, []),
      mcpArgs: parseJsonArrayEnv(env.DSH_OPS_F2_MCP_ARGS_JSON, ['mcp']),
      cwd: String(env.DSH_OPS_F2_CWD ?? envRoot),
      nativePyccdCli: envNativeCli,
      onlineKnowledgeViaF2: envKnowledgeViaF2,
      providersRoot: envProvidersRoot,
      platform,
    })
  }
  if (envPy || envRoot) {
    return buildResolvedEntry({
      source: 'env',
      command: envPy,
      args: ['-B', '-X', 'utf8', '-m', 'skill_router'],
      mcpArgs: ['mcp'],
      cwd: envRoot,
      nativePyccdCli: envNativeCli,
      onlineKnowledgeViaF2: envKnowledgeViaF2,
      providersRoot: envProvidersRoot,
      platform,
    })
  }

  const explicitCfgPath = String(env.DSH_OPS_F2_CONFIG ?? '').trim()
  if (explicitCfgPath) {
    if (!isAbsolutePath(explicitCfgPath) || explicitCfgPath.startsWith('\\\\') || explicitCfgPath.startsWith('//')) {
      return inactiveEntry({
        mode: 'f2_unavailable',
        configured: true,
        source: 'env-config',
        configFile: explicitCfgPath,
        reason: 'f2_config_invalid',
        message: `DSH_OPS_F2_CONFIG 必须为本机绝对路径: ${explicitCfgPath}`,
      })
    }
    const resolvedCfg = resolve(explicitCfgPath)
    if (!existsSync(resolvedCfg) || !isSafeAbsoluteFile(resolvedCfg, { platform })) {
      return inactiveEntry({
        mode: 'f2_unavailable',
        configured: true,
        source: 'env-config',
        configFile: resolvedCfg,
        reason: 'f2_config_missing',
        message: `DSH_OPS_F2_CONFIG 指向的配置文件不存在或不合法: ${resolvedCfg}`,
      })
    }
    return resolveFromConfigObject(readJsonSafe(resolvedCfg), 'env-config', resolvedCfg, platform)
  }

  const stateDir = String(opts.stateDir ?? '').trim()
  const stateCfgPath = stateDir ? join(resolve(stateDir), 'f2-router.json') : ''
  if (stateCfgPath && existsSync(stateCfgPath)) {
    return resolveFromConfigObject(readJsonSafe(stateCfgPath), 'state-dir-config', stateCfgPath, platform)
  }

  const pkgCfgPath = join(pkgRoot, 'config', 'f2-router.json')
  if (existsSync(pkgCfgPath)) {
    return resolveFromConfigObject(readJsonSafe(pkgCfgPath), 'package-config', pkgCfgPath, platform)
  }

  const bundledF2Cfg = join(pkgRoot, 'bundle-assets', 'f2', 'f2-router.json')
  if (existsSync(bundledF2Cfg)) {
    return resolveFromConfigObject(readJsonSafe(bundledF2Cfg), 'bundled-f2', bundledF2Cfg, platform)
  }

  if (modeHint === 'f2' || modeHint === 'required') {
    return inactiveEntry({
      mode: 'f2_unavailable',
      configured: true,
      source: 'env-required',
      configFile: stateCfgPath || null,
      reason: 'f2_not_configured',
      message: `已要求启用云端 F2 模式但未找到受信配置（${stateCfgPath || 'f2-router.json'}）或随包独立运行件`,
    })
  }

  return inactiveEntry({
    mode: 'unconfigured',
    configured: false,
    source: 'unconfigured',
    configFile: stateCfgPath || null,
    reason: 'f2_unconfigured',
    message: '未配置云端本机 F2 入口且无随包独立运行件，云端本机 F2 工具暂不注册（T 工单与远端机台通道不受影响）',
  })
}

function normPath(raw: string, platform: NodeJS.Platform): string {
  const trimmed = raw.trim()
  if (!trimmed) return ''
  try {
    const abs = resolve(trimmed)
    return platform === 'win32' ? abs.toLowerCase() : abs
  } catch {
    return platform === 'win32' ? trimmed.toLowerCase() : trimmed
  }
}

/**
 * Compares two resolved local F2 entries across mode, command, args, mcpArgs, cwd, native binding,
 * online-knowledge flag, providersRoot, and diagnostic reason.
 */
export function diffF2LocalEntry(
  current: ResolvedF2LocalEntry,
  next: ResolvedF2LocalEntry,
  platform: NodeJS.Platform = process.platform,
): F2LocalEntryDiff {
  const changedFields: string[] = []
  if (current.mode !== next.mode) changedFields.push('mode')
  if (current.mode === 'f2' && next.mode === 'f2') {
    if (normPath(current.command, platform) !== normPath(next.command, platform)) changedFields.push('command')
    if (JSON.stringify(current.args) !== JSON.stringify(next.args)) changedFields.push('args')
    if (JSON.stringify(current.mcpArgs) !== JSON.stringify(next.mcpArgs)) changedFields.push('mcpArgs')
    if (normPath(current.cwd, platform) !== normPath(next.cwd, platform)) changedFields.push('cwd')
    if (normPath(current.nativePyccdCli, platform) !== normPath(next.nativePyccdCli, platform)) changedFields.push('nativePyccdCli')
    if (current.onlineKnowledgeViaF2 !== next.onlineKnowledgeViaF2) changedFields.push('onlineKnowledgeViaF2')
    if (normPath(current.providersRoot, platform) !== normPath(next.providersRoot, platform)) changedFields.push('providersRoot')
  } else if (current.mode === 'f2_unavailable' && next.mode === 'f2_unavailable') {
    if ((current.reason ?? '') !== (next.reason ?? '')) changedFields.push('reason')
  }
  return { changed: changedFields.length > 0, changedFields }
}

/**
 * Builds a minimal, allowlisted child environment for the local F2 stdio MCP process.
 * Strictly strips T tokens, worker tokens, LLM keys, and unrelated process secrets.
 */
export function buildF2LocalChildEnv(
  entry: Pick<ResolvedF2LocalEntry, 'nativePyccdCli' | 'onlineKnowledgeViaF2' | 'providersRoot'>,
  baseEnv: NodeJS.ProcessEnv = process.env,
  platform: NodeJS.Platform = process.platform,
): Record<string, string> {
  const childEnv: Record<string, string> = {
    PYTHONUTF8: '1',
    PYTHONIOENCODING: 'utf-8',
    PYTHONNOUSERSITE: '1',
  }
  const allowlist = [
    'SYSTEMROOT',
    'SystemRoot',
    'WINDIR',
    'windir',
    'COMSPEC',
    'ComSpec',
    'TEMP',
    'TMP',
    'APPDATA',
    'USERPROFILE',
    'HOME',
    'XDG_DATA_HOME',
    'LOCALAPPDATA',
  ]
  const seenLower = new Set<string>()
  for (const key of allowlist) {
    const lower = key.toLowerCase()
    if (seenLower.has(lower)) continue
    const val = baseEnv[key]
    if (typeof val === 'string' && val.trim()) {
      childEnv[key] = val.trim()
      seenLower.add(lower)
    }
  }
  if (entry.providersRoot && isSafeAbsoluteDir(entry.providersRoot)) {
    const absRoot = resolve(entry.providersRoot)
    childEnv.LOCALAPPDATA = absRoot
    childEnv.XDG_DATA_HOME = absRoot
  }
  if (entry.nativePyccdCli && isValidNativePyccdCli(entry.nativePyccdCli, platform)) {
    childEnv.F2_PYCCD_CLI = resolve(entry.nativePyccdCli)
  }
  if (entry.onlineKnowledgeViaF2 === true) {
    childEnv.F2_PYCCD_KNOWLEDGE = '1'
  }
  return childEnv
}

function parseMcpToolCallResult(rawResult: unknown): F2McpCallResult {
  const rec = rawResult && typeof rawResult === 'object' && !Array.isArray(rawResult)
    ? (rawResult as Record<string, unknown>)
    : {}
  const mcpIsError = rec.isError === true
  const rawBlocks = Array.isArray(rec.content) ? rec.content : []
  const images: F2ImageBlock[] = []
  const textBlocks: Array<{ type: 'text'; text: string }> = []
  let envelope: Record<string, unknown> | undefined

  for (const block of rawBlocks) {
    if (!block || typeof block !== 'object' || Array.isArray(block)) continue
    const b = block as Record<string, unknown>
    if (
      b.type === 'image'
      && typeof b.data === 'string'
      && b.data.trim().length > 0
      && typeof b.mimeType === 'string'
      && b.mimeType.startsWith('image/')
    ) {
      images.push({ type: 'image', data: b.data, mimeType: b.mimeType })
      continue
    }
    if (b.type === 'text' && typeof b.text === 'string') {
      const trimmed = b.text.trim()
      if (trimmed.startsWith('{') && trimmed.endsWith('}')) {
        try {
          const parsed = JSON.parse(trimmed)
          if (parsed && typeof parsed === 'object' && !Array.isArray(parsed) && typeof (parsed as Record<string, unknown>).ok === 'boolean') {
            envelope = parsed as Record<string, unknown>
            continue
          }
        } catch { /* treat as plain text block */ }
      }
      textBlocks.push({ type: 'text', text: b.text })
    }
  }

  if (envelope) {
    if (textBlocks.length > 0) {
      const existingData = envelope.data && typeof envelope.data === 'object' && !Array.isArray(envelope.data)
        ? (envelope.data as Record<string, unknown>)
        : {}
      envelope = { ...envelope, data: { ...existingData, content: textBlocks } }
    }
    const ok = envelope.ok === true && !mcpIsError
    return { ok, isError: !ok, envelope, images }
  }

  if (images.length > 0 || textBlocks.length > 0) {
    const ok = !mcpIsError
    return {
      ok,
      isError: !ok,
      envelope: {
        ok,
        data: {
          content: textBlocks,
          ...(images.length > 0 ? { image_count: images.length } : {}),
        },
      },
      images,
    }
  }

  return {
    ok: !mcpIsError,
    isError: mcpIsError,
    envelope: mcpIsError
      ? { ok: false, error: { code: 'invalid_response', message: '云端 F2 返回空错误响应。' } }
      : { ok: true, data: {} },
    images: [],
  }
}

interface PendingRpc {
  resolve: (msg: Record<string, unknown>) => void
  reject: (err: Error) => void
  timer: ReturnType<typeof setTimeout>
  abortCleanup?: () => void
}

/**
 * Manages the trusted cloud-host local F2 stdio MCP child process (`f2_discover` & `f2_call`).
 * Serializes requests over line-delimited JSON-RPC 2.0, reports component health, guards busy config reloads,
 * and enforces strict no-replay / no-fallback semantics on timeouts, crashes, and denials.
 */
export class LocalF2Router {
  private currentEntry: ResolvedF2LocalEntry
  private pendingEntry: ResolvedF2LocalEntry | null = null
  private child: ChildProcessWithoutNullStreams | null = null
  private initialized = false
  private advertisedTools: string[] = []
  private nextRpcId = 1
  private stdoutBuf: Buffer = Buffer.alloc(0)
  private pendingRpc = new Map<number, PendingRpc>()
  private queue: Promise<unknown> = Promise.resolve()
  private inFlightCount = 0
  private disposed = false
  private readonly opts: LocalF2RouterOptions
  private readonly platform: NodeJS.Platform
  private readonly discoverTimeoutMs: number
  private readonly callTimeoutMs: number

  constructor(opts: LocalF2RouterOptions) {
    this.opts = opts
    this.platform = opts.platform ?? process.platform
    this.discoverTimeoutMs = opts.discoverTimeoutMs ?? DEFAULT_DISCOVER_TIMEOUT_MS
    this.callTimeoutMs = opts.callTimeoutMs ?? DEFAULT_CALL_TIMEOUT_MS
    this.currentEntry = opts.resolveEntry()
    this.logIgnoredNativeCli(this.currentEntry)
    this.updateHealth()
  }

  private logIgnoredNativeCli(entry: ResolvedF2LocalEntry): void {
    if (entry.mode === 'f2' && entry.ignoredNativePyccdCli) {
      this.opts.logger?.warn?.(
        'dsh-ops-superagent/f2-local: ignored unavailable/invalid nativePyccdCli "%s"; degrading gracefully without F2_PYCCD_CLI so F2 dynamic discovery remains active.',
        entry.ignoredNativePyccdCli,
      )
    }
  }

  /** Returns the currently active resolved F2 entry. */
  entry(): ResolvedF2LocalEntry {
    return this.currentEntry
  }

  /** Returns true when F2 is active or explicitly requested/configured but unavailable (blocks legacy local PyCCD MCP fallback). */
  isSuppressingLegacyPyccdMcp(): boolean {
    return this.currentEntry.mode === 'f2' || this.currentEntry.mode === 'f2_unavailable'
  }

  /** Returns true only when online knowledge is explicitly routed through F2 (avoids duplicate direct online KB MCP). */
  isSuppressingLegacyOnlineKnowledgeMcp(): boolean {
    return this.currentEntry.mode === 'f2' && this.currentEntry.onlineKnowledgeViaF2 === true
  }

  /** Returns a diagnostic snapshot of the local F2 router state (no secrets). */
  status(): LocalF2RouterStatus {
    return {
      mode: this.currentEntry.mode,
      active: this.currentEntry.active,
      configured: this.currentEntry.configured,
      source: this.currentEntry.source,
      configFile: this.currentEntry.configFile,
      reason: this.currentEntry.reason,
      message: this.currentEntry.message,
      running: Boolean(this.child && !this.child.killed && this.child.exitCode === null),
      pid: this.child?.pid ?? null,
      inFlight: this.inFlightCount,
      pendingReload: this.pendingEntry !== null,
      command: this.currentEntry.command,
      cwd: this.currentEntry.cwd,
      nativePyccdCli: isValidNativePyccdCli(this.currentEntry.nativePyccdCli, this.platform)
        ? this.currentEntry.nativePyccdCli
        : '',
      onlineKnowledgeViaF2: this.currentEntry.onlineKnowledgeViaF2,
      tools: [...this.advertisedTools],
    }
  }

  /**
   * Re-reads the trusted F2 entry and reconciles the running child process:
   * - Unchanged -> keeps the running process.
   * - Changed while busy (`inFlight > 0`) -> refuses hard switch, defers reload until idle.
   * - Changed while idle -> stops old process and switches immediately (next call spawns fresh with new env).
   */
  reconcileConfig(): LocalF2ReconcileResult {
    const next = this.opts.resolveEntry()
    const diff = diffF2LocalEntry(this.currentEntry, next, this.platform)
    if (!diff.changed) {
      this.pendingEntry = null
      this.updateHealth()
      return { changed: false, action: 'unchanged', busy: false, changedFields: [], entry: this.currentEntry }
    }
    if (this.inFlightCount > 0) {
      this.pendingEntry = next
      this.updateHealth()
      return {
        changed: true,
        action: 'deferred_busy',
        busy: true,
        changedFields: diff.changedFields,
        entry: this.currentEntry,
        nextEntry: next,
      }
    }
    this.stopChild('config_reloaded')
    this.currentEntry = next
    this.pendingEntry = null
    this.logIgnoredNativeCli(this.currentEntry)
    this.updateHealth()
    return {
      changed: true,
      action: 'reloaded',
      busy: false,
      changedFields: diff.changedFields,
      entry: this.currentEntry,
    }
  }

  /** Executes `f2_discover` (catalog / describe / skill.read / resource.read) against the local F2 stdio server. */
  discover(args: F2DiscoverArgs, signal?: AbortSignal): Promise<F2McpCallResult> {
    const cleanArgs: Record<string, unknown> = { op: args.op ?? 'catalog' }
    if (args.target !== undefined) cleanArgs.target = args.target
    if (args.id !== undefined) cleanArgs.id = args.id
    if (args.offset !== undefined) cleanArgs.offset = args.offset
    if (args.length !== undefined) cleanArgs.length = args.length
    return this.enqueueToolCall('f2_discover', cleanArgs, this.discoverTimeoutMs, signal)
  }

  /** Executes `f2_call` (channel `cli` or `mcp`) against the local F2 stdio server without auto-replay. */
  call(args: F2CallArgs, signal?: AbortSignal): Promise<F2McpCallResult> {
    const cleanArgs: Record<string, unknown> = { channel: args.channel }
    if (args.target !== undefined) cleanArgs.target = args.target
    if (args.channel === 'cli') {
      if (args.argv !== undefined) cleanArgs.argv = args.argv
      if (args.stdin !== undefined) cleanArgs.stdin = args.stdin
    } else {
      if (args.name !== undefined) cleanArgs.name = args.name
      if (args.arguments !== undefined) cleanArgs.arguments = args.arguments
    }
    return this.enqueueToolCall('f2_call', cleanArgs, this.callTimeoutMs, signal)
  }

  /** Stops the child process and prevents future calls. */
  async dispose(): Promise<void> {
    this.disposed = true
    this.pendingEntry = null
    this.stopChild('disposed')
  }

  private enqueueToolCall(
    toolName: 'f2_discover' | 'f2_call',
    args: Record<string, unknown>,
    timeoutMs: number,
    signal?: AbortSignal,
  ): Promise<F2McpCallResult> {
    let cancelledBeforeRun = false
    const run = async (): Promise<F2McpCallResult> => {
      if (cancelledBeforeRun || signal?.aborted) {
        return {
          ok: false,
          isError: true,
          envelope: {
            ok: false,
            error: {
              code: 'f2_aborted',
              message: '云端 F2 请求在排队等待期间已取消或超时，未实际派发。',
            },
          },
          images: [],
        }
      }
      if (this.disposed) {
        return {
          ok: false,
          isError: true,
          envelope: { ok: false, error: { code: 'f2_disposed', message: '云端 F2 本地路由已关闭。' } },
          images: [],
        }
      }
      if (this.inFlightCount === 0 && this.pendingEntry) {
        this.stopChild('deferred_config_reloaded')
        this.currentEntry = this.pendingEntry
        this.pendingEntry = null
        this.logIgnoredNativeCli(this.currentEntry)
        this.updateHealth()
      }
      if (
        this.inFlightCount === 0
        && this.currentEntry.active
        && this.currentEntry.nativePyccdCli
        && !isValidNativePyccdCli(this.currentEntry.nativePyccdCli, this.platform)
      ) {
        const staleCli = this.currentEntry.nativePyccdCli
        this.stopChild('native_cli_unavailable')
        this.currentEntry = { ...this.currentEntry, nativePyccdCli: '', ignoredNativePyccdCli: staleCli }
        this.logIgnoredNativeCli(this.currentEntry)
      }
      if (!this.currentEntry.active) {
        return {
          ok: false,
          isError: true,
          envelope: {
            ok: false,
            error: {
              code: this.currentEntry.reason ?? 'f2_unavailable',
              message: this.currentEntry.message ?? '云端 F2 本地入口未启用或不可用。',
            },
          },
          images: [],
        }
      }

      this.inFlightCount++
      let dispatched = false
      try {
        await this.ensureConnected(signal)
        dispatched = true
        const reply = await this.sendRequest('tools/call', { name: toolName, arguments: args }, timeoutMs, signal)
        if (reply.error && typeof reply.error === 'object') {
          const errObj = reply.error as Record<string, unknown>
          return {
            ok: false,
            isError: true,
            envelope: {
              ok: false,
              error: {
                code: 'rpc_error',
                upstream_code: errObj.code,
                message: String(errObj.message ?? 'F2 MCP 调用返回协议错误'),
              },
            },
            images: [],
          }
        }
        return parseMcpToolCallResult(reply.result)
      } catch (error) {
        // Never leave a wedged/desynchronized stdio child alive after timeout, abort, or broken pipe.
        this.stopChild(dispatched ? 'call_interrupted' : 'handshake_failed')
        if (toolName === 'f2_call' && dispatched) {
          return {
            ok: false,
            isError: true,
            envelope: {
              ok: false,
              error: {
                code: 'result_unknown',
                message: '云端 F2 工具调用超时或连接中断，结果未确认，请核对原操作，未自动重试。',
                outcome: 'unknown',
                automatic_retry: false,
              },
            },
            images: [],
          }
        }
        const detail = error instanceof Error ? error.message : String(error)
        return {
          ok: false,
          isError: true,
          envelope: {
            ok: false,
            error: {
              code: dispatched ? 'discovery_failed' : 'f2_unavailable',
              message: dispatched
                ? '无法读取云端 F2 目标目录或资料。'
                : `无法连接云端 F2 本地入口: ${detail}`,
            },
          },
          images: [],
        }
      } finally {
        this.inFlightCount--
        if (this.inFlightCount === 0 && this.pendingEntry) {
          this.stopChild('deferred_config_reloaded')
          this.currentEntry = this.pendingEntry
          this.pendingEntry = null
          this.updateHealth()
        }
      }
    }

    const prevQueue = this.queue
    const next = prevQueue.then(run, run)
    this.queue = next.then(() => undefined, () => undefined)
    const queueBudgetMs = Math.max(timeoutMs, 30_000)
    return new Promise<F2McpCallResult>((resolve, reject) => {
      let settled = false
      const cleanup = () => {
        clearTimeout(queueTimer)
        signal?.removeEventListener('abort', onAbort)
      }
      const onAbort = () => {
        if (settled) return
        settled = true
        cancelledBeforeRun = true
        cleanup()
        next.catch(() => {})
        resolve({
          ok: false,
          isError: true,
          envelope: {
            ok: false,
            error: {
              code: 'f2_aborted',
              message: '云端 F2 调用等待期间被取消。',
            },
          },
          images: [],
        })
      }
      const queueTimer = setTimeout(() => {
        if (settled) return
        settled = true
        cancelledBeforeRun = true
        cleanup()
        next.catch(() => {})
        resolve({
          ok: false,
          isError: true,
          envelope: {
            ok: false,
            error: {
              code: toolName === 'f2_call' ? 'result_unknown' : 'f2_queue_timeout',
              message: `云端 F2 本地调用排队或执行超过 ${queueBudgetMs}ms 上限，已主动返回。`,
              ...(toolName === 'f2_call' ? { outcome: 'unknown', automatic_retry: false } : {}),
            },
          },
          images: [],
        })
      }, queueBudgetMs + 5_000)
      queueTimer.unref?.()
      if (signal) {
        if (signal.aborted) { onAbort(); return }
        signal.addEventListener('abort', onAbort, { once: true })
      }
      next.then(
        val => {
          if (settled) return
          settled = true
          cleanup()
          resolve(val)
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

  private async ensureConnected(signal?: AbortSignal): Promise<void> {
    if (this.child && this.initialized && !this.child.killed && this.child.exitCode === null) {
      return
    }
    this.stopChild('reconnect')
    const entry = this.currentEntry
    const baseEnv = this.opts.env ? this.opts.env() : process.env
    const childEnv = buildF2LocalChildEnv(entry, baseEnv, this.platform)
    const child = spawn(entry.command, entry.mcpArgs, {
      cwd: entry.cwd,
      env: childEnv,
      stdio: ['pipe', 'pipe', 'pipe'],
      windowsHide: true,
    })
    this.child = child
    this.initialized = false
    this.advertisedTools = []
    this.stdoutBuf = Buffer.alloc(0)

    child.stdout.on('data', (chunk: Buffer) => {
      if (this.child !== child) return
      this.onStdoutChunk(chunk)
    })
    child.stderr.on('data', (chunk: Buffer) => {
      if (this.child !== child) return
      const text = chunk.toString('utf8').trim()
      if (text) this.opts.logger?.warn?.('dsh-ops-superagent/f2-local stderr: %s', text.slice(0, 400))
    })
    child.on('error', (err: Error) => {
      if (this.child !== child) return
      this.failAllPending(new Error(`F2 child process error: ${err.message}`))
      this.child = null
      this.initialized = false
    })
    child.on('exit', (code, sig) => {
      if (this.child !== child) return
      this.failAllPending(new Error(`F2 child exited (code=${String(code)}, signal=${String(sig)})`))
      this.child = null
      this.initialized = false
    })

    const initReply = await this.sendRequest(
      'initialize',
      {
        protocolVersion: MCP_PROTOCOL_VERSION,
        capabilities: {},
        clientInfo: { name: 'dsh-ops-superagent', version: '0.3.0' },
      },
      HANDSHAKE_TIMEOUT_MS,
      signal,
    )
    if (!initReply.result || typeof initReply.result !== 'object') {
      throw new Error('F2 MCP initialize failed')
    }
    this.sendNotification('notifications/initialized')
    const listReply = await this.sendRequest('tools/list', {}, HANDSHAKE_TIMEOUT_MS, signal)
    const toolsList = (listReply.result as { tools?: Array<{ name?: unknown }> } | undefined)?.tools
    const names = Array.isArray(toolsList)
      ? toolsList.map(t => String(t?.name ?? '')).filter(Boolean)
      : []
    if (!names.includes('f2_discover') || !names.includes('f2_call')) {
      throw new Error(`F2 MCP server missing required tools (got: ${names.join(', ') || 'none'})`)
    }
    this.advertisedTools = names
    this.initialized = true
    this.updateHealth()
  }

  private onStdoutChunk(chunk: Buffer): void {
    this.stdoutBuf = Buffer.concat([this.stdoutBuf, chunk])
    if (this.stdoutBuf.length > MAX_STDIO_LINE_BYTES) {
      this.failAllPending(new Error('F2 stdio response exceeded 16 MiB limit'))
      this.stopChild('line_too_large')
      return
    }
    let idx: number
    while ((idx = this.stdoutBuf.indexOf(0x0a)) >= 0) {
      const lineBuf = this.stdoutBuf.subarray(0, idx)
      this.stdoutBuf = this.stdoutBuf.subarray(idx + 1)
      const line = lineBuf.toString('utf8').replace(/\r$/, '').trim()
      if (!line) continue
      let msg: Record<string, unknown>
      try {
        const parsed = JSON.parse(line)
        if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) continue
        msg = parsed as Record<string, unknown>
      } catch {
        continue
      }
      const id = msg.id
      if (typeof id === 'number') {
        const pending = this.pendingRpc.get(id)
        if (pending) {
          this.pendingRpc.delete(id)
          clearTimeout(pending.timer)
          pending.abortCleanup?.()
          pending.resolve(msg)
        }
      }
    }
  }

  private sendNotification(method: string, params?: Record<string, unknown>): void {
    const child = this.child
    if (!child || !child.stdin.writable) return
    const payload = JSON.stringify({ jsonrpc: '2.0', method, ...(params ? { params } : {}) }) + '\n'
    child.stdin.write(payload, 'utf8')
  }

  private sendRequest(
    method: string,
    params: Record<string, unknown>,
    timeoutMs: number,
    signal?: AbortSignal,
  ): Promise<Record<string, unknown>> {
    const child = this.child
    if (!child || !child.stdin.writable) {
      return Promise.reject(new Error('F2 stdio pipe is not writable'))
    }
    if (signal?.aborted) {
      return Promise.reject(new Error('F2 request aborted'))
    }
    const id = this.nextRpcId++
    const line = JSON.stringify({ jsonrpc: '2.0', id, method, params }) + '\n'
    return new Promise<Record<string, unknown>>((resolvePromise, rejectPromise) => {
      const timer = setTimeout(() => {
        if (!this.pendingRpc.delete(id)) return
        pending.abortCleanup?.()
        rejectPromise(new Error(`F2 MCP request timed out after ${timeoutMs}ms (${method})`))
      }, timeoutMs)

      let abortCleanup: (() => void) | undefined
      if (signal) {
        const onAbort = () => {
          if (!this.pendingRpc.delete(id)) return
          clearTimeout(timer)
          rejectPromise(new Error(`F2 MCP request aborted (${method})`))
        }
        signal.addEventListener('abort', onAbort, { once: true })
        abortCleanup = () => signal.removeEventListener('abort', onAbort)
      }

      const pending: PendingRpc = { resolve: resolvePromise, reject: rejectPromise, timer, abortCleanup }
      this.pendingRpc.set(id, pending)
      try {
        child.stdin.write(line, 'utf8', writeErr => {
          if (writeErr && this.pendingRpc.delete(id)) {
            clearTimeout(timer)
            abortCleanup?.()
            rejectPromise(writeErr)
          }
        })
      } catch (err) {
        if (this.pendingRpc.delete(id)) {
          clearTimeout(timer)
          abortCleanup?.()
          rejectPromise(err instanceof Error ? err : new Error(String(err)))
        }
      }
    })
  }

  private failAllPending(err: Error): void {
    for (const [id, pending] of this.pendingRpc.entries()) {
      this.pendingRpc.delete(id)
      clearTimeout(pending.timer)
      pending.abortCleanup?.()
      pending.reject(err)
    }
  }

  private stopChild(reason: string): void {
    const child = this.child
    this.child = null
    this.initialized = false
    this.stdoutBuf = Buffer.alloc(0)
    this.failAllPending(new Error(`F2 stdio process stopped (${reason})`))
    if (!child) return
    const pid = child.pid
    try { child.stdin.end() } catch { /* ignore */ }
    try {
      if (child.exitCode === null && !child.killed) {
        child.kill()
      }
    } catch { /* ignore */ }
    // On Windows, also terminate any hung sub-CLI process tree spawned by f2.exe so stdio pipes never linger.
    if (this.platform === 'win32' && typeof pid === 'number' && Number.isInteger(pid) && pid > 0) {
      try {
        const killer = spawn('taskkill', ['/PID', String(pid), '/T', '/F'], {
          windowsHide: true,
          stdio: 'ignore',
        })
        killer.on('error', () => {})
        killer.unref?.()
      } catch { /* best-effort tree cleanup */ }
    }
  }

  private updateHealth(): void {
    const health = this.opts.health
    if (!health) return
    const at = new Date().toISOString()
    if (this.currentEntry.mode === 'f2') {
      const suffix = this.pendingEntry ? ' (配置变更待空闲重建)' : ''
      health.set({
        state: 'ready',
        detail: `云端本机 F2 统一入口已就绪 (${this.currentEntry.source})${suffix}`,
        at,
      })
    } else if (this.currentEntry.mode === 'f2_unavailable') {
      health.set({
        state: 'error',
        detail: `${this.currentEntry.reason ?? 'f2_unavailable'}: ${this.currentEntry.message ?? '云端 F2 不可用'}`,
        at,
      })
    } else if (this.currentEntry.mode === 'disabled') {
      health.set({
        state: 'paused',
        detail: this.currentEntry.message ?? '云端本机 F2 入口已显式关闭',
        at,
      })
    } else {
      health.set({
        state: 'ready',
        detail: '云端本机 F2 未配置（保留现有外置 Skill 与 T 通道）',
        at,
      })
    }
  }
}
