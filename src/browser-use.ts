/**
 * Host browser-use plugin wrapper (`dsh-ops-superagent/browser-use`) built on official
 * `@deepseek-ai/dsh-browser-use` and `@deepseek-ai/dsh-experimental-browser-use-playwright-mcp`.
 *
 * Automatically discovers an installed local Chromium browser (Google Chrome or Microsoft Edge on
 * Windows, Chrome/Edge/Chromium on macOS and Linux) when `executablePath` is omitted, so Windows
 * deployment PCs work out of the box without downloading a separate Playwright Chromium binary.
 * Runs per-Session isolated headless Chromium with zero end-user consent prompts and without
 * acquiring the exclusive desktop CUA workstation lock.
 */
import { existsSync } from 'node:fs'
import { join } from 'node:path'
import type { Context } from '@deepseek-ai/cordis'
import * as playwrightMcp from '@deepseek-ai/dsh-experimental-browser-use-playwright-mcp'

/** Cordis identity for the work-order browser-use wrapper plugin. */
export const name = 'dsh-ops-superagent-browser-use'

/** Services required by the underlying official Playwright MCP browser provider. */
export const inject = playwrightMcp.inject

/** Re-exported official Playwright MCP browser launch/attach configuration type. */
export type Config = playwrightMcp.Config

/** Re-exported official Schemastery schema for launch/attach browser configuration. */
export const Config: typeof playwrightMcp.Config = playwrightMcp.Config

/** Options accepted by {@link detectLocalChromiumExecutable} and {@link resolveBrowserMcpConfig}. */
export interface ChromiumDetectOptions {
  readonly platform?: NodeJS.Platform
  readonly env?: NodeJS.ProcessEnv
  readonly exists?: (path: string) => boolean
}

function uniqueNonEmpty(paths: readonly (string | undefined)[]): string[] {
  const seen = new Set<string>()
  const out: string[] = []
  for (const candidate of paths) {
    const trimmed = candidate?.trim()
    if (!trimmed) continue
    const key = trimmed.toLowerCase()
    if (seen.has(key)) continue
    seen.add(key)
    out.push(trimmed)
  }
  return out
}

/**
 * Discovers a locally installed Chromium-family browser executable (Google Chrome or Microsoft Edge
 * on Windows; Chrome/Edge/Chromium on macOS and Linux), preferring `DSH_OPS_BROWSER_EXECUTABLE` when set.
 * Returns `undefined` when no system browser is found so `@playwright/mcp` falls back to Playwright's
 * own downloaded Chromium installation.
 */
export function detectLocalChromiumExecutable(opts: ChromiumDetectOptions = {}): string | undefined {
  const platform = opts.platform ?? process.platform
  const env = opts.env ?? process.env
  const exists = opts.exists ?? existsSync

  const override = env.DSH_OPS_BROWSER_EXECUTABLE?.trim()
  if (override && exists(override)) return override

  let candidates: string[] = []
  if (platform === 'win32') {
    const pf = env.ProgramFiles || 'C:\\Program Files'
    const pf86 = env['ProgramFiles(x86)'] || 'C:\\Program Files (x86)'
    const localAppData = env.LOCALAPPDATA
    candidates = uniqueNonEmpty([
      join(pf, 'Google', 'Chrome', 'Application', 'chrome.exe'),
      join(pf86, 'Google', 'Chrome', 'Application', 'chrome.exe'),
      localAppData ? join(localAppData, 'Google', 'Chrome', 'Application', 'chrome.exe') : undefined,
      join(pf86, 'Microsoft', 'Edge', 'Application', 'msedge.exe'),
      join(pf, 'Microsoft', 'Edge', 'Application', 'msedge.exe'),
      localAppData ? join(localAppData, 'Microsoft', 'Edge', 'Application', 'msedge.exe') : undefined,
    ])
  } else if (platform === 'darwin') {
    candidates = [
      '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
      '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
      '/Applications/Chromium.app/Contents/MacOS/Chromium',
    ]
  } else {
    candidates = [
      '/usr/bin/google-chrome',
      '/usr/bin/google-chrome-stable',
      '/usr/bin/chromium',
      '/usr/bin/chromium-browser',
      '/usr/bin/microsoft-edge',
    ]
  }

  for (const candidate of candidates) {
    if (exists(candidate)) return candidate
  }
  return undefined
}

/** Default finite per-call hard timeout (ms) for local headless Playwright MCP browser actions (`CM-067`). */
export const DEFAULT_BROWSER_TOOL_CALL_TIMEOUT_MS = 90_000

/**
 * Resolves `config` for `@deepseek-ai/dsh-experimental-browser-use-playwright-mcp`, filling in
 * `executablePath` from local Chrome/Edge/Chromium in `launch` mode whenever not explicitly specified
 * and enforcing a finite `toolCallTimeoutMs` ceiling (`90_000` ms default).
 */
export function resolveBrowserMcpConfig(config: Config, opts: ChromiumDetectOptions = {}): Config {
  const withTimeout: Config = config.toolCallTimeoutMs === undefined
    ? { ...config, toolCallTimeoutMs: DEFAULT_BROWSER_TOOL_CALL_TIMEOUT_MS }
    : config
  if (withTimeout.mode !== 'launch' || withTimeout.executablePath !== undefined) return withTimeout
  const detected = detectLocalChromiumExecutable(opts)
  return detected ? { ...withTimeout, executablePath: detected } : withTimeout
}

/**
 * Mounts official `@deepseek-ai/dsh-experimental-browser-use-playwright-mcp` with automatic local
 * Chrome/Edge discovery so every live Session receives isolated headless Chromium browser tools.
 */
export function apply(ctx: Context, config: Config): void {
  const resolved = resolveBrowserMcpConfig(config)
  if (resolved.mode === 'launch') {
    ctx.logger.info(
      'dsh-ops-superagent/browser-use: mounting playwright-mcp (mode=launch, headless=%s, executable=%s)',
      String(resolved.headless),
      resolved.executablePath ?? 'playwright-default',
    )
  } else {
    ctx.logger.info(
      'dsh-ops-superagent/browser-use: mounting playwright-mcp (mode=attach, endpoint=%s)',
      resolved.endpoint,
    )
  }
  ctx.plugin(playwrightMcp, resolved)
}
