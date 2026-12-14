/**
 * Cross-platform (Windows & POSIX) environment preparation and subprocess helper for dsh-ops-superagent.
 * Unlike upstream dsh-superagent, no POSIX `#!/bin/sh` shims, `gh`, `lark-cli`, or `worker-gitconfig` are required.
 */
import { mkdir } from 'node:fs/promises'
import { realpathSync } from 'node:fs'
import { delimiter, join, resolve } from 'node:path'
import type { SubprocessOutputReader, SubprocessRuntime } from '@deepseek-ai/dsh-subprocess'
import { CliError } from './commands.ts'

/** Reserved commands that cannot be placed in blockedCommands. */
export const WORKER_COMMANDS: readonly string[] = ['pwsh', 'powershell', 'bash', 'sh', 'node', 'git']

const childDir = (base: string, child: string): string =>
  base.startsWith('/') ? `${base.replace(/\/+$/, '')}/${child}` : join(base, child)

export const workRoot = (stateDir: string): string => childDir(stateDir, 'work')
export const defaultSkillsDir = (stateDir: string): string => childDir(stateDir, 'skills')

const WINDOWS_RESERVED_NAMES = new Set([
  'con', 'prn', 'aux', 'nul',
  ...Array.from({ length: 9 }, (_, i) => `com${i + 1}`),
  ...Array.from({ length: 9 }, (_, i) => `lpt${i + 1}`),
])
const UNSAFE_SEGMENT_RE = /[\\/:*?"<>|\x00-\x1f]/g

/**
 * Sanitizes a single path segment using the exact same rule as `ops-api/vault.py` (`sanitize_segment`, max_len=110),
 * so DSH Worker session folders match the server's `vault/<folder_key>/` directory names 1:1.
 */
export function sanitizeFolderSegment(raw: string, maxLen = 110, fallback = 'WO'): string {
  let cleaned = String(raw ?? '').trim().replace(UNSAFE_SEGMENT_RE, '_')
  cleaned = cleaned.replace(/\s+/g, '_').replace(/^[._ ]+|[._ ]+$/g, '')
  if (!cleaned || cleaned === '.' || cleaned === '..' || WINDOWS_RESERVED_NAMES.has(cleaned.toLowerCase())) {
    cleaned = fallback
  }
  if (cleaned.length > maxLen) {
    cleaned = cleaned.slice(0, maxLen).replace(/[._ ]+$/g, '') || fallback
  }
  return cleaned
}

/** Resolves the exact workspace folder name for a work order from its server `folder_key` (falling back to `woId`). */
export function resolveWorkOrderFolderName(folderKey: string | undefined, woId: string): string {
  const safeWo = sanitizeFolderSegment(woId, 110, 'WO')
  const candidate = String(folderKey ?? '').trim()
  return candidate ? sanitizeFolderSegment(candidate, 110, safeWo) : safeWo
}

export function sameDirectory(a: string, b: string): boolean {
  const real = (path: string): string => { try { return realpathSync(path) } catch { return resolve(path) } }
  return real(a) === real(b)
}

export function withoutDirectory(path: string, dir: string): string {
  return path.split(delimiter).filter(entry => entry && !sameDirectory(entry, dir)).join(delimiter)
}

/**
 * Strip ambient platform/VCS credentials from inherited environments so worker shells never accidentally
 * read an operator's master token.
 */
export function agentVariables(): Record<string, string | undefined> {
  return {
    OPS_AGENT_TOKEN: undefined,
    OPS_BOT_TOKEN: undefined,
    GH_TOKEN: undefined,
    GITHUB_TOKEN: undefined,
    GIT_TERMINAL_PROMPT: '0',
  }
}

/** Ensure `<stateDir>`, `<stateDir>/work`, and `<skillsDir>` exist cleanly on Windows and POSIX. */
export async function prepareWorkDirectories(stateDir: string, skillsDir: string): Promise<void> {
  await mkdir(stateDir, { recursive: true })
  await mkdir(workRoot(stateDir), { recursive: true })
  await mkdir(skillsDir, { recursive: true })
}

/** Applies environment overrides to `process.env` and returns a restore callback. */
export function applyEnvironment(variables: Record<string, string | undefined>): () => void {
  const previous = Object.fromEntries(Object.keys(variables).map(name => [name, process.env[name]]))
  const apply = (env: Record<string, string | undefined>): void => {
    for (const [name, value] of Object.entries(env)) {
      if (value === undefined) delete process.env[name]
      else process.env[name] = value
    }
  }
  apply(variables)
  return () => { apply(previous) }
}

/** Spawns a command through the DSH subprocess runtime (which strips credential-shaped env vars). */
export async function runAsWorker(
  subprocess: SubprocessRuntime,
  argv: string[],
  cwd: string,
  signal: AbortSignal,
  env?: Record<string, string>,
): Promise<string> {
  const handle = subprocess.spawn({
    argv,
    cwd,
    graceMs: 2000,
    signal,
    ...env ? { env } : {},
    stdio: { stdin: 'ignore', stdout: { maxBytes: 1 << 20 }, stderr: { maxBytes: 1 << 16 } },
  })
  const { exitCode } = await handle.done
  const read = (reader: SubprocessOutputReader | undefined): string => reader?.readFrom(0).text ?? ''
  if (exitCode === 0) return read(handle.collected.stdout)
  const ended = exitCode === null ? 'was stopped before it finished' : `exited with ${exitCode}`
  throw new CliError(read(handle.collected.stderr).trim() || `${argv.join(' ')} ${ended}`, undefined, exitCode ?? undefined)
}
