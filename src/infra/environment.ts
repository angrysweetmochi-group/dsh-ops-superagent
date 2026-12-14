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
