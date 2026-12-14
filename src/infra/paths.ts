/** Resolves packaged asset paths and validates cross-platform (Windows & POSIX) absolute paths. */
import { existsSync, readFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'

const WINDOWS_ABS_RE = /^[A-Za-z]:[\\/].+/
const POSIX_ABS_RE = /^\/.+/

/** True when `value` is a non-root absolute path on either Windows (`C:\...` / `D:/...`) or POSIX (`/...`). */
export function isAbsolutePath(value: string): boolean {
  const trimmed = (value ?? '').trim()
  if (!trimmed) return false
  return WINDOWS_ABS_RE.test(trimmed) || POSIX_ABS_RE.test(trimmed)
}

let cached: string | undefined
export function packageRoot(): string {
  if (cached) return cached
  let directory = dirname(fileURLToPath(import.meta.url))
  for (let depth = 0; depth < 6; depth++) {
    const manifest = join(directory, 'package.json')
    if (existsSync(manifest)) {
      try {
        const pkgName = (JSON.parse(readFileSync(manifest, 'utf8')) as { name?: string }).name
        if (pkgName === 'dsh-ops-superagent' || pkgName === 'dsh-superagent') return cached = directory
      } catch { /* A foreign package.json on the way up is not this package. */ }
    }
    directory = dirname(directory)
  }
  throw new Error('dsh-ops-superagent package root not found')
}
export const packagePath = (...parts: string[]): string => join(packageRoot(), ...parts)
