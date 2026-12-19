/**
 * Builds the official `@deepseek-ai/dsh-cua-animations` native overlay executable (`dsh-cua-animator.exe`
 * on Windows) so cobalt-blue glowing window borders and virtual pointer animations render during Computer Use.
 *
 * Usage:
 *   node scripts/build-cua-animations.mjs            # strict build (exits non-zero if .NET SDK is missing)
 *   node scripts/build-cua-animations.mjs --optional # warns and exits 0 if toolchain is unavailable
 */
import { spawnSync } from 'node:child_process'
import { existsSync } from 'node:fs'
import { createRequire } from 'node:module'
import { dirname, join } from 'node:path'

const optional = process.argv.includes('--optional')
const force = process.argv.includes('--force')

if (process.platform !== 'win32' && process.platform !== 'darwin') {
  console.log(`[cua-animations] skipped on unsupported platform: ${process.platform}`)
  process.exit(0)
}

const require = createRequire(import.meta.url)
let pkgJsonPath
try {
  pkgJsonPath = require.resolve('@deepseek-ai/dsh-cua-animations/package.json')
} catch (error) {
  console.error('[cua-animations] @deepseek-ai/dsh-cua-animations is not installed; run `corepack pnpm install` first.')
  process.exit(optional ? 0 : 1)
}

const pkgRoot = dirname(pkgJsonPath)
const buildScript = join(pkgRoot, 'native', 'build.mjs')
const targetDir = join(pkgRoot, 'native', 'bin', `${process.platform}-${process.arch}`)
const expectedExe = join(targetDir, process.platform === 'win32' ? 'dsh-cua-animator.exe' : 'dsh-cua-animator')

if (!force && existsSync(expectedExe)) {
  console.log(`[cua-animations] already built: ${expectedExe}`)
  process.exit(0)
}

const check = spawnSync(process.execPath, [buildScript, '--check-toolchain'], { stdio: 'inherit' })
if (check.status !== 0) {
  const hint = process.platform === 'win32'
    ? 'Install .NET 10+ SDK (e.g. `winget install Microsoft.DotNet.SDK.10`) and re-run `corepack pnpm run build:cua-animations`.'
    : 'Install Xcode Command Line Tools (`xcode-select --install`) and re-run `corepack pnpm run build:cua-animations`.'
  console.warn(`[cua-animations] native toolchain missing; CUA still works without visual border/pointer animations. ${hint}`)
  process.exit(optional ? 0 : (check.status ?? 2))
}

const build = spawnSync(process.execPath, [buildScript], { stdio: 'inherit', cwd: pkgRoot })
if (build.status !== 0) {
  console.error(`[cua-animations] native build failed (exit ${build.status ?? 'unknown'}).`)
  process.exit(optional ? 0 : (build.status ?? 1))
}

if (!existsSync(expectedExe)) {
  console.error(`[cua-animations] build finished but expected executable not found: ${expectedExe}`)
  process.exit(optional ? 0 : 1)
}

console.log(`[cua-animations] ready: ${expectedExe}`)
