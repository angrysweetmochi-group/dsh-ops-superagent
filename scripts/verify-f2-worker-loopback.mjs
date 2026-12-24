#!/usr/bin/env node
/**
 * CM-014 Scheme A: Isolated Repeatable Local Loopback Verification Runner for D Cloud Worker + F2 Portable Runtime.
 *
 * Strictly uses temporary directories (`os.tmpdir()`), isolated `LOCALAPPDATA`, synthetic multi-instance local HTTP
 * providers, and a synthetic local loopback Agent Center T server (`127.0.0.1`).
 * NEVER touches production networks, real machines, real work orders, user profiles, or packaging slots.
 *
 * Usage:
 *   # Verify against F2 portable directory (`f2.exe` + `_internal/`), with optional trusted native CLI:
 *   node scripts/verify-f2-worker-loopback.mjs --f2-bin "<abs-path-to-f2.exe>" [--native-cli "<abs-path-to-pyccd.exe>"]
 *
 *   # Or verify against Python `skill_router` package:
 *   node scripts/verify-f2-worker-loopback.mjs --python "<abs-path-to-python.exe>" --router-root "<abs-path-to-F2-machine-tools>"
 */
import { spawnSync } from 'node:child_process'
import { existsSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const __dirname = dirname(fileURLToPath(import.meta.url))
const REPO_ROOT = resolve(__dirname, '..')
const VITEST_ENTRY = join(REPO_ROOT, 'node_modules', 'vitest', 'vitest.mjs')

function parseArgs(argv) {
  const out = {
    f2Bin: process.env.DSH_OPS_F2_TEST_BIN || '',
    python: process.env.DSH_OPS_F2_TEST_PYTHON || '',
    routerRoot: process.env.DSH_OPS_F2_TEST_ROOT || '',
    nativeCli: process.env.DSH_OPS_F2_TEST_NATIVE_CLI || '',
  }
  for (let i = 0; i < argv.length; i++) {
    const k = argv[i]
    const v = argv[i + 1]
    if (k === '--f2-bin' && v) { out.f2Bin = v; i++ }
    else if (k === '--python' && v) { out.python = v; i++ }
    else if (k === '--router-root' && v) { out.routerRoot = v; i++ }
    else if (k === '--native-cli' && v) { out.nativeCli = v; i++ }
  }
  return out
}

const args = parseArgs(process.argv.slice(2))
if (!args.f2Bin && !(args.python && args.routerRoot)) {
  console.error(
    'Usage:\n'
    + '  node scripts/verify-f2-worker-loopback.mjs --f2-bin "<abs-path-to-f2.exe>" [--native-cli "<abs-path-to-pyccd.exe>"]\n'
    + '  node scripts/verify-f2-worker-loopback.mjs --python "<abs-path-to-python>" --router-root "<abs-path-to-F2-machine-tools>"',
  )
  process.exit(2)
}

if (!existsSync(VITEST_ENTRY)) {
  console.error(`Local vitest entrypoint not found at ${VITEST_ENTRY}. Run "corepack pnpm install" first.`)
  process.exit(2)
}

const env = { ...process.env }
if (args.f2Bin) env.DSH_OPS_F2_TEST_BIN = resolve(args.f2Bin)
else delete env.DSH_OPS_F2_TEST_BIN
if (args.python) env.DSH_OPS_F2_TEST_PYTHON = resolve(args.python)
else delete env.DSH_OPS_F2_TEST_PYTHON
if (args.routerRoot) env.DSH_OPS_F2_TEST_ROOT = resolve(args.routerRoot)
else delete env.DSH_OPS_F2_TEST_ROOT
if (args.nativeCli) env.DSH_OPS_F2_TEST_NATIVE_CLI = resolve(args.nativeCli)
else delete env.DSH_OPS_F2_TEST_NATIVE_CLI

const res = spawnSync(
  process.execPath,
  [VITEST_ENTRY, 'run', 'tests/ops-f2-local-router.spec.ts', 'tests/ops-f2-portable-loopback.spec.ts'],
  {
    cwd: REPO_ROOT,
    env,
    stdio: 'inherit',
    windowsHide: true,
  },
)

process.exit(res.status ?? 1)
