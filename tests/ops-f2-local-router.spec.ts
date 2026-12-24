/**
 * CM-014 Scheme A: Cloud-host local F2 unified skill router (`f2_discover` & `f2_call`) regression suite.
 *
 * Strictly uses temporary directories, synthetic providers, and local loopback (`127.0.0.1`) — zero production
 * endpoints, zero real machines/work orders, and zero hardcoded dev paths.
 *
 * Covers:
 * 1. Five trusted config modes (`f2`, `unconfigured`, `disabled`, `f2_unavailable` with exact reason codes),
 *    security path rejection (relative, UNC, symlink), diff detection, and secret-free child env allowlist.
 * 2. Real stdio MCP JSON-RPC 2.0 `LocalF2Router` lifecycle: discovery, on-demand describe, Chinese UTF-8 pagination,
 *    CLI & MCP routing, visual PNG image attachment without base64 text bloat, error passthrough, timeout/crash
 *    `result_unknown` with strictly ZERO auto-replay, and busy-safe config reload / idle process rebuild.
 * 3. Full D `Sessions` + `ToolRuntime` + `executorTools` + `mainTools` + `opsWorkerTools` dual-track isolation:
 *    - Router and active work-order Worker receive exactly 2 fixed F2 tools (`f2_discover`, `f2_call`).
 *    - `kb_summary` archive Worker does NOT receive and is strictly blocked from `f2_discover` / `f2_call`.
 *    - `paused` / `stopped` / `revoked` leases immediately block `f2_discover` / `f2_call`.
 *    - Legacy direct local PyCCD MCP tools are suppressed when F2 is active or `f2_unavailable` (no silent fallback),
 *      while independent online knowledge MCP stays allowed unless `onlineKnowledgeViaF2: true`.
 *    - Same Worker runs cloud-host `f2_discover`/`f2_call` alongside remote-machine T `ops_hub_catalog` /
 *      `ops_hub_describe` / `ops_hub_execute` (including remote `cli.run`) with zero cross-contamination.
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import { mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { ToolCallId } from '@deepseek-ai/dsh-llm'
import { createScope } from '@deepseek-ai/dsh-scope'
import { SessionId, type Session } from '@deepseek-ai/dsh-session'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import * as ToolRegistryNative from '@deepseek-ai/dsh-tool-registry-native'
import ToolRuntime from '@deepseek-ai/dsh-tools'
import { afterEach, describe, expect, it } from 'vitest'
import { Prompts } from '../src/app/prompts.ts'
import {
  Sessions,
  isF2LocalTool,
  isLegacyLocalPyccdMcpTool,
  isLegacyOnlineKnowledgeMcpTool,
} from '../src/app/sessions.ts'
import { Store } from '../src/app/store.ts'
import { executorTools } from '../src/app/tools/executor.ts'
import { F2_RENDER_IMAGES_KEY, f2LocalTools } from '../src/app/tools/f2-local.ts'
import { mainTools } from '../src/app/tools/main.ts'
import { Engine, type Policy, type SourceScope, type Trigger } from '../src/core/index.ts'
import { ticketExecution, workerSessionId } from '../src/executor/dsh.ts'
import { HealthBoard } from '../src/infra/health.ts'
import { OpsApiClient } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import {
  F2_LOCAL_CONFIG_SCHEMA,
  LocalF2Router,
  buildF2LocalChildEnv,
  diffF2LocalEntry,
  resolveTrustedF2LocalEntry,
} from '../src/ops/f2-local.ts'
import { WorkerLeaseManager, leaseKeyOf } from '../src/ops/leases.ts'
import { WorkerMcpSessionManager } from '../src/ops/worker-mcp.ts'
import { describeWorkerToolActivityPlain } from '../src/sources/ops.ts'

// Valid 1x1 transparent PNG
const SAMPLE_PNG_BASE64 = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=='

const cleanups: Array<() => Promise<void>> = []

afterEach(async () => {
  while (cleanups.length) {
    await cleanups.pop()!().catch(() => {})
  }
})

function mkTmp(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix))
  cleanups.push(async () => { rmSync(dir, { recursive: true, force: true }) })
  return dir
}

function makeFakeSession(id: SessionId): Session {
  return {
    id,
    header: {
      version: 2,
      id,
      createdAt: Date.now(),
      isSeeded: false,
    },
    seq: 0,
    snapshotEvents: () => [],
    requestHeader: () => undefined,
  } as unknown as Session
}

function makeTrigger(woId: string): Trigger {
  return {
    id: `trig-${woId}`,
    source: 'ops',
    threads: [{ source: 'ops', id: woId }],
    actor: { source: 'ops', id: 'ops-platform' },
    human: true,
    addressed: 'direct',
    at: new Date().toISOString(),
    text: `Work order ${woId}`,
    channel: { source: 'ops', thread: `ops:${woId}`, address: { workOrderId: woId } },
    meta: { workOrderId: woId },
  }
}

/**
 * Writes a self-contained synthetic CM-014 stdio MCP server script executed by Node (`process.execPath`),
 * mimicking `skill_router/mcp_stdio.py` (`f2_discover` + `f2_call`) for deterministic cross-platform tests.
 */
function writeSyntheticF2StdioScript(dir: string, stateFile: string): string {
  const scriptPath = join(dir, 'synthetic-f2-mcp.mjs')
  const code = `
import { appendFileSync, readFileSync, writeFileSync } from 'node:fs'
import { createInterface } from 'node:readline'

const STATE_FILE = ${JSON.stringify(stateFile)}
const SAMPLE_PNG = ${JSON.stringify(SAMPLE_PNG_BASE64)}
const CHINESE_SKILL = Buffer.from('云端本机PyCCD诊断指南：第一段检查流程状态，第二段核对节点参数，第三段导出样图与日志。', 'utf8')

function bumpCount(key) {
  let state = {}
  try { state = JSON.parse(readFileSync(STATE_FILE, 'utf8')) } catch {}
  state[key] = (state[key] || 0) + 1
  state.lastPid = process.pid
  state.envKeys = Object.keys(process.env).sort()
  state.nativeCli = process.env.F2_PYCCD_CLI || ''
  state.knowledge = process.env.F2_PYCCD_KNOWLEDGE || ''
  writeFileSync(STATE_FILE, JSON.stringify(state), 'utf8')
  return state[key]
}

const TOOLS = [
  { name: 'f2_discover', description: 'discover', inputSchema: { type: 'object' } },
  { name: 'f2_call', description: 'call', inputSchema: { type: 'object' } },
]

function writeMsg(obj) {
  process.stdout.write(JSON.stringify(obj) + '\\n')
}

function handleCall(name, args) {
  if (name === 'f2_discover') {
    const op = args.op || 'catalog'
    if (op === 'catalog' && !args.target) {
      return {
        isError: false,
        content: [{ type: 'text', text: JSON.stringify({
          ok: true,
          data: {
            sources: [
              { target: 'demo-a', app_id: 'demo', instance_id: 'inst-a', origin: 'local', status: 'ready' },
              { target: 'demo-b', app_id: 'demo', instance_id: 'inst-b', origin: 'local', status: 'ready' },
            ],
          },
        }) }],
      }
    }
    if (op === 'catalog' && args.target) {
      return {
        isError: false,
        content: [{ type: 'text', text: JSON.stringify({
          ok: true,
          data: {
            schema: 'f2.catalog/1',
            app_id: 'demo',
            instance_id: args.target === 'demo-b' ? 'inst-b' : 'inst-a',
            generation: 'gen-1',
            revision: 'rev-1',
            actions: [
              { id: 'app.status', title: '状态', cli: ['app', 'status'], mcp: ['app_status'] },
              { id: 'ui.snap', title: '截图', mcp: ['ui_snap'] },
            ],
            skills: [{ id: 'demo.guide', title: '中文指南' }],
            resources: [],
          },
        }) }],
      }
    }
    if (op === 'describe') {
      return {
        isError: false,
        content: [{ type: 'text', text: JSON.stringify({
          ok: true,
          data: { id: args.id, parameters: { type: 'object', properties: { verbose: { type: 'boolean' } } } },
        }) }],
      }
    }
    if (op === 'skill.read') {
      const offset = args.offset || 0
      const length = args.length || 32
      const slice = CHINESE_SKILL.subarray(offset, offset + length)
      const next = offset + slice.length < CHINESE_SKILL.length ? offset + slice.length : null
      return {
        isError: false,
        content: [{ type: 'text', text: JSON.stringify({
          ok: true,
          data: { id: args.id, data_base64: slice.toString('base64'), offset, next_offset: next },
        }) }],
      }
    }
    return { isError: true, content: [{ type: 'text', text: JSON.stringify({ ok: false, error: { code: 'invalid_args', message: 'bad op' } }) }] }
  }

  if (name === 'f2_call') {
    const target = args.target || 'demo-a'
    if (args.channel === 'cli') {
      const cmd = (args.argv || []).join(' ')
      const count = bumpCount('cli:' + target + ':' + cmd)
      if (cmd === 'hang forever') {
        return null // deliberately never respond to test timeout -> result_unknown & zero replay
      }
      if (cmd === 'slow wait') {
        return { delayedMs: 350, result: { isError: false, content: [{ type: 'text', text: JSON.stringify({ ok: true, data: { target, pid: process.pid, count, nativeCli: process.env.F2_PYCCD_CLI || '' } }) }] } }
      }
      if (cmd === 'forbidden action') {
        return { isError: true, content: [{ type: 'text', text: JSON.stringify({ ok: false, error: { code: 'forbidden', message: '拒绝执行' } }) }] }
      }
      if (cmd === 'stale target') {
        return { isError: true, content: [{ type: 'text', text: JSON.stringify({ ok: false, error: { code: 'target_changed', message: '实例已换代' } }) }] }
      }
      return {
        isError: false,
        content: [{ type: 'text', text: JSON.stringify({
          ok: true,
          data: { target, argv: args.argv, stdin: args.stdin ?? null, count, pid: process.pid, nativeCli: process.env.F2_PYCCD_CLI || '' },
        }) }],
      }
    }
    if (args.channel === 'mcp') {
      const count = bumpCount('mcp:' + target + ':' + args.name)
      if (args.name === 'ui_snap') {
        return {
          isError: false,
          content: [
            { type: 'text', text: '截图完成:' + target },
            { type: 'image', data: SAMPLE_PNG, mimeType: 'image/png' },
          ],
        }
      }
      return {
        isError: false,
        content: [{ type: 'text', text: JSON.stringify({ ok: true, data: { target, name: args.name, arguments: args.arguments || {}, count } }) }],
      }
    }
  }
  return { isError: true, content: [{ type: 'text', text: JSON.stringify({ ok: false, error: { code: 'invalid_args', message: 'unknown tool' } }) }] }
}

const rl = createInterface({ input: process.stdin, crlfDelay: Infinity })
rl.on('line', line => {
  if (!line.trim()) return
  const msg = JSON.parse(line)
  if (!('id' in msg)) return
  if (msg.method === 'initialize') {
    writeMsg({ jsonrpc: '2.0', id: msg.id, result: { protocolVersion: '2025-11-25', capabilities: { tools: { listChanged: false } }, serverInfo: { name: 'f2-synthetic', version: '1.0.0' } } })
    return
  }
  if (msg.method === 'tools/list') {
    writeMsg({ jsonrpc: '2.0', id: msg.id, result: { tools: TOOLS } })
    return
  }
  if (msg.method === 'tools/call') {
    const out = handleCall(msg.params?.name, msg.params?.arguments || {})
    if (out === null) return
    if (out.delayedMs) {
      setTimeout(() => writeMsg({ jsonrpc: '2.0', id: msg.id, result: out.result }), out.delayedMs)
      return
    }
    writeMsg({ jsonrpc: '2.0', id: msg.id, result: out })
    return
  }
  writeMsg({ jsonrpc: '2.0', id: msg.id, error: { code: -32601, message: 'Method not found' } })
})
`
  writeFileSync(scriptPath, code, 'utf8')
  return scriptPath
}

describe('CM-014 Scheme A: trusted local F2 entry resolution, security redlines & child env', () => {
  it('resolves all 5 startup modes, enforces path safety, detects entry diffs, and strips secrets from child env', () => {
    const root = mkTmp('dsh-f2-cfg-')
    const stateDir = join(root, 'state')
    const pkgRoot = join(root, 'pkg')
    const binDir = join(root, 'bin')
    const providersRoot = join(root, 'appdata')
    mkdirSync(stateDir, { recursive: true })
    mkdirSync(pkgRoot, { recursive: true })
    mkdirSync(binDir, { recursive: true })
    mkdirSync(providersRoot, { recursive: true })

    const fakeExe = join(binDir, 'f2.exe')
    const fakeCli = join(binDir, 'pyccd.exe')
    writeFileSync(fakeExe, 'fake-bin', 'utf8')
    writeFileSync(fakeCli, 'fake-cli', 'utf8')

    // 1. Unconfigured (default)
    const uncfg = resolveTrustedF2LocalEntry({ stateDir, packageRootDir: pkgRoot, env: {} })
    expect(uncfg.mode).toBe('unconfigured')
    expect(uncfg.active).toBe(false)
    expect(uncfg.reason).toBe('f2_unconfigured')

    // 2. Required mode without config -> f2_not_configured
    const reqMissing = resolveTrustedF2LocalEntry({
      stateDir,
      packageRootDir: pkgRoot,
      env: { DSH_OPS_F2_MODE: 'required' },
    })
    expect(reqMissing.mode).toBe('f2_unavailable')
    expect(reqMissing.reason).toBe('f2_not_configured')

    // 3. Explicit disable via env
    const envOff = resolveTrustedF2LocalEntry({
      stateDir,
      packageRootDir: pkgRoot,
      env: { DSH_OPS_F2_DISABLED: '1', DSH_OPS_F2_COMMAND: fakeExe },
    })
    expect(envOff.mode).toBe('disabled')
    expect(envOff.active).toBe(false)

    // 4. Rejects missing binary, relative path, UNC path, invalid schema, missing skill_router pkg
    const missingBin = resolveTrustedF2LocalEntry({
      stateDir,
      packageRootDir: pkgRoot,
      env: { DSH_OPS_F2_COMMAND: join(binDir, 'missing.exe') },
    })
    expect(missingBin.mode).toBe('f2_unavailable')
    expect(missingBin.reason).toBe('f2_runtime_missing')

    const relPath = resolveTrustedF2LocalEntry({
      stateDir,
      packageRootDir: pkgRoot,
      env: { DSH_OPS_F2_COMMAND: 'bin/f2.exe' },
    })
    expect(relPath.mode).toBe('f2_unavailable')
    expect(relPath.reason).toBe('f2_runtime_missing')

    const uncPath = resolveTrustedF2LocalEntry({
      stateDir,
      packageRootDir: pkgRoot,
      env: { DSH_OPS_F2_COMMAND: '\\\\evil-server\\share\\f2.exe' },
    })
    expect(uncPath.mode).toBe('f2_unavailable')
    expect(uncPath.reason).toBe('f2_runtime_missing')

    const pyMissingPkg = resolveTrustedF2LocalEntry({
      stateDir,
      packageRootDir: pkgRoot,
      env: { DSH_OPS_F2_PYTHON: fakeExe, DSH_OPS_F2_ROOT: binDir },
    })
    expect(pyMissingPkg.mode).toBe('f2_unavailable')
    expect(pyMissingPkg.reason).toBe('f2_package_missing')

    // Symlink binary rejection (best-effort when OS permits file symlinks)
    const linkPath = join(binDir, 'f2-link.exe')
    let symlinkCreated = false
    try {
      symlinkSync(fakeExe, linkPath)
      symlinkCreated = true
    } catch { /* Windows without Developer Mode may refuse file symlinks */ }
    if (symlinkCreated) {
      const symRes = resolveTrustedF2LocalEntry({
        stateDir,
        packageRootDir: pkgRoot,
        env: { DSH_OPS_F2_COMMAND: linkPath },
      })
      expect(symRes.mode).toBe('f2_unavailable')
      expect(symRes.reason).toBe('f2_runtime_missing')
    }

    // 5. Valid f2.local-entry/1 config file in <stateDir>/f2-router.json
    const cfgFile = join(stateDir, 'f2-router.json')
    writeFileSync(cfgFile, JSON.stringify({
      schema: F2_LOCAL_CONFIG_SCHEMA,
      enabled: true,
      command: fakeExe,
      cwd: binDir,
      args: [],
      mcpArgs: ['mcp'],
      nativeBindings: { pyccdCli: fakeCli },
      onlineKnowledgeViaF2: false,
      providersRoot,
    }), 'utf8')

    const active = resolveTrustedF2LocalEntry({ stateDir, packageRootDir: pkgRoot, env: {} })
    expect(active.active).toBe(true)
    expect(active.mode).toBe('f2')
    expect(active.source).toBe('state-dir-config')
    expect(active.command).toBe(fakeExe)
    expect(active.mcpArgs).toEqual(['mcp'])
    expect(active.nativePyccdCli).toBe(fakeCli)
    expect(active.onlineKnowledgeViaF2).toBe(false)
    expect(active.providersRoot).toBe(providersRoot)

    // Config enabled=false -> disabled
    writeFileSync(cfgFile, JSON.stringify({ schema: F2_LOCAL_CONFIG_SCHEMA, enabled: false, command: fakeExe }), 'utf8')
    const cfgOff = resolveTrustedF2LocalEntry({ stateDir, packageRootDir: pkgRoot, env: {} })
    expect(cfgOff.mode).toBe('disabled')
    expect(cfgOff.reason).toBe('disabled_by_config')

    // Wrong schema -> f2_config_invalid
    writeFileSync(cfgFile, JSON.stringify({ schema: 'wrong/9', enabled: true, command: fakeExe }), 'utf8')
    const badSchema = resolveTrustedF2LocalEntry({ stateDir, packageRootDir: pkgRoot, env: {} })
    expect(badSchema.mode).toBe('f2_unavailable')
    expect(badSchema.reason).toBe('f2_config_invalid')

    // Diff detects native binding removal & onlineKnowledge toggle, while ignoring Windows path case
    const sameCase = { ...active, command: active.command.toUpperCase() }
    expect(diffF2LocalEntry(active, sameCase, 'win32').changed).toBe(false)
    const noNative = { ...active, nativePyccdCli: '', onlineKnowledgeViaF2: true }
    const diff = diffF2LocalEntry(active, noNative, 'win32')
    expect(diff.changed).toBe(true)
    expect(diff.changedFields).toEqual(['nativePyccdCli', 'onlineKnowledgeViaF2'])

    // Child env strictly strips secrets & bench vars, overrides LOCALAPPDATA with providersRoot
    const childEnv = buildF2LocalChildEnv(active, {
      SYSTEMROOT: 'C:\\Windows',
      TEMP: 'C:\\Temp',
      LOCALAPPDATA: 'C:\\RealUser\\AppData\\Local',
      DEEPSEEK_API_KEY: 'sk-secret-do-not-leak',
      OPS_BOT_TOKEN: 't_ctrl_secret',
      WORKER_TOKEN: 'owk_secret',
      AUTHORIZATION: 'Bearer top-secret',
      PYCCD_BENCH: '1',
    })
    expect(childEnv.DEEPSEEK_API_KEY).toBeUndefined()
    expect(childEnv.OPS_BOT_TOKEN).toBeUndefined()
    expect(childEnv.WORKER_TOKEN).toBeUndefined()
    expect(childEnv.AUTHORIZATION).toBeUndefined()
    expect(childEnv.PYCCD_BENCH).toBeUndefined()
    expect(childEnv.F2_PYCCD_CLI).toBe(fakeCli)
    expect(childEnv.F2_PYCCD_KNOWLEDGE).toBeUndefined()
    expect(childEnv.LOCALAPPDATA).toBe(providersRoot)
  })
})

describe('CM-014 Scheme A: LocalF2Router stdio MCP, no-replay timeout, busy reload & visual output', () => {
  it('routes discover/describe/paginated skill.read/CLI/MCP+image, never auto-replays timeout, and defers reload while busy', async () => {
    const dir = mkTmp('dsh-f2-stdio-')
    const stateFile = join(dir, 'state.json')
    const scriptPath = writeSyntheticF2StdioScript(dir, stateFile)
    const fakeCli = join(dir, 'pyccd.exe')
    writeFileSync(fakeCli, 'cli', 'utf8')

    let currentNativeCli = fakeCli
    const board = new HealthBoard()
    const router = new LocalF2Router({
      resolveEntry: () => resolveTrustedF2LocalEntry({
        env: {
          DSH_OPS_F2_COMMAND: process.execPath,
          DSH_OPS_F2_ARGS_JSON: JSON.stringify([scriptPath]),
          DSH_OPS_F2_MCP_ARGS_JSON: JSON.stringify([]),
          DSH_OPS_F2_CWD: dir,
          ...(currentNativeCli ? { DSH_OPS_F2_NATIVE_CLI: currentNativeCli } : {}),
        },
      }),
      env: () => ({
        SYSTEMROOT: process.env.SYSTEMROOT ?? '',
        TEMP: process.env.TEMP ?? '',
        DEEPSEEK_API_KEY: 'sk-must-not-appear',
        OPS_BOT_TOKEN: 't_ctrl_must_not_appear',
      }),
      health: board.claim('f2-local'),
      callTimeoutMs: 1200,
    })
    cleanups.push(async () => { await router.dispose() })

    expect(router.entry().active).toBe(true)
    expect(router.isSuppressingLegacyPyccdMcp()).toBe(true)
    expect(router.isSuppressingLegacyOnlineKnowledgeMcp()).toBe(false)

    // 1. Discover sources, catalog, describe, and Chinese UTF-8 paginated skill.read
    const summary = await router.discover({ op: 'catalog' })
    expect(summary.ok).toBe(true)
    expect(((summary.envelope.data as { sources: Array<{ target: string }> }).sources).map(s => s.target))
      .toEqual(['demo-a', 'demo-b'])

    const catA = await router.discover({ target: 'demo-a', op: 'catalog' })
    expect(catA.ok).toBe(true)
    expect((catA.envelope.data as { instance_id: string }).instance_id).toBe('inst-a')

    const desc = await router.discover({ target: 'demo-a', op: 'describe', id: 'app.status' })
    expect(desc.ok).toBe(true)
    expect((desc.envelope.data as { id: string }).id).toBe('app.status')

    const chunks: Buffer[] = []
    let offset: number | null = 0
    while (offset !== null) {
      const page = await router.discover({ target: 'demo-a', op: 'skill.read', id: 'demo.guide', offset, length: 24 })
      expect(page.ok).toBe(true)
      const data = page.envelope.data as { data_base64: string; next_offset: number | null }
      chunks.push(Buffer.from(data.data_base64, 'base64'))
      offset = data.next_offset
    }
    expect(Buffer.concat(chunks).toString('utf8')).toContain('云端本机PyCCD诊断指南')

    // 2. CLI routing & zero-secret child env proof
    const cliRes = await router.call({ target: 'demo-b', channel: 'cli', argv: ['app', 'status'], stdin: { q: 1 } })
    expect(cliRes.ok).toBe(true)
    const cliData = cliRes.envelope.data as { target: string; stdin: { q: number }; nativeCli: string; pid: number }
    expect(cliData.target).toBe('demo-b')
    expect(cliData.stdin).toEqual({ q: 1 })
    expect(cliData.nativeCli).toBe(fakeCli)

    const persisted1 = JSON.parse(await import('node:fs').then(fs => fs.readFileSync(stateFile, 'utf8'))) as {
      envKeys: string[]
      [k: string]: unknown
    }
    expect(persisted1.envKeys).not.toContain('DEEPSEEK_API_KEY')
    expect(persisted1.envKeys).not.toContain('OPS_BOT_TOKEN')

    // 3. Visual MCP call preserves image separately without base64 in JSON text
    const savedImages: Array<{ mediaType: string; bytesLen: number }> = []
    const fakeAgent = {
      ctx: {
        get: (service: string) => service === 'attachments'
          ? {
            saveImage: async (inp: { data: Uint8Array; mediaType: string }) => {
              savedImages.push({ mediaType: inp.mediaType, bytesLen: inp.data.length })
              return { id: 'att-img-1', mediaType: inp.mediaType, bytes: inp.data.length }
            },
          }
          : undefined,
      },
    } as unknown as Agent

    const tools = f2LocalTools(router, fakeAgent)
    expect(tools.map(t => t.name)).toEqual(['f2_discover', 'f2_call'])
    const callTool = tools.find(t => t.name === 'f2_call')!
    const snapOut = await callTool.execute(
      { target: 'demo-a', channel: 'mcp', name: 'ui_snap', arguments: {} },
      new AbortController().signal,
    ) as Record<string, unknown>
    expect(savedImages).toHaveLength(1)
    expect(savedImages[0]!.mediaType).toBe('image/png')
    expect(JSON.stringify(snapOut)).not.toContain(SAMPLE_PNG_BASE64)
    expect(Array.isArray(snapOut[F2_RENDER_IMAGES_KEY])).toBe(true)

    // 4. Rejection & target_changed propagate without switching instances
    const denied = await router.call({ target: 'demo-a', channel: 'cli', argv: ['forbidden', 'action'] })
    expect(denied.ok).toBe(false)
    expect((denied.envelope.error as { code: string }).code).toBe('forbidden')

    const stale = await router.call({ target: 'demo-a', channel: 'cli', argv: ['stale', 'target'] })
    expect(stale.ok).toBe(false)
    expect((stale.envelope.error as { code: string }).code).toBe('target_changed')

    // 5. Busy reload guard: change nativeCli while a slow call is in-flight -> deferred_busy -> rebuilds once idle
    const firstPid = cliData.pid
    const slowPromise = router.call({ target: 'demo-a', channel: 'cli', argv: ['slow', 'wait'] })
    await new Promise(r => setTimeout(r, 80))
    currentNativeCli = ''
    const busyReconcile = router.reconcileConfig()
    expect(busyReconcile.changed).toBe(true)
    expect(busyReconcile.action).toBe('deferred_busy')
    expect(busyReconcile.busy).toBe(true)

    const slowResult = await slowPromise
    expect(slowResult.ok).toBe(true)
    expect((slowResult.envelope.data as { pid: number }).pid).toBe(firstPid)
    // After idle, deferred reload applied automatically; next call spawns fresh process without old F2_PYCCD_CLI
    expect(router.status().pendingReload).toBe(false)
    expect(router.entry().nativePyccdCli).toBe('')

    const afterReload = await router.call({ target: 'demo-a', channel: 'cli', argv: ['app', 'status'] })
    expect(afterReload.ok).toBe(true)
    const afterData = afterReload.envelope.data as { pid: number; nativeCli: string }
    expect(afterData.pid).not.toBe(firstPid)
    expect(afterData.nativeCli).toBe('')

    // 6. Timeout mid-invoke returns result_unknown (automatic_retry: false) and NEVER replays!
    const timedOut = await router.call({ target: 'demo-a', channel: 'cli', argv: ['hang', 'forever'] })
    expect(timedOut.ok).toBe(false)
    expect(timedOut.envelope.error).toMatchObject({
      code: 'result_unknown',
      outcome: 'unknown',
      automatic_retry: false,
    })
    const persistedAfterHang = JSON.parse(await import('node:fs').then(fs => fs.readFileSync(stateFile, 'utf8'))) as Record<string, number>
    expect(persistedAfterHang['cli:demo-a:hang forever']).toBe(1)

    // Subsequent new call recovers cleanly without replaying hang forever
    const recovered = await router.call({ target: 'demo-a', channel: 'cli', argv: ['app', 'status'] })
    expect(recovered.ok).toBe(true)
    const persistedAfterRecover = JSON.parse(await import('node:fs').then(fs => fs.readFileSync(stateFile, 'utf8'))) as Record<string, number>
    expect(persistedAfterRecover['cli:demo-a:hang forever']).toBe(1)
  })
})

describe('CM-014 Scheme A: Sessions guards, legacy MCP suppression & dual-track Worker (cloud F2 + remote T)', () => {
  it('isolates kb_summary/paused leases, suppresses legacy local PyCCD MCP, and runs cloud F2 + remote T ops_hub_* on the same Worker', async () => {
    const dir = mkTmp('dsh-f2-dual-')
    const stateFile = join(dir, 'f2-state.json')
    const scriptPath = writeSyntheticF2StdioScript(dir, stateFile)

    // Local loopback synthetic Agent Center T server
    const tLog: Array<{ tool: string; args: Record<string, unknown> }> = []
    const tServer = createServer((req: IncomingMessage, res: ServerResponse) => {
      const chunks: Buffer[] = []
      req.on('data', c => chunks.push(c))
      req.on('end', () => {
        const body = chunks.length ? JSON.parse(Buffer.concat(chunks).toString('utf8')) as Record<string, unknown> : {}
        const url = req.url ?? '/'
        res.setHeader('Content-Type', 'application/json; charset=utf-8')
        if (url.includes('/dispatch-worker')) {
          const isKb = body.worker_role === 'kb_summary'
          res.end(JSON.stringify({
            ok: true,
            lease_id: isKb ? 'wl-kb' : 'wl-w1',
            instance_id: isKb ? 'ins-kb' : 'ins-w1',
            agent_id: isKb ? 'ag-kb' : 'ag-w1',
            work_order_id: 'WO-20261224-001',
            run_id: isKb ? '' : 'run-1',
            worker_actor_id: 'worker:WO-20261224-001:W1',
            worker_suffix: 'W1',
            worker_display_name: 'DSH Worker #W1',
            worker_role: isKb ? 'kb_summary' : 'worker',
            status: 'active',
            expires_at: new Date(Date.now() + 3600_000).toISOString(),
            worker_token: isKb ? 't_wrk_kb_secret' : 't_wrk_w1_secret',
            division_version: 1,
            run: isKb ? null : { run_id: 'run-1', division_version: 1 },
          }))
          return
        }
        if (url.endsWith('/mcp')) {
          const params = (body.params ?? {}) as { name?: string; arguments?: Record<string, unknown> }
          const toolName = String(params.name ?? '')
          const toolArgs = params.arguments ?? {}
          tLog.push({ tool: toolName, args: toolArgs })
          const reply = (obj: Record<string, unknown>) => {
            res.end(JSON.stringify({ jsonrpc: '2.0', id: body.id ?? 1, result: { structuredContent: obj } }))
          }
          if (toolName === 'get_context') {
            reply({
              ok: true,
              grant_snapshot: {
                grant_id: 'gr-1',
                state: 'authorized',
                grant_revision: 12,
                machine_key: 'mach-01',
                machine_label: '一号机台',
              },
              machine_readiness: 'ready',
            })
            return
          }
          if (toolName === 'hub_catalog') {
            reply({
              revision: 'cat-remote-1',
              items: [
                {
                  release_id: 'rel:mach-01:pyccd',
                  name: 'PyCCD 现场机台',
                  source: 'machine',
                  machine_label: '一号机台',
                  app_id: 'pyccd',
                  tools: ['app.status', 'cli.run'],
                },
              ],
            })
            return
          }
          if (toolName === 'hub_describe') {
            reply({
              ok: true,
              release_id: toolArgs.release_id,
              tool: toolArgs.tool,
              catalog_revision: 'cat-remote-1',
              effect: 'read',
              inputSchema: { type: 'object', properties: { argv: { type: 'array', items: { type: 'string' } } } },
            })
            return
          }
          if (toolName === 'hub_execute') {
            reply({
              ok: true,
              status: 'succeeded',
              result: { ok: true, remote_machine: 'mach-01', tool: toolArgs.tool, arguments: toolArgs.arguments },
            })
            return
          }
          if (toolName === 'finish_task') {
            reply({ ok: true, state: 'done', task_ref: toolArgs.task_ref })
            return
          }
          reply({ ok: true })
          return
        }
        res.end(JSON.stringify({ ok: true }))
      })
    })
    await new Promise<void>(r => tServer.listen(0, '127.0.0.1', () => r()))
    cleanups.push(async () => { await new Promise<void>(r => tServer.close(() => r())) })
    const tPort = (tServer.address() as { port: number }).port

    const store = new Store(join(dir, 'orchestrator.sqlite'))
    cleanups.push(async () => { store.close() })

    const masterClient = new OpsApiClient({
      baseUrl: `http://127.0.0.1:${tPort}/personal-assistant/center/v1`,
      token: 't_ctrl_loopback_secret',
      envScope: 'demo',
      analysisHost: 'CLOUD-D-HOST',
      timeoutMs: 5000,
    })
    const leases = new WorkerLeaseManager(store, () => masterClient)
    const workerMcp = new WorkerMcpSessionManager(store, leases)
    const archiver = new ContextArchiver(
      { agents: { get: () => undefined }, sessionController: { inspect: async () => ({ events: [] }) } } as never,
      leases,
    )

    const router = new LocalF2Router({
      resolveEntry: () => resolveTrustedF2LocalEntry({
        env: {
          DSH_OPS_F2_COMMAND: process.execPath,
          DSH_OPS_F2_ARGS_JSON: JSON.stringify([scriptPath]),
          DSH_OPS_F2_MCP_ARGS_JSON: JSON.stringify([]),
          DSH_OPS_F2_CWD: dir,
        },
      }),
      env: () => ({ SYSTEMROOT: process.env.SYSTEMROOT ?? '', TEMP: process.env.TEMP ?? '' }),
    })
    cleanups.push(async () => { await router.dispose() })

    // Create Cordis context with ToolRuntime + legacy local PyCCD MCP + independent online KB MCP
    const ctx = new Context()
    cleanups.push(async () => { await ctx.fiber.dispose() })
    ctx.reflect.provide('sessionProjections', { register: async () => ({ read: () => new Map(), dispose: () => {} }) })
    await ctx.plugin(SystemPrompt).await()
    await ctx.plugin(ToolRuntime).await()
    await ctx.plugin(ToolRegistryNative).await()

    const fakeAgents = new Map<string, Agent>()
    ctx.reflect.provide('agents', { get: (id: string) => fakeAgents.get(id), list: () => [...fakeAgents.values()] })
    ctx.reflect.provide('sessionController', { resolveAgent: async () => ({ error: { code: 'session/not-found' } }) })

    // Simulate parent-scope external MCP servers (legacy local PyCCD + independent online KB)
    ctx.tools.register({
      name: 'mcp__pyccd-flow-debugger__flow_view',
      description: 'legacy local pyccd mcp',
      parameters: { type: 'object', properties: {} },
      output: { schema: { type: 'object', additionalProperties: true }, render: (_a, v) => [{ type: 'text', text: JSON.stringify(v) }] },
      execute: async () => ({ legacy: true }),
    })
    ctx.tools.register({
      name: 'mcp__pyccd-online-knowledge__skill_search',
      description: 'independent online knowledge mcp',
      parameters: { type: 'object', properties: {} },
      output: { schema: { type: 'object', additionalProperties: true }, render: (_a, v) => [{ type: 'text', text: JSON.stringify(v) }] },
      execute: async () => ({ kb: 'online-ok' }),
    })

    const policy: Policy = {
      version: 'v1',
      paused: false,
      evalTimeoutMs: 60_000,
      gate: () => ({ admissible: false, reason: 'direct_only' }),
      revalidate: () => false,
      admitsInferred: () => false,
    }
    const scope: SourceScope = { scope: () => ({ listened: true, observed: true }) }
    const engine = new Engine({
      repo: store,
      scope,
      policy: () => policy,
      assessor: { request: () => {}, release: () => {} },
      executor: { start: () => {}, deliver: () => {}, stop: () => {} },
      prepareTicket: (t, outcome) => ({ ...t, execution: ticketExecution(t, outcome, store.settings(), dir) }),
      outbox: { send: () => ({ id: 'o1', status: 'queued', reused: false }), withdraw: () => {}, status: () => undefined },
    })

    const w1Ticket = engine.dispatchDirect(makeTrigger('WO-20261224-001'), {
      title: 'WO-20261224-001',
      scope: 'WO-20261224-001',
      worktreeName: 'wo-cm014-w1',
      exactDirectory: true,
      standby: true,
    })
    const freshW1Ticket = store.tickets.get(w1Ticket.id)!
    if (freshW1Ticket.execution?.directory) {
      mkdirSync(freshW1Ticket.execution.directory, { recursive: true })
    }

    const w1Lease = await leases.ensureWorkLease('WO-20261224-001', freshW1Ticket.id)
    leases.updateControlStateByKey(leaseKeyOf(w1Lease), {
      activeTaskRef: 'task-cm014-1',
      activeTaskRevision: 1,
      activeTaskState: 'claimed',
    })

    const prompts = new Prompts(store, () => 100_000, () => undefined)
    const board = new HealthBoard()
    const effects = {
      enqueue: () => {},
      handle: () => {},
      idle: async () => {},
      pending: () => false,
    }

    const sessions = new Sessions({
      context: ctx,
      store,
      prompts,
      effects,
      health: board.claim('models'),
      masterId: 'orch-master',
      lifetime: new AbortController().signal,
      closing: () => false,
      environment: () => [],
      suppressLegacyLocalPyccdMcp: () => router.isSuppressingLegacyPyccdMcp(),
      suppressLegacyOnlineKnowledgeMcp: () => router.isSuppressingLegacyOnlineKnowledgeMcp(),
      canUseLocalF2: (ticketId) => {
        const lease = leases.getByTicket(ticketId)
        if (!lease) return undefined
        if (lease.workerRole === 'kb_summary') return 'kb_summary_f2_local_blocked'
        if (lease.status === 'paused' || lease.status === 'stopped' || lease.status === 'revoked') {
          return `lease_${lease.status}_f2_local_blocked`
        }
        return undefined
      },
      tools: (agent, ticket) => ticket
        ? executorTools({
          engine,
          store,
          sessions: {} as never,
          resources: {} as never,
          f2Local: router,
          opsWorker: {
            leases,
            workerMcp,
            archiver,
            stateDir: dir,
            cleanupWorkspaceOnClose: () => false,
          },
          sendReplies: async () => {},
        }, ticket, agent)
        : mainTools({
          context: ctx,
          engine: engine as never,
          store,
          prompts: prompts as never,
          sessions: {} as never,
          settings: {} as never,
          assessor: {} as never,
          resources: {} as never,
          f2Local: router,
          requestPass: () => {},
          sendReplies: async () => {},
          quietly: fn => fn(),
        }, agent),
    })
    cleanups.push(async () => { sessions.dispose() })
    sessions.install()

    const spawnAgent = async (id: string): Promise<Agent> => {
      const sessionId = SessionId(id)
      const agent = { id: sessionId, status: 'running', session: makeFakeSession(sessionId) } as unknown as Agent
      const agentScope = createScope(ctx, agent)
      let scopedCtx = agentScope.ctx
      await agentScope.ctx.inject(['tools', 'systemPrompt'], injected => { scopedCtx = injected }).await()
      Object.defineProperty(agent, 'ctx', { value: scopedCtx, enumerable: true })
      fakeAgents.set(id, agent)
      await ctx.parallel('agent/created', { agent, source: 'startup' })
      return agent
    }

    let callSeq = 0
    const callTool = async (agent: Agent, name: string, args: Record<string, unknown> = {}) => {
      const batch = await ctx.tools.execute({
        calls: [{ type: 'tool-call', id: ToolCallId(`f2call-${++callSeq}`), name, arguments: JSON.stringify(args) }],
        agent,
        signal: new AbortController().signal,
      })
      return batch.results[0]!.result
    }

    const w1Agent = await spawnAgent(workerSessionId(freshW1Ticket.id))

    // Tool visibility checks on W1:
    // - F2 unified tools present (`f2_discover`, `f2_call`)
    // - Legacy direct local PyCCD MCP suppressed!
    // - Independent online knowledge MCP preserved!
    // - T remote hub tools preserved (`ops_hub_catalog`, `ops_hub_describe`, `ops_hub_execute`)
    const w1ToolNames = ctx.tools.getAll(w1Agent).map(t => t.name)
    expect(w1ToolNames).toContain('f2_discover')
    expect(w1ToolNames).toContain('f2_call')
    expect(w1ToolNames).toContain('ops_hub_catalog')
    expect(w1ToolNames).toContain('ops_hub_describe')
    expect(w1ToolNames).toContain('ops_hub_execute')
    expect(w1ToolNames).toContain('mcp__pyccd-online-knowledge__skill_search')
    expect(w1ToolNames).not.toContain('mcp__pyccd-flow-debugger__flow_view')

    // Track 1 (Cloud local F2): W1 discovers and executes on cloud demo-a
    const parseToolText = (res: { content: ReadonlyArray<{ type: string; text?: string }> }) => {
      const part = res.content.find(c => c.type === 'text')
      return part?.text ? JSON.parse(part.text) as Record<string, unknown> : {}
    }

    const f2DiscRes = await callTool(w1Agent, 'f2_discover', { op: 'catalog' })
    expect(f2DiscRes.isError).toBe(false)
    expect(JSON.stringify(parseToolText(f2DiscRes))).toContain('demo-a')

    const f2CallRes = await callTool(w1Agent, 'f2_call', { target: 'demo-a', channel: 'cli', argv: ['app', 'status'] })
    expect(f2CallRes.isError).toBe(false)
    expect((parseToolText(f2CallRes).data as { target: string }).target).toBe('demo-a')

    // Track 2 (Remote field machine via T): same W1 runs ops_hub_catalog -> ops_hub_describe -> ops_hub_execute (cli.run)
    const hubCatRes = await callTool(w1Agent, 'ops_hub_catalog', { refresh: true })
    expect(hubCatRes.isError).toBe(false)
    const hubCatBody = JSON.stringify(parseToolText(hubCatRes))
    expect(hubCatBody).toContain('rel:mach-01:pyccd')
    expect(hubCatBody).toContain('cli.run')

    const hubDescRes = await callTool(w1Agent, 'ops_hub_describe', { release_id: 'rel:mach-01:pyccd', tool: 'cli.run' })
    expect(hubDescRes.isError).toBe(false)

    const hubExecRes = await callTool(w1Agent, 'ops_hub_execute', {
      release_id: 'rel:mach-01:pyccd',
      tool: 'cli.run',
      arguments: { argv: ['app', 'status'] },
    })
    expect(hubExecRes.isError).toBe(false)
    expect(JSON.stringify(parseToolText(hubExecRes))).toContain('mach-01')
    expect(tLog.some(e => e.tool === 'hub_execute' && e.args.tool === 'cli.run')).toBe(true)

    // Paused lease immediately blocks f2_discover & f2_call
    leases.updateControlStateByKey(leaseKeyOf(w1Lease), { status: 'paused' })
    const pausedF2 = await callTool(w1Agent, 'f2_call', { target: 'demo-a', channel: 'cli', argv: ['app', 'status'] })
    expect(pausedF2.isError).toBe(true)
    expect(JSON.stringify(pausedF2.content)).toContain('lease_paused_f2_local_blocked')

    // Also verify f2_unavailable mode suppresses legacy local PyCCD MCP (never silently falls back)
    const unavailRouter = new LocalF2Router({
      resolveEntry: () => resolveTrustedF2LocalEntry({ stateDir: dir, packageRootDir: dir, env: { DSH_OPS_F2_MODE: 'required' } }),
    })
    expect(unavailRouter.entry().mode).toBe('f2_unavailable')
    expect(unavailRouter.entry().reason).toBe('f2_not_configured')
    expect(unavailRouter.isSuppressingLegacyPyccdMcp()).toBe(true)
    expect(unavailRouter.isSuppressingLegacyOnlineKnowledgeMcp()).toBe(false)
    await unavailRouter.dispose()

    // kb_summary Worker NEVER receives f2_discover / f2_call
    await leases.ensureKbSummaryLease('WO-20261224-001', freshW1Ticket.id)
    const kbToolList = executorTools({
      engine,
      store,
      sessions: {} as never,
      resources: {} as never,
      f2Local: router,
      opsWorker: { leases, workerMcp, archiver, stateDir: dir, cleanupWorkspaceOnClose: () => false },
      sendReplies: async () => {},
    }, freshW1Ticket)
    expect(kbToolList.some(t => t.name === 'f2_discover')).toBe(false)
    expect(kbToolList.some(t => t.name === 'f2_call')).toBe(false)

    // Router session receives f2_discover & f2_call and also suppresses legacy local PyCCD MCP
    const routerAgent = await spawnAgent('orch-master')
    const routerToolNames = ctx.tools.getAll(routerAgent).map(t => t.name)
    expect(routerToolNames).toContain('f2_discover')
    expect(routerToolNames).toContain('f2_call')
    expect(routerToolNames).not.toContain('mcp__pyccd-flow-debugger__flow_view')
    expect(routerToolNames).toContain('mcp__pyccd-online-knowledge__skill_search')

    // Tool classification & plain-Chinese activity labels
    expect(isF2LocalTool('f2_discover')).toBe(true)
    expect(isF2LocalTool('f2_call')).toBe(true)
    expect(isLegacyLocalPyccdMcpTool('mcp__pyccd-flow-debugger__flow_view')).toBe(true)
    expect(isLegacyLocalPyccdMcpTool('mcp__pyccd-online-knowledge__skill_search')).toBe(false)
    expect(isLegacyOnlineKnowledgeMcpTool('mcp__pyccd-online-knowledge__skill_search')).toBe(true)
    expect(describeWorkerToolActivityPlain('f2_discover')?.label).toContain('云端')
    expect(describeWorkerToolActivityPlain('f2_call')?.label).toContain('云端')
  })
})
