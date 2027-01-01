/**
 * CM-067 Anti-Permanent-Blocking & Hard-Timeout Abort Verification Suite (`dsh-ops-superagent`).
 *
 * Verifies:
 * 1. Every tool class (`ops_*`, `f2_*`, `orchestrator_*`, `roam_*`, built-in shell/CUA/MCP/web/fs/subagent)
 *    resolves to a finite positive hard timeout via `resolveToolHardTimeoutMs`.
 * 2. `executeWithHardTimeout` forcibly terminates tools that ignore `AbortSignal` and returns structured
 *    `{ ok: false, error: 'tool_timeout', code: 'tool_timeout', tool, timeout_ms, retryable: false, message }`.
 * 3. `executeWithHardTimeout` enforces `abortGraceMs` when caller cancels a hung tool that ignores `AbortSignal`.
 * 4. `Sessions` outer wrapper & global `tools/execute` waterfall safety net enforce hard timeouts on
 *    registered Worker/Roam tools AND inherited built-in DSH tools (e.g. `pwsh`, `mcp__playwright-mcp__*`).
 * 5. `OpsApiClient.request()` aborts when `resp.text()` stalls forever after headers arrive.
 * 6. `OpsApiClient.streamUploadToTicketUrl()` & `streamDownloadFromTicketUrl()` enforce `stallTimeoutMs`,
 *    abort hung streams, clean `.part` files, and fail structurally instead of hanging forever.
 * 7. `OpsApiClient.streamAgentEvents()` aborts blackholed SSE streams on `idleTimeoutMs`.
 * 8. `LocalF2Router` queued calls abort immediately on `AbortSignal` without waiting behind a wedged first call.
 * 9. `resolveBrowserMcpConfig` always assigns a finite `toolCallTimeoutMs` ceiling (`90_000` default).
 */
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { z } from 'zod'
import {
  BUILTIN_CUA_HARD_TIMEOUT_MS,
  BUILTIN_FS_HARD_TIMEOUT_MS,
  BUILTIN_MCP_HARD_TIMEOUT_MS,
  BUILTIN_SHELL_HARD_TIMEOUT_MS,
  BUILTIN_SUBAGENT_HARD_TIMEOUT_MS,
  BUILTIN_WEB_HARD_TIMEOUT_MS,
  DEFAULT_TOOL_HARD_TIMEOUT_MS,
  F2_CALL_HARD_TIMEOUT_MS,
  F2_DISCOVER_HARD_TIMEOUT_MS,
  OPS_ARCHIVE_HARD_TIMEOUT_MS,
  OPS_HUB_EXECUTE_HARD_TIMEOUT_MS,
  executeWithHardTimeout,
  resolveToolHardTimeoutMs,
} from '../src/app/tools/timeout.ts'
import { Sessions } from '../src/app/sessions.ts'
import { tool } from '../src/app/tools/tool.ts'
import { DEFAULT_BROWSER_TOOL_CALL_TIMEOUT_MS, resolveBrowserMcpConfig } from '../src/browser-use.ts'
import { OpsApiClient, OpsApiError } from '../src/ops/client.ts'
import { LocalF2Router } from '../src/ops/f2-local.ts'

const tempDirs: string[] = []
function makeTempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix))
  tempDirs.push(dir)
  return dir
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!
    try { rmSync(dir, { recursive: true, force: true }) } catch { /* ignore */ }
  }
})

describe('CM-067 outer tool hard-timeout policy', () => {
  it('assigns finite positive hard timeouts to every tool category', () => {
    expect(resolveToolHardTimeoutMs('ops_hub_execute')).toBe(OPS_HUB_EXECUTE_HARD_TIMEOUT_MS)
    expect(resolveToolHardTimeoutMs('ops_get_work_order')).toBe(DEFAULT_TOOL_HARD_TIMEOUT_MS)
    expect(resolveToolHardTimeoutMs('ops_upload_artifact')).toBe(DEFAULT_TOOL_HARD_TIMEOUT_MS)
    expect(resolveToolHardTimeoutMs('ops_download_file')).toBe(DEFAULT_TOOL_HARD_TIMEOUT_MS)
    expect(resolveToolHardTimeoutMs('ops_archive_context')).toBe(OPS_ARCHIVE_HARD_TIMEOUT_MS)
    expect(resolveToolHardTimeoutMs('ops_submit_knowledge_summary')).toBe(OPS_ARCHIVE_HARD_TIMEOUT_MS)
    expect(resolveToolHardTimeoutMs('f2_discover')).toBe(F2_DISCOVER_HARD_TIMEOUT_MS)
    expect(resolveToolHardTimeoutMs('f2_call')).toBe(F2_CALL_HARD_TIMEOUT_MS)
    expect(resolveToolHardTimeoutMs('orchestrator_read')).toBe(DEFAULT_TOOL_HARD_TIMEOUT_MS)
    expect(resolveToolHardTimeoutMs('roam_get_context')).toBe(DEFAULT_TOOL_HARD_TIMEOUT_MS)
    expect(resolveToolHardTimeoutMs('pwsh')).toBe(BUILTIN_SHELL_HARD_TIMEOUT_MS)
    expect(resolveToolHardTimeoutMs('bash', { timeoutMs: 20_000 })).toBe(35_000)
    expect(resolveToolHardTimeoutMs('bash', { timeoutMs: 999_999 })).toBe(BUILTIN_SHELL_HARD_TIMEOUT_MS)
    expect(resolveToolHardTimeoutMs('cua_run_code')).toBe(BUILTIN_CUA_HARD_TIMEOUT_MS)
    expect(resolveToolHardTimeoutMs('mcp__playwright-mcp__browser_navigate')).toBe(BUILTIN_MCP_HARD_TIMEOUT_MS)
    expect(resolveToolHardTimeoutMs('web_search')).toBe(BUILTIN_WEB_HARD_TIMEOUT_MS)
    expect(resolveToolHardTimeoutMs('read')).toBe(BUILTIN_FS_HARD_TIMEOUT_MS)
    expect(resolveToolHardTimeoutMs('subagent')).toBe(BUILTIN_SUBAGENT_HARD_TIMEOUT_MS)
    expect(resolveToolHardTimeoutMs('unknown_custom_tool')).toBeGreaterThan(0)
  })

  it('forcibly settles a hung tool that completely ignores AbortSignal with structured tool_timeout', async () => {
    let observedAbort = false
    const t0 = Date.now()
    const res = await executeWithHardTimeout(
      'ops_hub_execute',
      signal => new Promise<Record<string, unknown>>(() => {
        signal.addEventListener('abort', () => { observedAbort = true })
        // Intentionally NEVER resolves or rejects!
      }),
      new AbortController().signal,
      80,
    )
    const elapsed = Date.now() - t0
    expect(elapsed).toBeLessThan(1_000)
    expect(observedAbort).toBe(true)
    expect(res).toMatchObject({
      ok: false,
      error: 'tool_timeout',
      code: 'tool_timeout',
      tool: 'ops_hub_execute',
      timeout_ms: 80,
      retryable: false,
    })
  })

  it('enforces abortGraceMs when caller cancels a tool that ignores AbortSignal', async () => {
    const caller = new AbortController()
    let innerAborted = false
    const p = executeWithHardTimeout(
      'ops_get_work_order',
      signal => new Promise<string>(() => {
        signal.addEventListener('abort', () => { innerAborted = true })
      }),
      caller.signal,
      10_000,
      { abortGraceMs: 40 },
    )
    setTimeout(() => caller.abort(new Error('user_cancelled')), 20)
    await expect(p).rejects.toThrow('user_cancelled')
    expect(innerAborted).toBe(true)
  })

  it('wires hard timeouts into Sessions registered tools AND global tools/execute safety net for built-ins', async () => {
    const eventHandlers = new Map<string, Array<(...args: any[]) => any>>()
    const registeredDefs = new Map<string, any>()
    const fakeAgent: any = {
      id: 'master-1',
      status: 'idle',
      session: {
        header: { agentPreset: 'router' },
        snapshotEvents: () => [],
      },
      ctx: {
        systemPrompt: { section: () => () => {} },
        inject: (_deps: any, cb: any) => {
          cb({ skills: { register: () => () => {} } })
          return { await: async () => {}, dispose: async () => {} }
        },
        tools: {
          register: (def: any) => {
            registeredDefs.set(def.name, def)
            return () => { registeredDefs.delete(def.name) }
          },
          get: () => undefined,
          getAll: () => [],
          restrict: () => () => {},
          guard: () => () => {},
        },
        on: () => () => {},
      },
    }
    const fakeCtx: any = {
      logger: { info: () => {}, warn: () => {}, error: () => {} },
      agents: { get: () => fakeAgent },
      get: () => undefined,
      inject: () => {},
      on: (event: string, fn: any) => {
        const list = eventHandlers.get(event) ?? []
        list.push(fn)
        eventHandlers.set(event, list)
        return () => {}
      },
    }
    const sessions = new Sessions({
      context: fakeCtx,
      store: {
        tickets: { get: () => undefined } as any,
        settings: () => ({} as any),
        get: () => undefined,
        set: () => {},
        keys: () => [],
      },
      prompts: {
        current: () => ({ revision: 1, previousRevision: null, savedAt: new Date().toISOString(), source: 'default', config: { skills: {} } } as any),
        version: () => ({ revision: 1, previousRevision: null, savedAt: new Date().toISOString(), source: 'default', config: { skills: {} } } as any),
        compose: () => '',
        skills: () => [],
      },
      effects: {
        enqueue: () => {},
        handle: () => {},
        idle: async () => {},
        pending: () => false,
      },
      health: { set: () => {} } as any,
      masterId: 'master-1',
      lifetime: new AbortController().signal,
      closing: () => false,
      environment: () => [],
      toolTimeoutMs: () => 60,
      tools: () => [
        tool({
          name: 'ops_hung_probe',
          description: 'Hung probe tool for CM-067',
          schema: z.object({}).strict(),
          execute: () => new Promise(() => {}),
        }),
      ],
    })
    sessions.install()

    // Trigger agent/created decoration
    const createdHandlers = eventHandlers.get('agent/created') ?? []
    for (const h of createdHandlers) await h({ agent: fakeAgent })

    // 1) Registered tool must declare timeoutMs AND settle with structured tool_timeout JSON
    const hungDef = registeredDefs.get('ops_hung_probe')
    expect(hungDef).toBeDefined()
    expect(hungDef.timeoutMs).toBe(60)
    const toolRes = await hungDef.execute({}, { signal: new AbortController().signal })
    expect(toolRes).toMatchObject({
      ok: false,
      error: 'tool_timeout',
      code: 'tool_timeout',
      tool: 'ops_hung_probe',
      timeout_ms: 60,
    })

    // 2) Global `tools/execute` waterfall must forcibly terminate hung built-in tools (e.g. `pwsh`)
    const executeHandlers = eventHandlers.get('tools/execute') ?? []
    expect(executeHandlers.length).toBeGreaterThan(0)
    const origSignal = new AbortController().signal
    const fakeExec: any = {
      name: 'pwsh',
      arguments: { command: 'Start-Sleep 999' },
      agent: fakeAgent,
      signal: origSignal,
    }
    let builtInSawAbort = false
    await expect(
      executeHandlers[0]!(fakeExec, () => new Promise(() => {
        fakeExec.signal.addEventListener('abort', () => { builtInSawAbort = true })
      })),
    ).rejects.toThrow(/"error":"tool_timeout"/)
    expect(builtInSawAbort).toBe(true)
    // Restored original caller signal cleanly
    expect(fakeExec.signal).toBe(origSignal)
    sessions.dispose()
  })
})

describe('CM-067 HTTP, streaming transfer, and SSE anti-hang guards', () => {
  it('aborts OpsApiClient.request() when response.text() hangs forever after headers arrive', async () => {
    const client = new OpsApiClient({
      baseUrl: 'https://center.example.test/personal-assistant/center/v1',
      token: 'tok-test',
      envScope: 'prod',
      analysisHost: 'TEST-D',
      timeoutMs: 80,
      fetchImpl: (async () => ({
        ok: true,
        status: 200,
        headers: new Headers(),
        text: () => new Promise<string>(() => {}),
        body: { cancel: async () => {} },
      } as unknown as Response)),
    })

    const t0 = Date.now()
    await expect(client.request('GET', '/health')).rejects.toBeDefined()
    expect(Date.now() - t0).toBeLessThan(1_000)
  })

  it('aborts stalled streamUploadToTicketUrl with upload_stall_timeout instead of hanging', async () => {
    const dir = makeTempDir('cm067-up-')
    const filePath = join(dir, 'sample.bin')
    writeFileSync(filePath, Buffer.alloc(1024, 0x41))

    let attempts = 0
    const client = new OpsApiClient({
      baseUrl: 'https://center.example.test/personal-assistant/center/v1',
      token: 'tok-test',
      envScope: 'prod',
      analysisHost: 'TEST-D',
      fetchImpl: (async (_url, init) => {
        if (init?.method === 'PUT') {
          attempts++
          // Simulate silent TCP hang ignoring init.signal
          return await new Promise<Response>(() => {})
        }
        return new Response(null, { status: 200, headers: { 'upload-offset': '0' } })
      }),
    })

    const t0 = Date.now()
    await expect(
      client.streamUploadToTicketUrl(
        'https://center.example.test/personal-assistant/center/v1/transfers/up/tk_hang',
        filePath,
        { totalBytes: 1024, maxRetries: 1, stallTimeoutMs: 80 },
      ),
    ).rejects.toMatchObject({
      code: 'upload_stall_timeout',
      status: 504,
    })
    expect(attempts).toBe(2)
    expect(Date.now() - t0).toBeLessThan(2_000)
  })

  it('aborts stalled streamDownloadFromTicketUrl chunk reader and cleans .part file', async () => {
    const dir = makeTempDir('cm067-dl-')
    const destPath = join(dir, 'result.bin')
    const partPath = join(dir, 'result.bin.part.1')

    const client = new OpsApiClient({
      baseUrl: 'https://center.example.test/personal-assistant/center/v1',
      token: 'tok-test',
      envScope: 'prod',
      analysisHost: 'TEST-D',
      fetchImpl: (async () => {
        let firstSent = false
        const body = new ReadableStream<Uint8Array>({
          pull(controller) {
            if (!firstSent) {
              firstSent = true
              controller.enqueue(new Uint8Array([1, 2, 3, 4]))
              return
            }
            // Stall forever on second chunk without closing stream!
            return new Promise<void>(() => {})
          },
        })
        return new Response(body, {
          status: 200,
          headers: { 'content-length': '1024' },
        })
      }),
    })

    const t0 = Date.now()
    await expect(
      client.streamDownloadFromTicketUrl(
        'https://center.example.test/personal-assistant/center/v1/transfers/dl/tk_hang',
        destPath,
        partPath,
        { expectedSizeBytes: 1024, maxRetries: 0, stallTimeoutMs: 80 },
      ),
    ).rejects.toMatchObject({
      code: 'download_stall_timeout',
      status: 504,
    })
    expect(Date.now() - t0).toBeLessThan(1_500)
    expect(existsSync(partPath)).toBe(false)
    expect(existsSync(destPath)).toBe(false)
  })

  it('aborts blackholed SSE streamAgentEvents after idleTimeoutMs', async () => {
    const client = new OpsApiClient({
      baseUrl: 'https://center.example.test/personal-assistant/center/v1',
      token: 'tok-test',
      envScope: 'prod',
      analysisHost: 'TEST-D',
      fetchImpl: (async () => {
        const body = new ReadableStream<Uint8Array>({
          pull() {
            return new Promise<void>(() => {})
          },
        })
        return new Response(body, { status: 200, headers: { 'content-type': 'text/event-stream' } })
      }),
    })

    const t0 = Date.now()
    await expect(
      client.streamAgentEvents(0, new AbortController().signal, () => {}, { idleTimeoutMs: 80 }),
    ).rejects.toBeInstanceOf(OpsApiError)
    expect(Date.now() - t0).toBeLessThan(1_500)
  })
})

describe('CM-067 local F2 queue abort & Playwright MCP timeout default', () => {
  it('immediately unblocks a queued LocalF2Router call on AbortSignal while a prior call is stuck', async () => {
    const dir = makeTempDir('cm067-f2-')
    const fakeServerPath = join(dir, 'slow-f2.mjs')
    writeFileSync(
      fakeServerPath,
      [
        'import readline from "node:readline";',
        'const rl = readline.createInterface({ input: process.stdin });',
        'rl.on("line", line => {',
        '  const msg = JSON.parse(line);',
        '  if (msg.method === "initialize") {',
        '    process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id: msg.id, result: { protocolVersion: "2025-03-26", capabilities: {} } }) + "\\n");',
        '  } else if (msg.method === "tools/list") {',
        '    process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id: msg.id, result: { tools: [{ name: "f2_discover" }, { name: "f2_call" }] } }) + "\\n");',
        '  }',
        '  // Deliberately never answer tools/call!',
        '});',
      ].join('\n'),
      'utf8',
    )

    const router = new LocalF2Router({
      discoverTimeoutMs: 2_000,
      callTimeoutMs: 2_000,
      resolveEntry: () => ({
        mode: 'f2',
        configured: true,
        active: true,
        source: 'test',
        configFile: join(dir, 'f2-router.json'),
        command: process.execPath,
        mcpArgs: [fakeServerPath],
        cwd: dir,
        nativePyccdCli: '',
        suppressLegacyLocalPyccd: true,
        suppressLegacyOnlineKnowledge: false,
        reason: 'ok',
        message: 'test',
      } as any),
    })

    try {
      const firstAbort = new AbortController()
      const firstCall = router.discover({ op: 'catalog' }, firstAbort.signal)

      const secondAbort = new AbortController()
      setTimeout(() => secondAbort.abort(new Error('cancel_second')), 50)
      const t0 = Date.now()
      const secondRes = await router.discover({ op: 'catalog' }, secondAbort.signal)
      const elapsed = Date.now() - t0

      expect(secondRes.ok).toBe(false)
      expect((secondRes.envelope.error as Record<string, unknown>)?.code).toBe('f2_aborted')
      expect(elapsed).toBeLessThan(600)

      firstAbort.abort()
      await firstCall
    } finally {
      await router.dispose()
    }
  })

  it('defaults browser-use toolCallTimeoutMs to finite 90_000 ms when omitted', () => {
    const resolved = resolveBrowserMcpConfig(
      { mode: 'launch', headless: true } as any,
      { exists: () => false },
    )
    expect(resolved.toolCallTimeoutMs).toBe(DEFAULT_BROWSER_TOOL_CALL_TIMEOUT_MS)
    expect(resolved.toolCallTimeoutMs).toBe(90_000)

    const explicit = resolveBrowserMcpConfig(
      { mode: 'launch', headless: true, toolCallTimeoutMs: 45_000 } as any,
      { exists: () => false },
    )
    expect(explicit.toolCallTimeoutMs).toBe(45_000)
  })
})
