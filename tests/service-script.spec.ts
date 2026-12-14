/** Tests for scripts/dsh-ops-superagent.ps1 (PowerShell AST syntax + status exit codes 0/1/2/3 + stop/respect-stop). */
import { execFile, spawn, type ChildProcess } from 'node:child_process'
import { copyFileSync, existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { createServer, type Server } from 'node:http'
import type { AddressInfo } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'

const SCRIPT_SRC = join(import.meta.dirname, '..', 'scripts', 'dsh-ops-superagent.ps1')

function execPs(args: string[], extraEnv: Record<string, string> = {}): Promise<{ code: number; stdout: string; stderr: string }> {
  return new Promise(resolve => {
    execFile(
      'powershell.exe',
      ['-NoProfile', '-ExecutionPolicy', 'Bypass', ...args],
      { timeout: 35_000, env: { ...process.env, ...extraEnv } },
      (error, stdout, stderr) => {
        const code = error && typeof error.code === 'number' ? error.code : error ? 1 : 0
        resolve({ code, stdout: String(stdout), stderr: String(stderr) })
      },
    )
  })
}

describe.skipIf(process.platform !== 'win32')('scripts/dsh-ops-superagent.ps1 (Windows PowerShell)', () => {
  let root: string
  let scriptCopy: string
  let server: Server | undefined
  let dummyProc: ChildProcess | undefined

  beforeEach(() => {
    root = mkdtempSync(join(tmpdir(), 'dsh-ops-ps1-'))
    mkdirSync(join(root, 'scripts'), { recursive: true })
    scriptCopy = join(root, 'scripts', 'dsh-ops-superagent.ps1')
    copyFileSync(SCRIPT_SRC, scriptCopy)
  })

  afterEach(async () => {
    if (dummyProc && !dummyProc.killed) {
      dummyProc.kill()
      dummyProc = undefined
    }
    if (server) {
      await new Promise<void>(resolve => server!.close(() => resolve()))
      server = undefined
    }
    rmSync(root, { recursive: true, force: true })
  })

  async function startMockStateServer(payload: unknown): Promise<string> {
    server = createServer((_req, res) => {
      res.writeHead(200, { 'content-type': 'application/json' })
      res.end(JSON.stringify(payload))
    })
    await new Promise<void>(resolve => server!.listen(0, '127.0.0.1', resolve))
    return `http://127.0.0.1:${(server!.address() as AddressInfo).port}`
  }

  function spawnDummyService(profile: string): number {
    dummyProc = spawn(process.execPath, ['-e', 'setTimeout(() => {}, 60000)'], { stdio: 'ignore' })
    const controlDir = join(root, '.artifacts', 'control', 'profiles', profile)
    mkdirSync(controlDir, { recursive: true })
    writeFileSync(join(controlDir, 'service.pid'), `${dummyProc.pid}\n`, 'ascii')
    return dummyProc.pid!
  }

  it('parses with zero PowerShell AST syntax errors', async () => {
    const cmd = `$errors = $null; [void][System.Management.Automation.Language.Parser]::ParseFile('${SCRIPT_SRC.replace(/'/g, "''")}', [ref]$null, [ref]$errors); if ($errors.Count -gt 0) { $errors | ForEach-Object { $_.Message }; exit 1 }; Write-Output 'AST_OK'`
    const res = await execPs(['-Command', cmd])
    expect(res.code).toBe(0)
    expect(res.stdout).toContain('AST_OK')
  })

  it('returns exit codes 0 (ready), 1 (stopped/runtime error), 2 (component error), and 3 (setup pending)', async () => {
    const profile = 'test-ops'
    // 1) Stopped -> exit 1
    const stoppedRes = await execPs(['-File', scriptCopy, 'status', '-Profile', profile, '-Url', 'http://127.0.0.1:9'])
    expect(stoppedRes.code).toBe(1)
    expect(JSON.parse(stoppedRes.stdout)).toMatchObject({ profile, pids: [], manually_stopped: false })

    // 2) Ready -> exit 0
    const pid = spawnDummyService(profile)
    const readyUrl = await startMockStateServer({
      health: { runtime: { state: 'ready', detail: '' }, 'ops-ws': { state: 'ready', detail: 'WS online' } },
      setup: { problem: null },
    })
    const readyRes = await execPs(['-File', scriptCopy, 'status', '-Profile', profile, '-Url', readyUrl])
    expect(readyRes.code).toBe(0)
    expect(JSON.parse(readyRes.stdout)).toMatchObject({ profile, pids: [pid], setup: null })

    // 3) Component error (ops-ws down) -> exit 2
    await new Promise<void>(resolve => server!.close(() => resolve()))
    const partErrUrl = await startMockStateServer({
      health: { runtime: { state: 'ready', detail: '' }, 'ops-ws': { state: 'error', detail: 'ws disconnected' } },
      setup: { problem: null },
    })
    const partErrRes = await execPs(['-File', scriptCopy, 'status', '-Profile', profile, '-Url', partErrUrl])
    expect(partErrRes.code).toBe(2)
    expect(JSON.parse(partErrRes.stdout).errors).toMatchObject({ 'ops-ws': 'ws disconnected' })

    // 4) Waiting for setup -> exit 3
    await new Promise<void>(resolve => server!.close(() => resolve()))
    const setupUrl = await startMockStateServer({
      health: { runtime: { state: 'paused', detail: 'waiting setup' } },
      setup: { problem: { code: 'opsTokenUnset', detail: 'Missing bot token', place: 'ops' } },
    })
    const setupRes = await execPs(['-File', scriptCopy, 'status', '-Profile', profile, '-Url', setupUrl])
    expect(setupRes.code).toBe(3)
    expect(JSON.parse(setupRes.stdout).setup).toMatchObject({ code: 'opsTokenUnset' })
  }, 30_000)

  it('writes manually-stopped marker on stop and respects -RespectStop on start', async () => {
    const profile = 'test-stop'
    const stopRes = await execPs(['-File', scriptCopy, 'stop', '-Profile', profile])
    expect(stopRes.code).toBe(0)
    expect(stopRes.stdout).toContain('Automatic recovery is paused')
    expect(existsSync(join(root, '.artifacts', 'control', 'profiles', profile, 'manually-stopped'))).toBe(true)

    const skipped = await execPs(['-File', scriptCopy, 'start', '-Profile', profile, '-RespectStop'])
    expect(skipped.code).toBe(0)
    expect(skipped.stdout).toContain('Intentional stop is active')
  }, 20_000)

  it('starts, checks status with a single node PID, and stops cleanly when dsh is an npm .cmd shim', async () => {
    const profile = `shim-${Date.now()}`
    // Reserve a free ephemeral port cleanly
    const probeSrv = createServer()
    await new Promise<void>(resolve => probeSrv.listen(0, '127.0.0.1', resolve))
    const port = (probeSrv.address() as AddressInfo).port
    await new Promise<void>(resolve => probeSrv.close(() => resolve()))

    const binDir = join(root, 'fake-bin')
    const modDir = join(binDir, 'node_modules', '@deepseek-ai', 'dsh')
    mkdirSync(modDir, { recursive: true })
    writeFileSync(
      join(modDir, 'cli.js'),
      `const http = require('node:http');
const srv = http.createServer((_req, res) => {
  res.writeHead(200, { 'content-type': 'application/json' });
  res.end(JSON.stringify({ health: { runtime: { state: 'ready', detail: '' } }, setup: { problem: null } }));
});
srv.listen(${port}, '127.0.0.1');
setInterval(() => {}, 10000);
`,
      'utf8',
    )
    // Standard Windows npm .cmd shim format
    writeFileSync(
      join(binDir, 'dsh.cmd'),
      `@ECHO off\r\nSETLOCAL\r\nSET "dp0=%~dp0"\r\nnode "%dp0%\\node_modules\\@deepseek-ai\\dsh\\cli.js" %*\r\n`,
      'ascii',
    )

    const pathKey = Object.keys(process.env).find(k => k.toLowerCase() === 'path') ?? 'PATH'
    const envWithShim = { [pathKey]: `${binDir};${process.env[pathKey] ?? ''}` }
    let stoppedCleanly = false
    try {
      const startRes = await execPs(
        ['-File', scriptCopy, 'start', '-Profile', profile, '-Url', `http://127.0.0.1:${port}`, '-Timeout', '15'],
        envWithShim,
      )
      expect(startRes.code).toBe(0)
      const jsonStart = startRes.stdout.slice(startRes.stdout.indexOf('{'))
      const parsed = JSON.parse(jsonStart) as { pids: number[] }
      // Critical #6: MUST resolve to exactly ONE node.exe PID (never double-counting cmd.exe + node.exe)
      expect(parsed.pids).toHaveLength(1)

      const statusRes = await execPs(
        ['-File', scriptCopy, 'status', '-Profile', profile, '-Url', `http://127.0.0.1:${port}`],
        envWithShim,
      )
      expect(statusRes.code).toBe(0)
      expect(JSON.parse(statusRes.stdout).pids).toEqual(parsed.pids)

      const stopRes = await execPs(['-File', scriptCopy, 'stop', '-Profile', profile, '-StopTimeout', '15'], envWithShim)
      expect(stopRes.code).toBe(0)
      stoppedCleanly = true

      const afterStop = await execPs(
        ['-File', scriptCopy, 'status', '-Profile', profile, '-Url', `http://127.0.0.1:${port}`],
        envWithShim,
      )
      expect(afterStop.code).toBe(1)
      expect(JSON.parse(afterStop.stdout).pids).toEqual([])
    } finally {
      if (!stoppedCleanly) {
        await execPs(['-File', scriptCopy, 'stop', '-Profile', profile, '-StopTimeout', '10'], envWithShim).catch(() => {})
      }
    }
  }, 60_000)
})
