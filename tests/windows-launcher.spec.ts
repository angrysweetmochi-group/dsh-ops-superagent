/** Automated compilation and end-to-end lifecycle verification for the Windows foreground GUI launcher (DshOpsLauncher). */
import { execFile } from 'node:child_process'
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { createServer } from 'node:http'
import type { AddressInfo } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'

const REPO_ROOT = join(import.meta.dirname, '..')
const BUILD_SCRIPT = join(REPO_ROOT, 'launcher', 'windows', 'build-launcher.ps1')
const VBS_ENTRY = join(REPO_ROOT, 'DSH工单启动器.vbs')

function execAsync(
  file: string,
  args: string[],
  timeoutMs = 30_000,
): Promise<{ code: number; stdout: string; stderr: string }> {
  return new Promise(resolve => {
    execFile(file, args, { timeout: timeoutMs }, (error, stdout, stderr) => {
      const code = error && typeof error.code === 'number' ? error.code : error ? 1 : 0
      resolve({ code, stdout: String(stdout), stderr: String(stderr) })
    })
  })
}

describe.skipIf(process.platform !== 'win32')('Windows foreground GUI launcher (DshOpsLauncher)', () => {
  let tmpRoot: string

  beforeEach(() => {
    tmpRoot = mkdtempSync(join(tmpdir(), 'dsh-ops-gui-'))
  })

  afterEach(() => {
    rmSync(tmpRoot, { recursive: true, force: true })
  })

  it('ships a zero-cmd ASCII-safe .vbs double-click entry', () => {
    expect(existsSync(VBS_ENTRY)).toBe(true)
    const vbs = readFileSync(VBS_ENTRY, 'utf8')
    expect(vbs).toContain('/target:winexe')
    expect(vbs).toContain('DshOpsLauncher.exe')
    expect(vbs.toLowerCase()).not.toContain('cmd.exe')
    // Pure ASCII avoids Windows Script Host CP936/ANSI decoding issues on Chinese Windows
    expect(/^[\x00-\x7F]*$/.test(vbs)).toBe(true)
  })

  it('compiles cleanly via .NET csc.exe and passes end-to-end crash + health-freeze auto-restart self-test without cmd.exe', async () => {
    const outExe = join(tmpRoot, 'DshOpsLauncher.exe')
    const buildRes = await execAsync(
      'powershell.exe',
      ['-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', BUILD_SCRIPT, '-OutPath', outExe],
      30_000,
    )
    expect(buildRes.code, buildRes.stderr || buildRes.stdout).toBe(0)
    expect(existsSync(outExe)).toBe(true)

    // Reserve a free local port
    const probe = createServer()
    await new Promise<void>(resolve => probe.listen(0, '127.0.0.1', resolve))
    const port = (probe.address() as AddressInfo).port
    await new Promise<void>(resolve => probe.close(() => resolve()))

    const binDir = join(tmpRoot, 'fake-bin')
    const modDir = join(binDir, 'node_modules', '@deepseek-ai', 'dsh')
    mkdirSync(modDir, { recursive: true })
    const freezeFlag = join(tmpRoot, 'trigger-freeze.flag')
    const reportFile = join(tmpRoot, 'self-test-report.json')

    writeFileSync(
      join(modDir, 'cli.js'),
      `const http = require('node:http');
const fs = require('node:fs');
const freezeFlag = ${JSON.stringify(freezeFlag)};
let frozen = false;
const srv = http.createServer((_req, res) => {
  if (!frozen && fs.existsSync(freezeFlag)) {
    frozen = true;
    try { fs.unlinkSync(freezeFlag); } catch {}
  }
  if (frozen) {
    res.writeHead(500, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ health: { runtime: { state: 'error', detail: 'simulated hang' } } }));
    return;
  }
  res.writeHead(200, { 'content-type': 'application/json' });
  res.end(JSON.stringify({ health: { runtime: { state: 'ready', detail: '' }, 'ops-ws': { state: 'ready', detail: 'ok' } }, setup: { problem: null } }));
});
srv.listen(${port}, '127.0.0.1');
setInterval(() => {}, 10000);
`,
      'utf8',
    )

    const fakeShim = join(binDir, 'dsh.cmd')
    writeFileSync(
      fakeShim,
      `@ECHO off\r\nSETLOCAL\r\nSET "dp0=%~dp0"\r\nnode "%dp0%\\node_modules\\@deepseek-ai\\dsh\\cli.js" %*\r\n`,
      'ascii',
    )

    const testRes = await execAsync(
      outExe,
      [
        '--self-test',
        '--repo-root',
        tmpRoot,
        '--profile',
        'gui-selftest',
        '--port',
        String(port),
        '--dsh',
        fakeShim,
        '--freeze-flag',
        freezeFlag,
        '--self-test-out',
        reportFile,
      ],
      45_000,
    )

    expect(existsSync(reportFile)).toBe(true)
    const report = JSON.parse(readFileSync(reportFile, 'utf8')) as {
      ok: boolean
      error?: string
      resolvedFile?: string
      resolvedFromShim?: boolean
      pid1?: number
      pid2?: number
      pid3?: number
      restartsAfterCrash?: number
      restartsAfterFreeze?: number
      steps?: string[]
    }

    expect(testRes.code, JSON.stringify(report)).toBe(0)
    expect(report.ok, report.error).toBe(true)
    expect(report.resolvedFile?.toLowerCase()).toBe('node.exe')
    expect(report.resolvedFromShim).toBe(true)
    expect(report.pid1).toBeGreaterThan(0)
    expect(report.pid2).toBeGreaterThan(0)
    expect(report.pid2).not.toBe(report.pid1)
    expect(report.pid3).toBeGreaterThan(0)
    expect(report.pid3).not.toBe(report.pid2)
    expect(report.restartsAfterCrash).toBeGreaterThanOrEqual(1)
    expect(report.restartsAfterFreeze).toBeGreaterThanOrEqual(2)
    expect(report.steps).toEqual([
      'shim_resolved_without_cmd',
      'initial_running',
      'crash_auto_restarted',
      'health_freeze_auto_restarted',
      'intentional_stop_clean',
    ])
  }, 60_000)
})
