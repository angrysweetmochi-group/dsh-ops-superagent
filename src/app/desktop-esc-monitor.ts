/**
 * Native Windows global physical `ESC` emergency intervention monitor for Computer Use.
 *
 * Compiles a tiny `.NET Framework 4.x` helper (`DshCuaEscMonitor-<hash>.exe`) using the built-in
 * Windows `csc.exe` (zero external SDK required). The helper is ONLY armed while an active Worker
 * holds the exclusive `DesktopWorkstationLock`:
 *   - Installs a Win32 `WH_KEYBOARD_LL` hook that detects ONLY real physical `ESC` presses
 *     (`vkCode == 0x1B && (flags & LLKHF_INJECTED) == 0`), ignoring synthetic `Escape` keys sent
 *     by CUA itself (`SendInput`).
 *   - Never swallows or delays keystrokes (`CallNextHookEx` runs immediately; stdout write runs on
 *     the thread pool).
 *   - Exits and unhooks automatically as soon as Node closes stdin or disarms the monitor.
 */
import { spawn, spawnSync, type ChildProcess } from 'node:child_process'
import { createHash } from 'node:crypto'
import { existsSync, mkdirSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'

/** Native Windows C# source compiled via built-in `.NET Framework 4.x` `csc.exe`. */
export const CUA_ESC_MONITOR_CS = `using System;
using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Threading;
using System.Windows.Forms;

namespace DshCuaEscMonitor
{
    internal static class Program
    {
        private const int WH_KEYBOARD_LL = 13;
        private const int WM_KEYDOWN = 0x0100;
        private const int WM_SYSKEYDOWN = 0x0104;
        private const int VK_ESCAPE = 0x1B;
        private const int LLKHF_INJECTED = 0x10;

        private delegate IntPtr LowLevelKeyboardProc(int nCode, IntPtr wParam, IntPtr lParam);

        private static readonly object WriteLock = new object();
        private static readonly LowLevelKeyboardProc HookProc = HookCallback;
        private static IntPtr _hookId = IntPtr.Zero;
        private static long _lastEmitMs = 0;

        [DllImport("user32.dll", CharSet = CharSet.Auto, SetLastError = true)]
        private static extern IntPtr SetWindowsHookEx(int idHook, LowLevelKeyboardProc lpfn, IntPtr hMod, uint dwThreadId);

        [DllImport("user32.dll", CharSet = CharSet.Auto, SetLastError = true)]
        [return: MarshalAs(UnmanagedType.Bool)]
        private static extern bool UnhookWindowsHookEx(IntPtr hhk);

        [DllImport("user32.dll", CharSet = CharSet.Auto, SetLastError = true)]
        private static extern IntPtr CallNextHookEx(IntPtr hhk, int nCode, IntPtr wParam, IntPtr lParam);

        [DllImport("kernel32.dll", CharSet = CharSet.Auto, SetLastError = true)]
        private static extern IntPtr GetModuleHandle(string lpModuleName);

        private static long UnixTimeMs()
        {
            return (long)(DateTime.UtcNow - new DateTime(1970, 1, 1, 0, 0, 0, DateTimeKind.Utc)).TotalMilliseconds;
        }

        private static void EmitJson(string jsonLine)
        {
            lock (WriteLock)
            {
                try
                {
                    Console.WriteLine(jsonLine);
                    Console.Out.Flush();
                }
                catch
                {
                    // Ignore broken pipe during parent shutdown.
                }
            }
        }

        private static IntPtr HookCallback(int nCode, IntPtr wParam, IntPtr lParam)
        {
            if (nCode >= 0 && (wParam == (IntPtr)WM_KEYDOWN || wParam == (IntPtr)WM_SYSKEYDOWN))
            {
                int vkCode = Marshal.ReadInt32(lParam, 0);
                int flags = Marshal.ReadInt32(lParam, 8);
                if (vkCode == VK_ESCAPE && (flags & LLKHF_INJECTED) == 0)
                {
                    long now = UnixTimeMs();
                    long prev = Interlocked.Read(ref _lastEmitMs);
                    if (now - prev >= 250 && Interlocked.CompareExchange(ref _lastEmitMs, now, prev) == prev)
                    {
                        ThreadPool.QueueUserWorkItem(_ => EmitJson("{\\"event\\":\\"esc_pressed\\",\\"ts\\":" + now + "}"));
                    }
                }
            }
            return CallNextHookEx(_hookId, nCode, wParam, lParam);
        }

        [STAThread]
        private static int Main(string[] args)
        {
            bool selfTest = false;
            foreach (string arg in args)
            {
                if (string.Equals(arg, "--self-test", StringComparison.OrdinalIgnoreCase))
                {
                    selfTest = true;
                }
            }

            using (Process curProcess = Process.GetCurrentProcess())
            using (ProcessModule curModule = curProcess.MainModule)
            {
                IntPtr modHandle = GetModuleHandle(curModule != null ? curModule.ModuleName : null);
                _hookId = SetWindowsHookEx(WH_KEYBOARD_LL, HookProc, modHandle, 0);
            }

            if (_hookId == IntPtr.Zero)
            {
                int err = Marshal.GetLastWin32Error();
                EmitJson("{\\"event\\":\\"hook_failed\\",\\"win32_error\\":" + err + "}");
                return 2;
            }

            try
            {
                if (selfTest)
                {
                    EmitJson("{\\"event\\":\\"self_test_ok\\"}");
                    return 0;
                }

                EmitJson("{\\"event\\":\\"armed\\",\\"ts\\":" + UnixTimeMs() + "}");

                Thread stdinWatcher = new Thread(() =>
                {
                    try
                    {
                        string line;
                        while ((line = Console.In.ReadLine()) != null)
                        {
                            if (string.Equals(line.Trim(), "quit", StringComparison.OrdinalIgnoreCase))
                            {
                                break;
                            }
                        }
                    }
                    catch
                    {
                        // Parent pipe closed.
                    }
                    try
                    {
                        Application.Exit();
                    }
                    catch
                    {
                        Environment.Exit(0);
                    }
                });
                stdinWatcher.IsBackground = true;
                stdinWatcher.Start();

                Application.Run();
                return 0;
            }
            finally
            {
                if (_hookId != IntPtr.Zero)
                {
                    UnhookWindowsHookEx(_hookId);
                    _hookId = IntPtr.Zero;
                }
            }
        }
    }
}
`

/** Locate the built-in Windows `.NET Framework 4.x` C# compiler (`csc.exe`), or `undefined` if unavailable. */
export function findWindowsCscExe(): string | undefined {
  if (process.platform !== 'win32') return undefined
  const windir = process.env.WINDIR || 'C:\\Windows'
  const candidates = [
    join(windir, 'Microsoft.NET', 'Framework64', 'v4.0.30319', 'csc.exe'),
    join(windir, 'Microsoft.NET', 'Framework', 'v4.0.30319', 'csc.exe'),
  ]
  return candidates.find(path => existsSync(path))
}

/**
 * Compiles and caches `DshCuaEscMonitor-<hash8>.exe` under `<stateDir>/bin/` using Windows built-in `csc.exe`.
 * Returns the executable path on success, or `undefined` when unavailable (non-Windows or compile failure).
 */
export function ensureCuaEscMonitorExecutable(
  stateDir: string,
  logger?: { warn?: (...args: unknown[]) => void; info?: (...args: unknown[]) => void },
): string | undefined {
  if (process.platform !== 'win32') return undefined
  const csc = findWindowsCscExe()
  if (!csc) {
    logger?.warn?.('dsh-ops-superagent: Windows csc.exe not found; physical ESC desktop intervention monitor is unavailable')
    return undefined
  }
  const hash = createHash('sha256').update(CUA_ESC_MONITOR_CS).digest('hex').slice(0, 12)
  const binDir = join(stateDir, 'bin')
  mkdirSync(binDir, { recursive: true })
  const exePath = join(binDir, `DshCuaEscMonitor-${hash}.exe`)
  if (existsSync(exePath)) return exePath

  const srcPath = join(binDir, `DshCuaEscMonitor-${hash}.cs`)
  const tmpExe = join(binDir, `DshCuaEscMonitor-${hash}.${process.pid}.tmp.exe`)
  writeFileSync(srcPath, CUA_ESC_MONITOR_CS, 'utf8')
  const res = spawnSync(
    csc,
    [
      '/nologo',
      '/target:exe',
      '/optimize+',
      `/out:${tmpExe}`,
      '/reference:System.dll',
      '/reference:System.Windows.Forms.dll',
      srcPath,
    ],
    { windowsHide: true, encoding: 'utf8', timeout: 30_000 },
  )
  if (res.status !== 0 || !existsSync(tmpExe)) {
    logger?.warn?.(
      'dsh-ops-superagent: failed to compile DshCuaEscMonitor.exe (status=%s): %s',
      String(res.status),
      String(res.stdout || res.stderr || '').trim().slice(0, 400),
    )
    return undefined
  }
  try {
    if (!existsSync(exePath)) {
      writeFileSync(exePath, existsSync(tmpExe) ? (requireFsRead(tmpExe)) : Buffer.alloc(0))
    }
  } catch {
    return tmpExe
  }
  try {
    // Best-effort remove temp copy.
    unlinkQuiet(tmpExe)
  } catch {
    // Ignore cleanup errors.
  }
  return existsSync(exePath) ? exePath : tmpExe
}

import { readFileSync, unlinkSync } from 'node:fs'
function requireFsRead(path: string): Buffer { return readFileSync(path) }
function unlinkQuiet(path: string): void { try { unlinkSync(path) } catch { /* ignore */ } }

/** Minimal child-process contract used by {@link DesktopEscMonitor} for clean unit testing. */
export interface EscMonitorProcess {
  readonly stdout: NodeJS.ReadableStream | null
  readonly stdin: NodeJS.WritableStream | null
  kill(signal?: NodeJS.Signals | number): boolean
  on(event: 'exit' | 'error', listener: (...args: unknown[]) => void): this
}

/** Configuration for {@link DesktopEscMonitor}. */
export interface DesktopEscMonitorOptions {
  readonly stateDir: string
  readonly onEscPressed: (tsMs: number) => void
  readonly debounceMs?: number
  readonly platform?: NodeJS.Platform
  readonly logger?: { warn?: (...args: unknown[]) => void; info?: (...args: unknown[]) => void }
  /** Optional factory override for unit tests (avoids spawning a real OS keyboard hook in mock tests). */
  readonly spawnProcess?: () => EscMonitorProcess | undefined
}

/**
 * Manages the lifecycle of the Windows physical `ESC` keyboard hook helper.
 * Call {@link arm} when a Worker acquires the exclusive host desktop workstation lock and
 * {@link disarm} as soon as the desktop workstation lock is released, so zero keyboard hooks
 * remain active when Computer Use is idle.
 */
export class DesktopEscMonitor {
  private readonly platform: NodeJS.Platform
  private readonly debounceMs: number
  private executablePath: string | undefined
  private proc: EscMonitorProcess | undefined
  private armedFlag = false
  private disposed = false
  private lastTriggeredAtMs = 0
  private stdoutBuffer = ''
  private killTimer: ReturnType<typeof setTimeout> | undefined

  constructor(private readonly options: DesktopEscMonitorOptions) {
    this.platform = options.platform ?? process.platform
    this.debounceMs = options.debounceMs ?? 1500
  }

  /** Whether the physical `ESC` hook helper is currently armed. */
  get armed(): boolean {
    return this.armedFlag
  }

  /** Pre-compiles the cached Windows helper exe so subsequent {@link arm} calls start instantly. */
  prebuild(): boolean {
    if (this.disposed || this.options.spawnProcess) return true
    if (this.platform !== 'win32') return false
    this.executablePath ??= ensureCuaEscMonitorExecutable(this.options.stateDir, this.options.logger)
    return Boolean(this.executablePath)
  }

  /** Arms the global physical `ESC` watcher while a Worker owns the D host desktop. */
  arm(): boolean {
    if (this.disposed) return false
    if (this.armedFlag && this.proc) return true
    this.armedFlag = true
    if (this.killTimer) {
      clearTimeout(this.killTimer)
      this.killTimer = undefined
    }
    let child: EscMonitorProcess | undefined
    if (this.options.spawnProcess) {
      child = this.options.spawnProcess()
    } else {
      if (this.platform !== 'win32') return false
      const exe = this.executablePath ??= ensureCuaEscMonitorExecutable(this.options.stateDir, this.options.logger)
      if (!exe) {
        this.armedFlag = false
        return false
      }
      child = spawn(exe, [], {
        stdio: ['pipe', 'pipe', 'ignore'],
        windowsHide: true,
      }) as ChildProcess
    }
    if (!child) {
      this.armedFlag = false
      return false
    }
    this.proc = child
    this.stdoutBuffer = ''
    child.stdout?.on('data', (chunk: Buffer | string) => {
      this.handleStdoutChunk(typeof chunk === 'string' ? chunk : chunk.toString('utf8'))
    })
    child.on('error', (error: unknown) => {
      this.options.logger?.warn?.('dsh-ops-superagent: ESC monitor process error: %s', String(error))
      if (this.proc === child) {
        this.proc = undefined
        this.armedFlag = false
      }
    })
    child.on('exit', () => {
      if (this.proc === child) {
        this.proc = undefined
        this.armedFlag = false
      }
    })
    return true
  }

  /** Disarms and cleanly exits the `ESC` watcher once the desktop workstation lock is released. */
  disarm(): void {
    this.armedFlag = false
    const child = this.proc
    this.proc = undefined
    this.stdoutBuffer = ''
    if (!child) return
    try {
      child.stdin?.end('quit\n')
    } catch {
      // Ignore broken stdin pipe.
    }
    const timer = setTimeout(() => {
      try { child.kill() } catch { /* already exited */ }
    }, 500)
    timer.unref?.()
    this.killTimer = timer
  }

  /** Permanently disarms and disposes the monitor during host shutdown. */
  dispose(): void {
    this.disposed = true
    this.disarm()
    if (this.killTimer) {
      clearTimeout(this.killTimer)
      this.killTimer = undefined
    }
  }

  private handleStdoutChunk(text: string): void {
    this.stdoutBuffer += text
    const lines = this.stdoutBuffer.split(/\r?\n/)
    this.stdoutBuffer = lines.pop() ?? ''
    for (const raw of lines) {
      const trimmed = raw.trim()
      if (!trimmed) continue
      let parsed: { event?: string; ts?: number; win32_error?: number }
      try {
        parsed = JSON.parse(trimmed) as { event?: string; ts?: number; win32_error?: number }
      } catch {
        continue
      }
      if (parsed.event === 'hook_failed') {
        this.options.logger?.warn?.('dsh-ops-superagent: Windows ESC hook install failed (win32_error=%s)', String(parsed.win32_error ?? 'unknown'))
        continue
      }
      if (parsed.event === 'esc_pressed') {
        const now = typeof parsed.ts === 'number' && Number.isFinite(parsed.ts) ? parsed.ts : Date.now()
        if (now - this.lastTriggeredAtMs < this.debounceMs) continue
        this.lastTriggeredAtMs = now
        try {
          this.options.onEscPressed(now)
        } catch (error) {
          this.options.logger?.warn?.('dsh-ops-superagent: ESC intervention handler failed: %s', String(error))
        }
      }
    }
  }
}
