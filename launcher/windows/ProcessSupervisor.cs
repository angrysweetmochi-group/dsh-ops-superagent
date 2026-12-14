using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Net;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Web.Script.Serialization;

namespace DshOpsLauncher
{
    public enum SupervisorState
    {
        Stopped,
        Starting,
        Running,
        WaitingSetup,
        Degraded,
        RestartBackoff,
        Stopping,
        CircuitOpen
    }

    public enum LogLevel
    {
        Info,
        Stdout,
        Warn,
        Error
    }

    public sealed class LogEntry
    {
        public DateTime Timestamp { get; set; }
        public LogLevel Level { get; set; }
        public string Message { get; set; }
    }

    public sealed class DshLaunchSpec
    {
        public string FilePath { get; set; }
        public List<string> PrefixArgs { get; set; }
        public bool ResolvedFromShim { get; set; }
        public string OriginalCommand { get; set; }

        public DshLaunchSpec()
        {
            PrefixArgs = new List<string>();
        }
    }

    public sealed class OrchestratorSnapshot
    {
        public Dictionary<string, string> Health { get; set; }
        public Dictionary<string, string> Errors { get; set; }
        public string SetupCode { get; set; }
        public string SetupDetail { get; set; }
        public bool Reachable { get; set; }

        public OrchestratorSnapshot()
        {
            Health = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            Errors = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        }

        public bool IsRuntimeUp()
        {
            string rt;
            if (!Health.TryGetValue("runtime", out rt) || string.IsNullOrEmpty(rt)) return false;
            return string.Equals(rt, "ready", StringComparison.OrdinalIgnoreCase)
                || string.Equals(rt, "paused", StringComparison.OrdinalIgnoreCase);
        }

        public bool HasSetupProblem()
        {
            return !string.IsNullOrEmpty(SetupCode) || !string.IsNullOrEmpty(SetupDetail);
        }

        public Dictionary<string, string> GetNonRuntimeErrors()
        {
            Dictionary<string, string> result = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            foreach (KeyValuePair<string, string> kv in Errors)
            {
                if (!string.Equals(kv.Key, "runtime", StringComparison.OrdinalIgnoreCase))
                {
                    result[kv.Key] = kv.Value;
                }
            }
            return result;
        }
    }

    public sealed class SupervisorMetrics
    {
        public SupervisorState State { get; set; }
        public int CurrentPid { get; set; }
        public string ProcessExecutable { get; set; }
        public DateTime? StartedAt { get; set; }
        public int TotalRestarts { get; set; }
        public int ConsecutiveFailures { get; set; }
        public int MaxConsecutiveFailures { get; set; }
        public int BackoffRemainingSec { get; set; }
        public string LastExitSummary { get; set; }
        public string StatusMessage { get; set; }
        public string CurrentLogFile { get; set; }
        public OrchestratorSnapshot LastHealth { get; set; }
        public bool AutoRestartEnabled { get; set; }
        public bool HealthRestartEnabled { get; set; }
    }

    public sealed class WindowsJobObject : IDisposable
    {
        private const int JobObjectExtendedLimitInformation = 9;
        private const uint JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x00002000;

        [StructLayout(LayoutKind.Sequential)]
        private struct IO_COUNTERS
        {
            public ulong ReadOperationCount;
            public ulong WriteOperationCount;
            public ulong OtherOperationCount;
            public ulong ReadTransferCount;
            public ulong WriteTransferCount;
            public ulong OtherTransferCount;
        }

        [StructLayout(LayoutKind.Sequential)]
        private struct JOBOBJECT_BASIC_LIMIT_INFORMATION
        {
            public long PerProcessUserTimeLimit;
            public long PerJobUserTimeLimit;
            public uint LimitFlags;
            public UIntPtr MinimumWorkingSetSize;
            public UIntPtr MaximumWorkingSetSize;
            public uint ActiveProcessLimit;
            public IntPtr Affinity;
            public uint PriorityClass;
            public uint SchedulingClass;
        }

        [StructLayout(LayoutKind.Sequential)]
        private struct JOBOBJECT_EXTENDED_LIMIT_INFORMATION
        {
            public JOBOBJECT_BASIC_LIMIT_INFORMATION BasicLimitInformation;
            public IO_COUNTERS IoInfo;
            public UIntPtr ProcessMemoryLimit;
            public UIntPtr JobMemoryLimit;
            public UIntPtr PeakProcessMemoryUsed;
            public UIntPtr PeakJobMemoryUsed;
        }

        [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
        private static extern IntPtr CreateJobObject(IntPtr lpJobAttributes, string lpName);

        [DllImport("kernel32.dll", SetLastError = true)]
        private static extern bool SetInformationJobObject(
            IntPtr hJob,
            int infoType,
            IntPtr lpJobObjectInfo,
            uint cbJobObjectInfoLength);

        [DllImport("kernel32.dll", SetLastError = true)]
        private static extern bool AssignProcessToJobObject(IntPtr hJob, IntPtr hProcess);

        [DllImport("kernel32.dll", SetLastError = true)]
        private static extern bool CloseHandle(IntPtr hObject);

        private IntPtr _handle;
        private bool _disposed;

        public bool IsValid { get { return _handle != IntPtr.Zero; } }

        public WindowsJobObject()
        {
            _handle = CreateJobObject(IntPtr.Zero, null);
            if (_handle == IntPtr.Zero) return;

            JOBOBJECT_EXTENDED_LIMIT_INFORMATION info = new JOBOBJECT_EXTENDED_LIMIT_INFORMATION();
            info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;

            int length = Marshal.SizeOf(typeof(JOBOBJECT_EXTENDED_LIMIT_INFORMATION));
            IntPtr ptr = Marshal.AllocHGlobal(length);
            try
            {
                Marshal.StructureToPtr(info, ptr, false);
                if (!SetInformationJobObject(_handle, JobObjectExtendedLimitInformation, ptr, (uint)length))
                {
                    CloseHandle(_handle);
                    _handle = IntPtr.Zero;
                }
            }
            finally
            {
                Marshal.FreeHGlobal(ptr);
            }
        }

        public bool TryAssignProcess(Process proc)
        {
            if (_disposed || _handle == IntPtr.Zero || proc == null) return false;
            try
            {
                return AssignProcessToJobObject(_handle, proc.Handle);
            }
            catch
            {
                return false;
            }
        }

        public void Dispose()
        {
            if (_disposed) return;
            _disposed = true;
            if (_handle != IntPtr.Zero)
            {
                CloseHandle(_handle);
                _handle = IntPtr.Zero;
            }
        }
    }

    public sealed class ProcessSupervisor : IDisposable
    {
        private const int KeepLogs = 20;
        private const int MaxMemoryLogLines = 2000;

        private readonly object _lock = new object();
        private readonly string _repoRoot;
        private readonly WindowsJobObject _jobObject;
        private readonly Queue<LogEntry> _logRing = new Queue<LogEntry>();

        private LauncherConfig _config;
        private SupervisorState _state = SupervisorState.Stopped;
        private Process _process;
        private StreamWriter _logWriter;
        private string _currentLogFile = string.Empty;
        private DateTime? _startedAt;
        private DateTime? _healthySince;
        private bool _everHealthyThisRun;
        private int _totalRestarts;
        private int _consecutiveFailures;
        private int _consecutiveHealthFails;
        private int _backoffRemainingSec;
        private string _lastExitSummary = string.Empty;
        private string _statusMessage = "服务未启动";
        private OrchestratorSnapshot _lastHealth;
        private bool _intentionalStop;
        private bool _healthRestartPending;
        private bool _disposed;
        private int _generation;

        private Timer _healthTimer;
        private Timer _backoffTimer;

        public event Action<SupervisorMetrics> MetricsChanged;
        public event Action<LogEntry> LogReceived;

        public ProcessSupervisor(string repoRoot, LauncherConfig config)
        {
            _repoRoot = repoRoot;
            _config = config.Clone();
            _config.Normalize();
            _jobObject = new WindowsJobObject();
        }

        public string RepoRoot { get { return _repoRoot; } }

        public LauncherConfig GetConfigSnapshot()
        {
            lock (_lock)
            {
                return _config.Clone();
            }
        }

        public void UpdateConfig(LauncherConfig next)
        {
            lock (_lock)
            {
                _config = next.Clone();
                _config.Normalize();
                if (_healthTimer != null)
                {
                    int pollMs = _config.HealthPollSec * 1000;
                    _healthTimer.Change(pollMs, pollMs);
                }
            }
            EmitMetrics();
        }

        public void SetAutoRestart(bool enabled)
        {
            lock (_lock)
            {
                _config.AutoRestart = enabled;
                if (!enabled && _state == SupervisorState.RestartBackoff)
                {
                    CancelBackoffLocked();
                    _state = SupervisorState.Stopped;
                    _statusMessage = "已关闭自动重启，等待手动启动";
                }
            }
            EmitMetrics();
        }

        public void SetHealthRestart(bool enabled)
        {
            lock (_lock)
            {
                _config.HealthRestartEnabled = enabled;
                if (!enabled) _consecutiveHealthFails = 0;
            }
            EmitMetrics();
        }

        public SupervisorMetrics GetMetrics()
        {
            lock (_lock)
            {
                return BuildMetricsLocked();
            }
        }

        public List<LogEntry> GetBufferedLogs()
        {
            lock (_lock)
            {
                return new List<LogEntry>(_logRing);
            }
        }

        public string GetArtifactsDir()
        {
            return Path.Combine(_repoRoot, ".artifacts");
        }

        public string GetControlDir(string profile)
        {
            return Path.Combine(GetArtifactsDir(), "control", "profiles", profile);
        }

        public bool Start(bool resetFailureCounter)
        {
            LauncherConfig cfg;
            int myGen;
            lock (_lock)
            {
                if (_disposed) return false;
                if (_process != null && !_process.HasExited)
                {
                    AppendLogLocked(LogLevel.Warn, "[Launcher] 服务已在运行中 (PID " + _process.Id + ")，忽略重复启动。");
                    return true;
                }
                CancelBackoffLocked();
                _intentionalStop = false;
                _healthRestartPending = false;
                if (resetFailureCounter)
                {
                    _consecutiveFailures = 0;
                }
                _consecutiveHealthFails = 0;
                _healthySince = null;
                _everHealthyThisRun = false;
                _lastHealth = null;
                cfg = _config.Clone();
                _state = SupervisorState.Starting;
                _statusMessage = "正在解析 dsh 启动命令...";
                _generation++;
                myGen = _generation;
            }
            EmitMetrics();

            // Clear manually-stopped marker cleanly so scripts remain consistent
            TryClearManualStopMarker(cfg.Profile);

            // Prevent duplicate start if another process already answers on the configured port
            OrchestratorSnapshot existing = ProbeOrchestratorState(cfg.GetBaseUrl());
            if (existing != null && existing.Reachable)
            {
                lock (_lock)
                {
                    if (_generation == myGen)
                    {
                        _state = SupervisorState.Stopped;
                        _statusMessage = "端口 " + cfg.Port + " 已有运行中的 DSH 实例，已阻止重复启动";
                    }
                }
                AppendLog(LogLevel.Error, "[Launcher] 检测到 " + cfg.GetBaseUrl() + " 已有实例响应，拒绝重复启动。请先停止旧实例或更换端口。");
                EmitMetrics();
                return false;
            }

            DshLaunchSpec spec = ResolveDshLaunchSpec(cfg.CustomDshPath);
            if (spec == null)
            {
                lock (_lock)
                {
                    if (_generation == myGen)
                    {
                        _state = SupervisorState.Stopped;
                        _statusMessage = "未找到 dsh 命令，请先安装 DSH CLI 或在配置中指定路径";
                    }
                }
                AppendLog(LogLevel.Error, "[Launcher] 未在 PATH 或常见 npm/pnpm 目录找到 dsh，请在「配置与生命周期管理」中指定路径或安装 @deepseek-ai/dsh。");
                EmitMetrics();
                return false;
            }

            string artifactsDir = GetArtifactsDir();
            if (!Directory.Exists(artifactsDir)) Directory.CreateDirectory(artifactsDir);
            PruneOldLogs(artifactsDir, cfg.Profile);

            string stamp = DateTime.Now.ToString("yyyyMMdd-HHmmss");
            string logPath = Path.Combine(artifactsDir, string.Format("dsh-ops-superagent-{0}-{1}.log", cfg.Profile, stamp));

            List<string> args = new List<string>(spec.PrefixArgs);
            args.Add("--profile");
            args.Add(cfg.Profile);
            args.Add("--no-open");

            ProcessStartInfo psi = new ProcessStartInfo();
            psi.FileName = spec.FilePath;
            psi.Arguments = BuildWindowsArgumentString(args);
            psi.WorkingDirectory = _repoRoot;
            psi.UseShellExecute = false;
            psi.CreateNoWindow = true;
            psi.RedirectStandardOutput = true;
            psi.RedirectStandardError = true;
            psi.RedirectStandardInput = false;
            psi.StandardOutputEncoding = Encoding.UTF8;
            psi.StandardErrorEncoding = Encoding.UTF8;

            psi.EnvironmentVariables["DSH_OPS_PROFILE"] = cfg.Profile;
            psi.EnvironmentVariables["DSH_OPS_PORT"] = cfg.Port.ToString();
            psi.EnvironmentVariables["DSH_OPS_STATE_DIR"] = cfg.StateDir;
            psi.EnvironmentVariables["DSH_OPS_SKILLS_DIR"] = cfg.SkillsDir;
            if (!string.IsNullOrWhiteSpace(cfg.ExtraCaCertsPath))
            {
                psi.EnvironmentVariables["NODE_EXTRA_CA_CERTS"] = cfg.ExtraCaCertsPath;
            }

            StreamWriter writer = null;
            Process proc = null;
            try
            {
                writer = new StreamWriter(new FileStream(logPath, FileMode.Append, FileAccess.Write, FileShare.ReadWrite), new UTF8Encoding(false));
                writer.AutoFlush = true;

                proc = new Process();
                proc.StartInfo = psi;
                proc.EnableRaisingEvents = true;

                int capturedGen = myGen;
                proc.OutputDataReceived += delegate(object s, DataReceivedEventArgs e)
                {
                    if (e.Data != null)
                    {
                        AppendLog(LogLevel.Stdout, e.Data);
                    }
                };
                proc.ErrorDataReceived += delegate(object s, DataReceivedEventArgs e)
                {
                    if (e.Data != null)
                    {
                        AppendLog(LogLevel.Warn, "[stderr] " + e.Data);
                    }
                };
                proc.Exited += delegate(object s, EventArgs e)
                {
                    OnChildProcessExited(proc, capturedGen);
                };

                if (!proc.Start())
                {
                    throw new InvalidOperationException("Process.Start returned false.");
                }

                bool jobAssigned = _jobObject.TryAssignProcess(proc);
                proc.BeginOutputReadLine();
                proc.BeginErrorReadLine();

                WritePidFile(cfg.Profile, proc.Id);

                lock (_lock)
                {
                    if (_generation != myGen || _disposed)
                    {
                        TryKillProcessTree(proc);
                        SafeCloseWriter(writer);
                        return false;
                    }
                    SafeCloseWriter(_logWriter);
                    _logWriter = writer;
                    _currentLogFile = logPath;
                    _process = proc;
                    _startedAt = DateTime.Now;
                    _state = SupervisorState.Starting;
                    _statusMessage = "已拉起进程 (PID " + proc.Id + ")，等待 Web 接口就绪...";
                    StartHealthTimerLocked(cfg.HealthPollSec);
                }

                string modeNote = spec.ResolvedFromShim
                    ? "直启 Node（已绕过 cmd 壳）"
                    : "直启可执行文件";
                AppendLog(LogLevel.Info, string.Format(
                    "[Launcher] 启动成功: PID={0}, 方式={1}, JobObject={2}, 命令={3} {4}",
                    proc.Id,
                    modeNote,
                    jobAssigned ? "已绑定" : "未绑定",
                    Path.GetFileName(spec.FilePath),
                    psi.Arguments
                ));
                EmitMetrics();
                return true;
            }
            catch (Exception ex)
            {
                SafeCloseWriter(writer);
                if (proc != null)
                {
                    TryKillProcessTree(proc);
                    try { proc.Dispose(); } catch { }
                }
                lock (_lock)
                {
                    if (_generation == myGen)
                    {
                        _state = SupervisorState.Stopped;
                        _statusMessage = "启动失败：" + ex.Message;
                    }
                }
                AppendLog(LogLevel.Error, "[Launcher] 拉起 dsh 进程失败: " + ex.Message);
                EmitMetrics();
                return false;
            }
        }

        public void Stop(bool intentional)
        {
            Process procToStop;
            LauncherConfig cfg;
            lock (_lock)
            {
                _intentionalStop = intentional;
                _healthRestartPending = false;
                CancelBackoffLocked();
                StopHealthTimerLocked();
                _generation++;
                cfg = _config.Clone();
                procToStop = _process;
                _process = null;
                if (procToStop != null)
                {
                    _state = SupervisorState.Stopping;
                    _statusMessage = "正在优雅停止进程 (PID " + SafeGetPid(procToStop) + ")...";
                }
                else
                {
                    _state = SupervisorState.Stopped;
                    _statusMessage = intentional ? "已手动停止（自动重启已暂停）" : "服务已停止";
                }
            }
            EmitMetrics();

            if (intentional)
            {
                TryWriteManualStopMarker(cfg.Profile);
            }

            if (procToStop != null)
            {
                int pid = SafeGetPid(procToStop);
                AppendLog(LogLevel.Info, "[Launcher] 正在停止进程 PID=" + pid + (intentional ? "（手动停机）" : "（重启前停止）"));
                TryKillProcessTree(procToStop);
                try { procToStop.WaitForExit(5000); } catch { }
                try { procToStop.Dispose(); } catch { }
            }

            TryDeletePidFile(cfg.Profile);

            lock (_lock)
            {
                SafeCloseWriter(_logWriter);
                _logWriter = null;
                _startedAt = null;
                _healthySince = null;
                _everHealthyThisRun = false;
                _lastHealth = null;
                _consecutiveHealthFails = 0;
                _state = SupervisorState.Stopped;
                _statusMessage = intentional ? "已手动停止（自动重启已暂停）" : "服务已停止";
            }
            AppendLog(LogLevel.Info, "[Launcher] 服务已完全停止。");
            EmitMetrics();
        }

        public void Restart()
        {
            AppendLog(LogLevel.Info, "[Launcher] 执行手动重启（重置异常计数）...");
            Stop(false);
            Start(true);
        }

        public void CancelBackoff()
        {
            lock (_lock)
            {
                CancelBackoffLocked();
                if (_state == SupervisorState.RestartBackoff)
                {
                    _intentionalStop = true;
                    _state = SupervisorState.Stopped;
                    _statusMessage = "已取消自动重启倒计时";
                }
            }
            AppendLog(LogLevel.Info, "[Launcher] 已手动取消自动重启倒计时。");
            EmitMetrics();
        }

        public void TriggerRestartNow()
        {
            AppendLog(LogLevel.Info, "[Launcher] 用户触发立即重启...");
            Stop(false);
            Start(false);
        }

        private void OnChildProcessExited(Process proc, int gen)
        {
            int exitCode = -1;
            try { exitCode = proc.ExitCode; } catch { }

            bool shouldScheduleRestart = false;
            bool circuitTripped = false;
            int backoffSec = 0;
            int failCount = 0;
            int maxFail = 0;
            LauncherConfig cfg = null;

            lock (_lock)
            {
                if (_disposed || _generation != gen || _process != proc)
                {
                    return;
                }
                StopHealthTimerLocked();
                _process = null;
                _startedAt = null;
                _healthySince = null;
                _everHealthyThisRun = false;
                _lastHealth = null;
                _consecutiveHealthFails = 0;
                cfg = _config.Clone();

                bool intentional = _intentionalStop;
                bool fromHealth = _healthRestartPending;
                _healthRestartPending = false;

                SafeCloseWriter(_logWriter);
                _logWriter = null;

                _lastExitSummary = fromHealth
                    ? "健康检查连续失联触发守护重启"
                    : string.Format("进程退出 (code={0}, {1})", exitCode, DateTime.Now.ToString("HH:mm:ss"));

                if (intentional)
                {
                    _state = SupervisorState.Stopped;
                    _statusMessage = "已手动停止";
                }
                else if (cfg.AutoRestart)
                {
                    _consecutiveFailures++;
                    _totalRestarts++;
                    failCount = _consecutiveFailures;
                    maxFail = cfg.MaxConsecutiveFailures;

                    if (cfg.MaxConsecutiveFailures > 0 && _consecutiveFailures > cfg.MaxConsecutiveFailures)
                    {
                        circuitTripped = true;
                        _state = SupervisorState.CircuitOpen;
                        _statusMessage = string.Format("连续异常重启已达上限 ({0} 次)，已熔断保护，请检查日志后手动重启", cfg.MaxConsecutiveFailures);
                    }
                    else
                    {
                        double mult = Math.Pow(2, Math.Min(failCount - 1, 10));
                        backoffSec = (int)Math.Min(cfg.MaxBackoffSec, Math.Max(1, Math.Round(cfg.BaseBackoffSec * mult)));
                        _backoffRemainingSec = backoffSec;
                        _state = SupervisorState.RestartBackoff;
                        _statusMessage = string.Format("{0}，{1} 秒后自动重启（第 {2} 次）", _lastExitSummary, backoffSec, _totalRestarts);
                        shouldScheduleRestart = true;
                        StartBackoffTimerLocked(gen);
                    }
                }
                else
                {
                    _state = SupervisorState.Stopped;
                    _statusMessage = _lastExitSummary + "（未开启自动重启）";
                }
            }

            if (cfg != null) TryDeletePidFile(cfg.Profile);
            try { proc.Dispose(); } catch { }

            if (circuitTripped)
            {
                AppendLog(LogLevel.Error, string.Format("[Watchdog] 进程连续异常退出已超过上限 ({0} 次)，触发熔断，停止自动重启。", maxFail));
            }
            else if (shouldScheduleRestart)
            {
                AppendLog(LogLevel.Warn, string.Format("[Watchdog] {0}，将在 {1} 秒后自动拉起（连续异常 {2} 次 / 累计重启 {3} 次）。", _lastExitSummary, backoffSec, failCount, _totalRestarts));
            }
            else
            {
                AppendLog(LogLevel.Info, "[Launcher] 进程已退出: " + _lastExitSummary);
            }
            EmitMetrics();
        }

        private void StartBackoffTimerLocked(int gen)
        {
            CancelBackoffLocked();
            _backoffTimer = new Timer(delegate(object state)
            {
                OnBackoffTick(gen);
            }, null, 1000, 1000);
        }

        private void CancelBackoffLocked()
        {
            if (_backoffTimer != null)
            {
                try { _backoffTimer.Dispose(); } catch { }
                _backoffTimer = null;
            }
            _backoffRemainingSec = 0;
        }

        private void OnBackoffTick(int gen)
        {
            bool launchNow = false;
            lock (_lock)
            {
                if (_disposed || _generation != gen || _state != SupervisorState.RestartBackoff)
                {
                    return;
                }
                _backoffRemainingSec--;
                if (_backoffRemainingSec <= 0)
                {
                    CancelBackoffLocked();
                    launchNow = true;
                }
                else
                {
                    _statusMessage = string.Format("{0}，{1} 秒后自动重启（第 {2} 次）", _lastExitSummary, _backoffRemainingSec, _totalRestarts);
                }
            }
            EmitMetrics();
            if (launchNow)
            {
                AppendLog(LogLevel.Info, "[Watchdog] 退避倒计时结束，正在自动重启服务...");
                Start(false);
            }
        }

        private void StartHealthTimerLocked(int pollSec)
        {
            StopHealthTimerLocked();
            int intervalMs = Math.Max(1000, pollSec * 1000);
            int initialMs = Math.Min(1500, intervalMs);
            int gen = _generation;
            _healthTimer = new Timer(delegate(object state)
            {
                OnHealthPollTick(gen);
            }, null, initialMs, intervalMs);
        }

        private void StopHealthTimerLocked()
        {
            if (_healthTimer != null)
            {
                try { _healthTimer.Dispose(); } catch { }
                _healthTimer = null;
            }
        }

        private void OnHealthPollTick(int gen)
        {
            LauncherConfig cfg;
            Process proc;
            DateTime? startedAt;
            lock (_lock)
            {
                if (_disposed || _generation != gen || _process == null || _process.HasExited)
                {
                    return;
                }
                cfg = _config.Clone();
                proc = _process;
                startedAt = _startedAt;
            }

            OrchestratorSnapshot snap = ProbeOrchestratorState(cfg.GetBaseUrl());
            bool triggerWatchdogKill = false;
            string watchdogReason = null;

            lock (_lock)
            {
                if (_disposed || _generation != gen || _process != proc)
                {
                    return;
                }
                _lastHealth = snap;

                if (snap != null && snap.Reachable && snap.IsRuntimeUp())
                {
                    _consecutiveHealthFails = 0;
                    _everHealthyThisRun = true;
                    if (_healthySince == null) _healthySince = DateTime.Now;

                    // Reset crash backoff counter after continuous healthy uptime
                    if (_consecutiveFailures > 0 && (DateTime.Now - _healthySince.Value).TotalSeconds >= cfg.StableResetSec)
                    {
                        _consecutiveFailures = 0;
                        AppendLogLocked(LogLevel.Info, string.Format("[Watchdog] 服务持续稳定运行满 {0} 秒，已重置连续异常计数。", cfg.StableResetSec));
                    }

                    if (snap.HasSetupProblem())
                    {
                        _state = SupervisorState.WaitingSetup;
                        _statusMessage = "等待 Web 面板完成初始配置：" + (snap.SetupDetail ?? snap.SetupCode);
                    }
                    else
                    {
                        Dictionary<string, string> partErrs = snap.GetNonRuntimeErrors();
                        if (partErrs.Count > 0)
                        {
                            _state = SupervisorState.Degraded;
                            List<string> items = new List<string>();
                            foreach (KeyValuePair<string, string> kv in partErrs)
                            {
                                items.Add(kv.Key + ": " + kv.Value);
                            }
                            _statusMessage = "子组件异常：" + string.Join("; ", items.ToArray());
                        }
                        else
                        {
                            _state = SupervisorState.Running;
                            _statusMessage = "服务运行正常（Web 面板: " + cfg.GetBaseUrl() + "）";
                        }
                    }
                }
                else
                {
                    _healthySince = null;
                    double elapsed = startedAt.HasValue ? (DateTime.Now - startedAt.Value).TotalSeconds : 0;
                    if (!_everHealthyThisRun && elapsed < cfg.StartupGraceSec)
                    {
                        _state = SupervisorState.Starting;
                        _statusMessage = string.Format("正在启动中（已用 {0}s / 宽限 {1}s）...", (int)elapsed, cfg.StartupGraceSec);
                    }
                    else
                    {
                        _consecutiveHealthFails++;
                        string detail = (snap == null || !snap.Reachable)
                            ? "本地接口不可达"
                            : "runtime 状态异常 (" + (snap.Health.ContainsKey("runtime") ? snap.Health["runtime"] : "unknown") + ")";
                        _state = SupervisorState.Degraded;
                        _statusMessage = string.Format("健康检查失败 ({0}/{1})：{2}", _consecutiveHealthFails, cfg.HealthFailThreshold, detail);

                        if (cfg.HealthRestartEnabled && cfg.AutoRestart && _consecutiveHealthFails >= cfg.HealthFailThreshold)
                        {
                            _healthRestartPending = true;
                            triggerWatchdogKill = true;
                            watchdogReason = string.Format("健康检查连续 {0} 次失败 ({1})", _consecutiveHealthFails, detail);
                        }
                    }
                }
            }

            EmitMetrics();

            if (triggerWatchdogKill)
            {
                AppendLog(LogLevel.Error, "[Watchdog] " + watchdogReason + "，正在强制重启僵死进程 PID=" + SafeGetPid(proc) + "...");
                TryKillProcessTree(proc);
            }
        }

        private SupervisorMetrics BuildMetricsLocked()
        {
            SupervisorMetrics m = new SupervisorMetrics();
            m.State = _state;
            m.CurrentPid = (_process != null && !_process.HasExited) ? SafeGetPid(_process) : 0;
            m.ProcessExecutable = (_process != null && _process.StartInfo != null) ? Path.GetFileName(_process.StartInfo.FileName) : string.Empty;
            m.StartedAt = _startedAt;
            m.TotalRestarts = _totalRestarts;
            m.ConsecutiveFailures = _consecutiveFailures;
            m.MaxConsecutiveFailures = _config.MaxConsecutiveFailures;
            m.BackoffRemainingSec = _backoffRemainingSec;
            m.LastExitSummary = _lastExitSummary;
            m.StatusMessage = _statusMessage;
            m.CurrentLogFile = _currentLogFile;
            m.LastHealth = _lastHealth;
            m.AutoRestartEnabled = _config.AutoRestart;
            m.HealthRestartEnabled = _config.HealthRestartEnabled;
            return m;
        }

        private void EmitMetrics()
        {
            Action<SupervisorMetrics> handler = MetricsChanged;
            if (handler == null) return;
            SupervisorMetrics snapshot;
            lock (_lock)
            {
                snapshot = BuildMetricsLocked();
            }
            try { handler(snapshot); } catch { }
        }

        private void AppendLog(LogLevel level, string message)
        {
            LogEntry entry;
            lock (_lock)
            {
                entry = AppendLogLocked(level, message);
            }
            Action<LogEntry> handler = LogReceived;
            if (handler != null && entry != null)
            {
                try { handler(entry); } catch { }
            }
        }

        private LogEntry AppendLogLocked(LogLevel level, string message)
        {
            LogEntry entry = new LogEntry();
            entry.Timestamp = DateTime.Now;
            entry.Level = level;
            entry.Message = message ?? string.Empty;

            _logRing.Enqueue(entry);
            while (_logRing.Count > MaxMemoryLogLines)
            {
                _logRing.Dequeue();
            }

            if (_logWriter != null)
            {
                try
                {
                    _logWriter.WriteLine(string.Format("[{0}] {1}", entry.Timestamp.ToString("yyyy-MM-dd HH:mm:ss"), entry.Message));
                }
                catch { }
            }
            return entry;
        }

        private void WritePidFile(string profile, int pid)
        {
            try
            {
                string dir = GetControlDir(profile);
                if (!Directory.Exists(dir)) Directory.CreateDirectory(dir);
                File.WriteAllText(Path.Combine(dir, "service.pid"), pid.ToString() + Environment.NewLine, Encoding.ASCII);
            }
            catch { }
        }

        private void TryDeletePidFile(string profile)
        {
            try
            {
                string p = Path.Combine(GetControlDir(profile), "service.pid");
                if (File.Exists(p)) File.Delete(p);
            }
            catch { }
        }

        private void TryWriteManualStopMarker(string profile)
        {
            try
            {
                string dir = GetControlDir(profile);
                if (!Directory.Exists(dir)) Directory.CreateDirectory(dir);
                File.WriteAllText(Path.Combine(dir, "manually-stopped"), DateTime.Now.ToString("o") + Environment.NewLine, Encoding.ASCII);
            }
            catch { }
        }

        private void TryClearManualStopMarker(string profile)
        {
            try
            {
                string p = Path.Combine(GetControlDir(profile), "manually-stopped");
                if (File.Exists(p)) File.Delete(p);
            }
            catch { }
        }

        private static void PruneOldLogs(string artifactsDir, string profile)
        {
            try
            {
                string prefix = "dsh-ops-superagent-" + profile + "-";
                string[] files = Directory.GetFiles(artifactsDir, prefix + "*.log");
                if (files.Length <= KeepLogs) return;
                Array.Sort(files, delegate(string a, string b)
                {
                    return File.GetLastWriteTimeUtc(a).CompareTo(File.GetLastWriteTimeUtc(b));
                });
                int removeCount = files.Length - KeepLogs;
                for (int i = 0; i < removeCount; i++)
                {
                    try { File.Delete(files[i]); } catch { }
                }
            }
            catch { }
        }

        private static void SafeCloseWriter(StreamWriter writer)
        {
            if (writer == null) return;
            try { writer.Flush(); } catch { }
            try { writer.Dispose(); } catch { }
        }

        private static int SafeGetPid(Process proc)
        {
            try { return proc.Id; } catch { return 0; }
        }

        private static void TryKillProcessTree(Process proc)
        {
            if (proc == null) return;
            int pid = SafeGetPid(proc);
            try
            {
                if (proc.HasExited) return;
            }
            catch
            {
                return;
            }

            // Use taskkill /T /F directly (no cmd window) so grandchild workers are cleaned up too
            if (pid > 0)
            {
                try
                {
                    ProcessStartInfo tk = new ProcessStartInfo();
                    tk.FileName = Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.System), "taskkill.exe");
                    tk.Arguments = "/T /F /PID " + pid;
                    tk.UseShellExecute = false;
                    tk.CreateNoWindow = true;
                    using (Process killer = Process.Start(tk))
                    {
                        if (killer != null) killer.WaitForExit(3000);
                    }
                }
                catch { }
            }

            try
            {
                if (!proc.HasExited) proc.Kill();
            }
            catch { }
        }

        public static string BuildWindowsArgumentString(List<string> args)
        {
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < args.Count; i++)
            {
                if (i > 0) sb.Append(' ');
                sb.Append(QuoteWindowsArg(args[i]));
            }
            return sb.ToString();
        }

        private static string QuoteWindowsArg(string arg)
        {
            if (string.IsNullOrEmpty(arg)) return "\"\"";
            bool needsQuotes = false;
            for (int i = 0; i < arg.Length; i++)
            {
                char c = arg[i];
                if (char.IsWhiteSpace(c) || c == '"')
                {
                    needsQuotes = true;
                    break;
                }
            }
            if (!needsQuotes) return arg;

            StringBuilder sb = new StringBuilder();
            sb.Append('"');
            int backslashes = 0;
            for (int i = 0; i < arg.Length; i++)
            {
                char c = arg[i];
                if (c == '\\')
                {
                    backslashes++;
                }
                else if (c == '"')
                {
                    sb.Append('\\', backslashes * 2 + 1);
                    sb.Append('"');
                    backslashes = 0;
                }
                else
                {
                    if (backslashes > 0)
                    {
                        sb.Append('\\', backslashes);
                        backslashes = 0;
                    }
                    sb.Append(c);
                }
            }
            if (backslashes > 0) sb.Append('\\', backslashes * 2);
            sb.Append('"');
            return sb.ToString();
        }

        public static string FindExecutableInPath(string[] names)
        {
            List<string> dirs = new List<string>();
            string pathEnv = Environment.GetEnvironmentVariable("PATH") ?? string.Empty;
            string[] split = pathEnv.Split(new char[] { ';' }, StringSplitOptions.RemoveEmptyEntries);
            for (int i = 0; i < split.Length; i++)
            {
                string d = split[i].Trim().Trim('"');
                if (!string.IsNullOrEmpty(d)) dirs.Add(d);
            }

            // Common Windows global npm / pnpm / Node locations (in case launched from Explorer with minimal PATH)
            string appData = Environment.GetFolderPath(Environment.SpecialFolder.ApplicationData);
            string localAppData = Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData);
            string userProfile = Environment.GetFolderPath(Environment.SpecialFolder.UserProfile);
            string progFiles = Environment.GetFolderPath(Environment.SpecialFolder.ProgramFiles);
            string[] extraDirs = new string[]
            {
                Path.Combine(appData, "npm"),
                Path.Combine(localAppData, "pnpm"),
                Path.Combine(userProfile, ".local", "bin"),
                Path.Combine(progFiles, "nodejs")
            };
            for (int i = 0; i < extraDirs.Length; i++)
            {
                if (!string.IsNullOrEmpty(extraDirs[i]) && Directory.Exists(extraDirs[i]))
                {
                    dirs.Add(extraDirs[i]);
                }
            }

            foreach (string dir in dirs)
            {
                foreach (string name in names)
                {
                    try
                    {
                        string full = Path.Combine(dir, name);
                        if (File.Exists(full)) return full;
                    }
                    catch { }
                }
            }
            return null;
        }

        public static DshLaunchSpec ResolveDshLaunchSpec(string customPath)
        {
            string candidate = null;
            if (!string.IsNullOrWhiteSpace(customPath) && File.Exists(customPath))
            {
                candidate = customPath.Trim();
            }
            else
            {
                candidate = FindExecutableInPath(new string[] { "dsh.exe", "dsh.cmd", "dsh.ps1", "dsh.bat" });
            }
            if (string.IsNullOrEmpty(candidate)) return null;

            string ext = Path.GetExtension(candidate).ToLowerInvariant();
            if (ext == ".exe")
            {
                DshLaunchSpec nativeSpec = new DshLaunchSpec();
                nativeSpec.FilePath = candidate;
                nativeSpec.OriginalCommand = candidate;
                nativeSpec.ResolvedFromShim = false;
                return nativeSpec;
            }

            if (ext == ".cmd" || ext == ".bat" || ext == ".ps1")
            {
                string shimDir = Path.GetDirectoryName(candidate) ?? string.Empty;
                string content = string.Empty;
                try { content = File.ReadAllText(candidate, Encoding.UTF8); } catch { }

                Match m = Regex.Match(
                    content,
                    @"(?:%~?dp0[\\/]|%dp0%[\\/]?|\$basedir[\\/])([^""'\r\n]+?\.(?:cjs|mjs|js))",
                    RegexOptions.IgnoreCase);
                if (m.Success)
                {
                    string rel = m.Groups[1].Value.Replace('/', '\\');
                    string targetJs = Path.GetFullPath(Path.Combine(shimDir, rel));
                    string nodeExe = FindExecutableInPath(new string[] { "node.exe" });
                    if (File.Exists(targetJs) && !string.IsNullOrEmpty(nodeExe))
                    {
                        DshLaunchSpec nodeSpec = new DshLaunchSpec();
                        nodeSpec.FilePath = nodeExe;
                        nodeSpec.PrefixArgs.Add(targetJs);
                        nodeSpec.ResolvedFromShim = true;
                        nodeSpec.OriginalCommand = candidate;
                        return nodeSpec;
                    }
                }
            }

            if (ext == ".js" || ext == ".mjs" || ext == ".cjs")
            {
                string nodeExe = FindExecutableInPath(new string[] { "node.exe" });
                if (!string.IsNullOrEmpty(nodeExe))
                {
                    DshLaunchSpec jsSpec = new DshLaunchSpec();
                    jsSpec.FilePath = nodeExe;
                    jsSpec.PrefixArgs.Add(candidate);
                    jsSpec.ResolvedFromShim = true;
                    jsSpec.OriginalCommand = candidate;
                    return jsSpec;
                }
            }

            return null;
        }

        public static OrchestratorSnapshot ProbeOrchestratorState(string baseUrl)
        {
            string endpoint = baseUrl.TrimEnd('/') + "/orchestrator/api/state";
            try
            {
                HttpWebRequest req = (HttpWebRequest)WebRequest.Create(endpoint);
                req.Method = "GET";
                req.Proxy = null;
                req.Timeout = 2500;
                req.ReadWriteTimeout = 2500;
                req.Headers["x-orchestrator-request"] = "1";

                using (HttpWebResponse resp = (HttpWebResponse)req.GetResponse())
                using (Stream stream = resp.GetResponseStream())
                using (StreamReader reader = new StreamReader(stream, Encoding.UTF8))
                {
                    string body = reader.ReadToEnd();
                    if (string.IsNullOrWhiteSpace(body)) return null;

                    JavaScriptSerializer js = new JavaScriptSerializer();
                    Dictionary<string, object> root = js.DeserializeObject(body) as Dictionary<string, object>;
                    if (root == null) return null;

                    OrchestratorSnapshot snap = new OrchestratorSnapshot();
                    snap.Reachable = true;

                    object healthObj;
                    if (root.TryGetValue("health", out healthObj) && healthObj is Dictionary<string, object>)
                    {
                        Dictionary<string, object> healthMap = (Dictionary<string, object>)healthObj;
                        foreach (KeyValuePair<string, object> kv in healthMap)
                        {
                            Dictionary<string, object> entry = kv.Value as Dictionary<string, object>;
                            if (entry == null) continue;
                            object stObj;
                            object dtObj;
                            string st = (entry.TryGetValue("state", out stObj) && stObj != null) ? stObj.ToString() : string.Empty;
                            string dt = (entry.TryGetValue("detail", out dtObj) && dtObj != null) ? dtObj.ToString() : string.Empty;
                            snap.Health[kv.Key] = st;
                            if (string.Equals(st, "error", StringComparison.OrdinalIgnoreCase))
                            {
                                snap.Errors[kv.Key] = dt;
                            }
                        }
                    }

                    object setupObj;
                    if (root.TryGetValue("setup", out setupObj) && setupObj is Dictionary<string, object>)
                    {
                        Dictionary<string, object> setupMap = (Dictionary<string, object>)setupObj;
                        object probObj;
                        if (setupMap.TryGetValue("problem", out probObj) && probObj is Dictionary<string, object>)
                        {
                            Dictionary<string, object> probMap = (Dictionary<string, object>)probObj;
                            object codeObj;
                            object detailObj;
                            if (probMap.TryGetValue("code", out codeObj) && codeObj != null) snap.SetupCode = codeObj.ToString();
                            if (probMap.TryGetValue("detail", out detailObj) && detailObj != null) snap.SetupDetail = detailObj.ToString();
                        }
                    }
                    return snap;
                }
            }
            catch
            {
                return null;
            }
        }

        public void Dispose()
        {
            if (_disposed) return;
            Stop(false);
            _disposed = true;
            _jobObject.Dispose();
        }

        /// <summary>
        /// Deterministic headless self-test invoked by automated test suites (--self-test).
        /// Verifies direct node.exe shim unwrapping (no cmd.exe), crash auto-restart, health-freeze recovery, and clean stop.
        /// </summary>
        public static int RunSelfTest(string repoRoot, string[] args)
        {
            string outFile = null;
            string profile = "selftest";
            int port = 0;
            string customDsh = string.Empty;
            string freezeFlagFile = string.Empty;

            for (int i = 0; i < args.Length; i++)
            {
                if (args[i] == "--self-test-out" && i + 1 < args.Length) outFile = args[++i];
                else if (args[i] == "--profile" && i + 1 < args.Length) profile = args[++i];
                else if (args[i] == "--port" && i + 1 < args.Length) int.TryParse(args[++i], out port);
                else if (args[i] == "--dsh" && i + 1 < args.Length) customDsh = args[++i];
                else if (args[i] == "--freeze-flag" && i + 1 < args.Length) freezeFlagFile = args[++i];
            }

            Dictionary<string, object> report = new Dictionary<string, object>();
            report["ok"] = false;
            List<string> steps = new List<string>();
            report["steps"] = steps;

            try
            {
                DshLaunchSpec resolved = ResolveDshLaunchSpec(customDsh);
                if (resolved == null) throw new Exception("Failed to resolve dsh launch spec.");
                report["resolvedFile"] = Path.GetFileName(resolved.FilePath);
                report["resolvedFromShim"] = resolved.ResolvedFromShim;
                if (string.Equals(Path.GetFileName(resolved.FilePath), "cmd.exe", StringComparison.OrdinalIgnoreCase))
                {
                    throw new Exception("Must not wrap dsh in cmd.exe!");
                }
                steps.Add("shim_resolved_without_cmd");

                LauncherConfig cfg = new LauncherConfig();
                cfg.Profile = profile;
                cfg.Port = port;
                cfg.StateDir = Path.Combine(repoRoot, ".artifacts", "selftest-state");
                cfg.SkillsDir = Path.Combine(cfg.StateDir, "skills");
                cfg.CustomDshPath = customDsh;
                cfg.AutoRestart = true;
                cfg.BaseBackoffSec = 1;
                cfg.MaxBackoffSec = 2;
                cfg.MaxConsecutiveFailures = 5;
                cfg.StableResetSec = 60;
                cfg.HealthRestartEnabled = true;
                cfg.HealthPollSec = 1;
                cfg.StartupGraceSec = 3;
                cfg.HealthFailThreshold = 2;

                using (ProcessSupervisor sup = new ProcessSupervisor(repoRoot, cfg))
                {
                    if (!sup.Start(true)) throw new Exception("Initial Start() failed.");
                    int pid1 = WaitForState(sup, SupervisorState.Running, 10000);
                    report["pid1"] = pid1;
                    steps.Add("initial_running");

                    // 1) Simulate crash -> verify automatic restart recovers to a brand-new PID
                    try { Process.GetProcessById(pid1).Kill(); } catch { }
                    int pid2 = WaitForNewRunningPid(sup, pid1, 12000);
                    report["pid2"] = pid2;
                    report["restartsAfterCrash"] = sup.GetMetrics().TotalRestarts;
                    if (sup.GetMetrics().TotalRestarts < 1) throw new Exception("Expected TotalRestarts >= 1 after crash.");
                    steps.Add("crash_auto_restarted");

                    // 2) Simulate health-check freeze (if freezeFlagFile provided) -> verify watchdog auto-restarts hung process
                    if (!string.IsNullOrEmpty(freezeFlagFile))
                    {
                        File.WriteAllText(freezeFlagFile, "freeze", Encoding.ASCII);
                        int pid3 = WaitForNewRunningPid(sup, pid2, 16000);
                        report["pid3"] = pid3;
                        report["restartsAfterFreeze"] = sup.GetMetrics().TotalRestarts;
                        if (sup.GetMetrics().TotalRestarts < 2) throw new Exception("Expected TotalRestarts >= 2 after health freeze.");
                        steps.Add("health_freeze_auto_restarted");
                    }

                    // 3) Intentional stop -> verify process dies & does NOT auto-restart
                    int lastPid = sup.GetMetrics().CurrentPid;
                    sup.Stop(true);
                    Thread.Sleep(1500);
                    bool stillAlive = false;
                    try
                    {
                        Process p = Process.GetProcessById(lastPid);
                        stillAlive = !p.HasExited;
                    }
                    catch { }
                    if (stillAlive) throw new Exception("Child process still alive after Stop(true).");
                    if (sup.GetMetrics().State != SupervisorState.Stopped) throw new Exception("Supervisor did not stay Stopped.");
                    steps.Add("intentional_stop_clean");
                }

                report["ok"] = true;
                WriteReport(outFile, report);
                return 0;
            }
            catch (Exception ex)
            {
                report["error"] = ex.Message;
                WriteReport(outFile, report);
                return 1;
            }
        }

        private static int WaitForState(ProcessSupervisor sup, SupervisorState target, int timeoutMs)
        {
            DateTime deadline = DateTime.Now.AddMilliseconds(timeoutMs);
            while (DateTime.Now < deadline)
            {
                SupervisorMetrics m = sup.GetMetrics();
                if (m.State == target && m.CurrentPid > 0) return m.CurrentPid;
                Thread.Sleep(150);
            }
            throw new Exception("Timed out waiting for state " + target + ", current=" + sup.GetMetrics().State + " (" + sup.GetMetrics().StatusMessage + ")");
        }

        private static int WaitForNewRunningPid(ProcessSupervisor sup, int previousPid, int timeoutMs)
        {
            DateTime deadline = DateTime.Now.AddMilliseconds(timeoutMs);
            while (DateTime.Now < deadline)
            {
                SupervisorMetrics m = sup.GetMetrics();
                if (m.State == SupervisorState.Running && m.CurrentPid > 0 && m.CurrentPid != previousPid)
                {
                    return m.CurrentPid;
                }
                Thread.Sleep(200);
            }
            throw new Exception("Timed out waiting for new Running PID != " + previousPid + ", current=" + sup.GetMetrics().State + " pid=" + sup.GetMetrics().CurrentPid + " (" + sup.GetMetrics().StatusMessage + ")");
        }

        private static void WriteReport(string outFile, Dictionary<string, object> report)
        {
            if (string.IsNullOrEmpty(outFile)) return;
            JavaScriptSerializer js = new JavaScriptSerializer();
            File.WriteAllText(outFile, js.Serialize(report), new UTF8Encoding(false));
        }
    }
}
