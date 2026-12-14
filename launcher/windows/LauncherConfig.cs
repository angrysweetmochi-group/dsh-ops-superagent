using System;
using System.IO;
using System.Runtime.Serialization;
using System.Runtime.Serialization.Json;
using System.Text;
using System.Text.RegularExpressions;
using Microsoft.Win32;

namespace DshOpsLauncher
{
    [DataContract]
    public sealed class LauncherConfig
    {
        [DataMember(Order = 1)]
        public string Profile { get; set; }

        [DataMember(Order = 2)]
        public int Port { get; set; }

        [DataMember(Order = 3)]
        public string StateDir { get; set; }

        [DataMember(Order = 4)]
        public string SkillsDir { get; set; }

        [DataMember(Order = 5)]
        public string ExtraCaCertsPath { get; set; }

        [DataMember(Order = 6)]
        public string CustomDshPath { get; set; }

        [DataMember(Order = 7)]
        public bool AutoStartOnLaunch { get; set; }

        [DataMember(Order = 8)]
        public bool AutoRestart { get; set; }

        [DataMember(Order = 9)]
        public int BaseBackoffSec { get; set; }

        [DataMember(Order = 10)]
        public int MaxBackoffSec { get; set; }

        [DataMember(Order = 11)]
        public int MaxConsecutiveFailures { get; set; }

        [DataMember(Order = 12)]
        public int StableResetSec { get; set; }

        [DataMember(Order = 13)]
        public bool HealthRestartEnabled { get; set; }

        [DataMember(Order = 14)]
        public int HealthPollSec { get; set; }

        [DataMember(Order = 15)]
        public int StartupGraceSec { get; set; }

        [DataMember(Order = 16)]
        public int HealthFailThreshold { get; set; }

        [DataMember(Order = 17)]
        public bool MinimizeToTrayOnClose { get; set; }

        public LauncherConfig()
        {
            Profile = "ops-superagent";
            Port = 3082;
            StateDir = @"D:\dsh-ops-state";
            SkillsDir = @"D:\dsh-ops-state\skills";
            ExtraCaCertsPath = string.Empty;
            CustomDshPath = string.Empty;
            AutoStartOnLaunch = true;
            AutoRestart = true;
            BaseBackoffSec = 3;
            MaxBackoffSec = 60;
            MaxConsecutiveFailures = 8;
            StableResetSec = 60;
            HealthRestartEnabled = true;
            HealthPollSec = 5;
            StartupGraceSec = 30;
            HealthFailThreshold = 6;
            MinimizeToTrayOnClose = true;
        }

        public string GetBaseUrl()
        {
            return "http://127.0.0.1:" + Port;
        }

        public LauncherConfig Clone()
        {
            LauncherConfig copy = new LauncherConfig();
            copy.Profile = Profile;
            copy.Port = Port;
            copy.StateDir = StateDir;
            copy.SkillsDir = SkillsDir;
            copy.ExtraCaCertsPath = ExtraCaCertsPath;
            copy.CustomDshPath = CustomDshPath;
            copy.AutoStartOnLaunch = AutoStartOnLaunch;
            copy.AutoRestart = AutoRestart;
            copy.BaseBackoffSec = BaseBackoffSec;
            copy.MaxBackoffSec = MaxBackoffSec;
            copy.MaxConsecutiveFailures = MaxConsecutiveFailures;
            copy.StableResetSec = StableResetSec;
            copy.HealthRestartEnabled = HealthRestartEnabled;
            copy.HealthPollSec = HealthPollSec;
            copy.StartupGraceSec = StartupGraceSec;
            copy.HealthFailThreshold = HealthFailThreshold;
            copy.MinimizeToTrayOnClose = MinimizeToTrayOnClose;
            return copy;
        }

        public void Normalize()
        {
            if (string.IsNullOrWhiteSpace(Profile)) Profile = "ops-superagent";
            Profile = Profile.Trim();
            if (Port < 1 || Port > 65535) Port = 3082;
            if (string.IsNullOrWhiteSpace(StateDir)) StateDir = @"D:\dsh-ops-state";
            StateDir = StateDir.Trim();
            if (string.IsNullOrWhiteSpace(SkillsDir)) SkillsDir = Path.Combine(StateDir, "skills");
            SkillsDir = SkillsDir.Trim();
            ExtraCaCertsPath = (ExtraCaCertsPath ?? string.Empty).Trim();
            CustomDshPath = (CustomDshPath ?? string.Empty).Trim();
            if (BaseBackoffSec < 1) BaseBackoffSec = 1;
            if (MaxBackoffSec < BaseBackoffSec) MaxBackoffSec = BaseBackoffSec;
            if (MaxConsecutiveFailures < 0) MaxConsecutiveFailures = 0;
            if (StableResetSec < 5) StableResetSec = 5;
            if (HealthPollSec < 1) HealthPollSec = 1;
            if (StartupGraceSec < 3) StartupGraceSec = 3;
            if (HealthFailThreshold < 2) HealthFailThreshold = 2;
        }

        public string Validate()
        {
            if (string.IsNullOrWhiteSpace(Profile) || !Regex.IsMatch(Profile, @"^[A-Za-z0-9_][A-Za-z0-9_.-]*$"))
            {
                return "Profile 名称仅支持字母、数字、下划线、点或短横线，且需以字母/数字/下划线开头。";
            }
            if (Port < 1 || Port > 65535)
            {
                return "Web 面板端口必须在 1 ~ 65535 之间。";
            }
            if (string.IsNullOrWhiteSpace(StateDir) || !Path.IsPathRooted(StateDir))
            {
                return "状态目录 (stateDir) 必须是绝对路径（例如 D:\\dsh-ops-state）。";
            }
            if (string.IsNullOrWhiteSpace(SkillsDir) || !Path.IsPathRooted(SkillsDir))
            {
                return "外置 Skill 目录 (skillsDir) 必须是绝对路径（例如 D:\\dsh-ops-state\\skills）。";
            }
            if (!string.IsNullOrWhiteSpace(ExtraCaCertsPath) && !File.Exists(ExtraCaCertsPath))
            {
                return "指定的内网 CA 证书文件不存在：" + ExtraCaCertsPath;
            }
            if (!string.IsNullOrWhiteSpace(CustomDshPath) && !File.Exists(CustomDshPath))
            {
                return "指定的 dsh 可执行文件路径不存在：" + CustomDshPath;
            }
            return null;
        }
    }

    public static class ConfigStore
    {
        public static string GetConfigPath(string repoRoot)
        {
            return Path.Combine(repoRoot, ".artifacts", "launcher-config.json");
        }

        public static LauncherConfig Load(string repoRoot)
        {
            string path = GetConfigPath(repoRoot);
            if (!File.Exists(path))
            {
                LauncherConfig defaults = new LauncherConfig();
                defaults.Normalize();
                return defaults;
            }
            try
            {
                byte[] raw = File.ReadAllBytes(path);
                DataContractJsonSerializer ser = new DataContractJsonSerializer(typeof(LauncherConfig));
                using (MemoryStream ms = new MemoryStream(raw))
                {
                    LauncherConfig loaded = ser.ReadObject(ms) as LauncherConfig;
                    if (loaded == null) loaded = new LauncherConfig();
                    loaded.Normalize();
                    return loaded;
                }
            }
            catch
            {
                LauncherConfig fallback = new LauncherConfig();
                fallback.Normalize();
                return fallback;
            }
        }

        public static void Save(string repoRoot, LauncherConfig cfg)
        {
            cfg.Normalize();
            string path = GetConfigPath(repoRoot);
            string dir = Path.GetDirectoryName(path);
            if (!string.IsNullOrEmpty(dir) && !Directory.Exists(dir))
            {
                Directory.CreateDirectory(dir);
            }
            string tmpPath = path + ".tmp";
            DataContractJsonSerializer ser = new DataContractJsonSerializer(typeof(LauncherConfig));
            using (MemoryStream ms = new MemoryStream())
            {
                ser.WriteObject(ms, cfg);
                File.WriteAllBytes(tmpPath, ms.ToArray());
            }
            if (File.Exists(path))
            {
                File.Delete(path);
            }
            File.Move(tmpPath, path);
        }
    }

    public static class ProfileInstaller
    {
        public static string GetProfilePatchPath(string profile)
        {
            string userProfile = Environment.GetFolderPath(Environment.SpecialFolder.UserProfile);
            return Path.Combine(userProfile, ".dsh", "profiles", profile, "cordis.patch.yml");
        }

        public static string EscapeYamlSingle(string value)
        {
            return (value ?? string.Empty).Replace("'", "''");
        }

        public static string InstallProfile(string repoRoot, LauncherConfig cfg, bool overwrite)
        {
            cfg.Normalize();
            if (!Directory.Exists(cfg.StateDir)) Directory.CreateDirectory(cfg.StateDir);
            if (!Directory.Exists(cfg.SkillsDir)) Directory.CreateDirectory(cfg.SkillsDir);

            string patchPath = GetProfilePatchPath(cfg.Profile);
            string patchDir = Path.GetDirectoryName(patchPath);
            if (!string.IsNullOrEmpty(patchDir) && !Directory.Exists(patchDir))
            {
                Directory.CreateDirectory(patchDir);
            }

            if (File.Exists(patchPath) && !overwrite)
            {
                return patchPath;
            }

            StringBuilder sb = new StringBuilder();
            sb.AppendLine("# Generated by DshOpsLauncher (dsh-ops-superagent)");
            sb.AppendLine("webserver:");
            sb.AppendLine("  host: 127.0.0.1");
            sb.AppendLine("  port: " + cfg.Port);
            sb.AppendLine("plugins:");
            sb.AppendLine("  '" + EscapeYamlSingle(repoRoot) + "':");
            sb.AppendLine("    stateDir: '" + EscapeYamlSingle(cfg.StateDir) + "'");
            sb.AppendLine("    skillsDir: '" + EscapeYamlSingle(cfg.SkillsDir) + "'");
            sb.AppendLine("    autoStart: true");

            File.WriteAllText(patchPath, sb.ToString(), new UTF8Encoding(false));
            return patchPath;
        }
    }

    public static class WindowsIntegration
    {
        private const string RunRegPath = @"Software\Microsoft\Windows\CurrentVersion\Run";
        private const string RunValueName = "DshOpsSuperagentLauncher";

        public static bool IsAutoStartEnabled()
        {
            try
            {
                using (RegistryKey key = Registry.CurrentUser.OpenSubKey(RunRegPath, false))
                {
                    if (key == null) return false;
                    object val = key.GetValue(RunValueName);
                    return val != null && !string.IsNullOrWhiteSpace(val.ToString());
                }
            }
            catch
            {
                return false;
            }
        }

        public static void SetAutoStart(bool enabled, string launcherEntryPath)
        {
            using (RegistryKey key = Registry.CurrentUser.OpenSubKey(RunRegPath, true))
            {
                if (key == null) return;
                if (!enabled)
                {
                    if (key.GetValue(RunValueName) != null)
                    {
                        key.DeleteValue(RunValueName, false);
                    }
                    return;
                }
                string ext = Path.GetExtension(launcherEntryPath);
                string command;
                if (string.Equals(ext, ".vbs", StringComparison.OrdinalIgnoreCase))
                {
                    command = "wscript.exe \"" + launcherEntryPath + "\"";
                }
                else
                {
                    command = "\"" + launcherEntryPath + "\"";
                }
                key.SetValue(RunValueName, command, RegistryValueKind.String);
            }
        }

        public static string CreateDesktopShortcut(string repoRoot, string entryPath)
        {
            string desktop = Environment.GetFolderPath(Environment.SpecialFolder.DesktopDirectory);
            string shortcutPath = Path.Combine(desktop, "DSH 工单智能体启动器.lnk");
            Type shellType = Type.GetTypeFromProgID("WScript.Shell");
            if (shellType == null)
            {
                throw new InvalidOperationException("系统缺少 WScript.Shell 组件，无法自动创建桌面快捷方式。");
            }
            object shell = Activator.CreateInstance(shellType);
            object shortcut = shellType.InvokeMember(
                "CreateShortcut",
                System.Reflection.BindingFlags.InvokeMethod,
                null,
                shell,
                new object[] { shortcutPath }
            );
            Type scType = shortcut.GetType();
            string ext = Path.GetExtension(entryPath);
            if (string.Equals(ext, ".vbs", StringComparison.OrdinalIgnoreCase))
            {
                string wscript = Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.System), "wscript.exe");
                scType.InvokeMember("TargetPath", System.Reflection.BindingFlags.SetProperty, null, shortcut, new object[] { wscript });
                scType.InvokeMember("Arguments", System.Reflection.BindingFlags.SetProperty, null, shortcut, new object[] { "\"" + entryPath + "\"" });
                scType.InvokeMember("IconLocation", System.Reflection.BindingFlags.SetProperty, null, shortcut, new object[] { Environment.GetCommandLineArgs()[0] + ",0" });
            }
            else
            {
                scType.InvokeMember("TargetPath", System.Reflection.BindingFlags.SetProperty, null, shortcut, new object[] { entryPath });
            }
            scType.InvokeMember("WorkingDirectory", System.Reflection.BindingFlags.SetProperty, null, shortcut, new object[] { repoRoot });
            scType.InvokeMember("Description", System.Reflection.BindingFlags.SetProperty, null, shortcut, new object[] { "DSH 工单智能体前台启动器（自动重启与生命周期管理）" });
            scType.InvokeMember("Save", System.Reflection.BindingFlags.InvokeMethod, null, shortcut, null);
            return shortcutPath;
        }
    }
}
