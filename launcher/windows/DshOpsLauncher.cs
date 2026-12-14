using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Drawing;
using System.Drawing.Drawing2D;
using System.IO;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Windows.Forms;

namespace DshOpsLauncher
{
    internal static class NativeWin32
    {
        public const int HWND_BROADCAST = 0xffff;
        public static readonly int WM_SHOWME = RegisterWindowMessage("DSH_OPS_SUPERAGENT_LAUNCHER_SHOWME");

        [DllImport("user32.dll")]
        public static extern bool SetProcessDPIAware();

        [DllImport("user32.dll", CharSet = CharSet.Unicode)]
        public static extern int RegisterWindowMessage(string message);

        [DllImport("user32.dll")]
        public static extern bool PostMessage(IntPtr hwnd, int msg, IntPtr wparam, IntPtr lparam);

        [DllImport("user32.dll")]
        public static extern bool SetForegroundWindow(IntPtr hWnd);

        [DllImport("user32.dll")]
        public static extern bool DestroyIcon(IntPtr handle);
    }

    internal static class Program
    {
        [STAThread]
        private static int Main(string[] args)
        {
            string repoRoot = ResolveRepoRoot(args);

            // Automated verification mode (--self-test) for Vitest / CI without GUI window
            for (int i = 0; i < args.Length; i++)
            {
                if (string.Equals(args[i], "--self-test", StringComparison.OrdinalIgnoreCase))
                {
                    return ProcessSupervisor.RunSelfTest(repoRoot, args);
                }
            }

            try { NativeWin32.SetProcessDPIAware(); } catch { }
            Application.EnableVisualStyles();
            Application.SetCompatibleTextRenderingDefault(false);

            string mutexName = "Local\\DshOpsSuperagentLauncher_" + ComputeShortHash(repoRoot.ToLowerInvariant());
            bool createdNew;
            using (Mutex singleInstance = new Mutex(true, mutexName, out createdNew))
            {
                if (!createdNew)
                {
                    NativeWin32.PostMessage((IntPtr)NativeWin32.HWND_BROADCAST, NativeWin32.WM_SHOWME, IntPtr.Zero, IntPtr.Zero);
                    return 0;
                }

                string entryPath = ResolveLauncherEntryPath(repoRoot);
                using (LauncherMainForm form = new LauncherMainForm(repoRoot, entryPath))
                {
                    Application.Run(form);
                }
            }
            return 0;
        }

        private static string ResolveRepoRoot(string[] args)
        {
            for (int i = 0; i < args.Length - 1; i++)
            {
                if (string.Equals(args[i], "--repo-root", StringComparison.OrdinalIgnoreCase))
                {
                    string p = args[i + 1];
                    if (!string.IsNullOrWhiteSpace(p) && Directory.Exists(p))
                    {
                        return Path.GetFullPath(p);
                    }
                }
            }

            string exeDir = AppDomain.CurrentDomain.BaseDirectory;
            DirectoryInfo cur = new DirectoryInfo(exeDir);
            for (int depth = 0; depth < 6 && cur != null; depth++)
            {
                if (File.Exists(Path.Combine(cur.FullName, "package.json"))
                    && Directory.Exists(Path.Combine(cur.FullName, "launcher")))
                {
                    return cur.FullName;
                }
                cur = cur.Parent;
            }
            return Path.GetFullPath(exeDir.TrimEnd('\\', '/'));
        }

        private static string ResolveLauncherEntryPath(string repoRoot)
        {
            string vbs = Path.Combine(repoRoot, "DSH工单启动器.vbs");
            if (File.Exists(vbs)) return vbs;
            return Application.ExecutablePath;
        }

        private static string ComputeShortHash(string input)
        {
            using (SHA256 sha = SHA256.Create())
            {
                byte[] bytes = sha.ComputeHash(Encoding.UTF8.GetBytes(input));
                StringBuilder sb = new StringBuilder(16);
                for (int i = 0; i < 8; i++) sb.Append(bytes[i].ToString("x2"));
                return sb.ToString();
            }
        }
    }

    internal sealed class LauncherMainForm : Form
    {
        // Color palette (modern dark slate)
        private static readonly Color BgRoot = Color.FromArgb(15, 23, 42);       // #0F172A
        private static readonly Color BgCard = Color.FromArgb(30, 41, 59);       // #1E293B
        private static readonly Color BgInput = Color.FromArgb(15, 23, 42);      // #0F172A
        private static readonly Color BgConsole = Color.FromArgb(9, 14, 26);     // #090E1A
        private static readonly Color BorderSubtle = Color.FromArgb(51, 65, 85); // #334155
        private static readonly Color TextPrimary = Color.FromArgb(248, 250, 252);
        private static readonly Color TextMuted = Color.FromArgb(148, 163, 184);
        private static readonly Color AccentGreen = Color.FromArgb(16, 185, 129);
        private static readonly Color AccentBlue = Color.FromArgb(59, 130, 246);
        private static readonly Color AccentAmber = Color.FromArgb(245, 158, 11);
        private static readonly Color AccentOrange = Color.FromArgb(249, 115, 22);
        private static readonly Color AccentRed = Color.FromArgb(239, 68, 68);
        private static readonly Color AccentPurple = Color.FromArgb(168, 85, 247);
        private static readonly Color AccentSlate = Color.FromArgb(100, 116, 139);

        private readonly string _repoRoot;
        private readonly string _entryPath;
        private readonly ProcessSupervisor _supervisor;
        private LauncherConfig _config;
        private SupervisorMetrics _latestMetrics;
        private readonly List<LogEntry> _uiLogs = new List<LogEntry>();

        private bool _allowClose;
        private bool _trayHintShown;
        private bool _buildingPlugin;
        private bool _suppressUiEvents;
        private Icon _currentDynamicIcon;

        // Top controls
        private Label _lblStatusBadge;
        private Label _lblSubtitle;
        private Button _btnStart;
        private Button _btnRestart;
        private Button _btnStop;
        private Button _btnOpenWeb;

        // Metric cards
        private Label _valPid;
        private Label _subPid;
        private Label _valUptime;
        private Label _subUptime;
        private Label _valRestarts;
        private Label _subRestarts;
        private Label _valHealth;
        private Label _subHealth;

        // Alert banner
        private Panel _alertBanner;
        private Label _lblAlertText;
        private Button _btnAlertPrimary;
        private Button _btnAlertSecondary;

        // Tab 1: Monitor & logs
        private CheckBox _chkQuickAutoRestart;
        private CheckBox _chkQuickHealthRestart;
        private CheckBox _chkAutoScroll;
        private TextBox _txtLogFilter;
        private RichTextBox _rtbLogs;

        // Tab 2: Config & lifecycle
        private TextBox _txtProfile;
        private NumericUpDown _numPort;
        private TextBox _txtStateDir;
        private TextBox _txtSkillsDir;
        private TextBox _txtCaCert;
        private TextBox _txtCustomDsh;
        private CheckBox _chkAutoStartOnLaunch;
        private CheckBox _chkAutoRestart;
        private NumericUpDown _numBaseBackoff;
        private NumericUpDown _numMaxBackoff;
        private NumericUpDown _numMaxFailures;
        private NumericUpDown _numStableReset;
        private CheckBox _chkHealthRestart;
        private NumericUpDown _numHealthPoll;
        private NumericUpDown _numStartupGrace;
        private NumericUpDown _numHealthThreshold;
        private CheckBox _chkMinimizeToTray;
        private CheckBox _chkWinStartup;
        private Button _btnBuildPlugin;

        // Tray & timers
        private NotifyIcon _trayIcon;
        private ToolStripMenuItem _trayItemStatus;
        private System.Windows.Forms.Timer _uiTickTimer;

        public LauncherMainForm(string repoRoot, string entryPath)
        {
            _repoRoot = repoRoot;
            _entryPath = entryPath;
            _config = ConfigStore.Load(repoRoot);
            _supervisor = new ProcessSupervisor(repoRoot, _config);
            _latestMetrics = _supervisor.GetMetrics();

            Text = "DSH 工单智能体前台启动器 · dsh-ops-superagent";
            StartPosition = FormStartPosition.CenterScreen;
            MinimumSize = new Size(980, 680);
            Size = new Size(1120, 760);
            BackColor = BgRoot;
            ForeColor = TextPrimary;
            Font = new Font("Microsoft YaHei UI", 9.5f, FontStyle.Regular);
            DoubleBuffered = true;

            BuildUi();
            BuildTrayIcon();
            ApplyConfigToForm();
            UpdateIconForState(SupervisorState.Stopped);

            _supervisor.MetricsChanged += OnSupervisorMetricsChanged;
            _supervisor.LogReceived += OnSupervisorLogReceived;

            _uiTickTimer = new System.Windows.Forms.Timer();
            _uiTickTimer.Interval = 1000;
            _uiTickTimer.Tick += delegate(object s, EventArgs e) { UpdateUptimeLabel(); };
            _uiTickTimer.Start();

            Shown += OnFormShown;
            FormClosing += OnFormClosing;
        }

        protected override void WndProc(ref Message m)
        {
            if (m.Msg == NativeWin32.WM_SHOWME)
            {
                RestoreFromTray();
            }
            base.WndProc(ref m);
        }

        private void BuildUi()
        {
            // Main vertical layout
            TableLayoutPanel root = new TableLayoutPanel();
            root.Dock = DockStyle.Fill;
            root.ColumnCount = 1;
            root.RowCount = 4;
            root.Padding = new Padding(16, 14, 16, 14);
            root.BackColor = BgRoot;
            root.RowStyles.Add(new RowStyle(SizeType.Absolute, 72f));   // Header
            root.RowStyles.Add(new RowStyle(SizeType.Absolute, 96f));   // Metric cards
            root.RowStyles.Add(new RowStyle(SizeType.AutoSize));        // Optional Alert Banner
            root.RowStyles.Add(new RowStyle(SizeType.Percent, 100f));   // Tabs
            Controls.Add(root);

            // 1) Header
            Panel header = new Panel();
            header.Dock = DockStyle.Fill;
            header.BackColor = BgCard;
            header.Padding = new Padding(16, 10, 16, 10);
            root.Controls.Add(header, 0, 0);

            FlowLayoutPanel leftHead = new FlowLayoutPanel();
            leftHead.Dock = DockStyle.Left;
            leftHead.AutoSize = true;
            leftHead.FlowDirection = FlowDirection.TopDown;
            leftHead.WrapContents = false;
            leftHead.BackColor = Color.Transparent;

            FlowLayoutPanel titleRow = new FlowLayoutPanel();
            titleRow.AutoSize = true;
            titleRow.FlowDirection = FlowDirection.LeftToRight;
            titleRow.WrapContents = false;
            titleRow.Margin = new Padding(0);

            Label lblTitle = new Label();
            lblTitle.Text = "DSH 工单智能体启动器";
            lblTitle.Font = new Font("Microsoft YaHei UI", 14f, FontStyle.Bold);
            lblTitle.ForeColor = TextPrimary;
            lblTitle.AutoSize = true;
            lblTitle.Margin = new Padding(0, 0, 12, 0);
            titleRow.Controls.Add(lblTitle);

            _lblStatusBadge = new Label();
            _lblStatusBadge.Text = "● 已停止";
            _lblStatusBadge.Font = new Font("Microsoft YaHei UI", 9.5f, FontStyle.Bold);
            _lblStatusBadge.ForeColor = Color.White;
            _lblStatusBadge.BackColor = AccentSlate;
            _lblStatusBadge.AutoSize = true;
            _lblStatusBadge.Padding = new Padding(10, 3, 10, 3);
            _lblStatusBadge.Margin = new Padding(0, 3, 0, 0);
            titleRow.Controls.Add(_lblStatusBadge);

            leftHead.Controls.Add(titleRow);

            _lblSubtitle = new Label();
            _lblSubtitle.Text = "工作目录: " + _repoRoot;
            _lblSubtitle.Font = new Font("Microsoft YaHei UI", 8.5f);
            _lblSubtitle.ForeColor = TextMuted;
            _lblSubtitle.AutoSize = true;
            _lblSubtitle.Margin = new Padding(0, 4, 0, 0);
            leftHead.Controls.Add(_lblSubtitle);

            header.Controls.Add(leftHead);

            FlowLayoutPanel rightBtns = new FlowLayoutPanel();
            rightBtns.Dock = DockStyle.Right;
            rightBtns.AutoSize = true;
            rightBtns.FlowDirection = FlowDirection.LeftToRight;
            rightBtns.WrapContents = false;
            rightBtns.Padding = new Padding(0, 8, 0, 0);

            _btnStart = CreateActionButton("▶ 启动", AccentGreen, Color.White, 92);
            _btnStart.Click += delegate(object s, EventArgs e) { StartServiceAsync(true); };

            _btnRestart = CreateActionButton("↻ 重启", AccentBlue, Color.White, 92);
            _btnRestart.Click += delegate(object s, EventArgs e) { RestartServiceAsync(); };

            _btnStop = CreateActionButton("■ 停止", AccentRed, Color.White, 92);
            _btnStop.Click += delegate(object s, EventArgs e) { StopServiceAsync(); };

            _btnOpenWeb = CreateActionButton("打开 Web 面板", Color.FromArgb(51, 65, 85), TextPrimary, 128);
            _btnOpenWeb.Click += delegate(object s, EventArgs e) { OpenWebPanel(); };

            rightBtns.Controls.Add(_btnStart);
            rightBtns.Controls.Add(_btnRestart);
            rightBtns.Controls.Add(_btnStop);
            rightBtns.Controls.Add(_btnOpenWeb);
            header.Controls.Add(rightBtns);

            // 2) Telemetry cards
            TableLayoutPanel cards = new TableLayoutPanel();
            cards.Dock = DockStyle.Fill;
            cards.ColumnCount = 4;
            cards.RowCount = 1;
            cards.Margin = new Padding(0, 10, 0, 6);
            for (int c = 0; c < 4; c++) cards.ColumnStyles.Add(new ColumnStyle(SizeType.Percent, 25f));
            root.Controls.Add(cards, 0, 1);

            cards.Controls.Add(BuildMetricCard("托管进程 (无 cmd 壳)", out _valPid, out _subPid), 0, 0);
            cards.Controls.Add(BuildMetricCard("连续运行时长", out _valUptime, out _subUptime), 1, 0);
            cards.Controls.Add(BuildMetricCard("自动重启看门狗", out _valRestarts, out _subRestarts), 2, 0);
            cards.Controls.Add(BuildMetricCard("运行态与组件健康", out _valHealth, out _subHealth), 3, 0);

            // 3) Alert / Action banner (hidden by default)
            _alertBanner = new Panel();
            _alertBanner.Dock = DockStyle.Fill;
            _alertBanner.Height = 44;
            _alertBanner.BackColor = Color.FromArgb(69, 26, 3);
            _alertBanner.Padding = new Padding(12, 6, 12, 6);
            _alertBanner.Margin = new Padding(0, 0, 0, 8);
            _alertBanner.Visible = false;

            _lblAlertText = new Label();
            _lblAlertText.Dock = DockStyle.Fill;
            _lblAlertText.ForeColor = Color.FromArgb(254, 243, 199);
            _lblAlertText.TextAlign = ContentAlignment.MiddleLeft;
            _lblAlertText.Font = new Font("Microsoft YaHei UI", 9.5f, FontStyle.Bold);

            FlowLayoutPanel alertActions = new FlowLayoutPanel();
            alertActions.Dock = DockStyle.Right;
            alertActions.AutoSize = true;
            alertActions.FlowDirection = FlowDirection.LeftToRight;
            alertActions.WrapContents = false;

            _btnAlertPrimary = CreateActionButton("立即重启", AccentAmber, Color.Black, 110);
            _btnAlertPrimary.Height = 30;
            _btnAlertSecondary = CreateActionButton("取消倒计时", Color.FromArgb(71, 85, 105), TextPrimary, 104);
            _btnAlertSecondary.Height = 30;
            alertActions.Controls.Add(_btnAlertPrimary);
            alertActions.Controls.Add(_btnAlertSecondary);

            _alertBanner.Controls.Add(_lblAlertText);
            _alertBanner.Controls.Add(alertActions);
            root.Controls.Add(_alertBanner, 0, 2);

            // 4) Main Tabs
            TabControl tabs = new TabControl();
            tabs.Dock = DockStyle.Fill;
            tabs.Margin = new Padding(0, 4, 0, 0);
            tabs.Font = new Font("Microsoft YaHei UI", 9.5f);

            TabPage tabMonitor = new TabPage("运行监控与实时日志");
            tabMonitor.BackColor = BgCard;
            tabMonitor.ForeColor = TextPrimary;
            tabMonitor.Padding = new Padding(12);
            BuildMonitorTab(tabMonitor);

            TabPage tabConfig = new TabPage("配置与生命周期管理");
            tabConfig.BackColor = BgCard;
            tabConfig.ForeColor = TextPrimary;
            tabConfig.Padding = new Padding(14);
            BuildConfigTab(tabConfig);

            tabs.TabPages.Add(tabMonitor);
            tabs.TabPages.Add(tabConfig);
            root.Controls.Add(tabs, 0, 3);
        }

        private Panel BuildMetricCard(string title, out Label valueLbl, out Label subLbl)
        {
            Panel p = new Panel();
            p.Dock = DockStyle.Fill;
            p.BackColor = BgCard;
            p.Margin = new Padding(0, 0, 10, 0);
            p.Padding = new Padding(14, 10, 14, 10);

            Label lblTitle = new Label();
            lblTitle.Text = title;
            lblTitle.ForeColor = TextMuted;
            lblTitle.Font = new Font("Microsoft YaHei UI", 8.5f);
            lblTitle.Dock = DockStyle.Top;
            lblTitle.Height = 18;

            valueLbl = new Label();
            valueLbl.Text = "—";
            valueLbl.ForeColor = TextPrimary;
            valueLbl.Font = new Font("Microsoft YaHei UI", 13f, FontStyle.Bold);
            valueLbl.Dock = DockStyle.Top;
            valueLbl.Height = 28;

            subLbl = new Label();
            subLbl.Text = string.Empty;
            subLbl.ForeColor = TextMuted;
            subLbl.Font = new Font("Microsoft YaHei UI", 8.2f);
            subLbl.Dock = DockStyle.Fill;

            p.Controls.Add(subLbl);
            p.Controls.Add(valueLbl);
            p.Controls.Add(lblTitle);
            return p;
        }

        private void BuildMonitorTab(TabPage page)
        {
            TableLayoutPanel layout = new TableLayoutPanel();
            layout.Dock = DockStyle.Fill;
            layout.ColumnCount = 1;
            layout.RowCount = 2;
            layout.RowStyles.Add(new RowStyle(SizeType.Absolute, 40f));
            layout.RowStyles.Add(new RowStyle(SizeType.Percent, 100f));
            page.Controls.Add(layout);

            Panel toolbar = new Panel();
            toolbar.Dock = DockStyle.Fill;
            toolbar.BackColor = BgCard;
            layout.Controls.Add(toolbar, 0, 0);

            FlowLayoutPanel leftToggles = new FlowLayoutPanel();
            leftToggles.Dock = DockStyle.Left;
            leftToggles.AutoSize = true;
            leftToggles.FlowDirection = FlowDirection.LeftToRight;
            leftToggles.WrapContents = false;
            leftToggles.Padding = new Padding(0, 6, 0, 0);

            _chkQuickAutoRestart = new CheckBox();
            _chkQuickAutoRestart.Text = "崩溃自动重启";
            _chkQuickAutoRestart.AutoSize = true;
            _chkQuickAutoRestart.ForeColor = TextPrimary;
            _chkQuickAutoRestart.Margin = new Padding(0, 2, 14, 0);
            _chkQuickAutoRestart.CheckedChanged += delegate(object s, EventArgs e)
            {
                if (_suppressUiEvents) return;
                _suppressUiEvents = true;
                try
                {
                    _config.AutoRestart = _chkQuickAutoRestart.Checked;
                    _chkAutoRestart.Checked = _config.AutoRestart;
                    _supervisor.SetAutoRestart(_config.AutoRestart);
                    SafeSaveConfig();
                }
                finally
                {
                    _suppressUiEvents = false;
                }
            };

            _chkQuickHealthRestart = new CheckBox();
            _chkQuickHealthRestart.Text = "失联自动重启";
            _chkQuickHealthRestart.AutoSize = true;
            _chkQuickHealthRestart.ForeColor = TextPrimary;
            _chkQuickHealthRestart.Margin = new Padding(0, 2, 14, 0);
            _chkQuickHealthRestart.CheckedChanged += delegate(object s, EventArgs e)
            {
                if (_suppressUiEvents) return;
                _suppressUiEvents = true;
                try
                {
                    _config.HealthRestartEnabled = _chkQuickHealthRestart.Checked;
                    _chkHealthRestart.Checked = _config.HealthRestartEnabled;
                    _supervisor.SetHealthRestart(_config.HealthRestartEnabled);
                    SafeSaveConfig();
                }
                finally
                {
                    _suppressUiEvents = false;
                }
            };

            _chkAutoScroll = new CheckBox();
            _chkAutoScroll.Text = "自动滚动";
            _chkAutoScroll.Checked = true;
            _chkAutoScroll.AutoSize = true;
            _chkAutoScroll.ForeColor = TextPrimary;
            _chkAutoScroll.Margin = new Padding(0, 2, 12, 0);

            Label lblFilter = new Label();
            lblFilter.Text = "筛选:";
            lblFilter.ForeColor = TextMuted;
            lblFilter.AutoSize = true;
            lblFilter.Margin = new Padding(0, 4, 4, 0);

            _txtLogFilter = new TextBox();
            _txtLogFilter.Width = 150;
            _txtLogFilter.BackColor = BgInput;
            _txtLogFilter.ForeColor = TextPrimary;
            _txtLogFilter.BorderStyle = BorderStyle.FixedSingle;
            _txtLogFilter.TextChanged += delegate(object s, EventArgs e) { RerenderFilteredLogs(); };

            leftToggles.Controls.Add(_chkQuickAutoRestart);
            leftToggles.Controls.Add(_chkQuickHealthRestart);
            leftToggles.Controls.Add(_chkAutoScroll);
            leftToggles.Controls.Add(lblFilter);
            leftToggles.Controls.Add(_txtLogFilter);
            toolbar.Controls.Add(leftToggles);

            FlowLayoutPanel rightTools = new FlowLayoutPanel();
            rightTools.Dock = DockStyle.Right;
            rightTools.AutoSize = true;
            rightTools.FlowDirection = FlowDirection.LeftToRight;
            rightTools.WrapContents = false;
            rightTools.Padding = new Padding(0, 3, 0, 0);

            Button btnClear = CreateSmallButton("清空视图");
            btnClear.Click += delegate(object s, EventArgs e)
            {
                _uiLogs.Clear();
                _rtbLogs.Clear();
            };

            Button btnOpenLog = CreateSmallButton("打开日志文件");
            btnOpenLog.Click += delegate(object s, EventArgs e) { OpenCurrentLogOrDir(); };

            Button btnOpenState = CreateSmallButton("数据目录");
            btnOpenState.Click += delegate(object s, EventArgs e) { OpenFolder(_config.StateDir); };

            Button btnOpenSkills = CreateSmallButton("Skill 目录");
            btnOpenSkills.Click += delegate(object s, EventArgs e) { OpenFolder(_config.SkillsDir); };

            rightTools.Controls.Add(btnClear);
            rightTools.Controls.Add(btnOpenLog);
            rightTools.Controls.Add(btnOpenState);
            rightTools.Controls.Add(btnOpenSkills);
            toolbar.Controls.Add(rightTools);

            _rtbLogs = new RichTextBox();
            _rtbLogs.Dock = DockStyle.Fill;
            _rtbLogs.ReadOnly = true;
            _rtbLogs.BackColor = BgConsole;
            _rtbLogs.ForeColor = Color.FromArgb(226, 232, 240);
            _rtbLogs.BorderStyle = BorderStyle.FixedSingle;
            _rtbLogs.Font = new Font("Consolas", 9.5f);
            _rtbLogs.WordWrap = false;
            _rtbLogs.ScrollBars = RichTextBoxScrollBars.Both;
            layout.Controls.Add(_rtbLogs, 0, 1);
        }

        private void BuildConfigTab(TabPage page)
        {
            Panel scrollHost = new Panel();
            scrollHost.Dock = DockStyle.Fill;
            scrollHost.AutoScroll = true;
            scrollHost.BackColor = BgCard;
            page.Controls.Add(scrollHost);

            TableLayoutPanel grid = new TableLayoutPanel();
            grid.Dock = DockStyle.Top;
            grid.AutoSize = true;
            grid.ColumnCount = 3;
            grid.Padding = new Padding(4, 4, 14, 14);
            grid.ColumnStyles.Add(new ColumnStyle(SizeType.Absolute, 210f));
            grid.ColumnStyles.Add(new ColumnStyle(SizeType.Percent, 100f));
            grid.ColumnStyles.Add(new ColumnStyle(SizeType.Absolute, 96f));
            scrollHost.Controls.Add(grid);

            int row = 0;
            AddSectionHeader(grid, ref row, "1. 基础运行参数");
            _txtProfile = AddTextRow(grid, ref row, "DSH Profile 名称", false, null);
            _numPort = AddNumericRow(grid, ref row, "Web 面板本地端口", 1, 65535);
            _txtStateDir = AddTextRow(grid, ref row, "状态根目录 (stateDir)", true, delegate { BrowseFolder(_txtStateDir); });
            _txtSkillsDir = AddTextRow(grid, ref row, "共享外置 Skill 目录 (skillsDir)", true, delegate { BrowseFolder(_txtSkillsDir); });
            _txtCaCert = AddTextRow(grid, ref row, "内网 CA 证书 (可选)", true, delegate { BrowseFile(_txtCaCert, "证书文件 (*.pem;*.crt;*.cer)|*.pem;*.crt;*.cer|所有文件 (*.*)|*.*"); });
            _txtCustomDsh = AddTextRow(grid, ref row, "自定义 dsh 路径 (留空自动查)", true, delegate { BrowseFile(_txtCustomDsh, "dsh 可执行/脚本 (dsh.exe;dsh.cmd;dsh.ps1;*.js)|dsh.exe;dsh.cmd;dsh.ps1;*.js|所有文件 (*.*)|*.*"); });

            AddSectionHeader(grid, ref row, "2. 自动重启与健康守护策略");
            _chkAutoStartOnLaunch = AddCheckboxRow(grid, ref row, "启动器打开时自动启动服务");
            _chkAutoRestart = AddCheckboxRow(grid, ref row, "进程异常退出时自动退避重启");
            _numBaseBackoff = AddNumericRow(grid, ref row, "初始退避等待 (秒)", 1, 300);
            _numMaxBackoff = AddNumericRow(grid, ref row, "最大退避间隔 (秒)", 1, 600);
            _numMaxFailures = AddNumericRow(grid, ref row, "最大连续异常熔断次数 (0=不限)", 0, 100);
            _numStableReset = AddNumericRow(grid, ref row, "稳定运行重置计数时长 (秒)", 5, 3600);
            _chkHealthRestart = AddCheckboxRow(grid, ref row, "健康检查连续失联自动重启僵死进程");
            _numHealthPoll = AddNumericRow(grid, ref row, "健康检查轮询周期 (秒)", 1, 120);
            _numStartupGrace = AddNumericRow(grid, ref row, "启动初始化宽限时长 (秒)", 3, 300);
            _numHealthThreshold = AddNumericRow(grid, ref row, "健康检查连续失败重启阈值 (次)", 2, 50);

            AddSectionHeader(grid, ref row, "3. Windows 桌面集成与一键维护");
            _chkMinimizeToTray = AddCheckboxRow(grid, ref row, "点击窗口关闭 (×) 时最小化到系统托盘后台守护");
            _chkWinStartup = AddCheckboxRow(grid, ref row, "Windows 登录时自动运行本启动器 (当前用户)");

            FlowLayoutPanel actions = new FlowLayoutPanel();
            actions.AutoSize = true;
            actions.FlowDirection = FlowDirection.LeftToRight;
            actions.WrapContents = true;
            actions.Margin = new Padding(0, 14, 0, 8);

            Button btnSave = CreateActionButton("保存配置", AccentBlue, Color.White, 106);
            btnSave.Click += delegate(object s, EventArgs e) { SaveFormConfig(false); };

            Button btnSaveRestart = CreateActionButton("保存并重启", AccentGreen, Color.White, 118);
            btnSaveRestart.Click += delegate(object s, EventArgs e) { SaveFormConfig(true); };

            Button btnInitProfile = CreateActionButton("初始化 DSH Profile", Color.FromArgb(71, 85, 105), TextPrimary, 160);
            btnInitProfile.Click += delegate(object s, EventArgs e) { HandleInstallProfile(); };

            _btnBuildPlugin = CreateActionButton("构建插件 (pnpm build)", Color.FromArgb(71, 85, 105), TextPrimary, 174);
            _btnBuildPlugin.Click += delegate(object s, EventArgs e) { HandleBuildPlugin(); };

            Button btnShortcut = CreateActionButton("创建桌面快捷方式", Color.FromArgb(71, 85, 105), TextPrimary, 148);
            btnShortcut.Click += delegate(object s, EventArgs e) { HandleCreateDesktopShortcut(); };

            actions.Controls.Add(btnSave);
            actions.Controls.Add(btnSaveRestart);
            actions.Controls.Add(btnInitProfile);
            actions.Controls.Add(_btnBuildPlugin);
            actions.Controls.Add(btnShortcut);

            grid.RowStyles.Add(new RowStyle(SizeType.AutoSize));
            grid.Controls.Add(actions, 0, row);
            grid.SetColumnSpan(actions, 3);
        }

        private void AddSectionHeader(TableLayoutPanel grid, ref int row, string title)
        {
            Label lbl = new Label();
            lbl.Text = title;
            lbl.Font = new Font("Microsoft YaHei UI", 10f, FontStyle.Bold);
            lbl.ForeColor = AccentBlue;
            lbl.AutoSize = true;
            lbl.Margin = new Padding(0, row == 0 ? 2 : 14, 0, 6);
            grid.RowStyles.Add(new RowStyle(SizeType.AutoSize));
            grid.Controls.Add(lbl, 0, row);
            grid.SetColumnSpan(lbl, 3);
            row++;
        }

        private TextBox AddTextRow(TableLayoutPanel grid, ref int row, string label, bool withBrowse, Action onBrowse)
        {
            Label lbl = new Label();
            lbl.Text = label;
            lbl.ForeColor = TextPrimary;
            lbl.AutoSize = true;
            lbl.Anchor = AnchorStyles.Left;
            lbl.Margin = new Padding(0, 6, 8, 6);

            TextBox tb = new TextBox();
            tb.Dock = DockStyle.Fill;
            tb.BackColor = BgInput;
            tb.ForeColor = TextPrimary;
            tb.BorderStyle = BorderStyle.FixedSingle;
            tb.Margin = new Padding(0, 4, 8, 4);

            grid.RowStyles.Add(new RowStyle(SizeType.Absolute, 32f));
            grid.Controls.Add(lbl, 0, row);
            grid.Controls.Add(tb, 1, row);

            if (withBrowse && onBrowse != null)
            {
                Button btn = CreateSmallButton("浏览...");
                btn.Dock = DockStyle.Fill;
                btn.Margin = new Padding(0, 3, 0, 3);
                btn.Click += delegate(object s, EventArgs e) { onBrowse(); };
                grid.Controls.Add(btn, 2, row);
            }
            else
            {
                grid.SetColumnSpan(tb, 2);
            }

            row++;
            return tb;
        }

        private NumericUpDown AddNumericRow(TableLayoutPanel grid, ref int row, string label, int min, int max)
        {
            Label lbl = new Label();
            lbl.Text = label;
            lbl.ForeColor = TextPrimary;
            lbl.AutoSize = true;
            lbl.Anchor = AnchorStyles.Left;
            lbl.Margin = new Padding(0, 6, 8, 6);

            NumericUpDown num = new NumericUpDown();
            num.Minimum = min;
            num.Maximum = max;
            num.Width = 140;
            num.BackColor = BgInput;
            num.ForeColor = TextPrimary;
            num.BorderStyle = BorderStyle.FixedSingle;
            num.Margin = new Padding(0, 4, 8, 4);

            grid.RowStyles.Add(new RowStyle(SizeType.Absolute, 32f));
            grid.Controls.Add(lbl, 0, row);
            grid.Controls.Add(num, 1, row);
            row++;
            return num;
        }

        private CheckBox AddCheckboxRow(TableLayoutPanel grid, ref int row, string text)
        {
            CheckBox cb = new CheckBox();
            cb.Text = text;
            cb.ForeColor = TextPrimary;
            cb.AutoSize = true;
            cb.Margin = new Padding(0, 5, 0, 5);

            grid.RowStyles.Add(new RowStyle(SizeType.AutoSize));
            grid.Controls.Add(cb, 1, row);
            grid.SetColumnSpan(cb, 2);
            row++;
            return cb;
        }

        private static Button CreateActionButton(string text, Color bg, Color fg, int width)
        {
            Button btn = new Button();
            btn.Text = text;
            btn.Width = width;
            btn.Height = 34;
            btn.FlatStyle = FlatStyle.Flat;
            btn.FlatAppearance.BorderSize = 0;
            btn.BackColor = bg;
            btn.ForeColor = fg;
            btn.Font = new Font("Microsoft YaHei UI", 9.2f, FontStyle.Bold);
            btn.Cursor = Cursors.Hand;
            btn.Margin = new Padding(6, 0, 0, 0);
            return btn;
        }

        private static Button CreateSmallButton(string text)
        {
            Button btn = new Button();
            btn.Text = text;
            btn.AutoSize = true;
            btn.Height = 28;
            btn.FlatStyle = FlatStyle.Flat;
            btn.FlatAppearance.BorderColor = BorderSubtle;
            btn.FlatAppearance.BorderSize = 1;
            btn.BackColor = Color.FromArgb(51, 65, 85);
            btn.ForeColor = TextPrimary;
            btn.Font = new Font("Microsoft YaHei UI", 8.5f);
            btn.Cursor = Cursors.Hand;
            btn.Padding = new Padding(6, 0, 6, 0);
            btn.Margin = new Padding(4, 0, 0, 0);
            return btn;
        }

        private void BuildTrayIcon()
        {
            ContextMenuStrip menu = new ContextMenuStrip();
            _trayItemStatus = new ToolStripMenuItem("状态: 已停止");
            _trayItemStatus.Enabled = false;
            menu.Items.Add(_trayItemStatus);
            menu.Items.Add(new ToolStripSeparator());
            menu.Items.Add("显示主窗口", null, delegate { RestoreFromTray(); });
            menu.Items.Add("打开 Web 面板", null, delegate { OpenWebPanel(); });
            menu.Items.Add(new ToolStripSeparator());
            menu.Items.Add("启动服务", null, delegate { StartServiceAsync(true); });
            menu.Items.Add("重启服务", null, delegate { RestartServiceAsync(); });
            menu.Items.Add("停止服务", null, delegate { StopServiceAsync(); });
            menu.Items.Add(new ToolStripSeparator());
            menu.Items.Add("退出启动器（并停止服务）", null, delegate { ExitCompletely(); });

            _trayIcon = new NotifyIcon();
            _trayIcon.Text = "DSH 工单智能体启动器";
            _trayIcon.ContextMenuStrip = menu;
            _trayIcon.Visible = true;
            _trayIcon.DoubleClick += delegate { RestoreFromTray(); };
        }

        private void ApplyConfigToForm()
        {
            _suppressUiEvents = true;
            try
            {
                _txtProfile.Text = _config.Profile;
                _numPort.Value = Math.Max(1, Math.Min(65535, _config.Port));
                _txtStateDir.Text = _config.StateDir;
                _txtSkillsDir.Text = _config.SkillsDir;
                _txtCaCert.Text = _config.ExtraCaCertsPath;
                _txtCustomDsh.Text = _config.CustomDshPath;
                _chkAutoStartOnLaunch.Checked = _config.AutoStartOnLaunch;
                _chkAutoRestart.Checked = _config.AutoRestart;
                _chkQuickAutoRestart.Checked = _config.AutoRestart;
                _numBaseBackoff.Value = ClampNum(_numBaseBackoff, _config.BaseBackoffSec);
                _numMaxBackoff.Value = ClampNum(_numMaxBackoff, _config.MaxBackoffSec);
                _numMaxFailures.Value = ClampNum(_numMaxFailures, _config.MaxConsecutiveFailures);
                _numStableReset.Value = ClampNum(_numStableReset, _config.StableResetSec);
                _chkHealthRestart.Checked = _config.HealthRestartEnabled;
                _chkQuickHealthRestart.Checked = _config.HealthRestartEnabled;
                _numHealthPoll.Value = ClampNum(_numHealthPoll, _config.HealthPollSec);
                _numStartupGrace.Value = ClampNum(_numStartupGrace, _config.StartupGraceSec);
                _numHealthThreshold.Value = ClampNum(_numHealthThreshold, _config.HealthFailThreshold);
                _chkMinimizeToTray.Checked = _config.MinimizeToTrayOnClose;
                _chkWinStartup.Checked = WindowsIntegration.IsAutoStartEnabled();
            }
            finally
            {
                _suppressUiEvents = false;
            }
        }

        private static decimal ClampNum(NumericUpDown ctrl, int val)
        {
            if (val < ctrl.Minimum) return ctrl.Minimum;
            if (val > ctrl.Maximum) return ctrl.Maximum;
            return val;
        }

        private LauncherConfig ReadConfigFromForm()
        {
            LauncherConfig next = new LauncherConfig();
            next.Profile = _txtProfile.Text.Trim();
            next.Port = (int)_numPort.Value;
            next.StateDir = _txtStateDir.Text.Trim();
            next.SkillsDir = _txtSkillsDir.Text.Trim();
            next.ExtraCaCertsPath = _txtCaCert.Text.Trim();
            next.CustomDshPath = _txtCustomDsh.Text.Trim();
            next.AutoStartOnLaunch = _chkAutoStartOnLaunch.Checked;
            next.AutoRestart = _chkAutoRestart.Checked;
            next.BaseBackoffSec = (int)_numBaseBackoff.Value;
            next.MaxBackoffSec = (int)_numMaxBackoff.Value;
            next.MaxConsecutiveFailures = (int)_numMaxFailures.Value;
            next.StableResetSec = (int)_numStableReset.Value;
            next.HealthRestartEnabled = _chkHealthRestart.Checked;
            next.HealthPollSec = (int)_numHealthPoll.Value;
            next.StartupGraceSec = (int)_numStartupGrace.Value;
            next.HealthFailThreshold = (int)_numHealthThreshold.Value;
            next.MinimizeToTrayOnClose = _chkMinimizeToTray.Checked;
            return next;
        }

        private void SaveFormConfig(bool restartAfterSave)
        {
            LauncherConfig next = ReadConfigFromForm();
            string err = next.Validate();
            if (err != null)
            {
                MessageBox.Show(this, err, "配置校验未通过", MessageBoxButtons.OK, MessageBoxIcon.Warning);
                return;
            }
            next.Normalize();
            _config = next;
            SafeSaveConfig();
            _supervisor.UpdateConfig(_config);
            _suppressUiEvents = true;
            try
            {
                _chkQuickAutoRestart.Checked = _config.AutoRestart;
                _chkQuickHealthRestart.Checked = _config.HealthRestartEnabled;
            }
            finally
            {
                _suppressUiEvents = false;
            }

            try
            {
                WindowsIntegration.SetAutoStart(_chkWinStartup.Checked, _entryPath);
            }
            catch (Exception ex)
            {
                MessageBox.Show(this, "设置开机自启失败：" + ex.Message, "提示", MessageBoxButtons.OK, MessageBoxIcon.Warning);
            }

            AppendLocalInfo("[UI] 配置已保存至 " + ConfigStore.GetConfigPath(_repoRoot));
            if (restartAfterSave)
            {
                RestartServiceAsync();
            }
            else
            {
                MessageBox.Show(this, "配置已保存。若修改了 Profile、端口或目录，请点击「重启」或「初始化 DSH Profile」生效。", "保存成功", MessageBoxButtons.OK, MessageBoxIcon.Information);
            }
        }

        private void SafeSaveConfig()
        {
            try { ConfigStore.Save(_repoRoot, _config); } catch { }
        }

        private void OnFormShown(object sender, EventArgs e)
        {
            AppendLocalInfo("[UI] DSH 工单智能体前台启动器已就绪。工作目录: " + _repoRoot);

            string libIndex = Path.Combine(_repoRoot, "lib", "index.js");
            if (!File.Exists(libIndex))
            {
                AppendLocalWarn("[UI] 检测到尚未构建插件产物 lib\\index.js，请到「配置与生命周期管理」点击「构建插件 (pnpm build)」。");
            }

            string patchPath = ProfileInstaller.GetProfilePatchPath(_config.Profile);
            if (!File.Exists(patchPath))
            {
                try
                {
                    ProfileInstaller.InstallProfile(_repoRoot, _config, false);
                    AppendLocalInfo("[UI] 已自动初始化 DSH Profile 配置: " + patchPath);
                }
                catch (Exception ex)
                {
                    AppendLocalWarn("[UI] 自动初始化 Profile 失败: " + ex.Message);
                }
            }

            RenderMetrics(_supervisor.GetMetrics());

            if (_config.AutoStartOnLaunch)
            {
                StartServiceAsync(true);
            }
        }

        private void OnFormClosing(object sender, FormClosingEventArgs e)
        {
            if (!_allowClose && e.CloseReason == CloseReason.UserClosing && _config.MinimizeToTrayOnClose)
            {
                e.Cancel = true;
                Hide();
                if (!_trayHintShown && _trayIcon != null)
                {
                    _trayHintShown = true;
                    _trayIcon.ShowBalloonTip(2500, "DSH 工单智能体启动器", "已最小化到系统托盘继续守护服务。右键托盘图标可完全退出。", ToolTipIcon.Info);
                }
                return;
            }

            if (_uiTickTimer != null) _uiTickTimer.Stop();
            try { _supervisor.Dispose(); } catch { }
            if (_trayIcon != null)
            {
                _trayIcon.Visible = false;
                _trayIcon.Dispose();
                _trayIcon = null;
            }
            if (_currentDynamicIcon != null)
            {
                try { _currentDynamicIcon.Dispose(); } catch { }
                _currentDynamicIcon = null;
            }
        }

        private void ExitCompletely()
        {
            DialogResult res = MessageBox.Show(
                this,
                "确定要退出启动器并停止托管的 DSH 工单服务吗？",
                "确认退出",
                MessageBoxButtons.YesNo,
                MessageBoxIcon.Question);
            if (res != DialogResult.Yes) return;
            _allowClose = true;
            Close();
        }

        private void RestoreFromTray()
        {
            if (!Visible) Show();
            if (WindowState == FormWindowState.Minimized) WindowState = FormWindowState.Normal;
            Activate();
            NativeWin32.SetForegroundWindow(Handle);
        }

        private void StartServiceAsync(bool resetFailures)
        {
            ThreadPool.QueueUserWorkItem(delegate { _supervisor.Start(resetFailures); });
        }

        private void StopServiceAsync()
        {
            ThreadPool.QueueUserWorkItem(delegate { _supervisor.Stop(true); });
        }

        private void RestartServiceAsync()
        {
            ThreadPool.QueueUserWorkItem(delegate { _supervisor.Restart(); });
        }

        private void OpenWebPanel()
        {
            string url = _config.GetBaseUrl();
            try
            {
                Process.Start(new ProcessStartInfo(url) { UseShellExecute = true });
            }
            catch (Exception ex)
            {
                MessageBox.Show(this, "无法打开浏览器：" + ex.Message + "\n地址：" + url, "打开失败", MessageBoxButtons.OK, MessageBoxIcon.Warning);
            }
        }

        private void OpenFolder(string path)
        {
            try
            {
                if (!Directory.Exists(path)) Directory.CreateDirectory(path);
                Process.Start(new ProcessStartInfo("explorer.exe", "\"" + path + "\"") { UseShellExecute = true });
            }
            catch (Exception ex)
            {
                MessageBox.Show(this, "无法打开目录：" + ex.Message, "提示", MessageBoxButtons.OK, MessageBoxIcon.Warning);
            }
        }

        private void OpenCurrentLogOrDir()
        {
            string logFile = _latestMetrics != null ? _latestMetrics.CurrentLogFile : string.Empty;
            if (!string.IsNullOrEmpty(logFile) && File.Exists(logFile))
            {
                try
                {
                    Process.Start(new ProcessStartInfo(logFile) { UseShellExecute = true });
                    return;
                }
                catch { }
            }
            OpenFolder(_supervisor.GetArtifactsDir());
        }

        private void BrowseFolder(TextBox target)
        {
            using (FolderBrowserDialog dlg = new FolderBrowserDialog())
            {
                if (Directory.Exists(target.Text)) dlg.SelectedPath = target.Text;
                if (dlg.ShowDialog(this) == DialogResult.OK)
                {
                    target.Text = dlg.SelectedPath;
                }
            }
        }

        private void BrowseFile(TextBox target, string filter)
        {
            using (OpenFileDialog dlg = new OpenFileDialog())
            {
                dlg.Filter = filter;
                if (File.Exists(target.Text)) dlg.FileName = target.Text;
                if (dlg.ShowDialog(this) == DialogResult.OK)
                {
                    target.Text = dlg.FileName;
                }
            }
        }

        private void HandleInstallProfile()
        {
            LauncherConfig candidate = ReadConfigFromForm();
            string err = candidate.Validate();
            if (err != null)
            {
                MessageBox.Show(this, err, "配置校验未通过", MessageBoxButtons.OK, MessageBoxIcon.Warning);
                return;
            }
            string patchPath = ProfileInstaller.GetProfilePatchPath(candidate.Profile);
            bool overwrite = true;
            if (File.Exists(patchPath))
            {
                DialogResult ans = MessageBox.Show(
                    this,
                    "Profile 配置已存在：\n" + patchPath + "\n\n是否覆盖写入最新配置？",
                    "覆盖确认",
                    MessageBoxButtons.YesNo,
                    MessageBoxIcon.Question);
                overwrite = (ans == DialogResult.Yes);
                if (!overwrite) return;
            }
            try
            {
                string written = ProfileInstaller.InstallProfile(_repoRoot, candidate, overwrite);
                _config = candidate;
                SafeSaveConfig();
                _supervisor.UpdateConfig(_config);
                AppendLocalInfo("[UI] 已写入 DSH Profile 配置: " + written);
                MessageBox.Show(this, "DSH Profile 已初始化：\n" + written, "初始化成功", MessageBoxButtons.OK, MessageBoxIcon.Information);
            }
            catch (Exception ex)
            {
                MessageBox.Show(this, "初始化失败：" + ex.Message, "错误", MessageBoxButtons.OK, MessageBoxIcon.Error);
            }
        }

        private void HandleBuildPlugin()
        {
            if (_buildingPlugin) return;
            _buildingPlugin = true;
            _btnBuildPlugin.Enabled = false;
            _btnBuildPlugin.Text = "正在构建...";
            AppendLocalInfo("[Build] 正在后台执行 corepack pnpm build（无 cmd 窗口）...");

            ThreadPool.QueueUserWorkItem(delegate
            {
                string errMsg = null;
                int code = -1;
                try
                {
                    string nodeExe = ProcessSupervisor.FindExecutableInPath(new string[] { "node.exe" });
                    if (string.IsNullOrEmpty(nodeExe)) throw new Exception("未找到 node.exe，请先安装 Node.js >= 22.19。");

                    string corepackCmd = ProcessSupervisor.FindExecutableInPath(new string[] { "corepack.cmd", "corepack.exe" });
                    DshLaunchSpec buildSpec = null;
                    if (!string.IsNullOrEmpty(corepackCmd))
                    {
                        buildSpec = ProcessSupervisor.ResolveDshLaunchSpec(corepackCmd);
                    }

                    ProcessStartInfo psi = new ProcessStartInfo();
                    if (buildSpec != null)
                    {
                        psi.FileName = buildSpec.FilePath;
                        List<string> args = new List<string>(buildSpec.PrefixArgs);
                        args.Add("pnpm");
                        args.Add("build");
                        psi.Arguments = ProcessSupervisor.BuildWindowsArgumentString(args);
                    }
                    else
                    {
                        string pnpmCmd = ProcessSupervisor.FindExecutableInPath(new string[] { "pnpm.cmd", "pnpm.exe" });
                        DshLaunchSpec pnpmSpec = !string.IsNullOrEmpty(pnpmCmd) ? ProcessSupervisor.ResolveDshLaunchSpec(pnpmCmd) : null;
                        if (pnpmSpec == null) throw new Exception("未找到 corepack 或 pnpm，请确认 Node.js Corepack 已启用。");
                        psi.FileName = pnpmSpec.FilePath;
                        List<string> args = new List<string>(pnpmSpec.PrefixArgs);
                        args.Add("build");
                        psi.Arguments = ProcessSupervisor.BuildWindowsArgumentString(args);
                    }

                    psi.WorkingDirectory = _repoRoot;
                    psi.UseShellExecute = false;
                    psi.CreateNoWindow = true;
                    psi.RedirectStandardOutput = true;
                    psi.RedirectStandardError = true;
                    psi.StandardOutputEncoding = Encoding.UTF8;
                    psi.StandardErrorEncoding = Encoding.UTF8;

                    using (Process p = new Process())
                    {
                        p.StartInfo = psi;
                        p.OutputDataReceived += delegate(object s, DataReceivedEventArgs ev)
                        {
                            if (ev.Data != null) AppendUiLogThreadSafe(LogLevel.Stdout, "[build] " + ev.Data);
                        };
                        p.ErrorDataReceived += delegate(object s, DataReceivedEventArgs ev)
                        {
                            if (ev.Data != null) AppendUiLogThreadSafe(LogLevel.Warn, "[build] " + ev.Data);
                        };
                        p.Start();
                        p.BeginOutputReadLine();
                        p.BeginErrorReadLine();
                        p.WaitForExit();
                        code = p.ExitCode;
                    }
                }
                catch (Exception ex)
                {
                    errMsg = ex.Message;
                }

                SafeUiInvoke(delegate
                {
                    _buildingPlugin = false;
                    _btnBuildPlugin.Enabled = true;
                    _btnBuildPlugin.Text = "构建插件 (pnpm build)";
                    if (errMsg != null || code != 0)
                    {
                        string msg = errMsg ?? ("构建失败，退出码: " + code);
                        AppendLocalWarn("[Build] " + msg);
                        MessageBox.Show(this, msg, "构建失败", MessageBoxButtons.OK, MessageBoxIcon.Error);
                    }
                    else
                    {
                        AppendLocalInfo("[Build] 插件构建成功（lib/ 已更新）。");
                        MessageBox.Show(this, "插件构建完成，若服务正在运行可点击「重启」加载新产物。", "构建成功", MessageBoxButtons.OK, MessageBoxIcon.Information);
                    }
                });
            });
        }

        private void HandleCreateDesktopShortcut()
        {
            try
            {
                string sc = WindowsIntegration.CreateDesktopShortcut(_repoRoot, _entryPath);
                AppendLocalInfo("[UI] 已创建桌面快捷方式: " + sc);
                MessageBox.Show(this, "已在桌面创建快捷方式：\n" + sc, "创建成功", MessageBoxButtons.OK, MessageBoxIcon.Information);
            }
            catch (Exception ex)
            {
                MessageBox.Show(this, "创建桌面快捷方式失败：" + ex.Message, "错误", MessageBoxButtons.OK, MessageBoxIcon.Error);
            }
        }

        private void OnSupervisorMetricsChanged(SupervisorMetrics metrics)
        {
            SafeUiInvoke(delegate { RenderMetrics(metrics); });
        }

        private void OnSupervisorLogReceived(LogEntry entry)
        {
            SafeUiInvoke(delegate { AppendLogEntryUi(entry); });
        }

        private void AppendLocalInfo(string msg)
        {
            AppendUiLogThreadSafe(LogLevel.Info, msg);
        }

        private void AppendLocalWarn(string msg)
        {
            AppendUiLogThreadSafe(LogLevel.Warn, msg);
        }

        private void AppendUiLogThreadSafe(LogLevel level, string msg)
        {
            LogEntry entry = new LogEntry();
            entry.Timestamp = DateTime.Now;
            entry.Level = level;
            entry.Message = msg;
            SafeUiInvoke(delegate { AppendLogEntryUi(entry); });
        }

        private void SafeUiInvoke(Action action)
        {
            if (IsDisposed || !IsHandleCreated) return;
            try
            {
                if (InvokeRequired) BeginInvoke(action);
                else action();
            }
            catch { }
        }

        private void RenderMetrics(SupervisorMetrics m)
        {
            _latestMetrics = m;

            string badgeText;
            Color badgeColor;
            switch (m.State)
            {
                case SupervisorState.Running:
                    badgeText = "● 运行正常";
                    badgeColor = AccentGreen;
                    break;
                case SupervisorState.Starting:
                    badgeText = "● 启动中...";
                    badgeColor = AccentBlue;
                    break;
                case SupervisorState.WaitingSetup:
                    badgeText = "● 待完成 Web 配置";
                    badgeColor = AccentAmber;
                    break;
                case SupervisorState.Degraded:
                    badgeText = "● 组件/健康异常";
                    badgeColor = AccentOrange;
                    break;
                case SupervisorState.RestartBackoff:
                    badgeText = "● " + m.BackoffRemainingSec + "s 后自动重启";
                    badgeColor = AccentPurple;
                    break;
                case SupervisorState.Stopping:
                    badgeText = "● 正在停止...";
                    badgeColor = AccentSlate;
                    break;
                case SupervisorState.CircuitOpen:
                    badgeText = "● 崩溃熔断已停止";
                    badgeColor = AccentRed;
                    break;
                default:
                    badgeText = "● 已停止";
                    badgeColor = AccentSlate;
                    break;
            }

            _lblStatusBadge.Text = badgeText;
            _lblStatusBadge.BackColor = badgeColor;
            _lblSubtitle.Text = string.Format("Profile: {0}  |  Web: {1}  |  {2}", _config.Profile, _config.GetBaseUrl(), m.StatusMessage);

            bool alive = m.CurrentPid > 0;
            bool busy = (m.State == SupervisorState.Starting || m.State == SupervisorState.Stopping);
            _btnStart.Enabled = !alive && !busy;
            _btnStop.Enabled = alive || m.State == SupervisorState.RestartBackoff;
            _btnRestart.Enabled = !busy;

            // Card 1: PID
            _valPid.Text = alive ? ("PID " + m.CurrentPid) : "未运行";
            _subPid.Text = alive
                ? ("可执行: " + (string.IsNullOrEmpty(m.ProcessExecutable) ? "node.exe" : m.ProcessExecutable))
                : "点击「启动」直接拉起 Node 进程";

            // Card 2: Uptime
            UpdateUptimeLabel();

            // Card 3: Restarts
            _valRestarts.Text = string.Format("累计 {0} 次", m.TotalRestarts);
            string limitTxt = m.MaxConsecutiveFailures > 0 ? (m.ConsecutiveFailures + "/" + m.MaxConsecutiveFailures) : (m.ConsecutiveFailures + "/不限");
            _subRestarts.Text = string.Format("连续异常: {0}  ·  守护: {1}", limitTxt, m.AutoRestartEnabled ? "已开启" : "已关闭");

            // Card 4: Health
            if (m.LastHealth != null && m.LastHealth.Reachable)
            {
                string rt = m.LastHealth.Health.ContainsKey("runtime") ? m.LastHealth.Health["runtime"] : "unknown";
                int errCnt = m.LastHealth.Errors.Count;
                _valHealth.Text = "runtime: " + rt;
                if (m.LastHealth.HasSetupProblem())
                {
                    _subHealth.Text = "待配项: " + (m.LastHealth.SetupCode ?? "setup");
                }
                else if (errCnt > 0)
                {
                    _subHealth.Text = errCnt + " 个子组件报错，请查看状态栏/日志";
                }
                else
                {
                    _subHealth.Text = "全部已注册组件状态正常 (" + m.LastHealth.Health.Count + " 项)";
                }
            }
            else
            {
                _valHealth.Text = alive ? "探测中..." : "离线";
                _subHealth.Text = alive ? ("轮询 " + _config.GetBaseUrl() + "/orchestrator/api/state") : "服务未运行";
            }

            // Alert banner
            UpdateAlertBanner(m);

            // Tray tooltip & dynamic icon
            if (_trayIcon != null)
            {
                string tip = "DSH 工单启动器 - " + badgeText.Replace("● ", string.Empty);
                if (tip.Length > 63) tip = tip.Substring(0, 63);
                _trayIcon.Text = tip;
                if (_trayItemStatus != null) _trayItemStatus.Text = "状态: " + badgeText.Replace("● ", string.Empty);
            }
            UpdateIconForState(m.State);
        }

        private void UpdateAlertBanner(SupervisorMetrics m)
        {
            if (m.State == SupervisorState.WaitingSetup)
            {
                _alertBanner.Visible = true;
                _alertBanner.BackColor = Color.FromArgb(69, 45, 5);
                _lblAlertText.Text = "需要完成初始配置（例如填入 opsbot 令牌与大模型 API Key）：" + (m.LastHealth != null ? (m.LastHealth.SetupDetail ?? m.LastHealth.SetupCode) : string.Empty);
                _btnAlertPrimary.Text = "去 Web 面板配置";
                _btnAlertPrimary.Visible = true;
                RebindClick(_btnAlertPrimary, delegate { OpenWebPanel(); });
                _btnAlertSecondary.Visible = false;
            }
            else if (m.State == SupervisorState.RestartBackoff)
            {
                _alertBanner.Visible = true;
                _alertBanner.BackColor = Color.FromArgb(59, 22, 84);
                _lblAlertText.Text = m.StatusMessage;
                _btnAlertPrimary.Text = "立即重启";
                _btnAlertPrimary.Visible = true;
                RebindClick(_btnAlertPrimary, delegate
                {
                    ThreadPool.QueueUserWorkItem(delegate { _supervisor.TriggerRestartNow(); });
                });
                _btnAlertSecondary.Text = "取消自动重启";
                _btnAlertSecondary.Visible = true;
                RebindClick(_btnAlertSecondary, delegate { _supervisor.CancelBackoff(); });
            }
            else if (m.State == SupervisorState.CircuitOpen)
            {
                _alertBanner.Visible = true;
                _alertBanner.BackColor = Color.FromArgb(92, 18, 22);
                _lblAlertText.Text = m.StatusMessage;
                _btnAlertPrimary.Text = "重置并重启";
                _btnAlertPrimary.Visible = true;
                RebindClick(_btnAlertPrimary, delegate { RestartServiceAsync(); });
                _btnAlertSecondary.Text = "查看日志";
                _btnAlertSecondary.Visible = true;
                RebindClick(_btnAlertSecondary, delegate { OpenCurrentLogOrDir(); });
            }
            else
            {
                _alertBanner.Visible = false;
            }
        }

        private static void RebindClick(Button btn, EventHandler handler)
        {
            // Clean replacement using Tag to remember previous delegate
            EventHandler prev = btn.Tag as EventHandler;
            if (prev != null) btn.Click -= prev;
            btn.Tag = handler;
            btn.Click += handler;
        }

        private void UpdateUptimeLabel()
        {
            SupervisorMetrics m = _latestMetrics;
            if (m != null && m.StartedAt.HasValue && m.CurrentPid > 0)
            {
                TimeSpan span = DateTime.Now - m.StartedAt.Value;
                if (span.TotalDays >= 1)
                {
                    _valUptime.Text = string.Format("{0}d {1:D2}:{2:D2}:{3:D2}", (int)span.TotalDays, span.Hours, span.Minutes, span.Seconds);
                }
                else
                {
                    _valUptime.Text = string.Format("{0:D2}:{1:D2}:{2:D2}", span.Hours, span.Minutes, span.Seconds);
                }
                _subUptime.Text = "启动时间: " + m.StartedAt.Value.ToString("MM-dd HH:mm:ss");
            }
            else
            {
                _valUptime.Text = "00:00:00";
                _subUptime.Text = (m != null && !string.IsNullOrEmpty(m.LastExitSummary)) ? ("上次退出: " + m.LastExitSummary) : "尚未启动";
            }
        }

        private void AppendLogEntryUi(LogEntry entry)
        {
            _uiLogs.Add(entry);
            if (_uiLogs.Count > 2000)
            {
                _uiLogs.RemoveRange(0, _uiLogs.Count - 1600);
                RerenderFilteredLogs();
                return;
            }

            string filter = _txtLogFilter.Text.Trim();
            if (!string.IsNullOrEmpty(filter) && entry.Message.IndexOf(filter, StringComparison.OrdinalIgnoreCase) < 0)
            {
                return;
            }
            WriteFormattedLine(entry);
        }

        private void RerenderFilteredLogs()
        {
            string filter = _txtLogFilter.Text.Trim();
            _rtbLogs.SuspendLayout();
            _rtbLogs.Clear();
            for (int i = 0; i < _uiLogs.Count; i++)
            {
                LogEntry e = _uiLogs[i];
                if (string.IsNullOrEmpty(filter) || e.Message.IndexOf(filter, StringComparison.OrdinalIgnoreCase) >= 0)
                {
                    WriteFormattedLine(e);
                }
            }
            _rtbLogs.ResumeLayout();
        }

        private void WriteFormattedLine(LogEntry entry)
        {
            Color color;
            switch (entry.Level)
            {
                case LogLevel.Info:
                    color = Color.FromArgb(52, 211, 153);
                    break;
                case LogLevel.Warn:
                    color = Color.FromArgb(251, 191, 36);
                    break;
                case LogLevel.Error:
                    color = Color.FromArgb(248, 113, 113);
                    break;
                default:
                    color = Color.FromArgb(203, 213, 225);
                    break;
            }

            _rtbLogs.SelectionStart = _rtbLogs.TextLength;
            _rtbLogs.SelectionLength = 0;
            _rtbLogs.SelectionColor = Color.FromArgb(100, 116, 139);
            _rtbLogs.AppendText("[" + entry.Timestamp.ToString("HH:mm:ss") + "] ");
            _rtbLogs.SelectionColor = color;
            _rtbLogs.AppendText(entry.Message + Environment.NewLine);

            if (_chkAutoScroll.Checked)
            {
                _rtbLogs.SelectionStart = _rtbLogs.TextLength;
                _rtbLogs.ScrollToCaret();
            }
        }

        private void UpdateIconForState(SupervisorState state)
        {
            Color dotColor;
            switch (state)
            {
                case SupervisorState.Running:
                    dotColor = AccentGreen;
                    break;
                case SupervisorState.Starting:
                    dotColor = AccentBlue;
                    break;
                case SupervisorState.WaitingSetup:
                case SupervisorState.Degraded:
                    dotColor = AccentAmber;
                    break;
                case SupervisorState.RestartBackoff:
                    dotColor = AccentPurple;
                    break;
                case SupervisorState.CircuitOpen:
                    dotColor = AccentRed;
                    break;
                default:
                    dotColor = AccentSlate;
                    break;
            }

            Icon next = CreateBadgeIcon(dotColor);
            Icon old = _currentDynamicIcon;
            _currentDynamicIcon = next;
            Icon = next;
            if (_trayIcon != null) _trayIcon.Icon = next;
            if (old != null)
            {
                try { old.Dispose(); } catch { }
            }
        }

        private static Icon CreateBadgeIcon(Color fill)
        {
            using (Bitmap bmp = new Bitmap(32, 32))
            using (Graphics g = Graphics.FromImage(bmp))
            {
                g.SmoothingMode = SmoothingMode.AntiAlias;
                g.Clear(Color.Transparent);
                using (SolidBrush bg = new SolidBrush(Color.FromArgb(15, 23, 42)))
                {
                    g.FillEllipse(bg, 1, 1, 30, 30);
                }
                using (Pen ring = new Pen(fill, 3f))
                {
                    g.DrawEllipse(ring, 3, 3, 26, 26);
                }
                using (Font f = new Font("Segoe UI", 13f, FontStyle.Bold, GraphicsUnit.Pixel))
                using (SolidBrush txt = new SolidBrush(Color.White))
                {
                    StringFormat sf = new StringFormat();
                    sf.Alignment = StringAlignment.Center;
                    sf.LineAlignment = StringAlignment.Center;
                    g.DrawString("D", f, txt, new RectangleF(0, 1, 32, 31), sf);
                }
                IntPtr hIcon = bmp.GetHicon();
                try
                {
                    return (Icon)Icon.FromHandle(hIcon).Clone();
                }
                finally
                {
                    NativeWin32.DestroyIcon(hIcon);
                }
            }
        }
    }
}
