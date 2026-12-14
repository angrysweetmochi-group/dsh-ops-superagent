<#
.SYNOPSIS
    Manage a local dsh-ops-superagent service on Windows (PowerShell 5.1+ / PowerShell 7+).

.DESCRIPTION
    Supports install, start, stop, restart, status, and logs for a DSH profile (default: ops-superagent).
    Exit codes for status / start / restart:
      0 = Service running normally (runtime ready/paused, setup complete, no component errors)
      1 = Stopped, duplicated, unreachable, or runtime error
      2 = Running, but a non-runtime component (e.g. ops-ws / ops-sse) reports an error
      3 = Running, waiting for initial setup in Web panel (setup.problem present)
#>
[CmdletBinding()]
param(
    [Parameter(Position = 0, Mandatory = $true)]
    [ValidateSet('install', 'start', 'stop', 'restart', 'status', 'logs')]
    [string]$Action,

    [string]$Profile = $(if ($env:DSH_OPS_PROFILE) { $env:DSH_OPS_PROFILE } else { 'ops-superagent' }),
    [string]$StateDir = $(if ($env:DSH_OPS_STATE_DIR) { $env:DSH_OPS_STATE_DIR } else { 'D:\dsh-ops-state' }),
    [string]$SkillsDir = $(if ($env:DSH_OPS_SKILLS_DIR) { $env:DSH_OPS_SKILLS_DIR } else { '' }),
    [int]$Port = $(if ($env:DSH_OPS_PORT) { [int]$env:DSH_OPS_PORT } else { 3082 }),
    [string]$Url = $(if ($env:DSH_OPS_URL) { $env:DSH_OPS_URL } else { '' }),
    [int]$Timeout = 60,
    [int]$StopTimeout = 60,
    [int]$Tail = 100,
    [switch]$RespectStop,
    [switch]$Force
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8

if ($Profile -notmatch '^[A-Za-z0-9_][A-Za-z0-9_.-]*$') {
    [Console]::Error.WriteLine("Invalid -Profile '$Profile'. Must match ^[A-Za-z0-9_][A-Za-z0-9_.-]*$.")
    exit 1
}
if ($Timeout -le 0 -or $StopTimeout -le 0) {
    [Console]::Error.WriteLine('-Timeout and -StopTimeout must be positive integers.')
    exit 1
}
if (-not $Url) {
    $Url = "http://127.0.0.1:$Port"
}
if (-not $SkillsDir) {
    $SkillsDir = Join-Path $StateDir 'skills'
}

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$ArtifactsDir = Join-Path $RepoRoot '.artifacts'
$ControlDir = Join-Path $ArtifactsDir (Join-Path 'control\profiles' $Profile)
$PidFile = Join-Path $ControlDir 'service.pid'
$StoppedFile = Join-Path $ControlDir 'manually-stopped'
$KeepLogs = 20

function Ensure-ControlDir {
    if (-not (Test-Path -LiteralPath $ControlDir)) {
        New-Item -ItemType Directory -Path $ControlDir -Force | Out-Null
    }
}

function Test-ManuallyStopped {
    return (Test-Path -LiteralPath $StoppedFile)
}

function Test-ProcessAlive {
    param([int]$ProcessId)
    try {
        $proc = Get-Process -Id $ProcessId -ErrorAction Stop
        return ($null -ne $proc -and -not $proc.HasExited)
    } catch {
        return $false
    }
}

function Resolve-DshLaunchSpec {
    $all = @(Get-Command dsh -All -ErrorAction SilentlyContinue)
    if ($all.Count -eq 0) { return $null }
    # Prefer native .exe, then .cmd, then .ps1, then anything else
    $chosen = ($all | Where-Object { $_.Source -match '\.exe$' } | Select-Object -First 1)
    if ($null -eq $chosen) { $chosen = ($all | Where-Object { $_.Source -match '\.cmd$' } | Select-Object -First 1) }
    if ($null -eq $chosen) { $chosen = ($all | Where-Object { $_.Source -match '\.ps1$' } | Select-Object -First 1) }
    if ($null -eq $chosen) { $chosen = $all[0] }
    $src = $chosen.Source
    $ext = [System.IO.Path]::GetExtension($src).ToLowerInvariant()
    if ($ext -eq '.cmd' -or $ext -eq '.bat' -or $ext -eq '.ps1') {
        $shimDir = Split-Path -Parent $src
        $rawText = (Get-Content -LiteralPath $src -Raw -ErrorAction SilentlyContinue)
        if ($rawText) {
            # Match npm/pnpm shim JS target: "%dp0%\node_modules\..." or "$basedir/node_modules/..." or "%~dp0\...\*.js"
            $m = [regex]::Match($rawText, '(?:%~?dp0[\\/]|%dp0%[\\/]?|\$basedir[\\/])([^"''\r\n]+?\.(?:cjs|mjs|js))', [System.Text.RegularExpressions.RegexOptions]::IgnoreCase)
            if ($m.Success) {
                $rel = $m.Groups[1].Value.Replace('/', '\')
                $candidateJs = Join-Path $shimDir $rel
                $nodeCmd = Get-Command node -ErrorAction SilentlyContinue
                if ((Test-Path -LiteralPath $candidateJs) -and $null -ne $nodeCmd) {
                    return [PSCustomObject]@{
                        FilePath   = $nodeCmd.Source
                        PrefixArgs = @($candidateJs)
                    }
                }
            }
        }
        if ($ext -eq '.ps1') {
            $pwsh = (Get-Command powershell.exe -ErrorAction SilentlyContinue)
            return [PSCustomObject]@{
                FilePath   = $(if ($pwsh) { $pwsh.Source } else { 'powershell.exe' })
                PrefixArgs = @('-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', $src)
            }
        }
        return [PSCustomObject]@{
            FilePath   = $env:ComSpec
            PrefixArgs = @('/d', '/c', $src)
        }
    }
    return [PSCustomObject]@{
        FilePath   = $src
        PrefixArgs = @()
    }
}

function Get-ServicePids {
    $cimMatches = New-Object System.Collections.Generic.List[int]
    try {
        $escapedProfile = [regex]::Escape($Profile)
        $cimProcs = Get-CimInstance Win32_Process -Filter "Name='node.exe' OR Name='dsh.exe'" -ErrorAction SilentlyContinue
        foreach ($p in $cimProcs) {
            $cmd = [string]$p.CommandLine
            if (-not $cmd) { continue }
            if ($cmd -match "(?:--profile\s+$escapedProfile(?:\s|$)|--profile=$escapedProfile(?:\s|$))" -and $cmd -notmatch '\bplugin\b') {
                $pidInt = [int]$p.ProcessId
                if (-not $cimMatches.Contains($pidInt)) {
                    $cimMatches.Add($pidInt) | Out-Null
                }
            }
        }
    } catch {
        # Fallback cleanly to tracked PID file if WMI/CIM is restricted.
    }
    if ($cimMatches.Count -gt 0) {
        return @($cimMatches)
    }
    $found = New-Object System.Collections.Generic.List[int]
    if (Test-Path -LiteralPath $PidFile) {
        $raw = (Get-Content -LiteralPath $PidFile -ErrorAction SilentlyContinue | Select-Object -First 1)
        $parsed = 0
        if ($raw -and [int]::TryParse($raw.Trim(), [ref]$parsed) -and (Test-ProcessAlive -ProcessId $parsed)) {
            $found.Add($parsed) | Out-Null
        }
    }
    return @($found)
}

function Get-OrchestratorState {
    param([string]$BaseUrl)
    $endpoint = $BaseUrl.TrimEnd('/') + '/orchestrator/api/state'
    try {
        $req = [System.Net.HttpWebRequest]::Create($endpoint)
        $req.Method = 'GET'
        $req.Proxy = $null
        $req.Timeout = 3000
        $req.ReadWriteTimeout = 3000
        $req.Headers.Add('x-orchestrator-request', '1')
        $webResp = $req.GetResponse()
        try {
            $reader = New-Object System.IO.StreamReader($webResp.GetResponseStream(), [System.Text.Encoding]::UTF8)
            try {
                $body = $reader.ReadToEnd()
            } finally {
                $reader.Dispose()
            }
        } finally {
            $webResp.Close()
        }
        if (-not $body) { return $null }
        $resp = $body | ConvertFrom-Json
        if ($null -eq $resp) { return $null }
        $healthMap = @{}
        $errorMap = @{}
        if ($resp.PSObject.Properties['health'] -and $null -ne $resp.health) {
            foreach ($prop in $resp.health.PSObject.Properties) {
                $entry = $prop.Value
                $stateVal = $null
                $detailVal = ''
                if ($null -ne $entry -and $entry.PSObject.Properties['state']) {
                    $stateVal = [string]$entry.state
                }
                if ($null -ne $entry -and $entry.PSObject.Properties['detail'] -and $null -ne $entry.detail) {
                    $detailVal = [string]$entry.detail
                }
                $healthMap[$prop.Name] = $stateVal
                if ($stateVal -eq 'error') {
                    $errorMap[$prop.Name] = $detailVal
                }
            }
        }
        $setupProblem = $null
        if ($resp.PSObject.Properties['setup'] -and $null -ne $resp.setup -and $resp.setup.PSObject.Properties['problem']) {
            $setupProblem = $resp.setup.problem
        }
        return [PSCustomObject]@{
            health = $healthMap
            errors = $errorMap
            setup  = $setupProblem
        }
    } catch {
        return $null
    }
}

function Test-RuntimeUp {
    param($CurrentState)
    if ($null -eq $CurrentState) { return $false }
    $rt = $CurrentState.health['runtime']
    return ($rt -eq 'ready' -or $rt -eq 'paused')
}

function Get-PartErrors {
    param($CurrentState)
    $result = @{}
    if ($null -eq $CurrentState) { return $result }
    foreach ($k in $CurrentState.errors.Keys) {
        if ($k -ne 'runtime') {
            $result[$k] = $CurrentState.errors[$k]
        }
    }
    return $result
}

function Get-OutcomeCode {
    param([int[]]$Pids, $CurrentState)
    if ($Pids.Count -ne 1 -or -not (Test-RuntimeUp -CurrentState $CurrentState)) {
        return 1
    }
    if ($null -ne $CurrentState.setup) {
        return 3
    }
    $parts = Get-PartErrors -CurrentState $CurrentState
    if ($parts.Count -gt 0) {
        return 2
    }
    return 0
}

function Invoke-Status {
    Ensure-ControlDir
    $pids = @(Get-ServicePids)
    $current = if ($pids.Count -gt 0) { Get-OrchestratorState -BaseUrl $Url } else { $null }
    $payload = [ordered]@{
        profile          = $Profile
        pids             = $pids
        cwd              = $RepoRoot
        url              = $Url
        manually_stopped = (Test-ManuallyStopped)
        health           = if ($null -ne $current) { $current.health } else { $null }
        errors           = if ($null -ne $current) { $current.errors } else { $null }
        setup            = if ($null -ne $current) { $current.setup } else { $null }
    }
    [Console]::Out.WriteLine(($payload | ConvertTo-Json -Depth 6))
    return (Get-OutcomeCode -Pids $pids -CurrentState $current)
}

function Invoke-PruneLogs {
    if (-not (Test-Path -LiteralPath $ArtifactsDir)) { return }
    $prefix = "dsh-ops-superagent-$Profile-"
    $files = @(Get-ChildItem -LiteralPath $ArtifactsDir -File -ErrorAction SilentlyContinue |
        Where-Object { $_.Name.StartsWith($prefix) -and $_.Name.EndsWith('.log') } |
        Sort-Object LastWriteTime)
    if ($files.Count -gt $KeepLogs) {
        $toDelete = $files | Select-Object -First ($files.Count - $KeepLogs)
        foreach ($f in $toDelete) {
            Remove-Item -LiteralPath $f.FullName -Force -ErrorAction SilentlyContinue
        }
    }
}

function Invoke-Install {
    Write-Host "[dsh-ops-superagent] Initializing Windows environment..."
    foreach ($dir in @($StateDir, (Join-Path $StateDir 'work'), $SkillsDir)) {
        if (-not (Test-Path -LiteralPath $dir)) {
            New-Item -ItemType Directory -Path $dir -Force | Out-Null
            Write-Host "  Created directory: $dir"
        }
    }
    $dshHome = if ($env:DSH_HOME) { $env:DSH_HOME } else { Join-Path $env:USERPROFILE '.dsh' }
    $profileDir = Join-Path $dshHome (Join-Path 'profiles' $Profile)
    if (-not (Test-Path -LiteralPath $profileDir)) {
        New-Item -ItemType Directory -Path $profileDir -Force | Out-Null
    }
    $patchPath = Join-Path $profileDir 'cordis.patch.yml'
    if ($Force -or -not (Test-Path -LiteralPath $patchPath)) {
        $escapedState = $StateDir.Replace("'", "''")
        $escapedSkills = $SkillsDir.Replace("'", "''")
        $yaml = @"
# Generated by scripts/dsh-ops-superagent.ps1 install
- id: webserver
  config:
    host: 127.0.0.1
    port: $Port
- id: dsh-ops-superagent
  config:
    stateDir: '$escapedState'
    skillsDir: '$escapedSkills'
    cleanupWorkspaceOnClose: true
- id: dsh-ops-superagent-ops
  disabled: false
"@
        Set-Content -LiteralPath $patchPath -Value $yaml -Encoding UTF8
        Write-Host "  Wrote profile config: $patchPath"
    } else {
        Write-Host "  Profile config already exists (use -Force to overwrite): $patchPath"
    }
    $dshCmd = Get-Command dsh -ErrorAction SilentlyContinue
    if ($null -ne $dshCmd) {
        Write-Host "  Registering plugin link:$RepoRoot into profile '$Profile'..."
        & $dshCmd.Source plugin --profile $Profile add "link:$RepoRoot"
        if ($LASTEXITCODE -ne 0) {
            throw "dsh plugin add failed with exit code $LASTEXITCODE"
        }
    } else {
        Write-Warning "Command 'dsh' was not found on PATH. Install DSH CLI first, then run: dsh plugin --profile $Profile add link:$RepoRoot"
    }
    Write-Host "[dsh-ops-superagent] Install complete. Next run: .\scripts\dsh-ops-superagent.ps1 start -Profile $Profile"
    return 0
}

function Invoke-Stop {
    param([bool]$Intentional = $true)
    Ensure-ControlDir
    $pids = @(Get-ServicePids)
    if ($pids.Count -gt 1) {
        throw "Multiple dsh-ops-superagent processes found for profile '$Profile' ($($pids -join ', ')); refusing to choose one."
    }
    if ($Intentional) {
        Set-Content -LiteralPath $StoppedFile -Value ((Get-Date).ToString('o')) -Encoding UTF8
    }
    foreach ($procId in $pids) {
        try {
            Stop-Process -Id $procId -ErrorAction SilentlyContinue
        } catch {
            # Ignore race if already exited.
        }
    }
    $deadline = (Get-Date).AddSeconds($StopTimeout)
    while ((Get-Date) -lt $deadline) {
        $alive = @($pids | Where-Object { Test-ProcessAlive -ProcessId $_ })
        if ($alive.Count -eq 0) { break }
        Start-Sleep -Milliseconds 500
    }
    $stillAlive = @($pids | Where-Object { Test-ProcessAlive -ProcessId $_ })
    if ($stillAlive.Count -gt 0) {
        throw "Graceful stop timed out after ${StopTimeout}s for PID(s): $($stillAlive -join ', ')."
    }
    if (Test-Path -LiteralPath $PidFile) {
        Remove-Item -LiteralPath $PidFile -Force -ErrorAction SilentlyContinue
    }
    if ($Intentional) {
        [Console]::Out.WriteLine('dsh-ops-superagent stopped. Automatic recovery is paused until start/restart.')
    } else {
        [Console]::Out.WriteLine('dsh-ops-superagent stopped.')
    }
    return 0
}

function Start-DetachedService {
    param(
        [string]$FilePath,
        [string[]]$Arguments,
        [string]$WorkingDirectory,
        [string]$StdoutLog,
        [string]$StderrLog
    )
    $nodeCmd = Get-Command node -ErrorAction SilentlyContinue
    if ($null -ne $nodeCmd) {
        $specJson = ([ordered]@{
            file      = $FilePath
            args      = @($Arguments)
            cwd       = $WorkingDirectory
            stdoutLog = $StdoutLog
            stderrLog = $StderrLog
        } | ConvertTo-Json -Compress -Depth 4)
        # Avoid double quotes in -e payload because Windows PowerShell 5.1 strips unescaped '"' when invoking native binaries.
        $helperJs = 'const fs=require(''node:fs''),cp=require(''node:child_process'');const s=JSON.parse(process.env.DSH_OPS_SPAWN_SPEC||''{}'');const env=Object.assign({},process.env);delete env.DSH_OPS_SPAWN_SPEC;const o=fs.openSync(s.stdoutLog,''a''),e=fs.openSync(s.stderrLog,''a'');const args=Array.isArray(s.args)?s.args:(s.args?[String(s.args)]:[]);const c=cp.spawn(s.file,args,{cwd:s.cwd,env,detached:true,windowsHide:true,stdio:[''ignore'',o,e]});c.unref();fs.closeSync(o);fs.closeSync(e);if(!c.pid){process.exit(1);}process.stdout.write(String(c.pid));'
        $prevSpec = $env:DSH_OPS_SPAWN_SPEC
        try {
            $env:DSH_OPS_SPAWN_SPEC = $specJson
            $rawPid = (& $nodeCmd.Source -e $helperJs 2>&1 | Out-String).Trim()
            if ($LASTEXITCODE -ne 0) {
                throw "Failed to spawn detached dsh process: $rawPid"
            }
            $parsedPid = 0
            if (-not [int]::TryParse($rawPid, [ref]$parsedPid) -or $parsedPid -le 0) {
                throw "Unexpected PID returned by detached spawner: '$rawPid'"
            }
            return $parsedPid
        } finally {
            if ($null -eq $prevSpec) {
                Remove-Item Env:DSH_OPS_SPAWN_SPEC -ErrorAction SilentlyContinue
            } else {
                $env:DSH_OPS_SPAWN_SPEC = $prevSpec
            }
        }
    }
    $launchArgs = @($Arguments | ForEach-Object {
        $s = [string]$_
        if ($s -match '\s') { '"' + $s.Replace('"', '\"') + '"' } else { $s }
    })
    $proc = Start-Process -FilePath $FilePath `
        -ArgumentList $launchArgs `
        -WorkingDirectory $WorkingDirectory `
        -RedirectStandardOutput $StdoutLog `
        -RedirectStandardError $StderrLog `
        -WindowStyle Hidden `
        -PassThru
    return [int]$proc.Id
}

function Invoke-Start {
    Ensure-ControlDir
    if ($RespectStop -and (Test-ManuallyStopped)) {
        [Console]::Out.WriteLine('Intentional stop is active; automatic recovery skipped.')
        return 0
    }
    $pids = @(Get-ServicePids)
    if ($pids.Count -gt 1) {
        throw "Multiple dsh-ops-superagent processes found ($($pids -join ', ')); refusing to start another."
    }
    if ($pids.Count -eq 0) {
        $launch = Resolve-DshLaunchSpec
        if ($null -eq $launch) {
            throw "Command 'dsh' must be installed and available on PATH."
        }
        if ($null -ne (Get-OrchestratorState -BaseUrl $Url)) {
            throw "An existing orchestrator already answers at $Url; refusing duplicate startup."
        }
        if (-not (Test-Path -LiteralPath $ArtifactsDir)) {
            New-Item -ItemType Directory -Path $ArtifactsDir -Force | Out-Null
        }
        $stamp = (Get-Date).ToString('yyyyMMdd-HHmmss')
        $stdoutLog = Join-Path $ArtifactsDir "dsh-ops-superagent-$Profile-$stamp-$PID.log"
        $stderrLog = Join-Path $ArtifactsDir "dsh-ops-superagent-$Profile-$stamp-$PID.err.log"
        Invoke-PruneLogs
        $rawArgs = @($launch.PrefixArgs) + @('--profile', $Profile, '--no-open')
        $startedPid = Start-DetachedService `
            -FilePath $launch.FilePath `
            -Arguments $rawArgs `
            -WorkingDirectory $RepoRoot `
            -StdoutLog $stdoutLog `
            -StderrLog $stderrLog
        Set-Content -LiteralPath $PidFile -Value ([string]$startedPid) -Encoding ASCII
        Write-Host "Started PID $startedPid. Log: $stdoutLog"
    } else {
        Set-Content -LiteralPath $PidFile -Value ([string]$pids[0]) -Encoding ASCII
        Write-Host "dsh-ops-superagent already running (PID $($pids[0])); no duplicate started."
    }
    if (Test-Path -LiteralPath $StoppedFile) {
        Remove-Item -LiteralPath $StoppedFile -Force -ErrorAction SilentlyContinue
    }
    $deadline = (Get-Date).AddSeconds($Timeout)
    while ((Get-Date) -lt $deadline) {
        $current = Get-OrchestratorState -BaseUrl $Url
        if (Test-RuntimeUp -CurrentState $current) {
            $livePids = @(Get-ServicePids)
            if ($livePids.Count -gt 0) {
                if ($livePids.Count -eq 1) {
                    Set-Content -LiteralPath $PidFile -Value ([string]$livePids[0]) -Encoding ASCII
                }
                $code = Invoke-Status
                if ($null -ne $current.setup) {
                    Write-Host "Waiting for setup in Web panel ($Url): $($current.setup.detail)"
                }
                $parts = Get-PartErrors -CurrentState $current
                foreach ($k in $parts.Keys) {
                    Write-Host "Component '$k' reports error: $($parts[$k])"
                }
                return $code
            }
        }
        Start-Sleep -Milliseconds 300
    }
    $null = Invoke-Status
    throw "Startup health check timed out after ${Timeout}s; inspect logs under $ArtifactsDir."
}

function Invoke-Logs {
    if (-not (Test-Path -LiteralPath $ArtifactsDir)) {
        [Console]::Out.WriteLine("No logs directory found at $ArtifactsDir.")
        return 0
    }
    $prefix = "dsh-ops-superagent-$Profile-"
    $latest = Get-ChildItem -LiteralPath $ArtifactsDir -File -ErrorAction SilentlyContinue |
        Where-Object { $_.Name.StartsWith($prefix) -and $_.Name.EndsWith('.log') } |
        Sort-Object LastWriteTime -Descending |
        Select-Object -First 1
    if ($null -eq $latest) {
        [Console]::Out.WriteLine("No log file found for profile '$Profile'.")
        return 0
    }
    [Console]::Out.WriteLine("=== $($latest.FullName) (last $Tail lines) ===")
    foreach ($line in (Get-Content -LiteralPath $latest.FullName -Tail $Tail)) {
        [Console]::Out.WriteLine($line)
    }
    return 0
}

try {
    [int]$exitCode = 0
    switch ($Action) {
        'install' { $exitCode = Invoke-Install }
        'status'  { $exitCode = Invoke-Status }
        'stop'    { $exitCode = Invoke-Stop -Intentional $true }
        'start'   { $exitCode = Invoke-Start }
        'restart' {
            if ($RespectStop -and (Test-ManuallyStopped)) {
                [Console]::Out.WriteLine('Intentional stop is active; automatic recovery skipped.')
                $exitCode = 0
            } else {
                $null = Invoke-Stop -Intentional $false
                $exitCode = Invoke-Start
            }
        }
        'logs'    { $exitCode = Invoke-Logs }
    }
    exit $exitCode
} catch {
    [Console]::Error.WriteLine($_.Exception.Message)
    exit 1
}
