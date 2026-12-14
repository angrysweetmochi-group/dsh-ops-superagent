<#
.SYNOPSIS
    Compile the native Windows GUI foreground launcher (.artifacts\launcher\DshOpsLauncher.exe)
    using the built-in .NET Framework 4.x C# compiler (no Visual Studio or cmd wrapper required).
#>
[CmdletBinding()]
param(
    [string]$OutPath = '',
    [switch]$CreateShortcut,
    [switch]$Launch
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
if (-not $OutPath) {
    $OutPath = Join-Path $RepoRoot '.artifacts\launcher\DshOpsLauncher.exe'
}

$outDir = Split-Path -Parent $OutPath
if (-not (Test-Path -LiteralPath $outDir)) {
    New-Item -ItemType Directory -Path $outDir -Force | Out-Null
}

$cscCandidates = @(
    "$env:WINDIR\Microsoft.NET\Framework64\v4.0.30319\csc.exe",
    "$env:WINDIR\Microsoft.NET\Framework\v4.0.30319\csc.exe"
)
$csc = ($cscCandidates | Where-Object { Test-Path -LiteralPath $_ } | Select-Object -First 1)
if (-not $csc) {
    throw 'Built-in .NET Framework 4.x C# compiler (csc.exe) was not found.'
}

$sources = @(
    (Join-Path $PSScriptRoot 'LauncherConfig.cs'),
    (Join-Path $PSScriptRoot 'ProcessSupervisor.cs'),
    (Join-Path $PSScriptRoot 'DshOpsLauncher.cs')
)

$cscArgs = @(
    '/nologo',
    '/target:winexe',
    '/optimize+',
    '/utf8output',
    '/warnaserror-',
    "/out:$OutPath",
    '/reference:System.dll',
    '/reference:System.Core.dll',
    '/reference:System.Drawing.dll',
    '/reference:System.Windows.Forms.dll',
    '/reference:System.Runtime.Serialization.dll',
    '/reference:System.Web.Extensions.dll'
) + $sources

$compileOut = (& $csc @cscArgs 2>&1 | Out-String)
if ($LASTEXITCODE -ne 0) {
    throw "Failed to compile DshOpsLauncher.exe:`n$compileOut"
}

[Console]::Out.WriteLine("Built GUI launcher: $OutPath")

if ($CreateShortcut) {
    $desktop = [Environment]::GetFolderPath('Desktop')
    $shortcutPath = Join-Path $desktop 'DSH 工单智能体启动器.lnk'
    $vbsPath = Join-Path $RepoRoot 'DSH工单启动器.vbs'
    $shell = New-Object -ComObject WScript.Shell
    $sc = $shell.CreateShortcut($shortcutPath)
    if (Test-Path -LiteralPath $vbsPath) {
        $sc.TargetPath = (Join-Path $env:WINDIR 'System32\wscript.exe')
        $sc.Arguments = "`"$vbsPath`""
        $sc.IconLocation = "$OutPath,0"
    } else {
        $sc.TargetPath = $OutPath
    }
    $sc.WorkingDirectory = $RepoRoot
    $sc.Description = 'DSH 工单智能体前台启动器（自动重启与生命周期管理）'
    $sc.Save()
    [Console]::Out.WriteLine("Created desktop shortcut: $shortcutPath")
}

if ($Launch) {
    Start-Process -FilePath $OutPath -WorkingDirectory $RepoRoot
}
