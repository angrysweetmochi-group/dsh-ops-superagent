' Zero-console Windows GUI entry for dsh-ops-superagent.
' Double-click this file directly: no cmd or PowerShell window is ever shown.
' Automatically compiles .artifacts\launcher\DshOpsLauncher.exe via built-in .NET 4.x csc.exe if missing or updated.
Option Explicit

Dim fso, shell, repoRoot, srcDir, outDir, outExe, cscPath
Set fso = CreateObject("Scripting.FileSystemObject")
Set shell = CreateObject("WScript.Shell")

repoRoot = fso.GetParentFolderName(WScript.ScriptFullName)
srcDir = fso.BuildPath(repoRoot, "launcher\windows")
outDir = fso.BuildPath(repoRoot, ".artifacts\launcher")
outExe = fso.BuildPath(outDir, "DshOpsLauncher.exe")

Dim srcFiles(2)
srcFiles(0) = fso.BuildPath(srcDir, "LauncherConfig.cs")
srcFiles(1) = fso.BuildPath(srcDir, "ProcessSupervisor.cs")
srcFiles(2) = fso.BuildPath(srcDir, "DshOpsLauncher.cs")

Function NeedsBuild()
    Dim i, exeDate, srcDate
    If Not fso.FileExists(outExe) Then
        NeedsBuild = True
        Exit Function
    End If
    exeDate = fso.GetFile(outExe).DateLastModified
    For i = 0 To UBound(srcFiles)
        If fso.FileExists(srcFiles(i)) Then
            srcDate = fso.GetFile(srcFiles(i)).DateLastModified
            If srcDate > exeDate Then
                NeedsBuild = True
                Exit Function
            End If
        End If
    Next
    NeedsBuild = False
End Function

Sub EnsureDir(path)
    Dim parent
    If fso.FolderExists(path) Then Exit Sub
    parent = fso.GetParentFolderName(path)
    If Len(parent) > 0 And Not fso.FolderExists(parent) Then EnsureDir parent
    fso.CreateFolder path
End Sub

Function FindCsc()
    Dim winDir, c64, c32
    winDir = shell.ExpandEnvironmentStrings("%WINDIR%")
    c64 = winDir & "\Microsoft.NET\Framework64\v4.0.30319\csc.exe"
    c32 = winDir & "\Microsoft.NET\Framework\v4.0.30319\csc.exe"
    If fso.FileExists(c64) Then
        FindCsc = c64
    ElseIf fso.FileExists(c32) Then
        FindCsc = c32
    Else
        FindCsc = ""
    End If
End Function

If NeedsBuild() Then
    cscPath = FindCsc()
    If Len(cscPath) = 0 Then
        MsgBox "Built-in .NET Framework 4.x compiler (csc.exe) not found. Please install .NET Framework 4.8.", vbCritical, "DSH Ops Launcher"
        WScript.Quit 1
    End If
    EnsureDir outDir
    Dim cmd, rc
    cmd = """" & cscPath & """ /nologo /target:winexe /optimize+ /utf8output " & _
          "/out:""" & outExe & """ " & _
          "/reference:System.dll /reference:System.Core.dll /reference:System.Drawing.dll " & _
          "/reference:System.Windows.Forms.dll /reference:System.Runtime.Serialization.dll " & _
          "/reference:System.Web.Extensions.dll " & _
          """" & srcFiles(0) & """ """ & srcFiles(1) & """ """ & srcFiles(2) & """"
    rc = shell.Run(cmd, 0, True)
    If rc <> 0 Or Not fso.FileExists(outExe) Then
        MsgBox "Failed to build DshOpsLauncher.exe (exit code " & rc & "). Run launcher\windows\build-launcher.ps1 to inspect compiler output.", vbCritical, "DSH Ops Launcher"
        WScript.Quit 1
    End If
End If

shell.CurrentDirectory = repoRoot
shell.Run """" & outExe & """ --repo-root """ & repoRoot & """", 1, False
