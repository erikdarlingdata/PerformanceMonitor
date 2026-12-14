/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Text;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// #11690: <c>upgrade-darling.ps1 -Source .</c> run after <c>cd &lt;extracted folder&gt;</c> from an elevated PowerShell
/// stopped with "'C:\Windows\system32' does not hold PerformanceMonitor.Darling.Service.exe". The script resolved a
/// relative -Source (and -InstallRoot) with <c>[IO.Path]::GetFullPath</c>, which uses the PROCESS working folder, and
/// that folder does not follow <c>Set-Location</c>. This runs the two resolving lines as shipped, in a child process
/// whose working folder is not the folder PowerShell is located in, and asks where a relative path lands.
/// </summary>
public class DarlingUpgradeRelativePathTests
{
    private static string UpgradeScript => ReadRepoFile(Path.Combine("Darling", "tools", "upgrade-darling.ps1"));

    // The powershell.exe row starts powershell.exe, and the folders are drive-letter paths, which are paths on Windows only.
    [Trait("Platform", "Windows")]
    [Theory]
    [InlineData("powershell.exe")]
    [InlineData("pwsh")]
    public void TheUpgrade_ResolvesARelativeSourceAndInstallRootFromPowerShellsCurrentFolder(string shell)
    {
        var script = UpgradeScript;
        var probe = new StringBuilder();
        foreach (var name in new[] { "Convert-ExtendedLengthPath", "Get-DarlingOrdinaryPath", "Resolve-DarlingUserPath" })
        {
            probe.AppendLine(ExtractFunction(script, name));
        }
        var installLine = ExtractLine(script, "try { $InstallRoot = [IO.Path]::GetFullPath(");
        var sourceLine = ExtractLine(script, "try { $Source = [IO.Path]::GetFullPath(");
        probe.AppendLine("""
            $ErrorActionPreference = 'Stop'
            function Fail([string]$message) { throw $message }
            $dir = Join-Path ([IO.Path]::GetTempPath()) ('pm11690-' + [guid]::NewGuid().ToString('N').Substring(0, 8))
            [void][IO.Directory]::CreateDirectory((Join-Path $dir 'build\sub'))
            $dir = (Get-Item -LiteralPath $dir -Force).FullName
            $build = Join-Path $dir 'build'
            [IO.File]::WriteAllText((Join-Path $build 'PerformanceMonitor.Darling.Service.exe'), 'x')
            [IO.File]::WriteAllText((Join-Path $dir 'drop.zip'), 'x')
            # The process working folder is the test's local folder, not $dir: PowerShell's location is moved on its own.
            'process=' + [Environment]::CurrentDirectory
            try {
                Set-Location -LiteralPath $build
                $Source = '.'
                @@SOURCE@@
                catch { 'resolveFailed' }
                'dot=' + $Source + ';holdsService=' + (Test-Path -LiteralPath (Join-Path $Source 'PerformanceMonitor.Darling.Service.exe'))

                $Source = '.\sub'
                @@SOURCE@@
                catch { 'resolveFailed' }
                'child=' + $Source

                $Source = '..\drop.zip'
                @@SOURCE@@
                catch { 'resolveFailed' }
                'zip=' + $Source

                $InstallRoot = '.'
                @@INSTALL@@
                catch { 'resolveFailed' }
                'installRoot=' + $InstallRoot

                # A folder that does not exist yet still resolves, and an absolute path is left where it is.
                $Source = '.\not-there-yet'
                @@SOURCE@@
                catch { 'resolveFailed' }
                'missing=' + $Source
                $Source = $dir
                @@SOURCE@@
                catch { 'resolveFailed' }
                'absolute=' + $Source
                $Source = '\\?\' + $dir
                @@SOURCE@@
                catch { 'resolveFailed' }
                'extended=' + $Source
            }
            finally {
                Set-Location -LiteralPath ([IO.Path]::GetTempPath())
                Remove-Item -LiteralPath $dir -Recurse -Force -ErrorAction SilentlyContinue
            }
            """.Replace("@@SOURCE@@", sourceLine, StringComparison.Ordinal).Replace("@@INSTALL@@", installLine, StringComparison.Ordinal));

        var answers = shell == "pwsh" ? RunShell("pwsh", probe.ToString()) : RunShell("powershell.exe", probe.ToString());
        if (answers is null) { Assert.Skip("PowerShell 7 (pwsh) is not installed on this machine."); return; }

        Assert.DoesNotContain("resolveFailed", answers);
        var process = Value(answers, "process=");
        var build = Value(answers, "dot=").Split(';')[0];
        Assert.False(string.Equals(process.TrimEnd('\\'), build, StringComparison.OrdinalIgnoreCase), "the probe did not separate the process folder from PowerShell's location");
        Assert.EndsWith("\\build", build, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("holdsService=True", Value(answers, "dot="));
        Assert.Equal(build + "\\sub", Value(answers, "child="), ignoreCase: true);
        Assert.Equal(Path.GetDirectoryName(build) + "\\drop.zip", Value(answers, "zip="), ignoreCase: true);
        Assert.Equal(build, Value(answers, "installRoot="), ignoreCase: true);
        Assert.Equal(build + "\\not-there-yet", Value(answers, "missing="), ignoreCase: true);
        Assert.Equal(Path.GetDirectoryName(build), Value(answers, "absolute="), ignoreCase: true);
        Assert.Equal(Path.GetDirectoryName(build), Value(answers, "extended="), ignoreCase: true);
    }

    private static string Value(List<string> answers, string prefix)
    {
        foreach (var line in answers)
        {
            if (line.StartsWith(prefix, StringComparison.Ordinal)) { return line.Substring(prefix.Length); }
        }
        Assert.Fail($"the probe printed no '{prefix}' line");
        return "";
    }

    /// <summary>The single line of the script holding <paramref name="marker"/>, verbatim, so the shipped statement runs.</summary>
    private static string ExtractLine(string script, string marker)
    {
        var at = script.IndexOf(marker, StringComparison.Ordinal);
        Assert.True(at >= 0, $"upgrade-darling.ps1 no longer contains '{marker}' (#11690)");
        var start = script.LastIndexOf('\n', at) + 1;
        var end = script.IndexOf('\n', at);
        return (end < 0 ? script.Substring(start) : script.Substring(start, end - start)).Trim();
    }

    /// <summary>The full <c>function NAME(...) { ... }</c> text from the script.</summary>
    private static string ExtractFunction(string script, string name)
    {
        var start = script.IndexOf("function " + name, StringComparison.Ordinal);
        Assert.True(start >= 0, $"upgrade-darling.ps1 no longer defines {name} (#11690)");
        var depth = 0;
        for (var i = script.IndexOf('{', start); i < script.Length; i++)
        {
            if (script[i] == '{') { depth++; }
            else if (script[i] == '}' && --depth == 0) { return script.Substring(start, i - start + 1); }
        }
        Assert.Fail($"unbalanced braces while extracting {name} from upgrade-darling.ps1");
        return "";
    }

    /// <summary>Runs the probe in a file under <paramref name="exe"/>, in the test's local working folder; null when
    /// <c>pwsh</c> is not installed.</summary>
    private static List<string>? RunShell(string exe, string probe)
    {
        var path = Path.Combine(Path.GetTempPath(), $"darling-11690-{Guid.NewGuid():N}.ps1");
        File.WriteAllText(path, probe);
        try
        {
            var startInfo = exe == "pwsh"
                ? WindowsPowerShellStartInfo.Create("pwsh", $"-NoProfile -File \"{path}\"")
                : WindowsPowerShellStartInfo.ForScript(path);
            Process? process;
            try { process = Process.Start(startInfo); }
            catch (System.ComponentModel.Win32Exception) { return null; }
            Assert.NotNull(process);

            var stdout = process!.StandardOutput.ReadToEnd();
            var stderr = process.StandardError.ReadToEnd();
            process.WaitForExit(60_000);
            Assert.True(string.IsNullOrWhiteSpace(stderr), $"{exe} reported an error running the probe:\n{stderr}");

            var lines = new List<string>();
            foreach (var line in stdout.Split('\n'))
            {
                var trimmed = line.Trim();
                if (trimmed.Length > 0) { lines.Add(trimmed); }
            }
            return lines;
        }
        finally
        {
            try { File.Delete(path); } catch (IOException) { /* best-effort */ }
        }
    }
}
