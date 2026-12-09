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
using System.Linq;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// #6469: the installer offers to restart itself elevated instead of stopping, stops with a clear message when it
/// cannot ask, prints the one-line extract command when it refuses a folder, and ships a <c>.cmd</c> launcher. The
/// script's own functions run under Windows PowerShell 5.1; the launcher runs in cmd.exe on a branch that never
/// asks for elevation.
/// </summary>
// #9686: Starts powershell.exe or cmd.exe to run the Windows install and deploy scripts, and only Windows has them.
[Trait("Platform", "Windows")]
public sealed class DarlingInstallLauncherTests
{
    private static string Script => ReadRepoFileLf("Darling", "tools", "install-darling.ps1");

    private static string Functions(params string[] names) =>
        string.Join("\n", names.Select(name => DarlingInstallerConfigStepTests.ExtractFunction(Script, name)));





    /// <summary>The refusal of an extract folder prints a command that extracts the zip beside it, or says where the
    /// zip path goes when no zip sits beside the folder.</summary>
    [Fact]
    public void TheExtractCommand_NamesTheZipBesideTheFolder_OrASlotForIt()
    {
        var parent = Path.Combine(Path.GetTempPath(), "darling-launcher-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(parent);
        try
        {
            var withZip = Path.Combine(parent, "PerformanceMonitorDarling-9.9.9");
            var withoutZip = Path.Combine(parent, "elsewhere o'dear");
            var apostropheZip = Path.Combine(parent, "o'dear-1.0");
            File.WriteAllBytes(withZip + ".zip", new byte[] { 0x50, 0x4B });
            File.WriteAllBytes(apostropheZip + ".zip", new byte[] { 0x50, 0x4B });

            var lines = Run(Functions("Get-DarlingExtractCommand") + $$"""

                (Get-DarlingExtractCommand '{{withZip}}\')
                (Get-DarlingExtractCommand '{{withoutZip.Replace("'", "''", StringComparison.Ordinal)}}')
                (Get-DarlingExtractCommand '{{apostropheZip.Replace("'", "''", StringComparison.Ordinal)}}')
                """);

            var programFiles = Environment.GetEnvironmentVariable("ProgramFiles") + "\\PerformanceMonitorDarling";
            Assert.Equal(3, lines.Count);
            Assert.Equal($"Expand-Archive -LiteralPath '{withZip}.zip' -DestinationPath '{programFiles}'", lines[0]);
            Assert.Equal($"Expand-Archive -LiteralPath '<path to the Darling zip you downloaded>' -DestinationPath '{programFiles}'", lines[1]);
            Assert.Equal($"Expand-Archive -LiteralPath '{apostropheZip.Replace("'", "''", StringComparison.Ordinal)}.zip' -DestinationPath '{programFiles}'", lines[2]);
        }
        finally
        {
            Directory.Delete(parent, recursive: true);
        }
    }

    /// <summary>Run beside no script, the launcher says so and stops with exit code 1 instead of closing at once. This
    /// branch comes before the elevation check, so the test never raises a Windows prompt.</summary>
    [Fact]
    public void TheLauncher_WithNoScriptBesideIt_SaysSoAndStops()
    {
        var folder = Path.Combine(Path.GetTempPath(), "darling-launcher-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(folder);
        try
        {
            var launcher = Path.Combine(folder, "Install-Darling.cmd");
            File.Copy(PathTo("Darling", "tools", "Install-Darling.cmd"), launcher);

            var startInfo = new ProcessStartInfo("cmd.exe", $"/d /c \"\"{launcher}\" -Network\"")
            {
                RedirectStandardInput = true,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true,
            };
            using var process = Process.Start(startInfo)!;
            process.StandardInput.Close();
            var stdout = process.StandardOutput.ReadToEnd();
            Assert.True(process.WaitForExit(60_000), "the launcher did not exit");

            Assert.Equal(1, process.ExitCode);
            Assert.Contains("install-darling.ps1 was not found beside this file", stdout, StringComparison.Ordinal);
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }

    private static List<string> Run(string script) => DarlingInstallerConfigStepTests.RunWindowsPowerShell(script);
}
