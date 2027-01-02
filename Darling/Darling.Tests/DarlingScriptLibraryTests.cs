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

/// <summary>#14535: the check each Windows install script makes on darling-install-common.ps1 before it loads it. Every run
/// uses only the top of a script, up to the load, in a folder of its own, so no install step can run.</summary>
[Trait("Platform", "Windows")]
public sealed class DarlingScriptLibraryTests
{
    private const string Library = "darling-install-common.ps1";
    private const string LoadLine = ". ([scriptblock]::Create([System.IO.File]::ReadAllText($libraryPath)))\r\n";

    [Theory]
    [InlineData("install-darling.ps1", "powershell.exe")]
    [InlineData("upgrade-darling.ps1", "powershell.exe")]
    [InlineData("uninstall-darling.ps1", "powershell.exe")]
    [InlineData("install-darling.ps1", "pwsh")]
    [InlineData("upgrade-darling.ps1", "pwsh")]
    [InlineData("uninstall-darling.ps1", "pwsh")]
    public void TheScript_LoadsThePlainLibraryBesideIt_AndStopsOnAMissingOrLinkedOne(string scriptName, string shell)
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Windows PowerShell scripts");

        var folder = Directory.CreateTempSubdirectory("darling-14535-").FullName;
        var library = Path.Combine(folder, Library);
        var elsewhere = Path.Combine(folder, "elsewhere");
        try
        {
            /* A library in the current folder is never the one that loads. */
            Directory.CreateDirectory(elsewhere);
            File.WriteAllText(Path.Combine(elsewhere, Library), "'loaded the wrong one'");
            var script = Path.Combine(folder, scriptName);
            File.WriteAllText(script, LoaderOf(scriptName) + "'loaded=' + [bool](Get-Command Get-DarlingMsiInstallRefusal -CommandType Function)\r\n");

            var (missingCode, missing) = Run(shell, script, elsewhere);
            Assert.Equal(1, missingCode);
            Assert.Contains(Library + " is missing", missing, StringComparison.Ordinal);
            Assert.DoesNotContain("loaded", missing, StringComparison.Ordinal);

            /* A junction needs no privilege, where a symbolic link to a file does. */
            var (_, made) = RunProcess("cmd.exe", $"/c mklink /J \"{library}\" \"{elsewhere}\"", folder);
            Assert.True(Directory.Exists(library), made);
            var (linkCode, link) = Run(shell, script, elsewhere);
            Directory.Delete(library);
            Assert.Equal(1, linkCode);
            Assert.Contains("is a folder or a link", link, StringComparison.Ordinal);

            File.Copy(PathTo("Darling", "tools", Library), library);
            var (plainCode, plain) = Run(shell, script, elsewhere);
            Assert.True(plainCode == 0, plain);
            Assert.Equal("loaded=True", plain.Trim());
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }

    /// <summary>Windows PowerShell 5.1 reads [ ] in a dot-sourced path as a wildcard. The session has strict mode on, which an
    /// unsigned script and library must survive too.</summary>
    [Theory]
    [InlineData("install-darling.ps1", "powershell.exe")]
    [InlineData("upgrade-darling.ps1", "powershell.exe")]
    [InlineData("uninstall-darling.ps1", "powershell.exe")]
    [InlineData("install-darling.ps1", "pwsh")]
    public void AFolderNameWithBrackets_LoadsItsOwnLibrary_NotItsNeighbours(string scriptName, string shell)
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Windows PowerShell scripts");

        var parent = Directory.CreateTempSubdirectory("darling-14535-").FullName;
        try
        {
            var folder = Directory.CreateDirectory(Path.Combine(parent, "a[1]")).FullName;
            var neighbour = Directory.CreateDirectory(Path.Combine(parent, "a1")).FullName;
            File.WriteAllText(Path.Combine(neighbour, Library), "'loaded the wrong one'");
            File.Copy(PathTo("Darling", "tools", Library), Path.Combine(folder, Library));
            File.WriteAllText(Path.Combine(folder, scriptName), LoaderOf(scriptName) + "'loaded=' + [bool](Get-Command Get-DarlingMsiInstallRefusal -CommandType Function)\r\n");

            var (code, output) = RunProcess(
                shell,
                $"-NoProfile -NonInteractive -ExecutionPolicy Bypass -Command \"Set-StrictMode -Version 3; Set-Location -LiteralPath '{folder}'; .\\{scriptName}\"",
                parent);

            Assert.True(code == 0, output);
            Assert.Equal("loaded=True", output.Trim());
        }
        finally
        {
            Directory.Delete(parent, recursive: true);
        }
    }

    /// <summary>The signature results are passed in, so no certificate is made or trusted on the machine.</summary>
    [Theory]
    [InlineData("install-darling.ps1")]
    [InlineData("upgrade-darling.ps1")]
    [InlineData("uninstall-darling.ps1")]
    public void TheLibraryCheck_WantsTheScriptsOwnSignatureStateAndSigner(string scriptName)
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Windows PowerShell scripts");

        var folder = Directory.CreateTempSubdirectory("darling-14535-").FullName;
        try
        {
            var text = LoaderOf(scriptName);
            var start = text.IndexOf("function Get-DarlingScriptLibraryProblem", StringComparison.Ordinal);
            var function = text[start..text.IndexOf("$libraryPath = ", start, StringComparison.Ordinal)];
            var probe = Path.Combine(folder, "probe.ps1");
            File.WriteAllText(probe, function + "\r\n" + """
                $library = Join-Path $PSScriptRoot 'library.ps1'
                Set-Content -LiteralPath $library -Value '# plain'
                function Test-Pair($name, $scriptStatus, $scriptSigner, $fileStatus, $fileSigner) {
                    $read = {
                        param($path)
                        $isLibrary = $path -ne 'script.ps1'
                        $subject = if ($isLibrary) { $fileSigner } else { $scriptSigner }
                        [pscustomobject]@{
                            Status = [System.Management.Automation.SignatureStatus]$(if ($isLibrary) { $fileStatus } else { $scriptStatus })
                            SignerCertificate = $(if ($subject) { [pscustomobject]@{ Subject = $subject } } else { $null })
                        }
                    }
                    "$name=" + ($null -eq (Get-DarlingScriptLibraryProblem 'script.ps1' $library $read))
                }
                Test-Pair 'same-signer' 'Valid' 'CN=A' 'Valid' 'CN=A'
                Test-Pair 'both-unsigned' 'NotSigned' $null 'NotSigned' $null
                Test-Pair 'root-not-trusted-for-both' 'UnknownError' 'CN=A' 'UnknownError' 'CN=A'
                Test-Pair 'unsigned-library' 'Valid' 'CN=A' 'NotSigned' $null
                Test-Pair 'other-signer' 'Valid' 'CN=A' 'Valid' 'CN=B'
                Test-Pair 'untrusted-library' 'Valid' 'CN=A' 'UnknownError' 'CN=A'
                Test-Pair 'changed-library' 'Valid' 'CN=A' 'HashMismatch' 'CN=A'
                Test-Pair 'both-changed' 'HashMismatch' 'CN=A' 'HashMismatch' 'CN=A'
                Test-Pair 'signed-library-only' 'NotSigned' $null 'Valid' 'CN=A'
                """);

            var (code, output) = Run("powershell.exe", probe, folder);

            Assert.True(code == 0, output);
            Assert.Equal(
                new List<string>
                {
                    "same-signer=True", "both-unsigned=True", "root-not-trusted-for-both=True", "unsigned-library=False", "other-signer=False",
                    "untrusted-library=False", "changed-library=False", "both-changed=False", "signed-library-only=False",
                },
                output.Split('\n').Select(line => line.Trim()).Where(line => line.Length > 0).ToList());
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }

    private static string LoaderOf(string scriptName)
    {
        var text = ReadRepoFile("Darling", "tools", scriptName);
        var end = text.IndexOf(LoadLine, StringComparison.Ordinal);
        Assert.True(end > 0, $"{scriptName} does not load its library");
        return text[..(end + LoadLine.Length)];
    }

    private static (int Code, string Output) Run(string shell, string script, string workingFolder) =>
        RunProcess(shell, $"-NoProfile -NonInteractive -ExecutionPolicy Bypass -File \"{script}\"", workingFolder);

    private static (int Code, string Output) RunProcess(string fileName, string arguments, string workingFolder)
    {
        var start = WindowsPowerShellStartInfo.Create(fileName, arguments);
        start.WorkingDirectory = workingFolder;
        using var process = Process.Start(start)!;
        var stdout = process.StandardOutput.ReadToEndAsync();
        var stderr = process.StandardError.ReadToEndAsync();
        if (!process.WaitForExit(120_000))
        {
            process.Kill(entireProcessTree: true);
            Assert.Fail($"{fileName} did not exit within 120 seconds");
        }

        return (process.ExitCode, stdout.GetAwaiter().GetResult() + stderr.GetAwaiter().GetResult());
    }
}
