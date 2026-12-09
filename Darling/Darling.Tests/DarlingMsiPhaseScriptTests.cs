/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;
using static Darling.Tests.DarlingInstallerConfigStepTests;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// The MSI package's hooks in the install scripts (#6480). Each probe pulls the function out of the script as it ships and runs it
/// under <c>powershell.exe</c> (Windows PowerShell 5.1) with stand-in facts: no script is run whole, no service, group, ACL, firewall
/// rule or registry value is touched. How the phases are stitched into the script's steps is proved by the package's own install
/// legs on a Windows runner, not here.
/// </summary>
// #9686: Starts powershell.exe or cmd.exe to run the Windows install and deploy scripts, and only Windows has them.
[Trait("Platform", "Windows")]
public sealed class DarlingMsiPhaseScriptTests
{
    private static string Install => ReadRepoFile("Darling", "tools", "install-darling.ps1");




    /// <summary>
    /// -WebDashboard (the MSI's WEBDASHBOARD=1) seeds web.enabled and an encrypted web token in the minimal darling.json the installer
    /// writes: the web host refuses to start without a token, so web.enabled alone gave a dashboard that never started. The service's own
    /// loader and token check accept the file, tokenless loopback stays off, and a second run leaves the first token alone. Without the
    /// switch the web block holds only allowAdminWrites (a new install keeps the web admin writes on).
    /// </summary>
    [Fact]
    public void WebDashboard_SeedsAnEncryptedWebToken_ThatTheWebHostAccepts_AndOtherwiseNothingChanges()
    {
        var folder = Directory.CreateTempSubdirectory("darling-msi-config-").FullName;
        try
        {
            var withWeb = Path.Combine(folder, "with-web.json");
            var without = Path.Combine(folder, "without.json");
            var lines = RunWindowsPowerShell(
                ExtractFunction(Install, "New-DarlingWebEncryptedToken") + "\n"
                + ExtractFunction(Install, "New-DarlingMinimalConfigText") + "\n"
                + ExtractFunction(Install, "Write-DarlingMinimalConfig") + "\n"
                + ExtractFunction(Install, "Initialize-DarlingMinimalConfig") + "\n"
                + $"'first-wrote=' + (Initialize-DarlingMinimalConfig '{withWeb}' $true)\n"
                + GrantTestAccountRead(withWeb)
                + $"$firstText = [System.IO.File]::ReadAllText('{withWeb}')\n"
                + $"'second-wrote=' + (Initialize-DarlingMinimalConfig '{withWeb}' $true)\n"
                + $"'second-keeps-file=' + ($firstText -ceq [System.IO.File]::ReadAllText('{withWeb}'))\n"
                + $"'plain-wrote=' + (Initialize-DarlingMinimalConfig '{without}' $false)\n"
                + GrantTestAccountRead(without));
            Assert.Equal(["first-wrote=True", "second-wrote=False", "second-keeps-file=True", "plain-wrote=True"], lines);

            var seeded = DarlingConfig.Parse(File.ReadAllText(withWeb));
            Assert.True(seeded.Web.Enabled);
            Assert.True(seeded.Web.AllowAdminWrites);
            Assert.False(seeded.Web.AllowTokenlessLoopback);
            Assert.Empty(seeded.Servers);
            Assert.True(seeded.Postgres.Managed);
            Assert.Empty(seeded.Validate());
            Assert.False(string.IsNullOrWhiteSpace(seeded.Web.Network?.EncryptedToken));
            Assert.True(string.IsNullOrWhiteSpace(seeded.Web.Network?.Token));

            // The service decrypts it with its own DPAPI entropy and the web host starts on it: no refusal, no missing-token line.
            var resolved = DarlingWebHostService.ResolveLoopbackOnlyToken(
                seeded.Web.Network, seeded.Web.AllowTokenlessLoopback, NullLogger.Instance);
            Assert.False(resolved.Refuse);
            Assert.False(resolved.MissingToken);
            Assert.Null(resolved.TokenProblem);
            Assert.Equal(32, resolved.Token.Length);
            Assert.Equal(resolved.Token, DarlingSecrets.Unprotect(seeded.Web.Network!.EncryptedToken!));

            var plain = DarlingConfig.Parse(File.ReadAllText(without));
            // A new install keeps web admin writes on even when the dashboard is switched on later: the key is written, the dashboard stays off.
            Assert.False(plain.Web.Enabled);
            Assert.True(plain.Web.AllowAdminWrites);
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }

    /// <summary>
    /// The minimal darling.json is created with a protected DACL holding SYSTEM and Administrators only, so the encrypted web token in it is
    /// never readable through the install tree's inherited Users read, even when the run stops before step 4b rebuilds the ACL.
    /// </summary>
    [Fact]
    public void TheMinimalConfig_IsCreatedProtected_WithNoUsersOrEveryoneEntry()
    {
        var folder = Directory.CreateTempSubdirectory("darling-msi-acl-").FullName;
        try
        {
            var path = Path.Combine(folder, "darling.json");
            var lines = RunWindowsPowerShell(
                ExtractFunction(Install, "New-DarlingWebEncryptedToken") + "\n"
                + ExtractFunction(Install, "New-DarlingMinimalConfigText") + "\n"
                + ExtractFunction(Install, "Write-DarlingMinimalConfig") + "\n"
                + $"Write-DarlingMinimalConfig '{path}' $true\n"
                + $"$acl = Get-Acl -LiteralPath '{path}'\n"
                + "$sids = @($acl.Access | ForEach-Object { $_.IdentityReference.Translate([System.Security.Principal.SecurityIdentifier]).Value } | Sort-Object)\n"
                + "'protected=' + $acl.AreAccessRulesProtected\n"
                + "'sids=' + ($sids -join ';')\n"
                + "'broad=' + @($sids | Where-Object { $_ -in 'S-1-5-32-545', 'S-1-1-0', 'S-1-5-11', 'S-1-5-4' }).Count\n");
            Assert.Equal(["protected=True", "sids=S-1-5-18;S-1-5-32-544", "broad=0"], lines);
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }




}
