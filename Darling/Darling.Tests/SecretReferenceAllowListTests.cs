/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Security.Principal;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using Edit = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpServerAdminTools;

namespace Darling.Tests;

/* #1776 own-store: the seed fact mints its own scratch database through ScratchPostgres and never touches another one. */

/// <summary>
/// A reference only the store holds is resolved only when the host approved it, for that slot of that row and the host and port the row
/// names (#11725). The list is a file beside the service's key files, so each fact makes its own folder that does not exist yet (the
/// service makes it owner-only) and puts back the process-wide list.
/// </summary>
[Collection("darling-owned-secrets")]
public sealed class SecretReferenceAllowListTests : IDisposable
{
    private const string Variable = "DARLING_TEST_REF_ALLOW_11725";
    private const string VariableValue = "resolved-value-11725-Q7";

    private readonly string _root = Path.Combine(Path.GetTempPath(), "darling-allow-ref-" + Guid.NewGuid().ToString("N"));
    private readonly DarlingSecretReferenceAllowList? _before = DarlingSecretReferenceAllowList.Current;
    private readonly DarlingOwnedSet _ownedBefore = DarlingOwnedSecrets.Current;

    public SecretReferenceAllowListTests()
    {
        Environment.SetEnvironmentVariable(Variable, VariableValue);
        DarlingOwnedSecrets.Set(new DarlingOwnedSet(Array.Empty<string>(), Array.Empty<string>()));
    }

    public void Dispose()
    {
        DarlingSecretReferenceAllowList.Current = _before;
        DarlingOwnedSecrets.Set(_ownedBefore);
        Environment.SetEnvironmentVariable(Variable, null);
        if (Directory.Exists(_root))
        {
            Directory.Delete(_root, recursive: true);
        }
    }

    private string KeyFolder => Path.Combine(_root, "keys");

    private static MonitoredServer StoreRow(string reference, string name = "alpha", string host = "alpha.example.test", bool declaredByFile = false) => new()
    {
        Name = name,
        Host = host,
        Auth = "sql",
        Username = "monitor",
        EncryptedPassword = reference,
        EncryptedPasswordDeclaredByFile = declaredByFile,
    };

    /// <summary>The registry row the service would hold for <paramref name="server"/>: the identity the approval is bound to.</summary>
    private static RegistryReferenceRow RegistryRowOf(MonitoredServer server) =>
        new(server.ServerId, server.Name, server.ConnectionIdentity.Host, null, false, null, server.ConnectionIdentity.Port, server.EncryptedPassword, null, null);

    private static SecretReferenceApproval PasswordApprovalOf(MonitoredServer server) =>
        DarlingSecretReferenceAllowList.ApprovalsOf(RegistryRowOf(server)).Single();

    [Fact]
    public void AnUndeclaredStoreReference_IsRefused_WithTheApproveCommand_AndNeverResolved()
    {
        DarlingSecretReferenceAllowList.Current = new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance);
        var row = StoreRow("env:" + Variable);

        var ex = Assert.Throws<InvalidOperationException>(() => DarlingSecrets.ResolvePassword(row, out _));

        Assert.Contains("--allow-secret-ref", ex.Message, StringComparison.Ordinal);
        Assert.Contains("--server id:" + row.ServerId, ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(VariableValue, ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(Variable, ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void AnApprovedStoreReference_Resolves_WithoutARestart()
    {
        var list = new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance);
        DarlingSecretReferenceAllowList.Current = list;
        var row = StoreRow("env:" + Variable);
        Assert.Throws<InvalidOperationException>(() => DarlingSecrets.ResolvePassword(row, out _));

        /* The verb runs in another process: it writes the file, and the held list reads it again on the next miss. */
        var exit = DarlingCliCommands.ApproveForServer([RegistryRowOf(row)], "alpha", "env:" + Variable, KeyFolder, new StringWriter(), new StringWriter());
        Assert.Equal(0, exit);

        Assert.Equal(VariableValue, DarlingSecrets.ResolvePassword(row, out _));
    }

    [Fact]
    public void AnApprovalIsBoundToItsRow_ASecondRowAtAnotherHost_IsRefused_AndSoIsTheRowMovedToAnotherPort()
    {
        DarlingSecretReferenceAllowList.Current = new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance);
        var approved = StoreRow("env:" + Variable);
        Assert.Equal(0, DarlingCliCommands.ApproveForServer([RegistryRowOf(approved)], "alpha", "env:" + Variable, KeyFolder, new StringWriter(), new StringWriter()));
        Assert.Equal(VariableValue, DarlingSecrets.ResolvePassword(approved, out _));

        /* A store owner adds a row that points at their own host and carries the reference the host approved for another server. */
        var second = StoreRow("env:" + Variable, name: "beta", host: "elsewhere.example.test");
        var refused = Assert.Throws<InvalidOperationException>(() => DarlingSecrets.ResolvePassword(second, out _));
        Assert.Contains("--allow-secret-ref", refused.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(VariableValue, refused.Message, StringComparison.Ordinal);

        /* The approved server itself, moved to another port: the approval was for the address it had. */
        var moved = StoreRow("env:" + Variable);
        moved.Port = 5555;
        Assert.Throws<InvalidOperationException>(() => DarlingSecrets.ResolvePassword(moved, out _));

        /* The first row still connects. */
        Assert.Equal(VariableValue, DarlingSecrets.ResolvePassword(approved, out _));
    }

    [Fact]
    public void AReferenceDarlingJsonDeclares_NeedsNoApproval()
    {
        DarlingSecretReferenceAllowList.Current = new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance);

        Assert.Equal(VariableValue, DarlingSecrets.ResolvePassword(StoreRow("env:" + Variable, declaredByFile: true), out _));
    }

    [Fact]
    public void AnApprovalForARowThatDoesNotHoldTheReference_ChangesNothing()
    {
        var row = StoreRow("env:" + Variable);

        var exit = DarlingCliCommands.ApproveForServer([RegistryRowOf(row)], "alpha", "env:SOMETHING_ELSE", KeyFolder, new StringWriter(), new StringWriter());

        Assert.Equal(1, exit);
        Assert.False(File.Exists(Path.Combine(KeyFolder, DarlingSecretReferenceAllowList.FileName)));
    }

    [Fact]
    public void AddServerWithAReference_ApprovesTheRowsItWrote_AndNotAnotherRowWithTheSameReference()
    {
        var written = StoreRow("env:" + Variable);
        var older = StoreRow("env:" + Variable, name: "beta", host: "elsewhere.example.test");

        var failure = DarlingCliCommands.ApproveStoredReferencesOfNewRows([RegistryRowOf(written)], ["env:" + Variable], KeyFolder);

        Assert.Null(failure);
        var list = new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance);
        Assert.Null(list.Problem);
        Assert.True(list.IsApproved(PasswordApprovalOf(written)));
        Assert.False(list.IsApproved(PasswordApprovalOf(older)));
    }

    [Fact]
    public void ARequestsReferences_AreTheEnvAndFileOnes()
    {
        var json = "[{\"host\":\"alpha.example.test\",\"auth\":\"sql\",\"username\":\"monitor\",\"password\":\"env:" + Variable + "\"},"
            + "{\"host\":\"beta.example.test\",\"auth\":\"sql\",\"username\":\"monitor\",\"password\":\"a literal\"}]";

        Assert.Equal(["env:" + Variable], DarlingCliCommands.SecretReferencesIn(json));
    }

    [Fact]
    public void AListWithNoApprovals_IsAFileEveryReaderAccepts_AndOneApprovalCanBeAddedToIt()
    {
        DarlingSecretReferenceAllowList.Current = new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance);
        var row = StoreRow("env:" + Variable);

        /* What the first start writes when the registry holds no reference (#11725): on Linux an empty list was a 0-byte file, which the
           loader refuses, so every later add and approve failed. */
        Assert.Null(DarlingSecretReferenceAllowList.Write(KeyFolder, [], replaceExisting: false, NullLogger.Instance));
        var path = Path.Combine(KeyFolder, DarlingSecretReferenceAllowList.FileName);
        Assert.True(new FileInfo(path).Length > 0);
        Assert.Null(new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance).Problem);
        Assert.Throws<InvalidOperationException>(() => DarlingSecrets.ResolvePassword(row, out _));

        var exit = DarlingCliCommands.ApproveForServer([RegistryRowOf(row)], "alpha", "env:" + Variable, KeyFolder, new StringWriter(), new StringWriter());

        Assert.Equal(0, exit);
        Assert.Equal(VariableValue, DarlingSecrets.ResolvePassword(row, out _));
    }

    [Fact]
    public void ASmtpReferenceTheStoreHoldsAlone_IsRefused_AndOneDarlingJsonDeclaresResolves()
    {
        var undeclared = new SmtpConfig { Host = "mail.example.test", Port = 587, UseSsl = true, Username = "mailer", EncryptedPassword = "env:" + Variable };

        var ex = Assert.Throws<InvalidOperationException>(() => DarlingSecrets.ResolveSmtpPassword(undeclared));
        Assert.DoesNotContain(VariableValue, ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(Variable, ex.Message, StringComparison.Ordinal);

        var declared = new SmtpConfig
        {
            Host = "mail.example.test", Port = 587, UseSsl = true, Username = "mailer", EncryptedPassword = "env:" + Variable, EncryptedPasswordDeclaredByFile = true,
        };
        Assert.Equal(VariableValue, DarlingSecrets.ResolveSmtpPassword(declared));
    }

    [Fact]
    public void OnWindows_TheListIsWrittenFor_TheAccountTheServiceIsRegisteredUnder_NotTheOneRunningTheVerb()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "File ACLs by account are Windows-only.");
        var service = new SecurityIdentifier(WellKnownSidType.LocalServiceSid, null);
        var row = StoreRow("env:" + Variable);
        try
        {
            DarlingCliCommands.HardenForRegisteredServiceAccount(_ => service);
            var exit = DarlingCliCommands.ApproveReferences(KeyFolder, [PasswordApprovalOf(row)], new StringWriter(), new StringWriter());

            Assert.Equal(0, exit);
            Assert.True(DarlingFileSecurity.GrantsHardenedAccount(Path.Combine(KeyFolder, DarlingSecretReferenceAllowList.FileName)));
        }
        finally
        {
            DarlingFileSecurity.HardenForAccount(WindowsIdentity.GetCurrent().User!);
        }
    }

    [Fact]
    public async Task TheFirstStartSeed_BindsEachReferenceToTheRowThatHoldsIt_AndAnEmptyRegistryMakesAListThatTakesAnApproval()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the seed test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var ownerString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        await using (var connection = new NpgsqlConnection(ownerString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, null, ct);
        }

        await using var owner = NpgsqlDataSource.Create(ownerString);

        /* An empty registry first: the seed makes a list, and a reference approved after it is used. */
        var emptyFolder = Path.Combine(_root, "empty");
        await DarlingSecretReferenceAllowList.SeedIfAbsentAsync(emptyFolder, owner, NullLogger.Instance, ct);
        var emptyList = new DarlingSecretReferenceAllowList(emptyFolder, NullLogger.Instance);
        Assert.Null(emptyList.Problem);
        var row = StoreRow("env:" + Variable);
        Assert.Equal(0, DarlingCliCommands.ApproveForServer([RegistryRowOf(row)], "alpha", "env:" + Variable, emptyFolder, new StringWriter(), new StringWriter()));
        Assert.True(emptyList.IsApproved(PasswordApprovalOf(row)));

        ConnectionProbeResult Reachable() => new(true, 15, 3, "Enterprise", false, false, false, true, null);
        var added = await Edit.AddServersFromHostCommandLineAsync(
            owner, "[{\"host\":\"alpha.example.test\",\"auth\":\"sql\",\"username\":\"monitor\",\"password\":\"env:" + Variable + "\"}]",
            probe: (_, _) => Task.FromResult(Reachable()));
        Assert.Contains("\"added\":1", added.Replace(" ", string.Empty), StringComparison.Ordinal);
        await using (var command = owner.CreateCommand(
            "UPDATE config.config_monitored_servers SET remediation_encrypted_password = 'file:/run/secrets/remediation', hypothetical_index_encrypted_password = 'env:HYPO_SLOT'"))
        {
            await command.ExecuteNonQueryAsync(ct);
        }

        await DarlingSecretReferenceAllowList.SeedIfAbsentAsync(KeyFolder, owner, NullLogger.Instance, ct);

        async Task<List<RegistryReferenceRow>> Registry()
        {
            await using var connection = await owner.OpenConnectionAsync(ct);
            return await DarlingSecretReferenceAllowList.ReadRegistryAsync(connection, ct);
        }

        var list = new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance);
        var approvals = (await Registry()).SelectMany(DarlingSecretReferenceAllowList.ApprovalsOf).ToList();
        Assert.Equal(3, approvals.Count);
        Assert.All(approvals, a => Assert.True(list.IsApproved(a)));
        Assert.False(list.IsApproved(approvals[0] with { Reference = "env:NOT_STORED" }));

        /* A row moved to another host after the seed is no longer the row the seed approved. */
        await using (var command = owner.CreateCommand("UPDATE config.config_monitored_servers SET host = 'moved.example.test'"))
        {
            await command.ExecuteNonQueryAsync(ct);
        }

        Assert.All((await Registry()).SelectMany(DarlingSecretReferenceAllowList.ApprovalsOf), a => Assert.False(list.IsApproved(a)));

        /* A file that is there is never seeded over: a reference written later stays unapproved. */
        await using (var command = owner.CreateCommand("UPDATE config.config_monitored_servers SET hypothetical_index_encrypted_password = 'env:LATER_ROW'"))
        {
            await command.ExecuteNonQueryAsync(ct);
        }

        await DarlingSecretReferenceAllowList.SeedIfAbsentAsync(KeyFolder, owner, NullLogger.Instance, ct);
        var later = (await Registry()).SelectMany(DarlingSecretReferenceAllowList.ApprovalsOf).Single(a => a.Reference == "env:LATER_ROW");
        Assert.False(new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance).IsApproved(later));
    }
}
