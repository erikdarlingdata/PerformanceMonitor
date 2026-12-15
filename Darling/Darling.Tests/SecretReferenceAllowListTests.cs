/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using Edit = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpServerAdminTools;

namespace Darling.Tests;

/// <summary>
/// A reference only the store holds is resolved only when the host approved it (#11725). The list is a file beside the service's key
/// files, so each fact makes its own folder that does not exist yet (the service makes it owner-only) and puts back the process-wide list.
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

    private static MonitoredServer StoreRow(string reference, bool declaredByFile = false) => new()
    {
        Name = "alpha",
        Host = "alpha.example.test",
        Auth = "sql",
        Username = "monitor",
        EncryptedPassword = reference,
        EncryptedPasswordDeclaredByFile = declaredByFile,
    };

    [Fact]
    public void AnUndeclaredStoreReference_IsRefused_WithTheApproveCommand_AndNeverResolved()
    {
        DarlingSecretReferenceAllowList.Current = new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance);

        var ex = Assert.Throws<InvalidOperationException>(
            () => DarlingSecrets.ResolvePassword(StoreRow("env:" + Variable), out _));

        Assert.Contains("--allow-secret-ref", ex.Message, StringComparison.Ordinal);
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
        var exit = DarlingCliCommands.AllowSecretRef(["env:" + Variable, "--config", WriteConfig()], new StringWriter(), new StringWriter());
        Assert.Equal(0, exit);

        Assert.Equal(VariableValue, DarlingSecrets.ResolvePassword(row, out _));
    }

    [Fact]
    public void AReferenceDarlingJsonDeclares_NeedsNoApproval()
    {
        DarlingSecretReferenceAllowList.Current = new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance);

        Assert.Equal(VariableValue, DarlingSecrets.ResolvePassword(StoreRow("env:" + Variable, declaredByFile: true), out _));
    }

    [Fact]
    public void AddServerWithAReference_AppendsItToTheApprovedList()
    {
        var json = "[{\"host\":\"alpha.example.test\",\"auth\":\"sql\",\"username\":\"monitor\",\"password\":\"env:" + Variable + "\"},"
            + "{\"host\":\"beta.example.test\",\"auth\":\"sql\",\"username\":\"monitor\",\"password\":\"a literal\"}]";

        var references = DarlingCliCommands.SecretReferencesIn(json);
        var exit = DarlingCliCommands.ApproveReferences(KeyFolder, references, new StringWriter(), new StringWriter());

        Assert.Equal(0, exit);
        Assert.Equal(["env:" + Variable], references);
        var list = new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance);
        Assert.True(list.IsAllowed("env:" + Variable));
        Assert.False(list.IsAllowed("a literal"));
        Assert.Null(list.Problem);
    }

    [Fact]
    public async Task TheFirstStartSeed_ListsTheReferencesTheThreeSlotsHold()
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

        var list = new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance);
        Assert.True(list.IsAllowed("env:" + Variable));
        Assert.True(list.IsAllowed("file:/run/secrets/remediation"));
        Assert.True(list.IsAllowed("env:HYPO_SLOT"));
        Assert.False(list.IsAllowed("env:NOT_STORED"));

        /* A file that is there is never seeded over: a reference written later stays unapproved. */
        await using (var command = owner.CreateCommand("UPDATE config.config_monitored_servers SET hypothetical_index_encrypted_password = 'env:LATER_ROW'"))
        {
            await command.ExecuteNonQueryAsync(ct);
        }

        await DarlingSecretReferenceAllowList.SeedIfAbsentAsync(KeyFolder, owner, NullLogger.Instance, ct);
        Assert.False(new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance).IsAllowed("env:LATER_ROW"));
    }

    /// <summary>A darling.json whose key folder is this fact's: a bring-your-own store puts <c>darling-keys</c> beside the file.</summary>
    private string WriteConfig()
    {
        Directory.CreateDirectory(_root);
        var path = Path.Combine(_root, "darling.json");
        File.WriteAllText(path, "{\"postgres\":{\"managed\":false,\"connectionString\":\"Host=localhost;Database=x\"}}");
        Assert.Equal(Path.Combine(_root, DarlingLogHashKeyFile.BringYourOwnDirectoryName), Path.Combine(_root, "darling-keys"));
        return path;
    }
}
