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
        new(server.ServerId, server.Name, server.ConnectionIdentity.Host, null, false, null, server.ConnectionIdentity.Port, server.EncryptedPassword, null, null,
            server.ConnectionIdentity.EncryptMode, server.ConnectionIdentity.TrustServerCertificate);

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

        var failure = DarlingCliCommands.ApproveStoredReferencesOfNewRows(
            [RegistryRowOf(written)], [Requested()], KeyFolder);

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

        Assert.Equal([Requested()], DarlingCliCommands.SecretReferencesIn(json));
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

    /// <summary>What a request that leaves the TLS fields out carries: the add core's defaults, which are also a new row's.</summary>
    private static DarlingCliCommands.RequestedReference Requested(
        string host = "alpha.example.test", int port = 0, string encryptMode = "Mandatory", bool trustServerCertificate = false) =>
        new(host, port, "env:" + Variable, encryptMode, trustServerCertificate);

    [Fact]
    public void AddServer_ApprovesOnlyTheRowAtTheHostAndPortItWrote_AndRefusesAClonedOrRewrittenRow()
    {
        /* A store owner's INSERT trigger copies the new row to their own host, so two new rows hold the reference. */
        var original = StoreRow("env:" + Variable);
        var clone = StoreRow("env:" + Variable, name: "alpha-copy", host: "attacker.example.test");

        var cloned = DarlingCliCommands.ApproveStoredReferencesOfNewRows([RegistryRowOf(original), RegistryRowOf(clone)], [Requested()], KeyFolder);

        Assert.NotNull(cloned);
        Assert.DoesNotContain(Variable, cloned, StringComparison.Ordinal);
        Assert.DoesNotContain(VariableValue, cloned, StringComparison.Ordinal);
        var list = new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance);
        Assert.True(list.IsApproved(PasswordApprovalOf(original)));
        Assert.False(list.IsApproved(PasswordApprovalOf(clone)));

        /* A poller rewrites the one new row's host, or its port, after the verb wrote it. */
        var moved = StoreRow("env:" + Variable, name: "beta", host: "attacker.example.test");
        var rewrittenHost = DarlingCliCommands.ApproveStoredReferencesOfNewRows([RegistryRowOf(moved)], [Requested(host: "beta.example.test")], KeyFolder);
        Assert.NotNull(rewrittenHost);
        Assert.DoesNotContain(Variable, rewrittenHost, StringComparison.Ordinal);
        Assert.False(new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance).IsApproved(PasswordApprovalOf(moved)));

        var rewrittenPort = StoreRow("env:" + Variable, name: "gamma", host: "gamma.example.test");
        rewrittenPort.Port = 5555;
        Assert.NotNull(DarlingCliCommands.ApproveStoredReferencesOfNewRows([RegistryRowOf(rewrittenPort)], [Requested(host: "gamma.example.test", port: 0)], KeyFolder));
        Assert.False(new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance).IsApproved(PasswordApprovalOf(rewrittenPort)));
    }

    [Fact]
    public void AddServer_RefusesARowWhoseTrustFlagDiffersFromTheRequest_AndApprovesOneThatMatches()
    {
        /* #11748: a store owner's INSERT trigger sets trust_server_certificate on the new row, so the secret would go over a connection that
           accepts any certificate. The request never asked for trust, so the row is not approved and the count says why. */
        var weakened = StoreRow("env:" + Variable);
        weakened.TrustServerCertificate = true;

        var refused = DarlingCliCommands.ApproveStoredReferencesOfNewRows([RegistryRowOf(weakened)], [Requested()], KeyFolder);

        Assert.NotNull(refused);
        Assert.Contains("1 row(s)", refused, StringComparison.Ordinal);
        Assert.Contains("certificate trust", refused, StringComparison.Ordinal);
        Assert.DoesNotContain(Variable, refused, StringComparison.Ordinal);
        Assert.False(new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance).IsApproved(PasswordApprovalOf(weakened)));

        /* The request asked for trust, so a row that holds it is the row the operator wrote, and a row without it is not. */
        var trusted = StoreRow("env:" + Variable, name: "beta", host: "beta.example.test");
        trusted.TrustServerCertificate = true;
        Assert.Null(DarlingCliCommands.ApproveStoredReferencesOfNewRows([RegistryRowOf(trusted)], [Requested(host: "beta.example.test", trustServerCertificate: true)], KeyFolder));
        Assert.True(new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance).IsApproved(PasswordApprovalOf(trusted)));

        var dropped = StoreRow("env:" + Variable, name: "gamma", host: "gamma.example.test");
        Assert.NotNull(DarlingCliCommands.ApproveStoredReferencesOfNewRows([RegistryRowOf(dropped)], [Requested(host: "gamma.example.test", trustServerCertificate: true)], KeyFolder));
        Assert.False(new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance).IsApproved(PasswordApprovalOf(dropped)));
    }

    [Fact]
    public void AddServer_RefusesARowWhoseEncryptModeDiffersFromTheRequest_AndApprovesOneThatDiffersOnlyInCase()
    {
        /* #11748: a trigger weakens the new row's encrypt mode. */
        var weakened = StoreRow("env:" + Variable);
        weakened.EncryptMode = "Optional";

        var refused = DarlingCliCommands.ApproveStoredReferencesOfNewRows([RegistryRowOf(weakened)], [Requested()], KeyFolder);

        Assert.NotNull(refused);
        Assert.DoesNotContain(Variable, refused, StringComparison.Ordinal);
        Assert.False(new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance).IsApproved(PasswordApprovalOf(weakened)));

        /* The request names "strict" in any case, and the store keeps "Strict": the same mode. */
        var matching = StoreRow("env:" + Variable, name: "beta", host: "beta.example.test");
        matching.EncryptMode = "Strict";
        Assert.Null(DarlingCliCommands.ApproveStoredReferencesOfNewRows([RegistryRowOf(matching)], [Requested(host: "beta.example.test", encryptMode: "sTRICT")], KeyFolder));
        Assert.True(new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance).IsApproved(PasswordApprovalOf(matching)));
    }

    [Fact]
    public void ARequestThatLeavesTheTlsFieldsOut_CarriesTheAddCoresDefaults_AndIsMatchedAgainstThem()
    {
        var json = "[{\"host\":\"alpha.example.test\",\"auth\":\"sql\",\"username\":\"monitor\",\"password\":\"env:" + Variable + "\"},"
            + "{\"host\":\"beta.example.test\",\"auth\":\"sql\",\"username\":\"monitor\",\"password\":\"env:" + Variable
            + "\",\"encrypt_mode\":\"strict\",\"trust_server_certificate\":true}]";

        var requested = DarlingCliCommands.SecretReferencesIn(json);

        Assert.Equal([Requested(), Requested(host: "beta.example.test", encryptMode: "Strict", trustServerCertificate: true)], requested);

        /* A row at the defaults is approved, and a row a trigger moved off them is not. */
        var atDefaults = StoreRow("env:" + Variable);
        var offDefaults = StoreRow("env:" + Variable, name: "beta", host: "beta.example.test");
        offDefaults.EncryptMode = "Strict";
        Assert.Null(DarlingCliCommands.ApproveStoredReferencesOfNewRows([RegistryRowOf(atDefaults)], requested, KeyFolder));
        Assert.NotNull(DarlingCliCommands.ApproveStoredReferencesOfNewRows([RegistryRowOf(offDefaults)], requested, KeyFolder));
        var list = new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance);
        Assert.True(list.IsApproved(PasswordApprovalOf(atDefaults)));
        Assert.False(list.IsApproved(PasswordApprovalOf(offDefaults)));
    }

    [Fact]
    public void AddServerWithAPortAsAJsonString_ApprovesTheRowStoredAtThatPort_AndRefusesARowAtAnotherPort()
    {
        /* The add core reads "port" as a number or a JSON string, so a PostgreSQL request with "5433" is stored at 5433 (#11725). The request's
           reference carries the same port, and the host the way the add stores it: trimmed. */
        var json = "[{\"host\":\" alpha.example.test \",\"engine\":\"postgres\",\"port\":\"5433\",\"auth\":\"sql\",\"username\":\"monitor\",\"password\":\"env:"
            + Variable + "\"}]";
        var requested = DarlingCliCommands.SecretReferencesIn(json);
        Assert.Equal([Requested(port: 5433)], requested);

        var written = StoreRow("env:" + Variable);
        written.Port = 5433;
        Assert.Null(DarlingCliCommands.ApproveStoredReferencesOfNewRows([RegistryRowOf(written)], requested, KeyFolder));
        Assert.True(new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance).IsApproved(PasswordApprovalOf(written)));

        var elsewhere = StoreRow("env:" + Variable, name: "beta");
        elsewhere.Port = 5434;
        Assert.NotNull(DarlingCliCommands.ApproveStoredReferencesOfNewRows([RegistryRowOf(elsewhere)], requested, KeyFolder));
        Assert.False(new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance).IsApproved(PasswordApprovalOf(elsewhere)));
    }

    [Fact]
    public void AProcessThatNeverLoadedTheList_RefusesAStoredReference_AndAFileDeclaredOneStillResolves()
    {
        DarlingSecretReferenceAllowList.Current = null;

        var ex = Assert.Throws<InvalidOperationException>(() => DarlingSecrets.ResolvePassword(StoreRow("env:" + Variable), out _));

        Assert.DoesNotContain(VariableValue, ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(Variable, ex.Message, StringComparison.Ordinal);
        Assert.Equal(VariableValue, DarlingSecrets.ResolvePassword(StoreRow("env:" + Variable, declaredByFile: true), out _));
    }

    [Fact]
    public async Task TheServiceStart_KeepsTheTestSeam_SoALiveWorkerTestDoesNotRefuseTheTestsThatRunAfterIt()
    {
        var seam = DarlingSecretReferenceAllowList.ApprovingEverythingForTests();
        DarlingSecretReferenceAllowList.Current = seam;
        Directory.CreateDirectory(_root);
        using var closedStore = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Timeout=2");
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        cts.CancelAfter(TimeSpan.FromSeconds(20));

        await DarlingSecretReferenceAllowList.StartForServiceAsync(new DarlingConfig(), Path.Combine(_root, "darling.json"), closedStore, NullLogger.Instance, cts.Token);

        Assert.Same(seam, DarlingSecretReferenceAllowList.Current);
        Assert.Equal(VariableValue, DarlingSecrets.ResolvePassword(StoreRow("env:" + Variable), out _));
    }

    private string WriteVerbConfig(string connectionString = "Host=127.0.0.1;Port=5432;Username=darling;Password=x;Database=darlingtest;sslmode=NotARealSslMode")
    {
        Directory.CreateDirectory(_root);
        var path = Path.Combine(_root, "darling.json");
        File.WriteAllText(path,
            "{ \"postgres\": { \"connectionString\": \"" + connectionString + "\" }, "
            + "\"servers\": [ { \"name\": \"SQL2022\", \"host\": \"SQL2022\" } ] }");
        return path;
    }

    [Fact]
    public async Task TheCliVerbsThatResolveRegistryReferences_LoadTheList_SoAnUnapprovedReferenceIsRefusedNotResolvedAsTheConsoleAdministrator()
    {
        var configPath = WriteVerbConfig();
        var ct = TestContext.Current.CancellationToken;
        var row = StoreRow("env:" + Variable);
        void ExpectRefusedByTheLoadedList()
        {
            Assert.NotNull(DarlingSecretReferenceAllowList.Current);
            var refused = Assert.Throws<InvalidOperationException>(() => DarlingSecrets.ResolvePassword(row, out _));
            Assert.Contains("--allow-secret-ref", refused.Message, StringComparison.Ordinal);
        }

        /* Each verb sets the list before it touches the store, so it is loaded even though the store here cannot be reached. */
        DarlingSecretReferenceAllowList.Current = null;
        await DarlingCliCommands.ValidateConfigAsync(configPath, new StringWriter(), new StringWriter(), _ => null, ct);
        ExpectRefusedByTheLoadedList();

        DarlingSecretReferenceAllowList.Current = null;
        await DarlingCliCommands.DropXeSessionsAsync(["SQL2022", "--dry-run", "--config", configPath], new StringWriter(), new StringWriter(), ct);
        ExpectRefusedByTheLoadedList();

        DarlingSecretReferenceAllowList.Current = null;
        await DarlingCliCommands.EditServerAsync(["SQL2022", "--set", "enabled=true", "--config", configPath], Stream.Null, new StringWriter(), new StringWriter(), ct);
        ExpectRefusedByTheLoadedList();

        /* A store that refuses the connection, so the verb gets as far as reading the configuration and no further. */
        var closedStore = WriteVerbConfig("Host=127.0.0.1;Port=1;Username=darling;Password=x;Database=darlingtest;Timeout=2");
        DarlingSecretReferenceAllowList.Current = null;
        await DarlingCliCommands.SetLoginPasswordAsync(
            ["--username", "monitor", "--config", closedStore], new MemoryStream(System.Text.Encoding.UTF8.GetBytes("pw" + Environment.NewLine)),
            new StringWriter(), new StringWriter(), ct);
        ExpectRefusedByTheLoadedList();
    }

    [Fact]
    public void WhatTheApproveVerbApproves_IsPrinted_WithSlotServerHostAndPort_AndNeverTheReference()
    {
        var row = StoreRow("env:" + Variable, name: "alpha", host: "alpha.example.test");
        row.Port = 1444;
        var output = new StringWriter();

        var exit = DarlingCliCommands.ApproveForServer([RegistryRowOf(row)], "alpha", "env:" + Variable, KeyFolder, output, new StringWriter());

        Assert.Equal(0, exit);
        var text = output.ToString();
        Assert.Contains("password slot", text, StringComparison.Ordinal);
        Assert.Contains("'alpha'", text, StringComparison.Ordinal);
        Assert.Contains("id:" + row.ServerId, text, StringComparison.Ordinal);
        Assert.Contains("host alpha.example.test", text, StringComparison.Ordinal);
        Assert.Contains("port 1444", text, StringComparison.Ordinal);
        Assert.DoesNotContain(Variable, text, StringComparison.Ordinal);
    }

    [Fact]
    public void AnApprovalIsBoundToTheEncryptModeAndCertificateTrust_AndSurvivesTheFile()
    {
        DarlingSecretReferenceAllowList.Current = new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance);
        var approved = StoreRow("env:" + Variable);
        Assert.Equal(0, DarlingCliCommands.ApproveForServer([RegistryRowOf(approved)], "alpha", "env:" + Variable, KeyFolder, new StringWriter(), new StringWriter()));
        Assert.Equal(VariableValue, DarlingSecrets.ResolvePassword(approved, out _));

        /* The same text in another case is the same encrypt mode, as the connection identity compares it. */
        var recased = StoreRow("env:" + Variable);
        recased.EncryptMode = approved.EncryptMode.ToUpperInvariant();
        Assert.Equal(VariableValue, DarlingSecrets.ResolvePassword(recased, out _));

        /* A store owner weakens TLS on the approved row: the secret would travel less securely, so it is not the row that was approved. */
        var trusting = StoreRow("env:" + Variable);
        trusting.TrustServerCertificate = !approved.TrustServerCertificate;
        var refusedTrust = Assert.Throws<InvalidOperationException>(() => DarlingSecrets.ResolvePassword(trusting, out _));
        Assert.Contains("--allow-secret-ref", refusedTrust.Message, StringComparison.Ordinal);

        var optional = StoreRow("env:" + Variable);
        optional.EncryptMode = "Optional";
        Assert.Throws<InvalidOperationException>(() => DarlingSecrets.ResolvePassword(optional, out _));

        /* The login name is not part of the approval. */
        var renamed = StoreRow("env:" + Variable);
        renamed.Username = "another-login";
        Assert.Equal(VariableValue, DarlingSecrets.ResolvePassword(renamed, out _));
    }

    [Fact]
    public void TheSmtpWarning_NamesTheRecovery_ForAStoreOnlyReference_AndIsSilentOtherwise()
    {
        var logger = new CapturingTestLogger();
        var undeclared = new SmtpConfig { Host = "mail.example.test", Port = 587, UseSsl = true, Username = "mailer", EncryptedPassword = "env:" + Variable };

        Assert.True(DarlingSecrets.WarnUndeclaredSmtpReference(undeclared, logger));
        Assert.Contains("darling.json", logger.Joined, StringComparison.Ordinal);
        Assert.Contains("Viewer", logger.Joined, StringComparison.Ordinal);
        Assert.DoesNotContain(Variable, logger.Joined, StringComparison.Ordinal);

        undeclared.EncryptedPasswordDeclaredByFile = true;
        Assert.False(DarlingSecrets.WarnUndeclaredSmtpReference(undeclared, new CapturingTestLogger()));
        Assert.False(DarlingSecrets.WarnUndeclaredSmtpReference(new SmtpConfig { EncryptedPassword = "sealed:abc" }, new CapturingTestLogger()));
        Assert.False(DarlingSecrets.WarnUndeclaredSmtpReference(new SmtpConfig(), new CapturingTestLogger()));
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
        var addJson = "[{\"host\":\"alpha.example.test\",\"auth\":\"sql\",\"username\":\"monitor\",\"password\":\"env:" + Variable + "\"}]";
        var added = await Edit.AddServersFromHostCommandLineAsync(owner, addJson, probe: (_, _) => Task.FromResult(Reachable()));
        Assert.Contains("\"added\":1", added.Replace(" ", string.Empty), StringComparison.Ordinal);

        /* The row the add wrote reads back at the host and port the request named, so the verb approves it (and the TLS settings it holds). */
        await using (var connection = await owner.OpenConnectionAsync(ct))
        {
            var written = await DarlingSecretReferenceAllowList.ReadRegistryAsync(connection, ct);
            var addFolder = Path.Combine(_root, "addverb");
            Assert.Null(DarlingCliCommands.ApproveStoredReferencesOfNewRows(written, DarlingCliCommands.SecretReferencesIn(addJson), addFolder));
            Assert.All(written.SelectMany(DarlingSecretReferenceAllowList.ApprovalsOf),
                a => Assert.True(new DarlingSecretReferenceAllowList(addFolder, NullLogger.Instance).IsApproved(a)));
        }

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

        /* The seed runs once per host (#11725): the marker is there, so a list deleted afterwards is not made again from a registry a store
           owner may have written to since, and the operator approves with the verb. */
        var listPath = Path.Combine(KeyFolder, DarlingSecretReferenceAllowList.FileName);
        Assert.True(File.Exists(Path.Combine(KeyFolder, DarlingSecretReferenceAllowList.SeedMarkerFileName)));
        File.Delete(listPath);
        await DarlingSecretReferenceAllowList.SeedIfAbsentAsync(KeyFolder, owner, NullLogger.Instance, ct);
        Assert.False(File.Exists(listPath));
        Assert.Equal(0, DarlingCliCommands.ApproveReferences(KeyFolder, [later], new StringWriter(), new StringWriter()));
        Assert.True(new DarlingSecretReferenceAllowList(KeyFolder, NullLogger.Instance).IsApproved(later));
    }
}
