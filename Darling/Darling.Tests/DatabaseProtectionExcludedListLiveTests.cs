/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every live fact mints its own scratch database through ScratchPostgres and never touches another
   test's rows, so it is deliberately NOT [Collection("live-postgres")]. */

/// <summary>
/// #10465: a database on the server's Excluded Databases list (<c>config.config_monitored_servers.excluded_databases</c>, saved by the server
/// editor and by <c>set_server_excluded_databases</c>) is left out of every database protection surface as soon as the list is saved, including
/// when the newest capture was taken before the save: the MCP and web tool, the Viewer tab, the Viewer card's chip, the fleet card and the
/// Backup Overdue alert. The captures here are seeded before the list names the database, which is what the store holds between a save and
/// the collector's next hourly pass.
/// </summary>
public sealed class DatabaseProtectionExcludedListLiveTests
{
    private const int ServerId = 515171;
    private const string Name = "EXCLUDE-SRV";
    private const int PeerId = 515172;
    private const string PeerName = "EXCLUDE-PEER";

    private static async Task<T> WithStoreAsync<T>(
        Func<NpgsqlConnection, CancellationToken, Task> seed, Func<NpgsqlDataSource, string, CancellationToken, Task<T>> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live excluded-databases protection tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
        await RegisterAsync(connection, ct, ServerId, Name);
        await seed(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        return await body(postgres, scratch.ConnectionString, ct);
    }

    /// <summary>The registry row the reads resolve and the config row that carries the server's list, under one id, with an empty list.</summary>
    private static async Task RegisterAsync(NpgsqlConnection connection, CancellationToken ct, int serverId, string name)
    {
        await DarlingMcpTestData.RegisterServerAsync(connection, serverId, name, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ($1, $2, $3)", serverId, name, name.ToLowerInvariant());
    }

    /// <summary>A database whose facts were recorded the given time before the capture. The defaults leave every fact in date.</summary>
    private static DatabaseProtectionFact Db(
        string name, DateTime capture, TimeSpan? fullAgo = null, TimeSpan? logAgo = null, TimeSpan? checkDbAgo = null,
        string platform = DatabaseProtectionCollector.PlatformNative, string recovery = "FULL",
        string fullState = DatabaseProtectionCollector.BackupRecorded, string logState = DatabaseProtectionCollector.BackupRecorded) =>
        new(name, "ONLINE", recovery, capture.AddDays(-400), null, platform,
            capture - (checkDbAgo ?? TimeSpan.FromDays(2)), DatabaseProtectionCollector.CheckDbChecked,
            fullAgo is { } f ? capture - f : null, fullState,
            logAgo is { } l ? capture - l : null, logState);

    /// <summary>A full backup 30 days old: overdue on the full backup only.</summary>
    private static DatabaseProtectionFact OldFull(string name, DateTime capture) =>
        Db(name, capture, TimeSpan.FromDays(30), TimeSpan.FromMinutes(5));

    /// <summary>A SIMPLE-recovery database never backed up: "Full backup: name (no backup on record)" and nothing else.</summary>
    private static DatabaseProtectionFact NeverBackedUp(string name, DateTime capture) =>
        Db(name, capture, recovery: "SIMPLE", fullState: DatabaseProtectionCollector.BackupNoneInWindow, logState: DatabaseProtectionCollector.BackupNotExpected);

    private static DatabaseProtectionFact Healthy(string name, DateTime capture) =>
        Db(name, capture, TimeSpan.FromDays(1), TimeSpan.FromMinutes(10));

    /// <summary>One capture: every row carries the same collection_time, as one collector pass writes them.</summary>
    private static async Task InsertCaptureAsync(NpgsqlConnection connection, CancellationToken ct, int serverId, string serverName, DateTime at, params DatabaseProtectionFact[] facts)
    {
        foreach (var f in facts)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, @"INSERT INTO collect.database_protection
(collection_id, collection_time, server_id, server_name, database_name, state_desc, recovery_model_desc, create_date, replica_role, platform,
 last_good_checkdb_time, checkdb_state, last_full_backup_time, full_backup_state, last_log_backup_time, log_backup_state)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), serverId, serverName, f.DatabaseName, f.StateDesc, f.RecoveryModelDesc,
                f.CreateDate is { } created ? DarlingMcpTestData.Naive(created) : null, f.ReplicaRole, f.Platform,
                f.LastGoodCheckDbTime is { } k ? DarlingMcpTestData.Naive(k) : null, f.CheckDbState,
                f.LastFullBackupTime is { } b ? DarlingMcpTestData.Naive(b) : null, f.FullBackupState,
                f.LastLogBackupTime is { } l ? DarlingMcpTestData.Naive(l) : null, f.LogBackupState);
        }
    }

    private static async Task<JsonElement> ToolAsync(NpgsqlDataSource postgres, string serverName, CancellationToken ct)
    {
        var json = await DarlingMcpDatabaseProtectionTools.GetDatabaseProtection(postgres, serverName, cancellationToken: ct);
        Assert.False(McpHelpers.IsErrorEnvelope(json), json);
        return JsonDocument.Parse(json).RootElement.Clone();
    }

    private static string[] Sorted(IEnumerable<string> names) => names.OrderBy(n => n, StringComparer.Ordinal).ToArray();

    private static string[] ToolDatabases(JsonElement root) =>
        Sorted(root.GetProperty("databases").EnumerateArray().Select(d => d.GetProperty("database").GetString()!));

    private static string[] Strings(JsonElement array) => array.EnumerateArray().Select(v => v.GetString()!).ToArray();

    private static DarlingServer Server() =>
        new(ServerId, Name, Name, true, 16, engineKind: MonitoredEngineKind.SqlServer, engineEdition: CollectorEngineCapability.UnknownEngineEdition);

    private static int Count(DarlingSelfAlertTests.Harness h, string metric) => h.Deliverer.Outcomes.Count(o => o.MetricName == metric);

    [Fact]
    public async Task TheEditorsSave_LeavesTheNamedDatabasesOutOfTheTool_TheTab_AndTheCard_WhileTheNewestCaptureStillHoldsThem()
    {
        await WithStoreAsync(async (connection, ct) =>
        {
            var at = DateTime.UtcNow.AddMinutes(-5);
            await InsertCaptureAsync(connection, ct, ServerId, Name, at,
                OldFull("Sales", at), NeverBackedUp("scratch_never", at), OldFull("Nightly_Copy_01", at), Healthy("Audit", at));
        }, async (postgres, cs, ct) =>
        {
            await using var viewer = new ViewerDataService(cs);

            /* Before the save the capture's three overdue databases are on every surface. */
            Assert.Equal(["Audit", "Nightly_Copy_01", "Sales", "scratch_never"], ToolDatabases(await ToolAsync(postgres, Name, ct)));
            Assert.Equal("3 items on 3 databases", (await viewer.GetDatabaseProtectionChipAsync(ServerId, DateTime.UtcNow, ct)).Value);

            /* The server editor's save: an exact name in another case and a pattern. No newer capture is written. */
            await viewer.SetMonitoredServerExcludedDatabasesAsync(ServerId, ["SCRATCH_NEVER", "nightly_copy_*"], ct);

            var tool = await ToolAsync(postgres, Name, ct);
            Assert.Equal(["Audit", "Sales"], ToolDatabases(tool));
            Assert.Equal(2, tool.GetProperty("summary").GetProperty("databases").GetInt32());
            Assert.Equal(["Sales"], Strings(tool.GetProperty("summary").GetProperty("overdue_full_backup")));
            Assert.Equal(1, tool.GetProperty("summary").GetProperty("overdue_databases").GetInt32());

            var tab = await viewer.ReadDatabaseProtectionAsync(Server(), DateTime.UtcNow, cancellationToken: ct);
            Assert.Equal(["Audit", "Sales"], Sorted(tab.Databases.Select(d => d.Fact.DatabaseName)));
            Assert.Equal(["Sales"], tab.Summary!.OverdueFullBackup.ToArray());

            var (value, detail, count) = await viewer.GetDatabaseProtectionChipAsync(ServerId, DateTime.UtcNow, ct);
            Assert.Equal(("1 item on 1 database", "Full backup: Sales (30 days old)", 1), (value, detail, count));
            var card = await viewer.GetServerSummaryAsync(ServerId, "Excluded card", null, ct);
            Assert.Equal(value, card.DatabaseProtectionChipValue);
            Assert.Equal(detail, card.DatabaseProtectionChipDetail);
            return 0;
        });
    }

    [Fact]
    public async Task AServerWhoseEveryDatabaseIsExcluded_ClearsTheAlert_AndLeavesTheFleetCardAndTheChipEmpty()
    {
        await WithStoreAsync(async (connection, ct) =>
        {
            var at = DateTime.UtcNow.AddMinutes(-5);
            await InsertCaptureAsync(connection, ct, ServerId, Name, at, NeverBackedUp("scratch_a", at), NeverBackedUp("scratch_b", at));
        }, async (postgres, cs, ct) =>
        {
            var h = new DarlingSelfAlertTests.Harness { BackupOverdueEnabled = true, Now = DateTime.UtcNow };
            var evaluator = h.Build();
            await evaluator.EvaluateStoreAlertsAsync(postgres, ServerId, Name, connected: true, ct);
            Assert.Equal(1, Count(h, "Backup Overdue"));
            Assert.True((await DarlingFleetReader.ReadDatabaseProtectionOverdueAsync(postgres, DateTime.UtcNow, ct)).ContainsKey(ServerId));

            /* The MCP save of a pattern that covers both. The collector writes no capture for such a server, so this capture stays the newest. */
            using (var saved = JsonDocument.Parse(await DarlingMcpCollectionStateTools.SetServerExcludedDatabases(postgres, Name, ["scratch_*"], cancellationToken: ct)))
            {
                Assert.Equal("changed", saved.RootElement.GetProperty("status").GetString());
            }

            Assert.False((await DarlingFleetReader.ReadDatabaseProtectionOverdueAsync(postgres, DateTime.UtcNow, ct)).ContainsKey(ServerId));
            await using (var viewer = new ViewerDataService(cs))
            {
                Assert.Equal((null, null, 0), await viewer.GetDatabaseProtectionChipAsync(ServerId, DateTime.UtcNow, ct));
            }

            h.Now = DateTime.UtcNow;
            await evaluator.EvaluateStoreAlertsAsync(postgres, ServerId, Name, connected: true, ct);
            Assert.Equal(1, Count(h, "Backup Overdue"));
            Assert.Contains(h.History.Records, r => r.MetricName == "Backup Overdue Cleared");

            /* The tool still answers from the capture, with nothing in it to judge. */
            var tool = await ToolAsync(postgres, Name, ct);
            Assert.True(tool.TryGetProperty("captured_at", out _));
            Assert.Equal(0, tool.GetProperty("databases_listed").GetInt32());
            Assert.Equal(0, tool.GetProperty("summary").GetProperty("overdue_databases").GetInt32());
            return 0;
        });
    }

    [Fact]
    public async Task EachServersListReachesOnlyThatServer_OnTheFleetAndOneServerReads_AndAPlatformManagedRowStays()
    {
        await WithStoreAsync(async (connection, ct) =>
        {
            await RegisterAsync(connection, ct, PeerId, PeerName);
            var at = DateTime.UtcNow.AddMinutes(-5);
            await InsertCaptureAsync(connection, ct, ServerId, Name, at,
                Db("AzureDb", at, TimeSpan.FromDays(400), TimeSpan.FromDays(400), platform: DatabaseProtectionCollector.PlatformManaged));
            await InsertCaptureAsync(connection, ct, PeerId, PeerName, at, OldFull("Sales", at));
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE config.config_monitored_servers SET excluded_databases = $2 WHERE server_id = $1", ServerId, new[] { "sales", "AzureDb" });
        }, async (postgres, cs, ct) =>
        {
            var fleet = await DarlingFleetReader.ReadDatabaseProtectionOverdueAsync(postgres, DateTime.UtcNow, ct);
            Assert.False(fleet.ContainsKey(ServerId));
            Assert.Equal(["Sales"], fleet[PeerId].Select(f => f.Database).Distinct().ToArray());

            /* The fleet read and the one-server read carry the same databases. */
            var captures = await DarlingFleetReader.ReadDatabaseProtectionCapturesAsync(postgres, DateTime.UtcNow, ct);
            Assert.Equal(["AzureDb"], captures[ServerId].Facts.Select(f => f.DatabaseName).ToArray());
            var one = await DarlingDatabaseProtectionReader.ReadAsync(postgres, ServerId, DateTime.UtcNow.AddHours(-3), DateTime.UtcNow, cancellationToken: ct);
            Assert.Equal(["AzureDb"], one.Databases.Select(f => f.DatabaseName).ToArray());

            /* A server added without a database name has every database in its capture, so an excluded one leaves the answer at once. */
            var two = one.Databases.Append(one.Databases[0] with { DatabaseName = "Orders" }).ToList();
            Assert.Equal(["Orders"], DarlingDatabaseProtectionReader.WithoutExcluded(two, ["AzureDb"]).Select(f => f.DatabaseName).ToArray());

            /* Azure SQL Database's one database is read whatever the list holds, and is never overdue, so the platform-managed row stays listed. */
            var tool = await ToolAsync(postgres, Name, ct);
            var azure = Assert.Single(tool.GetProperty("databases").EnumerateArray());
            Assert.Equal("AzureDb", azure.GetProperty("database").GetString());
            Assert.Equal("platform_managed", azure.GetProperty("full_backup").GetProperty("state").GetString());
            Assert.Equal(["Sales"], ToolDatabases(await ToolAsync(postgres, PeerName, ct)));
            return 0;
        });
    }
}
