/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>The configuration reads return one server's captures: the newest one for "current", every one for the change diff.</summary>
/* #1776 own-store: every test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class DarlingConfigReaderRowsLiveTests
{
    private const int ServerId = 14680;
    private const int OtherServerId = 14681;
    private static readonly DateTime Older = new(2026, 7, 18, 10, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime Newest = Older.AddHours(1);
    private static readonly DateTime OthersNewest = Newest.AddHours(1);

    private static readonly string[] Switches =
    [
        "is_read_only", "is_auto_close_on", "is_auto_shrink_on", "is_auto_create_stats_on", "is_auto_update_stats_on",
        "is_auto_update_stats_async_on", "is_read_committed_snapshot_on", "is_parameterization_forced", "is_query_store_on",
        "is_encrypted", "is_trustworthy_on", "is_db_chaining_on", "is_broker_enabled", "is_cdc_enabled", "is_mixed_page_allocation_on",
        "is_accelerated_database_recovery_on", "is_memory_optimized_enabled", "is_optimized_locking_on",
    ];

    [Fact]
    public async Task ServerSettingsAndTraceFlags_CoverOneServer_NewestForCurrent_EveryCaptureForHistory()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            Task Setting(int server, DateTime when, string name, long configured, long inUse) =>
                StoreRowSeed.InsertAsync(connection, "server_config", server, "pm14673-" + server, when, ct,
                    ("configuration_name", name), ("value_configured", configured), ("value_in_use", inUse), ("is_dynamic", true), ("is_advanced", false));
            Task Flag(int server, DateTime when, int flag, bool isGlobal) =>
                StoreRowSeed.InsertAsync(connection, "trace_flags", server, "pm14673-" + server, when, ct,
                    ("trace_flag", flag), ("status", true), ("is_global", isGlobal), ("is_session", !isGlobal));

            await Setting(ServerId, Newest, "max degree", 8, 4);
            await Setting(ServerId, Older, "max degree", 2, 1);
            await Setting(ServerId, Newest, "cost threshold", 60, 6);
            await Setting(ServerId, Older, "cost threshold", 50, 5);
            await Setting(OtherServerId, Newest, "others setting", 9, 9);
            await Setting(OtherServerId, OthersNewest, "others setting", 9, 9);
            await Flag(ServerId, Newest, 3226, true);
            await Flag(ServerId, Newest, 1117, false);
            await Flag(ServerId, Older, 3226, true);
            await Flag(ServerId, Older, 1117, false);
            await Flag(OtherServerId, Newest, 4199, true);
            await Flag(OtherServerId, OthersNewest, 4199, true);

            var settings = await DarlingCurrentConfigReader.GetLatestServerConfigAsync(postgres, ServerId, ct);
            Assert.Equal(Newest, settings.CapturedAt);
            Assert.Equal(
                new[]
                {
                    new DarlingCurrentConfigReader.ServerConfigReadRow("cost threshold", 60, 6, true, false),
                    new DarlingCurrentConfigReader.ServerConfigReadRow("max degree", 8, 4, true, false),
                },
                settings.Rows);

            var flags = await DarlingCurrentConfigReader.GetLatestTraceFlagsAsync(postgres, ServerId, ct);
            Assert.Equal(Newest, flags.CapturedAt);
            Assert.Equal(
                new[]
                {
                    new DarlingCurrentConfigReader.TraceFlagReadRow(1117, true, false, true),
                    new DarlingCurrentConfigReader.TraceFlagReadRow(3226, true, true, false),
                },
                flags.Rows);

            /* The change walk needs each setting's captures together, oldest first. */
            Assert.Equal(
                new[]
                {
                    new ConfigChangeDiff.ServerConfigSnapshot(Older, "cost threshold", 50, 5, true, false),
                    new ConfigChangeDiff.ServerConfigSnapshot(Newest, "cost threshold", 60, 6, true, false),
                    new ConfigChangeDiff.ServerConfigSnapshot(Older, "max degree", 2, 1, true, false),
                    new ConfigChangeDiff.ServerConfigSnapshot(Newest, "max degree", 8, 4, true, false),
                },
                await DarlingConfigHistoryReader.GetServerConfigSnapshotsAsync(postgres, ServerId, ct));
            /* The trace flag walk compares whole captures, so each capture's flags come together. */
            Assert.Equal(
                new[]
                {
                    new ConfigChangeDiff.TraceFlagSnapshot(Older, 1117, true, false, true),
                    new ConfigChangeDiff.TraceFlagSnapshot(Older, 3226, true, true, false),
                    new ConfigChangeDiff.TraceFlagSnapshot(Newest, 1117, true, false, true),
                    new ConfigChangeDiff.TraceFlagSnapshot(Newest, 3226, true, true, false),
                },
                await DarlingConfigHistoryReader.GetTraceFlagSnapshotsAsync(postgres, ServerId, ct));
        });
    }

    [Fact]
    public async Task DatabaseSettings_CoverOneServer_AndEachSwitchComesBackAsItself()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            /* One database per switch, named after the only switch that is on in it. */
            Task Database(int server, DateTime when, string name, int level) =>
                StoreRowSeed.InsertAsync(connection, "database_config", server, "pm14673-" + server, when, ct,
                    [("database_name", name), ("compatibility_level", level), ("state_desc", "ONLINE"), ("recovery_model", "FULL"),
                     .. Switches.Select(s => (s, (object?)(s == name)))]);
            Task Scoped(int server, DateTime when, string name, string value, string? secondary) =>
                StoreRowSeed.InsertAsync(connection, "database_scoped_config", server, "pm14673-" + server, when, ct,
                    ("database_name", "db"), ("configuration_name", name), ("value", value), ("value_for_secondary", secondary));

            foreach (var name in Switches)
            {
                await Database(ServerId, Newest, name, 160);
            }
            await Database(ServerId, Older, "dropped", 130);
            await Database(OtherServerId, Newest, "others", 150);
            await Database(OtherServerId, OthersNewest, "others", 150);
            await Scoped(ServerId, Newest, "MAXDOP", "8", "4");
            await Scoped(ServerId, Older, "LEGACY", "1", null);
            await Scoped(OtherServerId, Newest, "OTHERS", "1", null);
            await Scoped(OtherServerId, OthersNewest, "OTHERS", "1", null);

            var current = await DarlingCurrentConfigReader.GetLatestDatabaseConfigAsync(postgres, ServerId, ct);
            Assert.Equal(Newest, current.CapturedAt);
            Assert.Equal(Switches.Order(StringComparer.Ordinal), current.Rows.Select(r => r.DatabaseName).Order(StringComparer.Ordinal));
            foreach (var row in current.Rows)
            {
                bool[] read =
                [
                    row.IsReadOnly, row.IsAutoCloseOn, row.IsAutoShrinkOn, row.IsAutoCreateStatsOn, row.IsAutoUpdateStatsOn,
                    row.IsAutoUpdateStatsAsyncOn, row.IsRcsiOn, row.IsParameterizationForced, row.IsQueryStoreOn,
                    row.IsEncrypted, row.IsTrustworthyOn, row.IsDbChainingOn, row.IsBrokerEnabled, row.IsCdcEnabled, row.IsMixedPageAllocationOn,
                    row.IsAcceleratedDatabaseRecoveryOn, row.IsMemoryOptimizedEnabled, row.IsOptimizedLockingOn == true,
                ];
                Assert.Equal(new[] { row.DatabaseName }, Switches.Where((_, i) => read[i]));
                Assert.Equal(("ONLINE", 160, "FULL"), (row.StateDesc, row.CompatibilityLevel, row.RecoveryModel));
            }

            var history = await DarlingConfigHistoryReader.GetDatabaseConfigSnapshotsAsync(postgres, ServerId, DatabaseFilter.All, ct);
            Assert.Equal(Switches.Append("dropped").Order(StringComparer.Ordinal), history.Select(r => r.DatabaseName).Order(StringComparer.Ordinal));
            foreach (var row in history.Where(r => r.DatabaseName != "dropped"))
            {
                Assert.Equal(Newest, row.CaptureTime);
                Assert.Equal(new[] { row.DatabaseName }, ConfigChangeDiff.DatabaseConfigChangeSettingNames.Where((_, i) => row.Values[i] == "true"));
                Assert.Equal(("ONLINE", "160"), (row.Values[0], row.Values[1]));
            }

            var scoped = await DarlingConfigHistoryReader.GetLatestDatabaseScopedConfigAsync(postgres, ServerId, ct);
            Assert.Equal(Newest, scoped.CapturedAt);
            Assert.Equal(new[] { new DarlingConfigHistoryReader.DatabaseScopedConfigReadRow("db", "MAXDOP", "8", "4") }, scoped.Rows);
        });
    }

    private static async Task RunAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run these live reads.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(connection, postgres, ct);
    }
}
