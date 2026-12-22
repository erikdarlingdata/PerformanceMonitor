/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12642: the replication, subscription, setting and extension reads on standbys, older majors and unusual catalogs.
/// No test here runs on a standby or on an old server: the standby arm is checked by which text is chosen, and the old
/// catalog shapes are reproduced inside a scratch database.
/// </summary>
/* #1776 own-store: each test mints its own scratch database through ScratchPostgres. In the cluster-roles collection
   because ALTER ROLE ALL SET and a login role are cluster-wide. */
[Collection("pg-cluster-roles")]
public sealed class PgReplicationAndSettingsReadTests
{
    private static CollectorContext Context(int major = 18, bool aurora = false) => new()
    {
        ServerId = -12642,
        ServerName = "pm12642",
        CollectionTime = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified),
        Deltas = new CollectorDeltaCalculator(),
        Target = new CollectorTargetInfo
        {
            Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = major, PostgresVersionNum = major * 10000, IsAurora = aurora,
        },
    };

    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the #12642 live tests.");
        return connectionString!;
    }

    private static async Task<NpgsqlConnection> OpenAsync(string connectionString, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<List<TRow>> CollectAsync<TRow>(
        CollectorDefinitionBase<TRow> definition, CollectorContext context, string sql, NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await definition.ReadAsync(reader, context, ct);
    }

    [Fact]
    public async Task TheWalPositionSwitchesOnRecovery_ExceptOnAurora_AndBothArmsRunOnAPrimary()
    {
        var replication = PgReplicationStatsCollector.Instance.BuildQuery(Context()).Text;
        var slots = PgReplicationSlotsCollector.Instance.BuildQuery(Context()).Text;
        var auroraReplication = PgReplicationStatsCollector.Instance.BuildQuery(Context(aurora: true)).Text;
        var auroraSlots = PgReplicationSlotsCollector.Instance.BuildQuery(Context(aurora: true)).Text;

        foreach (var text in new[] { replication, slots })
        {
            Assert.Contains("pg_is_in_recovery()", text, StringComparison.Ordinal);
            Assert.Contains("pg_last_wal_replay_lsn()", text, StringComparison.Ordinal);
        }

        Assert.DoesNotContain("pg_last_wal", auroraReplication, StringComparison.Ordinal);
        Assert.DoesNotContain("pg_last_wal_replay_lsn", auroraSlots, StringComparison.Ordinal);

        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        if (string.IsNullOrEmpty(connectionString))
        {
            return;
        }

        var ct = TestContext.Current.CancellationToken;
        await using var connection = await OpenAsync(connectionString, ct);
        foreach (var text in new[] { replication, slots, auroraReplication, auroraSlots })
        {
            await ExecAsync(connection, text, ct);
        }
    }

    [Fact]
    public async Task AReplayPositionPastTheReceivePosition_StoresNoReplayLag()
    {
        var table = new DataTable();
        for (var i = 0; i < 19; i++)
        {
            table.Columns.Add("c" + i, i is >= 6 and <= 8 ? typeof(DateTime) : i is 11 or 18 ? typeof(double) : i >= 10 ? typeof(long) : typeof(string));
        }

        foreach (var lag in new[] { -16_777_216L, 0L, 4096L })
        {
            var row = table.NewRow();
            row[10] = lag;
            table.Rows.Add(row);
        }

        await using var reader = table.CreateDataReader();
        var rows = await PgStandbyStatsCollector.Instance.ReadAsync(reader, Context(), TestContext.Current.CancellationToken);

        Assert.Equal(new long?[] { null, 0L, 4096L }, rows.Select(r => r.ReplayLagBytes).ToArray());
    }

    [Theory]
    [InlineData("integer", "ms", "5min", "300000")]
    [InlineData("integer", "8kB", "1GB", "131072")]
    [InlineData("integer", "kB", "4096", "4096")]
    [InlineData("real", "ms", "1500us", "1.5")]
    [InlineData("bool", null, "true", "on")]
    [InlineData("enum", null, "ALL", "all")]
    [InlineData("string", null, "64MB", "64MB")]
    public async Task AnAllRolesValue_IsStoredInTheSettingsOwnUnit(string varType, string? unit, string written, string expected)
    {
        var table = new DataTable();
        for (var i = 0; i < 16; i++)
        {
            table.Columns.Add("c" + i, i == 10 ? typeof(int) : i == 11 ? typeof(bool) : typeof(string));
        }

        var row = table.NewRow();
        row[0] = "some_setting";
        row[1] = "stale";
        row[2] = (object?)unit ?? DBNull.Value;
        row[5] = varType;
        row[6] = "configuration file";
        row[15] = written;
        table.Rows.Add(row);

        await using var reader = table.CreateDataReader();
        var stored = Assert.Single(await PgServerConfigCollector.Instance.ReadAsync(reader, Context(), TestContext.Current.CancellationToken));

        Assert.Equal(expected, stored.Setting);
        Assert.Equal("global", stored.Source);
    }

    [Fact]
    public async Task AlterRoleAllSet_IsTheOneServerWideRow_EvenFromASessionOpenedBeforeIt()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var early = await OpenAsync(scratch.ConnectionString, ct);
        await using var admin = await OpenAsync(scratch.ConnectionString, ct);
        try
        {
            /* An inert setting with a unit: the statement changes every new session of the test cluster. */
            await ExecAsync(admin, "ALTER ROLE ALL SET gin_pending_list_limit = '8MB'", ct);

            var sql = PgServerConfigCollector.Instance.BuildQuery(Context()).Text;
            var rows = await CollectAsync(PgServerConfigCollector.Instance, Context(), sql, early, ct);

            var row = Assert.Single(rows, r => r.Name == "gin_pending_list_limit" && r.DatabaseName is null && r.RoleName is null);
            Assert.Equal("8192", row.Setting);
            Assert.Equal("global", row.Source);
            Assert.Equal("kB", row.Unit);
        }
        finally
        {
            await ExecAsync(admin, "ALTER ROLE ALL RESET gin_pending_list_limit", CancellationToken.None);
        }
    }

    [Fact]
    public async Task HistoryHoldingTheSecondAllRolesRow_ReportsOnlyTheRealChange()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = await OpenAsync(scratch.ConnectionString, ct);
        await ExecAsync(connection, $"SET search_path = {PgSchemaGenerator.SearchPath}", ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var start = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddHours(-3);
        async Task SeedAsync(int hour, string name, string setting, string source, string? varType)
        {
            await using var insert = new NpgsqlCommand(
                "INSERT INTO collect.pg_server_config (collection_id, collection_time, server_id, server_name, name, setting, source, vartype, sourceline, pending_restart) "
                + "VALUES ($1, $2, -12642, 'pm12642', $3, $4, $5, $6, 0, false)", connection);
            insert.Parameters.AddWithValue(CollectionIdGenerator.Next());
            insert.Parameters.AddWithValue(DarlingMcpTestData.Naive(start.AddHours(hour)));
            insert.Parameters.AddWithValue(name);
            insert.Parameters.AddWithValue(setting);
            insert.Parameters.AddWithValue(source);
            insert.Parameters.AddWithValue((object?)varType ?? DBNull.Value);
            await insert.ExecuteNonQueryAsync(ct);
        }

        /* Two snapshots as stored before the fix, then one as stored now. */
        foreach (var hour in new[] { 0, 1 })
        {
            await SeedAsync(hour, "work_mem", "65536", "global", "integer");
            await SeedAsync(hour, "work_mem", "64MB", "database", null);
            /* The collector's session set this one itself: only the second row was ever visible. */
            await SeedAsync(hour, "statement_timeout", "30000", "client", "integer");
            await SeedAsync(hour, "statement_timeout", "1min", "database", null);
            /* The collector's role had its own value. */
            await SeedAsync(hour, "lock_timeout", "0", "user", "integer");
            await SeedAsync(hour, "lock_timeout", "5s", "database", null);
            /* The same, with no ALTER ROLE ALL value yet: hour 2 sets one, which is a real change. */
            await SeedAsync(hour, "deadlock_timeout", "2000", "user", "integer");
        }

        await SeedAsync(2, "work_mem", "65536", "global", "integer");
        await SeedAsync(2, "statement_timeout", "60000", "global", "integer");
        await SeedAsync(2, "lock_timeout", "5000", "global", "integer");
        await SeedAsync(2, "deadlock_timeout", "3000", "global", "integer");

        var builder = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath };
        await using var dataSource = NpgsqlDataSource.Create(builder.ConnectionString);
        var changes = await DarlingPgServerConfigReader.GetConfigChangesAsync(dataSource, -12642, start.AddMinutes(-1), start.AddHours(3), 50, ct);

        var change = Assert.Single(changes);
        Assert.Equal("deadlock_timeout", change.Name);
        Assert.Equal("2000", change.OldValue);
        Assert.Equal("3000", change.NewValue);
    }

    [Fact]
    public async Task AMonitorLoginBelow14_ReadsSubscriptionsWithoutTheOidColumn_OneRowEach()
    {
        var ct = TestContext.Current.CancellationToken;
        var server = RequireLivePostgres();
        var suffix = Guid.NewGuid().ToString("N")[..12];
        var subscription = "pm12642_sub_" + suffix;
        var login = "pm12642_mon_" + suffix;
        await using var first = await ScratchPostgres.CreateAsync(server, ct, plainPostgres: true);
        await using var second = await ScratchPostgres.CreateAsync(server, ct, plainPostgres: true);
        await using var admin = await OpenAsync(first.ConnectionString, ct);
        await using var other = await OpenAsync(second.ConnectionString, ct);
        try
        {
            /* The same name in two databases, both disabled: pg_subscription and the worker view are cluster-wide. */
            foreach (var database in new[] { admin, other })
            {
                await ExecAsync(database, $"CREATE SUBSCRIPTION {subscription} CONNECTION 'dbname=unused' PUBLICATION p WITH (connect = false)", ct);
            }

            await ExecAsync(admin, $"CREATE ROLE {login} LOGIN PASSWORD 'pm12642-test' IN ROLE pg_monitor", ct);
            /* The column grant PostgreSQL 10 to 13 gives PUBLIC has no oid. */
            await ExecAsync(admin, "REVOKE SELECT (oid) ON pg_catalog.pg_subscription FROM PUBLIC", ct);

            var monitorString = new NpgsqlConnectionStringBuilder(first.ConnectionString) { Username = login, Password = "pm12642-test" }.ConnectionString;
            await using var monitor = await OpenAsync(monitorString, ct);
            var rows = await CollectAsync(PgSubscriptionStatsCollector.Instance, Context(13), PgSubscriptionStatsCollector.Instance.BuildQuery(Context(13)).Text, monitor, ct);

            var mine = rows.Where(r => r.SubscriptionName == subscription).ToList();
            Assert.Equal(2, mine.Count);
            Assert.Equal(2, mine.Select(r => r.DatabaseName).Distinct().Count());
            Assert.All(mine, r => Assert.False(r.Enabled));
            Assert.All(mine, r => Assert.Null(r.ApplyPid));
        }
        finally
        {
            foreach (var database in new[] { admin, other })
            {
                await ExecAsync(database, $"ALTER SUBSCRIPTION {subscription} SET (slot_name = NONE)", CancellationToken.None);
                await ExecAsync(database, $"DROP SUBSCRIPTION {subscription}", CancellationToken.None);
            }

            await ExecAsync(admin, $"DROP ROLE IF EXISTS {login}", CancellationToken.None);
        }
    }

    [Fact]
    public async Task ASequenceSynchronizationWorker_DoesNotAddASecondSubscriptionRow()
    {
        var ct = TestContext.Current.CancellationToken;
        var subscription = "pm12642_seq_" + Guid.NewGuid().ToString("N")[..12];
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = await OpenAsync(scratch.ConnectionString, ct);
        Assert.SkipWhen(connection.PostgreSqlVersion.Major < 17, "worker_type and this stand-in need PostgreSQL 17 or later.");
        try
        {
            await ExecAsync(connection, $"CREATE SUBSCRIPTION {subscription} CONNECTION 'dbname=unused' PUBLICATION p WITH (connect = false)", ct);

            /* The view PostgreSQL 19 returns while its sequence worker runs: no relid and no leader, like the apply worker. */
            await ExecAsync(connection, $"""
                SET allow_system_table_mods = on;
                ALTER VIEW pg_catalog.pg_stat_subscription RENAME TO pm12642_stat_subscription;
                CREATE TABLE pg_catalog.pg_stat_subscription (
                    subid oid, subname name, pid int, leader_pid int, relid oid, received_lsn pg_lsn, latest_end_lsn pg_lsn,
                    last_msg_receipt_time timestamptz, latest_end_time timestamptz, worker_type text);
                INSERT INTO pg_catalog.pg_stat_subscription (subid, subname, pid, worker_type)
                SELECT s.oid, s.subname, w.pid, w.worker_type
                FROM pg_catalog.pg_subscription AS s
                CROSS JOIN (VALUES (101, 'apply'), (202, 'sequence synchronization')) AS w(pid, worker_type)
                WHERE s.subname = '{subscription}';
                """, ct);

            var rows = await CollectAsync(PgSubscriptionStatsCollector.Instance, Context(17), PgSubscriptionStatsCollector.Instance.BuildQuery(Context(17)).Text, connection, ct);

            var row = Assert.Single(rows, r => r.SubscriptionName == subscription);
            Assert.Equal(101L, row.ApplyPid);
        }
        finally
        {
            await ExecAsync(connection, $"ALTER SUBSCRIPTION {subscription} SET (slot_name = NONE)", CancellationToken.None);
            await ExecAsync(connection, $"DROP SUBSCRIPTION {subscription}", CancellationToken.None);
        }
    }

    [Fact]
    public async Task AnInstalledExtensionTheServerNoLongerOffers_KeepsItsName()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = await OpenAsync(scratch.ConnectionString, ct);
        /* pg_available_extensions lists control files, so a name with none is an installed extension whose files are gone. */
        await ExecAsync(connection, "UPDATE pg_catalog.pg_extension SET extname = 'pm12642_gone' WHERE extname = 'plpgsql'", ct);

        var sql = PgExtensionAvailabilityCollector.Instance.BuildQuery(Context()).Text;
        var rows = await CollectAsync(PgExtensionAvailabilityCollector.Instance, Context(), sql, connection, ct);

        Assert.DoesNotContain(rows, r => r.ExtensionName.Length == 0);
        Assert.Equal("installed", Assert.Single(rows, r => r.ExtensionName == "pm12642_gone").State);
    }
}
