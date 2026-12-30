/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the fact seeds its own scratch database. */
/// <summary>
/// #13735: index usage read from a readable secondary holds only that replica's reads, so an unread index there is listed for review,
/// with the sentence. The database's own group decides, now and at the index snapshot, and a primary's rows stay. #13760: so is one in a
/// database that was a secondary copy in the 14 days before the snapshot, with its own sentence.
/// </summary>
public sealed class ReadableSecondaryIndexUsageLiveTests
{
    private const string InGroup = "InGroup";
    private const string Local = "LocalOnly";

    [Fact]
    public async Task AnUnreadIndex_IsAReviewRowWhereTheDatabaseIsOrWasASecondary_AndADisableRowElsewhere()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live readable-secondary index test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var pg = NpgsqlDataSource.Create(scratch.ConnectionString);

        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var before = now.AddMinutes(-70);
        var latest = now.AddMinutes(-2);
        (DateTime, string, string, string) Group(DateTime at, string group, string role, string database) => (at, group, role, database);

        await SeedAsync(connection, 1373501, "ix-secondary", now, [Group(before, "ag1", "PRIMARY", InGroup), Group(latest, "ag1", "SECONDARY", InGroup)], ct);
        await SeedAsync(connection, 1373502, "ix-forwarder", now, [Group(latest, "ag1", "PRIMARY", InGroup)], ct, linkRole: "SECONDARY");
        await SeedAsync(connection, 1373503, "ix-global-primary", now, [Group(latest, "ag1", "PRIMARY", InGroup)], ct, linkRole: "PRIMARY");
        await SeedAsync(connection, 1373504, "ix-two-groups", now, [Group(latest, "ag1", "PRIMARY", Local), Group(latest, "ag2", "SECONDARY", InGroup)], ct);
        await SeedAsync(connection, 1373505, "ix-failed-over-to", now, [Group(before, "ag1", "SECONDARY", InGroup), Group(latest, "ag1", "PRIMARY", InGroup)], ct);
        await SeedAsync(connection, 1373506, "ix-standby", now, [], ct, standbyAt: latest);
        await SeedAsync(connection, 1373508, "ix-recent", now, [Group(now.AddDays(-2), "AG1", "SECONDARY", InGroup), Group(before, "ag1", "PRIMARY", InGroup), Group(latest, "ag1", "PRIMARY", InGroup)], ct);
        await SeedAsync(connection, 1373509, "ix-recent-group-removed", now, [Group(now.AddDays(-2), "ag1", "SECONDARY", InGroup)], ct);
        await SeedAsync(connection, 1373510, "ix-long-primary", now, [Group(now.AddDays(-20), "ag1", "SECONDARY", InGroup), Group(before, "ag1", "PRIMARY", InGroup), Group(latest, "ag1", "PRIMARY", InGroup)], ct);
        await SeedAsync(connection, 1373511, "ix-just-long-enough", now, [Group(now.AddDays(-14).AddHours(-2), "ag1", "SECONDARY", InGroup), Group(before, "ag1", "PRIMARY", InGroup), Group(latest, "ag1", "PRIMARY", InGroup)], ct);
        await SeedAsync(connection, 1373512, "ix-recovered-standby", now, [], ct, standbyAt: now.AddDays(-2));
        await SeedAsync(connection, 1373514, "ix-left-the-group", now, [Group(now.AddDays(-2), "ag1", "SECONDARY", InGroup), Group(now.AddDays(-2).AddMinutes(1), "ag1", "SECONDARY", "Stayed"), Group(latest, "ag1", "SECONDARY", "Stayed")], ct);

        /* #13879: a removed distributed group stores no link row. Only a newer successful run without rows ends the role. */
        foreach (var (id, name, status, rows) in new[] { (1373515, "ix-link-gone", "SUCCESS", 0), (1373516, "ix-link-run-failed", "ERROR", 0), (1373517, "ix-link-run-logged", "SUCCESS", 2) })
        {
            await SeedAsync(connection, id, name, now, [Group(latest, "ag1", "PRIMARY", InGroup)], ct, linkRole: "SECONDARY");
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collection_log (log_id, collection_time, server_id, server_name, collector_name, status, duration_ms, rows_collected) VALUES ($1,$2,$3,$4,'dag_link_states',$5,900,$6)",
                CollectionIdGenerator.Next(), now.AddMinutes(-1), id, name, status, rows);
        }

        const string secondaryNow = ReadableSecondaryIndexUsage.Note;
        const string recently = ReadableSecondaryIndexUsage.RecentNote;
        foreach (var (server, note) in new (string, string?)[]
        {
            ("ix-secondary", secondaryNow), ("ix-forwarder", secondaryNow), ("ix-global-primary", null), ("ix-two-groups", secondaryNow),
            ("ix-failed-over-to", secondaryNow), ("ix-standby", secondaryNow), ("ix-recent", recently), ("ix-recent-group-removed", recently),
            ("ix-long-primary", null), ("ix-just-long-enough", null), ("ix-recovered-standby", recently),
            ("ix-left-the-group", recently), ("ix-link-gone", recently), ("ix-link-run-failed", secondaryNow), ("ix-link-run-logged", secondaryNow),
        })
        {
            var secondary = note is not null;
            using var analysis = JsonDocument.Parse(await DarlingMcpFinOpsTools.GetFinOps(pg, "index_analysis", server, 24, 50, null, false, cancellationToken: ct));
            var root = analysis.RootElement;
            var rows = root.GetProperty("recommendations").EnumerateArray().ToDictionary(r => r.GetProperty("database_name").GetString()!);
            Assert.Equal(secondary ? "REVIEW" : "DISABLE", rows[InGroup].GetProperty("action").GetString());
            Assert.Equal(secondary, rows[InGroup].GetProperty("script").GetString()!.Length == 0);
            Assert.Equal("DISABLE", rows[Local].GetProperty("action").GetString());
            var overall = root.GetProperty("overall");
            Assert.Equal(secondary ? 1 : 2, overall.GetProperty("unused_indexes").GetInt32());
            Assert.Equal(secondary ? 1m : 2m, overall.GetProperty("total_max_savings_gb").GetDecimal());
            Assert.Equal((server, note), (server, Note(root)));

            using var usage = JsonDocument.Parse(await DarlingMcpObjectStatsTools.GetIndexUsage(pg, server, cancellationToken: ct));
            Assert.Equal(2, usage.RootElement.GetProperty("returned_index_count").GetInt32());
            Assert.Equal((server, note), (server, Note(usage.RootElement)));

            /* The other database, outside the group or in a group that is primary here, is judged by its own counters, so its answer carries no sentence. */
            using var local = JsonDocument.Parse(await DarlingMcpObjectStatsTools.GetIndexUsage(pg, server, Local, cancellationToken: ct));
            Assert.Null(Note(local.RootElement));
        }

        /* Without group rows the Query Store collector's own note says it for the whole server. */
        await SeedAsync(connection, 1373507, "ix-no-group-rows", now, [], ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collection_log (log_id, collection_time, server_id, server_name, collector_name, status, duration_ms, rows_collected, error_message) VALUES ($1,$2,1373507,'ix-no-group-rows','query_store_hints','SUCCESS',40,0,$3)",
            CollectionIdGenerator.Next(), latest, CollectorRuntimePrecondition.QueryStoreAllSecondaryRunNote);
        using var replica = JsonDocument.Parse(await DarlingMcpObjectStatsTools.GetIndexUsage(pg, "ix-no-group-rows", cancellationToken: ct));
        Assert.Equal(ReadableSecondaryIndexUsage.Note, Note(replica.RootElement));

        /* And the properties row says it for the days before. */
        await SeedAsync(connection, 1373513, "ix-server-was-secondary", now, [], ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition, product_version, sqlserver_start_time, ag_replica_role) VALUES ($1,$2,1373513,'ix-server-was-secondary','Enterprise Edition',3,'16.0.1000.6',$3,'Secondary')",
            CollectionIdGenerator.Next(), now.AddDays(-2), now.AddDays(-60));
        using var former = JsonDocument.Parse(await DarlingMcpObjectStatsTools.GetIndexUsage(pg, "ix-server-was-secondary", cancellationToken: ct));
        Assert.Equal(recently, Note(former.RootElement));
    }

    /// <summary>#13879: a role read that fails keeps the usage rows, and the answer says neither "secondary" nor nothing.</summary>
    [Fact]
    public async Task ARoleThatCannotBeRead_KeepsTheIndexRows_AndIsNotKnown()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live unread role test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var pg = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedAsync(connection, 1387901, "ix-role-unread", DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified), [], ct);

        async Task<(int Usage, string? UsageNote, int Detail, string? DetailNote)> ReadAsync()
        {
            using var usage = JsonDocument.Parse(await DarlingMcpObjectStatsTools.GetIndexUsage(pg, "ix-role-unread", cancellationToken: ct));
            using var detail = JsonDocument.Parse(await DarlingMcpFinOpsTools.GetFinOps(pg, "storage_growth", "ix-role-unread", database_name: InGroup, object_name: "dbo.T", cancellationToken: ct));
            return (usage.RootElement.TryGetProperty("indexes", out var rows) ? rows.GetArrayLength() : 0, Note(usage.RootElement), detail.RootElement.TryGetProperty("indexes", out var section) ? section.GetProperty("index_count").GetInt32() : 0, Note(detail.RootElement));
        }

        Assert.Equal((2, (string?)null, 1, (string?)null), await ReadAsync());

        await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE dag_link_states RENAME TO dag_link_states_gone");
        var unread = await ReadAsync();
        Assert.Equal((2, 1), (unread.Usage, unread.Detail));
        Assert.NotNull(unread.UsageNote);
        Assert.Equal(unread.UsageNote, unread.DetailNote);
        Assert.DoesNotContain(unread.UsageNote, new[] { ReadableSecondaryIndexUsage.Note, ReadableSecondaryIndexUsage.RecentNote });
    }

    /// <summary>#14044: a row older than the first look for it still answers, and so does a role that lasted an hour.</summary>
    [Fact]
    public async Task AnOldNewestRow_AndAShortRole_StillAnswer()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live old role rows test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var usual = now.AddHours(-1);
        var id = 1404410;
        async Task<string> JudgeAsync(string role, double propertiesDaysAgo, DateTime asked, (double DaysAgo, string Role)[] groups, params string[] more)
        {
            id++;
            await DarlingMcpTestData.RegisterServerAsync(connection, id, "ix-old-" + id, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, ag_replica_role) VALUES ($1,$2,$3,'s',$4)",
                CollectionIdGenerator.Next(), now.AddDays(-propertiesDaysAgo), id, role);
            foreach (var (daysAgo, groupRole) in groups)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, is_local, role_desc) VALUES ($1,$2,$3,'s','ag1','s',true,$4)",
                    CollectionIdGenerator.Next(), now.AddDays(-daysAgo), id, groupRole);
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO ag_database_replica_states (collection_id, collection_time, server_id, server_name, ag_name, database_name, replica_server_name, is_local) VALUES ($1,$2,$3,'s','ag1',$4,'s',true)",
                    CollectionIdGenerator.Next(), now.AddDays(-daysAgo), id, InGroup);
            }

            foreach (var insert in more)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, insert, now, id);
            }

            var copies = await DarlingReadableSecondaryDatabases.ReadAsync(connection, id, [(InGroup, asked)], now, 30, ct);
            return copies.Now.Contains(InGroup) ? "now" : copies.Recent.Contains(InGroup) ? "recent" : "no";
        }

        string Hints(int daysAgo) =>
            "INSERT INTO collection_log (log_id, collection_time, server_id, server_name, collector_name, status, duration_ms, rows_collected, error_message) "
            + $"SELECT {CollectionIdGenerator.Next()}, $1::timestamp - INTERVAL '{daysAgo} days', $2::integer, 's', 'query_store_hints', 'SUCCESS', 40, 0, '{CollectorRuntimePrecondition.QueryStoreAllSecondaryRunNote.Replace("'", "''", StringComparison.Ordinal)}'";
        string Run(int daysAgo, int databases) =>
            "INSERT INTO collection_log (log_id, collection_time, server_id, server_name, collector_name, status, duration_ms, rows_collected, fanout_item_count) "
            + $"SELECT {CollectionIdGenerator.Next()}, $1::timestamp - INTERVAL '{daysAgo} days', $2::integer, 's', 'query_store', 'SUCCESS', 40, 0, {databases}";
        string Capture(int daysAgo) =>
            "INSERT INTO query_store_health (config_id, capture_time, server_id, server_name, database_name) "
            + $"SELECT {CollectionIdGenerator.Next()}, $1::timestamp - INTERVAL '{daysAgo} days', $2::integer, 's', 'InGroup'";
        string Standby(int daysAgo) =>
            "INSERT INTO database_states (collection_id, collection_time, server_id, server_name, database_name, database_id, state_desc, is_in_standby) "
            + $"SELECT {CollectionIdGenerator.Next()}, $1::timestamp - INTERVAL '{daysAgo} days', $2::integer, 's', 'InGroup', 5, 'ONLINE', true";

        /* The server stopped being collected: its newest properties, group and state rows are weeks old. */
        Assert.Equal("now", await JudgeAsync("Primary", 25, usual, [(20, "SECONDARY")]));
        Assert.Equal("now", await JudgeAsync("Secondary", 25, usual, []));
        Assert.Equal("now", await JudgeAsync("Standalone", 0.1, usual, [], Standby(20)));

        /* The newest run that says secondary is old: without a capture, after an old capture, and before one, where it does not count. */
        Assert.Equal("now", await JudgeAsync("Standalone", 0.1, usual, [], Hints(10)));
        Assert.Equal("now", await JudgeAsync("Standalone", 0.1, usual, [], Capture(11), Hints(10)));
        Assert.Equal("no", await JudgeAsync("Standalone", 0.1, usual, [], Hints(10), Capture(9)));

        /* Only one of the two newest runs is recent. A Query Store run that found databases overrules the other, one that found none does not. */
        Assert.Equal("now", await JudgeAsync("Standalone", 0.1, usual, [], Run(1, 0), Hints(10)));
        Assert.Equal("no", await JudgeAsync("Standalone", 0.1, usual, [], Run(1, 1), Hints(10)));
        Assert.Equal("no", await JudgeAsync("Standalone", 0.1, usual, [], Run(10, 1), Hints(1)));

        /* A secondary for one hour in the middle of a day, and just as long ago as no longer counts. */
        Assert.Equal("recent", await JudgeAsync("Primary", 0.1, usual, [(6.55, "PRIMARY"), (6.54, "SECONDARY"), (6.5, "SECONDARY"), (6.49, "PRIMARY"), (0.01, "PRIMARY")]));
        Assert.Equal("no", await JudgeAsync("Primary", 0.1, usual, [(14.6, "SECONDARY"), (14.55, "PRIMARY"), (0.01, "PRIMARY")]));

        /* Index rows from weeks ago are judged by the role of then. */
        const string propertiesThen = "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, ag_replica_role) SELECT 1, $1::timestamp - INTERVAL '22 days', $2::integer, 's', 'Secondary'";
        Assert.Equal("now", await JudgeAsync("Primary", 0.1, now.AddDays(-21), [(21.01, "SECONDARY"), (0.01, "PRIMARY")], propertiesThen));

        /* Two databases of that server with index rows of different times in one call: each is judged by the role of its own time. */
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO ag_database_replica_states (collection_id, collection_time, server_id, server_name, ag_name, database_name, replica_server_name, is_local) "
            + "SELECT collection_id + 1000000, collection_time, server_id, server_name, ag_name, 'ReadLongAgo', replica_server_name, is_local FROM ag_database_replica_states WHERE server_id = $1", id);
        var both = await DarlingReadableSecondaryDatabases.ReadAsync(connection, id, [(InGroup, usual), ("ReadLongAgo", now.AddDays(-21))], now, 30, ct);
        Assert.Equal(["ReadLongAgo"], both.Now);
        Assert.Empty(both.Recent);
        Assert.Equal("no", await JudgeAsync("Primary", 0.1, now.AddDays(-21), [(21.01, "PRIMARY"), (20, "SECONDARY"), (0.01, "PRIMARY")], propertiesThen));
    }

    private static string? Note(JsonElement root) =>
        root.TryGetProperty(ReadableSecondaryIndexUsage.NoteKey, out var note) ? note.GetString() : null;

    internal static async Task SeedAsync(
        NpgsqlConnection c, int id, string name, DateTime now, (DateTime At, string Group, string Role, string Database)[] groups, CancellationToken ct,
        string? linkRole = null, DateTime? standbyAt = null)
    {
        await DarlingMcpTestData.RegisterServerAsync(c, id, name, ct);
        var start = now.AddDays(-60);
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition, product_version, sqlserver_start_time, ag_replica_role) VALUES ($1,$2,$3,$4,'Enterprise Edition',3,'16.0.1000.6',$5,$6)",
            CollectionIdGenerator.Next(), now.AddHours(-3), id, name, start, groups.Length == 0 ? "Standalone" : "Primary");
        foreach (var (at, group, role, database) in groups)
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, is_local, role_desc) VALUES ($1,$2,$3,$4,$5,$4,true,$6)",
                CollectionIdGenerator.Next(), at, id, name, group, role);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO ag_database_replica_states (collection_id, collection_time, server_id, server_name, ag_name, database_name, replica_server_name, is_local) VALUES ($1,$2,$3,$4,$5,$6,$4,true)",
                CollectionIdGenerator.Next(), at, id, name, group, database);
        }

        /* A distributed group names its member group as the replica, in the case it was typed in. */
        if (linkRole is not null)
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO dag_link_states (collection_id, collection_time, server_id, server_name, dag_name, member_ag_name, role_desc, is_local) VALUES ($1,$2,$3,$4,'dag','AG1',$5,true)",
                CollectionIdGenerator.Next(), now.AddMinutes(-2), id, name, linkRole);
        }

        /* The newest state row says ONLINE and not standby, unless the standby row is the newest. */
        foreach (var (at, standby) in standbyAt is not { } standbyTime ? [] : new[] { (standbyTime, true), (now.AddMinutes(-3), false) })
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO database_states (collection_id, collection_time, server_id, server_name, database_name, database_id, state_desc, is_in_standby) VALUES ($1,$2,$3,$4,$5,5,'ONLINE',$7), ($1,$2,$3,$4,$6,6,'ONLINE',false)",
                CollectionIdGenerator.Next(), at, id, name, InGroup, Local, standby);
        }

        foreach (var (database, databaseId) in new[] { (InGroup, 5), (Local, 6) })
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO index_object_stats (collection_id, collection_time, server_id, server_name, database_name, database_id, schema_name, object_id, table_name, index_id, index_name, index_type_desc, key_columns, is_unique, is_primary_key, reserved_mb, total_rows, user_seeks, user_scans, user_lookups, user_updates, partition_count, data_compression_desc, sqlserver_start_time) VALUES ($1,$2,$3,$4,$5,$6,'dbo',100,'T',2,'IX_Unread','NONCLUSTERED','[A]',false,false,1024,1000,0,0,0,0,1,'PAGE',$7)",
                CollectionIdGenerator.Next(), now.AddHours(-1), id, name, database, databaseId, start);
        }
    }
}
