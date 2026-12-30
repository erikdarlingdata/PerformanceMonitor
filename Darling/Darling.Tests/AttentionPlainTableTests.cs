/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the live facts mint their own scratch databases through ScratchPostgres and never touch another
   test's rows, so they are deliberately NOT [Collection("live-postgres")]. */

/// <summary>
/// The attention table is a hypertable outside the compression grid on a TimescaleDB store (#8967, its own compression policy since #9216) and a plain table on every
/// other store (it was plain everywhere from #5640 on). It joins none of the compression grid (#3035, #3044, #3107), so the
/// grid does not move (<see cref="TimescaleSupport.HypertableCount"/> stays 72). Pins the opt-out census (the plain tables, which
/// no longer include this one), the deferral census (exactly this one table), the retention paths (drop_chunks on a hypertable,
/// the 30-day time-sliced DELETE on a plain table), the V179 rung's shape on a live store, and the per-database session-name arm
/// the Azure own-session fallback needs.
/// </summary>
public sealed class AttentionPlainTableTests
{
    private const int TestServerId = -717180;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static PgMigrations.Migration Rung => PgMigrations.Scripts.Single(m => m.Version == 179);

    [Fact]
    public void TheOptOutCensus_ListsExactlyTheAttentionTable()
    {
        /* Every opt-out is a table that is NOT in the hypertable grid. The list is exact, so the exception cannot spread
           silently: a second entry reddens here, and its author has to argue the grid decision again. */
        var optedOut = CollectorCatalog.All.Where(c => c.StaysPlainTable).Select(c => c.TargetTable).ToArray();
        Assert.Equal(new[] { "query_store_forced_plans", "query_store_hints", "database_protection", "agent_alerts", "identity_capacity", "object_inventory", "object_dependencies", "schema_capture_passes", "column_stats_runs", "resource_governor_stats", "fixed_drive_stats", "agent_permission_snapshots", "ssrs_execution_log", "pg_standby_stats", "pg_slru_stats", "pg_sequence_capacity", "pg_index_gaps", "pg_security_checks", "pg_subscription_stats", "pg_wraparound_tables", "pg_wait_insights", "pg_instance_events", "pg_instance_metrics", "pg_instance_cluster", "instance_cloud_metrics", "instance_cloud_events", "instance_cloud_state", "pg_patroni_cluster", "pg_patroni_history", "pg_pgbouncer_stats", "pg_pgbouncer_clients", "pg_disk_usage", "pg_cron_job_runs", "pg_host_stats", "pg_autovacuum_workers", "pg_progress" }, optedOut);

        /* A hypertable that joins none of the compression grid is declared too, and the list is exact for the same reason. */
        var deferred = CollectorCatalog.All.Where(c => c.CompressionOffGrid).Select(c => c.TargetTable).ToArray();

        Assert.DoesNotContain(TimescaleSupport.HypertableTables, t => t.StaysPlainTable);
        Assert.DoesNotContain(TimescaleSupport.HypertableTables, t => t.CompressionOffGrid);
        Assert.DoesNotContain("attention_events", TimescaleSupport.CompressionPhaseOrder);
        Assert.Equal(CollectorCatalog.All.Count - optedOut.Length - deferred.Length, TimescaleSupport.HypertableTables.Count);

        /* The conversion walk takes the deferred table too; the compression walk and the phase order do not. */
        Assert.Contains(TimescaleSupport.ConvertedTables, t => t.TargetTable == "attention_events");
        Assert.Equal(TimescaleSupport.HypertableTables.Count + deferred.Length, TimescaleSupport.ConvertedTables.Count);

        /* The grid did not move: 76 catalog hypertables plus collection_log. */
        Assert.Equal(77, TimescaleSupport.HypertableTables.Count);
        Assert.Equal(78, TimescaleSupport.HypertableCount);
    }

    [Fact]
    public void TheRetention_IsThirtyDays_AndAPlainTableTakesTheTimeSlicedDelete()
    {
        Assert.Equal(30, CollectorScheduleDefaults.All["attention"].RetentionDays);

        var delete = DarlingRetention.DeleteSqlFor(AttentionCollector.Instance);
        Assert.Contains("attention_events", delete, StringComparison.Ordinal);
        Assert.Contains("collection_time", delete, StringComparison.Ordinal);
    }

    [Fact]
    public void TheV179Index_IsServerIdThenCollectionTime_AsTheGeneratorWouldEmitIt()
    {
        Assert.Contains("CREATE INDEX IF NOT EXISTS idx_attention_events_time ON collect.attention_events(server_id, collection_time);", Rung.Sql, StringComparison.Ordinal);
        Assert.Equal(
            "CREATE INDEX IF NOT EXISTS idx_attention_events_time ON attention_events(server_id, collection_time);",
            PgSchemaGenerator.CreateIndex(AttentionCollector.Instance));
    }

    [Fact]
    public void TheAzureOwnSessionFallback_ReadsThePerDatabaseAttentionSessionName()
    {
        var runner = RepoFile.ReadRepoFileLf("Darling", "PerformanceMonitor.Darling.Service", "DarlingCollectorRunner.cs");
        Assert.Contains(
            "AttentionCollector => AlwaysOnReadSessionName(server, databaseName, AlwaysOnXeSessionKind.Attention),",
            runner, StringComparison.Ordinal);

        /* All three arms sit in the one switch, so a fourth session kind cannot be added to one half only. */
        var start = runner.IndexOf("context.AlwaysOnSessionName = definition switch", StringComparison.Ordinal);
        Assert.True(start >= 0);
        var end = runner.IndexOf("_ => null,", start, StringComparison.Ordinal);
        var arms = runner[start..end];
        Assert.Contains("DeadlocksCollector =>", arms, StringComparison.Ordinal);
        Assert.Contains("BlockedProcessReportCollector =>", arms, StringComparison.Ordinal);
        Assert.Contains("AttentionCollector =>", arms, StringComparison.Ordinal);
    }

    [Fact]
    public async Task V179_OnALiveStore_IsIdempotent_HasTheDefaults_AndTheMuteRuleColumn()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the V179 rung's live pin (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            const string ColumnSql =
                "SELECT data_type || ':' || is_nullable || ':' || coalesce(column_default, '') FROM information_schema.columns "
                + "WHERE table_schema = 'config' AND table_name = '{0}' AND column_name = '{1}'";

            /* The alert settings: on (V216 moved the default from V179's off), 10 and 60 per minute. */
            Assert.Equal("boolean:NO:true", await ScalarAsync(connection, string.Format(ColumnSql, "config_alert_settings", "client_timeouts_enabled"), ct));
            Assert.Equal("integer:NO:10", await ScalarAsync(connection, string.Format(ColumnSql, "config_alert_settings", "client_timeouts_warning_per_minute"), ct));
            Assert.Equal("integer:NO:60", await ScalarAsync(connection, string.Format(ColumnSql, "config_alert_settings", "client_timeouts_critical_per_minute"), ct));

            /* The mute-rule match: nullable text, no default. */
            Assert.Equal("text:YES:", await ScalarAsync(connection, string.Format(ColumnSql, "config_mute_rules", "client_app_pattern"), ct));


            /* The table: a plain table, indexed (server_id, collection_time). */
            Assert.Equal(1L, await ScalarAsync(connection,
                "SELECT count(*) FROM pg_indexes WHERE schemaname = 'collect' AND tablename = 'attention_events' AND indexname = 'idx_attention_events_time' "
                + "AND indexdef LIKE '%(server_id, collection_time)'", ct));

            /* Run the rung's text twice more: nothing moves, nothing throws. */
            await ExecAsync(connection, Rung.Sql, ct);
            await ExecAsync(connection, Rung.Sql, ct);
            Assert.Equal("text:YES:", await ScalarAsync(connection, string.Format(ColumnSql, "config_mute_rules", "client_app_pattern"), ct));
            Assert.Equal("boolean:NO:true", await ScalarAsync(connection, string.Format(ColumnSql, "config_alert_settings", "client_timeouts_enabled"), ct));

            /* An upgrade: the rung's columns and table taken away (a store one rung behind), then the rung's text brings them back. */
            await ExecAsync(connection, "DROP TABLE collect.attention_events", ct);
            await ExecAsync(connection, "ALTER TABLE config.config_mute_rules DROP COLUMN client_app_pattern", ct);
            await ExecAsync(connection,
                "ALTER TABLE config.config_alert_settings DROP COLUMN client_timeouts_enabled, DROP COLUMN client_timeouts_warning_per_minute, DROP COLUMN client_timeouts_critical_per_minute", ct);

            /* A rule saved before the upgrade survives the rung: the added column is nullable, so the old rule has no client-application match. */
            await ExecAsync(connection, "INSERT INTO config.config_mute_rules (id, enabled, created_at_utc) VALUES ('old-rule', TRUE, now() AT TIME ZONE 'UTC')", ct);

            await ExecAsync(connection, Rung.Sql, ct);
            Assert.Equal("text:YES:", await ScalarAsync(connection, string.Format(ColumnSql, "config_mute_rules", "client_app_pattern"), ct));
            Assert.Equal("integer:NO:60", await ScalarAsync(connection, string.Format(ColumnSql, "config_alert_settings", "client_timeouts_critical_per_minute"), ct));
            Assert.Equal(1L, await ScalarAsync(connection, "SELECT count(*) FROM pg_indexes WHERE schemaname = 'collect' AND tablename = 'attention_events'", ct));
            Assert.Equal(1L, await ScalarAsync(connection, "SELECT count(*) FROM config.config_mute_rules WHERE id = 'old-rule' AND client_app_pattern IS NULL", ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task OnATimescaleStore_TheStartupWalkMakesItAHypertableWithNoPolicy_AndTheSweepDropsChunksAndDeletesNoRows()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the attention hypertable live pin (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescale = await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
        if (timescale)
        {
            /* No background policy job reshapes the tables under the assertions. */
            await ExecAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        }

        var bodySucceeded = false;
        try
        {
            if (timescale)
            {
                /* The start-up walk: conversion over the grid and the deferred table (72), compression over the grid alone (71). */
                Assert.Equal(TimescaleSupport.ConvertedTables.Count, await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct));
                Assert.Equal(TimescaleSupport.HypertableTables.Count, await TimescaleSupport.ApplyCompressionPolicyAsync(connection, null, ct));

                Assert.Equal(1L, await ScalarAsync(connection,
                    "SELECT count(*) FROM timescaledb_information.hypertables WHERE hypertable_schema = 'collect' AND hypertable_name = 'attention_events'", ct));
                Assert.Equal(0L, await ScalarAsync(connection,
                    "SELECT count(*) FROM timescaledb_information.jobs WHERE hypertable_schema = 'collect' AND hypertable_name = 'attention_events'", ct));
                Assert.Equal(1L, await ScalarAsync(connection,
                    "SELECT count(*) FROM pg_indexes WHERE schemaname = 'collect' AND tablename = 'attention_events' AND indexname = 'idx_attention_events_time'", ct));
            }

            /* Rows: 45 and 32 days old (past the horizon), 29 days, 1 day and now (inside it). One clock, read once here,
               both seeds the rows and measures their ages below: a run that crosses midnight UTC between the seed and the
               read would otherwise find every row a day older than it was seeded. The purge measures from its own clock a
               few seconds later, and every row sits a full day or more from its 30-day horizon. */
            var seedTime = "TIMESTAMP '" + DateTime.UtcNow.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture) + "'";
            await ExecAsync(connection, "DELETE FROM collect.attention_events WHERE server_id = " + TestServerId, ct);
            await ExecAsync(connection,
                "INSERT INTO collect.attention_events (attention_event_id, collection_time, server_id, server_name, event_kind, attention_count) "
                + "SELECT 700000 + d, " + seedTime + " - make_interval(days => d), " + TestServerId + ", 'plain-table-test', 'count', 1 "
                + "FROM unnest(ARRAY[45, 32, 29, 1, 0]) AS d", ct);

            var log = new CapturingTestLogger();
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var summary = await DarlingRetention.PurgeAsync(postgres, timescaleAvailable: timescale, log, ct);

            Assert.Equal("0,1,29", await ScalarAsync(connection,
                "SELECT string_agg(d::text, ',' ORDER BY d) FROM (SELECT ((" + seedTime + ")::date - collection_time::date) AS d "
                + "FROM collect.attention_events WHERE server_id = " + TestServerId + ") AS x", ct));

            if (timescale)
            {
                /* Each expired day was its own chunk and went whole: two chunks dropped, no row deleted. */
                Assert.Equal(2, summary.ChunksDropped);
                Assert.Equal(0, summary.RowsDeleted);
            }
            else
            {
                Assert.Equal(2, summary.RowsDeleted);
            }

            /* No failed drop_chunks warning for the table. */
            Assert.DoesNotContain("attention_events", string.Join("\n", log.Joined.Split('\n').Where(l => l.Contains("Warning", StringComparison.Ordinal))), StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheCountRowAndTheSamples_GoThroughTheProductsWriter_WithTheRunsTimeAndANullEventTime()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the attention count-row live pin (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            var definition = AttentionCollector.Instance;
            var runTime = new DateTime(2026, 10, 12, 12, 0, 0, DateTimeKind.Unspecified);
            var sampleTime = runTime.AddDays(-3);
            var rows = new[]
            {
                new AttentionCollector.Row { EventKind = AttentionCollector.KindSample, EventTime = sampleTime, AttentionCount = 0, DatabaseName = "db", StatementText = "SELECT 1" },
                new AttentionCollector.Row { EventKind = AttentionCollector.KindCount, EventTime = null, AttentionCount = 7 },
            };

            var writer = new PgCollectorRowWriter();
            await using (var importer = await connection.BeginBinaryImportAsync(PgCollectorRowWriter.CopyCommandFor(definition), ct))
            {
                writer.Importer = importer;
                foreach (var row in rows)
                {
                    await importer.StartRowAsync(ct);
                    writer.Value(CollectionIdGenerator.Next());
                    writer.Value(runTime).Value(TestServerId).Value("count-row-test");
                    writer.BeginPayload();
                    definition.WritePayload(row, writer, new CollectorContext { ServerId = TestServerId, ServerName = "count-row-test", CollectionTime = runTime, Deltas = null! });
                    writer.EndPayload(definition.PayloadColumns.Count);
                }

                await importer.CompleteAsync(ct);
            }

            /* Both rows carry the run's time as collection_time (the count never takes the sample's older event_time), the count row
               has no event_time, and the sum of attention_count is the counter's delta alone. */
            Assert.Equal("count:2026-10-12 12:00:00:<null>:7|sample:2026-10-12 12:00:00:2026-10-09 12:00:00:0", (string)(await ScalarAsync(connection,
                "SELECT string_agg(event_kind || ':' || to_char(collection_time, 'YYYY-MM-DD HH24:MI:SS') || ':' || COALESCE(to_char(event_time, 'YYYY-MM-DD HH24:MI:SS'), '<null>') || ':' || attention_count, '|' ORDER BY event_kind) "
                + "FROM collect.attention_events WHERE server_id = " + TestServerId, ct))!);
            Assert.Equal(7L, await ScalarAsync(connection, "SELECT sum(attention_count)::bigint FROM collect.attention_events WHERE server_id = " + TestServerId, ct));

            /* The watermark read (MAX(event_time)) is the newest SAMPLE, so a count row can never move it. */
            Assert.Equal(sampleTime, (DateTime)(await ScalarAsync(connection, "SELECT max(event_time) FROM collect.attention_events WHERE server_id = " + TestServerId, ct))!);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheServerIndexedPurge_DeletesExactlyTheRowsThePlainTimeSlicedPurgeDeletes_AndEndsOnAnEmptySlice()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the attention purge live pin (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            var cutoff = new DateTime(2026, 10, 13, 12, 0, 0, DateTimeKind.Unspecified);
            var serverIndexed = DarlingRetention.DeleteSqlFor(AttentionCollector.Instance);
            var plain = DarlingRetention.TimeSlicedDeleteSql("attention_events", "collection_time");
            Assert.NotEqual(plain, serverIndexed);

            /* An empty table: the first slice finds no oldest time, deletes nothing, and the drain ends. */
            Assert.Equal(0, await DrainAsync(connection, serverIndexed, cutoff, ct));

            /* Server ids with gaps and a negative one, a busy server, and the oldest expired row on the LAST server id
               (the loose index scan must reach it). Six day slices are expired, two are live; the insert order is shuffled
               so heap order is not time order. */
            await ExecAsync(connection,
                "INSERT INTO collect.attention_events (attention_event_id, collection_time, server_id, server_name, event_kind) "
                + "SELECT g, timestamp '2026-10-05 00:00:00' + (g * 7919 % 14400) * interval '1 minute', "
                + "       CASE WHEN g % 10 < 5 THEN 3 WHEN g % 10 = 5 THEN -4 WHEN g % 10 = 6 THEN 17 WHEN g % 10 = 7 THEN 4242 WHEN g % 10 = 8 THEN 90001 ELSE 7 END, "
                + "       'srv', 'sample' "
                + "FROM generate_series(1, 6000) AS g ORDER BY md5(g::text)", ct);
            await ExecAsync(connection,
                "INSERT INTO collect.attention_events (attention_event_id, collection_time, server_id, server_name, event_kind) "
                + "VALUES (100001, timestamp '2026-10-01 03:00:00', 90002, 'srv', 'sample'), (100002, timestamp '2026-10-13 12:00:00', 3, 'srv', 'sample')", ct);
            await ExecAsync(connection, "ANALYZE collect.attention_events", ct);

            var expired = (long)(await ScalarAsync(connection, $"SELECT count(*) FROM collect.attention_events WHERE collection_time < timestamp '{cutoff:yyyy-MM-dd HH:mm:ss}'", ct))!;
            var live = (long)(await ScalarAsync(connection, "SELECT count(*) FROM collect.attention_events", ct))! - expired;
            Assert.True(expired > 5000 && live > 500, $"expired {expired}, live {live}");

            /* Each shape runs in a transaction that is rolled back, so both see the same rows. */
            var survivors = new List<string>();
            foreach (var sql in new[] { plain, serverIndexed })
            {
                await ExecAsync(connection, "BEGIN", ct);
                var deleted = await DrainAsync(connection, sql, cutoff, ct);
                survivors.Add((string)(await ScalarAsync(connection, "SELECT coalesce(string_agg(attention_event_id::text, ',' ORDER BY attention_event_id), '') FROM collect.attention_events", ct))!);
                await ExecAsync(connection, "ROLLBACK", ct);
                Assert.Equal(expired, deleted);
            }

            Assert.Equal(survivors[0], survivors[1]);
            Assert.Equal(live, survivors[1].Split(',').Length);

            /* Live (committed) run of the shipped statement: the oldest row on the last server id goes too. */
            Assert.Equal((int)expired, await DrainAsync(connection, serverIndexed, cutoff, ct));
            Assert.Equal(0L, await ScalarAsync(connection, "SELECT count(*) FROM collect.attention_events WHERE attention_event_id = 100001", ct));
            Assert.Equal(live, (long)(await ScalarAsync(connection, "SELECT count(*) FROM collect.attention_events", ct))!);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /* The production drain loop (one oldest day per execution, ended by a slice that deletes nothing). */
    private static async Task<int> DrainAsync(NpgsqlConnection connection, string sql, DateTime cutoff, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        command.Parameters.AddWithValue(cutoff);
        return await DarlingRetention.DrainBatchesAsync(async token => (await command.ExecuteNonQueryAsync(token), 1), ct);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        return await command.ExecuteScalarAsync(ct);
    }
}
