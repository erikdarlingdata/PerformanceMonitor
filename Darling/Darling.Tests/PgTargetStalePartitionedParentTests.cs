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
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12135: a partitioned parent is never analyzed by autovacuum, so its own statistics stay at the last manual ANALYZE.
/// The collector stores a parent row (<c>is_partitioned_parent</c>) with the partitions' live rows and the parent's
/// <c>reltuples</c>, and <c>PG_STALE_PARTITIONED_STATISTICS</c> reads it.
/// </summary>
[Collection("live-postgres")]
public sealed class PgTargetStalePartitionedParentTests
{
    private const string ServerName = "darling-pg-target-stale-parent";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static readonly DateTime StampedAnalyze = new(2026, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);

    [Fact]
    public async Task PlantedParents_NameOnlyTheNeverAnalyzedAndTheDriftedOnes_AndKeepNoSampleYetApart()
    {
        var (cs, ct) = (Environment.GetEnvironmentVariable("DARLING_TEST_PG"), TestContext.Current.CancellationToken);
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the partitioned parent statistics read.");

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.Postgres, 18, ct);
            var windowEnd = DateTime.SpecifyKind(new DateTime(DateTime.UtcNow.Ticks - (DateTime.UtcNow.Ticks % TimeSpan.TicksPerMinute)), DateTimeKind.Unspecified).AddMinutes(-1);
            var windowStart = windowEnd.AddHours(-4);
            var context = new AnalysisContext
            {
                ServerId = ServerId,
                ServerName = ServerName,
                TimeRangeStart = windowStart,
                TimeRangeEnd = windowEnd,
                ServerUtcOffset = TimeSpan.Zero,
            };

            for (var h = 0; h < 5; h++)
            {
                var at = windowStart.AddHours(h);

                /* Never analyzed: partitions hold rows, no stamp, reltuples -1. Worst (the line is the 50 floor). */
                await PlantAsync(connection, at, "never_parent", live: 50_000, reltuples: -1, threshold: 50, analyzed: false, ct);
                /* Analyzed once, the partitions have since grown from 1,000 to 10,000 rows against a line of 150. */
                await PlantAsync(connection, at, "drifted_parent", live: 10_000, reltuples: 1_000, threshold: 150, analyzed: true, ct);
                /* Recently analyzed and matching: not named. */
                await PlantAsync(connection, at, "fresh_parent", live: 1_020, reltuples: 1_000, threshold: 150, analyzed: true, ct);
                /* A statistics reset or crash recovery cleared the stamp but the parent keeps the estimate its last ANALYZE left: not never analyzed, and not drifted (#12135 review). */
                await PlantAsync(connection, at, "stamp_cleared_parent", live: 1_020, reltuples: 1_000, threshold: 150, analyzed: false, ct);
                /* Drifted for three samples, then analyzed (reltuples catches up): the run ended. */
                await PlantAsync(connection, at, "cleared_parent", live: 10_000, reltuples: h < 3 ? 1_000 : 10_000, threshold: h < 3 ? 150 : 1_050, analyzed: true, ct,
                    analyzedAt: StampedAnalyze.AddHours(h < 3 ? 0 : 3));
                /* Never analyzed but the partitions hold no rows: nothing to estimate. */
                await PlantAsync(connection, at, "empty_parent", live: 0, reltuples: -1, threshold: 50, analyzed: false, ct);
                /* An ordinary table with no stamp and rows: this fact is about parents only. */
                await PlantAsync(connection, at, "ordinary_table", live: 5_000, reltuples: null, threshold: 550, analyzed: false, ct, parent: false);
                /* Newest samples only: a parent that has two samples is no sample yet, not a verdict. */
                if (h >= 3)
                    await PlantAsync(connection, at, "young_parent", live: 9_000, reltuples: -1, threshold: 50, analyzed: false, ct);
                /* Dropped: stale through h = 2, absent from the newest pass. */
                if (h <= 2)
                    await PlantAsync(connection, at, "dropped_parent", live: 9_000, reltuples: -1, threshold: 50, analyzed: false, ct);
            }

            var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(context);

            var fact = Assert.Single(facts, f => f.Key == PgTargetFactKeys.StalePartitionedStatistics);
            Assert.Equal("public.never_parent", fact.ObjectName);
            Assert.Equal(new[] { "public.never_parent", "public.drifted_parent" }, fact.Ranked.Select(r => r.ObjectName).ToArray());
            var m = fact.Metadata;
            Assert.Equal(1, m[PgTargetScorer.StaleStatsNeverAnalyzedKey]);
            Assert.Equal(2, m[PgTargetScorer.StaleStatsTablesKey]);
            Assert.Equal(50_000, m[PgTargetScorer.StalePartitionLiveRowsKey]);
            Assert.Equal(-1, m[PgTargetScorer.StaleParentReltuplesKey]);
            Assert.Equal(PgTargetScorer.BacklogPersistenceSamples, m[PgTargetScorer.BacklogTrailingSamplesKey]);
            Assert.Equal(5, m[PgTargetScorer.BacklogSamplesInWindowKey]);
            Assert.True(PgTargetScorer.ScoreBase(fact) >= 1.0 - 1e-9, "a parent never analyzed with rows reads at the top of the ramp");

            /* The ordinary table's own arm is untouched by the parent rows and the parent rows never reach it. */
            Assert.DoesNotContain(facts, f => f.Key == PgTargetFactKeys.StaleStatistics && f.ObjectName is not null && f.ObjectName.EndsWith("_parent", StringComparison.Ordinal));

            /* The database's counters reset inside the window: a missing stamp and a collapsed live count are the reset, not a verdict. */
            for (var h = 0; h < 5; h++)
                await PlantDatabaseStatsAsync(connection, windowStart.AddHours(h), statsReset: windowStart.AddMinutes(30), ct);
            var afterReset = await new PgTargetFactCollector(postgres).CollectFactsAsync(context);
            Assert.DoesNotContain(afterReset, f => f.Key == PgTargetFactKeys.StalePartitionedStatistics);

            /* No sample yet is no verdict either: no parent rows at all. */
            await DeleteRowsAsync(connection, ct);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.Postgres, 18, ct);
            var none = await new PgTargetFactCollector(postgres).CollectFactsAsync(context);
            Assert.DoesNotContain(none, f => f.Key == PgTargetFactKeys.StalePartitionedStatistics);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>#12220: a database whose only partitioned parent was dropped has a newer pass of plain tables. The parent's
    /// last stale sample must not stay the database's newest pass, so the fact stops firing at once (a sibling database
    /// that still has its parent keeps firing, which shows the read is not simply off).</summary>
    [Fact]
    public async Task ADroppedOnlyParent_WithANewerPassOfPlainTables_FiresNoStaleStatisticsFact()
    {
        var (cs, ct) = (Environment.GetEnvironmentVariable("DARLING_TEST_PG"), TestContext.Current.CancellationToken);
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the partitioned parent statistics read.");

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.Postgres, 18, ct);
            var windowEnd = DateTime.SpecifyKind(new DateTime(DateTime.UtcNow.Ticks - (DateTime.UtcNow.Ticks % TimeSpan.TicksPerMinute)), DateTimeKind.Unspecified).AddMinutes(-1);
            var windowStart = windowEnd.AddHours(-4);
            var context = new AnalysisContext
            {
                ServerId = ServerId,
                ServerName = ServerName,
                TimeRangeStart = windowStart,
                TimeRangeEnd = windowEnd,
                ServerUtcOffset = TimeSpan.Zero,
            };

            for (var h = 0; h < 5; h++)
            {
                var at = windowStart.AddHours(h);

                /* Stale for three samples, then dropped. It was the only parent of its database, whose later passes hold a plain table only. */
                if (h <= 2)
                    await PlantAsync(connection, at, "gone_parent", live: 9_000, reltuples: -1, threshold: 50, analyzed: false, ct, database: "onlydb");
                await PlantAsync(connection, at, "plain_table", live: 5_000, reltuples: null, threshold: 550, analyzed: false, ct, parent: false, database: "onlydb");

                /* A sibling database whose parent is still there and stale in every pass. */
                await PlantAsync(connection, at, "live_parent", live: 50_000, reltuples: -1, threshold: 50, analyzed: false, ct, database: "otherdb");
            }

            var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(context);

            var fact = Assert.Single(facts, f => f.Key == PgTargetFactKeys.StalePartitionedStatistics);
            Assert.Equal(new[] { "public.live_parent" }, fact.Ranked.Select(r => r.ObjectName).ToArray());
            Assert.DoesNotContain(facts, f => f.Key == PgTargetFactKeys.StalePartitionedStatistics && f.ObjectName == "public.gone_parent");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public void TheAdvice_NamesTheParentAnalyze_AndASchedule_NotAScaleFactor()
    {
        var fact = new Fact
        {
            Source = PgTargetSources.VacuumSource,
            Key = PgTargetFactKeys.StalePartitionedStatistics,
            Value = 2.0,
            ServerId = 1,
            DatabaseName = "appdb",
            ObjectName = "public.events",
            Metadata =
            {
                [PgTargetScorer.StaleStatsRatioKey] = 2.0,
                [PgTargetScorer.StaleStatsThresholdKey] = 150,
                [PgTargetScorer.StaleStatsNeverAnalyzedKey] = 0,
                [PgTargetScorer.StaleStatsTablesKey] = 1,
                [PgTargetScorer.StalePartitionLiveRowsKey] = 10_000,
                [PgTargetScorer.StaleParentReltuplesKey] = 1_000,
                [PgTargetScorer.BacklogTrailingSamplesKey] = 3,
            },
        };

        var advice = FactAdvice.Compose(PgTargetFactKeys.StalePartitionedStatistics,
            new Dictionary<string, Fact>(StringComparer.Ordinal) { [fact.Key] = fact })!;

        var text = advice.Headline + " " + advice.Investigation + " " + advice.Remediation;
        Assert.Contains("ANALYZE public.events;", advice.Remediation, StringComparison.Ordinal);
        Assert.Contains("cron.schedule", advice.Remediation, StringComparison.Ordinal);
        Assert.Contains("never analyzes a partitioned parent", advice.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("scale_factor", text, StringComparison.Ordinal);
    }

    /// <summary>pg_cron replaces a job of the same name, so two tables never share one (#13647).</summary>
    [Fact]
    public void TheSchedule_GivesTwoTablesTwoJobNames()
    {
        static string JobName(string schema, string table)
        {
            var fact = new Fact
            {
                Source = PgTargetSources.VacuumSource,
                Key = PgTargetFactKeys.StalePartitionedStatistics,
                Value = 2.0,
                ServerId = 1,
                DatabaseName = "appdb",
                ObjectName = schema + "." + table,
                Relation = new PgRelationName(schema, table),
            };
            var advice = FactAdvice.Compose(PgTargetFactKeys.StalePartitionedStatistics,
                new Dictionary<string, Fact>(StringComparer.Ordinal) { [fact.Key] = fact })!;
            return Regex.Match(advice.Remediation, @"cron\.schedule\((.+?), '0 3").Groups[1].Value;
        }

        var name = JobName("reports", "daily-summary");
        Assert.NotEmpty(name);
        Assert.NotEqual(name, JobName("reports-daily", "summary"));
        Assert.NotEqual(JobName("reports.daily", "summary"), JobName("reports", "daily.summary"));
    }

    /// <summary>
    /// The collector's own statement against the live PostgreSQL: a partitioned table with rows comes back as a parent row
    /// (flagged, with its reltuples), its partitions never carry the flag, and an ordinary table is not flagged. Skipped below
    /// PostgreSQL 14, where the collector stores no parent.
    /// </summary>
    [Fact]
    public async Task TheCollectorRead_ReturnsAPartitionedParent_FlaggedAndSeparateFromItsPartitions()
    {
        var (cs, ct) = (Environment.GetEnvironmentVariable("DARLING_TEST_PG"), TestContext.Current.CancellationToken);
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the partitioned parent collector read.");

        await using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        var major = connection.PostgreSqlVersion.Major;
        Assert.SkipWhen(major < 14, "A partitioned parent is stored from PostgreSQL 14.");

        await using var tx = await connection.BeginTransactionAsync(ct);
        foreach (var statement in new[]
        {
            "CREATE TABLE public.pp12135_parent (id int NOT NULL, v int) PARTITION BY RANGE (id)",
            "CREATE TABLE public.pp12135_p1 PARTITION OF public.pp12135_parent FOR VALUES FROM (0) TO (1000)",
            "CREATE TABLE public.pp12135_p2 PARTITION OF public.pp12135_parent FOR VALUES FROM (1000) TO (2000)",
            "INSERT INTO public.pp12135_parent SELECT g, g FROM generate_series(0, 1999) AS g",
            "CREATE TABLE public.pp12135_plain (id int)",
        })
        {
            await using var command = new NpgsqlCommand(statement, connection, tx);
            await command.ExecuteNonQueryAsync(ct);
        }

        var context = new CollectorContext
        {
            ServerId = 1,
            ServerName = "live-store-as-target",
            CollectionTime = DateTime.UtcNow,
            Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = major },
            ExcludedDatabases = Array.Empty<string>(),
            CurrentDatabaseName = connection.Database,
        };
        var sql = PgAutovacuumStatsCollector.Instance.BuildQuery(context).Text;

        var flagged = new Dictionary<string, bool>(StringComparer.Ordinal);
        long? reltuples = null;
        await using (var read = new NpgsqlCommand(sql, connection, tx))
        await using (var reader = await read.ExecuteReaderAsync(ct))
        {
            var tableAt = reader.GetOrdinal("table_name");
            var flagAt = reader.GetOrdinal("is_partitioned_parent");
            var reltuplesAt = reader.GetOrdinal("parent_reltuples");
            while (await reader.ReadAsync(ct))
            {
                var table = reader.GetString(tableAt);
                if (table.StartsWith("pp12135_", StringComparison.Ordinal))
                {
                    flagged[table] = reader.GetBoolean(flagAt);
                    if (table == "pp12135_parent")
                        reltuples = reader.IsDBNull(reltuplesAt) ? null : reader.GetInt64(reltuplesAt);
                }
            }
        }

        Assert.True(flagged.TryGetValue("pp12135_parent", out var parentFlag) && parentFlag, "the partitioned parent was not returned as a parent row");
        Assert.True(reltuples is < 0, "a parent never analyzed has a negative reltuples");
        Assert.DoesNotContain(flagged, kv => kv.Key != "pp12135_parent" && kv.Value);

        await tx.RollbackAsync(ct);
    }

    private static async Task PlantDatabaseStatsAsync(NpgsqlConnection connection, DateTime at, DateTime? statsReset, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, stats_reset)
VALUES ($1, $2, $3, $4, 'appdb', $5)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)statsReset ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp });
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task PlantAsync(
        NpgsqlConnection connection, DateTime at, string table, long live, long? reltuples, long threshold, bool analyzed, CancellationToken ct,
        DateTime? analyzedAt = null, bool parent = true, string database = "appdb")
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO pg_autovacuum_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name,
     live_tuples, dead_tuples, mods_since_analyze, inserts_since_vacuum, vacuum_threshold, insert_vacuum_threshold,
     analyze_threshold, autovacuum_disabled, total_bytes, last_vacuum, last_autovacuum, last_analyze, last_autoanalyze,
     vacuum_count, autovacuum_count, analyze_count, autoanalyze_count, is_partitioned_parent, parent_reltuples, partition_live_tuples)
VALUES ($1, $2, $3, $4, $13, 'public', $5, $10, 0, $11, 0, -1, -1, $6, FALSE, 0,
        NULL, NULL, $7, NULL, 0, 0, 0, 0, $8, $9, $12)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(table);
        command.Parameters.AddWithValue(threshold);
        command.Parameters.Add(new NpgsqlParameter { Value = analyzed ? analyzedAt ?? StampedAnalyze : DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp });
        command.Parameters.AddWithValue(parent);
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)reltuples ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint });
        /* An ordinary table carries its live rows in live_tuples and its own modifications, the parent keeps both neutral. */
        command.Parameters.AddWithValue(parent ? 0L : live);
        command.Parameters.AddWithValue(0L);
        command.Parameters.Add(new NpgsqlParameter { Value = parent ? live : DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint });
        command.Parameters.AddWithValue(database);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM pg_autovacuum_stats WHERE server_id = {ServerId}; " +
            $"DELETE FROM pg_database_stats WHERE server_id = {ServerId}; " +
            $"DELETE FROM analysis_findings WHERE server_id = {ServerId}; " +
            $"DELETE FROM analysis_muted WHERE server_id = {ServerId}; " +
            $"DELETE FROM servers WHERE server_id = {ServerId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
