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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: a scratch database made through ScratchPostgres. */

/// <summary>
/// #12131: <c>PG_INVALID_INDEX</c>. An index a failed <c>CREATE INDEX CONCURRENTLY</c> left invalid is a finding only when it is invalid in the newest sample and in an
/// older sample at least half a collection interval before it, so a build that is still running never fires. The window is the collector's latest-value lookback, so under an
/// hourly schedule a sample more than a day old does not count.
/// </summary>
public sealed class PgInvalidIndexFindingTests
{
    private static readonly DateTime s_now = new(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc);

    private static DarlingPgIndexUsageReader.PgInvalidIndexRow Row(string index, bool ready = true, long bytes = 1_000_000, string database = "app", string table = "orders") =>
        new(database, "public", table, index, ready, bytes, s_now, s_now.AddDays(-1));

    private static Dictionary<string, Fact> Lookup(Fact fact) => new(StringComparer.Ordinal) { [fact.Key] = fact };

    [Fact]
    public void NoInvalidIndex_EmitsNothing()
    {
        Assert.Null(PgTargetInvalidIndexFinding.ToFact([], serverId: 7));
    }

    [Fact]
    public void TheFactNamesTheLargestIndex_CountsNotReadyApart_AndRanksTheLargestThree()
    {
        var fact = PgTargetInvalidIndexFinding.ToFact(
            [Row("small_idx", ready: true, bytes: 10), Row("big_idx", ready: false, bytes: 9_000_000, table: "invoices"), Row("mid_idx", ready: true, bytes: 500), Row("tiny_idx", ready: false, bytes: 1)],
            serverId: 7)!;

        Assert.Equal(PgTargetFactKeys.InvalidIndex, fact.Key);
        Assert.Equal(4, fact.Value);
        Assert.Equal(7, fact.ServerId);
        Assert.Equal("app", fact.DatabaseName);
        Assert.Equal("public.big_idx ON invoices", fact.ObjectName);
        Assert.Equal(2, fact.Metadata[PgTargetAdvice.InvalidIndexNotReadyKey]);
        Assert.Equal(2, fact.Metadata[PgTargetAdvice.InvalidIndexReadyKey]);
        Assert.Equal(["public.big_idx ON invoices", "public.mid_idx ON orders", "public.small_idx ON orders"], fact.Ranked.ConvertAll(r => r.ObjectName));
        Assert.Equal(1, fact.Ranked[0].Figures![PgTargetAdvice.InvalidIndexFigureNotReady]);
        Assert.Equal(0, fact.Ranked[1].Figures![PgTargetAdvice.InvalidIndexFigureNotReady]);
    }

    [Fact]
    public void TheFactScoresCritical_AndTheAdviceNamesEachIndex_TheStateAndTheDropThenRebuild()
    {
        var fact = PgTargetInvalidIndexFinding.ToFact(
            [Row("orders_cust_idx", ready: false, bytes: 8L * 1024 * 1024), Row("orders_date_idx", ready: true, bytes: 2L * 1024 * 1024, database: "sales"), Row("a", bytes: 1), Row("b", bytes: 1)],
            serverId: 7)!;

        Assert.Equal(PgTargetScorer.InvalidIndexSeverity, PgTargetScorer.ScoreBase(fact));
        Assert.True(PgTargetScorer.InvalidIndexSeverity >= 0.8);
        Assert.False(PgTargetFactKeys.IsConfigAdvisoryRoot(PgTargetFactKeys.InvalidIndex));
        Assert.Null(PgTargetFactKeys.ConfigPgSettingName(PgTargetFactKeys.InvalidIndex));

        var advice = PgTargetAdvice.Compose(fact.Key, Lookup(fact));
        Assert.NotNull(advice);
        Assert.Contains("4 indexes are invalid", advice!.Headline);
        Assert.Contains("1 not ready, 3 ready but invalid", advice.Headline);
        Assert.Contains("public.orders_cust_idx ON orders", advice.Headline);
        Assert.Contains("app: public.orders_cust_idx ON orders (not ready, still being built or dead, 8 MB)", advice.Investigation);
        Assert.Contains("sales: public.orders_date_idx ON orders (ready but invalid, 2 MB)", advice.Investigation);
        Assert.Contains("1 more are invalid too: get_pg_index_usage", advice.Investigation);
        Assert.Contains("still maintains it", advice.Investigation);
        Assert.Contains("In app: DROP INDEX CONCURRENTLY public.orders_cust_idx;", advice.Remediation);
        Assert.Contains("In sales: DROP INDEX CONCURRENTLY public.orders_date_idx;", advice.Remediation);
        Assert.Contains("re-run the original CREATE INDEX CONCURRENTLY", advice.Remediation);

        Assert.NotNull(PgTargetAdvice.Static(PgTargetFactKeys.InvalidIndex));
        Assert.Contains(PgTargetToolRecommendations.GetForKey(PgTargetFactKeys.InvalidIndex)!, r => r.Tool == "get_pg_index_usage");
    }

    private static string[] Names(Fact fact) =>
        fact.Ranked.Select(r => r.ObjectName[..r.ObjectName.IndexOf(PgTargetAdvice.InvalidIndexTableSeparator, StringComparison.Ordinal)]).Order(StringComparer.Ordinal).ToArray();

    private static async Task InsertAsync(
        NpgsqlConnection connection, CancellationToken ct, int serverId, string name, DateTime at, string index, bool? valid, bool? ready = true, string database = "app")
    {
        await using var cmd = new NpgsqlCommand(@"
INSERT INTO pg_index_usage_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, index_name, index_scans,
     tuples_read, tuples_fetched, blocks_read, blocks_hit, index_bytes, table_bytes, is_unique, is_primary_key, is_valid, is_ready,
     is_replica_identity, is_partial, is_expression, supports_constraint, index_method, column_count, index_definition, stats_reset)
VALUES ($1,$2,$3,$4,$5,'public','orders',$6, 0, 0,0,0,0, 1000000, 20000000, false,false,$7,$8, false,false,false,false, 'btree', 1,
        'CREATE INDEX x ON public.orders USING btree (grp)', NULL)", connection)
        {
            Parameters =
            {
                new() { Value = CollectionIdGenerator.Next() }, new() { Value = at }, new() { Value = serverId }, new() { Value = name },
                new() { Value = database }, new() { Value = index }, new() { Value = (object?)valid ?? DBNull.Value }, new() { Value = (object?)ready ?? DBNull.Value },
            },
        };
        await cmd.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task Collector_FiresOnlyForAnIndexInvalidInTheNewestAndAnOlderSample_AndTheScheduleSetsTheGap()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live invalid index pin.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);

            const string name = "darling-pg-invalid-index-e2e";
            var serverId = ServerIdHelper.GetDeterministicHashCode(name);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, serverId, name, MonitoredEngineKind.Postgres, 17, ct);

            var windowEnd = DateTime.UtcNow.AddMinutes(-1);
            windowEnd = new DateTime(windowEnd.Year, windowEnd.Month, windowEnd.Day, windowEnd.Hour, windowEnd.Minute, 0, DateTimeKind.Utc);
            var naiveEnd = DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified);
            var newest = naiveEnd.AddMinutes(-30);
            var dayOld = newest.AddHours(-25);
            var hourOld = newest.AddHours(-1);

            /* Two samples a day apart, the shipped daily interval. */
            await InsertAsync(connection, ct, serverId, name, dayOld, "failed_not_ready", false, ready: false);
            await InsertAsync(connection, ct, serverId, name, newest, "failed_not_ready", false, ready: false);
            await InsertAsync(connection, ct, serverId, name, dayOld, "failed_ready", false);
            await InsertAsync(connection, ct, serverId, name, hourOld, "failed_ready", false);
            await InsertAsync(connection, ct, serverId, name, newest, "failed_ready", false);
            /* The scheduler keeps due times on a grid but stamps the real start time, so two daily samples are often a little under a day apart: this one
               is 24 hours less 30 seconds before the newest, and must fire under the daily schedule (a whole-interval gap dropped it on those days). */
            await InsertAsync(connection, ct, serverId, name, newest.AddHours(-24).AddSeconds(30), "failed_a_little_under_a_day", false);
            await InsertAsync(connection, ct, serverId, name, newest, "failed_a_little_under_a_day", false);
            /* A build running now: invalid in the newest sample only, and a second one invalid an hour before it. */
            await InsertAsync(connection, ct, serverId, name, newest, "building_now", false, ready: false);
            await InsertAsync(connection, ct, serverId, name, hourOld, "building_an_hour", false, ready: false);
            await InsertAsync(connection, ct, serverId, name, newest, "building_an_hour", false, ready: false);
            /* Rebuilt since (valid in the newest sample), dropped since (absent from it), and a NULL is_valid, which reads as valid. */
            await InsertAsync(connection, ct, serverId, name, dayOld, "fixed", false);
            await InsertAsync(connection, ct, serverId, name, newest, "fixed", true);
            await InsertAsync(connection, ct, serverId, name, dayOld, "dropped", false);
            await InsertAsync(connection, ct, serverId, name, dayOld, "null_valid", null);
            await InsertAsync(connection, ct, serverId, name, newest, "null_valid", null);
            /* Another database whose newest sample is later: its own newest sample decides, not this database's. */
            await InsertAsync(connection, ct, serverId, name, dayOld, "other_db_failed", false, database: "other");
            await InsertAsync(connection, ct, serverId, name, newest.AddMinutes(5), "other_db_failed", false, database: "other");

            var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await using (postgres)
            {
                var collector = new PgTargetFactCollector(postgres);
                var context = new AnalysisContext
                {
                    ServerId = serverId, ServerName = name, TimeRangeStart = windowEnd.AddHours(-4), TimeRangeEnd = windowEnd, ServerUtcOffset = TimeSpan.Zero,
                };

                var fact = Assert.Single(await collector.CollectFactsAsync(context), f => f.Key == PgTargetFactKeys.InvalidIndex);
                Assert.Equal(4, fact.Value);
                /* The fact ranks three, so the full list comes from the read itself (the daily window is two days). */
                var daily = await DarlingPgIndexUsageReader.GetInvalidIndexesAsync(postgres, serverId, windowEnd.AddDays(-2), windowEnd, 1440, ct);
                Assert.Equal(["failed_a_little_under_a_day", "failed_not_ready", "failed_ready", "other_db_failed"], daily.Select(r => r.IndexName!).Order(StringComparer.Ordinal).ToArray());
                Assert.Equal(1, fact.Metadata[PgTargetAdvice.InvalidIndexNotReadyKey]);
                Assert.Equal(3, fact.Metadata[PgTargetAdvice.InvalidIndexReadyKey]);

                /* The operator sets the collector to hourly: an index invalid an hour before the newest sample now has the older sample the rule asks for, and a sample a day
                   old is outside the hourly lookback. */
                await using (var schedule = new NpgsqlCommand(
                    "INSERT INTO config_collector_schedules (server_id, collector_name, frequency_minutes, retention_days, enabled) VALUES ($1,'pg_index_usage_stats',60,NULL,TRUE)", connection)
                {
                    Parameters = { new() { Value = serverId } },
                })
                {
                    await schedule.ExecuteNonQueryAsync(ct);
                }

                fact = Assert.Single(await collector.CollectFactsAsync(context), f => f.Key == PgTargetFactKeys.InvalidIndex);
                Assert.Equal(2, fact.Value);
                Assert.Equal(["public.building_an_hour", "public.failed_ready"], Names(fact));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }
}
