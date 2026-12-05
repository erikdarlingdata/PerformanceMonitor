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
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #3933: the start-up materialization-hole scan's read shape. Its two per-bucket probes were written as a bare
/// <c>NOT EXISTS</c> and <c>EXISTS</c>, and PostgreSQL pulled both up into joins that read the whole
/// materialization and the whole source table: the defect #3905 fixed in the daily summary's not-carried probes,
/// here without even a <c>server_id</c> to bound it. On DARLING01 the start-up scan of the wait-stats baseline
/// materialized all 9,785,051 <c>wait_stats</c> rows to disk and read them through once per outage hour: 4.5 s,
/// 64,503 temp blocks, for one aggregate of twenty-three. Fenced, it is 22 ms. These pins hold the fenced shape;
/// the live half proves the same buckets come back against the old text as an oracle, and that the plan runs
/// the probes per bucket.
/// </summary>
public sealed class MaterializationHoleScanShapeSqlTests
{
    /// <summary>
    /// Every target's scan fences both probes and the candidate buckets: three <c>OFFSET 0</c>, the source
    /// probe inside the candidate subquery, and the materialization probe filtering its output, so the
    /// materialization is probed only for the buckets the source holds admitted rows for (#10415).
    /// </summary>
    [Fact]
    public void EveryTargetsScan_FencesBothProbes_AndProbesTheMaterializationOnlyForBucketsTheSourceHolds()
    {
        Assert.NotEmpty(TimescaleSupport.MaterializationHoleTargets);

        foreach (var target in TimescaleSupport.MaterializationHoleTargets)
        {
            var sql = TimescaleSupport.MaterializationHoleScanSql(target, ("_timescaledb_internal", "_materialized_hypertable_42"))
                .Replace("\r\n", "\n", StringComparison.Ordinal);

            Assert.Equal(3, sql.Split("OFFSET 0").Length - 1);

            var sourceProbeAt = sql.IndexOf($"SELECT 1 FROM collect.{target.Source} AS s", StringComparison.Ordinal);
            var fenceAt = sql.IndexOf("    OFFSET 0\n) AS c\nWHERE NOT EXISTS (", StringComparison.Ordinal);
            var materializationProbeAt = sql.IndexOf(
                "WHERE NOT EXISTS (SELECT 1 FROM \"_timescaledb_internal\".\"_materialized_hypertable_42\" AS m WHERE m.bucket >= c.bucket AND m.bucket <= c.bucket OFFSET 0)",
                StringComparison.Ordinal);

            Assert.True(sourceProbeAt > 0 && fenceAt > sourceProbeAt && materializationProbeAt > fenceAt,
                $"{target.View}: the source probe sits inside the fenced candidate subquery and the materialization probe filters its output");
            Assert.EndsWith(" OFFSET 0)\nORDER BY c.bucket", sql.TrimEnd(), StringComparison.Ordinal);
        }
    }
}

/// <summary>
/// #3933 against a store: the fenced scan returns exactly the buckets the old text returned, on every kind of
/// target the pass walks, and its plan runs each probe per bucket instead of as a join.
///
/// <para><b>The oracle is the old text.</b> <see cref="OldScanSql"/> is the scan as it stood before #3933, so the
/// two differ in exactly the fences. The seed is one two-day timeline that plants every case the probes decide: a
/// tail collected and never materialized (the holes), an outage with nothing collected (not holes, but the buckets
/// that sent the old source probe through its whole <c>Materialize</c>), an hour holding only a restart row (a hole
/// for an aggregate that admits the row, not for one whose own <c>WHERE</c> rejects it), covered hours, and a day
/// the hierarchical daily never materialized while its hourly source holds it.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class MaterializationHoleScanShapeLiveTests
{
    private const int ServerId = -393301;
    private const string ServerName = "hole-scan-shape-3933";

    /// <summary>The pre-#3933 scan, verbatim.</summary>
    private static string OldScanSql(TimescaleSupport.MaterializationHoleTarget target, (string Schema, string Name) materialization)
    {
        var filter = TimescaleSupport.MaterializationHoleSourceFilterFor(target.CreateSql);
        var sourceFilter = filter.Length == 0 ? string.Empty : $"\n    AND   {filter}";

        return $@"
SELECT b.bucket
FROM generate_series($1::timestamp, $2::timestamp, $3::interval) AS b(bucket)
WHERE NOT EXISTS (SELECT 1 FROM ""{materialization.Schema}"".""{materialization.Name}"" AS m WHERE m.bucket = b.bucket)
AND   EXISTS (
    SELECT 1 FROM collect.{target.Source} AS s
    WHERE s.{target.SourceTimeColumn} >= b.bucket
    AND   s.{target.SourceTimeColumn} < b.bucket + $3::interval{sourceFilter})
ORDER BY b.bucket";
    }

    [Fact]
    public async Task TheFencedScan_FindsExactlyTheOldScansBuckets_OnEveryKindOfTarget_AgainstDevPostgres()
    {
        await using var seed = await SeedAsync("the hole-scan oracle test");
        var (connection, h0) = (seed.Connection, seed.H0);
        var ct = TestContext.Current.CancellationToken;
        DateTime H(int n) => h0.AddHours(n);

        /* #3653 LC: query_stats_hourly and query_stats_daily are frozen out of MaterializationHoleTargets — the
           repair walk (and this oracle, which reads the same registry) never scans them any more. The legacy's
           own half of the restart-row contrast (it admits H20, so H20 is neither a hole nor absent) is pinned
           purely against its CreateSql text (MaterializationHoleRepairTests.TheSourceFilter_...); what remains
           live to prove is the successor's half. */
        var expected = new Dictionary<string, DateTime[]>(StringComparer.Ordinal)
        {
            /* The successor rejects the restart row, so H20 is neither materialized nor a hole for it. #10226: the live successor is the io
               hourly, since the interval hourly is frozen out of the targets too. */
            [TimescaleSupport.QueryStatsIoHourlyView] = new[] { H(3), H(4) },
            [TimescaleSupport.QueryStatsBaselineView] = new[] { H(3), H(4) },
        };

        foreach (var (view, holes) in expected)
        {
            var target = TimescaleSupport.MaterializationHoleTargets.Single(t => t.View == view);
            var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, view, ct);
            Assert.NotNull(materialization);
            var to = target.BucketWidth >= TimescaleSupport.DailyBucket ? h0.AddDays(1) : H(47);

            var current = await ScanAsync(connection, TimescaleSupport.MaterializationHoleScanSql(target, materialization.Value), h0, to, target.BucketWidth, ct);
            var oracle = await ScanAsync(connection, OldScanSql(target, materialization.Value), h0, to, target.BucketWidth, ct);

            Assert.Equal(oracle, current);
            Assert.Equal(holes, current);
        }
    }

    /// <summary>
    /// The plan, not the text: nothing materialized and no semi-, anti- or merge join in the scan, which is how
    /// the unfenced probes ran. The source probe runs once per bucket of the span (48), and the materialization
    /// probe once per bucket whose source window holds a row the aggregate admits (#10415): the 48 hours less
    /// the four outage hours and the restart-only hour, 43.
    /// </summary>
    [Fact]
    public async Task TheScanProbesPerBucket_AndTheMaterializationOnlyWhereTheSourceHoldsRows_AgainstDevPostgres()
    {
        await using var seed = await SeedAsync("the hole-scan plan test");
        var (connection, h0) = (seed.Connection, seed.H0);
        var ct = TestContext.Current.CancellationToken;

        /* #3653 LC: query_stats_hourly is frozen out of MaterializationHoleTargets; the live successor is
           refreshed over the identical windows in SeedAsync, so its plan shape is the same proof. #10226: that successor is the io hourly,
           since the interval hourly is frozen out of the targets too. */
        var target = TimescaleSupport.MaterializationHoleTargets.Single(t => t.View == TimescaleSupport.QueryStatsIoHourlyView);
        var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, target.View, ct);
        Assert.NotNull(materialization);

        await using var explain = new NpgsqlCommand(
            "EXPLAIN (ANALYZE, FORMAT JSON) " + TimescaleSupport.MaterializationHoleScanSql(target, materialization.Value), connection);
        explain.Parameters.AddWithValue(h0);
        explain.Parameters.AddWithValue(h0.AddHours(47));
        explain.Parameters.AddWithValue(target.BucketWidth);
        var json = (string)(await explain.ExecuteScalarAsync(ct))!;
        using var plan = JsonDocument.Parse(json);

        var nodes = Walk(plan.RootElement[0].GetProperty("Plan")).ToArray();
        Assert.DoesNotContain(nodes, n => NodeType(n) == "Materialize");
        Assert.DoesNotContain(nodes, n => NodeType(n) is "Nested Loop" or "Merge Join" or "Hash Join");

        var buckets = nodes.Single(n => NodeType(n) == "Function Scan"
            && n.TryGetProperty("Function Name", out var fn) && fn.GetString() == "generate_series");
        Assert.Equal(48, LoopsOfTheOnlySubPlanUnder(buckets));

        var candidates = nodes.Single(n => NodeType(n) == "Subquery Scan" && n.GetProperty("Alias").GetString()!.StartsWith('c'));
        /* #10415: the candidates are the buckets the source probe keeps. The io hourly's filter rejects the H20
           restart row, and H5-H8 hold no raw rows, so the candidates are the other 43 hours. The outer NOT EXISTS
           probes the materialization for each of them and keeps H3 and H4, the tail never refreshed. */
        Assert.Equal(43, LoopsOfTheOnlySubPlanUnder(candidates));
    }

    /// <summary>
    /// #10415: the hole scan with the materialization probed first and the source only for the buckets the
    /// materialization lacks. It is the oracle for <see cref="TimescaleSupport.MaterializationHoleScanSql"/>, which
    /// probes the source first: both orders must return the same buckets in the same order.
    /// </summary>
    private static string MaterializationFirstScanSql(TimescaleSupport.MaterializationHoleTarget target, (string Schema, string Name) materialization)
    {
        var filter = TimescaleSupport.MaterializationHoleSourceFilterFor(target.CreateSql);
        var sourceFilter = filter.Length == 0 ? string.Empty : $"\n    AND   {filter}";

        return $@"
SELECT c.bucket
FROM (
    SELECT b.bucket
    FROM generate_series($1::timestamp, $2::timestamp, $3::interval) AS b(bucket)
    WHERE NOT EXISTS (SELECT 1 FROM ""{materialization.Schema}"".""{materialization.Name}"" AS m WHERE m.bucket >= b.bucket AND m.bucket <= b.bucket OFFSET 0)
    OFFSET 0
) AS c
WHERE EXISTS (
    SELECT 1 FROM collect.{target.Source} AS s
    WHERE s.{target.SourceTimeColumn} >= c.bucket
    AND   s.{target.SourceTimeColumn} < c.bucket + $3::interval{sourceFilter}
    OFFSET 0)
ORDER BY c.bucket";
    }

    /// <summary>
    /// #10415: probing the source first finds exactly the buckets the materialization-first text found, on every target
    /// the pass walks. The seed, with H10 and H11's raw rows deleted after the refresh, gives the io hourly (whose filter
    /// rejects the H20 restart row) all four cases the two probes decide: materialized with raw rows (most hours),
    /// materialized with the raw window empty (H10, H11), missing with the raw window empty (the H5-H8 outage, and H20,
    /// whose only row the filter rejects), and missing with raw rows (H3, H4, the holes).
    /// </summary>
    [Fact]
    public async Task TheSourceFirstScan_FindsExactlyTheMaterializationFirstScansBuckets_InAllFourCases_AgainstDevPostgres()
    {
        await using var seed = await SeedAsync("the source-first hole-scan oracle test");
        var (connection, h0) = (seed.Connection, seed.H0);
        var ct = TestContext.Current.CancellationToken;
        DateTime H(int n) => h0.AddHours(n);

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await using (var purge = new NpgsqlCommand(
            "DELETE FROM collect.query_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3", connection))
        {
            purge.Parameters.AddWithValue(ServerId);
            purge.Parameters.AddWithValue(H(10));
            purge.Parameters.AddWithValue(H(12));
            await purge.ExecuteNonQueryAsync(ct);
        }

        var ioHourly = TimescaleSupport.MaterializationHoleTargets.Single(t => t.View == TimescaleSupport.QueryStatsIoHourlyView);
        var ioFilter = TimescaleSupport.MaterializationHoleSourceFilterFor(ioHourly.CreateSql);
        Assert.False(string.IsNullOrEmpty(ioFilter), "the io hourly carries a source filter, so the swap moves a filtered probe");
        var ioMaterialization = await TimescaleSupport.ResolveMaterializationAsync(connection, ioHourly.View, ct);
        Assert.NotNull(ioMaterialization);

        /* Each hour's case, read straight off the two relations, so the seed is shown to hold all four. */
        var cases = new Dictionary<(bool Present, bool Raw), List<DateTime>>();
        await using (var classify = new NpgsqlCommand($@"
SELECT b.bucket,
       EXISTS (SELECT 1 FROM ""{ioMaterialization.Value.Schema}"".""{ioMaterialization.Value.Name}"" AS m WHERE m.bucket = b.bucket),
       EXISTS (SELECT 1 FROM collect.{ioHourly.Source} AS s
               WHERE s.{ioHourly.SourceTimeColumn} >= b.bucket AND s.{ioHourly.SourceTimeColumn} < b.bucket + $3::interval AND ({ioFilter}))
FROM generate_series($1::timestamp, $2::timestamp, $3::interval) AS b(bucket)
ORDER BY b.bucket", connection))
        {
            classify.Parameters.AddWithValue(h0);
            classify.Parameters.AddWithValue(H(47));
            classify.Parameters.AddWithValue(ioHourly.BucketWidth);
            await using var reader = await classify.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var key = (reader.GetBoolean(1), reader.GetBoolean(2));
                if (!cases.TryGetValue(key, out var hours))
                {
                    cases[key] = hours = new List<DateTime>();
                }

                hours.Add(reader.GetDateTime(0));
            }
        }

        DateTime[] Case(bool present, bool raw) => cases.TryGetValue((present, raw), out var hours) ? hours.ToArray() : Array.Empty<DateTime>();
        Assert.Equal(new[] { H(10), H(11) }, Case(present: true, raw: false));
        Assert.Equal(new[] { H(5), H(6), H(7), H(8), H(20) }, Case(present: false, raw: false));
        Assert.Equal(new[] { H(3), H(4) }, Case(present: false, raw: true));
        Assert.Equal(48 - 2 - 5 - 2, Case(present: true, raw: true).Length);

        /* Every target the pass walks, as the walk takes it: one with no materialization is skipped there too. */
        var compared = new List<string>();
        foreach (var target in TimescaleSupport.MaterializationHoleTargets)
        {
            var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, target.View, ct);
            if (materialization is null)
            {
                continue;
            }

            var to = target.BucketWidth >= TimescaleSupport.DailyBucket ? h0.AddDays(1) : H(47);
            var rows = await StoreQueryDifferential.AssertSameRowsAsync(
                connection,
                MaterializationFirstScanSql(target, materialization.Value),
                TimescaleSupport.MaterializationHoleScanSql(target, materialization.Value),
                new object?[] { h0, to, target.BucketWidth },
                cancellationToken: ct);
            compared.Add(target.View);

            if (target.View == ioHourly.View)
            {
                Assert.Equal(2, rows);
                Assert.Equal(new[] { H(3), H(4) }, await ScanAsync(connection, TimescaleSupport.MaterializationHoleScanSql(target, materialization.Value), h0, to, target.BucketWidth, ct));
            }
        }

        Assert.Contains(ioHourly.View, compared);
        Assert.Contains(TimescaleSupport.QueryStatsBaselineView, compared);
    }

    /* ───────────────────────────── seed ───────────────────────────── */

    private sealed class Seeded(ScratchPostgres scratch, NpgsqlConnection connection, DateTime h0) : IAsyncDisposable
    {
        public NpgsqlConnection Connection { get; } = connection;

        public DateTime H0 { get; } = h0;

        public async ValueTask DisposeAsync()
        {
            await Connection.DisposeAsync();
            await scratch.DisposeAsync();
        }
    }

    /// <summary>
    /// Two whole UTC days, H0 at midnight six days back: below every refresh policy's window, so a background run
    /// cannot materialize what the seed leaves unmaterialized (the scan is called with explicit bounds, so no
    /// retention horizon is involved). Day A collects every hour but H5-H8 (the outage), and H20 holds only a restart row (interval 0,
    /// no execution). Day B collects every hour. Refreshed: the legacy hourly, the successor and the query
    /// baseline over [H0, H3) and [H9, H48), so H3 and H4 are the tail; the daily over day A only.
    /// </summary>
    private static async Task<Seeded> SeedAsync(string what)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            $"Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run {what}.");
        var ct = TestContext.Current.CancellationToken;

        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        try
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct),
                $"{what} needs TimescaleDB: a materialization hole exists only in a materialization.");

            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

            var h0 = LiveClock.Now().Date.AddDays(-6);
            Assert.True(DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc) - h0.AddHours(48) > TimescaleSupport.DailyRefreshStartSpan, "the seed must sit below every refresh policy's window");

            var collected = Enumerable.Range(0, 48).Where(h => h is not (>= 5 and <= 8) and not 20).ToArray();
            await PlantHoursAsync(connection, h0, collected, ct);
            await using (var restart = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES (-1, $1, $2, $3, 'ScanDb', '0xRESTART', '0xRESTARTHANDLE', 0, 0, 0, 0)", connection))
            {
                restart.Parameters.AddWithValue(h0.AddHours(20).AddMinutes(10));
                restart.Parameters.AddWithValue(ServerId);
                restart.Parameters.AddWithValue(ServerName);
                await restart.ExecuteNonQueryAsync(ct);
            }

            foreach (var view in new[] { TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView, TimescaleSupport.QueryStatsBaselineView })
            {
                await RefreshAsync(connection, view, h0, h0.AddHours(3), ct);
                await RefreshAsync(connection, view, h0.AddHours(9), h0.AddHours(48), ct);
            }

            await RefreshAsync(connection, TimescaleSupport.QueryStatsDailyView, h0, h0.AddDays(1), ct);
            return new Seeded(scratch, connection, h0);
        }
        catch
        {
            /* A skip is an exception too: the scratch database goes with it either way. */
            await connection.DisposeAsync();
            await scratch.DisposeAsync();
            throw;
        }
    }

    /// <summary>Three collections an hour, two hashes each, in one statement.</summary>
    private static async Task PlantHoursAsync(NpgsqlConnection connection, DateTime h0, int[] hours, CancellationToken ct)
    {
        await using var insert = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT h * 1000 + m * 10 + q, $1 + make_interval(hours => h, mins => m), $2, $3, 'ScanDb', '0xHASH' || q, '0xHANDLE' || q, 1000, 1000, 10, 1200
FROM unnest($4::int[]) AS h, (VALUES (0), (20), (40)) AS c(m), (VALUES (1), (2)) AS k(q)", connection);
        insert.Parameters.AddWithValue(h0);
        insert.Parameters.AddWithValue(ServerId);
        insert.Parameters.AddWithValue(ServerName);
        insert.Parameters.AddWithValue(hours);
        await insert.ExecuteNonQueryAsync(ct);
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        /* The plain, unforced form a policy runs — the CALL cannot be inside a transaction. */
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    private static async Task<DateTime[]> ScanAsync(NpgsqlConnection connection, string sql, DateTime from, DateTime to, TimeSpan width, CancellationToken ct)
    {
        var buckets = new List<DateTime>();
        await using var scan = new NpgsqlCommand(sql, connection);
        scan.Parameters.AddWithValue(from);
        scan.Parameters.AddWithValue(to);
        scan.Parameters.AddWithValue(width);
        await using var reader = await scan.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            buckets.Add(reader.GetDateTime(0));
        }

        return buckets.ToArray();
    }

    private static IEnumerable<JsonElement> Walk(JsonElement node)
    {
        yield return node;
        if (node.TryGetProperty("Plans", out var plans))
        {
            foreach (var child in plans.EnumerateArray())
            {
                foreach (var descendant in Walk(child))
                {
                    yield return descendant;
                }
            }
        }
    }

    private static string? NodeType(JsonElement node) => node.GetProperty("Node Type").GetString();

    /// <summary>How many times the one SubPlan hanging off <paramref name="node"/> ran: the probe's per-row
    /// execution count, which is what tells a per-bucket probe from a join.</summary>
    private static int LoopsOfTheOnlySubPlanUnder(JsonElement node)
    {
        var subPlans = node.GetProperty("Plans").EnumerateArray()
            .Where(child => child.GetProperty("Parent Relationship").GetString() == "SubPlan")
            .ToArray();
        Assert.Single(subPlans);
        return subPlans[0].GetProperty("Actual Loops").GetInt32();
    }
}
