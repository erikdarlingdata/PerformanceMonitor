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
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10227: a stitched rollup read aggregates each half on its own, so each hypertable's chunks partially aggregate, and the
/// statement's own aggregate combines only the grouped rows (<see cref="RollupCoverage.StitchHalves"/>, spliced by the compose
/// compiler). The pure tests pin the half text and the key rule. The live test reads every compose reader of the stitched Query
/// Store daily (a series, a ratio series, an average, a ranked read, a peak, a ranked series, a filtered series, a group by a
/// second key) over a seam fixture and compares each answer with the answer read from one unstitched table holding the same rows,
/// built here with plain SQL, for one server and for the fleet. A second live test reads the plan of the scoped read over a deeper
/// seam and pins that only the chunks a bound cuts through carry a bucket condition.
///
/// <para><b>#1776 own-store</b> - the live test mints its own scratch database; nothing here touches the shared live fixture.</para>
/// </summary>
public sealed class StitchedHalfAggregateTests
{
    private static readonly string LegacyDaily = TimescaleSupport.QueryStoreStatsDailyView;
    private static readonly string CorrectedDaily = TimescaleSupport.QueryStoreStatsCorrectedDailyView;
    private static readonly string CorrectedHourly = TimescaleSupport.QueryStoreStatsCorrectedHourlyView;
    private static readonly string LegacyHourly = TimescaleSupport.QueryStoreStatsHourlyView;
    private static readonly string IntervalHourly = TimescaleSupport.QueryStoreStatsIntervalHourlyView;

    private const int ServerA = -1022741;
    private const int ServerB = -1022742;
    private const string NameA = "half-agg-a";
    private const string NameB = "half-agg-b";

    private static RollupCoverage StitchedCoverage()
    {
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [LegacyDaily] = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Unspecified),
            [CorrectedDaily] = new DateTime(2026, 3, 1, 0, 0, 0, DateTimeKind.Unspecified),
            [CorrectedHourly] = new DateTime(2026, 3, 1, 0, 0, 0, DateTimeKind.Unspecified),
        };
        return new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All)
        {
            LastBuckets = new Dictionary<string, DateTime>(StringComparer.Ordinal) { [LegacyDaily] = new DateTime(2026, 6, 1, 0, 0, 0, DateTimeKind.Unspecified) },
        };
    }

    /// <summary>
    /// Each half is one grouped select over its own relation, split at the boundary (below it for the legacy, from it for the
    /// successor), with every rollup column kept under its own name and combined by its own function: a sum column and the sample
    /// count by sum, a min column by min, a max column by max. The keys are the bucket (for a reader that reads it, a time series)
    /// and the columns the reader groups or filters by: the bucket, the server's id and the server's name are keys only when the
    /// reader reads them.
    /// </summary>
    [Fact]
    public void TheHalves_GroupEachSideAtTheBoundary_AndCombineEveryColumnByItsOwnFunction()
    {
        var coverage = StitchedCoverage();
        var windowStart = new DateTime(2026, 1, 10, 0, 0, 0, DateTimeKind.Unspecified);
        var halves = coverage.StitchHalvesFor(LegacyDaily, RollupCoverage.StitchTier.Daily, windowStart);

        Assert.NotNull(halves);
        Assert.Equal(LegacyDaily, halves!.LegacyRelation);
        Assert.Equal(CorrectedDaily, halves.SuccessorRelation);
        Assert.Equal(coverage.StitchFloor(LegacyDaily, RollupCoverage.StitchTier.Daily, windowStart), halves.BoundaryUtc);

        var functions = halves.Aggregates.ToDictionary(a => a.Column, a => a.Function, StringComparer.Ordinal);
        Assert.Equal("sum", functions["execution_count_sum"]);
        Assert.Equal("sum", functions["duration_us_weighted_sum"]);
        Assert.Equal("sum", functions["cpu_us_weighted_sum"]);
        Assert.Equal("sum", functions["sample_count"]);
        Assert.Equal("max", functions["max_duration_us_max"]);
        Assert.Equal("max", functions["max_cpu_time_us_max"]);
        Assert.Equal(6, functions.Count);

        Assert.Equal(new[] { "bucket" }, halves.KeysFor(Array.Empty<string>())!);
        Assert.Equal(new[] { "bucket", "server_name" }, halves.KeysFor(new[] { "server_name" })!);
        Assert.Equal(new[] { "bucket", "server_id" }, halves.KeysFor(new[] { "server_id" })!);
        Assert.Equal(new[] { "bucket", "module_name", "server_id" }, halves.KeysFor(new[] { "module_name", "bucket", "server_id" })!);

        /* A reader that does not read the bucket above the halves (a ranked read, a single value) gets no bucket key: the window runs
           inside each half, and the combine above them groups by the reader's own columns. A reader that names the bucket keeps it. */
        Assert.Equal(new[] { "database_name" }, halves.KeysFor(new[] { "database_name" }, readsBucket: false)!);
        Assert.Equal(new[] { "bucket", "database_name" }, halves.KeysFor(new[] { "database_name" }, readsBucket: true)!);
        Assert.Equal(new[] { "module_name", "server_id" }, halves.KeysFor(new[] { "module_name", "server_id" }, readsBucket: false)!);
        Assert.Equal(new[] { "bucket", "module_name" }, halves.KeysFor(new[] { "bucket", "module_name" }, readsBucket: false)!);
        Assert.Empty(halves.KeysFor(Array.Empty<string>(), readsBucket: false)!);
        Assert.Null(halves.KeysFor(new[] { "query_hash" }, readsBucket: false));

        var keys = halves.KeysFor(new[] { "module_name", "database_name" })!;
        Assert.Equal(new[] { "bucket", "module_name", "database_name" }, keys);

        /* One lower and one upper bound on the bucket per half: the window's start and end, with the boundary folded into the end of
           the legacy half (the lesser of the two) and into the start of the successor half (the greater of the two). */
        var literal = string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{halves.BoundaryUtc:yyyy-MM-dd HH:mm:ss.ffffff}'");
        var below = halves.HalfAggregateSql(true, "f", keys, "$1", "$2", "f.server_id = 7");
        var above = halves.HalfAggregateSql(false, "f", keys, "$1", "$2", string.Empty);
        Assert.StartsWith("SELECT f.bucket, f.module_name, f.database_name, ", below, StringComparison.Ordinal);
        Assert.DoesNotContain("server_name", below, StringComparison.Ordinal);
        Assert.Contains($"FROM collect.{LegacyDaily} AS f WHERE f.bucket >= $1 AND f.bucket < LEAST($2, {literal}) AND f.server_id = 7 GROUP BY f.bucket, f.module_name, f.database_name", below, StringComparison.Ordinal);
        Assert.Contains($"FROM collect.{CorrectedDaily} AS f WHERE f.bucket >= GREATEST($1, {literal}) AND f.bucket < $2 GROUP BY f.bucket, f.module_name, f.database_name", above, StringComparison.Ordinal);
        foreach (var half in new[] { below, above })
        {
            Assert.Single(System.Text.RegularExpressions.Regex.Matches(half, @"f\.bucket >= "));
            Assert.Single(System.Text.RegularExpressions.Regex.Matches(half, @"f\.bucket < "));
            Assert.DoesNotContain("GROUP BY f.server_id", half, StringComparison.Ordinal);
        }

        /* The scope runs inside the half's WHERE: a reader that names no id still bounds its rows by the server. */
        var bucketOnly = halves.HalfAggregateSql(true, "f", halves.KeysFor(Array.Empty<string>())!, "$1", "$2", "f.server_id = 7");
        Assert.StartsWith("SELECT f.bucket, ", bucketOnly, StringComparison.Ordinal);
        Assert.DoesNotContain("f.server_id,", bucketOnly, StringComparison.Ordinal);
        Assert.EndsWith("AND f.server_id = 7 GROUP BY f.bucket", bucketOnly, StringComparison.Ordinal);

        /* A reader with no key at all (a single value) gets one row of the aggregates from each half, with no GROUP BY. */
        var single = halves.HalfAggregateSql(true, "f", halves.KeysFor(Array.Empty<string>(), readsBucket: false)!, "$1", "$2", "f.server_id = 7");
        Assert.Matches(@"^SELECT (sum|min|max)\(f\.[a-z_]+\) AS [a-z_]+, ", single);
        Assert.DoesNotContain("SELECT f.", single, StringComparison.Ordinal);
        Assert.DoesNotContain("GROUP BY", single, StringComparison.Ordinal);
        Assert.EndsWith("AND f.server_id = 7", single, StringComparison.Ordinal);

        Assert.Contains("sum(f.execution_count_sum) AS execution_count_sum", below, StringComparison.Ordinal);
        Assert.Contains("max(f.max_duration_us_max) AS max_duration_us_max", above, StringComparison.Ordinal);
    }

    /// <summary>A column the pair does not carry as a key, or a row-level key whose group per bucket is the row itself, is refused, so
    /// that reader reads the one stitched relation, and a window the stitch does not split answers no halves.</summary>
    [Fact]
    public void TheHalves_RefuseAColumnThatIsNotAKey_AndAnswerNothingWhenTheWindowIsNotSplit()
    {
        var coverage = StitchedCoverage();
        var halves = coverage.StitchHalvesFor(LegacyDaily, RollupCoverage.StitchTier.Daily, new DateTime(2026, 1, 10, 0, 0, 0, DateTimeKind.Unspecified))!;

        Assert.Null(halves.KeysFor(new[] { "execution_count_sum" }));
        Assert.Null(halves.KeysFor(new[] { "sql_handle" }));
        Assert.Null(halves.KeysFor(new[] { "query_hash" }));
        Assert.NotNull(halves.KeysFor(new[] { "module_name" }));

        var insideTheSuccessor = new DateTime(2026, 4, 1, 0, 0, 0, DateTimeKind.Unspecified);
        Assert.Null(coverage.StitchFloor(LegacyDaily, RollupCoverage.StitchTier.Daily, insideTheSuccessor));
        Assert.Null(coverage.StitchHalvesFor(LegacyDaily, RollupCoverage.StitchTier.Daily, insideTheSuccessor));
    }

    private const string InsertHead = @"
INSERT INTO collect.query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
    execution_type_desc, first_execution_time, module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us,
    max_duration_us, max_cpu_time_us, replica_role, runtime_stats_interval_id, interval_start_time_utc)
";

    /* Integer-valued figures, so every sum, product and quotient is exact in double precision and the comparison below is exact up
       to the last digit of a quotient. */
    private const string SeedSql = InsertHead + @"
SELECT $6::bigint + row_number() OVER (ORDER BY t.ts, h.h), t.ts, $2::int, $3::text,
    CASE WHEN h.h % 2 = 0 THEN 'DbA' ELSE 'DbB' END, h.h, h.h,
    'Regular', t.ts, CASE WHEN h.h <= 3 THEN 'modA' ELSE 'modB' END, md5('half' || h.h),
    10 + (h.h % 7) + (d.d % 5), 500 + 3 * h.h + d.d, 300 + 2 * h.h + d.d, 900 + h.h + 2 * d.d, 700 + h.h + d.d, 'PRIMARY',
    (d.d * 24 + extract(hour from t.ts)::int), date_trunc('hour', t.ts)
FROM generate_series(0, $4::int - 1) AS d(d)
CROSS JOIN generate_series(1, $5::int) AS h(h)
CROSS JOIN generate_series(0, 1) AS s(s)
CROSS JOIN LATERAL (SELECT $1::timestamp + make_interval(days => d.d, hours => 6 + 12 * s.s, mins => 30) AS ts) AS t";

    /// <summary><c>Halved</c> is whether the read groups inside the two halves; a read grouped by a row-level key reads the one stitched
    /// relation instead and answers the same. <c>NamesServer</c> is whether the read groups by the server's name, so its halves carry
    /// the name as a key. <c>SecondKey</c> is the one other column the read groups or filters by, which its halves carry as a key
    /// after the bucket (when the read has one), or null for a read that names nothing else. <c>ReadsBucket</c> is whether the read
    /// is a time series, which groups by the bucket above the halves, so its halves carry the bucket as their first key; every other
    /// read leaves it out.</summary>
    private sealed record Panel(string Name, string Json, string ReferenceSql, bool Halved, bool NamesServer = false, string? SecondKey = null, bool ReadsBucket = false);

    private const string UnregisteredName = "half-agg-unregistered";

    /// <summary>The reference is plain SQL over <c>ref_daily</c>, one table holding the legacy daily's rows below the boundary and the
    /// corrected daily's rows from it, so no read of it goes through a stitch or a half. <c>{0}</c> is the server predicate.</summary>
    private static readonly Panel[] Panels =
    {
        new("series of executions",
            "{\"source\":\"query_store_stats\",\"measure\":\"qs_executions\",\"aggregate\":\"sum\",\"timeBucket\":\"day\",\"viz\":\"line\"}",
            "SELECT date_trunc('day', bucket), sum(execution_count_sum)::double precision FROM ref_daily WHERE {0} GROUP BY 1", true, ReadsBucket: true),
        new("series of the weighted average duration",
            "{\"source\":\"query_store_stats\",\"ratio\":\"qs_avg_duration_us\",\"timeBucket\":\"day\",\"viz\":\"line\"}",
            "SELECT date_trunc('day', bucket), sum(duration_us_weighted_sum)::double precision / nullif(sum(execution_count_sum), 0) / 1000.0 FROM ref_daily WHERE {0} GROUP BY 1", true, ReadsBucket: true),
        new("series of the average executions per sample",
            "{\"source\":\"query_store_stats\",\"measure\":\"qs_executions\",\"aggregate\":\"avg\",\"timeBucket\":\"day\",\"viz\":\"line\"}",
            "SELECT date_trunc('day', bucket), (sum(execution_count_sum)::numeric / nullif(sum(sample_count), 0))::double precision FROM ref_daily WHERE {0} GROUP BY 1", true, ReadsBucket: true),
        new("ranked executions by query hash",
            "{\"source\":\"query_store_stats\",\"measure\":\"qs_executions\",\"aggregate\":\"sum\",\"topN\":3,\"groupBy\":[\"query_hash\"],\"viz\":\"bar\"}",
            "SELECT query_hash, sum(execution_count_sum)::double precision FROM ref_daily WHERE {0} GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 3", false),
        new("ranked peak duration by module",
            "{\"source\":\"query_store_stats\",\"measure\":\"qs_max_duration_us\",\"aggregate\":\"max\",\"topN\":5,\"groupBy\":[\"module_name\"],\"viz\":\"bar\"}",
            "SELECT module_name, max(max_duration_us_max)::double precision / 1000.0 FROM ref_daily WHERE {0} GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 5", true, SecondKey: "module_name"),
        new("ranked series of total cpu by query hash",
            "{\"source\":\"query_store_stats\",\"ratio\":\"qs_total_cpu_us\",\"topN\":4,\"groupBy\":[\"query_hash\"],\"timeBucket\":\"day\",\"viz\":\"line\"}",
            "SELECT date_trunc('day', bucket), query_hash, sum(cpu_us_weighted_sum)::double precision / 1000000.0 FROM ref_daily WHERE {0} AND query_hash IN "
            + "(SELECT query_hash FROM ref_daily WHERE {0} GROUP BY 1 ORDER BY sum(cpu_us_weighted_sum) DESC, 1 LIMIT 4) GROUP BY 1, 2", false),
        new("filtered series of executions",
            "{\"source\":\"query_store_stats\",\"measure\":\"qs_executions\",\"aggregate\":\"sum\",\"timeBucket\":\"day\",\"viz\":\"line\","
            + "\"filters\":[{\"dimension\":\"database_name\",\"op\":\"like\",\"value\":\"DbA%\"}]}",
            "SELECT date_trunc('day', bucket), sum(execution_count_sum)::double precision FROM ref_daily WHERE {0} AND database_name LIKE 'DbA%' GROUP BY 1", true, SecondKey: "database_name", ReadsBucket: true),
        new("ranked weighted average duration by database",
            "{\"source\":\"query_store_stats\",\"ratio\":\"qs_avg_duration_us\",\"topN\":5,\"groupBy\":[\"database_name\"],\"viz\":\"bar\"}",
            "SELECT database_name, sum(duration_us_weighted_sum)::double precision / nullif(sum(execution_count_sum), 0) / 1000.0 FROM ref_daily WHERE {0} GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 5", true, SecondKey: "database_name"),
        new("ranked executions by server",
            "{\"source\":\"query_store_stats\",\"measure\":\"qs_executions\",\"aggregate\":\"sum\",\"topN\":5,\"groupBy\":[\"server\"],\"viz\":\"bar\"}",
            "SELECT server_name, sum(execution_count_sum)::double precision FROM ref_daily WHERE {0} GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 5", true, true),
        new("single value of executions",
            "{\"source\":\"query_store_stats\",\"measure\":\"qs_executions\",\"aggregate\":\"sum\",\"viz\":\"stat\"}",
            "SELECT sum(execution_count_sum)::double precision FROM ref_daily WHERE {0}", true),
    };

    /// <summary>
    /// Over a store whose legacy Query Store daily is deeper than the corrected daily, every compose reader of the stitched daily
    /// answers what one unstitched table holding the same rows answers, for one server and for the fleet, and each of those reads
    /// grouped inside both halves, over the two relations, except a read grouped by a row-level key, which reads the one stitched
    /// relation and answers the same.
    /// </summary>
    [Fact]
    public async Task EveryComposeReaderOfTheStitchedQueryStoreDaily_AnswersWhatOneUnstitchedTableAnswers()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed).");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, null, ct);
        Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "The stitched read exists only between rollups, which need TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerA, NameA, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerB, NameB, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        const int Days = 40;
        const int Hashes = 6;
        var end = LiveClock.Now().Date;
        var t0 = end.AddDays(-Days);
        foreach (var (id, name, offset) in new[] { (ServerA, NameA, 7_000_000L), (ServerB, NameB, 8_000_000L) })
        {
            await using var seed = new NpgsqlCommand(SeedSql, connection) { CommandTimeout = 300 };
            seed.Parameters.AddWithValue(t0);
            seed.Parameters.AddWithValue(id);
            seed.Parameters.AddWithValue(name);
            seed.Parameters.AddWithValue(Days);
            seed.Parameters.AddWithValue(Hashes);
            seed.Parameters.AddWithValue(offset);
            Assert.Equal(Days * Hashes * 2, await seed.ExecuteNonQueryAsync(ct));
        }

        /* The legacy pair holds every day. The corrected pair holds the last 25 days, and its hourly the last 10, so the corrected
           daily's first day is whole and the legacy daily is deeper than the corrected daily by 15 days. */
        await RefreshAsync(connection, LegacyHourly, t0, end, ct);
        await RefreshAsync(connection, LegacyDaily, t0, end, ct);
        await RefreshAsync(connection, IntervalHourly, t0.AddDays(15), end, ct);
        await RefreshAsync(connection, CorrectedDaily, t0.AddDays(15), end, ct);
        await RefreshAsync(connection, CorrectedHourly, t0.AddDays(30), end, ct);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var rollups = await TimescaleSupport.DetectRollupsAsync(dataSource, ct);
        var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, ct);
        var boundary = coverage.StitchFloor(LegacyDaily, RollupCoverage.StitchTier.Daily, t0);
        Assert.NotNull(boundary);
        Assert.True(boundary > t0 && boundary < end, "the seam sits inside the window, so the boundary day is read");

        /* The unstitched reference: the legacy daily's rows below the boundary and the corrected daily's from it, in one table. */
        await using (var reference = new NpgsqlCommand(
            $"CREATE TEMP TABLE ref_daily AS SELECT server_id, server_name, database_name, module_name, query_hash, bucket, execution_count_sum, "
            + "duration_us_weighted_sum, cpu_us_weighted_sum, max_duration_us_max, max_cpu_time_us_max, sample_count "
            + $"FROM collect.{LegacyDaily} WHERE bucket < $1 UNION ALL SELECT server_id, server_name, database_name, module_name, query_hash, bucket, "
            + "execution_count_sum, duration_us_weighted_sum, cpu_us_weighted_sum, max_duration_us_max, max_cpu_time_us_max, sample_count "
            + $"FROM collect.{CorrectedDaily} WHERE bucket >= $1", connection))
        {
            reference.Parameters.AddWithValue(boundary!.Value);
            await reference.ExecuteNonQueryAsync(ct);
        }

        await using (var count = new NpgsqlCommand("SELECT count(DISTINCT bucket) FROM ref_daily WHERE server_id = $1", connection))
        {
            count.Parameters.AddWithValue(ServerA);
            Assert.Equal((long)Days, await count.ExecuteScalarAsync(ct));
        }

        /* One server, the fleet, and one server plus a name no registry row carries: that scope also matches rows by their stored
           server name, so its statement reads the name from the halves. */
        var now = end.AddDays(200);
        foreach (var (scopeToServerA, withUnregistered) in new[] { (true, false), (false, false), (true, true) })
        {
            var scopeName = withUnregistered ? "one server and an unregistered name" : scopeToServerA ? "one server" : "fleet";
            foreach (var panel in Panels)
            {
                var (plan, parseError) = ComposeSpec.TryParsePanel((JsonObject)JsonNode.Parse(panel.Json)!, Array.Empty<string>());
                Assert.True(parseError is null, panel.Name + ": " + parseError);

                var servers = withUnregistered ? new[] { NameA, UnregisteredName } : scopeToServerA ? new[] { NameA } : Array.Empty<string>();
                var context = new ComposeRunContext(
                    servers, DarlingMcpTestData.Naive(t0), DarlingMcpTestData.Naive(end), ComposeRunContext.NoVariables, rollups, DarlingMcpTestData.Naive(now), coverage,
                    UnregisteredServers: withUnregistered ? new[] { UnregisteredName } : null);
                var route = ComposeSourceRouter.Resolve(plan!, context.NowUtc, context.StartUtc, rollups, coverage);
                Assert.True(route.Tier == ComposeSourceTier.Daily && route.Halves is not null, panel.Name + ": the read takes the stitched daily route");

                var (compiled, compileError) = ComposeCompiler.Compile(plan!, context);
                Assert.True(compileError is null, panel.Name + ": " + compileError);
                var sql = compiled!.Sql;

                var actual = await ReadAsync(connection, sql, compiled.Parameters, ct);
                var predicate = scopeToServerA ? $"server_id = {ServerA}" : "TRUE";
                var expected = await ReadAsync(connection, string.Format(CultureInfo.InvariantCulture, panel.ReferenceSql, predicate), null, ct);

                Assert.True(expected.Count > 0, panel.Name + ": the reference has rows");
                Assert.Equal(expected.Keys.OrderBy(k => k, StringComparer.Ordinal), actual.Keys.OrderBy(k => k, StringComparer.Ordinal));
                foreach (var (key, value) in expected)
                {
                    var tolerance = Math.Max(1e-9, Math.Abs(value) * 1e-12);
                    Assert.True(Math.Abs(value - actual[key]) <= tolerance,
                        $"{panel.Name} ({scopeName}) at {key}: reference {value.ToString("R", CultureInfo.InvariantCulture)}, read {actual[key].ToString("R", CultureInfo.InvariantCulture)}");
                }

                /* The shape is checked after the answer, so a half that loses a day or a combine that averages averages fails on the
                   figures first. A half groups by the bucket when the read is a time series (it reads the bucket above the halves),
                   then by the one other column the read names, then by the server's name when the read groups by it, and never by
                   the server's id, which none of these reads names. The window and the scope run inside the half's WHERE: a scope that
                   matches an unregistered name by its stored name is one predicate over the relation's own column in each half, and
                   nothing above the halves reads the name. A read with no key at all (a single value) has halves of one row. */
                if (panel.Halved)
                {
                    Assert.Matches($@"FROM collect\.{LegacyDaily} AS f WHERE f\.bucket >= \$\d+ AND f\.bucket < LEAST\(\$\d+, TIMESTAMP '[^']+'\)", sql);
                    Assert.Matches($@"FROM collect\.{CorrectedDaily} AS f WHERE f\.bucket >= GREATEST\(\$\d+, TIMESTAMP '[^']+'\) AND f\.bucket < \$\d+", sql);
                    var keyColumns = new List<string>();
                    if (panel.ReadsBucket)
                    {
                        keyColumns.Add("f.bucket");
                    }

                    if (panel.SecondKey is not null)
                    {
                        keyColumns.Add("f." + panel.SecondKey);
                    }

                    if (panel.NamesServer)
                    {
                        keyColumns.Add("f.server_name");
                    }

                    var groupKeys = string.Join(", ", keyColumns);
                    if (keyColumns.Count == 0)
                    {
                        Assert.DoesNotContain("GROUP BY", sql, StringComparison.Ordinal);
                        Assert.Matches(@"FROM \(SELECT (sum|min|max)\(f\.", sql);
                        Assert.Matches(@" UNION ALL SELECT (sum|min|max)\(f\.", sql);
                    }
                    else
                    {
                        Assert.Contains("FROM (SELECT " + groupKeys + ", ", sql, StringComparison.Ordinal);
                        Assert.Contains("GROUP BY " + groupKeys + " UNION ALL SELECT " + groupKeys + ", ", sql, StringComparison.Ordinal);
                        Assert.Contains("GROUP BY " + groupKeys + ") AS f", sql, StringComparison.Ordinal);
                    }

                    if (!panel.ReadsBucket)
                    {
                        Assert.DoesNotMatch(@"f\.bucket(,| AS)", sql);
                    }

                    Assert.DoesNotContain("GROUP BY f.server_id", sql, StringComparison.Ordinal);
                    Assert.DoesNotMatch(@"SELECT f\.server_id", sql);
                    Assert.DoesNotMatch(@"\) AS f\s+WHERE f\.", sql);

                    var scopeByName = new Regex(@"f\.server_name = ANY\(\$\d+\)");
                    Assert.Equal(withUnregistered ? 2 : 0, scopeByName.Matches(sql).Count);
                    var outsideTheScope = scopeByName.Replace(sql, string.Empty);
                    if (panel.NamesServer)
                    {
                        Assert.Matches(@"SELECT [^()]*\bf\.server_name, (sum|min|max)\(f\.", outsideTheScope);
                    }
                    else
                    {
                        Assert.DoesNotContain("f.server_name", outsideTheScope, StringComparison.Ordinal);
                    }
                }
                else
                {
                    Assert.DoesNotContain("GROUP BY f.server_id", sql, StringComparison.Ordinal);
                }
            }
        }
    }

    /// <summary>
    /// The product's own scoped read of the stitched daily scans every chunk the window covers whole with no condition on the bucket,
    /// as a read of one relation does. Each half carries one lower and one upper bound on the bucket and the statement repeats neither
    /// the window nor the scope outside, so only the chunks a bound cuts through (the window's two ends and the boundary) carry a
    /// bucket condition. A statement that repeats the window or the scope outside the halves has the copy pushed into every chunk's
    /// scan, and a chunk with no statistics then reads by its index with an estimate of one row, where a read of one relation reads
    /// it by a bitmap scan. The shape of each half's bounds is pinned by the pure test and the same-answer test.
    /// </summary>
    [Fact]
    public async Task TheScopedStitchedRead_ScansEveryChunkTheWindowCoversWholeWithoutABucketCondition()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed).");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, null, ct);
        Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "The stitched read exists only between rollups, which need TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerA, NameA, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        /* The legacy pair holds every day, the corrected daily the last 90, and its hourly the last 20, so the legacy half spans a few
           chunks and the corrected half several more, with whole chunks between the cut ones. */
        const int Days = 120;
        const int Hashes = 6;

        /* Whole UTC days from the live clock. The halves together span more than eight chunks on any chunk layout, and each of the four
           bounds (the window's two ends, and the boundary once for each half) cuts at most one chunk, so both assertions below hold at
           any hour and on any day. */
        var end = LiveClock.Now().Date;
        var t0 = end.AddDays(-Days);
        await using (var seed = new NpgsqlCommand(SeedSql, connection) { CommandTimeout = 300 })
        {
            seed.Parameters.AddWithValue(t0);
            seed.Parameters.AddWithValue(ServerA);
            seed.Parameters.AddWithValue(NameA);
            seed.Parameters.AddWithValue(Days);
            seed.Parameters.AddWithValue(Hashes);
            seed.Parameters.AddWithValue(7_000_000L);
            Assert.Equal(Days * Hashes * 2, await seed.ExecuteNonQueryAsync(ct));
        }

        await RefreshAsync(connection, LegacyHourly, t0, end, ct);
        await RefreshAsync(connection, LegacyDaily, t0, end, ct);
        await RefreshAsync(connection, IntervalHourly, t0.AddDays(30), end, ct);
        await RefreshAsync(connection, CorrectedDaily, t0.AddDays(30), end, ct);
        await RefreshAsync(connection, CorrectedHourly, t0.AddDays(100), end, ct);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var rollups = await TimescaleSupport.DetectRollupsAsync(dataSource, ct);
        var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, ct);
        Assert.NotNull(coverage.StitchFloor(LegacyDaily, RollupCoverage.StitchTier.Daily, t0));

        foreach (var panelJson in new[] { Panels[0].Json, Panels[4].Json })
        {
            var (plan, parseError) = ComposeSpec.TryParsePanel((JsonObject)JsonNode.Parse(panelJson)!, Array.Empty<string>());
            Assert.True(parseError is null, parseError);
            var context = new ComposeRunContext(
                new[] { NameA }, DarlingMcpTestData.Naive(t0), DarlingMcpTestData.Naive(end), ComposeRunContext.NoVariables, rollups, DarlingMcpTestData.Naive(end.AddDays(200)), coverage);
            var (compiled, compileError) = ComposeCompiler.Compile(plan!, context);
            Assert.True(compileError is null, compileError);
            Assert.Contains($"FROM collect.{LegacyDaily} AS f WHERE", compiled!.Sql, StringComparison.Ordinal);

            await using var explain = new NpgsqlCommand("EXPLAIN (COSTS OFF) " + compiled.Sql, connection) { CommandTimeout = 300 };
            foreach (var parameter in compiled.Parameters)
            {
                explain.Parameters.Add(parameter);
            }

            var lines = new List<string>();
            await using (var reader = await explain.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    lines.Add(reader.GetString(0));
                }
            }

            /* A chunk is scanned when a scan node names it, and carries a bucket condition when a condition line under its node (or
               under the bitmap index scan of its node) compares the bucket with a bound. */
            var scanned = new HashSet<string>(StringComparer.Ordinal);
            var cut = new HashSet<string>(StringComparer.Ordinal);
            string? chunk = null;
            foreach (var line in lines)
            {
                var onChunk = Regex.Match(line, @" on (_hyper_\d+_\d+_chunk)");
                if (onChunk.Success)
                {
                    chunk = onChunk.Groups[1].Value;
                    scanned.Add(chunk);
                }
                else if (line.Contains("->", StringComparison.Ordinal))
                {
                    chunk = null;
                }

                if (chunk is not null && Regex.IsMatch(line, @"^\s*(Index Cond|Filter|Recheck Cond): .*\bbucket (>=|<) "))
                {
                    cut.Add(chunk);
                }
            }

            Assert.True(scanned.Count >= 8, $"the window reads several chunks, {scanned.Count} read:\n{string.Join("\n", lines)}");
            Assert.True(cut.Count <= 4,
                $"only the chunks the window's ends and the boundary cut through carry a bucket condition, {cut.Count} of {scanned.Count} do:\n{string.Join("\n", lines)}");
        }
    }

    /// <summary>Each row's leading columns joined as its key, and its last column as the value. A time column reads as its UTC text.</summary>
    private static async Task<Dictionary<string, double>> ReadAsync(
        NpgsqlConnection connection, string sql, IReadOnlyList<NpgsqlParameter>? parameters, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        if (parameters is not null)
        {
            foreach (var parameter in parameters)
            {
                command.Parameters.Add(parameter);
            }
        }

        var rows = new Dictionary<string, double>(StringComparer.Ordinal);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var last = reader.FieldCount - 1;
            var key = string.Join("|", Enumerable.Range(0, last).Select(i =>
                reader.GetValue(i) is DateTime time ? time.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture) : Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture)));
            rows[key] = reader.IsDBNull(last) ? double.NaN : Convert.ToDouble(reader.GetValue(last), CultureInfo.InvariantCulture);
        }

        return rows;
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection) { CommandTimeout = 600 };
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }
}
