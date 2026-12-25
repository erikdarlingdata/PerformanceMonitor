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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5582 part 3, lane 4: the stamp route answers EXACTLY what the wide-table route answers. The lane 1 seed (30 hours, three servers,
/// NULLs, weighted products past a bigint) is built hour by hour; every Query Store measure x valid aggregate runs through every panel
/// mode, once with the runner's StampThrough (the candidate) and once without it (the oracle, today's wide-table text), and the two
/// result sets must be equal bit for bit (<see cref="QueryStoreRankedHarness"/>, tolerance 0). Modes: Scalar, Ranked by module and by
/// query_hash, TimeSeries at minute, hour and day, RankedTimeSeries with includeOther on and off, on the single-scan text and on the
/// two-scan text. The window starts mid-hour; one window ends inside the first unbuilt hours (the rollup, then a tail of wide rows),
/// the other lies wholly in built hours (StampThrough capped at the window end). Each shape also runs server-scoped and filtered.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test reaches DARLING_TEST_PG only to CREATE and DROP its
   own database through ScratchPostgres and works entirely inside it, so it never touches the shared database and cannot race the
   live collection. */
public sealed class ComposeQueryStoreStampExactnessLiveTests
{
    /* #10583: the matrix is split by measure over four classes (this one and the three below), so the CI packer can put them on
       different legs. As one fact it ran about 7 minutes, almost all of it in the comparisons, and a class runs whole on one leg.
       Every class arranges the same store and runs every mode, scope, filter, window and the stale arm for its own measures, and
       the four groups together are every Query Store measure x valid aggregate. */
    internal static readonly (string Kind, string Key, string? Aggregate)[] Executions =
    {
        ("measure", "qs_executions", "sum"), ("measure", "qs_executions", "avg"), ("measure", "qs_executions", "min"), ("measure", "qs_executions", "max"),
    };

    internal static readonly (string Kind, string Key, string? Aggregate)[] MaxDuration =
    {
        ("measure", "qs_max_duration_us", "avg"), ("measure", "qs_max_duration_us", "min"), ("measure", "qs_max_duration_us", "max"),
    };

    internal static readonly (string Kind, string Key, string? Aggregate)[] MaxCpu =
    {
        ("measure", "qs_max_cpu_us", "avg"), ("measure", "qs_max_cpu_us", "min"), ("measure", "qs_max_cpu_us", "max"),
    };

    internal static readonly (string Kind, string Key, string? Aggregate)[] Ratios =
    {
        ("ratio", "qs_avg_duration_us", null), ("ratio", "qs_avg_cpu_us", null), ("ratio", "qs_total_duration_us", null), ("ratio", "qs_total_cpu_us", null),
    };

    /* #10583: the comparisons one measure makes. The built arm: 2 scopes x 2 filters x 2 windows x 17 panels (1 stat, 2 bars, and
       per each of a window's 2 buckets 1 line plus 3 groupings x includeOther off and on) x 2 candidates. The stale arm: 1 window x
       17 panels x 2 candidates. The whole matrix (14 measures) is 4,284 comparisons, past the single fact's floor of 1,500. */
    private const int ComparedPerMeasure = (2 * 2 * 2 * 17 * 2) + (17 * 2);

    private static string Panel(
        (string Kind, string Key, string? Aggregate) measure, string viz, string[]? groups, int? topN, string? bucket, bool includeOther = false, string? filters = null) =>
        "{\"source\":\"query_store_stats\",\"" + measure.Kind + "\":\"" + measure.Key + "\""
        + (measure.Aggregate is null ? string.Empty : ",\"aggregate\":\"" + measure.Aggregate + "\"")
        + (bucket is null ? string.Empty : ",\"timeBucket\":\"" + bucket + "\"")
        + (topN is null ? string.Empty : ",\"topN\":" + topN.Value.ToString(CultureInfo.InvariantCulture))
        + (groups is null ? string.Empty : ",\"groupBy\":[" + string.Join(",", groups.Select(g => "\"" + g + "\"")) + "]")
        + ",\"viz\":\"" + viz + "\""
        + (includeOther ? ",\"includeOther\":true" : string.Empty)
        + (filters is null ? string.Empty : ",\"filters\":" + filters) + "}";

    private const string Db1 = "[{\"dimension\":\"database_name\",\"op\":\"eq\",\"value\":\"db1\"}]";

    private sealed record Counter(int Compared, int WithRows, int StampText);

    private static async Task<Counter> CompareAsync(
        NpgsqlConnection connection, string json, ComposeRunContext withStamp, ComposeRunContext without, string label, Counter counter, CancellationToken ct)
    {
        var compared = counter.Compared;
        var withRows = counter.WithRows;
        var stampText = counter.StampText;
        var plan = QueryStoreRankedHarness.Parse(json);
        var oracleRun = await QueryStoreRankedHarness.RunAsync(connection, plan, without, QueryStoreRankedHarness.Oracle, ct);
        QueryStoreRankedHarness.Comparison? previous = null;
        foreach (var candidate in new[] { QueryStoreRankedHarness.Product, QueryStoreRankedHarness.Oracle })
        {
            /* Only a ranked time series has a single-scan text. Elsewhere both compilers give one statement, which runs once. */
            var result = previous is not null && previous.CandidateSql == candidate(plan, withStamp).Compiled?.Sql
                ? previous
                : await QueryStoreRankedHarness.CompareAsync(connection, json, withStamp, candidate, without, QueryStoreRankedHarness.Oracle, oracleRun, 0d, ct);
            previous = result;
            compared++;
            withRows += result.OracleRows > 0 ? 1 : 0;
            Assert.True(result.Equal, $"{label} | {json}: {result.Difference}");
            Assert.True(result.MemberSetsDiffered || result.OracleRows == result.CandidateRows, $"{label} | {json}: row counts {result.CandidateRows} vs {result.OracleRows}");
            Assert.True(result.CandidateSql.Contains("query_store_compose_stamp", StringComparison.Ordinal), $"{label} | {json}: the candidate did not read the rollup");
            Assert.False(result.OracleSql.Contains("query_store_compose_stamp", StringComparison.Ordinal), $"{label} | {json}: the oracle must be the wide-table text");
            stampText++;
        }

        return new Counter(compared, withRows, stampText);
    }

    [Fact]
    public Task TheStampRoute_EqualsTheWideRoute_ForEveryExecutionsAggregateAndMode_BitForBit() => RunMatrixForAsync(Executions);

    /// <summary>The matrix for <paramref name="measures"/> on a store of its own (#10583: one class per measure group).</summary>
    internal static async Task RunMatrixForAsync((string Kind, string Key, string? Aggregate)[] measures)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct, build: false);
        var bodySucceeded = false;
        try
        {
            /* Rows whose weighted products need 63 bits, many to a group (lane 4c): a weighted sum built as double precision rounds on
               them, and the seed's own exact products would let it pass. */
            await ComposeStampLiveSupport.SeedPrecisionRowsAsync(connection, hourNow, ComposeStampLiveSupport.PrecisionSpot.Built, ct);
            await ComposeStampLiveSupport.SeedPrecisionRowsAsync(connection, hourNow, ComposeStampLiveSupport.PrecisionSpot.Tail, ct);
            Assert.Equal(ComposeStampLiveSupport.BuiltHours, await ComposeStampLiveSupport.BuildAllAsync(source, ct, ComposeStampLiveSupport.ClockWithin(hourNow)));
            await ComposeStampLiveSupport.UnbuildNewestTwoAsync(connection, hourNow, ct); /* the tail arm reads the newest two hours (#7762: the build reaches them now) */
            await ComposeStampLiveSupport.AssertPrecisionRowsHaveTeethAsync(connection, ct);

            /* Without statistics the planner picks slow plans for the thousands of statements below. */
            await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE");

            /* Window A: starts at hourNow - 28 h + 17 min (mid-hour, inside the built run), ends at hourNow - 40 min. The built hours stop at
               hourNow - 3 h, so the rollup answers up to hourNow - 2 h and the rest is the wide-table tail. */
            var startA = hourNow.AddHours(-28).AddMinutes(17);
            var endA = hourNow.AddMinutes(-40);
            var throughA = await ComposeStampLiveSupport.StampThroughAsync(connection, startA, endA, ct);
            Assert.Equal(hourNow.AddHours(-2), throughA);

            /* Window B: 90 minutes inside built hours, starting mid-hour: nothing is unbuilt, so StampThrough is capped at the window end. */
            var startB = hourNow.AddHours(-20).AddMinutes(17);
            var endB = startB.AddMinutes(90);
            var throughB = await ComposeStampLiveSupport.StampThroughAsync(connection, startB, endB, ct);
            Assert.Equal(endB, throughB);

            var counter = new Counter(0, 0, 0);

            async Task RunMatrixAsync((DateTime Start, DateTime End, DateTime? Through, string[] Buckets)[] windows, string tag, bool reduced = false)
            {
                foreach (var scope in reduced ? new IReadOnlyList<string>?[] { null } : new IReadOnlyList<string>?[] { null, new[] { "srv2" } })
                {
                    foreach (var filters in reduced ? new string?[] { null } : new string?[] { null, Db1 })
                    {
                        var label = $"{tag} scope={(scope is null ? "fleet" : "srv2")} filter={(filters is null ? "none" : "db1")}";
                        foreach (var (start, end, through, buckets) in windows)
                        {
                            var withStamp = QueryStoreRankedHarness.WideContext(start, end, scope) with { QueryStoreStampThrough = through };
                            var without = QueryStoreRankedHarness.WideContext(start, end, scope);
                            var windowLabel = $"{label} window={start:HH:mm}..{end:HH:mm}";
                            foreach (var measure in measures)
                            {
                                counter = await CompareAsync(connection, Panel(measure, "stat", null, null, null, false, filters), withStamp, without, windowLabel, counter, ct);
                                foreach (var group in new[] { "module_name", "query_hash" })
                                {
                                    counter = await CompareAsync(connection, Panel(measure, "bar", new[] { group }, 4, null, false, filters), withStamp, without, windowLabel, counter, ct);
                                }

                                foreach (var bucket in buckets)
                                {
                                    counter = await CompareAsync(connection, Panel(measure, "line", null, null, bucket, false, filters), withStamp, without, windowLabel, counter, ct);
                                    foreach (var (groups, topN) in new[] { (new[] { "module_name" }, 3), (new[] { "database_name", "module_name" }, 5), (new[] { "query_hash" }, 4) })
                                    {
                                        foreach (var includeOther in new[] { false, true })
                                        {
                                            counter = await CompareAsync(connection, Panel(measure, "line", groups, topN, bucket, includeOther, filters), withStamp, without, windowLabel, counter, ct);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }

            await RunMatrixAsync(new[] { (startA, endA, (DateTime?)throughA, new[] { "hour", "day" }), (startB, endB, (DateTime?)throughB, new[] { "minute", "hour" }) }, "built");

            /* The stale arm (lane 4c): a late run of 63-bit and rounding-tie rows into a built hour of servers 1 and 2 turns those pairs stale,
               and the statement keeps the StampThrough it had (the window A one), so those rows go through the compiler's per-row partials
               and the sums must still be numeric. Window A only, forced StampThrough. */
            await ComposeStampLiveSupport.SeedPrecisionRowsAsync(connection, hourNow, ComposeStampLiveSupport.PrecisionSpot.Stale, ct);
            Assert.True(await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_compose_stamp_built WHERE built_seq IS DISTINCT FROM late_seq", ct) >= 2, "the late rows must make the pairs stale");
            await RunMatrixAsync(new[] { (startA, endA, (DateTime?)throughA, new[] { "hour", "day" }) }, "stale", reduced: true);

            Assert.True(counter.Compared >= measures.Length * ComparedPerMeasure, $"expected the full matrix for these measures; compared {counter.Compared}");
            Assert.Equal(counter.Compared, counter.StampText);
            Assert.True(counter.WithRows * 10 >= counter.Compared * 8, $"the seed must give most cases rows: {counter.WithRows} of {counter.Compared}");
            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }
}

/// <summary>#5582 part 3, for the max-duration aggregates: see <see cref="ComposeQueryStoreStampExactnessLiveTests"/> (#10583 split).</summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test reaches DARLING_TEST_PG only to CREATE and DROP its
   own database through ScratchPostgres and works entirely inside it, so it never touches the shared database and cannot race the
   live collection. */
public sealed class ComposeQueryStoreStampExactnessMaxDurationLiveTests
{
    [Fact]
    public Task TheStampRoute_EqualsTheWideRoute_ForEveryMaxDurationAggregateAndMode_BitForBit() =>
        ComposeQueryStoreStampExactnessLiveTests.RunMatrixForAsync(ComposeQueryStoreStampExactnessLiveTests.MaxDuration);
}

/// <summary>#5582 part 3, for the max-CPU aggregates: see <see cref="ComposeQueryStoreStampExactnessLiveTests"/> (#10583 split).</summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test reaches DARLING_TEST_PG only to CREATE and DROP its
   own database through ScratchPostgres and works entirely inside it, so it never touches the shared database and cannot race the
   live collection. */
public sealed class ComposeQueryStoreStampExactnessMaxCpuLiveTests
{
    [Fact]
    public Task TheStampRoute_EqualsTheWideRoute_ForEveryMaxCpuAggregateAndMode_BitForBit() =>
        ComposeQueryStoreStampExactnessLiveTests.RunMatrixForAsync(ComposeQueryStoreStampExactnessLiveTests.MaxCpu);
}

/// <summary>#5582 part 3, for the four ratios: see <see cref="ComposeQueryStoreStampExactnessLiveTests"/> (#10583 split).</summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test reaches DARLING_TEST_PG only to CREATE and DROP its
   own database through ScratchPostgres and works entirely inside it, so it never touches the shared database and cannot race the
   live collection. */
public sealed class ComposeQueryStoreStampExactnessRatioLiveTests
{
    [Fact]
    public Task TheStampRoute_EqualsTheWideRoute_ForEveryRatioAndMode_BitForBit() =>
        ComposeQueryStoreStampExactnessLiveTests.RunMatrixForAsync(ComposeQueryStoreStampExactnessLiveTests.Ratios);
}
