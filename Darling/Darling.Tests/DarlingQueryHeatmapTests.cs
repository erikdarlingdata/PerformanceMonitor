/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Linq;
using System.Reflection;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.DependencyInjection;
using ModelContextProtocol.Server;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins get_query_heatmap (#2484) — the last of the ten viewer surfaces that had no <c>/api/read</c> endpoint.
///
/// <para>The BUCKETING pins carry the weight here. The whole reason this read exists in the shape it does is
/// that a browser, an agent and the desktop viewer must not draw different pictures of the same server over
/// the same window, and every one of those pictures is decided by two constants: the 5-minute bin the viewer
/// hardcodes, and the seven log-magnitude bands. Both are pinned, on both SKUs, along with the epoch ORIGIN —
/// which is invisible at the default and load-bearing the moment the bin width became a parameter.</para>
/// </summary>
[Trait("Stage", "Guard")]
public sealed class DarlingQueryHeatmapSurfaceAndSqlTests
{
    private static readonly string[] ToolSurface =
    {
        "get_query_heatmap",
    };

    private static readonly HeatmapMetric[] AllMetrics =
    {
        HeatmapMetric.Duration, HeatmapMetric.Cpu, HeatmapMetric.LogicalReads,
        HeatmapMetric.LogicalWrites, HeatmapMetric.ExecutionCount,
    };

    private static MethodInfo[] ToolMethods() => typeof(DarlingMcpQueryHeatmapTools)
        .GetMethods(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Static | BindingFlags.Instance)
        .Where(m => m.GetCustomAttribute<McpServerToolAttribute>() is not null)
        .ToArray();

    [Fact]
    public void ToolSurface_IsExactlyTheHeatmapRead()
    {
        var names = ToolMethods()
            .Select(m => m.GetCustomAttribute<McpServerToolAttribute>()!.Name)
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToArray();

        Assert.Equal(ToolSurface, names);
        Assert.NotNull(typeof(DarlingMcpQueryHeatmapTools).GetCustomAttribute<McpServerToolTypeAttribute>());
        Assert.All(ToolMethods(), m => Assert.True(m.IsStatic, $"{m.Name} must be static"));
        Assert.All(ToolMethods(), m => Assert.True(m.ReturnType == typeof(Task<string>), $"{m.Name} must return Task<string>"));
    }

    [Fact]
    public void ParamContract_AllOptional_MatchesLite()
    {
        var method = ToolMethods().Single();
        var p = method.GetParameters()
            .Where(x => x.GetCustomAttribute<DescriptionAttribute>() is not null)
            .Select(x => (x.Name!, x.HasDefaultValue))
            .ToArray();

        Assert.Equal(
            new[] { "server_name", "hours_back", "metric", "database_name", "bucket_minutes", "limit", "as_of", "full_text" },
            p.Select(x => x.Item1).ToArray());
        Assert.All(p, x => Assert.True(x.Item2, $"{x.Item1} must be optional"));

        /* #2495's anchor is LAST and shares the one description constant. Pinned by identity rather than by
           name so the parameter cannot drift into a second wording of the same idea on one SKU. */
        var anchor = method.GetParameters().Single(x => x.Name == "as_of");
        Assert.Equal(
            McpHelpers.AsOfDescription,
            anchor.GetCustomAttribute<DescriptionAttribute>()!.Description);
    }

    /// <summary>
    /// The bin width defaults to the desktop viewer's 5 minutes, and that default is the point of the read
    /// rather than a convenience. A browser and a desktop pointed at the same server over the same window
    /// drawing different grids would be worse than the browser drawing nothing.
    /// </summary>
    [Fact]
    public void TheDefaultBucket_IsTheViewers_FiveMinutes()
    {
        Assert.Equal(5, DarlingQueryHeatmapReader.ViewerBucketMinutes);

        var bucketParam = ToolMethods().Single().GetParameters().Single(p => p.Name == "bucket_minutes");
        Assert.Equal(DarlingQueryHeatmapReader.ViewerBucketMinutes, bucketParam.DefaultValue);
    }

    /// <summary>
    /// The bin width is a bound parameter and the ORIGIN is the Unix epoch, spelled out.
    /// <para>The origin is not decoration. Postgres <c>date_bin</c> requires one; DuckDB's <c>time_bucket</c>
    /// defaults to a DIFFERENT one (2000-01-03), and the two are 15,780,960 minutes apart. 5 divides that
    /// exactly, so the default agrees by luck — 7 does not, and the two SKUs would bin the same row a minute
    /// apart the first time anyone passed an odd bucket_minutes. Lite's twin passes the epoch explicitly for
    /// this reason.</para>
    /// </summary>
    [Fact]
    public void HeatmapSql_BinsWithABoundWidth_FromTheUnixEpoch_ForEveryMetric()
    {
        foreach (var metric in AllMetrics)
        {
            var sql = DarlingQueryHeatmapReader.BuildQueryHeatmapSql(metric);
            Assert.Contains(
                "date_bin(($5::integer * INTERVAL '1 minute'), collection_time, TIMESTAMP '1970-01-01 00:00:00') AS time_bin",
                sql, StringComparison.Ordinal);

            /* Not the literal the viewer carries: the width has to move for a caller to widen it. */
            Assert.DoesNotContain("INTERVAL '5 minutes'", sql, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// The viewer's magnitude CASE and its filters, kept verbatim. These decide which cell a query lands in,
    /// so they are the other half of "the two surfaces agree". The preview WIDTH is not verbatim (#4198): the
    /// viewer's chart still hardcodes 120, but this read's preview is a bound parameter so the tool can size
    /// its default under the shared response budget and still offer full_text back up to it.
    /// </summary>
    [Fact]
    public void HeatmapSql_KeepsTheViewersMagnitudeBands_AndFilters()
    {
        var sql = DarlingQueryHeatmapReader.BuildQueryHeatmapSql(HeatmapMetric.Duration);

        foreach (var band in new[]
                 {
                     "WHEN metric_value < 1 THEN 0",
                     "WHEN metric_value < 10 THEN 1",
                     "WHEN metric_value < 100 THEN 2",
                     "WHEN metric_value < 1000 THEN 3",
                     "WHEN metric_value < 10000 THEN 4",
                     "WHEN metric_value < 100000 THEN 5",
                     "ELSE 6",
                 })
        {
            Assert.Contains(band, sql, StringComparison.Ordinal);
        }

        Assert.Contains("delta_execution_count > 0", sql, StringComparison.Ordinal);

        /* #4233: base reads the fact table directly, never v_query_stats (#1767's payload-resolving
           view), so no row in the window pays for the query_text_dim join or a truncation it will never
           be shown. */
        Assert.Contains("FROM query_stats", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("v_query_stats", sql, StringComparison.Ordinal);

        /* The text is resolved for the top row of each KEPT cell only - inline text when the row predates #1767, the
           dimension row when it does not - as the viewer's 120-character preview (#10243). The whole statement of a cell whose preview
           is full is read apart (BuildWholeTextSql), so the statement filter judges the whole text and the preview is cut after it in C#
           (#5320). */
        Assert.Contains(
            "LEFT(COALESCE(convert_from(top_row[3], 'UTF8'), (SELECT d.query_text FROM query_text_dim d WHERE d.digest = kept.top_row[4])), 120) AS top_query_text",
            sql, StringComparison.Ordinal);

        /* DuckDB's ARG_MAX has no Postgres equivalent; the viewer's replacement is its one-aggregate shape: each hash's most-executed row
           of a cell is the largest array of (count bytes, hash, preview, digest), so a tie on the count is decided by the hash and then the
           text, and the cell keeps the largest of its hashes' arrays. */
        Assert.Contains("MAX(ARRAY[int8send(delta_execution_count), convert_to(query_hash, 'UTF8'), convert_to(LEFT(query_text, 120), 'UTF8'), query_text_digest])", sql, StringComparison.Ordinal);
        Assert.Contains("GROUP BY time_bin, bucket_index, query_hash COLLATE \"C\"", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("ROW_NUMBER", sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// #4233's source pin: <c>base</c> carries the raw digest and the raw inline text (pre-#1767 rows)
    /// through the window sorts, never a resolved-and-truncated preview - that resolution happens once,
    /// in the outer SELECT, only for the row each cell keeps. Fails against the pre-#4233 SQL, which
    /// computed <c>LEFT(query_text, $7) AS query_preview</c> inside <c>base</c> for every row.
    /// </summary>
    [Fact]
    public void BaseCte_CarriesTheDigestAndInlineText_NeverATruncatedPreview()
    {
        foreach (var metric in AllMetrics)
        {
            var sql = DarlingQueryHeatmapReader.BuildQueryHeatmapSql(metric);
            var baseCte = sql[..sql.IndexOf("binned AS (", StringComparison.Ordinal)];

            Assert.DoesNotContain("query_preview", baseCte, StringComparison.Ordinal);
            Assert.DoesNotContain("LEFT(", baseCte, StringComparison.Ordinal);
            Assert.Contains("query_text,", baseCte, StringComparison.Ordinal);
            Assert.Contains("query_text_digest", baseCte, StringComparison.Ordinal);
            Assert.Contains("FROM query_stats", baseCte, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// The cap orders NEWEST bin first. An MCP read has a row cap the desktop chart does not, and cutting the
    /// recent end of an incident window is the one thing a capped heatmap must not do.
    /// </summary>
    [Fact]
    public void HeatmapSql_CapsFromTheRecentEnd()
    {
        var sql = DarlingQueryHeatmapReader.BuildQueryHeatmapSql(HeatmapMetric.Cpu);
        Assert.Contains("ORDER BY time_bin DESC, bucket_index", sql, StringComparison.Ordinal);
        Assert.Contains("LIMIT $6", sql, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(HeatmapMetric.Duration, "(delta_elapsed_time / 1000.0) / NULLIF(delta_execution_count, 0)")]
    [InlineData(HeatmapMetric.Cpu, "(delta_worker_time / 1000.0) / NULLIF(delta_execution_count, 0)")]
    [InlineData(HeatmapMetric.LogicalReads, "CAST(delta_logical_reads AS DOUBLE PRECISION) / NULLIF(delta_execution_count, 0)")]
    [InlineData(HeatmapMetric.LogicalWrites, "CAST(delta_logical_writes AS DOUBLE PRECISION) / NULLIF(delta_execution_count, 0)")]
    [InlineData(HeatmapMetric.ExecutionCount, "CAST(delta_execution_count AS DOUBLE PRECISION)")]
    public void MetricExpressions_AreTheViewersVerbatim(HeatmapMetric metric, string expr)
    {
        Assert.Equal(expr, DarlingQueryHeatmapReader.MetricExpression(metric));
        Assert.Contains(expr, DarlingQueryHeatmapReader.BuildQueryHeatmapSql(metric), StringComparison.Ordinal);
    }

    /// <summary>Seven bands for every metric, labelled in the metric's own unit — milliseconds for duration
    /// and CPU, plain counts for the other three. A caller cannot read a bucket_index without them.</summary>
    [Fact]
    public void BucketLabels_AreSeven_PerMetric_AndSplitByUnit()
    {
        foreach (var metric in AllMetrics)
        {
            Assert.Equal(DarlingQueryHeatmapReader.BucketCount, DarlingQueryHeatmapReader.BucketLabels[metric].Length);
        }

        Assert.Equal(
            new[] { "0-1ms", "1-10ms", "10-100ms", "100ms-1s", "1-10s", "10-100s", ">100s" },
            DarlingQueryHeatmapReader.BucketLabels[HeatmapMetric.Duration]);
        Assert.Equal(
            DarlingQueryHeatmapReader.BucketLabels[HeatmapMetric.Duration],
            DarlingQueryHeatmapReader.BucketLabels[HeatmapMetric.Cpu]);
        Assert.Equal(
            new[] { "0-1", "1-10", "10-100", "100-1K", "1K-10K", "10K-100K", ">100K" },
            DarlingQueryHeatmapReader.BucketLabels[HeatmapMetric.LogicalReads]);
    }

    /// <summary>
    /// A metric name we do not know is REFUSED. Falling back to duration would hand a caller who asked about
    /// CPU a grid of elapsed time with nothing anywhere saying so.
    /// </summary>
    [Theory]
    [InlineData("duration", HeatmapMetric.Duration)]
    [InlineData("CPU", HeatmapMetric.Cpu)]
    [InlineData(" logical_reads ", HeatmapMetric.LogicalReads)]
    [InlineData("logical_writes", HeatmapMetric.LogicalWrites)]
    [InlineData("execution_count", HeatmapMetric.ExecutionCount)]
    [InlineData(null, HeatmapMetric.Duration)]
    [InlineData("", HeatmapMetric.Duration)]
    public void KnownMetricNames_Parse(string? name, HeatmapMetric expected)
    {
        Assert.True(DarlingQueryHeatmapReader.TryParseMetric(name, out var parsed));
        Assert.Equal(expected, parsed);

        /* And the name round-trips, so the echoed `metric` in a result is the one a caller can pass back. */
        Assert.True(DarlingQueryHeatmapReader.TryParseMetric(DarlingQueryHeatmapReader.MetricName(parsed), out var again));
        Assert.Equal(parsed, again);
    }

    [Theory]
    [InlineData("reads")]
    [InlineData("logicalreads")]
    [InlineData("elapsed")]
    public void UnknownMetricNames_AreRefused(string name)
    {
        Assert.False(DarlingQueryHeatmapReader.TryParseMetric(name, out _));
    }

    /// <summary>
    /// The coverage probe reads the SAME relation the heatmap reads, and answers BOTH questions in one round
    /// trip. It probes the DATA rather than SUCCESS runs in collection_log, which is a judgement about the
    /// table: query_stats is PERIODIC, so no rows really does mean nobody looked.
    /// </summary>
    [Fact]
    public void CoverageSql_ProbesTheSameTable_ForEverAndForTheWindow()
    {
        var sql = DarlingQueryHeatmapReader.HeatmapCoverageSql;
        Assert.Equal(2, CountOf(sql, "FROM query_stats"));
        Assert.Equal(2, CountOf(sql, "EXISTS ("));
        Assert.Contains("collection_time <= $3", sql, StringComparison.Ordinal);

        /* #4233 moved the read itself off v_query_stats onto query_stats directly; the probe follows so
           this stays true by construction, not just by the (still valid) argument that the view's LEFT
           JOINs never drop a fact row. */
        Assert.Contains("FROM query_stats", DarlingQueryHeatmapReader.BuildQueryHeatmapSql(HeatmapMetric.Duration), StringComparison.Ordinal);
        Assert.DoesNotContain("v_query_stats", DarlingQueryHeatmapReader.BuildQueryHeatmapSql(HeatmapMetric.Duration), StringComparison.Ordinal);

        /* The "ever" arm is deliberately UNBOUNDED - it is the question "did anyone ever collect this
           server", and bounding it would make a quiet window look like a missing collector. */
        var everArm = sql[..sql.IndexOf(") AS has_any", StringComparison.Ordinal)];
        Assert.DoesNotContain("collection_time", everArm, StringComparison.Ordinal);
        Assert.Contains(") AS has_in_window", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Reads_ArePostgresDialect_NoTsqlIsms()
    {
        foreach (var sql in AllMetrics.Select(DarlingQueryHeatmapReader.BuildQueryHeatmapSql)
                     .Append(DarlingQueryHeatmapReader.HeatmapCoverageSql))
        {
            var lower = sql.ToLowerInvariant();
            Assert.DoesNotContain("getdate", lower);
            Assert.DoesNotContain("top (", lower);
            Assert.DoesNotContain("isnull(", lower);
            Assert.DoesNotContain("time_bucket", lower);
            Assert.DoesNotContain("arg_max", lower);
            Assert.DoesNotContain("N'", sql, StringComparison.Ordinal);
            Assert.DoesNotContain("@", sql, StringComparison.Ordinal);
            Assert.Contains("$1", sql, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void ReadColumns_ExistInTheGeneratedCollectorTable()
    {
        var store = PgSchemaGenerator.CreateTable(QueryStatsCollector.Instance);
        Assert.Equal("query_stats", QueryStatsCollector.Instance.TargetTable);
        foreach (var col in new[]
                 {
                     "collection_time", "database_name", "query_hash", "query_text",
                     "delta_execution_count", "delta_worker_time", "delta_elapsed_time",
                     "delta_logical_reads", "delta_logical_writes",
                 })
        {
            Assert.Contains(col, store, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void AdvertisedSchema_IsGeminiClean_NoRequiredParams()
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(NpgsqlDataSource), _ => null!);
        services.AddMcpServer().WithGeminiCompatibleTools<DarlingMcpQueryHeatmapTools>();
        using var provider = services.BuildServiceProvider();
        var tools = provider.GetServices<McpServerTool>().Select(t => t.ProtocolTool).ToList();

        Assert.Equal(ToolSurface.Length, tools.Count);
        var violations = tools.SelectMany(t => DarlingMcpSchemaAssert.Violations(t.Name, t.InputSchema)).ToList();
        Assert.True(violations.Count == 0, "Gemini-incompatible schema keywords leaked:\n" + string.Join("\n", violations));
        Assert.Empty(DarlingMcpSchemaAssert.RequiredOf(tools[0].InputSchema));
    }

    private static int CountOf(string haystack, string needle)
    {
        var count = 0;
        var i = haystack.IndexOf(needle, StringComparison.Ordinal);
        while (i >= 0)
        {
            count++;
            i = haystack.IndexOf(needle, i + needle.Length, StringComparison.Ordinal);
        }
        return count;
    }
}

/// <summary>
/// Gated (DARLING_TEST_PG) live round-trip for get_query_heatmap.
///
/// <para>Three kinds of nothing, a real grid, and the two things a capped grid must get right: the cap keeps
/// the RECENT end of the window, and it never hands back a column with holes in it. A partial column reads as
/// "nothing fast ran then" rather than "we stopped looking", which is the kind of quiet wrong answer a grid
/// makes very easy to believe.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingQueryHeatmapLiveTests
{
    private const int ServerId = -949557;
    private const string ServerName = "query-heatmap";
    private const string Db = "AppDb";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task ThreeKindsOfNothing_AndARealGrid_AgainstDevPostgres()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live heatmap test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;

        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var baseNow = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);

            /* ── 1. nothing ever collected ── */
            var never = Root(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, ServerName));
            Assert.Equal("unavailable", never.GetProperty("status").GetString());
            var neverText = never.GetProperty("message").GetString()!;
            Assert.Contains("EVER", neverText, StringComparison.Ordinal);
            Assert.Contains("PERIODIC table rather than an edge table", neverText, StringComparison.Ordinal);

            /*
                ── 2. rows exist, but not in the window ──
                Seeded FIRST, and the ordering is load-bearing: once a row exists 30 minutes ago no window a
                caller can legally ask for excludes it, so this branch is unreachable afterwards. The states
                are walked by moving hours_back over one growing set of rows.
            */
            await SeedAsync(connection, ct, baseNow.AddHours(-40), "0xOLD", deltaExec: 4, deltaElapsed: 200_000);

            var noWindow = Root(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, ServerName, 2));
            Assert.Equal("unavailable", noWindow.GetProperty("status").GetString());
            var noWindowText = noWindow.GetProperty("message").GetString()!;
            Assert.Contains("Widen hours_back", noWindowText, StringComparison.Ordinal);
            Assert.DoesNotContain("EVER", noWindowText, StringComparison.Ordinal);

            /*
                ── 3. collected in the window, and every capture recorded ZERO executions ──
                The branch only this read has. Collection is healthy and the server is idle; telling the
                caller to widen the window here would point them at the wrong problem.
            */
            await SeedAsync(connection, ct, baseNow.AddMinutes(-30), "0xIDLE", deltaExec: 0, deltaElapsed: 999_000);

            var idle = Root(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, ServerName, 24));
            Assert.Equal("empty", idle.GetProperty("status").GetString());
            var idleText = idle.GetProperty("message").GetString()!;
            Assert.Contains("zero execution delta", idleText, StringComparison.Ordinal);
            Assert.EndsWith(". A server that is up and idle looks exactly like this, and so does a database_name filter matching nothing collected. Delta-based collection also needs a SECOND cycle before the first non-zero row exists.", idleText, StringComparison.Ordinal);
            Assert.DoesNotContain("Widen hours_back", idleText, StringComparison.Ordinal);
            Assert.DoesNotContain("EVER", idleText, StringComparison.Ordinal);

            /* Three sentences, not one sentence three times. */
            var messages = new[] { neverText, noWindowText, idleText };
            Assert.Equal(3, messages.Distinct(StringComparer.Ordinal).Count());

            /*
                ── a real grid ──
                Two queries at ~50 ms/exec share one 5-minute bin's bucket 2; a third at 0.5 ms/exec lands in
                bucket 0 of the SAME bin. A fourth sits 35 minutes later, in its own bin. The zero-execution
                row from state 3 must contribute to no cell at all.
            */
            /*
                Floored to the hour, and that is not tidiness. date_bin aligns bins to the epoch, so an
                unfloored "three hours ago" lands at an arbitrary minute and the three rows below straddle a
                5-minute boundary roughly three times in five - and the 60-minute assertion further down
                straddles an hour boundary whenever t1 sits past :25. Both would fail on a clock, not on a
                defect.
            */
            var t1 = FloorToHour(baseNow.AddHours(-3));
            await SeedAsync(connection, ct, t1, "0xHOT", deltaExec: 5, deltaElapsed: 250_000);
            await SeedAsync(connection, ct, t1.AddMinutes(1), "0xCOLD", deltaExec: 1, deltaElapsed: 50_000);
            await SeedAsync(connection, ct, t1.AddMinutes(2), "0xLOW", deltaExec: 2, deltaElapsed: 1_000);
            await SeedAsync(connection, ct, t1.AddMinutes(35), "0xNEXT", deltaExec: 3, deltaElapsed: 90_000);

            var grid = Root(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, ServerName, 24));
            Assert.Equal(ServerName, grid.GetProperty("server").GetString());
            Assert.Equal("duration", grid.GetProperty("metric").GetString());
            Assert.Equal(5, grid.GetProperty("bucket_minutes").GetInt32());
            Assert.True(grid.GetProperty("bucket_minutes_matches_desktop_viewer").GetBoolean());
            Assert.Equal(2, grid.GetProperty("time_bin_count").GetInt32());
            Assert.Equal(3, grid.GetProperty("cell_count").GetInt32());
            Assert.False(grid.GetProperty("truncated").GetBoolean());
            Assert.Equal(7, grid.GetProperty("magnitude_buckets").GetArrayLength());

            var cells = grid.GetProperty("cells").EnumerateArray().ToArray();

            /* Chronological, whatever order the cap fetched them in. */
            var times = cells.Select(c => DateTime.Parse(c.GetProperty("time_bucket").GetString()!,
                System.Globalization.CultureInfo.InvariantCulture,
                System.Globalization.DateTimeStyles.RoundtripKind)).ToArray();
            Assert.Equal(times.OrderBy(t => t).ToArray(), times);
            /* #11922: a bin is a UTC instant, so time_bucket and the first and last bin end in Z. */
            Assert.All(cells, c => Assert.EndsWith("Z", c.GetProperty("time_bucket").GetString(), StringComparison.Ordinal));
            Assert.EndsWith("Z", grid.GetProperty("first_time_bin").GetString(), StringComparison.Ordinal);
            Assert.EndsWith("Z", grid.GetProperty("last_time_bin").GetString(), StringComparison.Ordinal);

            /*
                The reported window has to be the window the read USED. Here it is by construction — the
                tool computes start/end once and passes them into the query — and the pin keeps it that
                way: computed after the read instead, it would drift by the read's own duration, on the one
                read whose entire output is a time axis.
            */
            var windowStart = ParseUtc(grid.GetProperty("window_start").GetString()!);
            var windowEnd = ParseUtc(grid.GetProperty("window_end").GetString()!);
            Assert.Equal(24.0, (windowEnd - windowStart).TotalHours, 3);
            Assert.True(windowStart <= times[0], "window_start is after the first bin the read returned");
            Assert.True(windowEnd >= times[^1], "window_end is before the last bin the read returned");

            /* The first bin: bucket 0 holds the 0.5 ms query, bucket 2 holds the two ~50 ms ones, and the
               cell's top query is the most-EXECUTED of them rather than the slowest. */
            var bucket0 = cells.Single(c => c.GetProperty("bucket_index").GetInt32() == 0);
            Assert.Equal(1, bucket0.GetProperty("query_count").GetInt64());
            Assert.Equal("0xLOW", bucket0.GetProperty("top_query_hash").GetString());
            Assert.Equal("0-1ms", bucket0.GetProperty("bucket_label").GetString());

            var bucket2First = cells.First(c => c.GetProperty("bucket_index").GetInt32() == 2);
            Assert.Equal(2, bucket2First.GetProperty("query_count").GetInt64());
            Assert.Equal("0xHOT", bucket2First.GetProperty("top_query_hash").GetString());
            Assert.Equal("10-100ms", bucket2First.GetProperty("bucket_label").GetString());

            /* ── a coarser bin collapses the two columns into one ── */
            var coarse = Root(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, ServerName, 24, null, null, 60));
            Assert.Equal(60, coarse.GetProperty("bucket_minutes").GetInt32());
            Assert.False(coarse.GetProperty("bucket_minutes_matches_desktop_viewer").GetBoolean());
            Assert.Equal(1, coarse.GetProperty("time_bin_count").GetInt32());
            Assert.Equal(2, coarse.GetProperty("cell_count").GetInt32());

            /* ── another metric is a different grid, not the same one relabelled ── */
            var execCount = Root(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, ServerName, 24, "execution_count"));
            Assert.Equal("execution_count", execCount.GetProperty("metric").GetString());
            Assert.Equal("0-1", execCount.GetProperty("magnitude_buckets")[0].GetProperty("label").GetString());
            Assert.Contains("a total, not a per-execution average", execCount.GetProperty("metric_unit").GetString()!, StringComparison.Ordinal);

            /*
                ── the anchor moves the window, and the resolved instant reaches the QUERY ──
                #2495's own failure mode is a tool that takes as_of, validates it, refuses a bad one
                correctly, and then queries NOW — the validation succeeding is what makes the caller believe
                the window moved. So this proves it by CONTENT: one hour ending half an hour after the
                seeded rows returns them, and the same one-hour window at the default anchor cannot.
            */
            var anchor = DateTime.SpecifyKind(t1.AddMinutes(30), DateTimeKind.Utc).ToString("o");
            var anchored = Root(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(
                postgres, ServerName, 1, null, null, 5, 500, anchor));

            Assert.Equal(1, anchored.GetProperty("time_bin_count").GetInt32());
            Assert.Equal(2, anchored.GetProperty("cell_count").GetInt32());
            Assert.Equal(anchor, anchored.GetProperty("window_end").GetString());

            /* The same LENGTH of window at the default anchor sees nothing but the idle row — so it is the
               anchor doing the work, not hours_back. Widening hours_back instead would be a different
               question anyway: on a heatmap the extra hours arrive as extra COLUMNS. */
            var unanchored = Root(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, ServerName, 1));
            Assert.Equal("empty", unanchored.GetProperty("status").GetString());

            /* An anchor we cannot use is refused, never silently treated as now. */
            var badAnchor = await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(
                postgres, ServerName, 1, null, null, 5, 500, "last tuesday");
            Assert.Contains("Invalid as_of", badAnchor, StringComparison.Ordinal);

            /* ── the caps and the bounds REFUSE out of range rather than quietly rewriting them ── */
            var refusedRows = await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, ServerName, 24, null, null, 5, 5000);
            Assert.Contains("exceeds maximum of 2016", refusedRows, StringComparison.Ordinal);

            /* #3897: both are the shared refusal envelope — `invalid`, naming the parameter — not bare sentences. */
            var refusedBucket = await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, ServerName, 24, null, null, 0);
            Assert.True(McpHelpers.IsRefusalEnvelope(refusedBucket));
            Assert.Equal("bucket_minutes", Root(refusedBucket).GetProperty("hints").GetProperty("parameter").GetString());
            Assert.Contains("Must be between 1 and 1440", McpHelpers.ErrorMessageOf(refusedBucket), StringComparison.Ordinal);

            var refusedMetric = await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, ServerName, 24, "reads");
            Assert.True(McpHelpers.IsRefusalEnvelope(refusedMetric));
            Assert.Equal("metric", Root(refusedMetric).GetProperty("hints").GetProperty("parameter").GetString());
            Assert.Contains("Invalid metric 'reads'", McpHelpers.ErrorMessageOf(refusedMetric), StringComparison.Ordinal);

            /*
                ── truncation keeps the RECENT end, and hands back no partial column ──
                Cap of 2 against a 3-cell grid whose oldest bin holds 2 of those cells: the newest bin's one
                cell fits, the oldest bin does not fit whole, so it is dropped rather than shown with a hole.
            */
            var capped = Root(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, ServerName, 24, null, null, 5, 2));
            Assert.True(capped.GetProperty("truncated").GetBoolean());
            Assert.Equal(1, capped.GetProperty("time_bin_count").GetInt32());
            Assert.Equal(1, capped.GetProperty("cell_count").GetInt32());
            Assert.Equal(
                "0xNEXT",
                capped.GetProperty("cells")[0].GetProperty("top_query_hash").GetString());

            /* first/last say which slice came back, so the missing part of the window is visible. */
            Assert.Equal(
                capped.GetProperty("first_time_bin").GetString(),
                capped.GetProperty("last_time_bin").GetString());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>#7459: "nothing collected in this window" says unavailable by itself, and on a server that has stopped being collected it still says why.</summary>
    [Fact]
    public async Task NothingCollectedInTheWindow_OnAnOfflineServer_SaysItIsOffline_AgainstDevPostgres()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live heatmap test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;

        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var lastCollection = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddDays(-10);
            await SeedAsync(connection, ct, lastCollection, "0xOLD", deltaExec: 4, deltaElapsed: 200_000);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT COALESCE(MAX(log_id), 0) + 1, $1, $2, 'query_stats', $3, 12, 'SUCCESS', 0 FROM collection_log",
                ServerId, ServerName, DarlingMcpTestData.Naive(lastCollection));

            var root = Root(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, ServerName, 2));

            Assert.Equal("unavailable", root.GetProperty("status").GetString());
            var message = root.GetProperty("message").GetString()!;
            Assert.StartsWith(ServerName + " is offline: ", message, StringComparison.Ordinal);
            Assert.DoesNotContain("Widen hours_back", message, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static JsonElement Root(string json) => JsonDocument.Parse(json).RootElement;

    private static DateTime ParseUtc(string value) => DateTime.Parse(
        value, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.RoundtripKind);

    /// <summary>Floors to the top of the hour, which is also a 5-minute boundary on date_bin's epoch grid
    /// (the minutes from year 1 to 1970 divide by both 5 and 60), so the seeded rows land where the test
    /// says they do whatever time CI runs at.</summary>
    private static DateTime FloorToHour(DateTime value) =>
        new(value.Ticks - (value.Ticks % TimeSpan.TicksPerHour), value.Kind);

    private static async Task SeedAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime collectionTime, string queryHash,
        long deltaExec, long deltaElapsed) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash,
     sample_interval_seconds, delta_execution_count, delta_worker_time, delta_elapsed_time,
     delta_logical_reads, delta_logical_writes, query_text)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectionTime), ServerId, ServerName,
            Db, queryHash, 60, deltaExec, 0L, deltaElapsed, 0L, 0L, "SELECT * FROM dbo.Widgets");

    /// <summary>#12948: clean runs of the collector from <paramref name="from"/> to <paramref name="to"/>, on a server added before them, so the range between was watched.</summary>
    private static async Task SeedWatchedAsync(NpgsqlConnection connection, CancellationToken ct, DateTime from, DateTime to)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET created_date = $2 WHERE server_id = $1", ServerId, DarlingMcpTestData.Naive(from.AddHours(-15)));
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT row_number() OVER (), $1, $2, 'query_stats', t, 12, 'SUCCESS', 0 FROM generate_series($3::timestamp, $4::timestamp, interval '15 minutes') AS t",
            ServerId, ServerName, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(to));
    }

    /// <summary>One <c>query_stats</c> collector run, for the read that asks the collector's newest outcome (#10212).</summary>
    private static async Task SeedRunAsync(NpgsqlConnection connection, CancellationToken ct, string status, DateTime collectionTime, string? error) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
SELECT COALESCE(MAX(log_id), 0) + 1, $1, $2, 'query_stats', $3, 12, $4, 5, $5 FROM collection_log",
            ServerId, ServerName, DarlingMcpTestData.Naive(collectionTime), status, error);

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM query_stats WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_monitored_servers WHERE server_id = $1", ServerId);
    }

    private const int ParityServerId = -949558;
    private const string ParityServerName = "query-heatmap-parity";
    private const string ParityDb = "AppDb";

    /// <summary>Runs <paramref name="body"/> against a registered, empty server and removes what it seeded. The seeded
    /// instants are offsets from the current second, never a fixed date: the data-start probe reads the clock for the
    /// purge edge, so a fixed past anchor would fall wholly outside the store's coverage.</summary>
    private async Task WithServerAsync(Func<NpgsqlConnection, NpgsqlDataSource, DateTime, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live heatmap test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await body(connection, postgres, DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow), ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #4966: the first row of the table comes three hours into a 24-hour window, so the grid's left edge is not the
    /// window's. The three keys sit right after <c>hours_back</c>, <c>effective_start</c> is the first row's time (exact:
    /// the table is raw, so its coverage starts at its oldest row), and the note names the table.
    /// </summary>
    [Fact]
    public async Task ARealGrid_WhoseRowsStartInsideTheRange_SaysWhereTheDataStarts_AgainstDevPostgres()
    {
        await WithServerAsync(async (connection, postgres, baseNow, ct) =>
        {
            var t1 = FloorToHour(baseNow.AddHours(-3));
            await SeedAsync(connection, ct, t1, "0xHOT", deltaExec: 5, deltaElapsed: 250_000);
            await SeedAsync(connection, ct, t1.AddMinutes(35), "0xNEXT", deltaExec: 3, deltaElapsed: 90_000);

            var grid = Root(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, ServerName, 24));

            Assert.True(grid.GetProperty("window_truncated").GetBoolean());
            Assert.Equal(McpHelpers.FormatEffectiveStart(t1), grid.GetProperty("effective_start").GetString());
            Assert.Equal(
                DarlingMcpWindowNotice.Build(t1, ParseUtc(grid.GetProperty("window_start").GetString()!), "query_stats").TruncationNote,
                grid.GetProperty("truncation_note").GetString());
            Assert.Contains("raw query_stats retains", grid.GetProperty("truncation_note").GetString(), StringComparison.Ordinal);
            Assert.False(grid.TryGetProperty("effective_hours_back", out _));

            var names = grid.EnumerateObject().Select(p => p.Name).ToList();
            Assert.Equal(["effective_start", "window_truncated", "truncation_note"], names.Skip(names.IndexOf("hours_back") + 1).Take(3));
        });
    }

    /// <summary>#7881: <c>query_count</c> is the number of distinct queries in the cell, not the sample rows. One hash
    /// collected five times in one 5-minute bin is ONE query (the old per-row count read 5), and the same count reaches the
    /// tool's reply whatever the bin width, so a wider bin does not report more queries for the same ones.</summary>
    [Fact]
    public async Task OneQueryCollectedFiveTimesInACell_CountsAsOneQuery_AgainstDevPostgres()
    {
        await WithServerAsync(async (connection, postgres, baseNow, ct) =>
        {
            var bin = FloorToHour(baseNow.AddHours(-3)); /* on a 5-minute boundary, so +0..+4 minutes stay in one bin */
            /* ~50ms per execution -> one magnitude bucket for every row. */
            for (var minute = 0; minute < 5; minute++)
                await SeedAsync(connection, ct, bin.AddMinutes(minute), "0xSTEADY", deltaExec: 5, deltaElapsed: 250_000);
            await SeedAsync(connection, ct, bin, "0xTWICE", deltaExec: 1, deltaElapsed: 50_000);
            await SeedAsync(connection, ct, bin.AddMinutes(1), "0xTWICE", deltaExec: 1, deltaElapsed: 50_000);

            var rows = await DarlingQueryHeatmapReader.GetQueryHeatmapAsync(
                postgres, ServerId, HeatmapMetric.Duration, bin.AddMinutes(-1), bin.AddMinutes(4), DatabaseFilter.All, 5, 100, 200, ct);
            var cell = Assert.Single(rows);
            Assert.Equal(2, cell.QueryCount); /* two queries, seven sample rows */

            var steadyOnly = await DarlingQueryHeatmapReader.GetQueryHeatmapAsync(
                postgres, ServerId, HeatmapMetric.Duration, bin.AddMinutes(2), bin.AddMinutes(4), DatabaseFilter.All, 5, 100, 200, ct);
            Assert.Equal(1, Assert.Single(steadyOnly).QueryCount); /* one query, three sample rows */

            var wide = Root(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, ServerName, 24, bucket_minutes: 60));
            Assert.Equal(2, wide.GetProperty("cells").EnumerateArray().Max(c => c.GetProperty("query_count").GetInt64()));
        });
    }

    /// <summary>
    /// #4966: a quiet start. The table holds a row from before the window, so the window is covered whenever its own rows
    /// begin: false, no note, and <c>effective_start</c> is the window's start (the one the payload names, not a row's time).
    /// </summary>
    [Fact]
    public async Task ARealGrid_WhoseTableReachesBeforeTheRange_SaysNothing_AgainstDevPostgres()
    {
        await WithServerAsync(async (connection, postgres, baseNow, ct) =>
        {
            await SeedAsync(connection, ct, baseNow.AddHours(-40), "0xOLD", deltaExec: 4, deltaElapsed: 200_000);
            await SeedAsync(connection, ct, FloorToHour(baseNow.AddHours(-3)), "0xHOT", deltaExec: 5, deltaElapsed: 250_000);

            var grid = Root(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, ServerName, 24));

            Assert.False(grid.GetProperty("window_truncated").GetBoolean());
            Assert.Equal(JsonValueKind.Null, grid.GetProperty("truncation_note").ValueKind);
            Assert.Equal(grid.GetProperty("window_start").GetString(), grid.GetProperty("effective_start").GetString());
        });
    }

    /// <summary>
    /// #4966: a failed data-start probe costs the notice, never the answer. The grid comes back with the three keys absent,
    /// and an empty answer carries no hints.
    /// </summary>
    [Fact]
    public async Task AFailedProbe_CostsTheNotice_NeverTheGrid_AgainstDevPostgres()
    {
        await WithServerAsync(async (connection, postgres, baseNow, ct) =>
        {
            var t1 = FloorToHour(baseNow.AddHours(-3));
            await SeedAsync(connection, ct, t1, "0xHOT", deltaExec: 5, deltaElapsed: 250_000);

            var bodySucceeded = false;
            DarlingMcpWindowNotice.TestOnlyProbe = () => throw new TimeoutException("the probe's deadline passed");
            try
            {
                var grid = Root(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, ServerName, 24));

                Assert.False(grid.TryGetProperty("status", out _));
                Assert.False(grid.TryGetProperty("error", out _));
                Assert.True(grid.TryGetProperty("window_start", out _));
                Assert.False(grid.TryGetProperty("effective_start", out _));
                Assert.False(grid.TryGetProperty("window_truncated", out _));
                Assert.False(grid.TryGetProperty("truncation_note", out _));

                var empty = Root(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, ServerName, 1));
                Assert.Equal("unavailable", empty.GetProperty("status").GetString());
                Assert.False(empty.TryGetProperty("hints", out _));
                bodySucceeded = true;
            }
            finally
            {
                await LiveStoreCleanup.RunOwnedAsync(bodySucceeded, () =>
                {
                    DarlingMcpWindowNotice.TestOnlyProbe = null;
                    return Task.CompletedTask;
                });
            }
        });
    }

    /// <summary>
    /// #4966: every <c>empty</c> answer carries the three keys under <c>hints</c>, and <c>unavailable</c> carries none.
    /// Rows only outside the window: the store holds no collection of the window, so the hints say NOT covered with no start
    /// to name. Then a zero-execution capture inside it: the store did look, so covered, at the window's start.
    /// </summary>
    [Fact]
    public async Task TheEmptyAnswers_CarryTheDataStartHints_AndTheUnavailableOneStaysBare_AgainstDevPostgres()
    {
        await WithServerAsync(async (connection, postgres, baseNow, ct) =>
        {
            var never = Root(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, ServerName));
            Assert.Equal("unavailable", never.GetProperty("status").GetString());
            Assert.False(never.TryGetProperty("hints", out _));

            await SeedAsync(connection, ct, baseNow.AddHours(-40), "0xOLD", deltaExec: 4, deltaElapsed: 200_000);

            var outside = Root(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, ServerName, 2));
            /* #7459: rows only outside the window mean nobody collected IN it, so the word is unavailable, with the not-covered hints. */
            Assert.Equal("unavailable", outside.GetProperty("status").GetString());
            var outsideHints = outside.GetProperty("hints");
            Assert.True(outsideHints.GetProperty("window_truncated").GetBoolean());
            Assert.Equal(JsonValueKind.Null, outsideHints.GetProperty("effective_start").ValueKind);
            Assert.Contains("no collection of query_stats", outsideHints.GetProperty("truncation_note").GetString(), StringComparison.Ordinal);

            await SeedAsync(connection, ct, baseNow.AddMinutes(-30), "0xIDLE", deltaExec: 0, deltaElapsed: 999_000);

            var idle = Root(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, ServerName, 24));
            Assert.Equal("empty", idle.GetProperty("status").GetString());
            var idleHints = idle.GetProperty("hints");
            Assert.False(idleHints.GetProperty("window_truncated").GetBoolean());
            Assert.Equal(JsonValueKind.Null, idleHints.GetProperty("truncation_note").ValueKind);
            Assert.EndsWith(". A server that is up and idle looks exactly like this, and so does a database_name filter matching nothing collected. Delta-based collection also needs a SECOND cycle before the first non-zero row exists.", idle.GetProperty("message").GetString()!, StringComparison.Ordinal);
            Assert.EndsWith("Z", idleHints.GetProperty("effective_start").GetString()!, StringComparison.Ordinal);
        });
    }

    /// <summary>
    /// #4966: an idle grid (collected, every capture at zero executions) over a window the table does not reach back to says so
    /// instead of "idle": the first sentence stays, the cut sentence points at <c>effective_start</c>. The same read with a
    /// <c>database_name</c> filter is exempt and keeps the sentence that names the filter as a cause.
    /// </summary>
    [Fact]
    public async Task AnIdleGrid_OverACutWindow_CarriesTheCutSentence_AndAFilteredOneKeepsItsOwn_AgainstDevPostgres()
    {
        await WithServerAsync(async (connection, postgres, baseNow, ct) =>
        {
            await SeedAsync(connection, ct, baseNow.AddHours(-3), "0xIDLE1", deltaExec: 0, deltaElapsed: 999_000);
            await SeedAsync(connection, ct, baseNow.AddMinutes(-30), "0xIDLE2", deltaExec: 0, deltaElapsed: 999_000);
            await SeedWatchedAsync(connection, ct, baseNow.AddHours(-3), baseNow);

            var cut = Root(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, ServerName, 24));
            Assert.Equal("empty", cut.GetProperty("status").GetString());
            Assert.True(cut.GetProperty("hints").GetProperty("window_truncated").GetBoolean());
            Assert.NotEqual(JsonValueKind.Null, cut.GetProperty("hints").GetProperty("effective_start").ValueKind);
            var cutText = cut.GetProperty("message").GetString()!;
            Assert.StartsWith($"Query stats WERE collected for {ServerName} in the last 24 hours, but no capture recorded an execution", cutText, StringComparison.Ordinal);
            Assert.EndsWith(" was watched, and nothing was found in it. Delta-based collection also needs a SECOND cycle before the first non-zero row exists.", cutText, StringComparison.Ordinal);
            Assert.DoesNotContain("up and idle", cutText, StringComparison.Ordinal);

            var filtered = Root(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, ServerName, 24, database_name: Db));
            Assert.True(filtered.GetProperty("hints").GetProperty("window_truncated").GetBoolean());
            Assert.Contains("a database_name filter matching nothing collected", filtered.GetProperty("message").GetString()!, StringComparison.Ordinal);
            Assert.Contains(" was watched, and nothing was found in it.", filtered.GetProperty("message").GetString()!, StringComparison.Ordinal);
        });
    }

    /// <summary>
    /// #10212: an idle grid (collected, every capture at zero executions) is a measured answer, so a newest <c>query_stats</c> run that was
    /// refused does not replace it with <c>precondition</c>.
    /// </summary>
    [Fact]
    public async Task AnIdleGrid_IsNotReplacedByAPreconditionFromTheNewestRun_AgainstDevPostgres()
    {
        await WithServerAsync(async (connection, postgres, baseNow, ct) =>
        {
            await SeedAsync(connection, ct, baseNow.AddMinutes(-40), "0xIDLE1", deltaExec: 0, deltaElapsed: 999_000);
            await SeedAsync(connection, ct, baseNow.AddMinutes(-30), "0xIDLE2", deltaExec: 0, deltaElapsed: 999_000);
            await SeedRunAsync(connection, ct, "SUCCESS", baseNow.AddMinutes(-2), null);
            await SeedRunAsync(connection, ct, "PERMISSIONS", baseNow.AddMinutes(-1), "VIEW SERVER STATE permission was denied.");

            var idle = Root(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, ServerName, 24));

            Assert.Equal("empty", idle.GetProperty("status").GetString());
            Assert.StartsWith($"Query stats WERE collected for {ServerName} in the last 24 hours, but no capture recorded an execution", idle.GetProperty("message").GetString()!, StringComparison.Ordinal);
        });
    }

    /// <summary>
    /// #4233 ruling item 4's live pin: the pre-#4233 SQL (fetched via <c>git show origin/dev:...</c> before
    /// this PR's rewrite landed, pinned below as <see cref="PreQ4233HeatmapSql"/> so it cannot silently rot)
    /// and #4233's new <see cref="DarlingQueryHeatmapReader.BuildQueryHeatmapSql"/> must return IDENTICAL
    /// cells, counts, top hash and preview text over the same seeded window - proving the rewrite (read
    /// query_stats directly, resolve the preview only for the rn = 1 row) is a performance change with no
    /// behavior change, by measurement rather than by argument. One window carries all three shapes the
    /// ruling asked for, each in its own 5-minute bin so they cannot interact:
    /// <list type="bullet">
    /// <item>(a) a winner whose text lives only in query_text_dim - digest set, inline query_text NULL</item>
    /// <item>(b) a pre-#1767 winner - inline query_text set, digest NULL</item>
    /// <item>(c) a tie inside one cell - two rows with equal delta_execution_count, so ROW_NUMBER's
    /// tiebreak is unspecified by either query, and the old and the new SQL have different plans, so
    /// PostgreSQL does not promise they pick the same row. The pin is only that each query's winner is
    /// one of the two tied rows, with the hash and preview text that belong to that same row.</item>
    /// </list>
    /// </summary>
    [Fact]
    public async Task OldSqlFromDev_AndTheNewBuilder_AgreeOnCellsCountsHashAndPreview()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live heatmap parity test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var dimDigest = SHA256.HashData(Encoding.UTF8.GetBytes($"#4233 parity dim winner {ParityServerId}"));
        await DeleteParityRowsAsync(connection, dimDigest, ct);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ParityServerId, ParityServerName, ct);
            var t0 = FloorToHour(DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddHours(-6));

            /* (a) dimension-resolved winner. */
            await InsertDimTextAsync(connection, ct, dimDigest, "SELECT dim_winner_text FROM t");
            await SeedParityRowAsync(connection, ct, t0, "0xDIMWIN", deltaExec: 9, deltaElapsed: 450_000, queryText: null, digest: dimDigest);

            /* (b) pre-#1767 winner: inline text, no digest. */
            await SeedParityRowAsync(connection, ct, t0.AddMinutes(5), "0xINLINEWIN", deltaExec: 7, deltaElapsed: 350_000, queryText: "SELECT inline_winner_text", digest: null);

            /* (c) a tie: equal delta_execution_count, same cell. */
            await SeedParityRowAsync(connection, ct, t0.AddMinutes(10), "0xTIEA", deltaExec: 3, deltaElapsed: 150_000, queryText: "SELECT tie_a", digest: null);
            await SeedParityRowAsync(connection, ct, t0.AddMinutes(10), "0xTIEB", deltaExec: 3, deltaElapsed: 150_000, queryText: "SELECT tie_b", digest: null);

            var start = t0.AddMinutes(-1);
            var end = t0.AddMinutes(20);

            var oldRows = await RunHeatmapSqlAsync(connection, PreQ4233HeatmapSql, ParityServerId, start, end, ct);
            var newRows = await RunHeatmapSqlAsync(connection, DarlingQueryHeatmapReader.BuildQueryHeatmapSql(HeatmapMetric.Duration), ParityServerId, start, end, ct);

            Assert.Equal(3, oldRows.Count);
            Assert.Equal(oldRows.Count, newRows.Count);

            var tieBin = t0.AddMinutes(10);
            var tiedPreviewByHash = new Dictionary<string, string>
            {
                ["0xTIEA"] = "SELECT tie_a",
                ["0xTIEB"] = "SELECT tie_b",
            };

            for (var i = 0; i < oldRows.Count; i++)
            {
                Assert.Equal(oldRows[i].TimeBin, newRows[i].TimeBin);
                Assert.Equal(oldRows[i].BucketIndex, newRows[i].BucketIndex);
                Assert.Equal(oldRows[i].Count, newRows[i].Count);

                if (newRows[i].TimeBin == tieBin)
                {
                    /* PostgreSQL does not order a ROW_NUMBER tie, and the two plans differ, so the old and
                       the new SQL can pick different tied rows. Each must pick one of the two, with the
                       hash and preview text of that row. */
                    Assert.Contains(oldRows[i].Hash, tiedPreviewByHash.Keys);
                    Assert.Equal(tiedPreviewByHash[oldRows[i].Hash], oldRows[i].Text);
                    Assert.Contains(newRows[i].Hash, tiedPreviewByHash.Keys);
                    Assert.Equal(tiedPreviewByHash[newRows[i].Hash], newRows[i].Text);
                    continue;
                }

                Assert.Equal(oldRows[i].Hash, newRows[i].Hash);
                Assert.Equal(oldRows[i].Text, newRows[i].Text);
            }

            /* Confirm the agreement above is not two queries independently returning the WRONG (but
               matching) answer - check the new builder's rows against what was actually seeded. */
            var dimCell = newRows.Single(r => r.TimeBin == t0);
            Assert.Equal("0xDIMWIN", dimCell.Hash);
            Assert.Equal("SELECT dim_winner_text FROM t", dimCell.Text);

            var inlineCell = newRows.Single(r => r.TimeBin == t0.AddMinutes(5));
            Assert.Equal("0xINLINEWIN", inlineCell.Hash);
            Assert.Equal("SELECT inline_winner_text", inlineCell.Text);

            var tieCell = newRows.Single(r => r.TimeBin == t0.AddMinutes(10));
            Assert.Equal(2, tieCell.Count);
            Assert.Contains(tieCell.Hash, new[] { "0xTIEA", "0xTIEB" });

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteParityRowsAsync(cleanup, dimDigest, cleanupCt));
        }
    }

    /// <summary>
    /// The pre-#4233 shape of <see cref="DarlingQueryHeatmapReader.BuildQueryHeatmapSql"/>, copied from
    /// `git show origin/dev:Darling/PerformanceMonitor.Darling.Service/Mcp/DarlingQueryHeatmapReader.cs`
    /// before this PR's rewrite landed there, with the metric expression resolved to Duration inline so the
    /// comparison needs no template parameter. Reads v_query_stats (#1767's payload-resolving view) and
    /// truncates query_text to a preview INSIDE base, for every row in the window - the shape #4233 replaced.
    /// </summary>
    private const string PreQ4233HeatmapSql = """
        WITH base AS (
            SELECT
                date_bin(($5::integer * INTERVAL '1 minute'), collection_time, TIMESTAMP '1970-01-01 00:00:00') AS time_bin,
                (delta_elapsed_time / 1000.0) / NULLIF(delta_execution_count, 0) AS metric_value,
                query_hash,
                LEFT(query_text, $7) AS query_preview,
                delta_execution_count
            FROM v_query_stats
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time <= $3
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            AND   delta_execution_count > 0
            AND   (delta_elapsed_time / 1000.0) / NULLIF(delta_execution_count, 0) IS NOT NULL
        ),
        binned AS (
            SELECT
                time_bin,
                CASE
                    WHEN metric_value < 1 THEN 0
                    WHEN metric_value < 10 THEN 1
                    WHEN metric_value < 100 THEN 2
                    WHEN metric_value < 1000 THEN 3
                    WHEN metric_value < 10000 THEN 4
                    WHEN metric_value < 100000 THEN 5
                    ELSE 6
                END AS bucket_index,
                query_hash,
                query_preview,
                delta_execution_count
            FROM base
        ),
        ranked AS (
            SELECT
                time_bin,
                bucket_index,
                query_hash,
                query_preview,
                COUNT(*) OVER (PARTITION BY time_bin, bucket_index) AS query_count,
                ROW_NUMBER() OVER (PARTITION BY time_bin, bucket_index ORDER BY delta_execution_count DESC) AS rn
            FROM binned
        )
        SELECT
            time_bin,
            bucket_index,
            query_count,
            query_hash AS top_query_hash,
            query_preview AS top_query_text
        FROM ranked
        WHERE rn = 1
        ORDER BY time_bin DESC, bucket_index
        LIMIT $6
        """;

    private static async Task SeedParityRowAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime collectionTime, string queryHash,
        long deltaExec, long deltaElapsed, string? queryText, byte[]? digest) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash,
     sample_interval_seconds, delta_execution_count, delta_worker_time, delta_elapsed_time,
     delta_logical_reads, delta_logical_writes, query_text, query_text_digest)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectionTime), ParityServerId, ParityServerName,
            ParityDb, queryHash, 60, deltaExec, 0L, deltaElapsed, 0L, 0L, queryText, digest);

    private static async Task InsertDimTextAsync(NpgsqlConnection connection, CancellationToken ct, byte[] digest, string text) =>
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO query_text_dim (digest, query_text, last_seen) VALUES ($1, $2, $3) ON CONFLICT (digest) DO NOTHING",
            digest, text, DarlingMcpTestData.Naive(DateTime.UtcNow));

    /// <summary>Runs either heatmap SQL text with the same seven bound parameters ($4 database filter NULL,
    /// $5 bucket_minutes 5, $6 limit 500, $7 preview length 120) and returns the cells sorted by
    /// (time_bin, bucket_index) - sorted explicitly rather than trusting each query's own ORDER BY, so the
    /// comparison is over the same SET of cells rather than incidentally over matching physical order.</summary>
    private static async Task<List<(DateTime TimeBin, int BucketIndex, long Count, string Hash, string Text)>> RunHeatmapSqlAsync(
        NpgsqlConnection connection, string sql, int serverId, DateTime start, DateTime end, CancellationToken ct)
    {
        var rows = new List<(DateTime TimeBin, int BucketIndex, long Count, string Hash, string Text)>();
        await using var command = new NpgsqlCommand(sql, connection);
        DarlingMcpReadParameters.AddWindow(command, serverId, start, end);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 5 });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 500 });
        /* #5320: the reader's SQL no longer cuts the text, so it takes no preview-width parameter; the pre-#4233 copy still does. */
        if (sql.Contains("$7", StringComparison.Ordinal))
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 120 });

        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add((
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : Convert.ToInt32(reader.GetValue(1)),
                reader.IsDBNull(2) ? 0 : Convert.ToInt64(reader.GetValue(2)),
                reader.IsDBNull(3) ? "" : reader.GetString(3),
                reader.IsDBNull(4) ? "" : reader.GetString(4)));
        }

        return rows.OrderBy(r => r.TimeBin).ThenBy(r => r.BucketIndex).ToList();
    }

    private static async Task DeleteParityRowsAsync(NpgsqlConnection connection, byte[] dimDigest, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM query_stats WHERE server_id = $1", ParityServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ParityServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_monitored_servers WHERE server_id = $1", ParityServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "WITH stamps AS (DELETE FROM query_text_dim_seen WHERE digest = $1) DELETE FROM query_text_dim WHERE digest = $1", dimDigest);
    }
}
