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
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Http;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch store database through ScratchPostgres. */

/// <summary>
/// #10086: the <c>get_store_metrics</c> summary is held to the MCP response budget. The store is seeded to a long window
/// (<see cref="StoreMetricsBudgetSeed"/>), and the answer the tool gives is set beside the same read through the web route, which
/// has no budget and so carries every row: the rows the tool left off are the difference between the two.
/// </summary>
public sealed class StoreMetricsSummaryBudgetLiveTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>
    /// The default summary, the longest window and the longest WAL series: each answer is at most the budget, whole rows are
    /// left off from the end of the section order only, the rows kept are the newest of a series and the leading rows of a list,
    /// and <c>budget_note</c> names the sections that lost rows and no other. The web read of the same call carries every row and
    /// no budget field.
    /// </summary>
    [Theory]
    [InlineData(30, 24)]
    [InlineData(400, 24)]
    [InlineData(30, 168)]
    public async Task TheSummary_FitsTheResponseBudget_OrSaysExactlyWhichSectionsItCut_AgainstDevPostgres(int daysBack, int walHoursBack)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10086 test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var dataSource = await StoreMetricsBudgetSeed.SeededStoreAsync(scratch.ConnectionString, ct);

        var answer = await DarlingMcpStoreMetricsTools.GetStoreMetrics(
            dataSource, days_back: daysBack, wal_hours_back: walHoursBack, cancellationToken: ct);
        var whole = await StoreMetricsBudgetSeed.WebReadAsync(dataSource, $"?days_back={daysBack}&wal_hours_back={walHoursBack}");

        var bytes = Encoding.UTF8.GetByteCount(answer);
        using var document = JsonDocument.Parse(answer);
        var root = document.RootElement;
        var flag = root.TryGetProperty("budget_truncated", out var flagValue) ? flagValue.GetRawText() : "absent";
        Assert.True(bytes <= StoreMetricsBudgetSeed.BudgetBytes,
            $"the days_back {daysBack}, wal_hours_back {walHoursBack} summary is {bytes:N0} bytes, over the {StoreMetricsBudgetSeed.BudgetBytes:N0}-byte response budget, and its budget_truncated is {flag}");
        Assert.Equal("summary", root.GetProperty("view").GetString());

        using var wholeDocument = JsonDocument.Parse(whole);
        var wholeRoot = wholeDocument.RootElement;
        var wholeBytes = Encoding.UTF8.GetByteCount(whole);
        Assert.False(wholeRoot.TryGetProperty("budget_truncated", out _), "the web read carries budget_truncated");
        Assert.False(wholeRoot.TryGetProperty("budget_note", out _), "the web read carries budget_note");
        if (daysBack == 400 || walHoursBack == 168)
        {
            Assert.True(wholeBytes > StoreMetricsBudgetSeed.BudgetBytes,
                $"the seed is too small to test the cut: the whole answer is {wholeBytes:N0} bytes");
        }

        /* Every block and key of the whole answer is on the tool's, in the same order, with the two budget fields after them. */
        Assert.Equal(
            wholeRoot.EnumerateObject().Select(p => p.Name).Concat(new[] { "budget_truncated", "budget_note" }).ToArray(),
            root.EnumerateObject().Select(p => p.Name).ToArray());

        var cut = new List<string>();
        var firstCut = -1;
        for (var i = 0; i < StoreMetricsBudgetSeed.Sections.Length; i++)
        {
            var (name, path, keepsNewest) = StoreMetricsBudgetSeed.Sections[i];
            var all = StoreMetricsBudgetSeed.Rows(wholeRoot, path);
            var kept = StoreMetricsBudgetSeed.Rows(root, path);
            Assert.True(kept.Count <= all.Count, $"{name} has {kept.Count} rows and the whole answer has {all.Count}");
            Assert.Equal((keepsNewest ? all.Skip(all.Count - kept.Count) : all.Take(kept.Count)).ToList(), kept);

            if (kept.Count < all.Count)
            {
                Assert.True(firstCut < 0 || kept.Count == 0,
                    $"{name} keeps {kept.Count} rows while {StoreMetricsBudgetSeed.Sections[Math.Max(firstCut, 0)].Name}, before it in the order, lost rows");
                cut.Add(name);
                firstCut = firstCut < 0 ? i : firstCut;
            }
        }

        /* A list's own count is the count of the rows it carries. */
        Assert.Equal(StoreMetricsBudgetSeed.Rows(root, new[] { "objects" }).Count, root.GetProperty("objects_returned").GetInt32());
        Assert.Equal(
            StoreMetricsBudgetSeed.Rows(root, new[] { "fastest_growing", "objects" }).Count,
            root.GetProperty("fastest_growing").GetProperty("objects_returned").GetInt32());
        Assert.Equal(
            StoreMetricsBudgetSeed.Rows(root, new[] { "background_jobs", "jobs" }).Count,
            root.GetProperty("background_jobs").GetProperty("jobs_returned").GetInt32());

        Assert.Equal(cut.Count > 0, root.GetProperty("budget_truncated").GetBoolean());
        var note = root.GetProperty("budget_note");
        if (cut.Count == 0)
        {
            Assert.Equal(JsonValueKind.Null, note.ValueKind);
        }
        else
        {
            var text = note.GetString()!;
            Assert.StartsWith("TRUNCATED: ", text, StringComparison.Ordinal);
            foreach (var (name, _, _) in StoreMetricsBudgetSeed.Sections)
            {
                var named = text.Contains($" {name}: ", StringComparison.Ordinal);
                Assert.True(named == cut.Contains(name),
                    $"budget_note {(named ? "names" : "does not name")} {name}, and the sections that lost rows are {string.Join(", ", cut)}: {text}");
                Assert.Equal(named, text.Contains($"view \"{name}\"", StringComparison.Ordinal));
            }

            /* Rows go only when the whole answer is over the budget. */
            Assert.True(wholeBytes + 64 > StoreMetricsBudgetSeed.BudgetBytes,
                $"rows were left off ({string.Join(", ", cut)}) an answer of {wholeBytes:N0} bytes, which fits the budget whole");
        }

        if (daysBack == 400)
        {
            Assert.Contains("daily_growth", cut);
        }

        if (walHoursBack == 168)
        {
            Assert.Contains("wal", cut);
        }
    }

    /// <summary>The row sections an exact object's answer carries, in the order the budget cut works from the end of.</summary>
    private static readonly (string Name, string[] Path, bool KeepsNewest)[] ObjectAnswerSections =
    {
        ("query_store_compose", new[] { "query_store_compose", "hours" }, false),
        ("series", new[] { "series" }, true),
        ("build_changes", new[] { "build_changes" }, true),
        ("daily_growth", new[] { "store", "daily_growth" }, true),
        ("wal", new[] { "wal", "points" }, true),
    };

    /// <summary>The row sections an object_kind or partial name list carries, in the order the budget cut works from the end of.</summary>
    private static readonly (string Name, string[] Path, bool KeepsNewest)[] ListAnswerSections =
    {
        ("query_store_compose", new[] { "query_store_compose", "hours" }, false),
        ("objects", new[] { "objects" }, false),
        ("build_changes", new[] { "build_changes" }, true),
        ("daily_growth", new[] { "store", "daily_growth" }, true),
        ("wal", new[] { "wal", "points" }, true),
    };

    /// <summary>
    /// The sections of <paramref name="answer"/> that lost rows against <paramref name="whole"/>, after asserting that each keeps the
    /// newest rows of a series or the leading rows of a list, and that no section keeps a row after an earlier one lost rows.
    /// </summary>
    private static List<string> SectionsThatLostRows(
        JsonElement answer, JsonElement whole, (string Name, string[] Path, bool KeepsNewest)[] sections)
    {
        var cut = new List<string>();
        var firstCut = string.Empty;
        foreach (var (name, path, keepsNewest) in sections)
        {
            var all = StoreMetricsBudgetSeed.Rows(whole, path);
            var kept = StoreMetricsBudgetSeed.Rows(answer, path);
            Assert.True(kept.Count <= all.Count, $"{name} has {kept.Count} rows and the whole answer has {all.Count}");
            Assert.Equal((keepsNewest ? all.Skip(all.Count - kept.Count) : all.Take(kept.Count)).ToList(), kept);
            if (kept.Count < all.Count)
            {
                Assert.True(firstCut.Length == 0 || kept.Count == 0, $"{name} keeps {kept.Count} rows while {firstCut}, before it in the order, lost rows");
                cut.Add(name);
                firstCut = firstCut.Length == 0 ? name : firstCut;
            }
        }

        return cut;
    }

    /// <summary>
    /// An exact object_name answer is held to the budget the way the summary is. At the longest window its daily series alone is
    /// over the budget: the answer keeps the newest points in order, the store's growth and WAL series that ride beside it leave
    /// first, and <c>budget_note</c> says how many days were read, how many fit and the oldest day kept. At the default window the
    /// answer fits whole and says <c>budget_truncated</c> false. The web read of the same call carries every point and no budget field.
    /// </summary>
    [Theory]
    [InlineData(400)]
    [InlineData(30)]
    public async Task TheExactObjectAnswer_FitsTheResponseBudget_AndKeepsTheNewestPoints_AgainstDevPostgres(int daysBack)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10086 test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var dataSource = await StoreMetricsBudgetSeed.SeededStoreAsync(scratch.ConnectionString, ct);

        var answer = await DarlingMcpStoreMetricsTools.GetStoreMetrics(dataSource, days_back: daysBack, object_name: "ht_00", cancellationToken: ct);
        var whole = await StoreMetricsBudgetSeed.WebReadAsync(dataSource, $"?days_back={daysBack}&object_name=ht_00");

        var bytes = Encoding.UTF8.GetByteCount(answer);
        using var document = JsonDocument.Parse(answer);
        var root = document.RootElement;
        var flag = root.TryGetProperty("budget_truncated", out var flagValue) ? flagValue.GetRawText() : "absent";
        Assert.True(bytes <= StoreMetricsBudgetSeed.BudgetBytes,
            $"the days_back {daysBack} object_name ht_00 answer is {bytes:N0} bytes, over the {StoreMetricsBudgetSeed.BudgetBytes:N0}-byte response budget, and its budget_truncated is {flag}");
        Assert.Equal("object", root.GetProperty("view").GetString());

        using var wholeDocument = JsonDocument.Parse(whole);
        var wholeRoot = wholeDocument.RootElement;
        Assert.False(wholeRoot.TryGetProperty("budget_truncated", out _), "the web read carries budget_truncated");
        Assert.False(wholeRoot.TryGetProperty("budget_note", out _), "the web read carries budget_note");
        var all = StoreMetricsBudgetSeed.Rows(wholeRoot, new[] { "series" });
        Assert.True(all.Count >= daysBack - 1, $"the web read of {daysBack} days carries {all.Count} points");
        Assert.Equal(
            wholeRoot.EnumerateObject().Select(p => p.Name).Concat(new[] { "budget_truncated", "budget_note" }).ToArray(),
            root.EnumerateObject().Select(p => p.Name).ToArray());

        var cut = SectionsThatLostRows(root, wholeRoot, ObjectAnswerSections);
        var kept = StoreMetricsBudgetSeed.Rows(root, new[] { "series" });
        var days = kept.Select(point => JsonDocument.Parse(point).RootElement.GetProperty("day").GetString()!).ToList();
        Assert.Equal(days.OrderBy(day => day, StringComparer.Ordinal).ToList(), days);
        Assert.Equal(cut.Count > 0, root.GetProperty("budget_truncated").GetBoolean());

        if (daysBack == 400)
        {
            Assert.Contains("series", cut);
            Assert.NotEmpty(kept);
            Assert.Empty(StoreMetricsBudgetSeed.Rows(root, new[] { "store", "daily_growth" }));
            Assert.Empty(StoreMetricsBudgetSeed.Rows(root, new[] { "wal", "points" }));
            var note = root.GetProperty("budget_note").GetString()!;
            Assert.StartsWith("TRUNCATED: the answer is over the 32,768-byte response budget", note, StringComparison.Ordinal);
            Assert.Contains($"series: {all.Count:#,0} daily points were read and {kept.Count:#,0} fit, the oldest day kept is {days[0]}", note, StringComparison.Ordinal);
            Assert.Contains("a smaller days_back", note, StringComparison.Ordinal);
        }
        else
        {
            Assert.Empty(cut);
            Assert.Equal(all, kept);
            Assert.Equal(JsonValueKind.Null, root.GetProperty("budget_note").ValueKind);
        }
    }

    /// <summary>
    /// An object_kind list at the largest limit the tool accepts is held to the budget: a kind with many rows keeps its leading rows,
    /// with its own match and returned counts, and a kind that fits comes back whole with <c>budget_truncated</c> false. The web read
    /// of the same call carries every row and no budget field.
    /// </summary>
    [Theory]
    [InlineData("hypertable", true)]
    [InlineData("background_job", true)]
    [InlineData("dimension", false)]
    public async Task TheObjectKindList_AtTheLargestLimit_FitsTheResponseBudget_AndKeepsTheLeadingRows_AgainstDevPostgres(string objectKind, bool overTheBudget)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10086 test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var dataSource = await StoreMetricsBudgetSeed.SeededStoreAsync(scratch.ConnectionString, ct);

        var answer = await DarlingMcpStoreMetricsTools.GetStoreMetrics(dataSource, object_kind: objectKind, limit: 1000, cancellationToken: ct);
        var whole = await StoreMetricsBudgetSeed.WebReadAsync(dataSource, $"?object_kind={objectKind}&limit=1000");

        var bytes = Encoding.UTF8.GetByteCount(answer);
        using var document = JsonDocument.Parse(answer);
        var root = document.RootElement;
        var flag = root.TryGetProperty("budget_truncated", out var flagValue) ? flagValue.GetRawText() : "absent";
        Assert.True(bytes <= StoreMetricsBudgetSeed.BudgetBytes,
            $"the object_kind {objectKind} list at limit 1000 is {bytes:N0} bytes, over the {StoreMetricsBudgetSeed.BudgetBytes:N0}-byte response budget, and its budget_truncated is {flag}");
        Assert.Equal("list", root.GetProperty("view").GetString());

        using var wholeDocument = JsonDocument.Parse(whole);
        var wholeRoot = wholeDocument.RootElement;
        Assert.False(wholeRoot.TryGetProperty("budget_truncated", out _), "the web read carries budget_truncated");
        Assert.False(wholeRoot.TryGetProperty("budget_note", out _), "the web read carries budget_note");
        var wholeBytes = Encoding.UTF8.GetByteCount(whole);
        Assert.Equal(overTheBudget, wholeBytes > StoreMetricsBudgetSeed.BudgetBytes);

        var cut = SectionsThatLostRows(root, wholeRoot, ListAnswerSections);
        var kept = StoreMetricsBudgetSeed.Rows(root, new[] { "objects" });
        var all = StoreMetricsBudgetSeed.Rows(wholeRoot, new[] { "objects" });
        Assert.Equal(cut.Count > 0, root.GetProperty("budget_truncated").GetBoolean());
        Assert.Equal(kept.Count, root.GetProperty("objects_returned").GetInt32());
        Assert.Equal(wholeRoot.GetProperty("objects_matched").GetInt32(), root.GetProperty("objects_matched").GetInt32());

        if (overTheBudget)
        {
            Assert.Contains("objects", cut);
            Assert.NotEmpty(kept);
            Assert.True(root.GetProperty("truncated").GetBoolean());
            var note = root.GetProperty("budget_note").GetString()!;
            Assert.Contains($" objects: {all.Count - kept.Count:#,0} of {all.Count:#,0} objects left out", note, StringComparison.Ordinal);
            Assert.Contains("ask for fewer with limit", note, StringComparison.Ordinal);
        }
        else
        {
            Assert.Empty(cut);
            Assert.Equal(all, kept);
            Assert.False(root.GetProperty("truncated").GetBoolean());
            Assert.Equal(JsonValueKind.Null, root.GetProperty("budget_note").ValueKind);
        }
    }

    /// <summary>
    /// #12408: a store with 60 build changes answers the default summary with the newest ten, the total of 60 and the call for the rest,
    /// and the room the other 50 took goes to the daily growth and WAL points a summary of the same store without them keeps. The web
    /// read carries every change, and <c>view</c> build_changes returns the whole list.
    /// </summary>
    [Fact]
    public async Task TheSummary_ListsTheNewestTenBuildChanges_WithTheTotal_AndKeepsTheGrowthPoints_AgainstDevPostgres()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #12408 test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        const int daysBack = 14;
        const int walHoursBack = 24;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var dataSource = await StoreMetricsBudgetSeed.SeededStoreAsync(scratch.ConnectionString, ct);

        using var baseline = JsonDocument.Parse(await DarlingMcpStoreMetricsTools.GetStoreMetrics(
            dataSource, days_back: daysBack, limit: 1, wal_hours_back: walHoursBack, cancellationToken: ct));
        Assert.False(baseline.RootElement.GetProperty("budget_truncated").GetBoolean(),
            "the seed's summary must fit the budget on its own, or the test cannot tell what the build changes cost");
        var growth = StoreMetricsBudgetSeed.Rows(baseline.RootElement, new[] { "store", "daily_growth" });
        var wal = StoreMetricsBudgetSeed.Rows(baseline.RootElement, new[] { "wal", "points" });
        Assert.NotEmpty(growth);
        Assert.NotEmpty(wal);

        /* One host, a new build every five hours for 61 starts: the first sets the build and each of the other 60 is a change. */
        var now = DateTime.SpecifyKind(ServiceStartHistory.Naive(DateTime.UtcNow), DateTimeKind.Utc);
        for (var i = 0; i < 61; i++)
        {
            var at = now.AddHours(-(5 * (61 - i)));
            await ServiceStartHistory.UpsertStartAsync(
                dataSource,
                new ServiceStartRow(Guid.NewGuid(), "svc-a", $"3.{i:D2}.0", "abc1234", at, 303, 303, at.AddSeconds(20), null, at.AddMinutes(5), 0, 0, [], [], 0, 0, null, null),
                ct);
        }

        var answer = await DarlingMcpStoreMetricsTools.GetStoreMetrics(
            dataSource, days_back: daysBack, limit: 1, wal_hours_back: walHoursBack, cancellationToken: ct);
        var web = await StoreMetricsBudgetSeed.WebReadAsync(dataSource, $"?days_back={daysBack}&limit=1&wal_hours_back={walHoursBack}");
        var alone = await DarlingMcpStoreMetricsTools.GetStoreMetrics(
            dataSource, days_back: daysBack, limit: 1, wal_hours_back: walHoursBack, view: "build_changes", cancellationToken: ct);

        Assert.True(Encoding.UTF8.GetByteCount(answer) <= StoreMetricsBudgetSeed.BudgetBytes);
        using var document = JsonDocument.Parse(answer);
        var root = document.RootElement;
        using var webDocument = JsonDocument.Parse(web);
        var everyChange = StoreMetricsBudgetSeed.Rows(webDocument.RootElement, new[] { "build_changes" });
        Assert.Equal(60, everyChange.Count);
        Assert.Equal(60, webDocument.RootElement.GetProperty("build_changes_total").GetInt32());
        Assert.Equal(JsonValueKind.Null, webDocument.RootElement.GetProperty("build_changes_note").ValueKind);

        var listed = StoreMetricsBudgetSeed.Rows(root, new[] { "build_changes" });
        Assert.Equal(everyChange.Skip(50).ToList(), listed);
        Assert.Equal(60, root.GetProperty("build_changes_total").GetInt32());
        var note = root.GetProperty("build_changes_note").GetString()!;
        Assert.Contains("newest 10 of the 60", note, StringComparison.Ordinal);
        Assert.Contains("view \"build_changes\" returns the whole list", note, StringComparison.Ordinal);

        Assert.False(root.GetProperty("budget_truncated").GetBoolean(), $"the summary left rows off: {root.GetProperty("budget_note").GetString()}");
        Assert.Equal(growth, StoreMetricsBudgetSeed.Rows(root, new[] { "store", "daily_growth" }));
        Assert.Equal(wal, StoreMetricsBudgetSeed.Rows(root, new[] { "wal", "points" }));

        using var aloneDocument = JsonDocument.Parse(alone);
        Assert.Equal(everyChange, StoreMetricsBudgetSeed.Rows(aloneDocument.RootElement, new[] { "build_changes" }));
        Assert.Equal(60, aloneDocument.RootElement.GetProperty("build_changes_total").GetInt32());
    }
}

/// <summary>
/// The store the #10086 tests read: a migrated and tuned scratch store with 400 days of self-metrics rows for 248 objects
/// (72 hypertables, 25 continuous aggregates, two dimensions, one table, both catch-alls and 146 background jobs) beside the
/// store, job_history, checkpointer and WAL rows, every timestamp counted back from now.
///
/// <para>A hypertable, aggregate and catch-all row has two forms a day, the exact size and an estimate six hours before it, and
/// ten hypertables carry one more estimate newer than their newest exact size, so both arms of the estimate pairing are in the
/// seed. Three hypertables do not span the window: <c>ht_arrived</c> has its first row 99 days back, <c>ht_retired</c> its last
/// row 49 days back, and <c>ht_one_day</c> one day of rows. The WAL row is hourly for 200 hours.</para>
/// </summary>
internal static class StoreMetricsBudgetSeed
{
    /// <summary>The MCP response budget, spelled out so the test does not read the constant it checks the tool against.</summary>
    internal const int BudgetBytes = 32_768;

    internal const int SeededDays = 400;

    internal const int WalHours = 200;

    private const long Mib = 1L << 20;

    /// <summary>
    /// The summary's row sections in the order the budget cuts from the end of, each with the path to its rows and whether the
    /// rows kept are the newest (a series, oldest first) or the leading ones (a ranked list).
    /// </summary>
    internal static readonly (string Name, string[] Path, bool KeepsNewest)[] Sections =
    {
        ("query_store_compose", new[] { "query_store_compose", "hours" }, false),
        ("background_jobs", new[] { "background_jobs", "jobs" }, false),
        ("fastest_growing", new[] { "fastest_growing", "objects" }, false),
        ("objects", new[] { "objects" }, false),
        ("build_changes", new[] { "build_changes" }, true),
        ("daily_growth", new[] { "store", "daily_growth" }, true),
        ("wal", new[] { "wal", "points" }, true),
    };

    /// <summary>The rows at <paramref name="path"/>, each as compact JSON, or none when the path leads to no array.</summary>
    internal static List<string> Rows(JsonElement root, string[] path)
    {
        var node = root;
        foreach (var key in path)
        {
            if (node.ValueKind != JsonValueKind.Object || !node.TryGetProperty(key, out var next))
            {
                return new List<string>();
            }

            node = next;
        }

        return node.ValueKind == JsonValueKind.Array
            ? node.EnumerateArray().Select(row => JsonSerializer.Serialize(row)).ToList()
            : new List<string>();
    }

    /// <summary>One read through the web route's own binding, which passes no response budget.</summary>
    internal static async Task<string> WebReadAsync(NpgsqlDataSource dataSource, string query)
    {
        var context = new DefaultHttpContext();
        context.Request.QueryString = new QueryString(query);
        return await DarlingWebEndpoints.BuildReadDispatch()["get_store_metrics"](context, dataSource, null!);
    }

    internal static async Task<NpgsqlDataSource> SeededStoreAsync(string connectionString, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await PgTableTuning.ApplyAsync(connection, logger: null, ct);

        await using var seed = new NpgsqlCommand(SeedSql, connection)
        {
            CommandTimeout = 300,
        };
        await seed.ExecuteNonQueryAsync(ct);
        return NpgsqlDataSource.Create(connectionString);
    }

    private static readonly string SeedSql = $@"
CREATE TEMP TABLE seed_objects
(
    object_kind text NOT NULL,
    object_name text NOT NULL,
    base_bytes bigint,
    bytes_per_day bigint,
    last_run_ms bigint,
    first_day integer NOT NULL,
    last_day integer NOT NULL,
    two_forms boolean NOT NULL
);

INSERT INTO seed_objects
SELECT '{StoreSelfMetrics.HypertableObjectKind}', 'ht_' || lpad(i::text, 2, '0'), (i + 1) * 100 * {Mib}::bigint, (i + 1) * {Mib}::bigint, NULL::bigint, 0, {SeededDays - 1}, true
FROM generate_series(0, 68) AS i
UNION ALL SELECT '{StoreSelfMetrics.HypertableObjectKind}', 'ht_arrived', 300 * {Mib}::bigint, 3 * {Mib}::bigint, NULL, 300, {SeededDays - 1}, true
UNION ALL SELECT '{StoreSelfMetrics.HypertableObjectKind}', 'ht_retired', 400 * {Mib}::bigint, 4 * {Mib}::bigint, NULL, 0, 350, true
UNION ALL SELECT '{StoreSelfMetrics.HypertableObjectKind}', 'ht_one_day', 500 * {Mib}::bigint, 0, NULL, 200, 200, true
UNION ALL
SELECT '{StoreSelfMetrics.ContinuousAggregateObjectKind}', 'cagg_' || lpad(i::text, 2, '0'), (i + 1) * 50 * {Mib}::bigint, {Mib}::bigint / 2, NULL, 0, {SeededDays - 1}, true
FROM generate_series(0, 24) AS i
UNION ALL SELECT '{StoreSelfMetrics.DimensionObjectKind}', 'collect.seed_plan_dim', 40 * 1024 * {Mib}::bigint, 50 * {Mib}::bigint, NULL, 0, {SeededDays - 1}, false
UNION ALL SELECT '{StoreSelfMetrics.DimensionObjectKind}', 'collect.seed_text_dim', 2 * 1024 * {Mib}::bigint, 5 * {Mib}::bigint, NULL, 0, {SeededDays - 1}, false
UNION ALL SELECT '{StoreSelfMetrics.TableObjectKind}', 'collect.seed_plan_map', 300 * {Mib}::bigint, {Mib}::bigint, NULL, 0, {SeededDays - 1}, false
UNION ALL SELECT '{StoreSelfMetrics.OtherObjectKind}', '{StoreSelfMetrics.OtherObjectName}', 3 * 1024 * {Mib}::bigint, 2 * {Mib}::bigint, NULL, 0, {SeededDays - 1}, true
UNION ALL SELECT '{StoreSelfMetrics.SystemObjectKind}', '{StoreSelfMetrics.SystemObjectName}', 2 * 1024 * {Mib}::bigint, 0, NULL, 0, {SeededDays - 1}, true
UNION ALL
SELECT '{StoreSelfMetrics.BackgroundJobObjectKind}', 'policy_job_' || lpad(i::text, 3, '0') || ' [' || (1000 + i) || ']', NULL, NULL, 1000 + i, 0, {SeededDays - 1}, false
FROM generate_series(0, 145) AS i;

INSERT INTO collect.store_metrics
    (metric_time, object_name, object_kind, total_bytes, last_run_duration_ms, schedule_interval_ms, total_runs, total_failures, toast_bytes, size_estimated)
SELECT
    (now() AT TIME ZONE 'UTC') - interval '5 minutes' - make_interval(days => {SeededDays - 1} - d.d, hours => f.hours_before),
    o.object_name,
    o.object_kind,
    o.base_bytes + d.d * o.bytes_per_day - f.short_bytes,
    o.last_run_ms,
    CASE WHEN o.last_run_ms IS NOT NULL THEN 3600000 END,
    CASE WHEN o.last_run_ms IS NOT NULL THEN 24 * d.d END,
    CASE WHEN o.last_run_ms IS NOT NULL THEN d.d / 100 END,
    CASE WHEN o.object_kind = '{StoreSelfMetrics.DimensionObjectKind}' THEN (o.base_bytes + d.d * o.bytes_per_day) * 9 / 10 END,
    CASE WHEN o.two_forms THEN f.estimated END
FROM generate_series(0, {SeededDays - 1}) AS d(d)
CROSS JOIN seed_objects AS o
CROSS JOIN (VALUES (0, false, 0), (6, true, 4096)) AS f(hours_before, estimated, short_bytes)
WHERE d.d BETWEEN o.first_day AND o.last_day
AND   (o.two_forms OR f.hours_before = 0);

INSERT INTO collect.store_metrics (metric_time, object_name, object_kind, total_bytes, size_estimated)
SELECT
    (now() AT TIME ZONE 'UTC') - interval '3 minutes',
    o.object_name,
    o.object_kind,
    o.base_bytes + {SeededDays - 1} * o.bytes_per_day - 8192,
    true
FROM seed_objects AS o
WHERE o.object_name BETWEEN 'ht_00' AND 'ht_09';

INSERT INTO collect.store_metrics (metric_time, object_name, object_kind, total_bytes, enabled_server_count)
SELECT
    (now() AT TIME ZONE 'UTC') - interval '5 minutes' - make_interval(days => {SeededDays - 1} - d.d),
    'darling',
    '{StoreSelfMetrics.StoreObjectKind}',
    sum(o.base_bytes + d.d * o.bytes_per_day),
    43
FROM generate_series(0, {SeededDays - 1}) AS d(d)
CROSS JOIN seed_objects AS o
WHERE o.base_bytes IS NOT NULL
AND   d.d BETWEEN o.first_day AND o.last_day
GROUP BY d.d;

INSERT INTO collect.store_metrics (metric_time, object_name, object_kind, row_count, schedule_interval_ms, total_runs, last_run_duration_ms)
VALUES ((now() AT TIME ZONE 'UTC') - interval '5 minutes', 'darling', '{StoreSelfMetrics.JobHistoryObjectKind}', 48, 86400000, 110, 780000);

INSERT INTO collect.store_metrics (metric_time, object_name, object_kind, checkpoint_write_ms, checkpoint_sync_ms, checkpoints_requested)
VALUES ((now() AT TIME ZONE 'UTC') - interval '65 minutes', '{StoreSelfMetrics.CheckpointerObjectName}', '{StoreSelfMetrics.CheckpointerObjectKind}', 1000, 2000, 3),
       ((now() AT TIME ZONE 'UTC') - interval '5 minutes', '{StoreSelfMetrics.CheckpointerObjectName}', '{StoreSelfMetrics.CheckpointerObjectKind}', 1500, 2600, 3);

INSERT INTO collect.store_metrics
    (metric_time, object_name, object_kind, wal_records, wal_fpi, wal_bytes, wal_buffers_full, wal_write_count, wal_sync_count,
     wal_write_ms, wal_sync_ms, wal_stats_reset, wal_dir_bytes, wal_dir_files)
SELECT
    (now() AT TIME ZONE 'UTC') - interval '5 minutes' - make_interval(hours => {WalHours - 1} - h.h),
    '{StoreWalFigures.WalObjectName}',
    '{StoreWalFigures.WalObjectKind}',
    1000000::bigint * (h.h + 1),
    20000::bigint * (h.h + 1),
    5000000000::bigint * (h.h + 1),
    10::bigint * (h.h + 1),
    300000::bigint * (h.h + 1),
    200000::bigint * (h.h + 1),
    40000::bigint * (h.h + 1),
    90000::bigint * (h.h + 1),
    (now() AT TIME ZONE 'UTC') - interval '300 days',
    1073741824,
    64
FROM generate_series(0, {WalHours - 1}) AS h(h);

ANALYZE collect.store_metrics;";
}
