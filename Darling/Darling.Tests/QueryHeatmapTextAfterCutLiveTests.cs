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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch databases through ScratchPostgres and never touches another test's rows. */

/// <summary>
/// #11967: get_query_heatmap cuts the reply to the cells that fit its budget, and the whole-text lookup of a cell with a 120-character preview runs only for the
/// cells that cut keeps. The reply is the one a read of every text gives: the same cells, the same texts, and a named whole text behind an innocent preview is the
/// placeholder, never the preview.
/// </summary>
public sealed class QueryHeatmapTextAfterCutLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live #11967 heat map tests.";
    private const int ServerId = -1196701;
    private const string ServerName = "a11967-textaftercut";
    private const int Bin = 5;
    private const int PreviewLength = 80;
    private const int Bins = 12;

    /// <summary>Hashes (bin 0 is the newest) whose whole text holds a named value past its first 120 characters: the preview is innocent, the whole statement is not.</summary>
    private static readonly string[] NamedHashes = { "0xCUT0003", "0xCUT0023", "0xCUT0053" };

    private static DateTime Anchor()
    {
        var now = LiveClock.Now();
        var real = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        if (real < now)
        {
            now = real;
        }

        return new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified).AddHours(-3);
    }

    private static async Task RunAsync(int bins, Func<NpgsqlDataSource, DateTime, CancellationToken, Task> body)
    {
        var ct = TestContext.Current.CancellationToken;
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        var anchor = Anchor();
        var named = StatementScrubCanary.UriStatement(140);
        Assert.Equal(named[..120], SensitiveStatements.Text(named[..120]));
        Assert.Equal(SensitiveStatements.PlaceholderText, SensitiveStatements.Text(named));

        /* Bins 0 to bins - 1 back from the anchor, seven magnitude buckets each, every cell its own hash with its own 200-character text. The text holds the hash in its first 120
           characters and again past them, so no two cells share a preview or a whole text. */
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sample_interval_seconds,
       delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, query_text)
SELECT $1::bigint + row_number() OVER (ORDER BY g.bin, b.b), $2::timestamp - (g.bin * INTERVAL '5 minutes') + INTERVAL '1 minute', $3::int, $4::text, 'Alpha',
       '0xCUT' || lpad(g.bin::text, 3, '0') || b.b::text, 60, 5, 100, (2500 * pow(10, b.b))::bigint, 5, 5,
       CASE WHEN '0xCUT' || lpad(g.bin::text, 3, '0') || b.b::text = ANY($6::text[]) THEN $7::text
            ELSE rpad('SELECT ' || '0xCUT' || lpad(g.bin::text, 3, '0') || b.b::text || ' ', 120, 'x') || ' tail ' || '0xCUT' || lpad(g.bin::text, 3, '0') || b.b::text || ' ' || repeat('y', 60) END
FROM generate_series(0, $5::int - 1) AS g(bin) CROSS JOIN generate_series(0, 6) AS b(b)",
            CollectionIdGenerator.Next() + 1_000_000_000L, anchor, ServerId, ServerName, bins, NamedHashes, named);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(dataSource, anchor, ct);
    }

    private static async Task<DarlingQueryHeatmapReader.HeatmapRead> ReadAsync(
        NpgsqlDataSource pg, DateTime anchor, DarlingQueryHeatmapReader.HeatmapReplyCut? cut, DarlingQueryHeatmapReader.HeatmapReadHooks? hooks, CancellationToken ct)
    {
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        return await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, anchor.AddHours(-6), anchor.AddMinutes(30), DatabaseFilter.One(null), Bin, 1000, PreviewLength, boundTheRead: false, hooks, cut, ct);
    }

    /// <summary>A reply cut that depends on the text: the newest whole bins whose serialized cells fit <paramref name="budgetBytes"/>, as the tool's cut does.</summary>
    private static DarlingQueryHeatmapReader.HeatmapReplyCut CutOf(int budgetBytes) => cells =>
    {
        var ordered = cells.OrderBy(c => c.TimeBucket).ThenBy(c => c.BucketIndex).ToList();
        return McpResponseBudget.CapBinnedGridKept(
            ordered, c => c.TimeBucket,
            shown => JsonSerializer.Serialize(new { cells = shown.Select(c => new { c.TimeBucket, c.BucketIndex, c.TopQueryHash, c.TopQueryText, c.TopQueryTextTruncated }) }),
            1, budgetBytes).Kept;
    };

    private static HashSet<(DateTime, int)> KeysOf(IEnumerable<DarlingQueryHeatmapReader.HeatmapCellRow> cells) => cells.Select(c => (c.TimeBucket, c.BucketIndex)).ToHashSet();

    /// <summary>
    /// The lookup of the text runs for the cells the cut keeps, not the 84 the read answered, and the kept cells are the ones a read of every text keeps, with the texts
    /// of that read, over budgets that land the cut on each bin of the grid.
    /// </summary>
    [Fact]
    public Task TheLookup_CompletesOnlyTheCellsTheCutKeeps_AndTheReplyIsTheOneOfAFullRead() => RunAsync(Bins, async (pg, anchor, ct) =>
    {
        var full = await ReadAsync(pg, anchor, null, null, ct);
        Assert.Equal(Bins * 7, full.Rows.Count);
        Assert.Equal(1, full.Lookups);

        var anyCut = false;
        for (var budget = 1500; budget <= 16_000; budget += 700)
        {
            var cut = CutOf(budget);
            var wanted = KeysOf(cut(full.Rows));
            var counts = new List<int>();
            var read = await ReadAsync(pg, anchor, cut, new DarlingQueryHeatmapReader.HeatmapReadHooks(BeforeLookupCells: n =>
            {
                counts.Add(n);
                return Task.CompletedTask;
            }), ct);

            Assert.Equal(full.Rows.Count, read.Rows.Count);
            var kept = cut(read.Rows).ToList();
            Assert.Equal(wanted, KeysOf(kept));
            var fullByKey = full.Rows.ToDictionary(c => (c.TimeBucket, c.BucketIndex));
            Assert.All(kept, cell => Assert.Equal(fullByKey[(cell.TimeBucket, cell.BucketIndex)], cell));

            /* One statement, for the kept cells and no others. */
            Assert.Equal(new[] { kept.Count }, counts);
            Assert.Equal(1, read.Lookups);
            anyCut |= kept.Count < full.Rows.Count;
        }

        Assert.True(anyCut, "the budgets must cut the grid for the test to mean anything");
    });

    /// <summary>
    /// A whole text that names a value, behind a preview that does not, shows as the placeholder in every cell the cut keeps, whatever bin the budget lands on, and no part of
    /// the value is in any cell the cut keeps.
    /// </summary>
    [Fact]
    public Task AWholeTextThatIsNamed_BehindAnInnocentPreview_IsThePlaceholder_InEveryKeptCell() => RunAsync(Bins, async (pg, anchor, ct) =>
    {
        var sawNamed = false;
        for (var budget = 1500; budget <= 16_000; budget += 700)
        {
            var cut = CutOf(budget);
            var read = await ReadAsync(pg, anchor, cut, null, ct);
            foreach (var cell in cut(read.Rows))
            {
                Assert.DoesNotContain(StatementScrubCanary.UriSecretPartial, cell.TopQueryText, StringComparison.Ordinal);
                if (NamedHashes.Contains(cell.TopQueryHash))
                {
                    sawNamed = true;
                    Assert.Equal(SensitiveStatements.PlaceholderText, cell.TopQueryText);
                    Assert.False(cell.TopQueryTextTruncated);
                }
            }
        }

        Assert.True(sawNamed, "a budget must keep a named cell for the test to mean anything");
    });

    /// <summary>
    /// The tool's own cut, end to end: a reply over the budget keeps the newest whole bins that fit, each kept cell carries the text of a full read, and the named
    /// whole text is the placeholder.
    /// </summary>
    [Fact]
    public Task TheTool_CutsToTheBudget_AndEachKeptCellCarriesTheTextOfAFullRead() => RunAsync(60, async (pg, anchor, ct) =>
    {
        var full = await ReadAsync(pg, anchor, null, null, ct);
        var fullByKey = full.Rows.ToDictionary(c => (c.TimeBucket, c.BucketIndex));

        var json = await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(
            pg, ServerName, 24, null, DatabaseFilter.One(null), Bin, DarlingMcpQueryHeatmapTools.MaxCellLimit,
            DateTime.SpecifyKind(anchor.AddMinutes(30), DateTimeKind.Utc).ToString("o"), false, null, true, ct, fitBudget: true);
        var root = JsonDocument.Parse(json).RootElement;
        Assert.True(root.GetProperty("budget_truncated").GetBoolean());
        Assert.True(System.Text.Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes);

        var cells = root.GetProperty("cells").EnumerateArray().ToList();
        Assert.True(cells.Count > 0 && cells.Count < 420);
        foreach (var cell in cells)
        {
            var time = DateTime.Parse(cell.GetProperty("time_bucket").GetString()!, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.RoundtripKind);
            var expected = fullByKey[(DateTime.SpecifyKind(time, DateTimeKind.Unspecified), cell.GetProperty("bucket_index").GetInt32())];
            Assert.Equal(expected.TopQueryText, cell.GetProperty("top_query_text").GetString());
            Assert.Equal(expected.TopQueryTextTruncated, cell.GetProperty("top_query_text_truncated").GetBoolean());
        }

        Assert.Contains(cells, c => NamedHashes.Contains(c.GetProperty("top_query_hash").GetString()!));
        Assert.DoesNotContain(StatementScrubCanary.UriSecretPartial, json, StringComparison.Ordinal);
    });

    [Fact]
    public Task TmpDiag() => RunAsync(0, async (pg, anchor, ct) =>
    {
        var json = await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(
            pg, ServerName, 24, null, DatabaseFilter.One(null), Bin, 100, null, false, null, true, ct, fitBudget: true);
        Assert.Fail(json.Length > 700 ? json[..700] : json);
    });
}
