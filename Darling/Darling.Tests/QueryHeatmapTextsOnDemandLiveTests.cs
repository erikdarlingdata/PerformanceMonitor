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
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch databases through ScratchPostgres and never touches another test's rows. */

/// <summary>
/// #12018: the web Query Heatmap's first read runs no whole-text lookup. A cell whose preview may be a cut is sent with an empty text and a pending flag, never its
/// preview (#5320: a whole text the statement filter names must not show its first 120 characters), and a cell with a short preview is judged and sent as before. The
/// read without the flag keeps its texts.
/// </summary>
public sealed class QueryHeatmapTextsOnDemandLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live #12018 heat map tests.";
    private const int ServerId = -1201801;
    private const string ServerName = "a12018-textsondemand";
    private const int Bin = 5;
    private const int PreviewLength = 80;
    private const int Bins = 6;

    /// <summary>Hashes whose whole text holds a named value past its first 120 characters: the preview is innocent, the whole statement is not.</summary>
    private static readonly string[] NamedHashes = { "0xOND0002", "0xOND0032" };

    /// <summary>Hashes whose whole text is short: its preview is the whole text.</summary>
    private static readonly string[] ShortHashes = { "0xOND0001", "0xOND0041" };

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

    private static async Task RunAsync(Func<NpgsqlDataSource, DateTime, CancellationToken, Task> body)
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

        /* Bins 0 to Bins - 1 back from the anchor, seven magnitude buckets each, every cell its own hash. A long text holds its hash in the first 120 characters and again
           past them. */
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sample_interval_seconds,
       delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, query_text)
SELECT $1::bigint + row_number() OVER (ORDER BY g.bin, b.b), $2::timestamp - (g.bin * INTERVAL '5 minutes') + INTERVAL '1 minute', $3::int, $4::text, 'Alpha',
       '0xOND' || lpad(g.bin::text, 3, '0') || b.b::text, 60, 5, 100, (2500 * pow(10, b.b))::bigint, 5, 5,
       CASE WHEN '0xOND' || lpad(g.bin::text, 3, '0') || b.b::text = ANY($6::text[]) THEN $8::text
            WHEN '0xOND' || lpad(g.bin::text, 3, '0') || b.b::text = ANY($7::text[]) THEN 'SELECT short ' || '0xOND' || lpad(g.bin::text, 3, '0') || b.b::text
            ELSE rpad('SELECT ' || '0xOND' || lpad(g.bin::text, 3, '0') || b.b::text || ' ', 120, 'x') || ' tail ' || '0xOND' || lpad(g.bin::text, 3, '0') || b.b::text || ' ' || repeat('y', 60) END
FROM generate_series(0, $5::int - 1) AS g(bin) CROSS JOIN generate_series(0, 6) AS b(b)",
            CollectionIdGenerator.Next() + 1_000_000_000L, anchor, ServerId, ServerName, Bins, NamedHashes, ShortHashes, named);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(dataSource, anchor, ct);
    }

    private static async Task<DarlingQueryHeatmapReader.HeatmapRead> ReadAsync(
        NpgsqlDataSource pg, DateTime anchor, bool defer, DarlingQueryHeatmapReader.HeatmapReadHooks? hooks, CancellationToken ct)
    {
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        return await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, anchor.AddHours(-6), anchor.AddMinutes(30), DatabaseFilter.One(null), Bin, 1000, PreviewLength, boundTheRead: false, hooks,
            replyCut: null, ct, deferWholeTexts: defer);
    }

    /// <summary>
    /// The deferred read runs no whole-text statement. A cell whose text is past 120 characters, the named one included, comes back with an empty text and the pending flag,
    /// so no part of its preview or of the named value leaves the read. A cell with a short text is judged and sent as the default read sends it.
    /// </summary>
    [Fact]
    public Task TheDeferredRead_RunsNoLookup_AndSendsNoPreviewForACellThatNeedsOne() => RunAsync(async (pg, anchor, ct) =>
    {
        var lookups = 0;
        var hooks = new DarlingQueryHeatmapReader.HeatmapReadHooks(BeforeLookup: () =>
        {
            lookups++;
            return Task.CompletedTask;
        });
        var deferred = await ReadAsync(pg, anchor, true, hooks, ct);
        var full = await ReadAsync(pg, anchor, false, null, ct);

        Assert.Equal(0, lookups);
        Assert.Equal(0, deferred.Lookups);
        Assert.Equal(1, full.Lookups);
        Assert.Equal(Bins * 7, deferred.Rows.Count);

        var fullByKey = full.Rows.ToDictionary(c => (c.TimeBucket, c.BucketIndex));
        var sawNamed = false;
        var sawShort = false;
        foreach (var cell in deferred.Rows)
        {
            var whole = fullByKey[(cell.TimeBucket, cell.BucketIndex)];
            if (ShortHashes.Contains(cell.TopQueryHash))
            {
                sawShort = true;
                Assert.False(cell.TopQueryTextPending);
                Assert.Equal(whole, cell);
                Assert.StartsWith("SELECT short ", cell.TopQueryText, StringComparison.Ordinal);
                continue;
            }

            Assert.True(cell.TopQueryTextPending, cell.TopQueryHash);
            Assert.Equal("", cell.TopQueryText);
            Assert.False(cell.TopQueryTextTruncated);
            Assert.Equal(whole.TopQueryHash, cell.TopQueryHash);
            Assert.False(whole.TopQueryTextPending);
            sawNamed |= NamedHashes.Contains(cell.TopQueryHash);
        }

        Assert.True(sawNamed && sawShort);
        Assert.DoesNotContain(StatementScrubCanary.UriSecretPartial, JsonSerializer.Serialize(deferred.Rows), StringComparison.Ordinal);
        Assert.DoesNotContain("SELECT 0xOND", JsonSerializer.Serialize(deferred.Rows), StringComparison.Ordinal);
    });

    /// <summary>
    /// The read without the flag keeps its texts: one lookup, every long text cut to the preview length, the named text as the placeholder, and no cell pending.
    /// </summary>
    [Fact]
    public Task TheDefaultRead_KeepsItsTexts_AndNoCellIsPending() => RunAsync(async (pg, anchor, ct) =>
    {
        var full = await ReadAsync(pg, anchor, false, null, ct);

        Assert.Equal(1, full.Lookups);
        Assert.DoesNotContain(full.Rows, c => c.TopQueryTextPending);
        Assert.All(full.Rows, c => Assert.NotEqual("", c.TopQueryText));
        Assert.All(full.Rows.Where(c => NamedHashes.Contains(c.TopQueryHash)), c => Assert.Equal(SensitiveStatements.PlaceholderText, c.TopQueryText));
        Assert.All(full.Rows.Where(c => !NamedHashes.Contains(c.TopQueryHash) && !ShortHashes.Contains(c.TopQueryHash)),
            c => Assert.Equal(PreviewLength, c.TopQueryText.Length));
    });

    /// <summary>
    /// The web read of the tool: with the flag a long-text cell is pending and its text is empty, and the reply names the key. Without the flag the reply has no
    /// <c>top_query_text_pending</c> key and every cell has the text it had before.
    /// </summary>
    [Fact]
    public Task TheTool_NamesThePendingCellsOnlyWhenAsked() => RunAsync(async (pg, anchor, ct) =>
    {
        var asOf = DateTime.SpecifyKind(anchor.AddMinutes(30), DateTimeKind.Utc).ToString("o");

        var onDemand = JsonDocument.Parse(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(
            pg, ServerName, 24, null, DatabaseFilter.One(null), Bin, DarlingMcpQueryHeatmapTools.MaxCellLimit, asOf, false, null, ct, textsOnDemand: true)).RootElement;
        var pending = onDemand.GetProperty("cells").EnumerateArray().Where(c => c.GetProperty("top_query_text_pending").GetBoolean()).ToList();
        Assert.Equal(Bins * 7 - ShortHashes.Length, pending.Count);
        Assert.All(pending, c => Assert.Equal("", c.GetProperty("top_query_text").GetString()));
        Assert.All(pending, c => Assert.StartsWith("0xOND", c.GetProperty("top_query_hash").GetString(), StringComparison.Ordinal));

        var plain = JsonDocument.Parse(await DarlingMcpQueryHeatmapTools.GetQueryHeatmap(
            pg, ServerName, 24, null, DatabaseFilter.One(null), Bin, DarlingMcpQueryHeatmapTools.MaxCellLimit, asOf, false, null, ct)).RootElement;
        var plainCells = plain.GetProperty("cells").EnumerateArray().ToList();
        Assert.Equal(Bins * 7, plainCells.Count);
        Assert.All(plainCells, c => Assert.False(c.TryGetProperty("top_query_text_pending", out _)));
        Assert.All(plainCells, c => Assert.NotEqual("", c.GetProperty("top_query_text").GetString()));
    });
}
