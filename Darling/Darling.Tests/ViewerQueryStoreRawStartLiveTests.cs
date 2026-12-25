/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Viewer;
using Xunit;
using static Darling.Tests.QueryStoreShortOldWindowLiveTests;

namespace Darling.Tests;

/// <summary>#13010: the Viewer reads with no data-start probe of their own tell their caller where raw starts when raw answers a range it holds only part of.</summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. The test works inside its own ScratchPostgres database. */
[Collection("gap-cache-serial")]
[Trait("Cost", "Slow")]
public sealed class ViewerQueryStoreRawStartLiveTests
{
    /* A comparison row needs Windows, so these reads ask for a database with none. Where raw starts is read without the filter. */
    private static readonly string[] NoRows = ["no-such-database"];

    [Fact]
    public async Task HistoryAndComparison_NameRawsStart_OnlyWhereRawHoldsPartOfTheRange()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);
        await ExecAsync(rig, BrokenRead, null, ct);
        async Task<(DateTime? History, DateTime? Comparison)> StartsAsync(DateTime start)
        {
            (DateTime? history, DateTime? comparison) = (null, null);
            await viewer.GetQueryStoreHistoryAsync(ServerId, "qsA", 3, start, S.AddHours(30), at => history = at, ct);
            await viewer.GetQueryStoreComparisonAsync(ServerId, S.AddDays(5), S.AddDays(5).AddHours(6), start, S.AddHours(30), null, at => comparison = at, ct);
            return (history, comparison);
        }

        /* The seed's oldest interval is 45 days back, so raw reaches the range's start. */
        Assert.Equal((null, null), await StartsAsync(S));

        await DropDaySFromRawAsync(rig, ct);
        var rawStart = S.AddHours(25).AddMinutes(10);
        Assert.Equal((rawStart, rawStart), await StartsAsync(S));
    }

    /// <summary>#13201: the comparison hands over where the baseline's own source starts: the table's coverage, or raw's first row for a server added within
    /// raw's retention, where <c>rawStartsAt</c> asks nothing.</summary>
    [Fact]
    public async Task Comparison_HandsOverWhereTheBaselinesOwnSourceStarts()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);
        await DropDaySFromRawAsync(rig, ct);
        async Task<DateTime?> StartOfAsync(DateTime start, DateTime end)
        {
            Task<DateTime?>? read = null;
            await viewer.GetQueryStoreComparisonAsync(ServerId, S.AddDays(5), S.AddDays(5).AddHours(6), start, end, NoRows, null, ct, started => read = started);
            Assert.NotNull(read);
            return await read;
        }

        await SetCoverageSinceAsync(rig, S.AddHours(10), ct);
        Assert.Equal(S.AddHours(10), await StartOfAsync(S, S.AddHours(30)));

        await WriteAsync(rig, 4, S.AddDays(4).AddHours(2), ct);
        await ExecAsync(rig, "DELETE FROM collect.query_store_stats WHERE collection_time < @at", S.AddDays(4), ct);
        await ExecAsync(rig, BrokenRead, null, ct);
        Assert.Equal(S.AddDays(4).AddHours(2).AddMinutes(10), await StartOfAsync(S.AddDays(3), S.AddDays(4).AddHours(6)));
    }

    /// <summary>#13136: the comparison names raw's start with the one connection it holds, so a full pool does not take the note away.</summary>
    [Fact]
    public async Task Comparison_NamesRawsStart_WithAPoolOfOneConnection()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, timescale: false);
        await using var viewer = new ViewerDataService(OneConnection(rig));
        await ExecAsync(rig, BrokenRead, null, ct);
        await DropDaySFromRawAsync(rig, ct);

        DateTime? rawStart = null;
        var rows = await viewer.GetQueryStoreComparisonAsync(ServerId, S.AddDays(5), S.AddDays(5).AddHours(6), S, S.AddHours(30), NoRows, at => rawStart = at, ct);

        Assert.Equal(S.AddHours(25).AddMinutes(10), rawStart);
        Assert.Empty(rows);
    }

    /// <summary>#13136: a probe for raw's start that ends the connection costs the note only. Raw is read on the connection opened again.</summary>
    [Fact]
    public async Task Comparison_IsAnswered_WhenTheProbeForRawsStartEndsItsConnection()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, timescale: false);
        await using var viewer = new ViewerDataService(OneConnection(rig));
        await ExecAsync(rig, BrokenRead, null, ct);
        await DropDaySFromRawAsync(rig, ct);

        /* Only the probe's statement selects o.t first. Every other read of the view gets the table's rows. */
        await ExecAsync(rig, @"ALTER TABLE collect.query_store_stats SET SCHEMA config;
CREATE VIEW collect.query_store_stats AS
SELECT s.*
FROM config.query_store_stats AS s
WHERE CASE WHEN current_query() LIKE 'SELECT o.t%' THEN pg_terminate_backend(pg_backend_pid()) AND pg_sleep(1)::text = '' ELSE true END", null, ct);

        DateTime? rawStart = null;
        var rows = await viewer.GetQueryStoreComparisonAsync(ServerId, S.AddDays(5), S.AddDays(5).AddHours(6), S, S.AddHours(30), NoRows, at => rawStart = at, ct);

        Assert.Null(rawStart);
        Assert.Empty(rows);
    }
}
