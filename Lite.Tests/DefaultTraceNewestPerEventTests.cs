/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>Lite's Default Trace grid read keeps the newest events of every kind and says which kinds it cut (#13918), while the
/// whole-range read keeps every event. The Viewer's twin is <c>DefaultTraceNewestPerEventLiveTests</c>.</summary>
[Collection("server-time-helper")]
public sealed class DefaultTraceNewestPerEventTests : IClassFixture<SharedDuckDbFixture>
{
    private const int ServerId = 13918;
    private const string Created = "Object:Created";
    private const string Grown = "Data File Auto Grow";

    private readonly DuckDbInitializer _duckDb;

    public DefaultTraceNewestPerEventTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    [Fact]
    public async Task ABusyKindKeepsItsNewestEvents_AndARareOldOneStays()
    {
        var clock = ServerClock.Resolve("Eastern Standard Time", -300);
        var end = new DateTime(2026, 3, 20, 20, 0, 0, DateTimeKind.Unspecified);
        var start = end.AddHours(-24);

        /* The third newest time is shared by two events, one of them stored twice. */
        await SeedAsync(
            clock,
            (1, end.AddHours(-1), Created, "other", "newest", 11),
            (2, end.AddHours(-2), Created, "other", "second", 12),
            (3, end.AddHours(-3), Created, "sales", "third-a", 13),
            (4, end.AddHours(-3), Created, "other", "third-b", 14),
            (5, end.AddHours(-3), Created, "other", "third-b", 14),
            (6, end.AddHours(-5), Created, "sales", "older", 15),
            (7, end.AddHours(-10), Created, "sales", "oldest", 16),
            (8, end.AddHours(-23), Grown, "sales", "growth", 17));
        var service = new LocalDataService(_duckDb);

        var page = await service.GetNewestDefaultTraceEventsAsync(ServerId, 24, start, end, null, clock, newestPerEvent: 3);

        Assert.Equal(["growth", "newest", "second", "third-a", "third-b"], Names(page.Rows));
        Assert.Equal(new DefaultTraceEventCut(Created, end.AddHours(-3), end.AddHours(-10)), Assert.Single(page.Cuts));

        /* Exactly three events of the kind in one database: nothing is left out. */
        var sales = await service.GetNewestDefaultTraceEventsAsync(ServerId, 24, start, end, ["sales"], clock, newestPerEvent: 3);

        Assert.Equal(["growth", "older", "oldest", "third-a"], Names(sales.Rows));
        Assert.Empty(sales.Cuts);

        /* The events after the range's end sit in the pre-filter's extra hour and do not count toward its newest three. */
        var earlier = await service.GetNewestDefaultTraceEventsAsync(ServerId, 24, start, end.AddHours(-4), null, clock, newestPerEvent: 3);

        Assert.Equal(["growth", "older", "oldest"], Names(earlier.Rows));
        Assert.Empty(earlier.Cuts);

        var whole = await service.GetDefaultTraceEventsAsync(ServerId, fromDate: start, toDate: end, serverClock: clock);

        Assert.Equal(["growth", "newest", "older", "oldest", "second", "third-a", "third-b"], Names(whole));
    }

    [Fact]
    public void TheCountLine_NamesTheCutKinds_AndItsTooltipSaysFromWhenTheyAreComplete()
    {
        var since = new DateTime(2026, 3, 20, 17, 0, 0, DateTimeKind.Unspecified);
        static string Time(DateTime t) => t.ToString("HH:mm", System.Globalization.CultureInfo.InvariantCulture);
        DefaultTraceEventCut Cut(string name) => new(name, since, since.AddHours(-7));

        Assert.Equal("", DefaultTraceCountText.For(0, []));
        Assert.Null(DefaultTraceCountText.ToolTip([], Time));

        DefaultTraceEventCut[] one = [Cut(Created)];
        Assert.Contains(Created, DefaultTraceCountText.For(5, one), StringComparison.Ordinal);
        var tip = DefaultTraceCountText.ToolTip(one, Time);
        Assert.Contains(Created, tip, StringComparison.Ordinal);
        Assert.Contains("17:00", tip, StringComparison.Ordinal);

        DefaultTraceEventCut[] many = [Cut(Created), Cut("Object:Deleted"), Cut("Object:Altered"), Cut("ErrorLog")];
        var text = DefaultTraceCountText.For(5, many);
        Assert.Contains("4", text, StringComparison.Ordinal);
        Assert.DoesNotContain(Created, text, StringComparison.Ordinal);
    }

    private static string?[] Names(IEnumerable<DefaultTraceEventRow> rows) =>
        rows.Select(r => r.ObjectName).OrderBy(n => n, StringComparer.Ordinal).ToArray();

    private async Task SeedAsync(ServerClock clock, params (long Id, DateTime Utc, string EventName, string Database, string ObjectName, long Sequence)[] events)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        foreach (var e in events)
        {
            using var command = connection.CreateCommand();
            command.CommandText = @"
INSERT INTO default_trace_events
    (default_trace_event_id, collection_time, server_id, server_name, event_time, event_name, event_class,
     database_name, object_name, event_sequence)
VALUES ($1, $2, $3, 'TestSrv', $4, $5, 46, $6, $7, $8)";
            foreach (var value in new object[] { e.Id, e.Utc, ServerId, clock.ToServerLocal(e.Utc), e.EventName, e.Database, e.ObjectName, e.Sequence })
            {
                command.Parameters.Add(new DuckDBParameter { Value = value });
            }

            await command.ExecuteNonQueryAsync();
        }
    }
}
