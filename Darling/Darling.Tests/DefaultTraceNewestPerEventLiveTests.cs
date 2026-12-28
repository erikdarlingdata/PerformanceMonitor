/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. The test reaches DARLING_TEST_PG only to CREATE and DROP
   its own database through ScratchPostgres, then works entirely inside it. */
/// <summary>The Viewer's Default Trace read keeps the newest events of every kind and says which kinds it cut (#13918).
/// Lite's twin is <c>DefaultTraceNewestPerEventTests</c>.</summary>
public sealed class DefaultTraceNewestPerEventLiveTests
{
    private const int ServerId = -139181;
    private const int ClockOffsetMinutes = -300;
    private const string Created = "Object:Created";
    private const string Grown = "Data File Auto Grow";

    [Fact]
    public async Task ABusyKindKeepsItsNewestEvents_AndARareOldOneStays_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live Default Trace cut test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        var end = LiveClock.NowNotAfterReal();
        var start = end.AddHours(-24);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await EventGridSeed.AddServerAsync(connection, ServerId, "trace-cut", end.AddDays(-2), "default_trace_events", end, ClockOffsetMinutes, ct);

            /* The third newest time is shared by two events, one of them stored twice. */
            await InsertAsync(connection, 1, end.AddHours(-1), Created, "other", "newest", 11, ct);
            await InsertAsync(connection, 2, end.AddHours(-2), Created, "other", "second", 12, ct);
            await InsertAsync(connection, 3, end.AddHours(-3), Created, "sales", "third-a", 13, ct);
            await InsertAsync(connection, 4, end.AddHours(-3), Created, "other", "third-b", 14, ct);
            await InsertAsync(connection, 5, end.AddHours(-3), Created, "other", "third-b", 14, ct);
            await InsertAsync(connection, 6, end.AddHours(-5), Created, "sales", "older", 15, ct);
            await InsertAsync(connection, 7, end.AddHours(-10), Created, "sales", "oldest", 16, ct);
            await InsertAsync(connection, 8, end.AddHours(-23), Grown, "sales", "growth", 17, ct);
        }

        var page = await viewer.GetDefaultTraceEventsAsync(ServerId, start, end, newestPerEvent: 3, cancellationToken: ct);

        Assert.Equal(["growth", "newest", "second", "third-a", "third-b"], Names(page));
        Assert.Equal(new DefaultTraceEventCut(Created, end.AddHours(-3), end.AddHours(-10)), Assert.Single(page.Cuts));

        /* Exactly three events of the kind in one database: nothing is left out. */
        var sales = await viewer.GetDefaultTraceEventsAsync(ServerId, start, end, ["sales"], newestPerEvent: 3, cancellationToken: ct);

        Assert.Equal(["growth", "older", "oldest", "third-a"], Names(sales));
        Assert.Empty(sales.Cuts);

        /* The events after the range's end sit in the pre-filter's extra hour and do not count toward its newest three. */
        var earlier = await viewer.GetDefaultTraceEventsAsync(ServerId, start, end.AddHours(-4), newestPerEvent: 3, cancellationToken: ct);

        Assert.Equal(["growth", "older", "oldest"], Names(earlier));
        Assert.Empty(earlier.Cuts);

        /* The newest stored offset is winter's, the range is in summer: an event half an hour before the range is not in it. */
        var summer = new DateTime(2026, 7, 1, 12, 0, 0);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE collect.server_properties SET time_zone_id = 'Eastern Standard Time' WHERE server_id = $1", ServerId);
            for (var i = 0; i < 4; i++)
                await InsertAsync(connection, 20 + i, summer.AddMinutes((60 * i) - 30), Created, "other", "summer-" + i, 20 + i, ct, -240);
        }

        var whole = await viewer.GetDefaultTraceEventsAsync(ServerId, summer, summer.AddHours(6), newestPerEvent: 3, cancellationToken: ct);

        Assert.Equal(["summer-1", "summer-2", "summer-3"], Names(whole));
        Assert.Empty(whole.Cuts);
    }

    private static string?[] Names(DefaultTraceEventPage page) =>
        page.Rows.Select(r => r.ObjectName).OrderBy(n => n, StringComparer.Ordinal).ToArray();

    private static Task InsertAsync(
        NpgsqlConnection connection, long id, DateTime utc, string eventName, string database, string objectName, long sequence, CancellationToken ct,
        int offsetMinutes = ClockOffsetMinutes) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            """
            INSERT INTO collect.default_trace_events
                (default_trace_event_id, collection_time, server_id, server_name, event_time, event_name, event_class, database_name, object_name, event_sequence)
            VALUES ($1, $2, $3, 'trace-cut', $4, $5, 46, $6, $7, $8)
            """,
            id, utc, ServerId, utc.AddMinutes(offsetMinutes), eventName, database, objectName, sequence);
}
