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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #2736 end-to-end against a REAL TimescaleDB: get_query_store_duration_trend serves the materialized
/// window portion from <c>query_store_stats_corrected_hourly</c> and ranks raw ONLY over the
/// unmaterialized tail — and says so in its payload.
///
/// <para>Live rather than a string pin because the load-bearing claims are about which RELATION serves
/// which region: that the rollup route's pre-boundary points carry the rollup's dedup (an interval
/// re-fetched N times counts once) at the rollup's COLLECTION-hour placement, that the tail keeps the
/// raw arm's interval-start placement, and that the two regions meet at the boundary with nothing counted
/// twice and nothing dropped. A string pin can only say the SQL mentions the view; only a store can say
/// what it then computes.</para>
///
/// <para><b>The routing changes the answer, and that is asserted, not hidden</b>: the same fixture read
/// down the raw-only route places a delayed-fetch interval at its interval START, while the rollup route
/// places it at its collection hour — the #1849 boundary disclosure the payload carries. Asserting both
/// routes side by side is this test's revert-proof: put the raw-only route back unconditionally and the
/// rollup-route assertions go red on placement AND on the payload's source block.</para>
///
/// <para><b>#1776 own-store</b> — mints a scratch database (it creates continuous aggregates the shared
/// fixture must never inherit), so it is deliberately NOT in the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class QueryStoreTrendRoutingLiveTests
{
    /// <summary>Distinctive fake id — a real server_id is a storage-name hash, never this.</summary>
    private const int TestServerId = -927360;

    private const string ServerName = "qs-trend-routing-e2e";

    /// <summary>The second server (#3541 A2): sampled only in the unmaterialized tail. Distinctive fake id
    /// for the same reason as <see cref="TestServerId"/>.</summary>
    private const int TailOnlyServerId = -927361;

    private const string TailOnlyServerName = "qs-trend-routing-tail-only";

    [Fact]
    public async Task DurationTrend_ServesTheRollupBelowTheBoundary_AndRanksOnlyTheTail()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #2736 trend-routing test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, TestServerId, ServerName, ct);

        /* Fixed instants, not now-relative: every assertion is exact arithmetic, and a window drifting
           across an hour boundary between seeding and asserting would turn a regression into a flake. */
        var hour10 = new DateTime(2026, 3, 4, 10, 0, 0, DateTimeKind.Unspecified);
        var hour11 = hour10.AddHours(1);
        var hour12 = hour10.AddHours(2);
        var hour13 = hour10.AddHours(3);

        /* ── interval P: starts AND is collected in the 10:00 hour. Two snapshots, 7 then 21 — the honest
              answer is 21, once. ── */
        await SeedSnapshotsAsync(connection, intervalId: 3100, queryId: 60, intervalStart: hour10,
            avgDurationUs: 100, [(hour10.AddMinutes(5), 7L), (hour10.AddMinutes(20), 21L)], ct);

        /* ── interval M: starts at 10:00 but is FETCHED in the 11:00 hour (a delayed fetch). The raw arm
              places it at 10:00 (interval start); the rollup buckets it at 11:00 (collection hour). This
              is the interval that PROVES which estimator served the region. ── */
        await SeedSnapshotsAsync(connection, intervalId: 3101, queryId: 61, intervalStart: hour10,
            avgDurationUs: 100, [(hour11.AddMinutes(5), 10L), (hour11.AddMinutes(10), 40L)], ct);

        /* ── interval N: starts and is collected in the 11:00 hour. 5 then 25 — honest answer 25. ── */
        await SeedSnapshotsAsync(connection, intervalId: 3102, queryId: 62, intervalStart: hour11,
            avgDurationUs: 200, [(hour11.AddMinutes(20), 5L), (hour11.AddMinutes(40), 25L)], ct);

        /* ── interval T: the TAIL — starts and is collected in the 12:00 hour, which the refresh below
              deliberately does NOT materialize. Served by the raw arm, deduped, at its interval start. ── */
        await SeedSnapshotsAsync(connection, intervalId: 3103, queryId: 63, intervalStart: hour12,
            avgDurationUs: 300, [(hour12.AddMinutes(5), 3L), (hour12.AddMinutes(20), 9L)], ct);

        /* ── a SECOND server with one interval in the tail only (#3541 A2): sampled, so a window over the
              rollup region that finds nothing for it is a QUIET stretch — and when that window's head sits
              below the rollup's floor, the empty answer has to say which part is quiet and which part is
              unserved rather than advising a wider window for both. ── */
        await DarlingMcpTestData.RegisterServerAsync(connection, TailOnlyServerId, TailOnlyServerName, ct);
        await SeedSnapshotsAsync(connection, intervalId: 3104, queryId: 64, intervalStart: hour12,
            avgDurationUs: 500, [(hour12.AddMinutes(10), 4L)], ct, serverId: TailOnlyServerId, serverName: TailOnlyServerName);

        await EnsureAggregatesWithoutRefreshPoliciesAsync(connection, ct);

        /* Materialize ONLY the 10:00 and 11:00 buckets — the 12:00 hour stays raw, the exact state a live
           store's refresh end_offset leaves the recent edge in. L1 first, then the corrected hourly that
           reads it: refreshing out of order materializes nothing and reports success. */
        await RefreshRangeAsync(connection, TimescaleSupport.QueryStoreStatsIntervalHourlyView, hour10, hour12, ct);
        await RefreshRangeAsync(connection, TimescaleSupport.QueryStoreStatsCorrectedHourlyView, hour10, hour12, ct);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        /* ── the route resolves from what the store actually materialized ── */
        var route = await QueryStoreTrendRouting.ResolveAsync(postgres, ct);
        Assert.True(route.UseRollup);
        Assert.Equal(hour12, route.RawStartUtc);
        Assert.Equal(hour10, route.RollupFloorUtc);

        /* ── the routed read: rollup below the boundary, raw tail above it ── */
        var points = await DarlingTrendReader.GetQueryStoreDurationTrendAsync(
            postgres, TestServerId, hour10.AddHours(-3), hour13, route, ct);

        Assert.Equal(3, points.Count);

        /* 10:00 — rollup bucket: interval P only (21, once). Interval M ran at 10:00 but was FETCHED at
           11:00, so the rollup charges it to 11:00 — the collection-hour placement the payload discloses.
           #3653 A8: a rollup point is rated over its own bucket width, so the window's first bucket HAS a
           rate — 21 executions over the bucket's 3,600 seconds. Before #3653 this point was unrated (its LAG
           had no predecessor), which was the LAG idiom's rule applied to a point whose denominator was known
           all along; the raw-only route below still opens unrated, because its first point IS a LAG point (these
           seeds store no interval end, #4765). */
        Assert.Equal(hour10, points[0].CollectionTime);
        Assert.True(points[0].HasRate);
        Assert.Equal(21d / 3600d, points[0].ExecutionsPerSecond!.Value, 6);
        Assert.Equal(((21d * 100d) / 1000d) / 3600d, points[0].Value!.Value, 6);

        /* 11:00 — rollup bucket: M's final snapshot (40) + N's (25) = 65 executions over the bucket's 3,600
           seconds. Un-deduped this hour would be 10+40+5+25 = 80 — the rank the rollup already did. */
        Assert.Equal(hour11, points[1].CollectionTime);
        Assert.Equal(65d / 3600d, points[1].ExecutionsPerSecond!.Value, 6);
        Assert.Equal(((40d * 100d + 25d * 200d) / 1000d) / 3600d, points[1].Value!.Value, 6);

        /* 12:00 — the raw tail: interval T deduped to its final snapshot (9, not 3+9), placed at its
           interval start, rated over the seam to the last rollup bucket (these seeds store no interval end, so the raw class keeps the spacing denominator, #4765). */
        Assert.Equal(hour12, points[2].CollectionTime);
        Assert.Equal(9d / 3600d, points[2].ExecutionsPerSecond!.Value, 6);

        /* ── the raw-only route on the SAME fixture: the estimator this replaced. Interval M lands at its
              interval START (10:00 — so that hour reads 21+40=61) and the 11:00 point carries only N. This
              pair of reads is the revert-proof: unconditionally restoring raw-only makes the assertions
              above fail on placement, not just on speed. ── */
        var rawPoints = await DarlingTrendReader.GetQueryStoreDurationTrendAsync(
            postgres, TestServerId, hour10.AddHours(-3), hour13, ct);

        Assert.Equal(3, rawPoints.Count);
        Assert.Equal(hour10, rawPoints[0].CollectionTime);
        /* The first united point has no predecessor to difference against: null, not 0 (#3541 A12). */
        Assert.False(rawPoints[0].HasRate);
        Assert.Equal(hour11, rawPoints[1].CollectionTime);
        Assert.Equal(25d / 3600d, rawPoints[1].ExecutionsPerSecond!.Value, 6);
        Assert.Equal(9d / 3600d, rawPoints[2].ExecutionsPerSecond!.Value, 6);

        /* ── the MCP payload discloses the routing: which relation served which region, and that the
              window's head reaches below the rollup's floor ── */
        var payload = JsonDocument.Parse(await DarlingMcpTrendTools.GetQueryStoreDurationTrend(
            postgres, ServerName, hours_back: 6, as_of: "2026-03-04T13:00:00Z")).RootElement;

        Assert.Equal(3, payload.GetProperty("trend").GetArrayLength());

        /* #3541 A2: the disclosure speaks the vocabulary get_query_trend and the two plan-cache siblings
           share — `source` is the tier WORD, and the #2736 seam detail lives under `routing`. Same
           assertions as before the move, on the moved keys. */
        Assert.Equal("rollup+raw", payload.GetProperty("source").GetString());
        var routing = payload.GetProperty("routing");
        Assert.Equal(TimescaleSupport.QueryStoreStatsCorrectedHourlyView, routing.GetProperty("rollup").GetString());
        Assert.StartsWith("2026-03-04T12:00:00", routing.GetProperty("raw_from").GetString()!, StringComparison.Ordinal);
        Assert.Contains("routing.raw_from", payload.GetProperty("aggregate_note").GetString()!, StringComparison.Ordinal);
        Assert.Contains("1 hour before routing.raw_from", payload.GetProperty("bucket").GetString()!, StringComparison.Ordinal);

        /* The window starts at 07:00, below the rollup's 10:00 floor — a degraded answer must label
           itself: points before the floor are missing, not zero, and the remedy is named. The shared
           coverage words say the same thing in the shared shape: the series begins at 10:00, three hours
           after what was asked for, so it is truncated. */
        Assert.StartsWith("2026-03-04T10:00:00", routing.GetProperty("unserved_before").GetString()!, StringComparison.Ordinal);
        Assert.Contains("--backfill-rollups", routing.GetProperty("unserved_note").GetString()!, StringComparison.Ordinal);
        Assert.StartsWith("2026-03-04T10:00:00", payload.GetProperty("effective_start").GetString()!, StringComparison.Ordinal);
        Assert.Equal(3.0, payload.GetProperty("effective_hours_back").GetDouble());
        Assert.True(payload.GetProperty("window_truncated").GetBoolean());

        /* ── #10320: while the service refills a rollup in the corrected hourly's source chain from raw (a refill marker on the interval
              hourly), the same window's note says the rollup is being rebuilt and names its floor, instead of pointing at the verb. The
              fleet summary's Query Store part, routed to the same rollup, says the same beside its unserved_before. ── */
        var fleetBefore = await DarlingMcpQueryFleetSummaryTools.GetQueryFleetSummary(
            postgres, "0xROUTE", hours_back: 6, as_of: "2026-03-04T13:00:00Z");
        Assert.DoesNotContain("being rebuilt", fleetBefore, StringComparison.Ordinal);

        await using (var mark = new NpgsqlCommand(
            "INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES (0, 'rebuilt_rollup_refill', $1, '6', now() AT TIME ZONE 'UTC')",
            connection))
        {
            mark.Parameters.AddWithValue(TimescaleSupport.QueryStoreStatsIntervalHourlyView);
            await mark.ExecuteNonQueryAsync(ct);
        }

        var rebuilding = JsonDocument.Parse(await DarlingMcpTrendTools.GetQueryStoreDurationTrend(
            postgres, ServerName, hours_back: 6, as_of: "2026-03-04T13:00:00Z")).RootElement.GetProperty("routing");
        var rebuildingNote = rebuilding.GetProperty("unserved_note").GetString()!;
        Assert.StartsWith("2026-03-04T10:00:00", rebuilding.GetProperty("unserved_before").GetString()!, StringComparison.Ordinal);
        Assert.Contains("being rebuilt from raw", rebuildingNote, StringComparison.Ordinal);
        Assert.Contains("2026-03-04T10:00:00", rebuildingNote, StringComparison.Ordinal);

        /* The note is true where the refill is off too: it says when the service refills, and keeps the verb, which fills it now. */
        Assert.Contains("where it can read the store's free space and the space is enough", rebuildingNote, StringComparison.Ordinal);
        Assert.Contains("--backfill-rollups fills it now", rebuildingNote, StringComparison.Ordinal);

        /* A refused plan or a stalled slice stops the hourly refill short, so the note promises no refill down to raw's oldest row and
           says the log tells when a pass cannot go on. */
        Assert.DoesNotContain("refills it each hour", rebuildingNote, StringComparison.Ordinal);
        Assert.Contains("its log says when a pass cannot go on", rebuildingNote, StringComparison.Ordinal);

        /* A window that ends before the floor, the marker standing: the empty answer carries the same note, not "an operator runs". */
        var belowFloorRebuilding = JsonDocument.Parse(await DarlingMcpTrendTools.GetQueryStoreDurationTrend(
            postgres, ServerName, hours_back: 1, as_of: "2026-03-04T09:30:00Z")).RootElement;
        Assert.Equal("empty", belowFloorRebuilding.GetProperty("status").GetString());
        var belowFloorRebuildingMessage = belowFloorRebuilding.GetProperty("message").GetString()!;
        Assert.Contains("being rebuilt from raw", belowFloorRebuildingMessage, StringComparison.Ordinal);
        Assert.Contains("2026-03-04T10:00:00", belowFloorRebuildingMessage, StringComparison.Ordinal);
        Assert.DoesNotContain("an operator runs", belowFloorRebuildingMessage, StringComparison.Ordinal);

        /* The fleet summary answers with rows or with its empty message, and both carry its Query Store note. */
        var fleetRebuilding = await DarlingMcpQueryFleetSummaryTools.GetQueryFleetSummary(
            postgres, "0xROUTE", hours_back: 6, as_of: "2026-03-04T13:00:00Z");
        Assert.Contains("being rebuilt from raw", fleetRebuilding, StringComparison.Ordinal);
        Assert.Contains("2026-03-04T10:00:00", fleetRebuilding.Split("being rebuilt from raw")[1], StringComparison.Ordinal);

        /* The empty branch: a hash with no rows anywhere answers "empty" and carries the same note. */
        var fleetEmpty = JsonDocument.Parse(await DarlingMcpQueryFleetSummaryTools.GetQueryFleetSummary(
            postgres, "0xABSENT", hours_back: 6, as_of: "2026-03-04T13:00:00Z")).RootElement;
        Assert.Equal("empty", fleetEmpty.GetProperty("status").GetString());
        Assert.Contains("being rebuilt from raw", fleetEmpty.GetProperty("message").GetString()!, StringComparison.Ordinal);
        Assert.Contains("query_hash", fleetRebuilding, StringComparison.Ordinal);
        Assert.DoesNotContain("\"status\":\"empty\"", fleetRebuilding.Replace(" ", "", StringComparison.Ordinal), StringComparison.Ordinal);

        await using (var clear = new NpgsqlCommand(
            "DELETE FROM collect.collector_state WHERE server_id = 0 AND collector_name = 'rebuilt_rollup_refill'", connection))
        {
            await clear.ExecuteNonQueryAsync(ct);
        }

        /* ── a window ENTIRELY below the floor is a coverage gap, not a quiet server: the empty answer
              names the mechanism and the remedy instead of advising a wider window — and carries the same
              disclosure block the data envelope does, with the served span honestly zero. ── */
        var belowFloor = JsonDocument.Parse(await DarlingMcpTrendTools.GetQueryStoreDurationTrend(
            postgres, ServerName, hours_back: 1, as_of: "2026-03-04T09:30:00Z")).RootElement;

        Assert.Equal("empty", belowFloor.GetProperty("status").GetString());
        var message = belowFloor.GetProperty("message").GetString()!;
        Assert.Contains("--backfill-rollups", message, StringComparison.Ordinal);
        Assert.Contains("2026-03-04T10:00:00", message, StringComparison.Ordinal);
        Assert.DoesNotContain("widen", message, StringComparison.OrdinalIgnoreCase);
        Assert.Equal("rollup+raw", belowFloor.GetProperty("source").GetString());
        Assert.StartsWith("2026-03-04T09:30:00", belowFloor.GetProperty("effective_start").GetString()!, StringComparison.Ordinal);
        Assert.Equal(0.0, belowFloor.GetProperty("effective_hours_back").GetDouble());
        Assert.True(belowFloor.GetProperty("window_truncated").GetBoolean());

        /* ── #3541 A2: the tail-only server over a window whose head is below the floor and whose covered
              part holds nothing for it. Sampled, so not "unavailable"; nothing in [10:00, 11:00), so
              "empty" — but the message must split the window: quiet from the floor on, UNSERVED before it,
              and "widen" only for what widening can do. ── */
        var partialHead = JsonDocument.Parse(await DarlingMcpTrendTools.GetQueryStoreDurationTrend(
            postgres, TailOnlyServerName, hours_back: 2, as_of: "2026-03-04T11:00:00Z")).RootElement;

        Assert.Equal("empty", partialHead.GetProperty("status").GetString());
        var partialMessage = partialHead.GetProperty("message").GetString()!;
        Assert.Contains("2026-03-04T10:00:00", partialMessage, StringComparison.Ordinal);
        Assert.Contains("unserved rather than quiet", partialMessage, StringComparison.Ordinal);
        Assert.Contains("--backfill-rollups", partialMessage, StringComparison.Ordinal);
        Assert.Contains("cannot reach the unserved head", partialMessage, StringComparison.Ordinal);
        Assert.DoesNotContain("EVER", partialMessage, StringComparison.Ordinal);

        /* And the same server over its tail alone: one raw-arm point at 12:00, exactly where the window
           starts, so nothing is truncated and the served span is the whole hour. */
        var tailOnly = JsonDocument.Parse(await DarlingMcpTrendTools.GetQueryStoreDurationTrend(
            postgres, TailOnlyServerName, hours_back: 1, as_of: "2026-03-04T13:00:00Z")).RootElement;

        Assert.Equal(1, tailOnly.GetProperty("trend").GetArrayLength());
        Assert.Equal("rollup+raw", tailOnly.GetProperty("source").GetString());
        Assert.StartsWith("2026-03-04T12:00:00", tailOnly.GetProperty("effective_start").GetString()!, StringComparison.Ordinal);
        Assert.False(tailOnly.GetProperty("window_truncated").GetBoolean());
        /* #3541 A12: a lone point has nothing to difference against, so it is UNRATED — `value` and its named
           twin are both null (this assertion used to compare two fabricated zeros), the point is still
           there (so effective_start above is truthful), and the envelope says why. */
        Assert.Equal(JsonValueKind.Null, tailOnly.GetProperty("trend")[0].GetProperty("value").ValueKind);
        Assert.Equal(JsonValueKind.Null, tailOnly.GetProperty("trend")[0].GetProperty("elapsed_ms_per_second").ValueKind);
        Assert.Equal(1, tailOnly.GetProperty("unrated_points").GetInt32());
        Assert.Contains("Unknowable is not 0", tailOnly.GetProperty("unrated_note").GetString()!, StringComparison.Ordinal);
    }

    /// <summary>
    /// #3653 (measurement A8) end to end: a QUIET hour between two materialized buckets does not halve its
    /// neighbour's rate. Three intervals an hour apart with the middle hour empty — no executions, so no
    /// rows, so no bucket — and a raw tail beyond them. Under the pre-#3653 shape the bucket after the quiet
    /// hour was rated over a LAG to the previous EMITTED point, 7,200 seconds, and its executions/sec read
    /// half its true value; a rollup point is now rated over its own bucket width, so it reads 25 / 3,600
    /// whatever sits beside it, and the quiet hour is what it is: no point.
    ///
    /// <para>#4765: the raw class stopped lying about a quiet interval too. Every interval here stores its end,
    /// so a raw point (a Query Store interval placed at its start) is rated over its own one hour, not over
    /// the spacing to the previous stored point: the raw-only route reads 25 / 3,600 for the interval after
    /// the quiet hour (it read 25 / 7,200), and the window's first point has a rate (it opened unrated). The
    /// rollup route's raw tail is asserted the same way, on an interval that follows a quiet hour INSIDE the
    /// tail (15:00, after a quiet 14:00). A row that stored no end keeps the spacing:
    /// <see cref="DurationTrend_ARowWithNoStoredEnd_KeepsTheGapToThePreviousInterval"/>.</para>
    /// </summary>
    [Fact]
    public async Task DurationTrend_AQuietHourDoesNotHalveTheNextBucketsRate()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #3653 quiet-hour test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, TestServerId, ServerName, ct);

        var hour10 = new DateTime(2026, 3, 4, 10, 0, 0, DateTimeKind.Unspecified);
        var hour11 = hour10.AddHours(1);   /* QUIET: nothing is seeded here */
        var hour12 = hour10.AddHours(2);
        var hour13 = hour10.AddHours(3);
        var hour15 = hour10.AddHours(5);   /* 14:00 is QUIET too, inside the raw tail: nothing is seeded there */
        var hour16 = hour10.AddHours(6);
        var oneHour = TimeSpan.FromHours(1);

        /* 10:00 — interval P: 7 then 21, collected in its own hour. Every interval stores its end (#4765),
           one hour after its start, the way the collector stores it for a 60-minute Query Store interval. */
        await SeedSnapshotsAsync(connection, intervalId: 4100, queryId: 70, intervalStart: hour10,
            avgDurationUs: 100, [(hour10.AddMinutes(5), 7L), (hour10.AddMinutes(20), 21L)], ct, intervalLength: oneHour);

        /* 12:00 — interval N: 5 then 25, collected in its own hour. The bucket after the quiet hour. */
        await SeedSnapshotsAsync(connection, intervalId: 4102, queryId: 72, intervalStart: hour12,
            avgDurationUs: 200, [(hour12.AddMinutes(20), 5L), (hour12.AddMinutes(40), 25L)], ct, intervalLength: oneHour);

        /* 13:00 — interval T: the raw tail (not materialized below), 3 then 9. */
        await SeedSnapshotsAsync(connection, intervalId: 4103, queryId: 73, intervalStart: hour13,
            avgDurationUs: 300, [(hour13.AddMinutes(5), 3L), (hour13.AddMinutes(20), 9L)], ct, intervalLength: oneHour);

        /* 15:00 — interval U: the raw tail again, after a quiet 14:00, 4 then 12. */
        await SeedSnapshotsAsync(connection, intervalId: 4105, queryId: 75, intervalStart: hour15,
            avgDurationUs: 400, [(hour15.AddMinutes(5), 4L), (hour15.AddMinutes(20), 12L)], ct, intervalLength: oneHour);

        await EnsureAggregatesWithoutRefreshPoliciesAsync(connection, ct);
        await RefreshRangeAsync(connection, TimescaleSupport.QueryStoreStatsIntervalHourlyView, hour10, hour13, ct);
        await RefreshRangeAsync(connection, TimescaleSupport.QueryStoreStatsCorrectedHourlyView, hour10, hour13, ct);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var route = await QueryStoreTrendRouting.ResolveAsync(postgres, ct);
        Assert.True(route.UseRollup);
        Assert.Equal(hour13, route.RawStartUtc);
        Assert.Equal(hour10, route.RollupFloorUtc);

        var points = await DarlingTrendReader.GetQueryStoreDurationTrendAsync(
            postgres, TestServerId, hour10.AddHours(-1), hour16, route, ct);

        /* Four points — the quiet hours are absent, not zeros. */
        Assert.Equal(new[] { hour10, hour12, hour13, hour15 }, points.Select(p => p.CollectionTime).ToArray());

        /* 10:00 — first bucket, rated over its bucket width: 21 / 3,600. */
        Assert.Equal(21d / 3600d, points[0].ExecutionsPerSecond!.Value, 6);
        Assert.Equal(((21d * 100d) / 1000d) / 3600d, points[0].Value!.Value, 6);

        /* 12:00 — THE assertion: 25 over the bucket's 3,600 seconds, not over the 7,200 since 10:00. */
        Assert.Equal(25d / 3600d, points[1].ExecutionsPerSecond!.Value, 6);
        Assert.Equal(((25d * 200d) / 1000d) / 3600d, points[1].Value!.Value, 6);

        /* 13:00 — the raw tail, rated over its own stored hour: 9 / 3,600. */
        Assert.Equal(9d / 3600d, points[2].ExecutionsPerSecond!.Value, 6);

        /* 15:00 — #4765, THE raw-class assertion: interval U follows a quiet 14:00 inside the tail, so the
           spacing to the previous point is 7,200 seconds. It is rated over its own stored hour instead:
           12 / 3,600, not 12 / 7,200. */
        Assert.Equal(12d / 3600d, points[3].ExecutionsPerSecond!.Value, 6);
        Assert.Equal(((12d * 400d) / 1000d) / 3600d, points[3].Value!.Value, 6);

        /* The raw-only route on the same rows: every interval stored its end, so each point is rated over
           its own hour. The window's first point HAS a rate now (a LAG point with no predecessor would open
           unrated), and the point after the quiet interval reads 25 / 3,600, not 25 / 7,200. */
        var rawPoints = await DarlingTrendReader.GetQueryStoreDurationTrendAsync(
            postgres, TestServerId, hour10.AddHours(-1), hour16, ct);

        Assert.Equal(new[] { hour10, hour12, hour13, hour15 }, rawPoints.Select(p => p.CollectionTime).ToArray());
        Assert.True(rawPoints[0].HasRate);
        Assert.Equal(21d / 3600d, rawPoints[0].ExecutionsPerSecond!.Value, 6);
        Assert.Equal(25d / 3600d, rawPoints[1].ExecutionsPerSecond!.Value, 6);
        Assert.Equal(((25d * 200d) / 1000d) / 3600d, rawPoints[1].Value!.Value, 6);
        Assert.Equal(9d / 3600d, rawPoints[2].ExecutionsPerSecond!.Value, 6);
        Assert.Equal(12d / 3600d, rawPoints[3].ExecutionsPerSecond!.Value, 6);

        /* The MCP payload over the same window: every rollup point rated, so unrated_points is 0 here. */
        var payload = JsonDocument.Parse(await DarlingMcpTrendTools.GetQueryStoreDurationTrend(
            postgres, ServerName, hours_back: 5, as_of: "2026-03-04T14:00:00Z")).RootElement;
        Assert.Equal(3, payload.GetProperty("trend").GetArrayLength());
        Assert.Equal("rollup+raw", payload.GetProperty("source").GetString());
        Assert.Equal(0, payload.GetProperty("unrated_points").GetInt32());
        Assert.Equal(25d / 3600d, payload.GetProperty("trend")[1].GetProperty("executions_per_second").GetDouble(), 6);
    }

    /// <summary>
    /// #4765, the other half: a row that stored no interval end (collected before the column existed) has no
    /// length of its own, so it keeps the seconds since the previous stored interval, exactly as it did
    /// before, and only that row does. The store is plain PostgreSQL (the raw-only route, the one every
    /// store without a rollup reads), and the fixture mixes three kinds of interval:
    /// <list type="bullet">
    /// <item>P (10:00) and N (12:00) store no end: P opens the window unrated, and N reads 25 / 7,200 over
    /// the quiet 11:00, as it always did.</item>
    /// <item>T (13:00) stores an end 30 minutes after its start, deliberately NOT the hour that the spacing
    /// to N would give, so 9 / 1,800 can only come from the stored end.</item>
    /// <item>V (15:00) stores no end and follows a quiet 14:00: it reads 12 / 7,200 (the spacing to T), not a
    /// length borrowed from the interval before it.</item>
    /// </list>
    /// </summary>
    [Fact]
    public async Task DurationTrend_ARowWithNoStoredEnd_KeepsTheGapToThePreviousInterval()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #4765 no-stored-end test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, TestServerId, ServerName, ct);

        var hour10 = new DateTime(2026, 3, 4, 10, 0, 0, DateTimeKind.Unspecified);
        var hour12 = hour10.AddHours(2);
        var hour13 = hour10.AddHours(3);
        var hour15 = hour10.AddHours(5);
        var hour16 = hour10.AddHours(6);

        /* No end: rows collected before the column existed. */
        await SeedSnapshotsAsync(connection, intervalId: 4200, queryId: 80, intervalStart: hour10,
            avgDurationUs: 100, [(hour10.AddMinutes(5), 7L), (hour10.AddMinutes(20), 21L)], ct);
        await SeedSnapshotsAsync(connection, intervalId: 4202, queryId: 82, intervalStart: hour12,
            avgDurationUs: 200, [(hour12.AddMinutes(20), 5L), (hour12.AddMinutes(40), 25L)], ct);

        /* An end, 30 minutes after the start. */
        await SeedSnapshotsAsync(connection, intervalId: 4203, queryId: 83, intervalStart: hour13,
            avgDurationUs: 300, [(hour13.AddMinutes(5), 3L), (hour13.AddMinutes(20), 9L)], ct,
            intervalLength: TimeSpan.FromMinutes(30));

        /* No end again, after a quiet 14:00. */
        await SeedSnapshotsAsync(connection, intervalId: 4205, queryId: 85, intervalStart: hour15,
            avgDurationUs: 400, [(hour15.AddMinutes(5), 4L), (hour15.AddMinutes(20), 12L)], ct);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var points = await DarlingTrendReader.GetQueryStoreDurationTrendAsync(
            postgres, TestServerId, hour10.AddHours(-1), hour16, ct);

        Assert.Equal(new[] { hour10, hour12, hour13, hour15 }, points.Select(p => p.CollectionTime).ToArray());

        /* P: first point, nothing to difference against and no end: unrated, never a fabricated 0. */
        Assert.False(points[0].HasRate);

        /* N: no end, so the spacing to P over the quiet hour, as before the column existed. */
        Assert.Equal(25d / 7200d, points[1].ExecutionsPerSecond!.Value, 6);
        Assert.Equal(((25d * 200d) / 1000d) / 7200d, points[1].Value!.Value, 6);

        /* T: its own stored 30 minutes, not the 3,600 seconds since N. */
        Assert.Equal(9d / 1800d, points[2].ExecutionsPerSecond!.Value, 6);
        Assert.Equal(((9d * 300d) / 1000d) / 1800d, points[2].Value!.Value, 6);

        /* V: no end, so the spacing to T (13:00 to 15:00). */
        Assert.Equal(12d / 7200d, points[3].ExecutionsPerSecond!.Value, 6);
    }

    /// <summary>
    /// #4765: an interval's length is counted in WHOLE seconds. The read truncates the start and the end each to
    /// its second before it subtracts, so a stored fraction of a second moves the length by up to a second in
    /// either direction: a true 3,599.000002 seconds reads 3,600, a true 58.2 reads 59, and a true 0.8 reads 0,
    /// which leaves the point unrated (a NULL rate, never a divide by zero). Query Store intervals are whole
    /// minutes, so the product never stores a fraction and the read stays as it is; this pins what it does with
    /// one, so changing it is a decision and not an accident. The same expression is in all four Darling SQL
    /// texts (<see cref="QueryStoreTrendIntervalRateTests"/> pins them identical), so the MCP reader's raw read
    /// stands for them here; Lite's DuckDB twin is pinned by running it, in <c>Lite.Tests</c>. PostgreSQL
    /// <c>timestamp</c> keeps microseconds, so every seeded instant is a whole number of them.
    /// </summary>
    [Fact]
    public async Task DurationTrend_AFractionalSecondLength_IsRatedOverWholeSeconds()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #4765 fractional-second test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, TestServerId, ServerName, ct);

        var hour10 = new DateTime(2026, 3, 4, 10, 0, 0, DateTimeKind.Unspecified);
        var hour11 = hour10.AddHours(1);
        var hour12 = hour10.AddHours(2);
        var hour13 = hour10.AddHours(3);

        /* 3,599.000002 seconds long: starts 0.999999 s past 10:00 and ends 3,600.000001 s past it. The whole
           seconds are 0 and 3,600, so it reads 3,600. */
        var start1 = hour10.AddTicks(9_999_990);
        await SeedSnapshotsAsync(connection, intervalId: 4300, queryId: 90, intervalStart: start1,
            avgDurationUs: 1_000, [(hour10.AddMinutes(5), 10L), (hour10.AddMinutes(20), 30L)], ct,
            intervalLength: TimeSpan.FromTicks(35_990_000_020));

        /* 58.2 seconds long: starts 0.9 s past 11:00 and ends 59.1 s past it. The whole seconds are 0 and 59,
           so it reads 59. */
        var start2 = hour11.AddTicks(9_000_000);
        await SeedSnapshotsAsync(connection, intervalId: 4301, queryId: 91, intervalStart: start2,
            avgDurationUs: 2_000, [(hour11.AddMinutes(5), 40L), (hour11.AddMinutes(20), 118L)], ct,
            intervalLength: TimeSpan.FromTicks(582_000_000));

        /* 0.8 seconds long: starts 0.1 s past 12:00 and ends 0.9 s past it. Both are second 0, so it reads 0. */
        var start3 = hour12.AddTicks(1_000_000);
        await SeedSnapshotsAsync(connection, intervalId: 4302, queryId: 92, intervalStart: start3,
            avgDurationUs: 3_000, [(hour12.AddMinutes(5), 2L), (hour12.AddMinutes(20), 5L)], ct,
            intervalLength: TimeSpan.FromTicks(8_000_000));

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var points = await DarlingTrendReader.GetQueryStoreDurationTrendAsync(
            postgres, TestServerId, hour10.AddHours(-1), hour13, ct);

        Assert.Equal(3, points.Count);

        /* Over 3,600 whole seconds, not the true 3,599.000002: 30 executions x 1,000us = 30 ms. */
        Assert.Equal(30d / 3600d, points[0].ExecutionsPerSecond!.Value, 6);
        Assert.Equal(30d / 3600d, points[0].Value!.Value, 6);

        /* Over 59 whole seconds, not the true 58.2: 118 executions x 2,000us = 236 ms. */
        Assert.Equal(118d / 59d, points[1].ExecutionsPerSecond!.Value, 6);
        Assert.Equal(236d / 59d, points[1].Value!.Value, 6);

        /* A length that truncates to 0 has no denominator: unrated, and it does NOT fall back to the gap to the
           previous interval (the length is stored, it is just under a second). */
        Assert.False(points[2].HasRate);
    }

    /// <summary>
    /// Plants one interval as explicit (collection time, cumulative count) snapshots — the placement of
    /// snapshots relative to bucket boundaries IS what this class tests, so each is spelled out and the
    /// expectations read straight off the seed. <paramref name="intervalLength"/> stores the interval's end
    /// (start plus that length, #4765); left null the row stores no end, as one collected before the column.
    /// </summary>
    private static async Task SeedSnapshotsAsync(
        NpgsqlConnection connection, long intervalId, long queryId, DateTime intervalStart,
        long avgDurationUs, (DateTime When, long Count)[] snapshots, CancellationToken ct,
        int serverId = TestServerId, string serverName = ServerName, TimeSpan? intervalLength = null)
    {
        const string sql = @"
INSERT INTO collect.query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, module_name, query_hash,
     query_id, plan_id, execution_type_desc, replica_role,
     runtime_stats_interval_id, interval_start_time_utc, first_execution_time,
     execution_count, avg_duration_us, avg_cpu_time_us, max_duration_us, max_cpu_time_us,
     interval_end_time_utc)
VALUES
    ((extract(epoch FROM $1)::bigint * 100000) + $2, $1, $3, $4, 'RoutingDb', 'dbo.GetOrders', '0xROUTE',
     $5, $5, 'Regular', 'PRIMARY', $2, $6, $6, $7, $8, $8, 900, 400, $9::timestamp)";

        foreach (var (when, count) in snapshots)
        {
            await using var command = new NpgsqlCommand(sql, connection);
            command.Parameters.AddWithValue(when);
            command.Parameters.AddWithValue(intervalId);
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(serverName);
            command.Parameters.AddWithValue(queryId);
            command.Parameters.AddWithValue(intervalStart);
            command.Parameters.AddWithValue(count);
            command.Parameters.AddWithValue(avgDurationUs);
            /* NULL for a row that predates the end column (#4765): the read then keeps the spacing to the
               previous stored interval. */
            command.Parameters.AddWithValue(intervalLength is { } length ? intervalStart + length : DBNull.Value);
            await command.ExecuteNonQueryAsync(ct);
        }
    }

    /// <summary>
    /// Builds the aggregates, then strips every refresh policy the sweep attached — this test refreshes
    /// manually over exact ranges and asserts exact boundaries, so a background refresh materializing the
    /// 12:00 bucket mid-test would move the boundary out from under the assertions. Same discipline as
    /// QueryStoreCorrectedRollupLiveTests.
    /// </summary>
    private static async Task EnsureAggregatesWithoutRefreshPoliciesAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        foreach (var (view, _, _, _, _) in TimescaleSupport.RollupViews)
        {
            await using var remove = new NpgsqlCommand(
                $"SELECT remove_continuous_aggregate_policy('collect.{view}', if_exists => true)", connection);
            await remove.ExecuteNonQueryAsync(ct);
        }

        /* The sweep creates these aggregates over raw rows the test already seeded, so it marks each for the service's refill (#10320).
           No refill runs here, and a standing marker changes the unserved note, so the markers go too: a test that wants one writes it. */
        await using var unmark = new NpgsqlCommand(
            "DELETE FROM collect.collector_state WHERE server_id = 0 AND collector_name = 'rebuilt_rollup_refill'", connection);
        await unmark.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// Materializes a range, retrying while TimescaleDB reports a CONCURRENT REFRESH (55P03) — the policy's
    /// first check fires immediately on creation (#1564/#1567), so the scheduler can be mid-materialization
    /// when the manual refresh lands. A refresh is idempotent; the losing side is merely early. Bounded, so
    /// a genuine stall fails rather than hangs.
    /// </summary>
    private static async Task RefreshRangeAsync(
        NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        const int maxAttempts = 12;

        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await using var refresh = new NpgsqlCommand(
                    $"CALL refresh_continuous_aggregate('collect.{view}', $1::timestamp, $2::timestamp)", connection);
                refresh.Parameters.AddWithValue(from);
                refresh.Parameters.AddWithValue(to);
                await refresh.ExecuteNonQueryAsync(ct);
                return;
            }
            catch (PostgresException ex) when (ex.SqlState == "55P03" && attempt < maxAttempts)
            {
                await Task.Delay(TimeSpan.FromSeconds(1), ct);
            }
        }
    }
}
