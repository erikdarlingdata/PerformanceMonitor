/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service;
using System.Linq;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// get_collection_log (#2484): the raw per-run log the viewer's Collection Log and Duration Trends tabs
/// read, which had no MCP tool and therefore no /api/read endpoint either -- so neither the web dashboard
/// nor an agent could see it, and the WPF viewer on a Windows desktop was the only way to it.
///
/// <para>The assertions that matter are the two KINDS of empty. "No runs in the last N hours" is true both
/// of a server that collected fine and was quiet, and of a server that has never collected at all, and
/// those want opposite responses -- widen the window, versus go find out why collection is not running.
/// A single sentence covering both is the exact failure #2485 catalogues elsewhere, so this read is not
/// allowed to add another instance of it.</para>
///
/// <para>Gated on DARLING_TEST_PG like every other live class.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingCollectionLogReadTests
{
    private const int ServerId = -949552;
    private const string ServerName = "collection-log-read";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task EmptyWindow_AndNeverCollected_AreDifferentAnswers_AgainstDevPostgres()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live collection-log read test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);

        /*
            The cleanup runs on its OWN connection, not this body's. A teardown on the body's
            connection throws out of the finally and REPLACES the exception already in flight, so a
            failing test reports its cleanup error instead of its own -- and it is the body's failure
            that closed the connection in the first place. LiveStoreCleanup is the enforced route.
        */
        var bodySucceeded = false;

        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE servers SET created_date = $2 WHERE server_id = $1", ServerId, DarlingMcpTestData.Naive(DateTime.UtcNow.AddDays(-30)));

            /* ── 1. registered, never collected: a FAULT, and it has to say so ── */
            var never = await DarlingMcpDataTools.GetCollectionLog(dataSource, ServerName, 24, 200);
            var neverDoc = JsonDocument.Parse(never);
            Assert.Equal("unavailable", neverDoc.RootElement.GetProperty("status").GetString());
            var neverText = neverDoc.RootElement.GetProperty("message").GetString()!;
            Assert.Contains("EVER", neverText, StringComparison.Ordinal);

            /* The trap this test exists for: a caller told to widen the window will never fill it. */
            Assert.DoesNotContain("widen", neverText, StringComparison.OrdinalIgnoreCase);

            /*
                And still the FAULT when a FILTER is supplied, because a fault outranks a miss.

                #3287's filtered branch short-circuited ahead of the never-collected probe, so this call
                answered "the filters were applied, so unfiltered runs may well exist -- drop them to see
                what the window holds" about a server with nothing to see either way. That is the same
                defect the two branches above exist to prevent, reintroduced by the branch added to prevent
                it. Review caught it; nothing here covered it, which is how it got in. Both filters
                separately, because the branch triggers on either one.
            */
            foreach (var filtered in new[]
                     {
                         await DarlingMcpDataTools.GetCollectionLog(dataSource, ServerName, 24, 200, collector_name: "query_store"),
                         await DarlingMcpDataTools.GetCollectionLog(dataSource, ServerName, 24, 200, min_duration_ms: 1000),
                     })
            {
                var filteredRoot = JsonDocument.Parse(filtered).RootElement;
                Assert.Equal("unavailable", filteredRoot.GetProperty("status").GetString());

                var filteredText = filteredRoot.GetProperty("message").GetString()!;
                Assert.Contains("EVER", filteredText, StringComparison.Ordinal);

                /* Not the filtered wording, which would send this caller to unfilter a window that will
                   never fill -- the specific false instruction the ordering fixes. */
                Assert.DoesNotContain("Drop them", filteredText, StringComparison.Ordinal);
                Assert.DoesNotContain("widen", filteredText, StringComparison.OrdinalIgnoreCase);
            }

            /* ── 2. collected, but not inside the asked-for window: no run is logged, so nothing was watched (#12948) ── */
            await SeedAsync(connection, ct, "query_store", HoursAgo(48));

            var quiet = await DarlingMcpDataTools.GetCollectionLog(dataSource, ServerName, 1, 200);
            var quietDoc = JsonDocument.Parse(quiet);
            Assert.Equal("unavailable", quietDoc.RootElement.GetProperty("status").GetString());
            var quietText = quietDoc.RootElement.GetProperty("message").GetString()!;

            /* Same row count as case 1 -- zero -- and it must NOT reach for the same word. */
            Assert.DoesNotContain("EVER", quietText, StringComparison.Ordinal);
            /* #4966: the only run is 48 hours old, so the one-hour window holds none of the log: it is NOT covered, and the
               answer says so instead of "genuinely quiet". */
            Assert.True(quietDoc.RootElement.GetProperty("hints").GetProperty("window_truncated").GetBoolean());
            Assert.Equal(JsonValueKind.Null, quietDoc.RootElement.GetProperty("hints").GetProperty("effective_start").ValueKind);
            Assert.Equal($"No collector runs recorded for {ServerName} in the last 1 hour. {McpHelpers.CutWindowNothingReadMessage}", quietText);

            /* #8572: a read anchored at as_of names the window it really looked at, not "the last hour" (which would be the
               hour ending now). */
            var anchor = DateTime.UtcNow.AddHours(-2);
            var anchored = await DarlingMcpDataTools.GetCollectionLog(
                dataSource, ServerName, 1, 200, as_of: anchor.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture));
            var anchoredText = JsonDocument.Parse(anchored).RootElement.GetProperty("message").GetString()!;
            Assert.StartsWith(
                $"No collector runs recorded for {ServerName} in the 1 hour ending at {anchor:yyyy-MM-dd HH:mm} UTC", anchoredText, StringComparison.Ordinal);
            Assert.DoesNotContain("in the last", anchoredText, StringComparison.Ordinal);

            /* ── 3. rows in the window: the data path, and the split that makes the log worth reading ── */
            await SeedAsync(connection, ct, "query_store", MinutesAgo(10));
            await SeedAsync(connection, ct, "deadlocks", MinutesAgo(5));

            var hit = await DarlingMcpDataTools.GetCollectionLog(dataSource, ServerName, 24, 200);
            var root = JsonDocument.Parse(hit).RootElement;
            Assert.Equal(ServerName, root.GetProperty("server").GetString());
            Assert.Equal(2, root.GetProperty("run_count").GetInt32());
            Assert.False(root.GetProperty("truncated").GetBoolean());

            var runs = root.GetProperty("runs");
            Assert.Equal(2, runs.GetArrayLength());

            /* Newest first, so the 5-minute-old deadlocks run leads the 10-minute-old query_store one. */
            Assert.Equal("deadlocks", runs[0].GetProperty("collector").GetString());

            /* The whole point of the raw log over the rollup: WHERE the time went. A collector slow
               because the monitored server is slow needs a different fix from one slow because the
               store is, and the total alone cannot separate them. */
            Assert.Equal(80, runs[0].GetProperty("sql_duration_ms").GetDouble());
            Assert.Equal(20, runs[0].GetProperty("store_duration_ms").GetDouble());

            /* ── 4. the cap announces itself rather than leaving it to be inferred ── */
            var capped = await DarlingMcpDataTools.GetCollectionLog(dataSource, ServerName, 24, 1);
            var cappedRoot = JsonDocument.Parse(capped).RootElement;
            Assert.Equal(1, cappedRoot.GetProperty("run_count").GetInt32());
            Assert.True(cappedRoot.GetProperty("truncated").GetBoolean());

            /*
                And it does NOT announce itself when the window simply holds exactly the cap. Comparing
                the row count to the limit cannot separate those two, so the read over-fetches by one and
                reports what it observed. Two rows, cap of two: full, but nothing beyond it.
            */
            var exact = await DarlingMcpDataTools.GetCollectionLog(dataSource, ServerName, 24, 2);
            var exactRoot = JsonDocument.Parse(exact).RootElement;
            Assert.Equal(2, exactRoot.GetProperty("run_count").GetInt32());
            Assert.False(exactRoot.GetProperty("truncated").GetBoolean());

            /* ── 5. an out-of-range cap is refused, not silently clamped ── */
            var tooBig = await DarlingMcpDataTools.GetCollectionLog(dataSource, ServerName, 24, 5000);
            Assert.Contains("exceeds maximum of", tooBig, StringComparison.Ordinal);
            Assert.Contains("1000", tooBig, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #12948: an hour with no logged run between two that have some was not watched, with or without a filter. A filter that matches
    /// none of a window's runs stays a plain miss.
    /// </summary>
    [Theory]
    [InlineData(null, 2, "unavailable")]
    [InlineData("query_store", 2, "unavailable")]
    [InlineData("deadlocks", 1, "empty")]
    public async Task AnHourWithNoLoggedRun_IsUnavailable_AndAFilterMissIsEmpty_AgainstDevPostgres(string? collector, int endHoursAgo, string status)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live collection-log read test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var dataSource = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE servers SET created_date = $2 WHERE server_id = $1", ServerId, DarlingMcpTestData.Naive(DateTime.UtcNow.AddDays(-30)));
            await SeedAsync(connection, ct, "query_store", HoursAgo(5));
            await SeedAsync(connection, ct, "query_store", MinutesAgo(90));
            await SeedAsync(connection, ct, "query_store", MinutesAgo(1));

            var root = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionLog(
                dataSource, ServerName, 1, 200, as_of: HoursAgo(endHoursAgo).ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture),
                collector_name: collector)).RootElement;

            Assert.Equal(status, root.GetProperty("status").GetString());
            var message = root.GetProperty("message").GetString()!;
            Assert.DoesNotContain("genuinely quiet", message, StringComparison.Ordinal);
            var hints = root.GetProperty("hints");
            if (status == "empty")
            {
                Assert.False(hints.TryGetProperty("window_state", out _));
                Assert.Contains("unfiltered runs may well exist", message, StringComparison.Ordinal);
            }
            else
            {
                Assert.Equal("not_held", hints.GetProperty("window_state").GetString());
                Assert.Contains(McpHelpers.CutWindowNothingReadMessage, message, StringComparison.Ordinal);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #8571 item 1: a page cut by the row limit named its own size in runs_total ("truncated: true" beside "runs_total: 58" when 58 was
    /// the limit), so a caller could not tell 58 matching runs from 58,000. runs_total is now the count of the runs that matched the
    /// filters in the window, beside runs_returned, and equals it when nothing was cut.
    /// </summary>
    [Fact]
    public async Task RunsTotal_IsTheMatchedCount_NotThePageSize_WhenTheLimitCutsThePage_AgainstDevPostgres()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live collection-log read test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var dataSource = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            for (var i = 1; i <= 3; i++)
            {
                await SeedAsync(connection, ct, "query_store", DateTime.UtcNow.AddMinutes(-10 * i));
            }

            for (var i = 1; i <= 2; i++)
            {
                await SeedAsync(connection, ct, "deadlocks", DateTime.UtcNow.AddMinutes(-5 * i));
            }

            var cut = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionLog(dataSource, ServerName, 24, 2)).RootElement;
            Assert.True(cut.GetProperty("truncated").GetBoolean());
            Assert.Equal(2, cut.GetProperty("runs_returned").GetInt32());
            Assert.Equal(5, cut.GetProperty("runs_total").GetInt32());

            var filtered = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionLog(dataSource, ServerName, 24, 1, collector_name: "query_store")).RootElement;
            Assert.True(filtered.GetProperty("truncated").GetBoolean());
            Assert.Equal(1, filtered.GetProperty("runs_returned").GetInt32());
            Assert.Equal(3, filtered.GetProperty("runs_total").GetInt32());

            var whole = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionLog(dataSource, ServerName, 24, 200)).RootElement;
            Assert.False(whole.GetProperty("truncated").GetBoolean());
            Assert.Equal(5, whole.GetProperty("runs_returned").GetInt32());
            Assert.Equal(5, whole.GetProperty("runs_total").GetInt32());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #8571 item 1, the fleet form: the same defect as the per-server page, one tool over. A fleet page cut by the row limit named the
    /// over-fetched page in runs_total, so "truncated: true" sat beside the page size. runs_total is now the count of the runs that matched
    /// the filters in the window across the enabled servers, and a disabled server's runs stay out of it, as they stay out of the page.
    /// The collector names are this test's own, so rows another class leaves in the shared store cannot move the counts.
    /// </summary>
    [Fact]
    public async Task FleetRunsTotal_IsTheMatchedCountAcrossEnabledServers_WhenTheLimitCutsThePage_AgainstDevPostgres()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live collection-log read test.");

        const int disabledServerId = -949554;
        const string probe = "fleet_total_probe";
        const string other = "fleet_total_other";

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await DeleteFilterRowsAsync(connection, ct);
        await DeleteDisabledFleetRowsAsync(connection, disabledServerId, ct);
        await using var dataSource = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, FilterServerId, FilterServerName, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, disabledServerId, "collection-log-disabled", ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET is_enabled = FALSE WHERE server_id = $1", disabledServerId);

            /* Two servers, five probe runs and two other runs in all: more matches than the limit, split across both servers. */
            await SeedAsync(connection, ct, probe, DateTime.UtcNow.AddMinutes(-10));
            await SeedAsync(connection, ct, probe, DateTime.UtcNow.AddMinutes(-20));
            await SeedAsync(connection, ct, other, DateTime.UtcNow.AddMinutes(-30));
            await SeedFilterAsync(connection, ct, probe, DateTime.UtcNow.AddMinutes(-15), 100);
            await SeedFilterAsync(connection, ct, probe, DateTime.UtcNow.AddMinutes(-25), 100);
            await SeedFilterAsync(connection, ct, probe, DateTime.UtcNow.AddMinutes(-35), 100);
            await SeedFilterAsync(connection, ct, other, DateTime.UtcNow.AddMinutes(-40), 100);
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log
    (log_id, server_id, server_name, collector_name, collection_time,
     duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
                CollectionIdGenerator.Next(), disabledServerId, "collection-log-disabled", probe,
                DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-5)), 100, "SUCCESS", null, 10, 80, 20);

            var cut = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionLog(dataSource, null, 24, 2, collector_name: probe)).RootElement;
            Assert.Equal("fleet", cut.GetProperty("scope").GetString());
            Assert.True(cut.GetProperty("truncated").GetBoolean());
            Assert.Equal(2, cut.GetProperty("runs_returned").GetInt32());
            Assert.Equal(5, cut.GetProperty("runs_total").GetInt32());

            var smaller = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionLog(dataSource, null, 24, 1, collector_name: other)).RootElement;
            Assert.True(smaller.GetProperty("truncated").GetBoolean());
            Assert.Equal(1, smaller.GetProperty("runs_returned").GetInt32());
            Assert.Equal(2, smaller.GetProperty("runs_total").GetInt32());

            var whole = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionLog(dataSource, null, 24, 50, collector_name: probe)).RootElement;
            Assert.False(whole.GetProperty("truncated").GetBoolean());
            Assert.Equal(5, whole.GetProperty("runs_returned").GetInt32());
            Assert.Equal(5, whole.GetProperty("runs_total").GetInt32());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await DeleteRowsAsync(cleanup, cleanupCt);
                await DeleteFilterRowsAsync(cleanup, cleanupCt);
                await DeleteDisabledFleetRowsAsync(cleanup, disabledServerId, cleanupCt);
            });
        }
    }

    private static async Task DeleteDisabledFleetRowsAsync(NpgsqlConnection connection, int serverId, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", serverId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", serverId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_monitored_servers WHERE server_id = $1", serverId);
    }

    /// <summary>
    /// #3287's four additions, against a live store because every one of them is a property of the SQL: two
    /// filters applied BEFORE the cap, the ordering the duration filter implies, and the span the read
    /// actually reached.
    ///
    /// <para><b>The fixture is adversarial on purpose and would be worthless otherwise.</b> Every matching row
    /// is OLDER than every non-matching one, and there are more matches beyond the cap than a page holds. That
    /// is what makes an in-SQL filter and a post-cap filter give different answers: filtering the returned page
    /// would take the newest rows first, find only non-matching ones, and return the no-matches status. With a
    /// fixture whose matches happen to be recent, both implementations return the same rows and the test passes
    /// while proving nothing. The same shape is what makes <c>truncated</c> checkable — it has to mean "more
    /// rows MATCH than you were given", not "more rows were in the window".</para>
    ///
    /// <para>The three matching rows are also arranged so DURATION order and TIME order disagree, and so the
    /// slowest-first page ends on a row that is NOT its oldest. Both are deliberate: the first makes the
    /// ordering assertion able to fail, and the second is the only arrangement under which
    /// <c>rows.Min(collection_time)</c> and <c>rows[^1].collection_time</c> differ. A reach field taken from
    /// the last element is correct under time ordering and wrong under duration ordering, so a fixture that
    /// did not separate them would pin the bug.</para>
    /// </summary>
    [Fact]
    public async Task Filters_ApplyInSql_AheadOfTheCap_AndADurationFloorRanksByDuration_AgainstDevPostgres()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live collection-log filter test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteFilterRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;

        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, FilterServerId, FilterServerName, ct);

            /*
                Every timestamp is captured ONCE, here, and reused by the seeds and the assertions.

                MinutesAgo() reads the clock, so calling it again at assertion time is a different instant:
                the seconds tick over between seeding and asserting and the two disagree by exactly one
                second. That is a flake, not a failure -- it passed locally and failed in CI on the same
                commit, which is the worst way to learn it. One capture, one value.
            */
            var t1 = MinutesAgo(1);
            var t2 = MinutesAgo(2);
            var t3 = MinutesAgo(3);
            var t10 = MinutesAgo(10);
            var t20 = MinutesAgo(20);
            var t30 = MinutesAgo(30);

            /* The three NON-matching rows are the newest in the window, so any implementation that caps
               before it filters sees only these. Cheap and recent, like the ordinary traffic that buries a
               slow run on a real fleet. */
            await SeedFilterAsync(connection, ct, "wait_stats", t1, 10);
            await SeedFilterAsync(connection, ct, "wait_stats", t2, 12);
            await SeedFilterAsync(connection, ct, "wait_stats", t3, 11);

            /* The three matching rows, all older, with duration deliberately NOT monotone in time and the
               heaviest one the OLDEST. */
            await SeedFilterAsync(connection, ct, "plan_correction", t30, 50_000);
            await SeedFilterAsync(connection, ct, "plan_correction", t10, 40_000);
            await SeedFilterAsync(connection, ct, "plan_correction", t20, 30_000);

            /* ── 1. collector_name filters in SQL, so the cap applies to the MATCHES ── */
            var byCollector = await DarlingMcpDataTools.GetCollectionLog(
                dataSource, FilterServerName, 24, 2, collector_name: "plan_correction");
            var collectorRoot = JsonDocument.Parse(byCollector).RootElement;

            /* Named explicitly because it is the mutation's own signature: filtering the RETURNED PAGE
               instead of the query takes the two newest rows, finds both are wait_stats, and returns the
               no-matches STATUS -- which has no run_count at all, so every assertion below would fail as a
               missing key rather than as the wrong number. Stated so the next person reads the diagnosis
               instead of a dictionary error. */
            Assert.True(
                collectorRoot.TryGetProperty("run_count", out _),
                "get_collection_log returned a status envelope, not a page. The filter was applied AFTER the "
                + "cap: the newest rows in this fixture are all non-matching, so a post-cap filter finds "
                + "nothing. It has to go into the SQL.");

            Assert.Equal(2, collectorRoot.GetProperty("run_count").GetInt32());
            Assert.True(collectorRoot.GetProperty("truncated").GetBoolean(),
                "Three rows match and two were returned, so truncated must describe the MATCHING set.");
            foreach (var run in collectorRoot.GetProperty("runs").EnumerateArray())
                Assert.Equal("plan_correction", run.GetProperty("collector").GetString());

            /* The filter that produced the page rides the page, so run_count above is readable. */
            Assert.Equal("plan_correction", collectorRoot.GetProperty("collector_name").GetString());

            /* No floor, so the order is unchanged: newest first among the matches. */
            Assert.Equal("collection_time_desc", collectorRoot.GetProperty("order").GetString());
            Assert.Equal(
                t10,
                collectorRoot.GetProperty("runs")[0].GetProperty("collection_time").GetDateTime());

            /* ── 2. min_duration_ms filters in SQL AND ranks by duration ── */
            var byDuration = await DarlingMcpDataTools.GetCollectionLog(
                dataSource, FilterServerName, 24, 2, min_duration_ms: 20_000);
            var durationRoot = JsonDocument.Parse(byDuration).RootElement;

            Assert.Equal(2, durationRoot.GetProperty("run_count").GetInt32());
            Assert.True(durationRoot.GetProperty("truncated").GetBoolean());
            Assert.Equal("duration_ms_desc", durationRoot.GetProperty("order").GetString());

            /*
                The assertion the whole issue turns on. Newest-first ordering over the same three matches
                would lead with the 40,000 ms run at -10m and never reach the 50,000 ms one, which is exactly
                how a 114,331 ms run stayed invisible behind a page whose maximum was 19,064 ms. Slowest-first
                puts the heaviest run first even though it is the oldest.
            */
            var ranked = durationRoot.GetProperty("runs");
            Assert.Equal(50_000, ranked[0].GetProperty("duration_ms").GetDouble());
            Assert.Equal(40_000, ranked[1].GetProperty("duration_ms").GetDouble());

            /* ── 3. the reach fields describe the page, not the request ── */
            var reach = await DarlingMcpDataTools.GetCollectionLog(
                dataSource, FilterServerName, 24, 3, min_duration_ms: 20_000);
            var reachRoot = JsonDocument.Parse(reach).RootElement;

            /* Still the span REQUESTED, under its shipped name. */
            Assert.Equal(24, reachRoot.GetProperty("hours_back").GetInt32());
            Assert.False(reachRoot.GetProperty("truncated").GetBoolean());

            /*
                And the span REACHED. Under slowest-first the page runs 50,000 (-30m), 40,000 (-10m),
                30,000 (-20m) -- so the last element is -20m and neither end of the array is an end of the
                window. rows[^1] would report -20m as the oldest and rows[0] would report -30m as the newest;
                both are wrong, and both are what a lane reusing the time-ordered idiom would write.
            */
            Assert.Equal(t30, reachRoot.GetProperty("oldest_returned_collection_time").GetDateTime());
            Assert.Equal(t10, reachRoot.GetProperty("newest_returned_collection_time").GetDateTime());
            /* #4966, #5015: both bounds describe the window the page covers, so each names its instant as UTC, with the Z. A row's own time ends in Z too (#11216). */
            Assert.EndsWith("Z", reachRoot.GetProperty("oldest_returned_collection_time").GetString(), StringComparison.Ordinal);
            Assert.EndsWith("Z", reachRoot.GetProperty("newest_returned_collection_time").GetString(), StringComparison.Ordinal);
            Assert.EndsWith("Z", reachRoot.GetProperty("runs")[0].GetProperty("collection_time").GetString(), StringComparison.Ordinal);

            /* The last row really is neither, so the two assertions above cannot be passing by coincidence. */
            var last = reachRoot.GetProperty("runs")[2].GetProperty("collection_time").GetDateTime();
            Assert.Equal(t20, last);

            /* ── 4. a filter that matches nothing says so, and does NOT call the window quiet ── */
            var noMatch = await DarlingMcpDataTools.GetCollectionLog(
                dataSource, FilterServerName, 24, 200, collector_name: "plan_corection");
            var noMatchRoot = JsonDocument.Parse(noMatch).RootElement;
            Assert.Equal("empty", noMatchRoot.GetProperty("status").GetString());
            var noMatchText = noMatchRoot.GetProperty("message").GetString()!;

            /* The filter is named back, so a typo is diagnosable from the answer. */
            AssertFilteredEmptyNamesItsFilter(noMatchRoot, "plan_corection");

            /*
                And the two sentences this read already had must NOT be reachable here. Six rows sit in this
                window, so "genuinely quiet" would be false and "widen hours_back" would send the caller the
                wrong way -- a filtered read has not looked at the window and cannot describe it.
            */
            Assert.DoesNotContain("genuinely quiet", noMatchText, StringComparison.Ordinal);
            Assert.DoesNotContain("EVER", noMatchText, StringComparison.Ordinal);

            /* Positive control for those two negatives: the unfiltered read on this SAME server and window
               DOES reach the data path, so the assertions above are not passing against a server that has
               nothing. Without this, a broken fixture would satisfy every negative in this block. */
            var unfiltered = await DarlingMcpDataTools.GetCollectionLog(dataSource, FilterServerName, 24, 200);
            Assert.Equal(6, JsonDocument.Parse(unfiltered).RootElement.GetProperty("run_count").GetInt32());

            /* ── 5. a floor above every run is the same honest nothing, not a quiet window ── */
            var tooHigh = await DarlingMcpDataTools.GetCollectionLog(
                dataSource, FilterServerName, 24, 200, min_duration_ms: 999_999);
            var tooHighRoot = JsonDocument.Parse(tooHigh).RootElement;
            Assert.Equal("empty", tooHighRoot.GetProperty("status").GetString());
            Assert.DoesNotContain("genuinely quiet", tooHighRoot.GetProperty("message").GetString()!, StringComparison.Ordinal);

            /* ── 6. a floor of ZERO is a real request, not an absent one ── */
            var floorZero = await DarlingMcpDataTools.GetCollectionLog(
                dataSource, FilterServerName, 24, 200, min_duration_ms: 0);
            var zeroRoot = JsonDocument.Parse(floorZero).RootElement;
            Assert.Equal(6, zeroRoot.GetProperty("run_count").GetInt32());

            /* Every row admitted AND ranked by cost -- which is the only way to ask for that. */
            Assert.Equal("duration_ms_desc", zeroRoot.GetProperty("order").GetString());
            Assert.Equal(50_000, zeroRoot.GetProperty("runs")[0].GetProperty("duration_ms").GetDouble());

            /* ── 7. a negative floor is REFUSED, not read as "no floor" ── */
            var negative = await DarlingMcpDataTools.GetCollectionLog(
                dataSource, FilterServerName, 24, 200, min_duration_ms: -1);
            Assert.Contains("cannot be negative", negative, StringComparison.Ordinal);

            /* It is an error string, not a payload: silently accepting it would hand back a duration-ranked
               full page with nothing to say the filter did not apply. */
            Assert.DoesNotContain("\"runs\"", negative, StringComparison.Ordinal);

            /* ── 8. a NON-FINITE floor is refused too, and a negative test cannot see one ── */
            /*
                Every comparison against NaN is false and +Infinity < 0 is false, so both passed the
                original range check and came back as an empty, duration-RANKED page reporting
                "matched min_duration_ms NaN". All of them are reachable through /api/read: TryParse under
                NumberStyles.Float accepts the named literals AND accepts an oversized number like 1e400,
                which overflows to +Infinity rather than failing. Review found this after the lane had
                reasoned -- wrongly -- that no real surface could deliver one.
            */
            foreach (var unusable in new[] { double.NaN, double.PositiveInfinity, double.NegativeInfinity })
            {
                var refused = await DarlingMcpDataTools.GetCollectionLog(
                    dataSource, FilterServerName, 24, 200, min_duration_ms: unusable);

                Assert.Contains("must be a finite number", refused, StringComparison.Ordinal);
                Assert.DoesNotContain("\"runs\"", refused, StringComparison.Ordinal);

                /* And NOT the empty status: an unusable floor is a refusal, not a miss. */
                Assert.DoesNotContain("\"empty\"", refused, StringComparison.Ordinal);

                /* And not the no-matches MESSAGE either, which names the floor it applied and so reads as a
                   fact about the window. Asserted beside the status token because the two can drift: the
                   status is the branch, this sentence is what the caller actually reads. */
                Assert.DoesNotContain("matched min_duration_ms", refused, StringComparison.Ordinal);
            }

            /* Positive control for those negatives: a FINITE floor on the same read still returns a page,
               so the three assertions above are not passing against a read that refuses everything. */
            var finite = await DarlingMcpDataTools.GetCollectionLog(
                dataSource, FilterServerName, 24, 200, min_duration_ms: 20_000);
            Assert.Contains("\"runs\"", finite, StringComparison.Ordinal);

            /* ── 9. #3869: the status filter returns only matching statuses ── */
            /*
                The six rows seeded above are all SUCCESS, so the failures get their own two rows here: an
                ERROR and a PERMISSIONS, seeded NEWEST so a status filter cannot be confused with a reach
                effect, and cheap so the duration floor cannot reach them either. This is the shape the issue
                describes — failures are neither slow nor confined to one collector, which is exactly why the
                two shipped filters could not find them.
            */
            await SeedFilterStatusAsync(connection, ct, "wait_stats", t1, 9, "ERROR");
            await SeedFilterStatusAsync(connection, ct, "query_store", t2, 8, "PERMISSIONS");

            var byStatus = await DarlingMcpDataTools.GetCollectionLog(
                dataSource, FilterServerName, 24, 200, status: "ERROR");
            var statusRoot = JsonDocument.Parse(byStatus).RootElement;

            Assert.True(
                statusRoot.TryGetProperty("run_count", out _),
                "get_collection_log returned a status envelope, not a page, for a status the fixture holds — "
                + "the filter did not reach the SQL.");
            Assert.Equal(1, statusRoot.GetProperty("run_count").GetInt32());
            foreach (var run in statusRoot.GetProperty("runs").EnumerateArray())
                Assert.Equal("ERROR", run.GetProperty("status").GetString());

            /*
                The filter that produced the page rides the page, in the STORED spelling and under
                status_FILTER rather than status. The name is not cosmetic: McpHelpers.Status puts the miss
                word under `status` on this same tool's empty branch, so echoing the filter there would make
                one key read "empty" on a miss and "ERROR" on a hit. Asserted explicitly so a later lane
                renaming it to match its two neighbours has to read this.
            */
            Assert.Equal("ERROR", statusRoot.GetProperty("status_filter").GetString());
            Assert.False(
                statusRoot.TryGetProperty("status", out _),
                "a data-bearing collection-log page must not carry a top-level `status`: that key is the "
                + "miss word on the empty branch, and one key meaning two things by branch is the collision "
                + "status_filter exists to avoid.");

            /* Case-insensitive on the way in, canonical on the way out: UPPER($7) is what makes the stored
               vocabulary's casing the thing that matches, so a caller typing lowercase is not silently told
               there are no failures. */
            var lowerCase = await DarlingMcpDataTools.GetCollectionLog(
                dataSource, FilterServerName, 24, 200, status: "error");
            var lowerRoot = JsonDocument.Parse(lowerCase).RootElement;
            Assert.Equal(1, lowerRoot.GetProperty("run_count").GetInt32());
            Assert.Equal("ERROR", lowerRoot.GetProperty("status_filter").GetString());

            /* The failure-hunting read the issue was filed for: "any non-SUCCESS rows" is two calls, and
               each one reaches its rows past seven SUCCESS rows that a newest-first page would serve first. */
            var denied = await DarlingMcpDataTools.GetCollectionLog(
                dataSource, FilterServerName, 24, 200, status: "PERMISSIONS");
            Assert.Equal(1, JsonDocument.Parse(denied).RootElement.GetProperty("run_count").GetInt32());

            /* ── 10. #3869: an unknown status VALUE is refused, naming the accepted set ── */
            /*
                The assertion that matters most on this filter. An equality filter on a misspelled status
                returns an empty page, and on THIS tool an empty page reads as "no failures in the window" —
                a false negative handed to someone mid-incident. So it must be a refusal that names the set,
                the same loudness #3870 is giving an unknown ARGUMENT NAME.
            */
            var unknownStatus = await DarlingMcpDataTools.GetCollectionLog(
                dataSource, FilterServerName, 24, 200, status: "FAILURE");

            /* Asserted on the PARSED message, not the raw JSON: the house JsonOptions runs the default
               System.Text.Json encoder, which escapes an apostrophe to \u0027 on the wire, so a raw
               Contains over text carrying quotes can never match. Same read style as the combined-filter
               assert below. */
            using var unknownRoot = JsonDocument.Parse(unknownStatus);
            var unknownText = unknownRoot.RootElement.GetProperty("message").GetString()!;
            Assert.Contains("Invalid status value 'FAILURE'", unknownText, StringComparison.Ordinal);

            /* Every member of the vocabulary is named, so the caller can fix the call from the answer. */
            foreach (var accepted in EnumeratedCollectorDriver.CollectionLogStatuses)
                Assert.Contains(accepted, unknownText, StringComparison.Ordinal);

            /* And it is a refusal, not a page and not a miss: both of those would let the read pass for an
               answer about the window. */
            Assert.DoesNotContain("\"runs\"", unknownStatus, StringComparison.Ordinal);
            Assert.DoesNotContain("\"empty\"", unknownStatus, StringComparison.Ordinal);
            Assert.DoesNotContain("genuinely quiet", unknownStatus, StringComparison.Ordinal);

            /* ── 11. #3869: a VALID status with no matching rows is the honest empty, not a quiet window ── */
            var noSuchStatus = await DarlingMcpDataTools.GetCollectionLog(
                dataSource, FilterServerName, 24, 200, status: "SESSION_MISSING");
            var noSuchRoot = JsonDocument.Parse(noSuchStatus).RootElement;
            Assert.Equal("empty", noSuchRoot.GetProperty("status").GetString());
            var noSuchText = noSuchRoot.GetProperty("message").GetString()!;

            /* The filter is named back — through the shared describe helper, so the sentence says WHICH
               filter produced the nothing — and the window is not called quiet, because eight rows sit in
               it and a filtered read has not looked at the window at all. */
            AssertFilteredEmptyNamesItsFilter(noSuchRoot, "status SESSION_MISSING");
            Assert.DoesNotContain("genuinely quiet", noSuchText, StringComparison.Ordinal);

            /* ── 12. #3869: no status filter is unchanged behavior ── */
            /*
                The byte-identical pin. The default payload is what every shipped client already reads, so
                the new parameter must add exactly one key holding null and change nothing else — including
                the row set, which now contains the two failure rows because they are ordinary runs when
                nothing filters them out.
            */
            var unfilteredAfter = await DarlingMcpDataTools.GetCollectionLog(dataSource, FilterServerName, 24, 200);
            var afterRoot = JsonDocument.Parse(unfilteredAfter).RootElement;
            Assert.Equal(8, afterRoot.GetProperty("run_count").GetInt32());
            Assert.Equal("collection_time_desc", afterRoot.GetProperty("order").GetString());

            /* Null rather than absent, matching collector_name and min_duration_ms: the echo block says what
               produced the page, and a key that vanished when unset would make "no filter" and "a filter the
               payload forgot to mention" the same observation. */
            Assert.Equal(JsonValueKind.Null, afterRoot.GetProperty("status_filter").ValueKind);
            Assert.Equal(JsonValueKind.Null, afterRoot.GetProperty("collector_name").ValueKind);

            /* And the combination still filters in SQL ahead of the cap, so the three filters compose rather
               than the last one winning: one ERROR row exists, and it is a wait_stats row. */
            var combined = await DarlingMcpDataTools.GetCollectionLog(
                dataSource, FilterServerName, 24, 200, collector_name: "query_store", status: "ERROR");
            var combinedRoot = JsonDocument.Parse(combined).RootElement;
            Assert.Equal("empty", combinedRoot.GetProperty("status").GetString());

            /* Both filters named, so the caller can tell which half missed. */
            AssertFilteredEmptyNamesItsFilter(combinedRoot, "collector_name 'query_store'");
            AssertFilteredEmptyNamesItsFilter(combinedRoot, "status ERROR");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteFilterRowsAsync(cleanup, cleanupCt));
        }
    }

    private static DateTime MinutesAgo(int minutes) =>
        DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddMinutes(-minutes));

    private static DateTime HoursAgo(int hours) =>
        DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddHours(-hours));

    private static async Task SeedAsync(
        NpgsqlConnection connection, CancellationToken ct, string collector, DateTime collectionTimeUtc) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log
    (log_id, server_id, server_name, collector_name, collection_time,
     duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
            CollectionIdGenerator.Next(), ServerId, ServerName, collector,
            DarlingMcpTestData.Naive(collectionTimeUtc), 100, "SUCCESS", null, 10, 80, 20);

    /// <summary>The filter fixture's own sentinel, so its six rows cannot reach the empty-kinds test above
    /// (which asserts on a server that has never collected, a state any stray row destroys).</summary>
    private const int FilterServerId = -949553;

    /// <inheritdoc cref="FilterServerId"/>
    private const string FilterServerName = "collection-log-filters";

    private static async Task SeedFilterAsync(
        NpgsqlConnection connection, CancellationToken ct, string collector, DateTime collectionTimeUtc, double durationMs) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log
    (log_id, server_id, server_name, collector_name, collection_time,
     duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
            CollectionIdGenerator.Next(), FilterServerId, FilterServerName, collector,
            DarlingMcpTestData.Naive(collectionTimeUtc), durationMs, "SUCCESS", null, 10, durationMs * 0.8, durationMs * 0.2);

    /// <summary>
    /// <see cref="SeedFilterAsync"/> with the status spelled out, for #3869's filter (every row the two
    /// original filters needed was a SUCCESS, so the status was hardcoded there).
    ///
    /// <para>A separate seeder rather than a defaulted argument on that one: its six call sites read as
    /// "collector, time, duration", and adding a trailing parameter to a helper whose arguments are all
    /// positional numbers is how a later edit silently seeds a duration into a status.</para>
    /// </summary>
    private static async Task SeedFilterStatusAsync(
        NpgsqlConnection connection, CancellationToken ct, string collector, DateTime collectionTimeUtc,
        double durationMs, string status) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log
    (log_id, server_id, server_name, collector_name, collection_time,
     duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
            CollectionIdGenerator.Next(), FilterServerId, FilterServerName, collector,
            DarlingMcpTestData.Naive(collectionTimeUtc), durationMs, status, null, 0, durationMs * 0.8, durationMs * 0.2);

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_monitored_servers WHERE server_id = $1", ServerId);
    }

    /// <summary>
    /// #4966: a filtered nothing says nothing about the window as a whole, so it keeps its filter echo and its advice whether
    /// or not the window is cut. This fixture's rows are minutes old against a 24-hour window, so the window IS cut: asserting
    /// both makes the one branch it produces the branch under test, and the cut sentence must not replace the filtered one.
    /// </summary>
    private static void AssertFilteredEmptyNamesItsFilter(JsonElement root, string filterText)
    {
        var message = root.GetProperty("message").GetString()!;
        Assert.True(root.GetProperty("hints").GetProperty("window_truncated").GetBoolean());
        Assert.Contains(filterText, message, StringComparison.Ordinal);
        Assert.Contains("says nothing about the window as a whole", message, StringComparison.Ordinal);
        Assert.DoesNotContain("Nothing in the part of the window", message, StringComparison.Ordinal);
        Assert.DoesNotContain("Nothing was read", message, StringComparison.Ordinal);
    }

    private static async Task DeleteFilterRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", FilterServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", FilterServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_monitored_servers WHERE server_id = $1", FilterServerId);
    }

    /* #4966: the window-floor notice on the one-server form. The probe reads the log's own coverage and ignores the collector,
       status and duration filters on purpose: it says where the LOG starts, not where one filter's matches do. */
    private const string WindowCollector = "wait_stats";

    private static string WindowName(string window) => "collection-log-window-" + window;

    private static Task<string> CallWindowAsync(NpgsqlDataSource ds, string window, int hours, DateTime end, int? limit = null, string? collector = null) =>
        DarlingMcpDataTools.GetCollectionLog(ds, WindowName(window), hours, limit, as_of: WebDataStartNote.FormatWindowEnd(end), collector_name: collector);

    private static Task RunWindowAsync(string window, Func<NpgsqlConnection, NpgsqlDataSource, DateTime, Task> body) =>
        WindowFloorLiveHarness.RunAsync(ConnectionString, [WindowCollector], [WindowName(window)], [], body);

    private static Task SeedWindowAsync(NpgsqlConnection c, string window, DateTime created, DateTime? runsFrom, int step, DateTime end) =>
        WindowFloorLiveHarness.SeedServerAsync(c, WindowName(window), created, WindowCollector, runsFrom, step, end, [], TestContext.Current.CancellationToken);

    [Fact]
    public async Task ARunsAnswer_ForAServerAddedTwoDaysAgo_NamesWhereCoverageStarts_AndAPagedPageKeepsTheTwoFlagsApart_AgainstDevPostgres() =>
        await RunWindowAsync("added", async (c, ds, end) =>
        {
            var added = end.AddDays(-2);
            await SeedWindowAsync(c, "added", added, added, 30, end);

            /* limit 5 pages the answer: truncated is the PAGE's, window_truncated the store's, and neither moves the other. */
            var root = WindowFloorLiveHarness.Parse(await CallWindowAsync(ds, "added", 168, end, limit: 5));

            Assert.True(root.GetProperty("truncated").GetBoolean());
            Assert.True(root.GetProperty("window_truncated").GetBoolean());
            Assert.Equal(McpHelpers.FormatEffectiveStart(added), root.GetProperty("effective_start").GetString());
            Assert.EndsWith("Z", root.GetProperty("effective_start").GetString()!, StringComparison.Ordinal);
            Assert.Equal(DarlingMcpWindowNotice.Build(added, end.AddHours(-168), "collection_log").TruncationNote, root.GetProperty("truncation_note").GetString());
            Assert.False(root.TryGetProperty("effective_hours_back", out _));

            var names = root.EnumerateObject().Select(p => p.Name).ToList();
            Assert.Equal(["effective_start", "window_truncated", "truncation_note"], names.Skip(names.IndexOf("hours_back") + 1).Take(3));
        });

    [Fact]
    public async Task ARunsAnswer_WhoseFirstRunComesLate_IsCovered_AgainstDevPostgres() =>
        await RunWindowAsync("quiet", async (c, ds, end) =>
        {
            await SeedWindowAsync(c, "quiet", end.AddDays(-30), end.AddDays(-8), 60, end);

            var root = WindowFloorLiveHarness.Parse(await CallWindowAsync(ds, "quiet", 168, end, limit: 5));

            Assert.False(root.GetProperty("window_truncated").GetBoolean());
            Assert.Equal(System.Text.Json.JsonValueKind.Null, root.GetProperty("truncation_note").ValueKind);
            var effective = DateTime.Parse(root.GetProperty("effective_start").GetString()!, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.RoundtripKind);
            Assert.InRange((effective - end.AddHours(-168)).TotalSeconds, 0, 120);
        });

    [Fact]
    public async Task AnEmptyWindow_PastCoverage_CarriesHints_AndTheProbeIgnoresTheFilters_AgainstDevPostgres() =>
        await RunWindowAsync("empty", async (c, ds, end) =>
        {
            await SeedWindowAsync(c, "empty", end.AddDays(-10), end.AddDays(-2), 30, end);

            /* An hour after the server was registered and before its first run: the server has collected, but not in this window. */
            var past = WindowFloorLiveHarness.Parse(await CallWindowAsync(ds, "empty", 1, end.AddDays(-5)));
            Assert.Equal("unavailable", past.GetProperty("status").GetString());
            var hints = past.GetProperty("hints");
            Assert.Equal("not_held", hints.GetProperty("window_state").GetString());
            Assert.True(hints.GetProperty("window_truncated").GetBoolean());
            Assert.Equal(System.Text.Json.JsonValueKind.Null, hints.GetProperty("effective_start").ValueKind);
            Assert.Contains("no collection of collection_log", hints.GetProperty("truncation_note").GetString(), StringComparison.Ordinal);

            /* A filter that matches nothing: the probe does not apply it, so the hour the log covers is covered. */
            var filtered = WindowFloorLiveHarness.Parse(await CallWindowAsync(ds, "empty", 1, end, collector: "no_such_collector"));
            Assert.Equal("empty", filtered.GetProperty("status").GetString());
            Assert.False(filtered.GetProperty("hints").GetProperty("window_truncated").GetBoolean());
            Assert.Equal(McpHelpers.FormatEffectiveStart(end.AddHours(-1)), filtered.GetProperty("hints").GetProperty("effective_start").GetString());
            /* #4966: covered, so the filtered sentence keeps its own words instead of the cut sentence. */
            Assert.Contains("says nothing about the window as a whole", filtered.GetProperty("message").GetString()!, StringComparison.Ordinal);
        });

    [Fact]
    public async Task AServerThatNeverCollected_StaysBare_AgainstDevPostgres() =>
        await RunWindowAsync("never", async (c, ds, end) =>
        {
            await SeedWindowAsync(c, "never", end.AddDays(-2), null, 30, end);

            var root = WindowFloorLiveHarness.Parse(await CallWindowAsync(ds, "never", 168, end));

            Assert.Equal("unavailable", root.GetProperty("status").GetString());
            Assert.False(root.TryGetProperty("hints", out _));
        });

    [Fact]
    public async Task AShortWindow_WithRows_StartsNoProbe_AgainstDevPostgres() =>
        await RunWindowAsync("short", async (c, ds, end) =>
        {
            await SeedWindowAsync(c, "short", end.AddDays(-30), end.AddDays(-2), 30, end);
            var calls = 0;
            DarlingMcpWindowNotice.TestOnlyProbe = () => { calls++; return Task.FromResult<DateTime?>(null); };

            var root = WindowFloorLiveHarness.Parse(await CallWindowAsync(ds, "short", 1, end, limit: 5));

            Assert.Equal(0, calls);
            Assert.False(root.GetProperty("window_truncated").GetBoolean());
            Assert.True(root.GetProperty("run_count").GetInt32() > 0);
        });

    [Fact]
    public async Task AFailedProbe_CostsTheNotice_NeverTheRows_AgainstDevPostgres() =>
        await RunWindowAsync("probefail", async (c, ds, end) =>
        {
            await SeedWindowAsync(c, "probefail", end.AddDays(-10), end.AddDays(-2), 30, end);
            DarlingMcpWindowNotice.TestOnlyProbe = () => throw new TimeoutException("the probe's deadline passed");

            var root = WindowFloorLiveHarness.Parse(await CallWindowAsync(ds, "probefail", 168, end, limit: 5));
            Assert.False(root.TryGetProperty("status", out _));
            Assert.True(root.GetProperty("run_count").GetInt32() > 0);
            Assert.False(root.TryGetProperty("effective_start", out _));
            Assert.False(root.TryGetProperty("window_truncated", out _));
            Assert.False(root.TryGetProperty("truncation_note", out _));

            var empty = WindowFloorLiveHarness.Parse(await CallWindowAsync(ds, "probefail", 1, end.AddDays(-5)));
            /* #12948: an hour with no logged run was not watched, which needs no probe to say. */
            Assert.Equal("unavailable", empty.GetProperty("status").GetString());
            Assert.Equal("not_held", empty.GetProperty("hints").GetProperty("window_state").GetString());
        });
}
