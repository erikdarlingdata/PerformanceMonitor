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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12201: the desktop Viewer's top-queries read carries each statement's top sampled waits, from the read the <c>get_pg_top_queries</c> tool uses (#12055). A statement
/// the sampler saw reads its events, a statement it did not see reads no samples, and a server where no sampler has recorded reads sampler off: the grid cell says
/// which, never a blank that reads as "no waits".
/// </summary>
[Collection("live-postgres")]
public sealed class ViewerPgTopQueriesWaitsLiveTests
{
    private const int SampledServerId = -853995;
    private const string SampledServerName = "pg-viewer-waits";
    private const int OffServerId = -853996;
    private const string OffServerName = "pg-viewer-waits-off";
    private const long LockedQueryId = 1401;
    private const long UnsampledQueryId = 1402;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task AStatementTheSamplerSawCarriesItsTopWaitsInTheViewerRow_AndOneItDidNotSeeReadsNoSamples()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live Viewer waits test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            await RegisterAsync(connection, SampledServerId, SampledServerName, ct);
            var t0 = LiveClock.NowNotAfterReal().AddMinutes(-30);
            var t2 = t0.AddMinutes(10);
            foreach (var id in new[] { LockedQueryId, UnsampledQueryId })
            {
                await SeedStatementAsync(connection, ct, SampledServerId, SampledServerName, t0, id, deltaCalls: 0, deltaMs: 0);
                await SeedStatementAsync(connection, ct, SampledServerId, SampledServerName, t2, id, deltaCalls: 10, deltaMs: 1_000);
            }

            /* 80 Lock samples, 20 IO and 20 CPU inside (a tie reads in name order, CPU before IO) the window (the counters are cumulative: the head start of 100 is not the window's). */
            await SeedWaitAsync(connection, ct, SampledServerId, SampledServerName, t0, "Lock", "relation", LockedQueryId, 100);
            await SeedWaitAsync(connection, ct, SampledServerId, SampledServerName, t2, "Lock", "relation", LockedQueryId, 180);
            await SeedWaitAsync(connection, ct, SampledServerId, SampledServerName, t0, "IO", "DataFileRead", LockedQueryId, 0);
            await SeedWaitAsync(connection, ct, SampledServerId, SampledServerName, t2, "IO", "DataFileRead", LockedQueryId, 20);
            await SeedWaitAsync(connection, ct, SampledServerId, SampledServerName, t0, "CPU", "Running", LockedQueryId, 0);
            await SeedWaitAsync(connection, ct, SampledServerId, SampledServerName, t2, "CPU", "Running", LockedQueryId, 20);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES ($1, 'pg_wait_sampling', 'instrument', $2, $3)",
                SampledServerId, PgWaitInstrument.ServiceSampled, DarlingMcpTestData.Naive(t2));

            await using var viewer = new ViewerDataService(cs!);
            var timer = new ViewerLoadTimer();
            var rows = (await viewer.GetPgTopQueriesAsync(SampledServerId, t0.AddMinutes(-5), t2.AddMinutes(5), timer: timer, cancellationToken: ct)).Rows;

            /* #13854: the slow-load line times the statements and their waits apart. */
            Assert.Equal(new[] { ViewerDataService.PgTopQueriesPhase, ViewerDataService.PgTopQueriesWaitsPhase }, timer.TrackedNames);

            var locked = rows.Single(r => r.QueryId == LockedQueryId);
            Assert.NotNull(locked.TopWaits);
            Assert.Equal("ok", locked.TopWaits!.Status);
            Assert.Equal(120, locked.TopWaits.Samples);
            Assert.Equal(new[] { "Lock:relation", "CPU:Running", "IO:DataFileRead" }, locked.TopWaits.Top.Select(w => w.EventType + ":" + w.Event).ToArray());
            Assert.Equal(new[] { 80L, 20L, 20L }, locked.TopWaits.Top.Select(w => w.SampleCount).ToArray());

            string Share(double pct) => pct.ToString("N1", CultureInfo.CurrentCulture) + "%";
            Assert.Equal($"Lock:relation {Share(66.7)}, CPU {Share(16.7)}, IO:DataFileRead {Share(16.7)}", PgDisplay.Statement(locked).TopWaits);

            var unsampled = rows.Single(r => r.QueryId == UnsampledQueryId);
            Assert.Equal("no_samples", unsampled.TopWaits!.Status);
            Assert.Empty(unsampled.TopWaits.Top);
            Assert.Equal("No samples", PgDisplay.Statement(unsampled).TopWaits);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task AServerWhereNoSamplerHasRecorded_ReadsSamplerOffInTheViewerRow_NotABlank()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live Viewer waits test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            await RegisterAsync(connection, OffServerId, OffServerName, ct);
            var t0 = LiveClock.NowNotAfterReal().AddMinutes(-30);
            await SeedStatementAsync(connection, ct, OffServerId, OffServerName, t0, LockedQueryId, deltaCalls: 0, deltaMs: 0);
            await SeedStatementAsync(connection, ct, OffServerId, OffServerName, t0.AddMinutes(10), LockedQueryId, deltaCalls: 10, deltaMs: 1_000);

            await using var viewer = new ViewerDataService(cs!);
            var row = Assert.Single((await viewer.GetPgTopQueriesAsync(OffServerId, t0.AddMinutes(-5), t0.AddMinutes(15), cancellationToken: ct)).Rows);

            Assert.NotNull(row.TopWaits);
            Assert.Equal("sampler_off", row.TopWaits!.Status);
            Assert.Empty(row.TopWaits.Top);
            Assert.Equal("Sampler off", PgDisplay.Statement(row).TopWaits);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #12201: the waits read is an addition to the statement list. When it throws (here a lock on the sampler's table outlasts the connection's lock timeout), every row
    /// still loads and its cell reads Unreadable, never a blank or a dash.
    /// </summary>
    [Fact]
    public async Task WhenTheWaitsReadThrows_EveryRowStillLoadsAndReadsUnreadable()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live Viewer waits test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            await RegisterAsync(connection, SampledServerId, SampledServerName, ct);
            var t0 = LiveClock.NowNotAfterReal().AddMinutes(-30);
            var t2 = t0.AddMinutes(10);
            foreach (var id in new[] { LockedQueryId, UnsampledQueryId })
            {
                await SeedStatementAsync(connection, ct, SampledServerId, SampledServerName, t0, id, deltaCalls: 0, deltaMs: 0);
                await SeedStatementAsync(connection, ct, SampledServerId, SampledServerName, t2, id, deltaCalls: 10, deltaMs: 1_000);
            }

            await SeedWaitAsync(connection, ct, SampledServerId, SampledServerName, t0, "Lock", "relation", LockedQueryId, 0);
            await SeedWaitAsync(connection, ct, SampledServerId, SampledServerName, t2, "Lock", "relation", LockedQueryId, 80);

            /* The statement read never touches the sampler's table, so a lock another session holds on it stops only the waits read, and the connection's lock timeout turns the wait into an error. */
            var viewerConnection = new NpgsqlConnectionStringBuilder(cs) { Options = "-c lock_timeout=500" }.ToString();
            List<DarlingPgStatementReader.PgStatementRow> rows;
            /* The seeding connection holds the lock: it is the one whose search path the migration set, so the table name resolves on it. */
            {
                await using var transaction = await connection.BeginTransactionAsync(ct);
                await DarlingMcpTestData.ExecAsync(connection, ct, "LOCK TABLE pg_wait_sampling IN ACCESS EXCLUSIVE MODE");

                await using var viewer = new ViewerDataService(viewerConnection);
                rows = (await viewer.GetPgTopQueriesAsync(SampledServerId, t0.AddMinutes(-5), t2.AddMinutes(5), cancellationToken: ct)).Rows;
                await transaction.RollbackAsync(ct);
            }

            Assert.Equal(new[] { LockedQueryId, UnsampledQueryId }.Order().ToArray(), rows.Select(r => r.QueryId).Order().ToArray());
            Assert.All(rows, r =>
            {
                Assert.Equal("unreadable", r.TopWaits!.Status);
                Assert.Equal("Unreadable", PgDisplay.Statement(r).TopWaits);
            });
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>#12201: a caller whose grid is hidden (the "By statement" view) asks for no waits: the rows load with no waits read, and the cell is the dash that means the read was not made.</summary>
    [Fact]
    public async Task WhenTheCallerAsksForNoWaits_TheRowsLoadWithNoWaitsRead()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live Viewer waits test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            await RegisterAsync(connection, SampledServerId, SampledServerName, ct);
            var t0 = LiveClock.NowNotAfterReal().AddMinutes(-30);
            var t2 = t0.AddMinutes(10);
            await SeedStatementAsync(connection, ct, SampledServerId, SampledServerName, t0, LockedQueryId, deltaCalls: 0, deltaMs: 0);
            await SeedStatementAsync(connection, ct, SampledServerId, SampledServerName, t2, LockedQueryId, deltaCalls: 10, deltaMs: 1_000);
            await SeedWaitAsync(connection, ct, SampledServerId, SampledServerName, t0, "Lock", "relation", LockedQueryId, 0);
            await SeedWaitAsync(connection, ct, SampledServerId, SampledServerName, t2, "Lock", "relation", LockedQueryId, 80);

            await using var viewer = new ViewerDataService(cs!);
            var timer = new ViewerLoadTimer();
            var row = Assert.Single((await viewer.GetPgTopQueriesAsync(SampledServerId, t0.AddMinutes(-5), t2.AddMinutes(5), withWaits: false, timer: timer, cancellationToken: ct)).Rows);
            Assert.Equal(new[] { ViewerDataService.PgTopQueriesPhase }, timer.TrackedNames);

            Assert.Null(row.TopWaits);
            Assert.Equal(PgDisplay.NotApplicableText, PgDisplay.Statement(row).TopWaits);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #12055: the read says whether Performance Insights holds rows for the window, from the table the get_pg_top_queries tool probes. A window with rows reads true and the Viewer's
    /// note says so, while the statement's waits stay the sampler's alone. A window with none reads false and the note is null.
    /// </summary>
    [Fact]
    public async Task PerformanceInsightsRowsInTheWindow_ReadTrue_AndTheNoteSaysSo_WhileTheWaitsStayTheSamplers()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live Viewer waits test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            await RegisterAsync(connection, SampledServerId, SampledServerName, ct);
            var t0 = LiveClock.NowNotAfterReal().AddMinutes(-30);
            var t2 = t0.AddMinutes(10);
            await SeedStatementAsync(connection, ct, SampledServerId, SampledServerName, t0, LockedQueryId, deltaCalls: 0, deltaMs: 0);
            await SeedStatementAsync(connection, ct, SampledServerId, SampledServerName, t2, LockedQueryId, deltaCalls: 10, deltaMs: 1_000);
            await SeedWaitAsync(connection, ct, SampledServerId, SampledServerName, t0, "Lock", "relation", LockedQueryId, 100);
            await SeedWaitAsync(connection, ct, SampledServerId, SampledServerName, t2, "Lock", "relation", LockedQueryId, 160);

            await using var viewer = new ViewerDataService(cs!);
            var without = await viewer.GetPgTopQueriesAsync(SampledServerId, t0.AddMinutes(-5), t2.AddMinutes(5), cancellationToken: ct);
            Assert.False(without.Waits!.InsightsRows);
            Assert.Null(PgDisplay.InsightsNotJoinedNote(without.Waits));

            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collect.pg_wait_insights
                      (collection_id, collection_time, server_id, server_name, window_start, window_end, sql_id, sql_text, wait_event_type, wait_event, active_sessions)
                  VALUES ($1, $2, $3, $4, $5, $6, 'PISTATEMENT01', 'SELECT 1', 'Lock', 'relation', 2.5)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(t2), SampledServerId, SampledServerName,
                DarlingMcpTestData.Naive(t2.AddMinutes(-1)), DarlingMcpTestData.Naive(t2));

            var with = await viewer.GetPgTopQueriesAsync(SampledServerId, t0.AddMinutes(-5), t2.AddMinutes(5), cancellationToken: ct);
            Assert.True(with.Waits!.InsightsRows);
            Assert.Contains("Performance Insights has waits for this window", PgDisplay.InsightsNotJoinedNote(with.Waits));
            var row = Assert.Single(with.Rows);
            Assert.Equal(60, row.TopWaits!.Samples);
            Assert.StartsWith("Lock:relation ", PgDisplay.Statement(row).TopWaits);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task RegisterAsync(NpgsqlConnection connection, int serverId, string serverName, CancellationToken ct)
    {
        await DarlingMcpTestData.RegisterServerAsync(connection, serverId, serverName, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", serverId, MonitoredEngineKind.Postgres);
    }

    private static async Task SeedStatementAsync(
        NpgsqlConnection connection, CancellationToken ct, int serverId, string serverName, DateTime collectionTimeUtc, long queryId, long deltaCalls, long deltaMs) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_statement_stats
    (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel,
     calls, total_exec_time_ms, max_exec_time_ms, rows_returned, delta_calls, delta_total_exec_time_ms, delta_rows)
VALUES ($1, $2, $3, $4, $5, 16384, 10, TRUE, 100, 5000, 91.5, 250, $6, $7, 0)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectionTimeUtc), serverId, serverName, queryId, deltaCalls, deltaMs);

    private static async Task SeedWaitAsync(
        NpgsqlConnection connection, CancellationToken ct, int serverId, string serverName, DateTime collectionTimeUtc, string eventType, string eventName, long queryId, long sampleCount) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_wait_sampling
    (collection_id, collection_time, server_id, server_name, event_type, event, query_id, sample_count, profile_period_ms, backend_count, sampled_ms)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 1000, 2, 30000)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectionTimeUtc), serverId, serverName, eventType, eventName, queryId, sampleCount);

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var id in new[] { SampledServerId, OffServerId })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.pg_wait_insights WHERE server_id = $1", id);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_wait_sampling WHERE server_id = $1", id);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collector_state WHERE server_id = $1", id);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_statement_stats WHERE server_id = $1", id);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_statement_text WHERE server_id = $1", id);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", id);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_monitored_servers WHERE server_id = $1", id);
        }
    }
}
