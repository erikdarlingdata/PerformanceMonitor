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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12055: <c>get_pg_top_queries</c> carries, per statement, the three wait events the session wait sampler saw it in most, each with its share of the
/// statement's own samples. A statement the sampler did not see reads <c>waits</c> null with <c>waits_status</c> <c>no_samples</c>, never an empty list, and
/// a server where no sampler has recorded reads <c>sampler_off</c>.
/// </summary>
[Collection("live-postgres")]
public sealed class PgStatementWaitsDrilldownLiveTests
{
    private const int ServerId = -853991;
    private const string ServerName = "pg-statement-waits";
    private const int OffServerId = -853992;
    private const string OffServerName = "pg-statement-waits-off";
    private const int PartialServerId = -853993;
    private const string PartialServerName = "pg-statement-waits-partial";
    private const int FullServerId = -853994;
    private const string FullServerName = "pg-statement-waits-full";
    private const int InsightsServerId = -853997;
    private const string InsightsServerName = "pg-statement-waits-insights";
    private const int PermissionsServerId = -853998;
    private const string PermissionsServerName = "pg-statement-waits-pi-permissions";
    private const long LockedQueryId = 1301;
    private const long ReadingQueryId = 1302;
    private const long UnsampledQueryId = 1303;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task EachStatementCarriesItsTopThreeSampledWaitsWithTheirShare_AndAStatementTheSamplerNeverSawReadsNoSamplesNotAnEmptyList()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live statement waits test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await RegisterAsync(connection, ServerId, ServerName, ct);

            var t0 = LiveClock.NowNotAfterReal().AddMinutes(-30);
            var t1 = t0.AddMinutes(5);
            var t2 = t0.AddMinutes(10);

            foreach (var id in new[] { LockedQueryId, ReadingQueryId, UnsampledQueryId })
            {
                await SeedStatementAsync(connection, ct, ServerId, ServerName, t0, id, deltaCalls: 0, deltaMs: 0);
                await SeedStatementAsync(connection, ct, ServerId, ServerName, t2, id, deltaCalls: 10, deltaMs: 1_000);
            }

            /* The sampler's counters are cumulative, and the window is read newest against oldest. The first collection holds a head start (100 Lock samples) so
               a read that took the newest figure whole would give 160 and not the 60 that happened inside the window. */
            await SeedWaitAsync(connection, ct, t0, "Lock", "relation", LockedQueryId, 100);
            await SeedWaitAsync(connection, ct, t1, "Lock", "relation", LockedQueryId, 130);
            await SeedWaitAsync(connection, ct, t2, "Lock", "relation", LockedQueryId, 160);
            /* The same statement waited in three more events: IO 30 samples, CPU 10, LWLock 5. 105 samples in all, so Lock is 57.1%, IO 28.6%, CPU 9.5%,
               and the fourth event (5) is below the cut. */
            await SeedWaitAsync(connection, ct, t0, "IO", "DataFileRead", LockedQueryId, 0);
            await SeedWaitAsync(connection, ct, t2, "IO", "DataFileRead", LockedQueryId, 30);
            await SeedWaitAsync(connection, ct, t0, "CPU", "Running", LockedQueryId, 0);
            await SeedWaitAsync(connection, ct, t2, "CPU", "Running", LockedQueryId, 10);
            await SeedWaitAsync(connection, ct, t0, "LWLock", "WALWrite", LockedQueryId, 0);
            await SeedWaitAsync(connection, ct, t2, "LWLock", "WALWrite", LockedQueryId, 5);
            /* Wait for another statement under the same event as the first: it must not leak into this one's share. */
            await SeedWaitAsync(connection, ct, t0, "Lock", "relation", ReadingQueryId, 0);
            await SeedWaitAsync(connection, ct, t2, "Lock", "relation", ReadingQueryId, 20);
            await SeedWaitAsync(connection, ct, t0, "Client", "ClientRead", ReadingQueryId, 0);
            await SeedWaitAsync(connection, ct, t2, "Client", "ClientRead", ReadingQueryId, 60);
            /* A series that did not move in the window is not a wait that happened in it. */
            await SeedWaitAsync(connection, ct, t0, "Timeout", "PgSleep", ReadingQueryId, 500);
            await SeedWaitAsync(connection, ct, t2, "Timeout", "PgSleep", ReadingQueryId, 500);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES ($1, 'pg_wait_sampling', 'instrument', $2, $3)",
                ServerId, PgWaitInstrument.ServiceSampled, DarlingMcpTestData.Naive(t2));

            var root = JsonDocument.Parse(await DarlingMcpPgStatementTools.GetPgTopQueries(dataSource, ServerName, 5)).RootElement;
            Assert.False(root.TryGetProperty("status", out var status) && status.GetString() == "error", $"the read threw instead of executing: {root}");
            var rows = root.GetProperty("queries").EnumerateArray().ToArray();
            JsonElement Row(long id) => rows.Single(r => r.GetProperty("queryid").GetString() == id.ToString());

            var locked = Row(LockedQueryId);
            Assert.Equal("ok", locked.GetProperty("waits_status").GetString());
            Assert.Equal(105, locked.GetProperty("waits_samples").GetInt64());
            var lockedWaits = locked.GetProperty("waits").EnumerateArray().ToArray();
            Assert.Equal(3, lockedWaits.Length);
            Assert.Equal(new[] { "Lock:relation", "IO:DataFileRead", "CPU:Running" },
                lockedWaits.Select(w => w.GetProperty("event_type").GetString() + ":" + w.GetProperty("event").GetString()).ToArray());
            Assert.Equal(new[] { 60L, 30L, 10L }, lockedWaits.Select(w => w.GetProperty("samples").GetInt64()).ToArray());
            Assert.Equal(new[] { 57.1, 28.6, 9.5 }, lockedWaits.Select(w => w.GetProperty("pct_of_statement_samples").GetDouble()).ToArray());

            var reading = Row(ReadingQueryId);
            Assert.Equal("ok", reading.GetProperty("waits_status").GetString());
            Assert.Equal(80, reading.GetProperty("waits_samples").GetInt64());
            var readingWaits = reading.GetProperty("waits").EnumerateArray().ToArray();
            Assert.Equal(2, readingWaits.Length);
            Assert.Equal("Client", readingWaits[0].GetProperty("event_type").GetString());
            Assert.Equal(75.0, readingWaits[0].GetProperty("pct_of_statement_samples").GetDouble());
            Assert.Equal("Lock", readingWaits[1].GetProperty("event_type").GetString());
            Assert.Equal(25.0, readingWaits[1].GetProperty("pct_of_statement_samples").GetDouble());

            var unsampled = Row(UnsampledQueryId);
            Assert.Equal(JsonValueKind.Null, unsampled.GetProperty("waits").ValueKind);
            Assert.Equal(JsonValueKind.Null, unsampled.GetProperty("waits_samples").ValueKind);
            Assert.Equal("no_samples", unsampled.GetProperty("waits_status").GetString());

            Assert.Equal("ok", root.GetProperty("waits_source").GetProperty("status").GetString());
            Assert.Equal(PgWaitInstrument.ServiceSampled, root.GetProperty("waits_source").GetProperty("instrument").GetString());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task AServerWhereNoSamplerHasRecorded_ReadsSamplerOffOnEveryStatement_NotNoSamples()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live statement waits test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await RegisterAsync(connection, OffServerId, OffServerName, ct);
            var t0 = LiveClock.NowNotAfterReal().AddMinutes(-30);
            await SeedStatementAsync(connection, ct, OffServerId, OffServerName, t0, LockedQueryId, deltaCalls: 0, deltaMs: 0);
            await SeedStatementAsync(connection, ct, OffServerId, OffServerName, t0.AddMinutes(10), LockedQueryId, deltaCalls: 10, deltaMs: 1_000);

            var root = JsonDocument.Parse(await DarlingMcpPgStatementTools.GetPgTopQueries(dataSource, OffServerName, 5)).RootElement;
            Assert.False(root.TryGetProperty("status", out var status) && status.GetString() == "error", $"the read threw instead of executing: {root}");
            var row = root.GetProperty("queries").EnumerateArray().Single();
            Assert.Equal(JsonValueKind.Null, row.GetProperty("waits").ValueKind);
            Assert.Equal("sampler_off", row.GetProperty("waits_status").GetString());
            Assert.Equal("sampler_off", root.GetProperty("waits_source").GetProperty("status").GetString());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #12055 review fix 1: the instrument row is kept forever. A sampler that ran once, stopped before the window and left no reading in it is off for the window,
    /// not a sampler that ran and saw nothing of these statements.
    /// </summary>
    [Fact]
    public async Task ASamplerThatRecordedBeforeTheWindowAndMadeNoReadingInIt_ReadsSamplerOff_NotNoSamples()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live statement waits test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await RegisterAsync(connection, OffServerId, OffServerName, ct);
            var t0 = LiveClock.NowNotAfterReal().AddMinutes(-30);
            await SeedStatementAsync(connection, ct, OffServerId, OffServerName, t0, LockedQueryId, deltaCalls: 0, deltaMs: 0);
            await SeedStatementAsync(connection, ct, OffServerId, OffServerName, t0.AddMinutes(10), LockedQueryId, deltaCalls: 10, deltaMs: 1_000);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES ($1, 'pg_wait_sampling', 'instrument', $2, $3)",
                OffServerId, PgWaitInstrument.ServiceSampled, DarlingMcpTestData.Naive(t0.AddDays(-10)));

            var root = JsonDocument.Parse(await DarlingMcpPgStatementTools.GetPgTopQueries(dataSource, OffServerName, 5)).RootElement;
            Assert.False(root.TryGetProperty("status", out var status) && status.GetString() == "error", $"the read threw instead of executing: {root}");
            var row = root.GetProperty("queries").EnumerateArray().Single();
            Assert.Equal("sampler_off", row.GetProperty("waits_status").GetString());
            Assert.Equal("sampler_off", root.GetProperty("waits_source").GetProperty("status").GetString());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #12055 review fixes 2 and 3: a sampler whose readings begin 30 minutes into a 5 hour window says the window is partial and from when. Its first collection is
    /// a sampler capture, which holds a series only when it moved, so a series first seen mid-window is differenced from its first reading, and a series with one
    /// reading has nothing to difference and no wait in the window. Both tools read the same statement text, so get_pg_wait_sampling is asserted on the same rows.
    /// </summary>
    [Fact]
    public async Task ASamplerStartingMidWindow_FlagsPartialWindow_AndASeriesFirstSeenThereIsDifferencedFromItsFirstReading()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live statement waits test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await RegisterAsync(connection, PartialServerId, PartialServerName, ct);
            var t0 = LiveClock.NowNotAfterReal().AddMinutes(-30);
            var t1 = t0.AddMinutes(5);
            var t2 = t0.AddMinutes(10);
            foreach (var id in new[] { LockedQueryId, ReadingQueryId, UnsampledQueryId })
            {
                await SeedStatementAsync(connection, ct, PartialServerId, PartialServerName, t0, id, deltaCalls: 0, deltaMs: 0);
                await SeedStatementAsync(connection, ct, PartialServerId, PartialServerName, t2, id, deltaCalls: 10, deltaMs: 1_000);
            }

            /* The only series in the first collection, 60 samples inside the window. */
            await SeedWaitAsync(connection, ct, t0, "Lock", "relation", LockedQueryId, 100, PartialServerId, PartialServerName);
            await SeedWaitAsync(connection, ct, t1, "Lock", "relation", LockedQueryId, 130, PartialServerId, PartialServerName);
            await SeedWaitAsync(connection, ct, t2, "Lock", "relation", LockedQueryId, 160, PartialServerId, PartialServerName);
            /* First seen at t1: the first collection is a sampler capture that need not hold it, so its 40 is the base and 30 samples were made after it. */
            await SeedWaitAsync(connection, ct, t1, "IO", "DataFileRead", ReadingQueryId, 40, PartialServerId, PartialServerName);
            await SeedWaitAsync(connection, ct, t2, "IO", "DataFileRead", ReadingQueryId, 70, PartialServerId, PartialServerName);
            /* One reading, at t2: nothing to difference it from, so no wait in the window. */
            await SeedWaitAsync(connection, ct, t2, "LWLock", "WALWrite", UnsampledQueryId, 25, PartialServerId, PartialServerName);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES ($1, 'pg_wait_sampling', 'instrument', $2, $3)",
                PartialServerId, PgWaitInstrument.ServiceSampled, DarlingMcpTestData.Naive(t2));

            var root = JsonDocument.Parse(await DarlingMcpPgStatementTools.GetPgTopQueries(dataSource, PartialServerName, 5)).RootElement;
            Assert.False(root.TryGetProperty("status", out var status) && status.GetString() == "error", $"the read threw instead of executing: {root}");
            var rows = root.GetProperty("queries").EnumerateArray().ToArray();
            JsonElement Row(long id) => rows.Single(r => r.GetProperty("queryid").GetString() == id.ToString());

            Assert.Equal(60, Row(LockedQueryId).GetProperty("waits_samples").GetInt64());
            Assert.Equal(30, Row(ReadingQueryId).GetProperty("waits_samples").GetInt64());
            var lone = Row(UnsampledQueryId);
            Assert.Equal("no_samples", lone.GetProperty("waits_status").GetString());
            Assert.Equal(JsonValueKind.Null, lone.GetProperty("waits_samples").ValueKind);

            var source = root.GetProperty("waits_source");
            Assert.Equal("ok", source.GetProperty("status").GetString());
            Assert.True(source.GetProperty("partial_window").GetBoolean());
            Assert.Equal(t0, source.GetProperty("covered_from_utc").GetDateTime().ToUniversalTime());

            var page = await DarlingPgWaitSamplingReader.GetPgWaitSamplingPageAsync(dataSource, PartialServerId, t0.AddHours(-5), t2.AddMinutes(1), 50, ct);
            Assert.Equal(
                new[] { ("Lock", 60L), ("IO", 30L) }.OrderBy(x => x.Item1).ToArray(),
                page.Rows.Select(r => (r.EventType!, r.SampleCount)).OrderBy(x => x.Item1).ToArray());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>A sampler whose first collection is inside one cadence of the window's start covers the window: no partial flag.</summary>
    [Fact]
    public async Task ASamplerThatCoversTheWholeWindow_DoesNotFlagPartialWindow()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live statement waits test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await RegisterAsync(connection, FullServerId, FullServerName, ct);
            var first = LiveClock.NowNotAfterReal().AddHours(-5).AddMinutes(2);
            var last = first.AddHours(4);
            await SeedStatementAsync(connection, ct, FullServerId, FullServerName, first, LockedQueryId, deltaCalls: 0, deltaMs: 0);
            await SeedStatementAsync(connection, ct, FullServerId, FullServerName, last, LockedQueryId, deltaCalls: 10, deltaMs: 1_000);
            await SeedWaitAsync(connection, ct, first, "Lock", "relation", LockedQueryId, 50, FullServerId, FullServerName);
            await SeedWaitAsync(connection, ct, last, "Lock", "relation", LockedQueryId, 80, FullServerId, FullServerName);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES ($1, 'pg_wait_sampling', 'instrument', $2, $3)",
                FullServerId, PgWaitInstrument.ServiceSampled, DarlingMcpTestData.Naive(last));

            var root = JsonDocument.Parse(await DarlingMcpPgStatementTools.GetPgTopQueries(dataSource, FullServerName, 5)).RootElement;
            Assert.False(root.TryGetProperty("status", out var status) && status.GetString() == "error", $"the read threw instead of executing: {root}");
            var source = root.GetProperty("waits_source");
            Assert.Equal("ok", source.GetProperty("status").GetString());
            Assert.False(source.GetProperty("partial_window").GetBoolean());
            Assert.Equal(30, root.GetProperty("queries").EnumerateArray().Single().GetProperty("waits_samples").GetInt64());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #12055: an Aurora target with Performance Insights rows in the window. Its rows are keyed by Performance Insights' own statement id, so they never join to a statement row: the
    /// answer says <c>not_joined</c>, and each statement's waits are the sampler's alone (nothing is added from Performance Insights). A window with no Performance Insights rows and a newest
    /// run that lacked the grant says <c>permissions</c>.
    /// </summary>
    [Fact]
    public async Task PerformanceInsightsRowsInTheWindow_ReadNotJoined_WithTheSamplersWaitsAlone_AndARefusedGrantReadsPermissions()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live statement waits test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            var t0 = LiveClock.NowNotAfterReal().AddMinutes(-30);
            var t2 = t0.AddMinutes(10);
            foreach (var (id, name) in new[] { (InsightsServerId, InsightsServerName), (PermissionsServerId, PermissionsServerName) })
            {
                await RegisterAsync(connection, id, name, ct);
                await SeedStatementAsync(connection, ct, id, name, t0, LockedQueryId, deltaCalls: 0, deltaMs: 0);
                await SeedStatementAsync(connection, ct, id, name, t2, LockedQueryId, deltaCalls: 10, deltaMs: 1_000);
                await SeedWaitAsync(connection, ct, t0, "Lock", "relation", LockedQueryId, 100, id, name);
                await SeedWaitAsync(connection, ct, t2, "Lock", "relation", LockedQueryId, 160, id, name);
            }

            /* Performance Insights' statement id is its own (db.sql_tokenized.id), a string no queryid equals, and its load in the window is far above the sampler's 60 samples. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collect.pg_wait_insights
                      (collection_id, collection_time, server_id, server_name, window_start, window_end, sql_id, sql_text, wait_event_type, wait_event, active_sessions)
                  VALUES ($1, $2, $3, $4, $5, $6, 'PISTATEMENT01', 'SELECT 1', 'Lock', 'relation', 2.5)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(t2), InsightsServerId, InsightsServerName,
                DarlingMcpTestData.Naive(t2.AddMinutes(-1)), DarlingMcpTestData.Naive(t2));
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
                  VALUES ($1, $2, $3, 'pg_wait_insights', $4, 12, 'PERMISSIONS', 0)",
                CollectionIdGenerator.Next(), PermissionsServerId, PermissionsServerName, DarlingMcpTestData.Naive(t2));

            var joined = JsonDocument.Parse(await DarlingMcpPgStatementTools.GetPgTopQueries(dataSource, InsightsServerName, 5)).RootElement;
            Assert.False(joined.TryGetProperty("status", out var joinedStatus) && joinedStatus.GetString() == "error", $"the read threw instead of executing: {joined}");
            var source = joined.GetProperty("waits_source");
            Assert.Equal("sampler", source.GetProperty("source").GetString());
            Assert.Equal("not_joined", source.GetProperty("performance_insights").GetProperty("status").GetString());
            var row = joined.GetProperty("queries").EnumerateArray().Single();
            Assert.Equal(60, row.GetProperty("waits_samples").GetInt64());
            var wait = Assert.Single(row.GetProperty("waits").EnumerateArray());
            Assert.Equal(60, wait.GetProperty("samples").GetInt64());

            var refused = JsonDocument.Parse(await DarlingMcpPgStatementTools.GetPgTopQueries(dataSource, PermissionsServerName, 5)).RootElement;
            var refusedInsights = refused.GetProperty("waits_source").GetProperty("performance_insights");
            Assert.Equal("permissions", refusedInsights.GetProperty("status").GetString());
            Assert.Contains("pi:DescribeDimensionKeys", refusedInsights.GetProperty("note").GetString());
            Assert.Equal(60, refused.GetProperty("queries").EnumerateArray().Single().GetProperty("waits_samples").GetInt64());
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
        NpgsqlConnection connection, CancellationToken ct, DateTime collectionTimeUtc, string eventType, string eventName, long queryId, long sampleCount,
        int serverId = ServerId, string serverName = ServerName) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_wait_sampling
    (collection_id, collection_time, server_id, server_name, event_type, event, query_id, sample_count, profile_period_ms, backend_count, sampled_ms)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 1000, 2, 30000)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectionTimeUtc), serverId, serverName, eventType, eventName, queryId, sampleCount);

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var id in new[] { ServerId, OffServerId, PartialServerId, FullServerId, InsightsServerId, PermissionsServerId })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.pg_wait_insights WHERE server_id = $1", id);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", id);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_wait_sampling WHERE server_id = $1", id);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collector_state WHERE server_id = $1", id);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_statement_stats WHERE server_id = $1", id);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_statement_text WHERE server_id = $1", id);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", id);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_monitored_servers WHERE server_id = $1", id);
        }
    }
}
