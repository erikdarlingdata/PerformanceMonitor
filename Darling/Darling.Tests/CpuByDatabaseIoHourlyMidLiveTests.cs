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
/// #11775: <c>get_cpu_by_database</c> on a raw window reads the whole hours of the window from the io hourly rollups (statements and procedures,
/// each with its own floor and ceiling) and the raw rows only around them, and its answer is the raw-only read's, field for field.
///
/// <para><b>The reference</b> is the same tool call with the mid switched off (<see cref="DarlingWhoDroveItReader.RawOnlyForTests"/>), so the
/// whole reply is compared, not a few columns. <b>The mid is taken</b> is read from <see cref="DarlingWhoDroveItReader.MidReadsForTests"/>.</para>
///
/// <para><b>The store.</b> H is an hour boundary 26 hours behind the test clock. Statements and procedures each have measured rows every 20 minutes
/// from H-60 to the hour before H, in three databases (one NULL), plus restart rows (interval 0, non-zero deltas) in the head, the middle and the
/// tail of the windows, and rows exactly on the instants a window or a rollup edge falls on. The statement rollup is refreshed from H-40 up to H-3,
/// the procedure rollup up to H-4: it is built one hour behind, so the procedure hour H-4 to H-3 holds raw rows only.</para>
///
/// <para><b>#1776 own-store</b>: each test mints a scratch database (the continuous aggregates must never be inherited), so the class is not in the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class CpuByDatabaseIoHourlyMidLiveTests
{
    private const int ServerId = -1177501;
    private const string ServerName = "a11775-cpu";
    private const string DbA = "SalesDb";
    private const string DbB = "ReportDb";

    private static readonly string[] BothReads = ["statements", "procedures"];

    private static RollupCoverage Coverage(DateTime? floor, DateTime? queryCeiling, DateTime? procedureCeiling)
    {
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        var ceilings = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        if (floor is DateTime f)
        {
            floors[TimescaleSupport.QueryStatsIoHourlyView] = f;
            floors[TimescaleSupport.ProcedureStatsIoHourlyView] = f;
        }

        if (queryCeiling is DateTime q) { ceilings[TimescaleSupport.QueryStatsIoHourlyView] = q; }
        if (procedureCeiling is DateTime p) { ceilings[TimescaleSupport.ProcedureStatsIoHourlyView] = p; }
        return new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All, ceilings);
    }

    /// <summary>The plan, with no store: the hours start after the window's start and stop at the earlier of the end and the rollup's own ceiling, and each guard that fails leaves the raw read.</summary>
    [Fact]
    public void ThePlan_TakesWholeHoursBetweenTheStartTheFloorTheEndAndTheCeiling_AndIsNullWhenAGuardFails()
    {
        var t = new DateTime(2026, 3, 10, 0, 0, 0, DateTimeKind.Unspecified);
        const string Q = TimescaleSupport.QueryStatsIoHourlyView;
        const string P = TimescaleSupport.ProcedureStatsIoHourlyView;
        var deep = Coverage(t.AddDays(-9), t.AddHours(30), t.AddHours(29));

        /* A start on the hour: the bucket that begins there holds a row at the start that a raw read leaves out, so the hours begin one hour on. */
        var plan = DarlingWhoDroveItReader.PlanHourlyMid(deep, Q, t, t.AddHours(24));
        Assert.Equal(t.AddHours(1), plan!.From);
        Assert.Equal(t.AddHours(24), plan.To);

        /* Off the hour at both ends: the first whole hour after the start, the last whole hour before the end. */
        plan = DarlingWhoDroveItReader.PlanHourlyMid(deep, Q, t.AddMinutes(20), t.AddHours(24).AddMinutes(40));
        Assert.Equal(t.AddHours(1), plan!.From);
        Assert.Equal(t.AddHours(24), plan.To);

        /* The ceiling below the end and a floor after the start: the rollup is read only between them, and each rollup has its own ceiling. */
        plan = DarlingWhoDroveItReader.PlanHourlyMid(Coverage(t.AddHours(5), t.AddHours(20), t.AddHours(19)), Q, t, t.AddHours(24));
        Assert.Equal(t.AddHours(5), plan!.From);
        Assert.Equal(t.AddHours(20), plan.To);
        plan = DarlingWhoDroveItReader.PlanHourlyMid(Coverage(t.AddHours(5), t.AddHours(20), t.AddHours(19)), P, t, t.AddHours(24));
        Assert.Equal(t.AddHours(19), plan!.To);

        /* A floor inside an hour starts the hours at the next boundary, and a ceiling inside an hour stops them at the last. */
        plan = DarlingWhoDroveItReader.PlanHourlyMid(Coverage(t.AddHours(5).AddMinutes(30), t.AddHours(20).AddMinutes(30), t.AddHours(20)), Q, t, t.AddHours(24));
        Assert.Equal(t.AddHours(6), plan!.From);
        Assert.Equal(t.AddHours(20), plan.To);

        Assert.Null(DarlingWhoDroveItReader.PlanHourlyMid(Coverage(null, t.AddHours(20), t.AddHours(20)), Q, t, t.AddHours(24)));
        Assert.Null(DarlingWhoDroveItReader.PlanHourlyMid(Coverage(t.AddDays(-9), null, null), Q, t, t.AddHours(24)));
        Assert.Null(DarlingWhoDroveItReader.PlanHourlyMid(deep, Q, t.AddMinutes(20), t.AddMinutes(50)));
        Assert.Null(DarlingWhoDroveItReader.PlanHourlyMid(Coverage(t.AddDays(-9), t.AddHours(1), t.AddHours(1)), Q, t.AddMinutes(20), t.AddHours(24)));
        Assert.Null(DarlingWhoDroveItReader.PlanHourlyMid(RollupCoverage.Unknown, Q, t, t.AddHours(24)));
    }

    /// <summary>
    /// The whole reply of the tool equals the raw-only reply at every window below, and the mid is taken for both reads wherever a whole hour lies
    /// between the rollups' floor and ceilings. Windows: start and end on the hour (a row exactly at the start, and at the end), start and end off the
    /// hour, an end below both ceilings, a start before the rollups' floor, an end inside the procedure rollup's unbuilt hour, and a window with no
    /// whole hour (raw only, no mid).
    /// </summary>
    [Fact]
    public async Task TheTool_ReturnsTheRawOnlyReply_AtEveryWindowAlignment_AndTakesTheMidWhereAWholeHourIsServed()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(hole: null, ct);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var h = store.H;
            await using var postgres = NpgsqlDataSource.Create(store.ConnectionString);
            var reads = new List<string>();
            DarlingWhoDroveItReader.MidReadsForTests.Value = reads;
            var cases = new (string Label, DateTime AsOf, int Hours, bool Mid)[]
            {
                ("start and end on the hour", h.AddHours(-1), 24, true),
                ("start and end off the hour", h.AddHours(-1).AddMinutes(37), 24, true),
                ("six hours, end off the hour", h.AddHours(-2).AddMinutes(10), 6, true),
                ("end below both ceilings", h.AddHours(-10).AddMinutes(20), 12, true),
                ("start before the rollups' floor", h.AddHours(-10), 31, true),
                ("end inside the procedure rollup's unbuilt hour", h.AddHours(-3).AddMinutes(20), 12, true),
                ("no whole hour", h.AddHours(-5).AddMinutes(30), 1, false),
            };

            foreach (var (label, asOf, hours, mid) in cases)
            {
                reads.Clear();
                var actual = await ToolAsync(postgres, asOf, hours, ct);
                var served = reads.ToArray();
                var expected = await RawOnlyToolAsync(postgres, asOf, hours, ct);

                Assert.True(expected == actual, $"{label}: the raw-only reply is {expected} and the mid reply is {actual}");
                Assert.True(
                    mid ? served.OrderBy(x => x, StringComparer.Ordinal).SequenceEqual(BothReads.OrderBy(x => x, StringComparer.Ordinal)) : served.Length == 0,
                    $"{label}: the reads served by a mid are [{string.Join(", ", served)}], expected {(mid ? "both" : "none")}");
            }

            /* The aligned window holds data in every database, so the equality above compares real rows. */
            using var doc = JsonDocument.Parse(await ToolAsync(postgres, h.AddHours(-1), 24, ct));
            var databases = doc.RootElement.GetProperty("databases").EnumerateArray().ToArray();
            Assert.Equal(3, databases.Length);
            Assert.Equal(3, databases.Single(d => d.GetProperty("database_name").GetString() == DbA).GetProperty("statements").GetInt64());
            Assert.All(databases, d => Assert.True(d.GetProperty("procedure_cpu_ms").GetDouble() > 0));
            bodySucceeded = true;
        }
        finally
        {
            DarlingWhoDroveItReader.MidReadsForTests.Value = null;
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// The mid is taken by both reads on the store whose rollups are refreshed, and it is the rollup that supplies the middle hours: with the raw
    /// rows of the middle hours deleted after the rollups were built, the mid read still counts them, and the raw-only read does not.
    /// </summary>
    [Fact]
    public async Task TheMid_IsTakenForBothReads_AndSuppliesTheHoursWhoseRawRowsAreGone()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(hole: null, ct);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var h = store.H;
            await using var postgres = NpgsqlDataSource.Create(store.ConnectionString);
            var reads = new List<string>();
            DarlingWhoDroveItReader.MidReadsForTests.Value = reads;

            await DarlingMcpTestData.ExecAsync(store.Connection, ct,
                "DELETE FROM collect.query_stats WHERE database_name = $1 AND collection_time >= $2 AND collection_time < $3", DbB, h.AddHours(-20), h.AddHours(-8));
            await DarlingMcpTestData.ExecAsync(store.Connection, ct,
                "DELETE FROM collect.procedure_stats WHERE database_name = $1 AND collection_time >= $2 AND collection_time < $3", DbB, h.AddHours(-20), h.AddHours(-8));

            using var mid = JsonDocument.Parse(await ToolAsync(postgres, h.AddHours(-1), 24, ct));
            Assert.Equal(BothReads.OrderBy(x => x, StringComparer.Ordinal), reads.OrderBy(x => x, StringComparer.Ordinal));
            using var raw = JsonDocument.Parse(await RawOnlyToolAsync(postgres, h.AddHours(-1), 24, ct));

            JsonElement Of(JsonDocument d) => d.RootElement.GetProperty("databases").EnumerateArray().Single(x => x.GetProperty("database_name").GetString() == DbB);
            Assert.True(
                Of(mid).GetProperty("cpu_ms").GetDouble() > Of(raw).GetProperty("cpu_ms").GetDouble(),
                "the mid read counts the 12 hours whose raw rows are gone, the raw-only read does not");
            Assert.True(
                Of(mid).GetProperty("procedure_cpu_ms").GetDouble() > Of(raw).GetProperty("procedure_cpu_ms").GetDouble(),
                "the procedure mid read counts the hours whose raw rows are gone, the raw-only read does not");
            bodySucceeded = true;
        }
        finally
        {
            DarlingWhoDroveItReader.MidReadsForTests.Value = null;
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// #11808: the window-floor notice of a raw window never names a start later than the earliest hour the reply counts. With every raw statement row of
    /// the window's first hours gone (the rollup still holds them), the raw table's first row in the window is hours after the window's start, and the
    /// notice names the earlier of that row and the first hour the mid read took, so it is not truncated and its effective start is that hour.
    /// </summary>
    [Fact]
    public async Task TheWindowFloorNotice_NamesTheMidsFirstHour_WhenTheRawRowsOfTheEarlyHoursAreGone()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(hole: null, ct);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var h = store.H;
            await using var postgres = NpgsqlDataSource.Create(store.ConnectionString);
            var reads = new List<string>();
            DarlingWhoDroveItReader.MidReadsForTests.Value = reads;

            /* The window is (H-25, H-1], so the mid's first hour is H-24. Every raw row before H-8 goes (a purge), whatever the database, so the raw
               table's first row in the window is hours after its start. */
            await DarlingMcpTestData.ExecAsync(store.Connection, ct,
                "DELETE FROM collect.query_stats WHERE server_id = $1 AND collection_time < $2", ServerId, h.AddHours(-8));

            using var reply = JsonDocument.Parse(await ToolAsync(postgres, h.AddHours(-1), 24, ct));
            Assert.Contains("statements", reads);

            var effectiveStart = DateTime.Parse(reply.RootElement.GetProperty("effective_start").GetString()!, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal);
            Assert.True(
                effectiveStart <= h.AddHours(-24),
                $"the reply counts the rollup's hours from {h.AddHours(-24):u} and the notice says the data starts at {effectiveStart:u}");
            Assert.False(reply.RootElement.GetProperty("window_truncated").GetBoolean());
            bodySucceeded = true;
        }
        finally
        {
            DarlingWhoDroveItReader.MidReadsForTests.Value = null;
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// A refresh outage leaves hours the rollups lack while the raw rows still hold them. A window whose whole hours contain such an hour reads the
    /// raw rows alone (no mid), and its reply is the raw-only reply. A window that stops short of the hole takes the mid.
    /// </summary>
    [Fact]
    public async Task AHoleInTheRollups_ReadsRawOnly_AndTheReplyIsTheRawOnlyReply()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(hole: (-20, -14), ct);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var h = store.H;
            await using var postgres = NpgsqlDataSource.Create(store.ConnectionString);
            var reads = new List<string>();
            DarlingWhoDroveItReader.MidReadsForTests.Value = reads;

            foreach (var (label, asOf, hours, mid) in new (string, DateTime, int, bool)[]
            {
                ("the hole is inside the whole hours", h.AddHours(-1), 24, false),
                ("the window stops before the hole's hours begin", h.AddHours(-21), 12, true),
                ("the window starts after the hole", h.AddHours(-1), 12, true),
            })
            {
                reads.Clear();
                var actual = await ToolAsync(postgres, asOf, hours, ct);
                var served = reads.ToArray();
                var expected = await RawOnlyToolAsync(postgres, asOf, hours, ct);
                Assert.True(expected == actual, $"{label}: the raw-only reply is {expected} and the reply is {actual}");
                Assert.True(
                    mid ? served.OrderBy(x => x, StringComparer.Ordinal).SequenceEqual(BothReads.OrderBy(x => x, StringComparer.Ordinal)) : served.Length == 0,
                    $"{label}: the reads served by a mid are [{string.Join(", ", served)}], expected {(mid ? "both" : "none")}");
            }

            bodySucceeded = true;
        }
        finally
        {
            DarlingWhoDroveItReader.MidReadsForTests.Value = null;
            await store.CleanupAsync(bodySucceeded);
        }
    }

    private static string AsOfText(DateTime asOf) => asOf.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);

    private static Task<string> ToolAsync(NpgsqlDataSource postgres, DateTime asOf, int hours, CancellationToken ct) =>
        DarlingMcpWhoDroveItTools.GetCpuByDatabaseCore(postgres, ServerName, hours, 20, AsOfText(asOf), ct);

    /// <summary>The same call with every read taking the raw rows alone.</summary>
    private static async Task<string> RawOnlyToolAsync(NpgsqlDataSource postgres, DateTime asOf, int hours, CancellationToken ct)
    {
        DarlingWhoDroveItReader.RawOnlyForTests.Value = true;
        try
        {
            return await ToolAsync(postgres, asOf, hours, ct);
        }
        finally
        {
            DarlingWhoDroveItReader.RawOnlyForTests.Value = false;
        }
    }

    /// <summary>A scratch store with the statements and procedures seeded and both io hourly rollups refreshed. The background workers are stopped, so no policy run moves a floor or a ceiling.</summary>
    private sealed class SeededStore : IAsyncDisposable
    {
        private readonly ScratchPostgres _scratch;
        private long _ids = CollectionIdGenerator.Next();
        private long _batch;

        private SeededStore(ScratchPostgres scratch, NpgsqlConnection connection, DateTime h)
        {
            _scratch = scratch;
            Connection = connection;
            H = h;
        }

        public NpgsqlConnection Connection { get; }

        public string ConnectionString => _scratch.ConnectionString;

        /// <summary>An hour boundary 26 hours behind the test clock: every row and every as_of is in the past of a real clock within a day of it.</summary>
        public DateTime H { get; }

        private async Task StatementsAsync(DateTime at, int count, int stepMinutes, string? database, string hash, string handle, long cpu, long executions, int interval, CancellationToken ct)
        {
            _batch++;
            await DarlingMcpTestData.ExecAsync(Connection, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, sql_handle, plan_handle,
                                                   query_text, delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds)
                  SELECT $1 + g, $2 + g * $3 * INTERVAL '1 minute', $4, $5, NULLIF($6, ''), $7, '0xPLAN', $8, '0xP', 'SELECT 1', $9 + g, $10 + g * 13, $10 * 2 + g, $11
                  FROM generate_series(0, $12) AS g",
                _ids + (_batch * 1_000_000L), at, stepMinutes, ServerId, ServerName, database ?? "", hash, handle, executions, cpu, interval, count - 1);
        }

        private async Task ProceduresAsync(DateTime at, int count, int stepMinutes, string? database, string schema, string name, long cpu, long executions, int interval, CancellationToken ct)
        {
            _batch++;
            await DarlingMcpTestData.ExecAsync(Connection, ct,
                @"INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle,
                                                       delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
                  SELECT $1 + g, $2 + g * $3 * INTERVAL '1 minute', $4, $5, NULLIF($6, ''), $7, $8, '0xS', $9 + g * 17, $9 + g * 17, $10 + g, $11
                  FROM generate_series(0, $12) AS g",
                _ids + (_batch * 1_000_000L), at, stepMinutes, ServerId, ServerName, database ?? "", schema, name, cpu, executions, interval, count - 1);
        }

        /// <summary>
        /// <paramref name="hole"/>, when set, is the range <c>[H + From, H + To)</c> (hours, negative behind H) both rollups skip while the raw rows hold it.
        /// The statement rollup is refreshed from H-40 up to H-3 and the procedure rollup up to H-4.
        /// </summary>
        public static async Task<SeededStore?> CreateAsync((int From, int To)? hole, CancellationToken ct)
        {
            var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
            Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
                "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live get_cpu_by_database mid tests.");

            var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
            var connection = new NpgsqlConnection(scratch.ConnectionString);
            var created = false;
            try
            {
                await connection.OpenAsync(ct);
                await PgMigrations.MigrateAsync(connection, ct);
                Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct),
                    "The io hourly rollups are TimescaleDB continuous aggregates.");
                await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);

                await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
                {
                    await stop.ExecuteNonQueryAsync(ct);
                }

                await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

                var now = LiveClock.NowNotAfterReal();
                var h = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified).AddHours(-26);
                var store = new SeededStore(scratch, connection, h);
                var first = h.AddHours(-60);

                /* A measured row every 20 minutes from H-60 to H. One hash runs under two plans (two sql handles). */
                await store.StatementsAsync(first.AddMinutes(3), 180, 20, DbA, "0xX1", "0xHA1", 1_000, 3, 300, ct);
                await store.StatementsAsync(first.AddMinutes(7), 180, 20, DbA, "0xX1", "0xHA2", 500, 2, 300, ct);
                await store.StatementsAsync(first.AddMinutes(11), 180, 20, DbA, "0xX2", "0xHA3", 800, 4, 300, ct);
                await store.StatementsAsync(first.AddMinutes(5), 180, 20, DbB, "0xY1", "0xHB1", 900, 5, 300, ct);
                await store.StatementsAsync(first.AddMinutes(9), 180, 20, null, "0xZ1", "0xHN1", 300, 1, 300, ct);
                await store.ProceduresAsync(first.AddMinutes(4), 180, 20, DbA, "dbo", "usp_One", 2_000, 3, 300, ct);
                await store.ProceduresAsync(first.AddMinutes(8), 180, 20, DbA, "ops", "usp_One", 700, 2, 300, ct);
                await store.ProceduresAsync(first.AddMinutes(12), 180, 20, DbA, "dbo", "usp_Two", 1_500, 4, 300, ct);
                await store.ProceduresAsync(first.AddMinutes(6), 180, 20, DbB, "dbo", "usp_Three", 1_100, 5, 300, ct);
                await store.ProceduresAsync(first.AddMinutes(10), 180, 20, null, "dbo", "usp_Null", 400, 1, 300, ct);

                /* Restart rows: a zero interval with non-zero deltas, in a window's head, in its middle hours and in its tail. No read counts them. */
                foreach (var at in new[] { h.AddHours(-24).AddMinutes(10), h.AddHours(-12).AddMinutes(30), h.AddHours(-2).AddMinutes(20) })
                {
                    await store.StatementsAsync(at, 1, 0, DbA, "0xX3", "0xHA4", 7_000_000, 9, 0, ct);
                    await store.ProceduresAsync(at, 1, 0, DbA, "dbo", "usp_Restart", 7_000_000, 9, 0, ct);
                }

                /* Rows exactly on an instant a window or a rollup edge falls on: the aligned window's start (H-25) and end (H-1), a minute past the start, and the two ceilings (H-3, H-4). */
                var edges = new (DateTime At, long Cpu)[]
                {
                    (h.AddHours(-25), 9_000_000), (h.AddHours(-25).AddMinutes(1), 3_000_000), (h.AddHours(-4), 1_500_000), (h.AddHours(-3), 2_000_000), (h.AddHours(-1), 4_000_000),
                };
                foreach (var (at, cpu) in edges)
                {
                    await store.StatementsAsync(at, 1, 0, DbA, "0xEDGE", "0xHEDGE", cpu, 6, 300, ct);
                    await store.ProceduresAsync(at, 1, 0, DbA, "dbo", "usp_Edge", cpu, 6, 300, ct);
                }

                await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
                foreach (var (view, ceilingHours) in new[] { (TimescaleSupport.QueryStatsIoHourlyView, -3), (TimescaleSupport.ProcedureStatsIoHourlyView, -4) })
                {
                    var windows = hole is (int holeFrom, int holeTo)
                        ? new[] { (-40, holeFrom), (holeTo, ceilingHours) }
                        : new[] { (-40, ceilingHours) };
                    foreach (var (fromHours, toHours) in windows)
                    {
                        await using var command = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
                        command.Parameters.AddWithValue(h.AddHours(fromHours));
                        command.Parameters.AddWithValue(h.AddHours(toHours));
                        await command.ExecuteNonQueryAsync(ct);
                    }
                }

                created = true;
                return store;
            }
            finally
            {
                if (!created)
                {
                    await connection.DisposeAsync();
                    await scratch.DisposeAsync();
                }
            }
        }

        public Task CleanupAsync(bool bodySucceeded) =>
            LiveStoreCleanup.RunAsync(ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var probe = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                    "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
                Assert.Equal(0L, Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt), CultureInfo.InvariantCulture));
            });

        public async ValueTask DisposeAsync()
        {
            await Connection.DisposeAsync();
            await _scratch.DisposeAsync();
        }
    }
}
