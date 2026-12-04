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
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */

/// <summary>
/// #10413: an unchanged recommendation set ships ONE enablement row per database (<c>carried_from</c> set to the full ship it
/// continues) instead of the whole set. Every reader that shows or acts on recommendations must answer the same on that store as on
/// a store where every run shipped in full. Two servers in one scratch store carry the same four runs, five minutes apart: server 1
/// ships in full every run, server 2 ships in full once and then three heartbeats. Each switched reader runs on both and the answers
/// must be equal, for a window that holds heartbeats only, a window that spans the full ship, the newest capture, the force-plan target
/// state the plan force bot acts on, and the plan ids the Query Store fetch always keeps. The seed also holds an empty set (one
/// enablement-only row every run on both servers) and, for the fallback, a heartbeat whose full ship was purged.
/// </summary>
public sealed class PlanCorrectionHeartbeatReadersLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live plan correction heartbeat reader tests (they mint their own scratch database).";

    private const int FullServer = 1;
    private const int HeartbeatServer = 2;

    private static readonly string[] s_databases = { "alpha", "beta", "gamma" };

    /// <summary>The full ship's time. Runs follow at T+5, T+10 and T+15 minutes, all inside one raw chunk.</summary>
    private static DateTime T => LiveClock.AnchoredEnd().AddHours(-1);

    private static DateTime Minutes(int minutes) => T.AddMinutes(minutes);

    private static readonly int[] s_runMinutes = { 0, 5, 10, 15 };

    private sealed record Rec(string Database, long QueryId, int Score);

    private static readonly Rec[] s_recs =
    {
        new("alpha", 1, 90),
        new("alpha", 2, 80),
        new("alpha", 3, 70),
        new("gamma", 11, 60),
    };

    [Fact]
    public async Task EveryReader_AnswersTheSame_OnHeartbeatsAsOnFullShips()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var store = await StoreAsync(scratch, ct);
            await SeedAsync(store.Connection, ct);

            var windows = new (string Name, DateTime Start, DateTime End)[]
            {
                ("heartbeats only", Minutes(7), Minutes(16)),
                ("spans the full ship", Minutes(-10), Minutes(16)),
                ("the newest capture alone", Minutes(14), Minutes(16)),
            };

            foreach (var window in windows)
            {
                var full = await ReadWindowAsync(store, FullServer, window.Start, window.End, ct);
                var heartbeat = await ReadWindowAsync(store, HeartbeatServer, window.Start, window.End, ct);
                Assert.NotEmpty(full.Mcp);
                Assert.Equal(full.Mcp, heartbeat.Mcp);
                Assert.Equal(full.McpCollapsed, heartbeat.McpCollapsed);
                Assert.NotEmpty(full.Viewer);
                Assert.Equal(full.Viewer, heartbeat.Viewer);
            }

            /* A window of heartbeats only holds four recommendations in each of its two runs. */
            var onlyHeartbeats = await ReadWindowAsync(store, HeartbeatServer, Minutes(7), Minutes(16), ct);
            Assert.Equal(2 * s_recs.Length, onlyHeartbeats.Mcp.Count);
            Assert.Equal(2 * s_recs.Length, onlyHeartbeats.Viewer.Count);

            /* The newest capture, read as of now and as of a past instant between two heartbeats. */
            foreach (DateTime? asOf in new DateTime?[] { null, Minutes(12) })
            {
                var full = await TuningAsync(store, FullServer, asOf, ct);
                var heartbeat = await TuningAsync(store, HeartbeatServer, asOf, ct);
                Assert.Equal(full, heartbeat);
            }

            var newest = await TuningAsync(store, HeartbeatServer, null, ct);
            Assert.Equal(2 * s_databases.Length, newest.Count);
            Assert.Contains(newest, line => line.Contains("alpha", StringComparison.Ordinal) && line.Contains("run-3", StringComparison.Ordinal));
            Assert.Contains(newest, line => line.Contains("beta", StringComparison.Ordinal) && line.Contains("Off", StringComparison.Ordinal));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task ForcePlanTargetState_IsTheSame_OnHeartbeatsAsOnFullShips()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var store = await StoreAsync(scratch, ct);
            await SeedAsync(store.Connection, ct);

            /* alpha query 1 and gamma query 11 have a recommendation. beta query 99 has none, and beta ships the empty set. */
            var targets = new[]
            {
                new ForcePlanTarget("alpha", 1, 201),
                new ForcePlanTarget("alpha", 2, 202),
                new ForcePlanTarget("gamma", 11, 211),
                new ForcePlanTarget("beta", 99, 5),
            };
            var now = Minutes(16);

            var full = await TargetStatesAsync(store.DataSource, FullServer, targets, now, ct);
            var heartbeat = await TargetStatesAsync(store.DataSource, HeartbeatServer, targets, now, ct);
            Assert.Equal(full, heartbeat);

            /* The recommendation's observation time is the newest run's, not the full ship's: the bot reads how fresh the state is. */
            var states = await DarlingForcePlanTargetStateReader.ReadAsync(store.DataSource, HeartbeatServer, targets, now, 60, ct);
            var alpha = states[ForcePlanTargetKey.Of(targets[0])];
            Assert.Equal(DateTime.SpecifyKind(Minutes(15), DateTimeKind.Utc), alpha.ApcObservedAtUtc);
            Assert.Equal(DateTime.SpecifyKind(Minutes(15), DateTimeKind.Utc), alpha.EnablementObservedAtUtc);
            Assert.Equal("Active", alpha.ApcState);
            Assert.Equal(201L, alpha.ApcLastGoodPlanId);
            Assert.Null(states[ForcePlanTargetKey.Of(targets[3])].ApcState);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheFetchsPlanIds_AreTheSame_WhenTheLookBackHoldsHeartbeatsOnly()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var store = await StoreAsync(scratch, ct);
            await SeedAsync(store.Connection, ct);

            foreach (var since in new[] { Minutes(7), Minutes(-10) })
            {
                var full = await FetchPlanIdsAsync(store.Connection, FullServer, "alpha", since, ct);
                var heartbeat = await FetchPlanIdsAsync(store.Connection, HeartbeatServer, "alpha", since, ct);
                Assert.Equal(new long[] { 101, 102, 103, 201, 202, 203 }, full);
                Assert.Equal(full, heartbeat);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AHeartbeatWhoseFullShipIsGone_ReadsAsAnEnablementRow_AndNoReaderFails()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var store = await StoreAsync(scratch, ct);
            await SeedAsync(store.Connection, ct);

            /* Retention purged the full ship. The three heartbeats and the empty set's rows stay. */
            await ExecAsync(store.Connection,
                $"DELETE FROM collect.plan_correction WHERE server_id = {HeartbeatServer} AND collection_time = {L(Minutes(0))} AND recommendation_name IS NOT NULL", ct);

            var window = await ReadWindowAsync(store, HeartbeatServer, Minutes(7), Minutes(16), ct);
            Assert.Empty(window.Mcp);
            Assert.Empty(window.McpCollapsed);
            Assert.Empty(window.Viewer);

            /* The enablement state of the newest heartbeat is still the answer for its database. */
            var tuning = await TuningAsync(store, HeartbeatServer, null, ct);
            Assert.Equal(2 * s_databases.Length, tuning.Count);
            Assert.Contains(tuning, line => line.Contains("alpha", StringComparison.Ordinal) && line.Contains("run-3", StringComparison.Ordinal));

            var targets = new[] { new ForcePlanTarget("alpha", 1, 201) };
            var states = await DarlingForcePlanTargetStateReader.ReadAsync(store.DataSource, HeartbeatServer, targets, Minutes(16), 60, ct);
            var alpha = states[ForcePlanTargetKey.Of(targets[0])];
            Assert.Null(alpha.ApcState);
            Assert.Equal("On", alpha.ForceLastGoodPlanActualState);
            Assert.Empty(await FetchPlanIdsAsync(store.Connection, HeartbeatServer, "alpha", Minutes(7), ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>One window read through every recommendation read of the service and the Viewer, each row as JSON.</summary>
    private sealed record WindowRead(List<string> Mcp, List<string> McpCollapsed, List<string> Viewer);

    private static async Task<WindowRead> ReadWindowAsync(Store store, int serverId, DateTime start, DateTime end, CancellationToken ct)
    {
        var mcp = await DarlingPlanCorrectionReader.GetPlanCorrectionsAsync(store.DataSource, serverId, start, end, 100, default, ct);
        var collapsed = await DarlingPlanCorrectionReader.GetCollapsedPlanCorrectionsAsync(store.DataSource, serverId, start, end, 100, default, ct);
        var viewer = await store.Viewer.GetPlanCorrectionsAsync(serverId, start, end, null, ct);
        return new WindowRead(
            mcp.Select(r => JsonSerializer.Serialize(r)).ToList(),
            collapsed.Select(r => JsonSerializer.Serialize(r)).ToList(),
            viewer.Select(r => JsonSerializer.Serialize(r)).ToList());
    }

    /// <summary>The newest enablement snapshot, as the service and the Viewer read it, one line per database.</summary>
    private static async Task<List<string>> TuningAsync(Store store, int serverId, DateTime? asOf, CancellationToken ct)
    {
        var mcp = await DarlingPlanCorrectionReader.GetLatestAutomaticTuningAsync(store.DataSource, serverId, default, asOf, ct);
        var lines = mcp.Select(r => JsonSerializer.Serialize(r)).ToList();
        if (asOf is null)
        {
            var viewer = await store.Viewer.GetLatestAutomaticTuningAsync(serverId, null, ct);
            lines.AddRange(viewer.Select(r => JsonSerializer.Serialize(r)));
        }

        return lines;
    }

    private static async Task<List<string>> TargetStatesAsync(NpgsqlDataSource dataSource, int serverId, ForcePlanTarget[] targets, DateTime now, CancellationToken ct)
    {
        var states = await DarlingForcePlanTargetStateReader.ReadAsync(dataSource, serverId, targets, now, 60, ct);
        return states.OrderBy(p => p.Key.Database, StringComparer.Ordinal).ThenBy(p => p.Key.QueryId)
            .Select(p => p.Key + " " + JsonSerializer.Serialize(p.Value)).ToList();
    }

    private static async Task<long[]> FetchPlanIdsAsync(NpgsqlConnection connection, int serverId, string database, DateTime since, CancellationToken ct)
    {
        var ids = new SortedSet<long>();
        await using var command = new NpgsqlCommand(DarlingCollectorRunner.AlwaysFetchPlanCorrectionSql, connection);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = database });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(since, DateTimeKind.Unspecified) });
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            if (!reader.IsDBNull(0)) ids.Add(reader.GetInt64(0));
            if (!reader.IsDBNull(1)) ids.Add(reader.GetInt64(1));
        }

        return ids.ToArray();
    }

    private sealed class Store : IAsyncDisposable
    {
        public Store(NpgsqlConnection connection, NpgsqlDataSource dataSource, ViewerDataService viewer)
        {
            Connection = connection;
            DataSource = dataSource;
            Viewer = viewer;
        }

        public NpgsqlConnection Connection { get; }

        public NpgsqlDataSource DataSource { get; }

        public ViewerDataService Viewer { get; }

        public async ValueTask DisposeAsync()
        {
            await Connection.DisposeAsync();
            await DataSource.DisposeAsync();
        }
    }

    private static async Task<Store> StoreAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, null, ct);
        if (scratch.TimescaleEnabled)
        {
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await ExecAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        }

        return new Store(connection, NpgsqlDataSource.Create(connectionString), new ViewerDataService(connectionString));
    }

    /// <summary>
    /// Server 1: a full ship of every database at each of the four runs. Server 2: the full ship at T, then at each later run one
    /// heartbeat per database that carries the set (alpha, gamma) with that run's enablement columns, and the empty set's
    /// enablement-only row for beta, which ships in full every run. The enablement reason names the run, so a carried row that kept
    /// the full ship's enablement instead of the heartbeat's would differ from the full-ship server's.
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        for (var run = 0; run < s_runMinutes.Length; run++)
        {
            var time = Minutes(s_runMinutes[run]);
            foreach (var server in new[] { FullServer, HeartbeatServer })
            {
                foreach (var database in s_databases)
                {
                    var recs = s_recs.Where(r => r.Database == database).ToArray();
                    if (recs.Length == 0)
                    {
                        await InsertAsync(connection, server, time, run, database, null, null, ct);
                    }
                    else if (server == HeartbeatServer && run > 0)
                    {
                        await InsertAsync(connection, server, time, run, database, null, Minutes(0), ct);
                    }
                    else
                    {
                        foreach (var rec in recs)
                        {
                            await InsertAsync(connection, server, time, run, database, rec, null, ct);
                        }
                    }
                }
            }
        }
    }

    private static async Task InsertAsync(
        NpgsqlConnection connection, int server, DateTime time, int run, string database, Rec? rec, DateTime? carriedFrom, CancellationToken ct)
    {
        var has = rec is not null;
        var q = rec?.QueryId ?? 0L;
        string? Text(string value) => has ? value : null;
        long? Whole(long value) => has ? value : null;
        double? Real(double value) => has ? value : null;
        bool? Flag(bool value) => has ? value : null;
        DateTime? Stamp(DateTime value) => has ? value : null;
        var firstQuery = has && q == 1;
        var secondQuery = has && q == 2;
        var sql = new StringBuilder("INSERT INTO collect.plan_correction (collection_id, collection_time, server_id, server_name, database_name, " +
            "force_last_good_plan_desired_state, force_last_good_plan_actual_state, force_last_good_plan_reason, create_index_actual_state, drop_index_actual_state, " +
            "recommendation_name, recommendation_type, recommendation_state, recommendation_state_reason, recommendation_reason, valid_since, last_refresh, score, " +
            "query_id, query_text, regressed_plan_id, last_good_plan_id, last_good_plan_forcing_type, last_good_plan_is_forced, last_good_plan_force_failure_reason, " +
            "regressed_plan_execution_count, regressed_plan_cpu_time_average_ms, regressed_plan_error_count, last_good_plan_execution_count, " +
            "last_good_plan_cpu_time_average_ms, last_good_plan_error_count, estimated_gain_seconds, is_executable_action, is_revertable_action, " +
            "execute_action_initiated_by, execute_action_initiated_time, execute_action_start_time, execute_action_duration_seconds, " +
            "revert_action_initiated_by, revert_action_initiated_time, revert_action_start_time, revert_action_duration_seconds, implementation_script, carried_from) VALUES (");
        var values = new object?[]
        {
            1000L + run, time, server, server == FullServer ? "srv-full" : "srv-heartbeat", database,
            "On", database == "beta" ? "Off" : "On", "run-" + run, "Off", "Off",
            Text($"UQ_{database}_{q}"), Text("FORCE_LAST_GOOD_PLAN"), Text("Active"),
            Text("Regression"), Text($"CPU time changed from 10 ms to {q}0 ms"),
            Stamp(T.AddHours(-3)), Stamp(T.AddHours(-1)), rec?.Score,
            rec?.QueryId, Text($"SELECT {q} /* {database} */"), Whole(100 + q), Whole(200 + q),
            Text("NONE"), Flag(q % 2 == 0), secondQuery ? "ModuleBlocked" : null,
            Whole(500 + q), Real(12.5 + q), Whole(0), Whole(400 + q),
            Real(2.25 + q), Whole(1), Real(30.5 + q), Flag(true), Flag(false),
            firstQuery ? "User" : null, firstQuery ? T.AddMinutes(-30) : (DateTime?)null, null, null,
            null, null, null, null, Text($"EXEC sp_query_store_force_plan {q}, {200 + q}"), carriedFrom,
        };
        sql.Append(string.Join(", ", values.Select(L))).Append(')');
        await ExecAsync(connection, sql.ToString(), ct);
    }

    /// <summary>A SQL literal for a seed value.</summary>
    private static string L(object? value) => value switch
    {
        null => "NULL",
        string s => "'" + s.Replace("'", "''", StringComparison.Ordinal) + "'",
        DateTime d => "'" + d.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture) + "'::timestamp",
        bool b => b ? "true" : "false",
        double x => x.ToString("R", CultureInfo.InvariantCulture),
        IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
        _ => throw new ArgumentOutOfRangeException(nameof(value)),
    };

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
