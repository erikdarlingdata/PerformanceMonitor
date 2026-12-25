/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The window-floor notice of the sparse PostgreSQL reads (blocking, session states, replication stats) and the xmin horizon
/// (#4966). The three sparse reads are probed on their collector's logged runs, the xmin horizon on its table's schedule edge.
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingMcpPgWindowD8bLiveTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private sealed record Tool(string Read, string Table, string Collector, bool RunsProbed, Func<NpgsqlDataSource, string, int, DateTime, Task<string>> Call, Func<NpgsqlConnection, string, DateTime, Task> SeedRow);

    private static string Name(string read, string window) => "pgwin-" + read.Replace("get_pg_", "").Replace('_', '-') + "-" + window;

    private static Task Exec(NpgsqlConnection c, string sql, params object?[] values) =>
        DarlingMcpTestData.ExecAsync(c, TestContext.Current.CancellationToken, sql, values);

    private static int Id(string name) => ServerIdHelper.GetDeterministicHashCode(name);

    private static string AsOf(DateTime end) => WebDataStartNote.FormatWindowEnd(end);

    private static readonly Tool[] Tools =
    [
        new("get_pg_blocking", "pg_blocking_edges", "pg_blocking", true,
            (ds, n, h, end) => DarlingMcpPgBlockingTools.GetPgBlocking(ds, n, h, as_of: AsOf(end)),
            async (c, n, at) => await Exec(c,
                "INSERT INTO pg_blocking_edges (collection_id, collection_time, server_id, server_name, blocked_backend_id, blocked_pid, blocking_backend_id, blocking_pid, database_name, blocked_username, blocked_application_name, blocked_client_addr, blocked_state, blocked_wait_event_type, blocked_wait_event, blocked_query, blocked_xact_duration_ms, blocked_query_duration_ms, blocking_username, blocking_application_name, blocking_client_addr, blocking_state, blocking_wait_event_type, blocking_wait_event, blocking_query, blocking_xact_duration_ms, blocking_query_duration_ms, blocked_pid_count, blocking_is_idle_in_transaction, query_text_may_be_truncated) VALUES ($1, $2, $3, $4, 1, 100, 2, 200, 'appdb', 'user1', 'app', '10.0.0.1', 'active', 'Lock', 'relation', 'select 1', 100, 100, 'user2', 'app', '10.0.0.2', 'idle in transaction', NULL, NULL, 'select 2', 200, 200, 1, TRUE, FALSE)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), Id(n), n)),
        new("get_pg_session_states", "pg_session_states", "pg_session_states", true,
            (ds, n, h, end) => DarlingMcpPgSessionStatesTools.GetPgSessionStates(ds, n, h, as_of: AsOf(end)),
            async (c, n, at) => await Exec(c, @"
INSERT INTO pg_session_states
    (collection_id, collection_time, server_id, server_name, backend_id, pid, database_name, username, application_name, client_addr,
     backend_type, state, wait_event_type, wait_event, command_tag, query_id,
     state_duration_ms, xact_duration_ms, query_duration_ms, backend_duration_ms, xmin_age, xid_age, horizon_age,
     is_idle_in_transaction, is_horizon_holder, state_is_redacted,
     total_sessions, active_sessions, idle_in_transaction_sessions, reportable_sessions)
VALUES ($1, $2, $3, $4, 5, 500, 'appdb', 'u', 'app', NULL,
        'client backend', 'idle in transaction', NULL, NULL, 'SELECT', NULL,
        900000, 900000, 900000, 900000, 100, 100, 100,
        true, true, false,
        3, 1, 1, 3)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), Id(n), n)),
        new("get_pg_replication_stats", "pg_replication_stats", "pg_replication_stats", true,
            (ds, n, h, end) => DarlingMcpPgReplicationStatsTools.GetPgReplicationStats(ds, n, h, as_of: AsOf(end)),
            async (c, n, at) => await Exec(c,
                "INSERT INTO pg_replication_stats (collection_id, collection_time, server_id, server_name, application_name, client_addr, state, sync_state, sync_priority, sent_bytes_behind, write_bytes_behind, flush_bytes_behind, replay_bytes_behind, write_lag_ms, flush_lag_ms, replay_lag_ms, backend_start) VALUES ($1, $2, $3, $4, 'replica1', '10.0.0.2', 'streaming', 'async', 0, 0, 0, 0, 0, 1.0, 1.0, 1.0, $2)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), Id(n), n)),
        /* #7010: a table is stored only while it has pending work, and a slot only while it exists: both probe the collector's runs. */
        new("get_pg_autovacuum_health", "pg_autovacuum_stats", "pg_autovacuum_stats", true,
            (ds, n, h, end) => DarlingMcpPgAutovacuumTools.GetPgAutovacuumHealth(ds, n, h, as_of: AsOf(end)),
            async (c, n, at) => await Exec(c,
                "INSERT INTO pg_autovacuum_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, live_tuples, dead_tuples, vacuum_threshold, mods_since_analyze, analyze_threshold, inserts_since_vacuum, insert_vacuum_threshold, autovacuum_disabled, total_bytes, autovacuum_count) VALUES ($1, $2, $3, $4, 'appdb', 'public', 't', 10000, 5000, 1000, 0, 500, 0, 1000, FALSE, 1000000, 1)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), Id(n), n)),
        new("get_pg_replication_slots", "pg_replication_slot_stats", "pg_replication_slots", true,
            (ds, n, h, end) => DarlingMcpPgSlotTools.GetPgReplicationSlots(ds, n, h, as_of: AsOf(end)),
            async (c, n, at) => await Exec(c,
                "INSERT INTO pg_replication_slot_stats (collection_id, collection_time, server_id, server_name, slot_name, slot_type, plugin, database_name, is_active, active_pid, is_temporary, two_phase, wal_status, safe_wal_size_bytes, retained_wal_bytes, xmin_age, catalog_xmin_age, inactive_since, invalidation_reason, conflicting) VALUES ($1, $2, $3, $4, 's1', 'logical', 'pgoutput', 'appdb', FALSE, NULL, FALSE, FALSE, 'reserved', -1, 1000, NULL, NULL, NULL, NULL, FALSE)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), Id(n), n)),
        new("get_pg_xmin_horizon", "pg_xmin_horizon", "pg_xmin_horizon", false,
            (ds, n, h, end) => DarlingMcpPgXminTools.GetPgXminHorizon(ds, n, h, as_of: AsOf(end)),
            async (c, n, at) => await Exec(c,
                "INSERT INTO pg_xmin_horizon (collection_id, collection_time, server_id, server_name, source, xmin_age, holder, detail, is_winner) VALUES ($1, $2, $3, $4, 'session', 5000, 'pid 42', NULL, TRUE)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), Id(n), n)),
    ];

    public static IEnumerable<object[]> ToolNames() => Tools.Select(t => new object[] { t.Read });

    private static Tool Of(string read) => Tools.Single(t => t.Read == read);

    private static Task RunAsync(Tool t, string window, Func<NpgsqlConnection, NpgsqlDataSource, DateTime, string, Task> body) =>
        WindowFloorLiveHarness.RunAsync(ConnectionString, [t.Collector], [Name(t.Read, window)], [t.Table],
            (c, ds, end) => body(c, ds, end, Name(t.Read, window)));

    private static Task SeedServerAsync(NpgsqlConnection c, Tool t, string name, DateTime created, DateTime? runsFrom, DateTime end) =>
        WindowFloorLiveHarness.SeedServerAsync(c, name, created, t.Collector, runsFrom, 10, end, [t.Table], TestContext.Current.CancellationToken);

    /// <summary>
    /// #7878, #7910: stores the row, then makes the run that wrote it the collector's newest, because the four state reads call a row
    /// current only when it came from the newest successful run. The fixture's synthetic runs reach the window end and store nothing,
    /// which is a collector that looked later and found the row's state gone.
    /// </summary>
    private static async Task SeedRowAsync(Tool t, NpgsqlConnection c, string name, DateTime at)
    {
        await t.SeedRow(c, name, at);
        await WindowFloorLiveHarness.MakeRowCurrentAsync(c, name, t.Collector, at, TestContext.Current.CancellationToken);
    }

    [Theory]
    [MemberData(nameof(ToolNames))]
    public async Task ADataAnswer_ForAServerAddedTwoDaysAgo_NamesWhereCoverageStarts_RightAfterHoursBack_AgainstDevPostgres(string read)
    {
        var t = Of(read);
        await RunAsync(t, "added", async (c, ds, end, name) =>
        {
            var added = end.AddDays(-2);
            await SeedServerAsync(c, t, name, added, added, end);
            await SeedRowAsync(t, c, name, end.AddDays(-1));

            var root = WindowFloorLiveHarness.Parse(await t.Call(ds, name, 168, end));

            Assert.True(root.GetProperty("window_truncated").GetBoolean(), root.ToString());
            Assert.Equal(McpHelpers.FormatEffectiveStart(added), root.GetProperty("effective_start").GetString());
            Assert.Equal(DarlingMcpWindowNotice.Build(added, end.AddHours(-168), DarlingMcpWindowNotice.TableFor(read)).TruncationNote, root.GetProperty("truncation_note").GetString());

            var names = root.EnumerateObject().Select(p => p.Name).ToList();
            Assert.Equal(["effective_start", "window_truncated", "truncation_note"], names.Skip(names.IndexOf("hours_back") + 1).Take(3));
        });
    }

    /// <summary>The collector ran all week and stored nothing until a day back: its first row says nothing about when collection began.</summary>
    [Theory]
    [MemberData(nameof(ToolNames))]
    public async Task AQuietStart_WhereTheCollectorRanButStoredNoRowsEarly_GivesNoNotice_AgainstDevPostgres(string read)
    {
        var t = Of(read);
        await RunAsync(t, "quiet", async (c, ds, end, name) =>
        {
            await SeedServerAsync(c, t, name, end.AddDays(-30), end.AddDays(-9), end);
            await SeedRowAsync(t, c, name, end.AddDays(-1));

            var root = WindowFloorLiveHarness.Parse(await t.Call(ds, name, 168, end));

            Assert.False(root.GetProperty("window_truncated").GetBoolean(), root.ToString());
            Assert.Equal(JsonValueKind.Null, root.GetProperty("truncation_note").ValueKind);
        });
    }

    [Theory]
    [MemberData(nameof(ToolNames))]
    public async Task AShortWindow_WithRows_StartsNoProbe_AgainstDevPostgres(string read)
    {
        var t = Of(read);
        await RunAsync(t, "short", async (c, ds, end, name) =>
        {
            await SeedServerAsync(c, t, name, end.AddDays(-30), end.AddDays(-2), end);
            await SeedRowAsync(t, c, name, end.AddMinutes(-40));
            var calls = 0;
            DarlingMcpWindowNotice.TestOnlyProbe = () => { calls++; return Task.FromResult<DateTime?>(null); };

            var root = WindowFloorLiveHarness.Parse(await t.Call(ds, name, 1, end));

            Assert.Equal(0, calls);
            Assert.False(root.GetProperty("window_truncated").GetBoolean(), root.ToString());
        });
    }

    [Theory]
    [MemberData(nameof(ToolNames))]
    public async Task AFailedProbe_CostsTheNotice_NeverTheRows_AgainstDevPostgres(string read)
    {
        var t = Of(read);
        await RunAsync(t, "probefail", async (c, ds, end, name) =>
        {
            await SeedServerAsync(c, t, name, end.AddDays(-2), end.AddDays(-2), end);
            await SeedRowAsync(t, c, name, end.AddDays(-1));
            DarlingMcpWindowNotice.TestOnlyProbe = () => throw new TimeoutException("the probe's deadline passed");

            var root = WindowFloorLiveHarness.Parse(await t.Call(ds, name, 168, end));

            Assert.False(McpHelpers.IsErrorEnvelope(root.ToString()), root.ToString());
            Assert.False(root.TryGetProperty("effective_start", out _));
            Assert.False(root.TryGetProperty("window_truncated", out _));
            Assert.False(root.TryGetProperty("truncation_note", out _));
            Assert.True(root.TryGetProperty("replicas", out _) || root.GetProperty("status").GetString() is "blocking_sampled" or "session_states" or "holder_present" or "tables_with_pending_maintenance" or "slots_present", root.ToString());
        });
    }

    /// <summary>An all-clear over a window that begins before collection did: nothing was stored, but the collector's runs show where it started.</summary>
    [Theory]
    [MemberData(nameof(ToolNames))]
    public async Task AnAllClear_PastCoverage_CarriesHints_AgainstDevPostgres(string read)
    {
        var t = Of(read);
        await RunAsync(t, "empty", async (c, ds, end, name) =>
        {
            var began = end.AddMinutes(-30);
            await SeedServerAsync(c, t, name, began, began, end);

            var root = WindowFloorLiveHarness.Parse(await t.Call(ds, name, 3, end));

            Assert.False(root.TryGetProperty("window_truncated", out _), "an empty answer carries the keys under hints, not at the top: " + root);
            var hints = root.GetProperty("hints");
            Assert.True(hints.GetProperty("window_truncated").GetBoolean(), root.ToString());
            Assert.Equal(McpHelpers.FormatEffectiveStart(began), hints.GetProperty("effective_start").GetString());
            Assert.False(string.IsNullOrEmpty(hints.GetProperty("truncation_note").GetString()));
        });
    }

    /// <summary>The quiet claim (#4966): over a window the collector began inside, the answer names where the data starts instead of calling the stretch before it quiet; over a covered window it keeps its words.</summary>
    [Theory]
    [InlineData("get_pg_replication_stats", "that is the expected answer", false)]
    [InlineData("get_pg_xmin_horizon", "Vacuum is free to reclaim dead rows", true)]
    [InlineData("get_pg_session_states", "a real all-clear rather than missing data", false)]
    [InlineData("get_pg_autovacuum_health", "the healthy case rather than missing data", true)]
    [InlineData("get_pg_replication_slots", "so it is not itself retaining WAL", true)]
    public async Task AnAllClear_ClaimsQuiet_OnlyOverACoveredWindow_AgainstDevPostgres(string read, string coveredClaim, bool inFinding)
    {
        var t = Of(read);
        string Text(JsonElement root) => inFinding ? root.GetProperty("finding").GetString()! : root.GetProperty("message").GetString()!;

        await RunAsync(t, "quietclaim", async (c, ds, end, name) =>
        {
            var began = end.AddMinutes(-30);
            await SeedServerAsync(c, t, name, began, began, end);
            var cut = WindowFloorLiveHarness.Parse(await t.Call(ds, name, 3, end));
            Assert.True(cut.GetProperty("hints").GetProperty("window_truncated").GetBoolean(), cut.ToString());
            Assert.Contains(" was watched, and nothing was found in it.", Text(cut), StringComparison.Ordinal);
            Assert.DoesNotContain(coveredClaim, Text(cut), StringComparison.Ordinal);
            if (read == "get_pg_xmin_horizon")
            {
                /* The cut factual part claims only the captures the store holds, never the whole window. */
                Assert.Contains("in the captures the store holds", Text(cut), StringComparison.Ordinal);
                Assert.DoesNotContain("in this window", Text(cut), StringComparison.Ordinal);
                Assert.EndsWith(" was watched, and nothing was found in it.", Text(cut), StringComparison.Ordinal);
            }

            await SeedServerAsync(c, t, name, end.AddDays(-30), end.AddDays(-30), end);
            var covered = WindowFloorLiveHarness.Parse(await t.Call(ds, name, 3, end));
            Assert.False(covered.GetProperty("hints").GetProperty("window_truncated").GetBoolean(), covered.ToString());
            Assert.Contains(coveredClaim, Text(covered), StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain(" was watched, and nothing was found in it.", Text(covered), StringComparison.Ordinal);
        });
    }

    /// <summary>#12948: the all-clear stands only over a range watched to its end. Session states and xmin answer a range with no successful capture before this. These reads take coverage from the logged runs, so a purge does not show here.</summary>
    [Theory]
    [InlineData("get_pg_replication_stats", "that is the expected answer", "held stopped failed")]
    [InlineData("get_pg_autovacuum_health", "the healthy case rather than missing data", "held stopped failed")]
    [InlineData("get_pg_replication_slots", "so it is not itself retaining WAL", "held stopped failed")]
    [InlineData("get_pg_session_states", "a real all-clear rather than missing data", "held stopped")]
    [InlineData("get_pg_xmin_horizon", "Vacuum is free to reclaim dead rows", "held stopped")]
    public async Task AnAllClear_SaysWhatWasWatched_AgainstDevPostgres(string read, string coveredClaim, string states)
    {
        var t = Of(read);
        await RunAsync(t, "watch", async (c, ds, end, name) =>
        {
            foreach (var state in states.Split(' '))
            {
                await WindowFloorLiveHarness.SeedWatchStateAsync(c, name, t.Collector, state, end, [t.Table], TestContext.Current.CancellationToken);
                var root = WindowFloorLiveHarness.Parse(await t.Call(ds, name, 24, end));

                Assert.Equal(state is "held" or "stopped" ? "empty" : "unavailable", root.GetProperty("status").GetString());
                WindowFloorLiveHarness.AssertWatchState(
                    root, root.GetProperty(root.TryGetProperty("finding", out _) ? "finding" : "message").GetString()!, state, coveredClaim);
            }
        });
    }

    /// <summary>#12948: the log and event reads call an empty range healthy only where their collector watched it. Instance events answer a failed run before this.</summary>
    [Theory]
    [InlineData("pg_deadlocks", "the server had no deadlocks, which is the healthy answer", "held stopped none failed")]
    [InlineData("pg_log_events", "the server wrote none, which is the healthy answer", "held stopped none failed")]
    [InlineData("pg_instance_events", "AWS recorded none, which is the healthy answer", "held stopped")]
    public Task AnEmptyEventRead_SaysWhatWasWatched_AgainstDevPostgres(string collector, string coveredClaim, string states)
    {
        var name = "pgwin-event-" + collector.Replace('_', '-');
        return WindowFloorLiveHarness.RunAsync(ConnectionString, [collector], [name], [collector], async (c, ds, end) =>
        {
            var ct = TestContext.Current.CancellationToken;
            foreach (var state in states.Split(' '))
            {
                await WindowFloorLiveHarness.SeedWatchStateAsync(c, name, collector, state == "none" ? "stopped" : state, end, [collector], ct);
                if (state == "none")
                {
                    await DarlingMcpTestData.ExecAsync(c, ct, "DELETE FROM collection_log WHERE server_name = $1 AND collector_name = $2", name, collector);
                }

                /* #13135: the short answer speaks for the signals and the cluster too, so their collectors watched the day. */
                for (var minutesAgo = 5; collector == "pg_instance_events" && minutesAgo < 24 * 60; minutesAgo += 15)
                {
                    await WindowFloorLiveHarness.SeedRunAsync(c, name, "pg_instance_metrics", "SUCCESS", end.AddMinutes(-minutesAgo), ct);
                    await WindowFloorLiveHarness.SeedRunAsync(c, name, "pg_instance_cluster", "SUCCESS", end.AddMinutes(-minutesAgo), ct);
                }

                var root = WindowFloorLiveHarness.Parse(collector switch
                {
                    "pg_deadlocks" => await DarlingMcpPgDeadlockTools.GetPgDeadlocks(ds, name, 24, as_of: AsOf(end)),
                    "pg_log_events" => await DarlingMcpPgLogEventTools.GetPgLogEvents(ds, name, 24, as_of: AsOf(end)),
                    _ => await DarlingMcpPgInstanceEventsTools.GetPgInstanceEvents(ds, name, 24, as_of: AsOf(end)),
                });
                Assert.True(root.GetProperty("status").GetString() == (state is "held" or "stopped" ? "empty" : "unavailable"), root.ToString());
                var text = root.GetProperty("message").GetString()!;
                if (state == "none")
                {
                    Assert.Contains("did not run in this range, so nothing was watched.", text, StringComparison.Ordinal);
                    Assert.DoesNotContain(coveredClaim, text, StringComparison.Ordinal);
                }
                else
                {
                    WindowFloorLiveHarness.AssertWatchState(root, text, state, coveredClaim);
                }
            }
        });
    }

    /// <summary>#12948: the index usage and table bloat answers with no snapshot carry the watched-range state under hints.</summary>
    [Theory]
    [InlineData("pg_index_usage_stats")]
    [InlineData("pg_table_bloat_stats")]
    public Task ANoSnapshotAnswer_CarriesTheWatchState_AgainstDevPostgres(string collector)
    {
        var name = "pgwin-nosnap-" + collector.Replace('_', '-');
        return WindowFloorLiveHarness.RunAsync(ConnectionString, [collector], [name], [collector], async (c, ds, end) =>
        {
            await WindowFloorLiveHarness.SeedWatchStateAsync(c, name, collector, "failed", end, [collector], TestContext.Current.CancellationToken);
            var root = WindowFloorLiveHarness.Parse(collector == "pg_index_usage_stats"
                ? await DarlingMcpPgIndexUsageTools.GetPgIndexUsage(ds, name, 24, as_of: AsOf(end))
                : await DarlingMcpPgTableBloatTools.GetPgTableBloat(ds, name, 24, as_of: AsOf(end)));

            Assert.Equal("unavailable", root.GetProperty("status").GetString());
            var hints = root.GetProperty("hints");
            Assert.Equal("every_run_failed", hints.GetProperty("window_state").GetString());
            Assert.Contains("and no run succeeded", hints.GetProperty("truncation_note").GetString(), StringComparison.Ordinal);
        });
    }

    [Theory]
    [MemberData(nameof(ToolNames))]
    public async Task ANotCollectedAnswer_StaysBare_AndStartsNoProbe_AgainstDevPostgres(string read)
    {
        var t = Of(read);
        await RunAsync(t, "notcollected", async (c, ds, end, name) =>
        {
            await SeedServerAsync(c, t, name, end.AddDays(-30), null, end);
            await Exec(c, "UPDATE servers SET sql_engine_edition = $2, engine_kind = $3 WHERE server_id = $1", Id(name), 3, "sqlserver");
            var calls = 0;
            DarlingMcpWindowNotice.TestOnlyProbe = () => { calls++; return Task.FromResult<DateTime?>(null); };

            var root = WindowFloorLiveHarness.Parse(await t.Call(ds, name, 168, end));

            Assert.Equal("not_collected", root.GetProperty("status").GetString());
            Assert.False(root.TryGetProperty("hints", out _));
            Assert.Equal(0, calls);
        });
    }

    /// <summary>No capture at all in the window is not an all-clear and carries no notice: blocking's, session states' and xmin's unavailable.</summary>
    [Theory]
    [InlineData("get_pg_blocking")]
    [InlineData("get_pg_session_states")]
    [InlineData("get_pg_xmin_horizon")]
    public async Task ANoCaptureAnswer_StaysBare_AgainstDevPostgres(string read)
    {
        var t = Of(read);
        await RunAsync(t, "nocapture", async (c, ds, end, name) =>
        {
            await SeedServerAsync(c, t, name, end.AddDays(-30), null, end);

            var root = WindowFloorLiveHarness.Parse(await t.Call(ds, name, 1, end));

            Assert.False(root.TryGetProperty("window_truncated", out _));
            Assert.False(root.TryGetProperty("hints", out var hints) && hints.TryGetProperty("window_truncated", out _), root.ToString());
            Assert.NotEqual("empty", root.GetProperty("status").GetString());
        });
    }

    /// <summary>
    /// #8920: Aurora readers never appear in pg_stat_replication, so the empty answer on an Aurora target says that instead of
    /// inviting a search for a missing replica. Vanilla PostgreSQL keeps its words.
    /// </summary>
    [Theory]
    [InlineData(MonitoredEngineKind.AuroraPostgres, true)]
    [InlineData(MonitoredEngineKind.Postgres, false)]
    public async Task AnEmptyReplicationStatsRead_OnAnAuroraTarget_SaysReadersDoNotAppear_AgainstDevPostgres(string engineKind, bool aurora)
    {
        var t = Of("get_pg_replication_stats");
        await RunAsync(t, "aurora-" + engineKind, async (c, ds, end, name) =>
        {
            await SeedServerAsync(c, t, name, end.AddDays(-30), end.AddDays(-30), end);
            await Exec(c, "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", Id(name), engineKind);

            var message = WindowFloorLiveHarness.Parse(await t.Call(ds, name, 3, end)).GetProperty("message").GetString()!;

            Assert.Equal(aurora, message.Contains("Aurora readers use the shared storage volume", StringComparison.Ordinal));
            Assert.Equal(aurora, message.Contains("No standby was streaming", StringComparison.Ordinal));
            Assert.Equal(!aurora, message.Contains("No replica was connected", StringComparison.Ordinal));
            Assert.Equal(!aurora, message.Contains("check get_pg_replication_slots", StringComparison.Ordinal));
            Assert.Equal(aurora, message.Contains("That is not a replication fault", StringComparison.Ordinal));
            Assert.Contains("expected answer", message, StringComparison.Ordinal);

            /* A cut window drops the covered claim, so the reply leads with the factual sentence. */
            var began = end.AddMinutes(-30);
            await SeedServerAsync(c, t, name, began, began, end);
            await Exec(c, "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", Id(name), engineKind);
            var cut = WindowFloorLiveHarness.Parse(await t.Call(ds, name, 3, end));
            Assert.True(cut.GetProperty("hints").GetProperty("window_truncated").GetBoolean(), cut.ToString());
            var cutMessage = cut.GetProperty("message").GetString()!;
            Assert.Equal(aurora, cutMessage.StartsWith("No standby was streaming", StringComparison.Ordinal));
            Assert.Equal(!aurora, cutMessage.StartsWith("No replica was connected", StringComparison.Ordinal));
            Assert.DoesNotContain("expected answer", cutMessage, StringComparison.Ordinal);
        });
    }

    [Theory]
    [InlineData("get_pg_session_states")]
    [InlineData("get_pg_xmin_horizon")]
    public async Task RowsInAPartlyKeptWindow_AreCountedAgainstTheCapturesFromWhereTheRowsStart_AgainstDevPostgres(string read)
    {
        var t = Of(read);
        await RunAsync(t, "kept-part", async (c, ds, end, name) =>
        {
            /* #12933: a week that ends 25 days ago; the rows are kept 30 days, the runs longer. */
            var until = end.AddDays(-25);
            await SeedServerAsync(c, t, name, end.AddDays(-50), null, end);
            foreach (var at in new[] { end.AddDays(-31.5), end.AddDays(-31), end.AddDays(-28) })
            {
                await WindowFloorLiveHarness.SeedRunAsync(c, name, t.Collector, "SUCCESS", at, TestContext.Current.CancellationToken);
            }

            await SeedRowAsync(t, c, name, until.AddMinutes(-5));
            if (read == "get_pg_session_states")
            {
                await WindowFloorLiveHarness.SeedRunAsync(c, name, t.Collector, "SUCCESS", until.AddMinutes(-5), TestContext.Current.CancellationToken);
            }

            var root = WindowFloorLiveHarness.Parse(await t.Call(ds, name, 168, until));

            Assert.Equal(2, root.GetProperty("captures_in_window").GetInt64());
            if (read == "get_pg_xmin_horizon")
            {
                Assert.Equal(50, root.GetProperty("holders")[0].GetProperty("pct_of_window_winning").GetDouble());
            }
        });
    }
}
