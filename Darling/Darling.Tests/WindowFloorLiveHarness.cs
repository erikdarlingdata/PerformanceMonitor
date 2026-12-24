/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The shared scaffolding of the #4966 window-floor live cases for the collection log, plan corrections and memory pressure
/// events: the current-minute anchor, a server registered at a chosen instant with its collector runs logged, and the run
/// wrapper that sets the fleet schedule rows aside (the coverage probe reads the purge edge from them) and puts them back.
/// </summary>
internal static class WindowFloorLiveHarness
{
    /// <summary>The current minute, taken once per test: the coverage probe measures its purge edge from the store's own clock.</summary>
    public static DateTime AnchorNow()
    {
        var now = DateTime.UtcNow;
        return new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc);
    }

    public static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement.Clone();

    /// <summary>A server registered at <paramref name="created"/>, and its runs of <paramref name="collector"/> logged every
    /// <paramref name="stepMinutes"/> minutes from <paramref name="runsFrom"/> to <paramref name="runsTo"/> (none when null).</summary>
    public static async Task SeedServerAsync(
        NpgsqlConnection connection, string name, DateTime created, string collector, DateTime? runsFrom, int stepMinutes, DateTime runsTo,
        string[] tables, CancellationToken ct)
    {
        var serverId = ServerIdHelper.GetDeterministicHashCode(name);
        await DeleteServerAsync(connection, name, tables, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, serverId, name, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET created_date = $2 WHERE server_id = $1", serverId, DarlingMcpTestData.Naive(created));

        if (runsFrom is DateTime from)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT row_number() OVER (), $1, $2, $3, t, 12, 'SUCCESS', 0
FROM generate_series($4::timestamp, $5::timestamp, make_interval(mins => $6)) AS t",
                serverId, name, collector, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(runsTo), stepMinutes);
        }
    }

    /// <summary>#12948: clean runs of <paramref name="collector"/> from <paramref name="from"/> to <paramref name="to"/> on a server added before them, so the range between was watched.</summary>
    public static async Task SeedWatchedAsync(NpgsqlConnection connection, string name, string collector, DateTime from, DateTime to, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE collect.servers SET created_date = LEAST(created_date, $2) WHERE server_name = $1", name, DarlingMcpTestData.Naive(from.AddHours(-15)));
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT row_number() OVER () + (SELECT COALESCE(MAX(log_id), 0) FROM collect.collection_log), s.server_id, s.server_name, $2, t, 12, 'SUCCESS', 0
FROM collect.servers AS s CROSS JOIN generate_series($3::timestamp, $4::timestamp, interval '15 minutes') AS t WHERE s.server_name = $1",
            name, collector, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(to));
    }

    /// <summary>#13018: <see cref="SeedWatchedAsync"/> for the collectors behind a daily summary's blocking and deadlock counts.</summary>
    public static async Task SeedDaysWatchedAsync(NpgsqlConnection connection, string name, DateTime from, DateTime to, CancellationToken ct)
    {
        foreach (var collector in new[] { "blocked_process_report", "dmv_blocking_snapshot", "deadlocks" })
        {
            await SeedWatchedAsync(connection, name, collector, from, to, ct);
        }
    }

    /// <summary>#7167: one run of <paramref name="collector"/> at <paramref name="at"/> with <paramref name="status"/>. An ERROR or PERMISSIONS run is what a server the service cannot reach logs every cycle; a SUCCESS run minutes old is what makes a server collecting, whichever collector a test is about.</summary>
    public static Task SeedRunAsync(NpgsqlConnection connection, string name, string collector, string status, DateTime at, CancellationToken ct, int rows = 0) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT COALESCE(MAX(log_id), 0) + 1, $1, $2, $3, $4, 12, $5, $6 FROM collection_log",
            ServerIdHelper.GetDeterministicHashCode(name), name, collector, DarlingMcpTestData.Naive(at), status, rows);

    /// <summary>
    /// #12948: a server whose <paramref name="collector"/> ran every 10 minutes over the 24 hours to <paramref name="end"/>, in one of the
    /// watched-range states: <c>held</c>, <c>stopped</c> (no run in the last 12 hours), <c>failed</c> (every run an ERROR) or <c>purged</c>
    /// (the runs stored rows, and the caller seeds only the late ones the table still has). Another collector succeeds at the end, so the server is not offline.
    /// </summary>
    public static async Task SeedWatchStateAsync(
        NpgsqlConnection connection, string name, string collector, string state, DateTime end, string[] tables, CancellationToken ct)
    {
        await SeedServerAsync(connection, name, end.AddDays(-30), collector, end.AddHours(-24), 10, state == "stopped" ? end.AddHours(-12) : end, tables, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE collection_log SET status = $3, rows_collected = $4 WHERE server_id = $1 AND collector_name = $2",
            ServerIdHelper.GetDeterministicHashCode(name), collector, state == "failed" ? "ERROR" : "SUCCESS", state == "purged" ? 5 : 0);
        await SeedRunAsync(connection, name, "pg_server_properties", "SUCCESS", end.AddMinutes(-1), ct);
    }

    /// <summary>
    /// #12948: an empty answer claims quiet only over a held range. In every other state it says the state's own sentence and
    /// <c>hints.window_state</c> names the state.
    /// </summary>
    public static void AssertWatchState(System.Text.Json.JsonElement root, string text, string state, string coveredClaim)
    {
        var (word, sentence) = state switch
        {
            "held" => ("all_clear", coveredClaim),
            "stopped" or "purged" => ("partly_watched", " was watched, and nothing was found in it."),
            _ => ("every_run_failed", "and no run succeeded"),
        };
        Assert.Equal(word, root.GetProperty("hints").GetProperty("window_state").GetString());
        Assert.Contains(sentence, text, StringComparison.Ordinal);
        if (state == "held")
        {
            Assert.DoesNotContain("was watched", text, StringComparison.Ordinal);
        }
        else
        {
            Assert.DoesNotContain(coveredClaim, text, StringComparison.Ordinal);
        }
    }

    /// <summary>The collectors whose reads call a row current only when it came from the collector's newest successful run (<see cref="PgCurrentCapture"/>).</summary>
    private static readonly string[] CurrentCaptureCollectors = ["pg_xmin_horizon", "pg_autovacuum_stats", "pg_replication_slots", "pg_wraparound_stats"];

    /// <summary>
    /// #7878, #7910: after a row of one of <see cref="CurrentCaptureCollectors"/> is stored at <paramref name="at"/>, drops the collector's
    /// runs from that instant on and logs one SUCCESS run a second later, so the row belongs to the newest run and the read reports it as
    /// current. Any other collector is left alone.
    /// </summary>
    public static async Task MakeRowCurrentAsync(NpgsqlConnection connection, string name, string collector, DateTime at, CancellationToken ct)
    {
        if (Array.IndexOf(CurrentCaptureCollectors, collector) < 0)
        {
            return;
        }

        await DarlingMcpTestData.ExecAsync(connection, ct,
            "DELETE FROM collection_log WHERE server_id = $1 AND collector_name = $2 AND collection_time >= $3",
            ServerIdHelper.GetDeterministicHashCode(name), collector, DarlingMcpTestData.Naive(at));
        await SeedRunAsync(connection, name, collector, "SUCCESS", at.AddSeconds(1), ct);
    }

    public static async Task DeleteServerAsync(NpgsqlConnection connection, string name, string[] tables, CancellationToken ct)
    {
        var serverId = ServerIdHelper.GetDeterministicHashCode(name);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_collector_schedules WHERE server_id = $1", serverId);
        foreach (var table in tables)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM {table} WHERE server_id = $1", serverId);
        }

        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", serverId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", serverId);
    }

    /// <summary>Runs <paramref name="body"/> with the fleet-wide schedule rows of <paramref name="collectors"/> set aside, then restores
    /// them, clears the probe seam and deletes the servers in <paramref name="serverNames"/> (and their <paramref name="tables"/> rows).</summary>
    public static async Task RunAsync(
        string? cs, string[] collectors, string[] serverNames, string[] tables, Func<NpgsqlConnection, NpgsqlDataSource, DateTime, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live window-floor test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var saved = new List<(string Name, int? Frequency, int? Retention, bool Enabled, string[]? Databases)>();
        if (collectors.Length > 0)
        {
            await using var save = new NpgsqlCommand(
                "SELECT collector_name, frequency_minutes, retention_days, enabled, databases FROM config_collector_schedules WHERE server_id IS NULL AND lower(collector_name) = ANY($1)", connection);
            save.Parameters.AddWithValue(collectors);
            await using (var reader = await save.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    saved.Add((reader.GetString(0),
                        reader.IsDBNull(1) ? null : reader.GetInt32(1),
                        reader.IsDBNull(2) ? null : reader.GetInt32(2),
                        reader.GetBoolean(3),
                        reader.IsDBNull(4) ? null : (string[])reader.GetValue(4)));
                }
            }

            await using var clear = new NpgsqlCommand("DELETE FROM config_collector_schedules WHERE server_id IS NULL AND lower(collector_name) = ANY($1)", connection);
            clear.Parameters.AddWithValue(collectors);
            await clear.ExecuteNonQueryAsync(ct);
        }

        var bodySucceeded = false;
        try
        {
            await body(connection, postgres, AnchorNow());
            bodySucceeded = true;
        }
        finally
        {
            foreach (var row in saved)
            {
                await DarlingMcpTestData.ExecAsync(connection, CancellationToken.None,
                    "INSERT INTO config_collector_schedules (server_id, collector_name, frequency_minutes, retention_days, enabled, databases) VALUES (NULL, $1, $2, $3, $4, $5) ON CONFLICT DO NOTHING",
                    row.Name, (object?)row.Frequency ?? DBNull.Value, (object?)row.Retention ?? DBNull.Value, row.Enabled, (object?)row.Databases ?? DBNull.Value);
            }

            await LiveStoreCleanup.RunOwnedAsync(bodySucceeded, () =>
            {
                PerformanceMonitor.Darling.Service.Mcp.DarlingMcpWindowNotice.TestOnlyProbe = null;
                return Task.CompletedTask;
            });
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                foreach (var name in serverNames)
                {
                    await DeleteServerAsync(cleanup, name, tables, cleanupCt);
                }
            });
        }
    }
}
