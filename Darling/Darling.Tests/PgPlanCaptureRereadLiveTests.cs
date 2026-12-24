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
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12641: each read covers the last read's overlap of the log again, and a plan row has nothing that identifies one
/// execution, so the collector itself must leave out what the last read saw. Run over the real log of a self-hosted target,
/// on the stderr and csvlog routes, text and binary.
/// </summary>
[Collection("pg-log-rotation")]
public sealed class PgPlanCaptureRereadLiveTests
{
    private static CollectorContext NewContext(IReadOnlyDictionary<string, string> state, bool csv, bool binary) => new()
    {
        ServerId = 1,
        ServerName = "live-target",
        CollectionTime = DateTime.UtcNow,
        Deltas = new CollectorDeltaCalculator(),
        Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = 18, PostgresVersionNum = 180000 },
        State = state,
        PgLogUsesCsvlog = csv,
        PgReadBinaryFileGranted = binary,
    };

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task AnExecutionIsStoredOnce_HoweverOftenTheOverlapIsReadAgain(bool csv, bool binary)
    {
        var variable = csv ? "DARLING_TEST_PG_LOGROTATE_CSV" : "DARLING_TEST_PG_LOGROTATE";
        var target = Environment.GetEnvironmentVariable(variable);
        Assert.SkipWhen(string.IsNullOrEmpty(target), "Set " + variable + " to a target started with logging_collector = on.");
        var ct = TestContext.Current.CancellationToken;

        await using var reading = new NpgsqlConnection(target);
        await reading.OpenAsync(ct);
        await using var workload = new NpgsqlConnection(target);
        await workload.OpenAsync(ct);

        var table = "pm12641_" + Guid.NewGuid().ToString("N")[..10];
        await ExecAsync(workload, "SELECT pg_catalog.pg_rotate_logfile()", ct);
        await ExecAsync(workload, $"CREATE TABLE {table} (id int)", ct);
        await ExecAsync(
            workload,
            "LOAD 'auto_explain'; SET auto_explain.log_min_duration = 0; SET auto_explain.log_format = 'json'; SET compute_query_id = on",
            ct);
        var execute = $"SELECT id FROM {table}";
        await ExecAsync(workload, execute, ct);
        await ExecAsync(workload, execute, ct);

        var (first, state) = await UntilAsync(reading, new Dictionary<string, string>(), csv, binary, table, 2, ct);
        Assert.Equal(2, first);

        var (again, afterAgain) = await CycleAsync(reading, state, csv, binary, table, ct);
        Assert.Equal(0, again);

        /* A read that ended inside the second entry: the next read stores that one whole, and only that one. */
        var (cut, _) = await CycleAsync(reading, await CutInsideLastEntryAsync(reading, state, csv, table, ct), csv, binary, table, ct);
        Assert.Equal(1, cut);

        /* One more execution of the same statement is one more row, and only that one. */
        await ExecAsync(workload, execute, ct);
        var (next, afterNext) = await UntilAsync(reading, afterAgain, csv, binary, table, 1, ct);
        Assert.Equal(1, next);

        /* A rotation loses nothing: the old file is finished and the new one is read whole. */
        await ExecAsync(workload, execute, ct);
        await ExecAsync(workload, "SELECT pg_catalog.pg_rotate_logfile()", ct);
        await ExecAsync(workload, execute, ct);
        var (rotated, _) = await UntilAsync(reading, afterNext, csv, binary, table, 2, ct);
        Assert.Equal(2, rotated);

        /* A file that no longer holds what was seen (recycled) leaves nothing out. */
        var seenKey = csv ? "log_seen_csv" : "log_seen";
        var recycled = new Dictionary<string, string>(afterNext);
        var seen = recycled[seenKey].Split('|', 4);
        seen[2] = seen[2] == "1" ? "2" : "1";
        recycled[seenKey] = string.Join('|', seen);
        var (unproven, _) = await CycleAsync(reading, recycled, csv, binary, table, ct);
        var (proven, _) = await CycleAsync(reading, afterNext, csv, binary, table, ct);
        Assert.True(unproven > proven, $"with an unproven overlap {unproven} rows, with a proven one {proven}");
    }

    /// <summary>The state a read leaves when the file ended at the last mention of <paramref name="table"/>, inside its plan.</summary>
    private static async Task<Dictionary<string, string>> CutInsideLastEntryAsync(
        NpgsqlConnection connection, Dictionary<string, string> state, bool csv, string table, CancellationToken ct)
    {
        var key = csv ? "log_seen_csv" : "log_seen";
        var file = state[key].Split('|', 4)[3];

        await using var read = new NpgsqlCommand("SELECT pg_catalog.pg_read_binary_file(pg_catalog.current_setting('log_directory') || '/' || $1)", connection);
        read.Parameters.AddWithValue(file);
        var bytes = (byte[])(await read.ExecuteScalarAsync(ct))!;
        var end = bytes.AsSpan().LastIndexOf(Encoding.ASCII.GetBytes(table));
        Assert.True(end > 0, "the log file holds no entry naming " + table);
        var length = Math.Min(end, 256);

        await using var hash = new NpgsqlCommand("SELECT pg_catalog.hashtext(pg_catalog.encode($1, 'hex'))", connection);
        hash.Parameters.AddWithValue(bytes[(end - length)..end]);

        return new Dictionary<string, string>(state) { [key] = $"{end}|{length}|{(int)(await hash.ExecuteScalarAsync(ct))!}|{file}" };
    }

    /// <summary>Reads until the rows naming <paramref name="table"/> reach <paramref name="want"/>: the logging collector writes asynchronously.</summary>
    private static async Task<(int Rows, Dictionary<string, string> State)> UntilAsync(
        NpgsqlConnection connection, Dictionary<string, string> state, bool csv, bool binary, string table, int want, CancellationToken ct)
    {
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (true)
        {
            var (rows, next) = await CycleAsync(connection, state, csv, binary, table, ct);
            if (rows >= want || DateTime.UtcNow > deadline)
            {
                return (rows, next);
            }

            await Task.Delay(200, ct);
        }
    }

    private static async Task<(int Rows, Dictionary<string, string> State)> CycleAsync(
        NpgsqlConnection connection, Dictionary<string, string> state, bool csv, bool binary, string table, CancellationToken ct)
    {
        var context = NewContext(state, csv, binary);
        await using var command = LiveTailQuery.Command(PgPlanCaptureCollector.Instance.BuildQuery(context), connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = await PgPlanCaptureCollector.Instance.ReadAsync(reader, context, ct);

        var next = new Dictionary<string, string>(state);
        foreach (var (key, value) in context.PendingState)
        {
            next[key] = value;
        }

        return (rows.Count(r => r.PlanJson.Contains(table, StringComparison.Ordinal)), next);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
