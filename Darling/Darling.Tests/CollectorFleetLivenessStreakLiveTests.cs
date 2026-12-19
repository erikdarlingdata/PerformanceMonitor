/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the test seeds its own scratch database, so nothing here shares rows with another test. */
/// <summary>
/// #12147 (gated, DARLING_TEST_PG): the fleet collection-health statement returns, for a server whose newest runs are empty successes,
/// the runs of that streak, the gaps between them and the seven days' newest productive run, and leaves the server's other values on
/// the window it was asked for. A collector that cannot stop producing does not read the streak.
/// </summary>
public sealed class CollectorFleetLivenessStreakLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the fleet collection-health streak test.";

    private const string Collector = "wait_stats";

    private static readonly DateTime End = new(2026, 12, 19, 12, 0, 0, DateTimeKind.Unspecified);

    private sealed record Row(long Runs, DateTime? LastProductive, long TotalRuns, ObservedQuietGaps? Streak, DateTime? StreakLastProductive);

    private static async Task<Dictionary<int, Row>> ReadAsync(NpgsqlConnection connection, bool countEmptySuccessStreak, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(CollectorFleetLiveness.LivenessSql("collection_log", countEmptySuccessStreak), connection);
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = Collector });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = End.AddHours(-24) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = End });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(CollectorFleetLiveness.BandWindowStart(End), DateTimeKind.Unspecified) });

        var rows = new Dictionary<int, Row>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows[reader.GetInt32(0)] = new Row(
                Convert.ToInt64(reader.GetValue(3), System.Globalization.CultureInfo.InvariantCulture),
                reader.IsDBNull(12) ? null : reader.GetDateTime(12),
                Convert.ToInt64(reader.GetValue(13), System.Globalization.CultureInfo.InvariantCulture),
                CollectorFleetLiveness.ReadEmptySuccessStreak(
                    reader.IsDBNull(14) ? null : Convert.ToInt64(reader.GetValue(14), System.Globalization.CultureInfo.InvariantCulture),
                    reader.IsDBNull(15) ? null : Convert.ToDouble(reader.GetValue(15), System.Globalization.CultureInfo.InvariantCulture),
                    reader.IsDBNull(16) ? null : reader.GetString(16)),
                reader.IsDBNull(17) ? null : reader.GetDateTime(17));
        }

        return rows;
    }

    [Fact]
    public async Task AServerWhoseNewestRunsAreEmptySuccesses_ReturnsItsStreakFromTheSevenDays_AndKeepsItsWindowValues()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);

            long logId = 1;
            async Task RunAsync(int server, string status, TimeSpan age, int rows) =>
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected) VALUES ($1,$2,$3,$4,$5,0,$6,NULL,$7)",
                    logId++, server, "streak-" + server, Collector, End - age, status, rows);

            /* 201: rows 30 hours ago, outside the 24 hours, then three empty successes: a 27 hour gap and two of 30 minutes. */
            await RunAsync(201, "SUCCESS", TimeSpan.FromHours(30), 9);
            await RunAsync(201, "SUCCESS", TimeSpan.FromHours(3), 0);
            await RunAsync(201, "SUCCESS", TimeSpan.FromMinutes(150), 0);
            await RunAsync(201, "SUCCESS", TimeSpan.FromHours(2), 0);

            /* 202: the newest run stored rows, so there is no streak. 203: an empty success then an error, which breaks the streak. */
            await RunAsync(202, "SUCCESS", TimeSpan.FromHours(2), 0);
            await RunAsync(202, "SUCCESS", TimeSpan.FromHours(1), 4);
            await RunAsync(203, "SUCCESS", TimeSpan.FromHours(30), 9);
            await RunAsync(203, "SUCCESS", TimeSpan.FromHours(2), 0);
            await RunAsync(203, "ERROR", TimeSpan.FromHours(1), 0);

            /* 204: the 24 hours hold the run that stored rows and the three empty successes after it, so its streak is the window's own. */
            await RunAsync(204, "SUCCESS", TimeSpan.FromHours(4), 9);
            await RunAsync(204, "SUCCESS", TimeSpan.FromHours(3), 0);
            await RunAsync(204, "SUCCESS", TimeSpan.FromMinutes(150), 0);
            await RunAsync(204, "SUCCESS", TimeSpan.FromHours(2), 0);

            /* 205: the 24 hours hold the error that broke the streak and no run that stored rows, so only the newest productive run is the seven days'. */
            await RunAsync(205, "SUCCESS", TimeSpan.FromHours(30), 9);
            await RunAsync(205, "ERROR", TimeSpan.FromHours(4), 0);
            await RunAsync(205, "SUCCESS", TimeSpan.FromHours(3), 0);
            await RunAsync(205, "SUCCESS", TimeSpan.FromHours(2), 0);

            var rows = await ReadAsync(connection, countEmptySuccessStreak: true, ct);

            var inWindow = rows[204];
            Assert.NotNull(inWindow.Streak);
            Assert.Equal(3, inWindow.Streak.Runs);
            Assert.Equal(120, inWindow.Streak.ShortGapMinutes, 3);
            Assert.Empty(inWindow.Streak.LongGapMinutes);
            Assert.Equal(End.AddHours(-4), inWindow.StreakLastProductive);
            Assert.Equal(End.AddHours(-4), inWindow.LastProductive);
            Assert.Equal(4, inWindow.Runs);

            var afterError = rows[205];
            Assert.NotNull(afterError.Streak);
            Assert.Equal(2, afterError.Streak.Runs);
            Assert.Equal(120, afterError.Streak.ShortGapMinutes, 3);
            Assert.Empty(afterError.Streak.LongGapMinutes);
            Assert.Equal(End.AddHours(-30), afterError.StreakLastProductive);
            Assert.Null(afterError.LastProductive);
            Assert.Equal(3, afterError.Runs);

            var stopped = rows[201];
            Assert.NotNull(stopped.Streak);
            Assert.Equal(3, stopped.Streak.Runs);
            Assert.Equal(60, stopped.Streak.ShortGapMinutes, 3);
            Assert.Equal(27 * 60, Assert.Single(stopped.Streak.LongGapMinutes), 3);
            Assert.Equal(End.AddHours(-30), stopped.StreakLastProductive);

            /* Its other values stay the window's: three runs, no productive run in the 24 hours. */
            Assert.Equal(3, stopped.Runs);
            Assert.Equal(3, stopped.TotalRuns);
            Assert.Null(stopped.LastProductive);

            Assert.Null(rows[202].Streak);
            Assert.Null(rows[203].Streak);

            /* A collector that cannot stop producing reads no streak, from the seven days or from the window. */
            var resting = await ReadAsync(connection, countEmptySuccessStreak: false, ct);
            Assert.Null(resting[201].Streak);
            Assert.Null(resting[201].StreakLastProductive);
            Assert.Equal(3, resting[201].Runs);
            Assert.Null(resting[204].Streak);
            Assert.Equal(End.AddHours(-4), resting[204].LastProductive);
            Assert.Null(resting[205].Streak);
            Assert.Null(resting[205].StreakLastProductive);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
