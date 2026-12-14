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
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10775 review round 2, end to end on a scratch store: the record of the days the interval daily built from part of a day, and the
/// day-grain daily's refresh that skips them. Each test seeds eleven days, refreshes the whole chain, and writes the record's row
/// directly where it needs a recorded day.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test here goes through
   ScratchPostgres.CreateAsync, which reaches DARLING_TEST_PG only to CREATE and DROP its own database and then
   works entirely inside it. It never touches the shared database's tables, so it cannot race the live
   collection, and serializing it would be pure slowdown. Leave it out; this comment is here so the next sweep
   does not "fix" it. */
public sealed class IntervalDailyPartialDayRecordLiveTests
{
    private const int ServerId = -1077501;
    private const string ServerName = "partial-day-record";
    private const int Days = 11;

    /// <summary>Fixed anchor day (never wall clock), so the tests pass at any hour.</summary>
    private static readonly DateTime D0 = new(2026, 3, 2, 0, 0, 0, DateTimeKind.Unspecified);

    private static readonly string Hourly = TimescaleSupport.QueryStoreStatsIntervalHourlyView;
    private static readonly string Parent = TimescaleSupport.QueryStoreStatsIntervalDailyView;
    private static readonly string Child = TimescaleSupport.QueryStoreStatsDayGrainDailyView;
    private static readonly string CorrectedHourly = TimescaleSupport.QueryStoreStatsCorrectedHourlyView;
    private static readonly string CorrectedDaily = TimescaleSupport.QueryStoreStatsCorrectedDailyView;

    /// <summary>The clock a repair runs as of: its retention cutoffs fall before every source chunk of the store, so no chunk counts as
    /// droppable (#10720 item 6).</summary>
    private static readonly DateTime RetentionClock = D0.AddDays(5);

    /// <summary>The interval hourly's oldest day starts at midnight: it holds D0+5 on, the interval daily also holds D0 to D0+4.</summary>
    private static readonly DateTime WholeEdge = D0.AddDays(5);

    /// <summary>The interval hourly's oldest day starts mid-day: it holds D0+5 from 10:00 on.</summary>
    private static readonly DateTime PartialEdge = D0.AddDays(5).AddHours(10);

    /// <summary>The scratch database's connection string, for a test that needs more sessions.</summary>
    private static readonly AsyncLocal<string?> ScratchConnectionString = new();

    /// <summary>#10775 review: with two recorded days the refresh runs the newer part, the middle part, then the older part. A part can run
    /// for minutes, and the interval daily's retention moves its oldest day under it. The newer part waits on a lock here, and the
    /// retention drops the interval daily's days below D0+6 during the wait. The middle part (D0+4 to D0+7) must start at the floor read
    /// after that, D0+6, and not at its own start: a forced refresh from D0+4 empties the day-grain rows of D0+4 and D0+5, which the
    /// interval daily no longer holds.</summary>
    [Fact]
    public async Task ForcedRepair_OfTheDayGrainDaily_AroundTwoRecordedDays_ReadsTheFloorBeforeTheMiddlePart()
    {
        var older = D0.AddDays(3);
        var newer = D0.AddDays(7);
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            await WriteRecordAsync(connection, ct, older, newer);
            var before = await SnapshotAsync(connection, Child, ct);
            Assert.Equal(Days, before.Count);
            var relation = await ResolveAsync(connection, Child, ct);

            await using var other = new NpgsqlConnection(ScratchConnectionString.Value);
            await other.OpenAsync(ct);
            var hold = await other.BeginTransactionAsync(ct);
            await using (var lockChild = new NpgsqlCommand($"LOCK TABLE {relation} IN SHARE ROW EXCLUSIVE MODE", other, hold))
            {
                await lockChild.ExecuteNonQueryAsync(ct);
            }

            await using (var timeout = new NpgsqlCommand("SET lock_timeout = '100ms'", connection))
            {
                await timeout.ExecuteNonQueryAsync(ct);
            }

            var notices = new List<string>();
            var waits = 0;
            await RollupBackfill.RunSliceResultAtAsync(
                connection, Child, D0, D0.AddDays(Days), new RefreshDisclosure(notices.Add), RetentionClock, ct, concurrentRefreshAttempts: 3, force: true,
                concurrentWait: _ =>
                {
                    waits++;
                    if (waits > 1)
                    {
                        return;
                    }

                    hold.Rollback();
                    DropChunksAsync(other, Parent, D0.AddDays(6), ct).GetAwaiter().GetResult();
                });

            Assert.Equal(1, waits);
            Assert.Equal(D0.AddDays(6), await OldestAsync(connection, Parent, ct));
            Assert.Equal(2, notices.Count);

            var after = await SnapshotAsync(connection, Child, ct);
            AssertSame(before.Where(d => d.Key < D0.AddDays(6)).ToDictionary(d => d.Key, d => d.Value),
                after.Where(d => d.Key < D0.AddDays(6)).ToDictionary(d => d.Key, d => d.Value),
                "the middle part of the day-grain daily's refresh, after the interval daily's retention moved");
        }, oneDayParentChunks: true);
    }

    /// <summary>#10775 review: a recorded day is cleared only when the refresh really rebuilt it from a whole day. The interval hourly's
    /// retention drops chunks while a forced refresh waits for a lock (the same wait a long repair has), so the hourly's oldest bucket
    /// is in the middle of the recorded day when the refresh builds it. Read before the refresh, the oldest bucket was a midnight below the
    /// day and the day was cleared as whole, after which a day-grain repair replaced its retained totals with the partial ones.</summary>
    [Fact]
    public async Task ForcedRepair_OfTheIntervalDaily_WhenTheHourlyRetentionMovesIntoARecordedDay_KeepsTheDayRecorded()
    {
        var day = D0.AddDays(7);
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            await WriteRecordAsync(connection, ct, day);
            Assert.Equal(WholeEdge, await OldestAsync(connection, Hourly, ct));
            var relation = await ResolveAsync(connection, Parent, ct);

            await using var other = new NpgsqlConnection(ScratchConnectionString.Value);
            await other.OpenAsync(ct);
            var hold = await other.BeginTransactionAsync(ct);
            await using (var lockParent = new NpgsqlCommand($"LOCK TABLE {relation} IN SHARE ROW EXCLUSIVE MODE", other, hold))
            {
                await lockParent.ExecuteNonQueryAsync(ct);
            }

            await using var retention = new NpgsqlConnection(ScratchConnectionString.Value);
            await retention.OpenAsync(ct);

            /* The repair reads the hourly's oldest bucket, then blocks on the interval daily's lock. */
            var repair = Task.Run(() => RollupBackfill.RepairResultAtAsync(connection, Parent, day, day.AddDays(1), Silent(), RetentionClock, ct), ct);
            var repairPid = connection.ProcessID;
            await TestWait.UntilAsync(async () =>
            {
                await using var probe = new NpgsqlCommand("SELECT count(*) FROM pg_stat_activity WHERE pid = $1 AND wait_event_type = 'Lock'", retention);
                probe.Parameters.AddWithValue(repairPid);
                return (long)(await probe.ExecuteScalarAsync(ct))! > 0;
            }, "the interval daily's refresh to wait for the lock", TimeSpan.FromSeconds(60), ct);

            await RetainFromAsync(retention, day.AddHours(10), ct);
            Assert.Equal(day.AddHours(10), await OldestAsync(retention, Hourly, ct));
            hold.Rollback();

            Assert.False((await repair).Skipped);
            Assert.Equal(new[] { day }, await TimescaleSupport.ReadIntervalDailyPartialDaysAsync(connection, ct, RetentionClock));
        });
    }

    /// <summary>#10775 review: a plain interval daily refresh with nothing invalidated rebuilds nothing, so it must not clear a recorded
    /// day even though the interval hourly holds the whole day. Only a forced refresh clears.</summary>
    [Fact]
    public async Task PlainRefresh_OfTheIntervalDaily_OverARecordedDay_KeepsTheDayRecorded()
    {
        var day = D0.AddDays(7);
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            await WriteRecordAsync(connection, ct, day);
            Assert.False((await RollupBackfill.RunSliceResultAtAsync(connection, Parent, day, day.AddDays(1), Silent(), RetentionClock, ct)).Skipped);
            Assert.Equal(new[] { day }, await TimescaleSupport.ReadIntervalDailyPartialDaysAsync(connection, ct, RetentionClock));

            Assert.False((await RollupBackfill.RepairResultAtAsync(connection, Parent, day, day.AddDays(1), Silent(), RetentionClock, ct)).Skipped);
            Assert.Empty(await TimescaleSupport.ReadIntervalDailyPartialDaysAsync(connection, ct, RetentionClock));
        });
    }

    /// <summary>#10775 review: each skipped day's notice names its source. A recorded day says the interval daily holds only part of it,
    /// and the interval hourly's own oldest day says the interval hourly does.</summary>
    [Fact]
    public async Task ForcedRepair_OfTheDayGrainDaily_WordsEachSkippedDaysNoticeByItsSource()
    {
        var recorded = D0.AddDays(3);
        var hourlyDay = D0.AddDays(5);
        await RunAsync(PartialEdge, async (connection, ct) =>
        {
            await WriteRecordAsync(connection, ct, recorded);
            var notices = new List<string>();
            var result = await RollupBackfill.RepairResultAtAsync(connection, Child, D0, D0.AddDays(Days), new RefreshDisclosure(notices.Add), RetentionClock, ct);
            Assert.False(result.Skipped);
            Assert.Equal(new[] { recorded, hourlyDay }, result.LeftAloneDays);

            Assert.Equal(2, notices.Count);
            var recordedNotice = Assert.Single(notices, n => n.Contains(recorded.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), StringComparison.Ordinal));
            Assert.Contains("the interval daily holds only part of that day", recordedNotice, StringComparison.Ordinal);
            var hourlyNotice = Assert.Single(notices, n => n.Contains(hourlyDay.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), StringComparison.Ordinal));
            Assert.Contains("the interval hourly holds only part of that day", hourlyNotice, StringComparison.Ordinal);
            Assert.DoesNotContain("the interval daily holds only part", hourlyNotice, StringComparison.Ordinal);
        });
    }

    /// <summary>#10775 review: a range of two adjacent recorded days runs nothing, and the reason names both days.</summary>
    [Fact]
    public async Task ForcedRepair_OfTheDayGrainDaily_OverTwoRecordedDays_NamesBothDaysAsTheReason()
    {
        var first = D0.AddDays(3);
        var second = D0.AddDays(4);
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            await WriteRecordAsync(connection, ct, first, second);
            var result = await RollupBackfill.RepairResultAtAsync(connection, Child, first, second.AddDays(1), new RefreshDisclosure(_ => { }), RetentionClock, ct);
            Assert.True(result.Skipped);
            Assert.Equal(new[] { first, second }, result.LeftAloneDays);
            Assert.Contains(first.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), result.SkipReason, StringComparison.Ordinal);
            Assert.Contains(second.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), result.SkipReason, StringComparison.Ordinal);
            Assert.DoesNotContain("refresh floor", result.SkipReason, StringComparison.Ordinal);
        });
    }

    private static RefreshDisclosure Silent() => new(message => Assert.Fail($"the refresh degraded unexpectedly: {message}"));

    private static void AssertSame(IReadOnlyDictionary<DateTime, (long Rows, string Hash)> before, IReadOnlyDictionary<DateTime, (long Rows, string Hash)> after, string what)
    {
        var diffs = before.Keys.Union(after.Keys).OrderBy(d => d)
            .Where(d => !before.TryGetValue(d, out var b) || !after.TryGetValue(d, out var a) || b != a)
            .Select(d => $"{d:yyyy-MM-dd} {(before.TryGetValue(d, out var b) ? b.Rows.ToString(CultureInfo.InvariantCulture) : "none")} -> {(after.TryGetValue(d, out var a) ? a.Rows.ToString(CultureInfo.InvariantCulture) : "none")} rows")
            .ToArray();
        Assert.True(diffs.Length == 0, $"{what} changed the days: {string.Join(", ", diffs)}");
    }

    /// <summary>Writes the partial-day record's row with the days given, the way the interval daily's repair would have left it.</summary>
    private static async Task WriteRecordAsync(NpgsqlConnection connection, CancellationToken ct, params DateTime[] days)
    {
        await using var write = new NpgsqlCommand($@"
INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at)
VALUES (0, '{TimescaleSupport.IntervalDailyPartialDaysOwner}', '{TimescaleSupport.IntervalDailyPartialDaysKey}', $1, now() AT TIME ZONE 'UTC')", connection);
        write.Parameters.AddWithValue(string.Join(",", days.OrderBy(d => d).Select(d => d.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture))));
        await write.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Seeds eleven whole days, refreshes the chain, and drops the interval hourly's days below <paramref name="sourceEdge"/> the
    /// way retention does.</summary>
    private static async Task RunAsync(DateTime sourceEdge, Func<NpgsqlConnection, CancellationToken, Task> body, bool oneDayParentChunks = false)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10775 tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        ScratchConnectionString.Value = scratch.ConnectionString;
        var bodySucceeded = false;
        try
        {
            Assert.SkipWhen(!await PrepareAsync(connection, scratch.ConnectionString, ct), "The live #10775 tests need TimescaleDB.");

            if (oneDayParentChunks)
            {
                await using var narrow = new NpgsqlCommand(
                    $"SELECT set_chunk_time_interval('{await ResolveAsync(connection, Parent, ct)}'::regclass, INTERVAL '1 day')", connection);
                await narrow.ExecuteScalarAsync(ct);
            }

            for (var i = 0; i < Days; i++)
            {
                await InsertDayAsync(connection, D0.AddDays(i), ct);
            }

            await RefreshAsync(connection, Hourly, D0, D0.AddDays(Days), ct);
            await RefreshAsync(connection, CorrectedHourly, D0, D0.AddDays(Days), ct);
            await RefreshAsync(connection, CorrectedDaily, D0, D0.AddDays(Days), ct);
            await RefreshAsync(connection, Parent, D0, D0.AddDays(Days), ct);
            await RefreshAsync(connection, Child, D0, D0.AddDays(Days), ct);

            await RetainFromAsync(connection, sourceEdge, ct);
            Assert.Equal(sourceEdge, await OldestAsync(connection, Hourly, ct));

            await body(connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>Retention: the chunks below the edge go from raw and from the hourly, and what a straddling chunk keeps is deleted from raw
    /// and the hourly refreshed over it, so the hourly holds nothing below the edge.</summary>
    private static async Task RetainFromAsync(NpgsqlConnection connection, DateTime sourceEdge, CancellationToken ct)
    {
        await DropChunksAsync(connection, "query_store_stats", sourceEdge, ct);
        await DropChunksAsync(connection, Hourly, sourceEdge, ct);
        await using (var trim = new NpgsqlCommand(
            "DELETE FROM collect.query_store_stats WHERE server_id = $1 AND collection_time < $2", connection))
        {
            trim.Parameters.AddWithValue(ServerId);
            trim.Parameters.AddWithValue(sourceEdge);
            await trim.ExecuteNonQueryAsync(ct);
        }

        await RefreshAsync(connection, Hourly, D0, sourceEdge.Date.AddDays(1), ct);
    }

    private static async Task<bool> PrepareAsync(NpgsqlConnection connection, string connectionString, CancellationToken ct)
    {
        await PgMigrations.MigrateAsync(connection, ct);

        /* #1922: CREATE EXTENSION can end the backend it runs on when timescaledb is on disk but not preloaded,
           so it runs on the probe's own connection, never on the one these tests keep using. */
        if (!await LiveTimescaleProbe.TryEnableAsync(connectionString, ct))
        {
            return false;
        }

        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        return true;
    }

    /// <summary>One whole day of raw: 24 hours, two queries an hour, each hour its own Query Store interval.</summary>
    private static async Task InsertDayAsync(NpgsqlConnection connection, DateTime day, CancellationToken ct)
    {
        await using var seed = new NpgsqlCommand(@"
INSERT INTO collect.query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
    execution_type_desc, first_execution_time, module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us,
    max_duration_us, max_cpu_time_us, replica_role, runtime_stats_interval_id, interval_start_time_utc)
SELECT (extract(epoch FROM $1::timestamp)::bigint * 100) + h * 10 + q, $1::timestamp + (h * interval '1 hour') + interval '30 minutes', $2::int, $3::text, 'FloorDb', 100 + q, 1000 + q,
    'Regular', $1::timestamp, 'mod', md5('floor' || q), 10 + h, 500 + h, 300, 900, 700, 'PRIMARY', (extract(epoch FROM $1::timestamp)::bigint / 3600) + h, $1::timestamp + (h * interval '1 hour')
FROM generate_series(0, 23) AS h CROSS JOIN generate_series(0, 1) AS q", connection);
        seed.Parameters.AddWithValue(day);
        seed.Parameters.AddWithValue(ServerId);
        seed.Parameters.AddWithValue(ServerName);
        await seed.ExecuteNonQueryAsync(ct);
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    private static async Task<string> ResolveAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, view, ct);
        Assert.NotNull(materialization);
        return $"\"{materialization.Value.Schema}\".\"{materialization.Value.Name}\"";
    }

    /// <summary>Retention's drop: whole chunks older than <paramref name="olderThan"/> of the table or continuous aggregate named.</summary>
    private static async Task DropChunksAsync(NpgsqlConnection connection, string relation, DateTime olderThan, CancellationToken ct)
    {
        await using var drop = new NpgsqlCommand($"SELECT count(*) FROM drop_chunks('collect.{relation}'::regclass, older_than => $1::timestamp)", connection);
        drop.Parameters.AddWithValue(olderThan);
        await drop.ExecuteScalarAsync(ct);
    }

    private static async Task<DateTime?> OldestAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand($"SELECT min(bucket) FROM {await ResolveAsync(connection, view, ct)} WHERE server_id = $1", connection);
        read.Parameters.AddWithValue(ServerId);
        return await read.ExecuteScalarAsync(ct) as DateTime?;
    }

    /// <summary>Per day: the row count and a hash of the rows' text, read from the aggregate's materialization.</summary>
    private static async Task<IReadOnlyDictionary<DateTime, (long Rows, string Hash)>> SnapshotAsync(
        NpgsqlConnection connection, string view, CancellationToken ct)
    {
        var relation = await ResolveAsync(connection, view, ct);
        await using var read = new NpgsqlCommand($@"
SELECT date_trunc('day', t.bucket) AS day, count(*), md5(string_agg(t::text, E'\n' ORDER BY t::text))
FROM {relation} AS t WHERE t.server_id = $1 GROUP BY 1 ORDER BY 1", connection);
        read.Parameters.AddWithValue(ServerId);
        var result = new Dictionary<DateTime, (long, string)>();
        await using var reader = await read.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            result[reader.GetDateTime(0)] = (reader.GetInt64(1), reader.GetString(2));
        }

        return result;
    }
}
