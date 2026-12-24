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
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Gated (DARLING_TEST_PG) live round-trips for the latest-CPU read against the real hypertable. Serialized
/// through the "live-postgres" collection; uses negative sentinel server_ids and cleans up in finally, the
/// same contract as the sibling live suites.
///
/// <para>What a shape pin cannot show is that the shipped ordering returns the SAME ROW the unbounded
/// <c>sample_time</c> order returned, for servers whose local clock sits at different offsets from the
/// store's. These seed exactly that: two servers behind UTC, two ahead (one on a half-hour offset), and one
/// in the store's own frame — that last being the single case a broken frame comparison still passes, so it
/// is here as the control rather than as the whole test.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class LatestCpuReadShapeLivePostgresTests
{
    /// <summary>Sentinel ids, negative so they cannot collide with a real registry entry.</summary>
    private const int FirstServerId = -9151;

    /// <summary>Offsets from UTC for the seeded servers, in minutes: behind, behind, at, ahead on a half
    /// hour, ahead.</summary>
    private static readonly int[] s_offsetMinutes = { -420, -240, 0, 330, 600 };

    /// <summary>The unbounded <c>sample_time</c> order, kept as the oracle the shipped read must match
    /// row-for-row. Slow by construction — it appends every chunk and sorts — which is why it is the oracle
    /// and not the read.</summary>
    private const string OracleSql = @"
SELECT sqlserver_cpu_utilization, other_process_cpu_utilization
FROM cpu_utilization_stats
WHERE server_id = $1
ORDER BY sample_time DESC
LIMIT 1";

    /// <summary>The predicate that looks like the fix and is not. Anchored on <c>now() AT TIME ZONE 'UTC'</c>
    /// so the assertion does not itself depend on the store session's TimeZone, and still empty for a server
    /// behind the store.</summary>
    private const string TrapSql = @"
SELECT sqlserver_cpu_utilization, other_process_cpu_utilization
FROM cpu_utilization_stats
WHERE server_id = $1
AND   sample_time > (now() AT TIME ZONE 'UTC') - INTERVAL '1 hour'
ORDER BY sample_time DESC
LIMIT 1";

    [Fact]
    public async Task LatestCpuRead_ReturnsTheOracleRow_AtEveryUtcOffset_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live latest-CPU read test.");

        var cancellationToken = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);
        await PgMigrations.MigrateAsync(connection, cancellationToken);

        var bodySucceeded = false;
        try
        {
            await DeleteSentinelsAsync(connection, cancellationToken);

            /* Three polls per server one minute apart, each carrying one new ring-buffer sample: the steady
               state at the collector's one-minute frequency. The CPU values carry the poll ordinal so the row
               that comes back is identifiable rather than merely equal to the oracle's. */
            var newestUtc = TruncateToSeconds(DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc));
            for (var i = 0; i < s_offsetMinutes.Length; i++)
            {
                for (var poll = 0; poll < 3; poll++)
                {
                    var collectionTime = newestUtc.AddMinutes(-poll);
                    await InsertSampleAsync(
                        connection,
                        FirstServerId - i,
                        collectionTime,
                        collectionTime.AddMinutes(s_offsetMinutes[i]),
                        sqlCpu: 10 - poll,
                        otherCpu: 20 - poll,
                        cancellationToken);
                }
            }

            for (var i = 0; i < s_offsetMinutes.Length; i++)
            {
                var serverId = FirstServerId - i;
                var shipped = await ReadAsync(connection, DarlingWorker.LatestCpuSql, serverId, cancellationToken);
                var oracle = await ReadAsync(connection, OracleSql, serverId, cancellationToken);

                Assert.NotNull(shipped);
                Assert.Equal(oracle, shipped);

                /* Not merely agreement with the oracle — the newest poll's own values, so a shape that agreed
                   with a broken oracle would still fail here. */
                Assert.Equal((10, 20), shipped);
            }

            bodySucceeded = true;
        }
        finally
        {
            /* #1794/#1902: teardown gets its own freshly-opened connection, because the body's is the one
               thing the failure being reported may have destroyed — and a throw from finally would
               replace the body's exception with connection noise. */
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, DeleteSentinelsAsync);
        }
    }

    [Fact]
    public async Task TheSampleTimePredicate_LosesEveryServerBehindTheStoresClock_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live latest-CPU trap test.");

        var cancellationToken = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);
        await PgMigrations.MigrateAsync(connection, cancellationToken);

        var bodySucceeded = false;
        try
        {
            await DeleteSentinelsAsync(connection, cancellationToken);

            /* The trap predicate compares against the store's own now(), which the test clock override cannot move (#5608),
               so this seed stays on the real clock. */
            var newestUtc = TruncateToSeconds(DateTime.UtcNow);

            /* One server behind the store by more than the window, one in the store's own frame. */
            await InsertSampleAsync(connection, FirstServerId, newestUtc, newestUtc.AddHours(-6), 33, 44, cancellationToken);
            await InsertSampleAsync(connection, FirstServerId - 1, newestUtc, newestUtc, 55, 66, cancellationToken);

            /* The shipped read is indifferent to the offset: both servers report. */
            Assert.Equal((33, 44), await ReadAsync(connection, DarlingWorker.LatestCpuSql, FirstServerId, cancellationToken));
            Assert.Equal((55, 66), await ReadAsync(connection, DarlingWorker.LatestCpuSql, FirstServerId - 1, cancellationToken));

            /* The predicate loses the server behind the store entirely, and not as an error — as an empty
               result the alert engine reads as "no CPU data". The same-frame server is the positive control
               proving the predicate is well-formed and the empty result above is not a typo. */
            Assert.Null(await ReadAsync(connection, TrapSql, FirstServerId, cancellationToken));
            Assert.Equal((55, 66), await ReadAsync(connection, TrapSql, FirstServerId - 1, cancellationToken));

            bodySucceeded = true;
        }
        finally
        {
            /* #1794/#1902: teardown gets its own freshly-opened connection, because the body's is the one
               thing the failure being reported may have destroyed — and a throw from finally would
               replace the body's exception with connection noise. */
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, DeleteSentinelsAsync);
        }
    }

    [Fact]
    public async Task LatestCpuRead_PicksTheNewestSampleInsideOneBatch_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live latest-CPU tiebreak test.");

        var cancellationToken = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);
        await PgMigrations.MigrateAsync(connection, cancellationToken);

        var bodySucceeded = false;
        try
        {
            await DeleteSentinelsAsync(connection, cancellationToken);

            /* One poll catching up on a ring-buffer backlog: thirty samples under ONE collection_time. They
               go in NEWEST-sample-first, so heap order runs opposite to sample order and a scan of the tied
               group hands back the OLDEST sample unless the tiebreak sorts it. */
            var collectionTime = TruncateToSeconds(DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc));
            for (var minutesAgo = 0; minutesAgo < 30; minutesAgo++)
            {
                await InsertSampleAsync(
                    connection,
                    FirstServerId,
                    collectionTime,
                    collectionTime.AddHours(-4).AddMinutes(-minutesAgo),
                    sqlCpu: minutesAgo,
                    otherCpu: minutesAgo,
                    cancellationToken);
            }

            /* The newest sample in the batch is minutesAgo == 0; an unsorted tied group returns one of the
               others, up to 29 minutes stale. */
            Assert.Equal((0, 0), await ReadAsync(connection, DarlingWorker.LatestCpuSql, FirstServerId, cancellationToken));

            bodySucceeded = true;
        }
        finally
        {
            /* #1794/#1902: teardown gets its own freshly-opened connection, because the body's is the one
               thing the failure being reported may have destroyed — and a throw from finally would
               replace the body's exception with connection noise. */
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, DeleteSentinelsAsync);
        }
    }

    private static async Task<(int SqlCpu, int OtherCpu)?> ReadAsync(
        NpgsqlConnection connection, string sql, int serverId, CancellationToken cancellationToken)
    {
        using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = LiveReadTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);

        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return (reader.GetInt32(0), reader.GetInt32(1));
    }

    private static async Task InsertSampleAsync(
        NpgsqlConnection connection,
        int serverId,
        DateTime collectionTimeUtc,
        DateTime sampleTime,
        int sqlCpu,
        int otherCpu,
        CancellationToken cancellationToken)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO cpu_utilization_stats
    (collection_id, collection_time, server_id, server_name,
     sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
VALUES ($1, $2, $3, $4, $5, $6, $7)", connection) { CommandTimeout = LiveReadTimeoutSeconds };
        command.Parameters.AddWithValue((long)Math.Abs(serverId));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(string.Create(CultureInfo.InvariantCulture, $"sentinel{serverId}"));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(sampleTime, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(sqlCpu);
        command.Parameters.AddWithValue(otherCpu);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async Task DeleteSentinelsAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        var lowest = FirstServerId - s_offsetMinutes.Length;
        using var cleanup = new NpgsqlCommand(
            string.Create(
                CultureInfo.InvariantCulture,
                $"DELETE FROM cpu_utilization_stats WHERE server_id <= {FirstServerId} AND server_id >= {lowest};"),
            connection) { CommandTimeout = LiveReadTimeoutSeconds };
        await cleanup.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>Every command in this class is a sentinel-scoped seed, read or cleanup against a dev store —
    /// seconds of work. Sixty is slack for a cold container, not a budget.</summary>
    private const int LiveReadTimeoutSeconds = 60;

    private static DateTime TruncateToSeconds(DateTime value) =>
        DateTime.SpecifyKind(new DateTime(value.Ticks - (value.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);
}
