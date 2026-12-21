/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service;

public static partial class DarlingRetention
{
    /// <summary>
    /// One slice of the sightings purge (#9705): the probe finds the oldest expired <c>last_seen</c> and the slice's end, and
    /// <see cref="QueryTagSlimSightings.MoveSliceSql"/> moves the expired sightings of that range into the slim table.
    /// Returns the rows moved and a cursor the drain passes back as <paramref name="lowerBound"/>. No expired row ends the drain.
    /// <para>The move runs through <see cref="WithSliceDeleteScanSettingAsync"/> (#9796): the DELETE inside it plans as a Bitmap
    /// Heap Scan, and the setting ends with the transaction.</para>
    /// <para>A probe with a lower bound starts there (<see cref="QueryTagSlimSightings.NextSliceProbeSql"/>), because nothing
    /// vacuums between slices and a probe from the index bottom would visit every deleted row's dead entry.</para>
    /// <para>A drain whose oldest expired sighting is over <see cref="QueryTagSlimSightings.BacklogHours"/> below the cutoff caps
    /// each slice at <see cref="QueryTagSlimSightings.MoveSliceRowCap"/> rows (#9956). The probe and the move read two snapshots,
    /// so a slice the writer moves past the cutoff between them moves 0 rows and ends the drain early, and the next sweep goes on.
    /// A slice that moved rows stores its point (<see cref="QueryTagSlimSightings.RecordMovedThroughSql"/>), where the next pass
    /// starts (<see cref="ReadSightingsDrainStartAsync"/>).</para>
    /// </summary>
    /// <param name="lowerBound">Null for a probe from the bottom of the index, else the cursor of the slice before.</param>
    internal static async Task<(int Rows, SightingsSliceCursor? SliceEnd)> ExecuteSightingsMoveSliceAsync(
        NpgsqlConnection connection,
        DateTime cutoff,
        SightingsSliceCursor? lowerBound,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        DateTime start, end;
        bool backlog;
        using (var probe = new NpgsqlCommand(
            lowerBound is null ? QueryTagSlimSightings.FirstSliceProbeSql : QueryTagSlimSightings.NextSliceProbeSql,
            connection) { CommandTimeout = DeleteTimeoutSeconds })
        {
            probe.Parameters.AddWithValue(cutoff);
            if (lowerBound is not null)
            {
                probe.Parameters.AddWithValue(lowerBound.Bound);
                probe.Parameters.AddWithValue(lowerBound.Backlog);
            }

            await using var reader = await probe.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken) || await reader.IsDBNullAsync(0, cancellationToken))
            {
                return (0, null);
            }

            start = reader.GetDateTime(0);
            end = reader.GetDateTime(1);
            backlog = reader.GetBoolean(2);
        }

        var stampBound = await TakeRestampBarrierAsync(connection, RestampBarrierLockTimeoutSeconds, cancellationToken);
        if (stampBound is null)
        {
            logger?.LogInformation(
                "sightings move: the stamp barrier waited {Seconds} s for a stamp transaction to finish and gave up, so the move restamps its whole slice under its lock",
                RestampBarrierLockTimeoutSeconds);
        }

        await RestampLiveSightingsAsync(connection, cutoff, start, end, cancellationToken);

        var rows = await MoveSightingsSliceAsync(connection, cutoff, start, end, stampBound, cancellationToken);

        /* The slice moved every row below its end whose last_seen is under the cutoff, and no row at or past the cutoff. A one-day
           slice, or a backlog slice with fewer rows left than the cap, ends a day after its start, which can lie past the cutoff:
           the rows between the cutoff and that end have not expired and stay. So the point the slice moved through is its end
           clamped to the cutoff, and that is the bound the next probe and the next pass start from. The cutoff is a UTC time of
           kind Unspecified (PurgeWithPacerAsync), sent as timestamptz like the end the probe returned. */
        var movedThrough = end < cutoff ? end : DateTime.SpecifyKind(cutoff, DateTimeKind.Utc);
        if (rows > 0)
        {
            using var record = new NpgsqlCommand(QueryTagSlimSightings.RecordMovedThroughSql, connection) { CommandTimeout = DeleteTimeoutSeconds };
            record.Parameters.AddWithValue(DarlingObservability.FleetServerId);
            record.Parameters.AddWithValue(movedThrough);
            await record.ExecuteNonQueryAsync(cancellationToken);

            /* #10099: every sighting below that point was moved out or folded to a later stamp, so a stamp below it serves no row. */
            using var prune = new NpgsqlCommand(QueryTagSightingStamps.PruneSql, connection) { CommandTimeout = DeleteTimeoutSeconds };
            prune.Parameters.AddWithValue(movedThrough);
            await prune.ExecuteNonQueryAsync(cancellationToken);
        }

        return (rows, new SightingsSliceCursor(movedThrough, backlog));
    }

    /// <summary><see cref="ExecuteSightingsMoveSliceAsync(NpgsqlConnection, DateTime, SightingsSliceCursor?, ILogger?, CancellationToken)"/> with no logger.</summary>
    internal static Task<(int Rows, SightingsSliceCursor? SliceEnd)> ExecuteSightingsMoveSliceAsync(
        NpgsqlConnection connection,
        DateTime cutoff,
        SightingsSliceCursor? lowerBound,
        CancellationToken cancellationToken) =>
        ExecuteSightingsMoveSliceAsync(connection, cutoff, lowerBound, null, cancellationToken);

    /// <summary>
    /// #10099: moves one slice, <c>[start, end)</c>, in a transaction of its own (<see cref="QueryTagSlimSightings.MoveSliceSql"/>).
    /// The transaction first takes <see cref="QueryTagSightingStamps.MoveLockSql"/>, which waits for in-flight stamp transactions
    /// and blocks new stamps until commit, then restamps stamps at or past <paramref name="stampBound"/>, the barrier's clock
    /// (<see cref="TakeRestampBarrierAsync"/>), so a key stamped after its row's chunk is lifted out of the slice and not deleted.
    /// A null bound is a barrier that timed out, and the move restamps the whole slice (<see cref="QueryTagSightingStamps.RestampLiveSql"/>).
    /// Returns the rows moved.
    /// </summary>
    internal static async Task<int> MoveSightingsSliceAsync(
        NpgsqlConnection connection,
        DateTime cutoff,
        DateTime start,
        DateTime end,
        DateTime? stampBound,
        CancellationToken cancellationToken) =>
        await WithSliceDeleteScanSettingAsync(
            connection,
            async (transaction, token) =>
            {
                using (var moveLock = new NpgsqlCommand(QueryTagSightingStamps.MoveLockSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds })
                {
                    await moveLock.ExecuteNonQueryAsync(token);
                }

                if (stampBound is not null)
                {
                    using (var sinceSettings = new NpgsqlCommand(QueryTagSightingStamps.RestampSinceSettingsSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds })
                    {
                        await sinceSettings.ExecuteNonQueryAsync(token);
                    }

                    using (var lift = new NpgsqlCommand(QueryTagSightingStamps.RestampSinceSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds })
                    {
                        lift.Parameters.AddWithValue(cutoff);
                        lift.Parameters.AddWithValue(start);
                        lift.Parameters.AddWithValue(end);
                        lift.Parameters.AddWithValue(stampBound.Value);
                        await lift.ExecuteNonQueryAsync(token);
                    }

                    using (var sinceSettingsEnd = new NpgsqlCommand(QueryTagSightingStamps.RestampSinceSettingsEndSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds })
                    {
                        await sinceSettingsEnd.ExecuteNonQueryAsync(token);
                    }
                }

                using (var joinSettings = new NpgsqlCommand(QueryTagSightingStamps.SliceJoinSettingsSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds })
                {
                    await joinSettings.ExecuteNonQueryAsync(token);
                }

                if (stampBound is null)
                {
                    using var liftAll = new NpgsqlCommand(QueryTagSightingStamps.RestampLiveSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds };
                    liftAll.Parameters.AddWithValue(cutoff);
                    liftAll.Parameters.AddWithValue(start);
                    liftAll.Parameters.AddWithValue(end);
                    await liftAll.ExecuteNonQueryAsync(token);
                }

                using var move = new NpgsqlCommand(QueryTagSlimSightings.MoveSliceSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds };
                move.Parameters.AddWithValue(cutoff);
                move.Parameters.AddWithValue(start);
                move.Parameters.AddWithValue(end);
                return await move.ExecuteNonQueryAsync(token);
            },
            cancellationToken);

    /// <summary>
    /// How long the pass's barrier (<see cref="TakeRestampBarrierAsync"/>) waits for the move lock. A stamp transaction lasts
    /// milliseconds, so a longer wait means the writer is stalled, and the pass goes on with the whole-slice restamp.
    /// </summary>
    internal const int RestampBarrierLockTimeoutSeconds = DeleteTimeoutSeconds / 10;

    /// <summary>
    /// #10099: the pass's barrier, run before the chunked restamp of a slice. It takes the move lock exclusively
    /// (<see cref="QueryTagSightingStamps.MoveLockSql"/>, waiting at most <paramref name="lockTimeoutSeconds"/>), reads the store's
    /// clock less the writer's backdate (<see cref="QueryTagSightingStamps.RestampBarrierClockSql"/>) and commits.
    /// The returned bound is the lower edge of the stamps the restamp reads: a stamp transaction granted the gate before the barrier
    /// is waited for, and one granted after stamps at or past the bound. Returns null when the lock was not granted in time
    /// (SQLSTATE 55P03), which leaves the move to restamp its whole slice.
    /// </summary>
    internal static async Task<DateTime?> TakeRestampBarrierAsync(NpgsqlConnection connection, int lockTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        try
        {
            using (var setting = new NpgsqlCommand(QueryTagSightingStamps.RestampBarrierSettingSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds })
            {
                setting.Parameters.AddWithValue(string.Create(CultureInfo.InvariantCulture, $"{lockTimeoutSeconds}s"));
                await setting.ExecuteScalarAsync(cancellationToken);
            }

            using (var barrier = new NpgsqlCommand(QueryTagSightingStamps.MoveLockSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds })
            {
                await barrier.ExecuteNonQueryAsync(cancellationToken);
            }

            DateTime bound;
            using (var clock = new NpgsqlCommand(QueryTagSightingStamps.RestampBarrierClockSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds })
            {
                clock.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = QueryTagSightingWriter.ReSightingBackdate });
                bound = (DateTime)(await clock.ExecuteScalarAsync(cancellationToken))!;
            }

            await transaction.CommitAsync(cancellationToken);
            return bound;
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.LockNotAvailable)
        {
            await transaction.RollbackAsync(CancellationToken.None);
            return null;
        }
    }

    /// <summary>
    /// #10099: lifts the rows of live keys out of a purge slice before the move reads it (<see cref="QueryTagSightingStamps.RestampLiveSql"/>).
    /// One chunk of <see cref="QueryTagSightingStamps.RestampChunkHours"/> hours a transaction, so the row locks on keys the
    /// writer touches every flush are held briefly and a failed chunk leaves the earlier ones restamped. Returns the rows restamped.
    /// </summary>
    internal static async Task<long> RestampLiveSightingsAsync(
        NpgsqlConnection connection,
        DateTime cutoff,
        DateTime start,
        DateTime end,
        CancellationToken cancellationToken)
    {
        long restamped = 0;
        var chunk = TimeSpan.FromHours(QueryTagSightingStamps.RestampChunkHours);
        for (var chunkStart = start; chunkStart < end; chunkStart += chunk)
        {
            var chunkEnd = chunkStart + chunk < end ? chunkStart + chunk : end;
            restamped += await WithSliceDeleteScanSettingAsync(
                connection,
                async (transaction, token) =>
                {
                    using (var joinSettings = new NpgsqlCommand(QueryTagSightingStamps.SliceJoinSettingsSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds })
                    {
                        await joinSettings.ExecuteNonQueryAsync(token);
                    }

                    using var restamp = new NpgsqlCommand(QueryTagSightingStamps.RestampLiveSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds };
                    restamp.Parameters.AddWithValue(cutoff);
                    restamp.Parameters.AddWithValue(chunkStart);
                    restamp.Parameters.AddWithValue(chunkEnd);
                    return (long)await restamp.ExecuteNonQueryAsync(token);
                },
                cancellationToken);
        }

        return restamped;
    }

    /// <summary>
    /// Where a sightings drain starts (#9956): the stored point the last slice moved through while the probe can trust it
    /// (<see cref="QueryTagSlimSightings.DrainStartBoundSql"/>), else null for a probe from the bottom of the index, which would
    /// visit the dead entries of every moved row until vacuum.
    /// </summary>
    internal static async Task<SightingsSliceCursor?> ReadSightingsDrainStartAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        using var read = new NpgsqlCommand(QueryTagSlimSightings.DrainStartBoundSql, connection) { CommandTimeout = DeleteTimeoutSeconds };
        read.Parameters.AddWithValue(DarlingObservability.FleetServerId);
        var value = await read.ExecuteScalarAsync(cancellationToken);
        return value is DateTime bound ? new SightingsSliceCursor(bound, false) : null;
    }

    /// <summary>
    /// The share of a pass's wall budget the sightings drain may use (#9956), waits and WAL pacing included, so a paced backlog
    /// does not starve the tables after it. At the share the drain stops at a slice boundary and counts as a table left, so the
    /// worker schedules a continuation pass.
    /// </summary>
    internal const double SightingsDrainBudgetShare = 1.0 / 3;
}
