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
    /// What an adopt slice reports as its cap to <see cref="DrainBatchesAsync"/> while slices are left for this pass, so the drain
    /// runs the next slice. The last slice reports <see cref="SingleShotStatement"/>, which ends the drain.
    /// </summary>
    private const int AdoptSliceGoesOn = 0;

    /// <summary>
    /// The adopt step of a liveness table (the Query Store text's seen table and the two payload dimensions' stamp tables): gives
    /// every source row with no liveness row one, a keyset slice at a time (<see cref="LivenessAdoptSlice"/>), from the cursor
    /// <paramref name="state"/> holds. Returns false when it failed (warned). The pass goes on to the prune.
    /// <para>Slices run until the end of the keys or <see cref="LivenessAdoptState.Budget"/> of their own run time, which leaves the
    /// cursor for the next pass. Reaching the end clears it, unless the cycle adopted no row: then the table rests for
    /// <see cref="LivenessAdoptState.DefaultRest"/>. Cursor, count and rest persist in <c>collect.collector_state</c> so a restart resumes.</para>
    /// <para>A slice that hits <see cref="LivenessAdoptState.SliceTimeoutSeconds"/> is not a failure: the cursor stays and the next
    /// slice is half the size. Any other error ends the step with a warning and counts as a failed table.</para>
    /// <para>It deletes nothing, so it stays out of the purge's table accounting. Every slice is a batch of the drain loop, so it
    /// waits for collection, pays for its WAL and stops at a slice boundary like any batch.</para>
    /// </summary>
    private static async Task<bool> AdoptMissingSeenRowsAsync(
        NpgsqlDataSource postgres,
        LivenessAdoptSlice slice,
        LivenessAdoptState state,
        DateTime cutoff,
        ILogger? logger,
        RetentionWalPacer? pacer,
        CancellationToken cancellationToken)
    {
        if (pacer?.Yield is { BudgetSpent: true })
        {
            return true;
        }

        var tableName = slice.LivenessTable;
        var keysRead = 0L;
        var slices = 0;
        var timedOut = 0;
        var reachedEnd = false;
        var sliceSeconds = 0.0;
        NpgsqlConnection? connection = null;
        if (state.KeepsCursorInStore && !state.CursorLoaded(tableName))
        {
            state.NoteProgressLoaded(tableName, await ReadAdoptProgressAsync(postgres, slice, logger, cancellationToken));
        }

        if (state.RestEndsUtc(tableName) is { } restEnds)
        {
            logger?.LogDebug(
                "Retention's adopt of {Table} rests until {RestEnds} UTC because its last cycle adopted no row",
                tableName, restEnds.ToString("u", CultureInfo.InvariantCulture));

            /* A rest the last pass could not write is written now, so a restart keeps it. */
            if (state.KeepsCursorInStore && state.WritePending(tableName))
            {
                await WriteAdoptProgressAsync(postgres, tableName, state, logger, cancellationToken);
            }

            return true;
        }

        try
        {
            var adopted = await DrainBatchesAsync(
                async ct =>
                {
                    connection ??= await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, ct);
                    var walBefore = pacer is null ? null : await pacer.ReadWalPositionAsync(connection, ct);
                    var sliceKeys = state.SliceKeysOf(tableName);
                    var cursor = state.CursorOf(tableName);
                    var started = state.NowSeconds;
                    var rows = 0;
                    try
                    {
                        var (upperKey, keys) = await ReadAdoptSliceUpperKeyAsync(
                            connection, slice, cursor, sliceKeys, state.SliceTimeoutSeconds, ct);
                        if (upperKey is not null)
                        {
                            rows = await InsertAdoptSliceAsync(
                                connection, slice, cursor, upperKey, cutoff, state.SliceTimeoutSeconds, ct);
                        }

                        var seconds = state.NowSeconds - started;
                        sliceSeconds += seconds;
                        slices++;
                        keysRead += keys;
                        reachedEnd = keys < sliceKeys;
                        state.NoteSliceRan(tableName, reachedEnd ? null : upperKey, seconds, rows);
                    }
                    catch (Exception ex) when (IsPlanDimBatchTimeout(ex, ct))
                    {
                        sliceSeconds += state.NowSeconds - started;
                        timedOut++;
                        state.NoteSliceTimedOut(tableName);
                        logger?.LogDebug(
                            "Retention's adopt slice of {Table} at {Keys} key(s) hit its {Timeout} s command timeout ({Failure}); the next slice is {NextKeys} key(s)",
                            tableName, sliceKeys, state.SliceTimeoutSeconds, DescribePurgeFailure(ex), state.SliceKeysOf(tableName));

                        /* The connection of a command that timed out is not used again: the next slice opens its own. */
                        await connection.DisposeAsync();
                        connection = null;
                        return (0, sliceSeconds < state.Budget.TotalSeconds ? AdoptSliceGoesOn : SingleShotStatement, 0L);
                    }

                    var walBytes = pacer is null ? 0 : await pacer.WalWrittenSinceAsync(connection, walBefore, ct);
                    var goesOn = !reachedEnd && sliceSeconds < state.Budget.TotalSeconds;
                    return (rows, goesOn ? AdoptSliceGoesOn : SingleShotStatement, walBytes);
                },
                pacer,
                cancellationToken);

            logger?.LogInformation(
                "Retention's adopt of {Table} read {Keys} key(s) in {Slices} slice(s) and adopted {Rows} row(s) that had no liveness row; {TimedOut} slice(s) timed out; {Place}",
                tableName, keysRead, slices, adopted, timedOut,
                !reachedEnd
                    ? "it stopped before the end of the keys, and the next pass goes on from there"
                    : state.RestEndsUtc(tableName) is { } ends
                        ? "it reached the end of the keys with no row adopted in the whole cycle, and the table rests until "
                            + ends.ToString("u", CultureInfo.InvariantCulture) + " UTC"
                        : "it reached the end of the keys, and the next pass starts at the first key");

            return true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "Retention could not write the missing liveness rows of {Table}; a row with none is kept until a later pass adopts it: {Failure}",
                tableName, DescribePurgeFailure(ex));
            return false;
        }
        finally
        {
            if (connection is not null)
            {
                await connection.DisposeAsync();
            }

            /* A slice that ran moved the cursor, a pass that failed part way included. */
            if (state.KeepsCursorInStore && state.WritePending(tableName))
            {
                await WriteAdoptProgressAsync(postgres, tableName, state, logger, cancellationToken);
            }
        }
    }

    /// <summary>The command timeout of the cursor's read and write in <c>collect.collector_state</c>, in seconds.</summary>
    private const int AdoptCursorTimeoutSeconds = 10;

    /// <summary>
    /// Reads where the table's adopt is back from <c>collect.collector_state</c> (<see cref="LivenessAdoptState.DecodeProgress"/>).
    /// A cycle start with no rest when there is none, it does not fit the key, or the read fails: a lost cursor or rest costs a
    /// redundant pass, never the table.
    /// </summary>
    private static async Task<LivenessAdoptState.AdoptProgress> ReadAdoptProgressAsync(
        NpgsqlDataSource postgres, LivenessAdoptSlice slice, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
            await using var command = new NpgsqlCommand(
                "SELECT state_value FROM collect.collector_state WHERE server_id = $1 AND collector_name = $2 AND state_key = $3",
                connection) { CommandTimeout = AdoptCursorTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DarlingObservability.FleetServerId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = LivenessAdoptState.CursorStateCollectorName });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = slice.LivenessTable });
            var text = await command.ExecuteScalarAsync(cancellationToken) as string;
            var progress = LivenessAdoptState.DecodeProgress(text, slice.KeyColumnCount);
            if (progress == LivenessAdoptState.AdoptProgress.Start && !string.IsNullOrEmpty(text))
            {
                logger?.LogDebug("Retention's adopt cursor of {Table} in the store does not fit its key; the adopt starts at the first key", slice.LivenessTable);
            }

            return progress;
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            logger?.LogDebug(
                "Retention could not read the adopt cursor of {Table} from the store ({Failure}); the adopt starts at the first key",
                slice.LivenessTable, DescribePurgeFailure(ex));
            return LivenessAdoptState.AdoptProgress.Start;
        }
    }

    /// <summary>
    /// Writes where the table's adopt is to <c>collect.collector_state</c> (<see cref="LivenessAdoptState.EncodeProgress"/>). A failed
    /// write is logged and the state stays marked unwritten, so the next pass retries. Progress the form cannot hold is not retried.
    /// </summary>
    private static async Task WriteAdoptProgressAsync(
        NpgsqlDataSource postgres, string tableName, LivenessAdoptState state, ILogger? logger, CancellationToken cancellationToken)
    {
        var text = LivenessAdoptState.EncodeProgress(state.ProgressOf(tableName));
        if (text is null)
        {
            state.NoteWritten(tableName);
            return;
        }

        if (cancellationToken.IsCancellationRequested)
        {
            return;
        }

        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
            await using var command = new NpgsqlCommand(
                @"INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (server_id, collector_name, state_key)
DO UPDATE SET state_value = EXCLUDED.state_value, updated_at = EXCLUDED.updated_at",
                connection) { CommandTimeout = AdoptCursorTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DarlingObservability.FleetServerId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = LivenessAdoptState.CursorStateCollectorName });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = tableName });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = text });
            command.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlDbType.Timestamp,
                Value = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified),
            });
            await command.ExecuteNonQueryAsync(cancellationToken);
            state.NoteWritten(tableName);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            logger?.LogDebug(
                "Retention could not write the adopt cursor of {Table} to the store ({Failure}); the next pass writes it again",
                tableName, DescribePurgeFailure(ex));
        }
    }

    /// <summary>
    /// Runs <see cref="LivenessAdoptSlice.UpperKeySql"/>: the key the next slice ends at and how many keys it holds, or no
    /// key and zero when no key is left after <paramref name="cursor"/>.
    /// </summary>
    private static async Task<(IReadOnlyList<object>? UpperKey, long Keys)> ReadAdoptSliceUpperKeyAsync(
        NpgsqlConnection connection,
        LivenessAdoptSlice slice,
        IReadOnlyList<object>? cursor,
        int sliceKeys,
        int timeoutSeconds,
        CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(slice.UpperKeySql(cursor is not null), connection) { CommandTimeout = timeoutSeconds };
        AddKeyParameters(command, cursor);
        command.Parameters.AddWithValue(sliceKeys);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return (null, 0);
        }

        var upperKey = new object[slice.KeyColumnCount];
        for (var i = 0; i < upperKey.Length; i++)
        {
            upperKey[i] = reader.GetValue(i);
        }

        return (upperKey, reader.GetInt64(slice.KeyColumnCount));
    }

    /// <summary>Runs <see cref="LivenessAdoptSlice.InsertSql"/> for the keys after <paramref name="cursor"/> up to <paramref name="upperKey"/>.</summary>
    private static async Task<int> InsertAdoptSliceAsync(
        NpgsqlConnection connection,
        LivenessAdoptSlice slice,
        IReadOnlyList<object>? cursor,
        IReadOnlyList<object> upperKey,
        DateTime cutoff,
        int timeoutSeconds,
        CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(slice.InsertSql(cursor is not null), connection) { CommandTimeout = timeoutSeconds };
        command.Parameters.AddWithValue(cutoff);
        AddKeyParameters(command, cursor);
        AddKeyParameters(command, upperKey);
        return await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private static void AddKeyParameters(NpgsqlCommand command, IReadOnlyList<object>? key)
    {
        if (key is null)
        {
            return;
        }

        foreach (var value in key)
        {
            command.Parameters.AddWithValue(value);
        }
    }
}
