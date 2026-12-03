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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>What one pass of the Query Store corrected daily copy did (#10227).</summary>
public enum QueryStoreDailyCopyOutcome
{
    /// <summary>Nothing to do: no TimescaleDB, a pair missing, the milestone not reached and no marker, or the copy already whole.</summary>
    NotDue = 0,

    /// <summary>The pass copied days and the copy is still going (bounded batches, newest first): the next pass continues.</summary>
    Copying = 1,

    /// <summary>The copy is whole and its marker says so: the legacy hourly's freeze may attach.</summary>
    Done = 2,

    /// <summary>The marker said the copy was whole and the pass copied days the corrected daily had lost.</summary>
    Healed = 3,

    /// <summary>Another session holds the copy's lock: the pass skipped and the next one tries again.</summary>
    Busy = 4,

    /// <summary>The copy cannot run on this store (no materialization, a non-finalized aggregate, DML denied, or a failed batch).
    /// The freeze waits.</summary>
    Refused = 5,
}

/// <summary>The marker of the Query Store corrected daily copy (#10227), one <c>collect.collector_state</c> row (server 0,
/// <see cref="TimescaleSupport.QueryStoreDailyCopyOwner"/>, <see cref="TimescaleSupport.QueryStoreDailyCopyKey"/>).
/// <paramref name="Floor"/> is F, pinned at the first pass and never recomputed: the copied days are below it and every clamp reads
/// it. <paramref name="Low"/> is the lowest day the first copy has reached (it runs newest first, from F down).</summary>
public sealed record QueryStoreDailyCopyMarker(DateTime Floor, DateTime LegacyFirst, DateTime Low, string State)
{
    /// <summary>The marker is written and the creation-time invalidation below F is not cut yet.</summary>
    public const string CutPending = "cut";

    /// <summary>The first copy is under way.</summary>
    public const string Copying = "copying";

    /// <summary>The first copy is whole. Only this state lets the freeze attach.</summary>
    public const string Done = "done";

    public bool IsDone => string.Equals(State, Done, StringComparison.Ordinal);

    internal string Serialize() => string.Create(CultureInfo.InvariantCulture,
        $"floor={Floor:yyyy-MM-dd HH:mm:ss};legacy_first={LegacyFirst:yyyy-MM-dd HH:mm:ss};low={Low:yyyy-MM-dd HH:mm:ss};state={State}");

    internal static QueryStoreDailyCopyMarker? Parse(string? value)
    {
        if (string.IsNullOrEmpty(value))
        {
            return null;
        }

        var parts = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var part in value.Split(';'))
        {
            var eq = part.IndexOf('=', StringComparison.Ordinal);
            if (eq > 0)
            {
                parts[part[..eq]] = part[(eq + 1)..];
            }
        }

        if (!parts.TryGetValue("floor", out var floor) || !parts.TryGetValue("legacy_first", out var first)
            || !parts.TryGetValue("low", out var low) || !parts.TryGetValue("state", out var state))
        {
            return null;
        }

        const string format = "yyyy-MM-dd HH:mm:ss";
        return DateTime.TryParseExact(floor, format, CultureInfo.InvariantCulture, DateTimeStyles.None, out var f)
            && DateTime.TryParseExact(first, format, CultureInfo.InvariantCulture, DateTimeStyles.None, out var l)
            && DateTime.TryParseExact(low, format, CultureInfo.InvariantCulture, DateTimeStyles.None, out var w)
            ? new QueryStoreDailyCopyMarker(f, l, w, state)
            : null;
    }
}

/// <summary>
/// The Query Store corrected daily copy (#10227): once the corrected hourly reaches the hourly tier's horizon, the legacy daily's days
/// below F (the corrected daily's first whole day) are copied into the corrected daily's materialization, so the corrected daily is the
/// deepest Query Store daily and the router reads it alone for every window. Only then does the legacy hourly freeze.
///
/// <para><b>Order.</b> Newest first, from F down, in bounded batches of <see cref="QueryStoreDailyCopyBatchDays"/> days, each its own
/// transaction with the marker's low edge. Every commit leaves the corrected daily contiguous from its new floor to now, and until the
/// last batch the legacy daily reaches further back, so the router reads the legacy daily alone (it is still fed: the freeze has not
/// attached). The corrected daily's partial first day is replaced by the legacy's whole one only where the legacy daily holds it.</para>
///
/// <para><b>Level-triggered.</b> F is pinned in the marker. While the legacy daily exists, every pass compares the legacy daily's days
/// below F with the corrected materialization day by day and copies the days the materialization lacks, so a dropped or rebuilt
/// corrected daily heals itself. A marker lost on a frozen store is written again with a floor no lower than the day the corrected
/// daily's source starts, and only missing days are copied.</para>
///
/// <para><b>One lock.</b> A session advisory lock on <see cref="QueryStoreDailyCopyLockKey"/>, taken by try-lock and held across every
/// batch and the marker write; the slice runner (<see cref="RollupBackfill.RunSliceAsync"/>) takes the same key before it refreshes
/// the corrected daily. A busy lock skips the pass.</para>
///
/// <para><b>Refusal.</b> A copy that cannot run (no materialization, a non-finalized aggregate, DML denied to the service role, a
/// failed batch) counts one failed pass in <see cref="QueryStoreDailyCopyFailuresKey"/>; from <see cref="QueryStoreDailyCopyAlertAfter"/>
/// failed passes it logs an error naming the cause. The marker stays short of done, so the freeze waits.</para>
/// </summary>
public static partial class TimescaleSupport
{
    /// <summary>The <c>collect.collector_state</c> owner of the copy's rows, under server 0.</summary>
    public const string QueryStoreDailyCopyOwner = "store_maintenance";

    /// <summary>The state key of the copy's marker.</summary>
    public const string QueryStoreDailyCopyKey = "qs_corrected_daily_copy";

    /// <summary>The state key of the copy's count of failed passes in a row.</summary>
    public const string QueryStoreDailyCopyFailuresKey = "qs_corrected_daily_copy_failures";

    /// <summary>The session advisory lock key the copy and the slice runner share.</summary>
    public const long QueryStoreDailyCopyLockKey = 1022710227L;

    /// <summary>Days per batch.</summary>
    public const int QueryStoreDailyCopyBatchDays = 30;

    /// <summary>Batches per pass. The rest is the next pass's.</summary>
    public const int QueryStoreDailyCopyBatchesPerPass = 12;

    /// <summary>Failed passes in a row before the copy logs an error.</summary>
    public const int QueryStoreDailyCopyAlertAfter = 3;

    /// <summary>The copy's own budget inside the Periodic pass (<see cref="RunQueryStoreDailyCopyStepAsync"/>): when it runs out the
    /// statement under way is cancelled, its batch rolls back, and the rest of the pass still runs.</summary>
    public static readonly TimeSpan QueryStoreDailyCopyBudget = TimeSpan.FromMinutes(2);

    /// <summary>Once this much of the pass has gone the copy starts no new batch; the batch under way finishes or rolls back.</summary>
    public static readonly TimeSpan QueryStoreDailyCopyBatchCap = TimeSpan.FromMinutes(1);

    /* The day an empty corrected daily last logged its wait, so the line is written once a day. */
    private static long s_queryStoreDailyCopyEmptyLoggedDayTicks;

    /// <summary>How long a copy statement waits for a lock (a compression or refresh job) before the pass gives up and counts a failure.</summary>
    internal const string QueryStoreDailyCopyLockTimeout = "30s";

    private const string QueryStoreDailyCopyColumns =
        "server_id, server_name, database_name, module_name, query_hash, bucket, execution_count_sum, duration_us_weighted_sum, "
        + "cpu_us_weighted_sum, max_duration_us_max, max_cpu_time_us_max, sample_count";

    internal static readonly string ReadQueryStoreDailyCopyStateSql = $@"
SELECT state_value FROM collect.collector_state
WHERE server_id = 0 AND collector_name = '{QueryStoreDailyCopyOwner}' AND state_key = $1";

    internal static readonly string UpsertQueryStoreDailyCopyStateSql = $@"
INSERT INTO collect.collector_state AS s (server_id, collector_name, state_key, state_value, updated_at)
VALUES (0, '{QueryStoreDailyCopyOwner}', $1, $2, now() AT TIME ZONE 'UTC')
ON CONFLICT (server_id, collector_name, state_key) DO UPDATE SET state_value = EXCLUDED.state_value, updated_at = EXCLUDED.updated_at";

    internal static readonly string DeleteQueryStoreDailyCopyStateSql = $@"
DELETE FROM collect.collector_state
WHERE server_id = 0 AND collector_name = '{QueryStoreDailyCopyOwner}' AND state_key = $1";

    /// <summary>Is the corrected daily a finalized aggregate? The catalog row read as JSON, so a TimescaleDB without the column (every
    /// aggregate finalized) answers true.</summary>
    internal static readonly string QueryStoreCorrectedDailyFinalizedSql = $@"
SELECT coalesce((to_jsonb(ca) ->> 'finalized')::boolean, true)
FROM _timescaledb_catalog.continuous_agg AS ca
WHERE ca.user_view_schema = 'collect' AND ca.user_view_name = '{QueryStoreStatsCorrectedDailyView}'";

    /// <summary>Reads the copy's marker: null when there is none. Throws when the read fails, so a caller reads a failure as unmeasured.</summary>
    public static async Task<QueryStoreDailyCopyMarker?> ReadQueryStoreDailyCopyMarkerAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        using var read = new NpgsqlCommand(ReadQueryStoreDailyCopyStateSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        read.Parameters.AddWithValue(QueryStoreDailyCopyKey);
        return QueryStoreDailyCopyMarker.Parse(await read.ExecuteScalarAsync(cancellationToken) as string);
    }

    /// <summary>The floor every refresh of the corrected daily is clamped to: the marker's F, or null when no copy has started.</summary>
    public static async Task<DateTime?> ReadQueryStoreDailyCopyFloorAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
        => (await ReadQueryStoreDailyCopyMarkerAsync(connection, cancellationToken))?.Floor;

    private static async Task WriteQueryStoreDailyCopyStateAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string key, string value, CancellationToken cancellationToken)
    {
        using var write = new NpgsqlCommand(UpsertQueryStoreDailyCopyStateSql, connection, transaction) { CommandTimeout = SetupTimeoutSeconds };
        write.Parameters.AddWithValue(key);
        write.Parameters.AddWithValue(value);
        await write.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken cancellationToken, params object[] args)
    {
        using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = SetupTimeoutSeconds };
        foreach (var arg in args)
        {
            command.Parameters.AddWithValue(arg);
        }

        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value is DBNull ? null : value;
    }

    /// <summary>The legacy daily's days in [<paramref name="fromUtc"/>, <paramref name="toUtc"/>) that the materialization
    /// <paramref name="materialization"/> lacks (<paramref name="onlyMissing"/>), or every one of them, newest first, at most
    /// <paramref name="limit"/>. A skip scan over the bucket index on both sides.</summary>
    internal static string QueryStoreDailyCopyDaysSql(string materialization, bool onlyMissing) => $@"
WITH RECURSIVE d(day) AS (
    SELECT (SELECT max(bucket) FROM collect.{QueryStoreStatsDailyView} WHERE bucket >= $1 AND bucket < $2)
    UNION ALL
    SELECT (SELECT max(bucket) FROM collect.{QueryStoreStatsDailyView} WHERE bucket >= $1 AND bucket < d.day)
    FROM d WHERE d.day IS NOT NULL
)
SELECT d.day FROM d
WHERE d.day IS NOT NULL
{(onlyMissing ? $"AND NOT EXISTS (SELECT 1 FROM {materialization} AS m WHERE m.bucket = d.day)" : string.Empty)}
ORDER BY d.day DESC
LIMIT $3";

    /// <summary>
    /// The copy as a step of the Periodic pass: one pass of <see cref="CopyLegacyQueryStoreDailyAsync"/> on its own budget
    /// <paramref name="copyBudget"/> (linked to the pass's, cancelled after <see cref="QueryStoreDailyCopyBudget"/> by the caller), starting
    /// no new batch once <paramref name="batchCap"/> has gone. When the copy's own budget runs out, the statement under way is cancelled
    /// and its batch rolls back; the cancel is caught and logged here, the marker stays where the last committed batch put it, and the
    /// answer is <see cref="QueryStoreDailyCopyOutcome.Copying"/>, so the freeze, the seam repair, the coverage sweep and the purge trigger
    /// after it still run and the next pass resumes from the marker. A cancel of <paramref name="passToken"/> (the pass's budget or
    /// shutdown) propagates. <paramref name="afterBatch"/> is called with the count of batches committed after each commit.
    /// </summary>
    public static async Task<QueryStoreDailyCopyOutcome> RunQueryStoreDailyCopyStepAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime utcNow, CancellationTokenSource copyBudget, TimeSpan batchCap,
        CancellationToken passToken, Action<int>? afterBatch = null)
    {
        ArgumentNullException.ThrowIfNull(copyBudget);
        var clock = Stopwatch.StartNew();
        try
        {
            return await CopyLegacyQueryStoreDailyAsync(
                connection, logger, utcNow, copyBudget.Token, capSpent: () => clock.Elapsed >= batchCap, afterBatch: afterBatch);
        }
        catch (OperationCanceledException) when (copyBudget.IsCancellationRequested && !passToken.IsCancellationRequested)
        {
            logger?.LogWarning(
                "The Query Store corrected daily copy (#10227) ran out of its {Budget} budget after {Elapsed:F1} s. The batch under way rolled back, the copy's marker stays at the last committed batch, and the next pass resumes from it.",
                QueryStoreDailyCopyBudget, clock.Elapsed.TotalSeconds);
            return QueryStoreDailyCopyOutcome.Copying;
        }
    }

    /// <summary>
    /// One pass of the copy (see the type's remarks). Runs on the Periodic pass's connection before the freeze step, which attaches only
    /// once the marker is done. Never throws but for cancellation: every failure is an outcome. <paramref name="maxBatches"/> bounds the
    /// pass (<see cref="QueryStoreDailyCopyBatchesPerPass"/> by default); the rest is the next pass's. <paramref name="capSpent"/>, read
    /// before every batch after the first, stops the pass from starting another batch.
    /// </summary>
    public static async Task<QueryStoreDailyCopyOutcome> CopyLegacyQueryStoreDailyAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime utcNow, CancellationToken cancellationToken,
        int maxBatches = QueryStoreDailyCopyBatchesPerPass, Func<bool>? capSpent = null, Action<int>? afterBatch = null)
    {
        ArgumentNullException.ThrowIfNull(connection);

        QueryStoreDailyCopyMarker? marker;
        try
        {
            if (!await DetectAsync(connection, cancellationToken))
            {
                return QueryStoreDailyCopyOutcome.NotDue;
            }

            using (var exists = new NpgsqlCommand(LegacyQueryStorePairExistsSql, connection) { CommandTimeout = SetupTimeoutSeconds })
            {
                /* No legacy daily (or any other of the four): no copy, and the freeze read answers NotReached as it does for such a store. */
                if (await exists.ExecuteScalarAsync(cancellationToken) is not true)
                {
                    return QueryStoreDailyCopyOutcome.NotDue;
                }
            }

            marker = await ReadQueryStoreDailyCopyMarkerAsync(connection, cancellationToken);
            if (marker is null
                && !LegacyQueryStoreHourlyFreezes(await ReadOldestBucketAsync(connection, QueryStoreStatsCorrectedHourlyView, cancellationToken), utcNow))
            {
                return QueryStoreDailyCopyOutcome.NotDue;
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning("Could not read the Query Store corrected daily copy's state (#10227); the pass leaves it as it is: {Message}", ex.Message);
            return QueryStoreDailyCopyOutcome.NotDue;
        }

        if (await ScalarAsync(connection, "SELECT pg_try_advisory_lock($1)", cancellationToken, QueryStoreDailyCopyLockKey) is not true)
        {
            return QueryStoreDailyCopyOutcome.Busy;
        }

        var priorLockTimeout = "0";
        try
        {
            priorLockTimeout = await ScalarAsync(connection, "SELECT current_setting('lock_timeout')", cancellationToken) as string ?? "0";
            await ScalarAsync(connection, $"SELECT set_config('lock_timeout', '{QueryStoreDailyCopyLockTimeout}', false)", cancellationToken);
            var outcome = await CopyUnderLockAsync(connection, logger, utcNow, marker, maxBatches, capSpent, afterBatch, cancellationToken);
            await RecordQueryStoreDailyCopyPassAsync(connection, logger, outcome.Outcome, outcome.Cause, cancellationToken);
            return outcome.Outcome;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            await RecordQueryStoreDailyCopyPassAsync(connection, logger, QueryStoreDailyCopyOutcome.Refused, ex.Message, cancellationToken);
            return QueryStoreDailyCopyOutcome.Refused;
        }
        finally
        {
            try
            {
                await ScalarAsync(connection, "SELECT set_config('lock_timeout', $1, false)", CancellationToken.None, priorLockTimeout);
                await ScalarAsync(connection, "SELECT pg_advisory_unlock($1)", CancellationToken.None, QueryStoreDailyCopyLockKey);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogDebug("Could not release the Query Store corrected daily copy's lock: {Message}", ex.Message);
            }
        }
    }

    private static async Task<(QueryStoreDailyCopyOutcome Outcome, string? Cause)> CopyUnderLockAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime utcNow, QueryStoreDailyCopyMarker? marker, int maxBatches,
        Func<bool>? capSpent, Action<int>? afterBatch, CancellationToken cancellationToken)
    {
        if (await ResolveMaterializationAsync(connection, QueryStoreStatsCorrectedDailyView, cancellationToken) is not { } mat)
        {
            return (QueryStoreDailyCopyOutcome.Refused, "the corrected daily has no materialization hypertable");
        }

        var materialization = $"\"{mat.Schema}\".\"{mat.Name}\"";
        if (await ScalarAsync(connection, QueryStoreCorrectedDailyFinalizedSql, cancellationToken) is not true)
        {
            return (QueryStoreDailyCopyOutcome.Refused, "the corrected daily is not a finalized aggregate");
        }

        if (await ScalarAsync(connection, "SELECT has_table_privilege($1, 'INSERT') AND has_table_privilege($1, 'DELETE')", cancellationToken, materialization) is not true)
        {
            return (QueryStoreDailyCopyOutcome.Refused, "the service role may not insert into and delete from the corrected daily's materialization");
        }

        var legacyFirst = await ScalarAsync(connection, $"SELECT min(bucket) FROM collect.{QueryStoreStatsDailyView}", cancellationToken) as DateTime?;

        if (marker is null)
        {
            var (created, refusal) = await NewQueryStoreDailyCopyMarkerAsync(connection, legacyFirst, cancellationToken);
            if (refusal is not null)
            {
                return (QueryStoreDailyCopyOutcome.Refused, refusal);
            }

            if (created is null)
            {
                var day = utcNow.Date.Ticks;
                if (Interlocked.Exchange(ref s_queryStoreDailyCopyEmptyLoggedDayTicks, day) != day)
                {
                    logger?.LogInformation(
                        "Query Store corrected daily copy (#10227) waits: the corrected daily {Corrected} holds no day yet, so the copy has no floor and the legacy Query Store hourly keeps refreshing.",
                        QueryStoreStatsCorrectedDailyView);
                }

                return (QueryStoreDailyCopyOutcome.NotDue, null);
            }

            marker = created;
            await WriteQueryStoreDailyCopyStateAsync(connection, null, QueryStoreDailyCopyKey, marker.Serialize(), cancellationToken);
        }

        if (string.Equals(marker.State, QueryStoreDailyCopyMarker.CutPending, StringComparison.Ordinal))
        {
            /* Decision: cut the creation-time [-inf, +inf] invalidation below F first, so no later plain refresh over these days finds an
               entry there and deletes the copied rows. The range holds no corrected row but day D, which it rebuilds from its source.
               Day D guard: when the legacy daily lacks day D the cut stops below it, because the batches below never replace D and its
               source may have aged out, so a refresh over D would delete it with nothing to put back. */
            var cutUpper = marker.Floor;
            if (await ReadOldestBucketAsync(connection, QueryStoreStatsCorrectedDailyView, cancellationToken) is DateTime dayD && dayD < cutUpper
                && await ScalarAsync(connection, $"SELECT EXISTS (SELECT 1 FROM collect.{QueryStoreStatsDailyView} WHERE bucket = $1)", cancellationToken, dayD) is not true)
            {
                cutUpper = dayD;
            }

            if (legacyFirst is DateTime first && first < cutUpper)
            {
                using var cut = new NpgsqlCommand(
                    $"CALL refresh_continuous_aggregate('collect.{QueryStoreStatsCorrectedDailyView}', $1::timestamp, $2::timestamp)", connection)
                { CommandTimeout = SetupTimeoutSeconds };
                cut.Parameters.AddWithValue(first);
                cut.Parameters.AddWithValue(cutUpper);
                await cut.ExecuteNonQueryAsync(cancellationToken);
            }

            marker = marker with { State = QueryStoreDailyCopyMarker.Copying };
            await WriteQueryStoreDailyCopyStateAsync(connection, null, QueryStoreDailyCopyKey, marker.Serialize(), cancellationToken);
        }

        /* The heal's upper edge. Below F always. Once the copy is whole also the days in [F, min(the legacy daily's last day,
           ceilDay(source floor))): the legacy daily holds them, the corrected daily's source has aged out below its floor, so a corrected
           daily that lost them (dropped and rebuilt) has nothing else to rebuild them from. On a frozen store the legacy daily's last day
           is the freeze day (partial: the legacy hourly stopped during it) and stays out. Not gated on the detached policy: an ensure
           sweep that rebuilds the corrected daily attaches the legacy hourly's policy until the next freeze step detaches it again, and
           the heal must not wait a pass for that. */
        var healUpper = marker.Floor;
        if (marker.IsDone
            && await ScalarAsync(connection, $"SELECT max(bucket) FROM collect.{QueryStoreStatsDailyView}", cancellationToken) is DateTime freezeDay)
        {
            var top = freezeDay;
            if (await ReadOldestBucketAsync(connection, QueryStoreStatsIntervalHourlyView, cancellationToken) is DateTime source)
            {
                var sourceDay = source == source.Date ? source : source.Date.AddDays(1);
                top = sourceDay < top ? sourceDay : top;
            }

            healUpper = top > healUpper ? top : healUpper;
        }

        var copiedAny = false;
        var healed = false;
        var batches = 0;
        while (batches < maxBatches)
        {
            /* The cap stops new batches only: the first batch of a pass always runs, so a pass always moves the copy on. */
            if (batches > 0 && capSpent?.Invoke() == true)
            {
                break;
            }

            cancellationToken.ThrowIfCancellationRequested();
            var firstCopy = !marker.IsDone;
            var upper = firstCopy ? marker.Low : healUpper;
            var days = await CopyDaysAsync(connection, materialization, legacyFirst ?? marker.Floor, upper, onlyMissing: !firstCopy, cancellationToken);
            if (days.Count == 0)
            {
                if (firstCopy)
                {
                    /* Zero batches (legacy daily empty, or wholly at or above F) and the last batch both end here: the copy is whole. */
                    marker = marker with { State = QueryStoreDailyCopyMarker.Done };
                    await WriteQueryStoreDailyCopyStateAsync(connection, null, QueryStoreDailyCopyKey, marker.Serialize(), cancellationToken);
                    logger?.LogInformation(
                        "Query Store corrected daily copy (#10227) is whole below {Floor:yyyy-MM-dd}: the corrected daily now reaches as far back as the legacy daily.",
                        marker.Floor);
                }

                break;
            }

            var low = days[^1];
            await using (var tx = await connection.BeginTransactionAsync(cancellationToken))
            {
                /* Day D guard: only days the legacy daily holds are deleted, because the list comes from the legacy daily. */
                using (var delete = new NpgsqlCommand($"DELETE FROM {materialization} WHERE bucket = ANY($1)", connection, tx) { CommandTimeout = SetupTimeoutSeconds })
                {
                    delete.Parameters.AddWithValue(days.ToArray());
                    await delete.ExecuteNonQueryAsync(cancellationToken);
                }

                using (var insert = new NpgsqlCommand(
                    $"INSERT INTO {materialization} ({QueryStoreDailyCopyColumns}) SELECT {QueryStoreDailyCopyColumns} FROM collect.{QueryStoreStatsDailyView} WHERE bucket = ANY($1)",
                    connection, tx) { CommandTimeout = SetupTimeoutSeconds })
                {
                    insert.Parameters.AddWithValue(days.ToArray());
                    await insert.ExecuteNonQueryAsync(cancellationToken);
                }

                if (firstCopy)
                {
                    marker = marker with { Low = low };
                    await WriteQueryStoreDailyCopyStateAsync(connection, tx, QueryStoreDailyCopyKey, marker.Serialize(), cancellationToken);
                }

                await tx.CommitAsync(cancellationToken);
            }

            copiedAny = true;
            healed |= !firstCopy;
            batches++;
            afterBatch?.Invoke(batches);
        }

        if (copiedAny)
        {
            await AnalyzeQueryStoreDailyCopyChunksAsync(connection, mat, marker.Floor, cancellationToken);
        }

        return (healed ? QueryStoreDailyCopyOutcome.Healed : marker.IsDone ? QueryStoreDailyCopyOutcome.Done : QueryStoreDailyCopyOutcome.Copying, null);
    }

    /// <summary>The first marker: F is the stitch boundary of the corrected daily against the legacy daily (the corrected daily's first
    /// whole day). On a store already frozen, the marker was lost: F is no lower than the day the corrected daily's source starts, and
    /// the copy starts done, so only days the materialization lacks are copied; with no source to read that day from, F cannot be read
    /// back and the copy refuses (the cause names it). No marker and no refusal when the corrected daily is empty.</summary>
    private static async Task<(QueryStoreDailyCopyMarker? Marker, string? Refusal)> NewQueryStoreDailyCopyMarkerAsync(
        NpgsqlConnection connection, DateTime? legacyFirst, CancellationToken cancellationToken)
    {
        if (await ReadOldestBucketAsync(connection, QueryStoreStatsCorrectedDailyView, cancellationToken) is not DateTime d)
        {
            return (null, null);
        }

        var hourly = await ReadOldestBucketAsync(connection, QueryStoreStatsCorrectedHourlyView, cancellationToken) ?? d.AddDays(1);
        var legacyLast = await ScalarAsync(connection, $"SELECT max(bucket) FROM collect.{QueryStoreStatsDailyView}", cancellationToken) as DateTime?;
        var floor = RollupCoverage.DailyStitchBoundary(d, hourly, legacyLast);

        if (await ReadLegacyQueryStoreHourlyPolicyAttachedAsync(connection, cancellationToken) == false)
        {
            if (await ReadOldestBucketAsync(connection, QueryStoreStatsIntervalHourlyView, cancellationToken) is not DateTime source)
            {
                return (null, "the copy's marker is lost on a frozen store and the corrected daily's source is empty, so its floor cannot be read back; "
                    + "nothing is copied until the source holds a day");
            }

            var sourceDay = source == source.Date ? source : source.Date.AddDays(1);
            floor = sourceDay > floor ? sourceDay : floor;
            return (new QueryStoreDailyCopyMarker(floor, legacyFirst ?? floor, legacyFirst ?? floor, QueryStoreDailyCopyMarker.Done), null);
        }

        return (new QueryStoreDailyCopyMarker(floor, legacyFirst ?? floor, floor, QueryStoreDailyCopyMarker.CutPending), null);
    }

    private static async Task<List<DateTime>> CopyDaysAsync(
        NpgsqlConnection connection, string materialization, DateTime fromUtc, DateTime toUtc, bool onlyMissing, CancellationToken cancellationToken)
    {
        var days = new List<DateTime>();
        if (fromUtc >= toUtc)
        {
            return days;
        }

        using var command = new NpgsqlCommand(QueryStoreDailyCopyDaysSql(materialization, onlyMissing), connection) { CommandTimeout = SetupTimeoutSeconds };
        command.Parameters.AddWithValue(fromUtc);
        command.Parameters.AddWithValue(toUtc);
        command.Parameters.AddWithValue(QueryStoreDailyCopyBatchDays);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            days.Add(reader.GetDateTime(0));
        }

        return days;
    }

    /// <summary>ANALYZE of the materialization's chunks below F, so the copied rows have statistics before any read plans over them.</summary>
    private static async Task AnalyzeQueryStoreDailyCopyChunksAsync(
        NpgsqlConnection connection, (string Schema, string Name) mat, DateTime floor, CancellationToken cancellationToken)
    {
        var chunks = new List<string>();
        using (var list = new NpgsqlCommand(
            "SELECT format('%I.%I', chunk_schema, chunk_name) FROM timescaledb_information.chunks WHERE hypertable_schema = $1 AND hypertable_name = $2 AND range_start < $3",
            connection) { CommandTimeout = SetupTimeoutSeconds })
        {
            list.Parameters.AddWithValue(mat.Schema);
            list.Parameters.AddWithValue(mat.Name);
            list.Parameters.AddWithValue(floor);
            await using var reader = await list.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                chunks.Add(reader.GetString(0));
            }
        }

        foreach (var chunk in chunks)
        {
            using var analyze = new NpgsqlCommand($"ANALYZE {chunk}", connection) { CommandTimeout = SetupTimeoutSeconds };
            await analyze.ExecuteNonQueryAsync(cancellationToken);
        }
    }

    /// <summary>Counts a refused pass and resets the count on any other. From <see cref="QueryStoreDailyCopyAlertAfter"/> refused passes
    /// in a row it logs an error naming the cause: the freeze waits on the copy, so the write saving does not arrive until it runs.</summary>
    private static async Task RecordQueryStoreDailyCopyPassAsync(
        NpgsqlConnection connection, ILogger? logger, QueryStoreDailyCopyOutcome outcome, string? cause, CancellationToken cancellationToken)
    {
        try
        {
            if (outcome != QueryStoreDailyCopyOutcome.Refused)
            {
                using var clear = new NpgsqlCommand(DeleteQueryStoreDailyCopyStateSql, connection) { CommandTimeout = SetupTimeoutSeconds };
                clear.Parameters.AddWithValue(QueryStoreDailyCopyFailuresKey);
                await clear.ExecuteNonQueryAsync(cancellationToken);
                return;
            }

            using var read = new NpgsqlCommand(ReadQueryStoreDailyCopyStateSql, connection) { CommandTimeout = SetupTimeoutSeconds };
            read.Parameters.AddWithValue(QueryStoreDailyCopyFailuresKey);
            var failures = int.TryParse(await read.ExecuteScalarAsync(cancellationToken) as string, NumberStyles.Integer, CultureInfo.InvariantCulture, out var n) ? n + 1 : 1;
            await WriteQueryStoreDailyCopyStateAsync(connection, null, QueryStoreDailyCopyFailuresKey, failures.ToString(CultureInfo.InvariantCulture), cancellationToken);

            if (failures >= QueryStoreDailyCopyAlertAfter)
            {
                logger?.LogError(
                    "The Query Store corrected daily copy (#10227) has failed {Failures} passes in a row: {Cause}. The legacy Query Store hourly keeps refreshing until the copy runs.",
                    failures, cause ?? "unknown");
            }
            else
            {
                logger?.LogWarning("The Query Store corrected daily copy (#10227) could not run this pass: {Cause}", cause ?? "unknown");
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Warning, not Debug: a role without DML on collect.collector_state cannot count a refusal, so this line is the only word of it. */
            logger?.LogWarning(
                "Could not record the Query Store corrected daily copy's pass (#10227, outcome {Outcome}, cause {Cause}): {Message}",
                outcome, cause ?? "none", ex.Message);
        }
    }

    /// <summary>The count of failed copy passes in a row, or 0.</summary>
    public static async Task<int> ReadQueryStoreDailyCopyFailuresAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        using var read = new NpgsqlCommand(ReadQueryStoreDailyCopyStateSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        read.Parameters.AddWithValue(QueryStoreDailyCopyFailuresKey);
        return int.TryParse(await read.ExecuteScalarAsync(cancellationToken) as string, NumberStyles.Integer, CultureInfo.InvariantCulture, out var n) ? n : 0;
    }

    /// <summary>Is a refresh policy attached to the legacy hourly? Null when the catalog cannot be read.</summary>
    internal static async Task<bool?> ReadLegacyQueryStoreHourlyPolicyAttachedAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        using var jobs = new NpgsqlCommand(LegacyQueryStoreHourlyRefreshJobCountSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        return Convert.ToInt64(await jobs.ExecuteScalarAsync(cancellationToken) ?? 0L, CultureInfo.InvariantCulture) > 0;
    }

    /// <summary>
    /// Undoes the copy: deletes the corrected daily's rows below F and the marker, in one transaction. Refused once the legacy hourly's
    /// policy is detached (the legacy daily then lacks every day since the freeze, and a window below F would read it alone), and refused
    /// when the legacy daily no longer reaches the copied low edge (the copy would be the only copy of those days). Returns null when it
    /// ran, or the reason it refused.
    /// </summary>
    public static async Task<string?> UndoQueryStoreDailyCopyAsync(NpgsqlConnection connection, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var marker = await ReadQueryStoreDailyCopyMarkerAsync(connection, cancellationToken);
        if (marker is null)
        {
            return "there is no Query Store corrected daily copy to undo";
        }

        if (await ReadLegacyQueryStoreHourlyPolicyAttachedAsync(connection, cancellationToken) != true)
        {
            return "the legacy Query Store hourly is frozen (its refresh policy is detached), so the legacy daily lacks every day since the freeze; "
                + "the copied days are the only daily the router can read below the floor, and the undo is refused";
        }

        var legacyFirst = await ScalarAsync(connection, $"SELECT min(bucket) FROM collect.{QueryStoreStatsDailyView}", cancellationToken) as DateTime?;
        if (legacyFirst is not DateTime first || first > marker.Low)
        {
            return "the legacy daily no longer reaches the lowest copied day, so the copied rows are the only copy of those days and the undo is refused";
        }

        if (await ResolveMaterializationAsync(connection, QueryStoreStatsCorrectedDailyView, cancellationToken) is not { } mat)
        {
            return "the corrected daily has no materialization hypertable";
        }

        if (await ScalarAsync(connection, "SELECT pg_try_advisory_lock($1)", cancellationToken, QueryStoreDailyCopyLockKey) is not true)
        {
            return "the Query Store corrected daily copy is running; try again after it finishes";
        }

        try
        {
            await using var tx = await connection.BeginTransactionAsync(cancellationToken);
            using (var delete = new NpgsqlCommand($"DELETE FROM \"{mat.Schema}\".\"{mat.Name}\" WHERE bucket < $1", connection, tx) { CommandTimeout = SetupTimeoutSeconds })
            {
                delete.Parameters.AddWithValue(marker.Floor);
                await delete.ExecuteNonQueryAsync(cancellationToken);
            }

            using (var clear = new NpgsqlCommand(DeleteQueryStoreDailyCopyStateSql, connection, tx) { CommandTimeout = SetupTimeoutSeconds })
            {
                clear.Parameters.AddWithValue(QueryStoreDailyCopyKey);
                await clear.ExecuteNonQueryAsync(cancellationToken);
            }

            await tx.CommitAsync(cancellationToken);
            return null;
        }
        finally
        {
            await ScalarAsync(connection, "SELECT pg_advisory_unlock($1)", CancellationToken.None, QueryStoreDailyCopyLockKey);
        }
    }
}
