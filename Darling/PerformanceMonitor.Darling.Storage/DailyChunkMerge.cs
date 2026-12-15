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
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #11750: merges the compressed 1-day chunks of the four daily rollups (<see cref="WeeklyMergeViews"/>) into 7-day chunks, one aligned week at a time. A read of
/// a long window plans every chunk it touches, so the daily rollups' one chunk a day is what the start of <c>get_daily_summary_range</c> spends its
/// time on. New chunks stay one day wide, so the refresh, the compression policy and the uncompressed head cost what they cost with no merge, and a
/// merge only ever touches chunks that are already closed.
///
/// <para><b>The group.</b> Seven 1-day chunks that tile one bucket of <c>time_bucket('7 days')</c> on TimescaleDB's own default origin
/// (<see cref="GroupOrigin"/>, a Monday), so a merged chunk is one week of the bucket a weekly read computes and every store aligns the same way, whatever
/// its first chunk's day. All seven must be present, and no group is ever partial. A chunk already wider than a day is never in a group. A rollup that
/// compresses (every view but <see cref="TimescaleSupport.WaitStatsDailyView"/>) needs all seven compressed and its last day closed past the rollup's
/// <c>compress_after</c>. The wait totals rollup does not compress, so its whole group has to lie past the refresh window the policy writes into plus the
/// margin compression uses (<see cref="QuietAfterFor"/>). <see cref="PlanWeeks"/> is that rule, pure.</para>
///
/// <para><b>The call.</b> One <c>CALL merge_chunks</c> per group, in its own transaction under <c>SET LOCAL lock_timeout</c>
/// (<see cref="LockTimeoutMs"/>). The call takes ACCESS EXCLUSIVE on the group's chunks and their compressed twins until it commits, so a reader of that
/// week queues behind it, and the wait is short for that reason. A lock timeout (55P03) leaves the group as it was and the next pass lists it again.</para>
///
/// <para><b>The pass</b> (<see cref="MergeWeeksAsync(NpgsqlDataSource, ILogger, DateTime, CancellationToken)"/>, the hourly store-maintenance tick) lists the 1-day chunks of each view, merges
/// the oldest group first and stops between groups once its time share is spent (<see cref="TimeShare"/>). It keeps no state: the next pass lists again, so a
/// store with a long backlog catches up over passes.</para>
///
/// <para><b>TimescaleDB 2.19.0.</b> Merging compressed chunks first works there, so an older extension makes the pass a no-op (<see cref="IsMergeSupported"/>).</para>
/// </summary>
public static class DailyChunkMerge
{
    /// <summary>The days of one merged chunk.</summary>
    public const int GroupDays = 7;

    /// <summary>The first day of the week buckets: the origin <c>time_bucket</c> uses for a timestamp width, 2000-01-03, a Monday.</summary>
    public static readonly DateTime GroupOrigin = new(2000, 1, 3, 0, 0, 0, DateTimeKind.Unspecified);

    /// <summary>The first TimescaleDB release that merges compressed chunks.</summary>
    public static readonly Version MinimumTimescaleVersion = new(2, 19, 0);

    /// <summary>The longest lock wait of one merge, in milliseconds, whatever the store's own convention gives.</summary>
    public const int MaximumLockTimeoutMs = 1000;

    /// <summary>The deadline of one merge call, in seconds. A merge copies the group's compressed batches and rebuilds the new chunk's indexes.</summary>
    public const int MergeCommandTimeoutSeconds = 600;

    /// <summary>The deadline of a catalog read, in seconds.</summary>
    public const int CatalogTimeoutSeconds = 30;

    /// <summary>The time share of one pass: no group starts after it. A merge in flight finishes.</summary>
    public static readonly TimeSpan TimeShare = TimeSpan.FromSeconds(60);

    /// <summary>The rollups that merge: the legacy and the interval query dailies (frozen), the io daily (the live plan cache daily) and the wait totals daily.</summary>
    public static readonly IReadOnlyList<string> WeeklyMergeViews = new[]
    {
        TimescaleSupport.QueryStatsDailyView,
        TimescaleSupport.QueryStatsIntervalDailyView,
        TimescaleSupport.QueryStatsIoDailyView,
        TimescaleSupport.WaitStatsDailyView,
    };

    /// <summary>The installed extension's version. Null when TimescaleDB is not installed.</summary>
    internal const string ExtensionVersionSql = "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'";

    /// <summary>
    /// A view's materialization chunks: name, range start, range end (both naive UTC, the store's own timestamps) and whether the chunk is compressed.
    /// $1 the view's bare name. A plain view, or a store without the aggregate, reads no row.
    /// </summary>
    internal const string ChunksSql = @"
SELECT format('%I.%I', c.chunk_schema, c.chunk_name) AS chunk,
       (c.range_start AT TIME ZONE 'UTC') AS range_start,
       (c.range_end AT TIME ZONE 'UTC') AS range_end,
       c.is_compressed
FROM timescaledb_information.continuous_aggregates AS ca
JOIN timescaledb_information.chunks AS c
  ON  c.hypertable_schema = ca.materialization_hypertable_schema
  AND c.hypertable_name = ca.materialization_hypertable_name
WHERE ca.view_schema = 'collect'
AND   ca.view_name = $1
ORDER BY c.range_start";

    /// <summary>One chunk of a materialization, as <see cref="ChunksSql"/> reads it.</summary>
    public sealed record MergeChunk(string Name, DateTime RangeStart, DateTime RangeEnd, bool IsCompressed);

    /// <summary>One group to merge: its view, the first day of its week and its seven chunk names, oldest day first.</summary>
    public sealed record MergeGroup(string View, DateTime Start, IReadOnlyList<string> Chunks);

    /// <summary>What a pass did. <paramref name="Merged"/> groups merged, <paramref name="Failed"/> groups whose merge failed for a reason other than a lock,
    /// <paramref name="LockSkipped"/> groups left for the next pass (lock timeout, or a chunk dropped since the listing), <paramref name="Deferred"/> groups the
    /// time share left for the next pass. <paramref name="Skipped"/> when the pass did not run, with the reason in <paramref name="Detail"/>.</summary>
    public readonly record struct MergePassResult(int Merged, int Failed, int LockSkipped, int Deferred, bool Skipped, string? Detail);

    private static int _loggedUnsupported;

    private static readonly Regex VersionPrefix = new(@"^(\d+)\.(\d+)(?:\.(\d+))?", RegexOptions.CultureInvariant);

    /// <summary>
    /// The version gate: does the installed TimescaleDB merge compressed chunks? True from 2.19.0. A version that cannot be read, or that reads as no
    /// version, is not supported, so the pass does nothing on a store it cannot judge.
    /// </summary>
    public static bool IsMergeSupported(string? extensionVersion)
    {
        if (string.IsNullOrWhiteSpace(extensionVersion))
        {
            return false;
        }

        var match = VersionPrefix.Match(extensionVersion.Trim());
        if (!match.Success)
        {
            return false;
        }

        var version = new Version(
            int.Parse(match.Groups[1].Value, CultureInfo.InvariantCulture),
            int.Parse(match.Groups[2].Value, CultureInfo.InvariantCulture),
            match.Groups[3].Success ? int.Parse(match.Groups[3].Value, CultureInfo.InvariantCulture) : 0);
        return version >= MinimumTimescaleVersion;
    }

    /// <summary>Does <paramref name="view"/> compress? Every merged rollup but the wait totals daily does.</summary>
    public static bool CompressesFor(string view) => !string.Equals(view, TimescaleSupport.WaitStatsDailyView, StringComparison.Ordinal);

    /// <summary>
    /// How long a day has to be closed before its chunk is merged: the rollup's <c>compress_after</c> for a registered aggregate, and for the others
    /// (the frozen dailies, the wait totals daily) the daily refresh window plus the margin compression keeps above it. The refresh policy writes
    /// only inside that window, so a group past it is a group no policy run can write into.
    /// </summary>
    public static TimeSpan QuietAfterFor(string view) =>
        TimescaleSupport.IsAggregateCompressionTarget(view)
            ? TimescaleSupport.AggregateCompressAfterSpanFor(view)
            : TimescaleSupport.DailyRefreshStartSpanFor(view) + TimescaleSupport.AggregateCompressMarginSpan;

    /// <summary>The first day of the week bucket that holds <paramref name="day"/>.</summary>
    public static DateTime GroupStartOf(DateTime day)
    {
        var days = (long)Math.Floor((day - GroupOrigin).TotalDays);
        var weeks = (long)Math.Floor(days / (double)GroupDays);
        return DateTime.SpecifyKind(GroupOrigin.AddDays(weeks * GroupDays), DateTimeKind.Unspecified);
    }

    /// <summary>The lock wait of one merge in milliseconds: the store's lock-wait convention (<see cref="QueryStoreIntervalBrin.SummarizeLockTimeoutMs"/>,
    /// strictly below <c>deadlock_timeout</c>) held to <see cref="MaximumLockTimeoutMs"/>. 0 when <c>deadlock_timeout</c> leaves no room for a wait below it,
    /// which means the pass does not run.</summary>
    public static int LockTimeoutMs(int deadlockTimeoutMs) =>
        Math.Min(QueryStoreIntervalBrin.SummarizeLockTimeoutMs(deadlockTimeoutMs), MaximumLockTimeoutMs);

    /// <summary>
    /// The groups of <paramref name="chunks"/> to merge now, oldest first, each as its seven chunk names oldest day first. A group is the seven 1-day
    /// chunks that tile one week bucket (<see cref="GroupStartOf"/>): all seven present, none wider than a day, the last day closed more than
    /// <paramref name="quietAfter"/> before <paramref name="nowUtc"/>, and, when <paramref name="requireCompressed"/>, all seven compressed. Anything
    /// else is left alone, so a partial week, a week with an uncompressed chunk, a week a refresh can still write into, and a chunk that is already a
    /// merged week never reach a merge.
    /// </summary>
    public static IReadOnlyList<(DateTime Start, IReadOnlyList<string> Chunks)> PlanWeeks(
        IEnumerable<MergeChunk> chunks, bool requireCompressed, DateTime nowUtc, TimeSpan quietAfter)
    {
        ArgumentNullException.ThrowIfNull(chunks);

        var oneDay = TimeSpan.FromDays(1);
        var closedBefore = nowUtc - quietAfter;
        var groups = new List<(DateTime Start, IReadOnlyList<string> Chunks)>();

        foreach (var week in chunks.Where(c => c.RangeEnd - c.RangeStart == oneDay).GroupBy(c => GroupStartOf(c.RangeStart)).OrderBy(g => g.Key))
        {
            var days = week.OrderBy(c => c.RangeStart).ToList();
            if (days.Count != GroupDays)
            {
                continue;
            }

            var tiles = true;
            for (var i = 0; i < GroupDays; i++)
            {
                if (days[i].RangeStart != week.Key.AddDays(i))
                {
                    tiles = false;
                    break;
                }
            }

            if (!tiles || days[GroupDays - 1].RangeEnd >= closedBefore)
            {
                continue;
            }

            if (requireCompressed && days.Any(c => !c.IsCompressed))
            {
                continue;
            }

            groups.Add((week.Key, days.Select(c => c.Name).ToList()));
        }

        return groups;
    }

    /// <summary>The merge statement of one group. The names are catalog identifiers already quoted by the chunk listing, passed as string literals.</summary>
    public static string MergeSql(IReadOnlyList<string> chunks)
    {
        ArgumentNullException.ThrowIfNull(chunks);
        return "CALL merge_chunks(ARRAY[" + string.Join(", ", chunks.Select(c => "'" + c.Replace("'", "''", StringComparison.Ordinal) + "'")) + "]::regclass[])";
    }

    /// <summary>
    /// The pass: merges the oldest ready groups of the four rollups, one transaction each, until none is left or <see cref="TimeShare"/> is spent.
    /// Never throws for a lock, a vanished chunk or a failed merge. Shutdown propagates.
    /// </summary>
    public static Task<MergePassResult> MergeWeeksAsync(NpgsqlDataSource dataSource, ILogger? logger, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var started = System.Diagnostics.Stopwatch.GetTimestamp();
        return MergeWeeksAsync(dataSource, logger, nowUtc, () => System.Diagnostics.Stopwatch.GetElapsedTime(started) >= TimeShare, cancellationToken);
    }

    /// <summary>The pass with its time share as a test seam: <paramref name="budgetSpent"/> is asked before each group.</summary>
    internal static async Task<MergePassResult> MergeWeeksAsync(
        NpgsqlDataSource dataSource, ILogger? logger, DateTime nowUtc, Func<bool> budgetSpent, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(budgetSpent);

        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);

        string? version;
        int deadlockMs;
        try
        {
            await using (var read = new NpgsqlCommand(ExtensionVersionSql, connection) { CommandTimeout = CatalogTimeoutSeconds })
            {
                version = await read.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) as string;
            }

            if (!IsMergeSupported(version))
            {
                if (System.Threading.Interlocked.Exchange(ref _loggedUnsupported, 1) == 0)
                {
                    logger?.LogInformation(
                        "TimescaleDB {Version} does not merge compressed chunks (2.19.0 does), so the daily rollups keep their 1-day chunks (#11750)", version ?? "(none)");
                }

                return new MergePassResult(0, 0, 0, 0, true, $"TimescaleDB {version ?? "is not installed"}: merging compressed chunks needs {MinimumTimescaleVersion}");
            }

            deadlockMs = await QueryStoreIntervalBrin.ReadDeadlockTimeoutMsAsync(connection, cancellationToken).ConfigureAwait(false);
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.InvalidSchemaName)
        {
            return new MergePassResult(0, 0, 0, 0, true, "the store's TimescaleDB catalog is not readable");
        }

        var lockMs = LockTimeoutMs(deadlockMs);
        if (lockMs == 0)
        {
            return new MergePassResult(0, 0, 0, 0, true, $"deadlock_timeout is {deadlockMs} ms, too short to wait for a lock below it, so no chunk merges");
        }

        var ready = new List<(MergeGroup MergeGroup, int Order)>();
        for (var order = 0; order < WeeklyMergeViews.Count; order++)
        {
            var view = WeeklyMergeViews[order];
            var chunks = await ReadWeekChunksAsync(connection, view, cancellationToken).ConfigureAwait(false);
            foreach (var (start, names) in PlanWeeks(chunks, CompressesFor(view), nowUtc, QuietAfterFor(view)))
            {
                ready.Add((new MergeGroup(view, start, names), order));
            }
        }

        /* Oldest week first across the four rollups, so the longest-waiting weeks go first and a pass that runs out of time leaves the newest. */
        var queue = ready.OrderBy(r => r.MergeGroup.Start).ThenBy(r => r.Order).Select(r => r.MergeGroup).ToList();

        var merged = 0;
        var failed = 0;
        var lockSkipped = 0;
        var done = 0;
        foreach (var group in queue)
        {
            if (budgetSpent())
            {
                break;
            }

            done++;
            switch (await TryMergeAsync(connection, group, lockMs, logger, cancellationToken).ConfigureAwait(false))
            {
                case MergeOutcome.Merged:
                    merged++;
                    break;
                case MergeOutcome.LeftForNextPass:
                    lockSkipped++;
                    break;
                default:
                    failed++;
                    break;
            }
        }

        var deferred = queue.Count - done;
        return new MergePassResult(merged, failed, lockSkipped, deferred, false, null);
    }

    private enum MergeOutcome
    {
        Merged,
        LeftForNextPass,
        Failed,
    }

    private static async Task<List<MergeChunk>> ReadWeekChunksAsync(NpgsqlConnection connection, string view, CancellationToken cancellationToken)
    {
        var chunks = new List<MergeChunk>();
        await using var command = new NpgsqlCommand(ChunksSql, connection) { CommandTimeout = CatalogTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = view });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            chunks.Add(new MergeChunk(
                reader.GetString(0),
                DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Unspecified),
                DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Unspecified),
                reader.GetBoolean(3)));
        }

        return chunks;
    }

    private static async Task<MergeOutcome> TryMergeAsync(
        NpgsqlConnection connection, MergeGroup group, int lockMs, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            await using (var timeout = new NpgsqlCommand(
                "SET LOCAL lock_timeout = '" + lockMs.ToString(CultureInfo.InvariantCulture) + "ms'", connection, transaction) { CommandTimeout = CatalogTimeoutSeconds })
            {
                await timeout.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }

            await using (var merge = new NpgsqlCommand(MergeSql(group.Chunks), connection, transaction) { CommandTimeout = MergeCommandTimeoutSeconds })
            {
                await merge.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }

            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            logger?.LogInformation(
                "Daily rollup {View}: merged the 1-day chunks of the week of {Week:yyyy-MM-dd} into one chunk (#11750)", group.View, group.Start);
            return MergeOutcome.Merged;
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.LockNotAvailable)
        {
            logger?.LogInformation(
                "Daily rollup {View}: the week of {Week:yyyy-MM-dd} is held by another session, so its chunks stay as they are and the next pass retries it (#11750)", group.View, group.Start);
            return MergeOutcome.LeftForNextPass;
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.UndefinedObject)
        {
            /* A chunk the listing named is gone: retention or a refresh dropped it. The next pass lists again. */
            return MergeOutcome.LeftForNextPass;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "Daily rollup {View}: the merge of the week of {Week:yyyy-MM-dd} failed, so its chunks stay as they are and the next pass retries it: {Message}", group.View, group.Start, ex.Message);
            return MergeOutcome.Failed;
        }
    }
}
