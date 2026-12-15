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
/// <para><b>The raw event tables (#11751).</b> The five plain hypertables <see cref="EventMergeTables"/> merge by the same rules, one group per 7-day bucket of the
/// same origin. Their group size is read per table from the catalog's chunk width (<see cref="GroupSizeFor"/>): 14 chunks at 12 hours, 28 at 6 hours, 7 at one
/// day. A table whose width does not tile 7 days is skipped, with one log line per process. A chunk whose own range is not the table's width (cut before an
/// interval change, or already merged) is never in a group, so its bucket is left alone. All chunks of a group must be present, compressed and closed past the
/// table's <c>compress_after</c> (<see cref="EventQuietAfterFor"/>), so the bucket that holds the newest uncompressed chunks never merges. New chunks keep their
/// width. <see cref="PlanGroups"/> is that rule, pure, for both kinds. The rollups and the event tables share one oldest-first list, because the step's time
/// share is one budget and the oldest group of either kind has waited longest.</para>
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

    /// <summary>The raw event tables that merge (#11751): the five raw event tables that are plain hypertables. Bare names in the <c>collect</c> schema.</summary>
    public static readonly IReadOnlyList<string> EventMergeTables = new[]
    {
        "deadlocks",
        "dmv_blocking_snapshots",
        "blocked_process_reports",
        "cpu_utilization_stats",
        "memory_pressure_events",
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

    /// <summary>
    /// A plain hypertable's chunks (#11751): name, range start, range end (naive UTC) and whether the chunk is compressed. $1 the table's bare name.
    /// No row for a table that is not a hypertable.
    /// </summary>
    internal const string EventChunksSql = @"
SELECT format('%I.%I', c.chunk_schema, c.chunk_name) AS chunk,
       (c.range_start AT TIME ZONE 'UTC') AS range_start,
       (c.range_end AT TIME ZONE 'UTC') AS range_end,
       c.is_compressed
FROM timescaledb_information.chunks AS c
WHERE c.hypertable_schema = 'collect'
AND   c.hypertable_name = $1
ORDER BY c.range_start";

    /// <summary>
    /// A plain hypertable's time dimension width in seconds (#11751), the width its new chunks are cut at. $1 the table's bare name. No row for a table that is not a
    /// hypertable, and a null width for a dimension that is not a time interval.
    /// </summary>
    internal const string EventWidthSql = @"
SELECT EXTRACT(EPOCH FROM d.time_interval)::float8 AS width_seconds
FROM timescaledb_information.dimensions AS d
WHERE d.hypertable_schema = 'collect'
AND   d.hypertable_name = $1
AND   d.dimension_type = 'Time'
ORDER BY d.dimension_number
LIMIT 1";

    /// <summary>One chunk of a materialization or a raw table, as <see cref="ChunksSql"/> and <see cref="EventChunksSql"/> read it.</summary>
    public sealed record MergeChunk(string Name, DateTime RangeStart, DateTime RangeEnd, bool IsCompressed);

    /// <summary>One group to merge: its view or raw table, the first day of its week and its chunk names, oldest first. <paramref name="IsEventTable"/> for a raw event table (#11751).</summary>
    public sealed record MergeGroup(string View, DateTime Start, IReadOnlyList<string> Chunks, bool IsEventTable = false);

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
        IEnumerable<MergeChunk> chunks, bool requireCompressed, DateTime nowUtc, TimeSpan quietAfter) =>
        PlanGroups(chunks, TimeSpan.FromDays(1), requireCompressed, nowUtc, quietAfter);

    /// <summary>
    /// How many chunks of <paramref name="width"/> tile one 7-day bucket (#11751): 14 at 12 hours, 28 at 6 hours, 7 at one day. 0 when the width does not divide
    /// 7 days (5 hours, 2 days), is not positive, or is already 7 days or wider, so nothing is left to merge.
    /// </summary>
    public static int GroupSizeFor(TimeSpan width)
    {
        var week = TimeSpan.FromDays(GroupDays);
        if (width <= TimeSpan.Zero || width >= week || week.Ticks % width.Ticks != 0)
        {
            return 0;
        }

        return (int)(week.Ticks / width.Ticks);
    }

    /// <summary>
    /// How long a raw event table's chunk has to be closed before it merges (#11751): the table's <c>compress_after</c>, the product's day plus the table's
    /// stagger (<see cref="TimescaleSupport.HeavyOffsetHoursFor"/>). A group is only ever all compressed, so this is the second guard on the newest buckets.
    /// </summary>
    public static TimeSpan EventQuietAfterFor(string table) =>
        TimeSpan.FromDays(TimescaleSupport.CompressAfterDays) + TimeSpan.FromHours(TimescaleSupport.HeavyOffsetHoursFor(table));

    /// <summary>
    /// The groups of <paramref name="chunks"/> of one table or rollup, whose chunks are <paramref name="width"/> wide, to merge now, oldest first, each as its chunk
    /// names oldest first (#11750, #11751). A group is the <see cref="GroupSizeFor"/> chunks of that width that tile one 7-day bucket
    /// (<see cref="GroupStartOf"/>): all present, the last closed more than <paramref name="quietAfter"/> before <paramref name="nowUtc"/>, and, when
    /// <paramref name="requireCompressed"/>, all compressed. A chunk of any other width is not counted, so a bucket that holds one is short and left alone. A
    /// width that does not tile 7 days gives no group.
    /// </summary>
    public static IReadOnlyList<(DateTime Start, IReadOnlyList<string> Chunks)> PlanGroups(
        IEnumerable<MergeChunk> chunks, TimeSpan width, bool requireCompressed, DateTime nowUtc, TimeSpan quietAfter)
    {
        ArgumentNullException.ThrowIfNull(chunks);

        var groups = new List<(DateTime Start, IReadOnlyList<string> Chunks)>();
        var size = GroupSizeFor(width);
        if (size == 0)
        {
            return groups;
        }

        var closedBefore = nowUtc - quietAfter;
        foreach (var bucket in chunks.Where(c => c.RangeEnd - c.RangeStart == width).GroupBy(c => GroupStartOf(c.RangeStart)).OrderBy(g => g.Key))
        {
            var members = bucket.OrderBy(c => c.RangeStart).ToList();
            if (members.Count != size)
            {
                continue;
            }

            var tiles = true;
            for (var i = 0; i < size; i++)
            {
                if (members[i].RangeStart != bucket.Key.AddTicks(width.Ticks * i))
                {
                    tiles = false;
                    break;
                }
            }

            if (!tiles || members[size - 1].RangeEnd >= closedBefore)
            {
                continue;
            }

            if (requireCompressed && members.Any(c => !c.IsCompressed))
            {
                continue;
            }

            groups.Add((bucket.Key, members.Select(c => c.Name).ToList()));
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
    /// The pass: merges the oldest ready groups of the four rollups and the five raw event tables (<see cref="EventMergeTables"/>), one transaction each, until none is left or <see cref="TimeShare"/> is spent.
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

        /* #11751: the five raw event tables, after the rollups on a tie of week. Each table's group size comes from its own chunk width. */
        for (var i = 0; i < EventMergeTables.Count; i++)
        {
            var table = EventMergeTables[i];
            var width = await ReadEventWidthAsync(connection, table, cancellationToken).ConfigureAwait(false);
            if (width is null)
            {
                continue;
            }

            if (GroupSizeFor(width.Value) == 0)
            {
                LogUnmergeableWidthOnce(logger, table, width.Value);
                continue;
            }

            var chunks = await ReadChunksAsync(connection, EventChunksSql, table, cancellationToken).ConfigureAwait(false);
            foreach (var (start, names) in PlanGroups(chunks, width.Value, requireCompressed: true, nowUtc, EventQuietAfterFor(table)))
            {
                ready.Add((new MergeGroup(table, start, names, IsEventTable: true), WeeklyMergeViews.Count + i));
            }
        }

        /* Oldest week first across the four rollups and the five event tables, so the longest-waiting weeks go first and a pass that runs out of time leaves the newest. */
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

    private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, byte> LoggedUnmergeable = new(StringComparer.Ordinal);

    /// <summary>One log line per process for a raw event table whose chunk width does not tile 7 days (#11751). The pass lists again every tick, so the line is not repeated.</summary>
    private static void LogUnmergeableWidthOnce(ILogger? logger, string table, TimeSpan width)
    {
        if (LoggedUnmergeable.TryAdd(table, 0))
        {
            logger?.LogInformation(
                "Raw event table {Table}: its chunk width of {Width} does not tile a 7-day bucket, so its chunks keep their width (#11751)", table, width);
        }
    }

    /// <summary>A raw event table's chunk width, from the catalog. Null when the table is no hypertable (no row). A dimension without a time interval reads as zero, which tiles nothing.</summary>
    private static async Task<TimeSpan?> ReadEventWidthAsync(NpgsqlConnection connection, string table, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(EventWidthSql, connection) { CommandTimeout = CatalogTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = table });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        return reader.IsDBNull(0) ? TimeSpan.Zero : TimeSpan.FromSeconds(reader.GetDouble(0));
    }

    private static Task<List<MergeChunk>> ReadWeekChunksAsync(NpgsqlConnection connection, string view, CancellationToken cancellationToken) =>
        ReadChunksAsync(connection, ChunksSql, view, cancellationToken);

    private static async Task<List<MergeChunk>> ReadChunksAsync(NpgsqlConnection connection, string sql, string relation, CancellationToken cancellationToken)
    {
        var chunks = new List<MergeChunk>();
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = CatalogTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = relation });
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
                "{Kind} {View}: merged its {Count} chunks of the week of {Week:yyyy-MM-dd} into one chunk (#11750, #11751)", KindOf(group), group.View, group.Chunks.Count, group.Start);
            return MergeOutcome.Merged;
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.LockNotAvailable)
        {
            logger?.LogInformation(
                "{Kind} {View}: the week of {Week:yyyy-MM-dd} is held by another session, so its chunks stay as they are and the next pass retries it (#11750, #11751)", KindOf(group), group.View, group.Start);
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
                "{Kind} {View}: the merge of the week of {Week:yyyy-MM-dd} failed, so its chunks stay as they are and the next pass retries it: {Message}", KindOf(group), group.View, group.Start, ex.Message);
            return MergeOutcome.Failed;
        }
    }

    private static string KindOf(MergeGroup group) => group.IsEventTable ? "Raw event table" : "Daily rollup";
}
