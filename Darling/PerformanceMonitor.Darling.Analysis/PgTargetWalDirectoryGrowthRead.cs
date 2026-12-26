/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// #12097: the decision behind <see cref="PgTargetFactKeys.WalDirectoryGrowth"/>. It takes the oldest and newest <c>pg_disk_usage</c> row of
/// the window, the rows <c>get_pg_disk_usage</c> measures <c>disk.wal.growth_bytes</c> between. It fires when the directory grew by
/// <see cref="PgTargetAdvice.WalGrowthMinBytes"/> and <see cref="PgTargetAdvice.WalGrowthMinFraction"/> of its start. A snapshot the role
/// could not read (no <c>pg_ls_waldir()</c> grant) has no size and never fires.
/// </summary>
public static class PgTargetWalDirectoryGrowthFinding
{
    /// <summary>The hours of stored snapshots read, the same as the read's default <c>hours_back</c>.</summary>
    public const int WindowHours = 24;

    /// <summary>The two snapshots a growth is measured between, and the growth.</summary>
    public sealed record Decision(DarlingPgDiskUsageReader.PgDiskUsageRow Oldest, DarlingPgDiskUsageReader.PgDiskUsageRow Newest, long GrowthBytes);

    /// <summary><paramref name="rows"/> are the reader's rows, oldest first. Null unless the directory grew past both bars between the first and the last,
    /// and null while the newest size is within <paramref name="walKeepBytes"/> (<c>wal_keep_size</c>) plus <paramref name="maxWalBytes"/>
    /// (<c>max_wal_size</c>), each null when unknown: the server keeps the first on purpose, and WAL since the last checkpoint sits on top of it.</summary>
    public static Decision? Decide(IReadOnlyList<DarlingPgDiskUsageReader.PgDiskUsageRow> rows, long? walKeepBytes = null, long? maxWalBytes = null)
    {
        ArgumentNullException.ThrowIfNull(rows);
        if (rows.Count < 2)
            return null;

        var oldest = rows[0];
        var newest = rows[^1];
        if (oldest.WalReadable != true || newest.WalReadable != true || oldest.WalDirBytes is not long before || newest.WalDirBytes is not long after)
            return null;

        if (after <= (walKeepBytes ?? 0) + (maxWalBytes ?? 0))
            return null;

        var growth = after - before;
        if (growth < PgTargetAdvice.WalGrowthMinBytes || growth < before * PgTargetAdvice.WalGrowthMinFraction)
            return null;

        return new Decision(oldest, newest, growth);
    }

    /// <summary>The fact for <paramref name="decision"/>: Value is the growth in bytes, the sizes, the span and the archiver's backlog ride in the metadata.</summary>
    public static Fact ToFact(Decision decision, int serverId, long? walKeepBytes = null)
    {
        ArgumentNullException.ThrowIfNull(decision);

        var fact = new Fact
        {
            Source = PgTargetSources.ConfigSource,
            Key = PgTargetFactKeys.WalDirectoryGrowth,
            Value = decision.GrowthBytes,
            ServerId = serverId,
        };
        fact.Metadata[PgTargetAdvice.WalFirstBytesKey] = decision.Oldest.WalDirBytes ?? 0;
        fact.Metadata[PgTargetAdvice.WalLatestBytesKey] = decision.Newest.WalDirBytes ?? 0;
        fact.Metadata[PgTargetAdvice.WalSpanHoursKey] = Math.Round((decision.Newest.CapturedAt - decision.Oldest.CapturedAt).TotalHours, 1);
        if (walKeepBytes > 0)
            fact.Metadata[PgTargetAdvice.WalKeepBytesKey] = walKeepBytes.Value;
        var archiving = DarlingPgDiskUsageReader.ArchivingOn(decision.Newest.ArchiveMode);
        fact.Metadata[PgTargetAdvice.WalArchivingKey] = archiving ? 1 : 0;
        if (archiving && decision.Newest.ArchiveStatusReadable == true && decision.Newest.ArchiveReadyFiles is long ready)
            fact.Metadata[PgTargetAdvice.WalArchiveReadyFilesKey] = ready;
        /* #12190: the newest base backup file seen (unix seconds, a lower bound), for the advice to state beside the archiver. Absent when none was seen or the role could not list pg_wal:
           the absence is never stated as "no backup". Information only: it moves no severity. */
        var backup = PgBaseBackupSeen.Read(decision.Newest.Tablespaces);
        if (backup.Kind == PgBaseBackupSeen.Kind.Seen && backup.ModifiedUtc is { } seen)
            fact.Metadata[PgTargetAdvice.WalBaseBackupSeenKey] = new DateTimeOffset(DateTime.SpecifyKind(seen, DateTimeKind.Utc)).ToUnixTimeSeconds();
        return fact;
    }
}

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// #12097: <c>PG_WAL_DIRECTORY_GROWTH</c>. Reads the <c>pg_disk_usage</c> snapshots of the last
    /// <see cref="PgTargetWalDirectoryGrowthFinding.WindowHours"/> hours through <see cref="DarlingPgDiskUsageReader"/> and emits
    /// one fact when the directory grew past the bars and past <c>wal_keep_size</c> plus <c>max_wal_size</c>. No snapshot emits nothing.
    /// </summary>
    private async Task ReadWalDirectoryGrowthFactAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            var end = context.TimeRangeEnd;
            var rows = await DarlingPgDiskUsageReader.ReadAsync(
                _postgres, context.ServerId, end.AddHours(-PgTargetWalDirectoryGrowthFinding.WindowHours), end, context.CancellationToken);

            if (PgTargetWalDirectoryGrowthFinding.Decide(rows) is null)
                return;

            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);
            var (settings, _) = await ReadWalSettingsAsync(context, connection);
            var walKeepBytes = settings.TryGetValue("wal_keep_size", out var keep) ? PgSettingValue.ToBytes(keep.Setting, keep.Unit) : null;
            var maxWalBytes = settings.TryGetValue("max_wal_size", out var maxWal) ? PgSettingValue.ToBytes(maxWal.Setting, maxWal.Unit) : null;
            if (PgTargetWalDirectoryGrowthFinding.Decide(rows, walKeepBytes, maxWalBytes) is { } decision)
                facts.Add(PgTargetWalDirectoryGrowthFinding.ToFact(decision, context.ServerId, walKeepBytes));
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }
}
