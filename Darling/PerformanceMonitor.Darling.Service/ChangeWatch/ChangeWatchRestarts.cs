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
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service.ChangeWatch;

/// <summary>
/// #10253: one restart of a SQL Server instance, read from its <c>server_properties</c> snapshots. A restart is a snapshot whose
/// <c>sqlserver_start_time</c> is later than every start time the snapshots before it held (<see cref="ChangeWatchRestarts.Diff"/>). A resize that came with it
/// (memory or cores moved between the same two snapshots) is part of the one restart, not a change of its own.
/// </summary>
/// <param name="DatedUtc">When the change is dated: the start time when it falls after the previous snapshot and no later than this one, else the capture that first showed it (the instance restarted while another node of the target answered the snapshots before it).</param>
/// <param name="StartUtc">The instance's start time as UTC.</param>
/// <param name="SeenUtc">The capture time of the first snapshot that showed the new start time.</param>
internal sealed record ChangeWatchRestart(
    DateTime DatedUtc, DateTime StartUtc, DateTime SeenUtc, long? MemoryBeforeMb, long? MemoryAfterMb, int? CoresBefore, int? CoresAfter)
{
    /// <summary>
    /// Stable per restart, so a later pass that reads the same snapshots records it once. It is the start time, not the date. A later read that starts from a
    /// different baseline snapshot of a target whose answering node alternates finds no restart for that start time at all: the read holds the snapshot with the
    /// newest start time before its baseline, so the start time is not past the high-water mark however it wobbles between reads.
    /// </summary>
    public string Key => ChangeWatchRestarts.Kind + ":" + ChangeWatchPass.Stamp(StartUtc);

    /// <summary>What moved with the restart in words, or null when neither memory nor cores did (a plain restart).</summary>
    public string? Resized => ResizeText(MemoryBeforeMb, MemoryAfterMb, CoresBefore, CoresAfter);

    /// <summary>One line in words, naming the resize when memory or cores moved with the restart.</summary>
    public string Description
    {
        get
        {
            var text = new StringBuilder("SQL Server restarted (instance start time ").Append(Minute(StartUtc)).Append(" UTC");
            if (DatedUtc != StartUtc)
            {
                text.Append(", first seen at ").Append(Minute(SeenUtc)).Append(" UTC");
            }

            text.Append(')');
            if (ResizeText(MemoryBeforeMb, MemoryAfterMb, CoresBefore, CoresAfter) is { } resized)
            {
                text.Append(" and was resized: ").Append(resized);
            }

            return text.ToString();
        }
    }

    /// <summary>The time as the change texts spell it, to the minute.</summary>
    internal static string Minute(DateTime time) => time.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture);

    /// <summary>
    /// The share of the earlier memory figure, in percent, a move must reach to be a resize. <c>physical_memory_mb</c> is the OS-visible physical memory
    /// (<c>sys.dm_os_sys_info.physical_memory_kb</c> rounded to MB), which a guest whose hypervisor balloons or adjusts memory moves by a few MB at runtime with
    /// no resize. A hot add or a new instance size moves it by far more. The core count is not a tolerance case: any change in it is a resize.
    /// </summary>
    internal const long ResizeMemoryPercent = 1;

    /// <summary>Whether memory moved far enough between two snapshots to be a resize: by at least <see cref="ResizeMemoryPercent"/> of the earlier figure.</summary>
    internal static bool MemoryResized(long memoryBeforeMb, long memoryAfterMb) =>
        memoryBeforeMb != memoryAfterMb && Math.Abs(memoryAfterMb - memoryBeforeMb) * 100 >= Math.Abs(memoryBeforeMb) * ResizeMemoryPercent;

    /// <summary>What moved between two snapshots in words (<c>memory 65536 MB to 131072 MB, cores 8 to 16</c>), or null when neither memory nor cores moved (memory under <see cref="ResizeMemoryPercent"/> does not count).</summary>
    internal static string? ResizeText(long? memoryBeforeMb, long? memoryAfterMb, int? coresBefore, int? coresAfter)
    {
        var resized = new List<string>();
        if (memoryBeforeMb is { } memoryBefore && memoryAfterMb is { } memoryAfter && MemoryResized(memoryBefore, memoryAfter))
        {
            resized.Add($"memory {memoryBefore.ToString(CultureInfo.InvariantCulture)} MB to {memoryAfter.ToString(CultureInfo.InvariantCulture)} MB");
        }

        if (coresBefore is { } before && coresAfter is { } after && before != after)
        {
            resized.Add($"cores {before.ToString(CultureInfo.InvariantCulture)} to {after.ToString(CultureInfo.InvariantCulture)}");
        }

        return resized.Count > 0 ? string.Join(", ", resized) : null;
    }
}

/// <summary>
/// #10253: memory or cores moved between two <c>server_properties</c> snapshots that hold the SAME start time, a resize with no restart (a hot add). It is one
/// change of its own, dated at the capture that first showed it (nothing says when between the two captures it happened), and a watch that holds only it
/// records and measures and opens no request. A resize that came with a restart is never this: it is named in the restart's text.
/// </summary>
/// <param name="SeenUtc">The capture time of the first snapshot that showed the new memory or cores.</param>
internal sealed record ChangeWatchResize(DateTime SeenUtc, long? MemoryBeforeMb, long? MemoryAfterMb, int? CoresBefore, int? CoresAfter)
{
    /// <summary>Stable per resize, so a later pass that reads the same snapshots records it once.</summary>
    public string Key => ChangeWatchRestarts.ResizeKind + ":" + ChangeWatchPass.Stamp(SeenUtc);

    /// <summary>One line in words, naming what moved.</summary>
    public string Description =>
        $"SQL Server was resized without a restart (first seen at {ChangeWatchRestart.Minute(SeenUtc)} UTC): "
        + ChangeWatchRestart.ResizeText(MemoryBeforeMb, MemoryAfterMb, CoresBefore, CoresAfter);
}

/// <summary>
/// #10253: reads the restarts of a SQL Server target from the <c>server_properties</c> snapshots, for Change Watch only. The collector writes one snapshot on
/// connect and one more when a collector run sees the instance's start time move (#10166), so two snapshots with different start times bracket a restart. A
/// restart is its own change kind, and a watch whose compared windows hold one does not compare across it (<see cref="ChangeWatchEvaluator"/>).
/// </summary>
internal static class ChangeWatchRestarts
{
    /// <summary>The change kind a restart is recorded under.</summary>
    public const string Kind = "restart";

    /// <summary>The change kind a resize with no restart (memory or cores moved, the start time did not) is recorded under.</summary>
    public const string ResizeKind = "resize";

    /// <summary>A kind that records the instance itself changing (a restart or a resize), which opens no request alone.</summary>
    internal static bool IsInstanceEvent(string kind) => kind is Kind or ResizeKind;

    /// <summary>
    /// How far after its own capture a snapshot's start time may be (as UTC, through the clock of that snapshot) and still be read as a start. The SQL Server host and the
    /// service that stamps the capture keep two clocks, so a start seconds ahead of the capture is skew; a start further ahead than this is a wrong clock, and every read of
    /// the snapshots leaves that snapshot out (<see cref="StartsAfterCapture"/>, <see cref="PlausibleStartSql"/>).
    /// </summary>
    internal static readonly TimeSpan FutureStartTolerance = TimeSpan.FromMinutes(5);

    /// <summary>
    /// The one rule that leaves out a snapshot from a wrong clock, as a SQL condition over the <c>server_properties</c> row named <paramref name="alias"/>: its start time,
    /// taken to UTC through the offset of its own capture, is no later than the capture by more than <see cref="FutureStartTolerance"/>. The SQL reads use it to choose the
    /// baseline, the high-water seed and the newest snapshot among rows that pass it, and <see cref="StartsAfterCapture"/> is the same rule through the snapshot's zone, which
    /// <see cref="Diff"/> and <see cref="DiffResizes"/> keep as the exact check. The two differ only for a start within an hour of a clock change, because the SQL turns the start
    /// into UTC through the offset the capture was taken at: after a fall-back, the start of an instance that began before the change reads one offset step (an hour) late. A
    /// restart whose first capture lands within about 55 minutes after it (an hour less <see cref="FutureStartTolerance"/>) therefore reads as ahead of its capture and is left
    /// out of the SQL read until a later capture of the snapshot (the daily recapture), where the start is no longer ahead of it. The start-time check of a watch reads such a
    /// snapshot as a move with no snapshot (<see cref="ChangeWatchEvaluator.CheckStartTimeAfterWindowAsync"/>), so a watch whose window it follows waits and is not compared
    /// across that restart.
    /// </summary>
    internal static string PlausibleStartSql(string alias) =>
        alias + ".sqlserver_start_time - make_interval(mins => coalesce(" + alias + ".utc_offset_minutes, 0)) <= " + alias + ".collection_time + make_interval(secs => "
        + ((int)FutureStartTolerance.TotalSeconds).ToString(CultureInfo.InvariantCulture) + ")";

    /* $1 server_id, $2 the baseline bound and $3 the upper bound, both naive UTC. The read starts at the newest snapshot at or before $2, so the first
       snapshot after it has a previous one to differ from, and a snapshot without a start time is left out (nothing to compare). It also holds the snapshot at
       or before $2 with the newest start time (the latest of them), so the high-water mark of Diff is the history's and not the read's: a read that begins on
       the older node of an alternating target does not meet the newer node's start time as new. A snapshot from a wrong clock (PlausibleStartSql) is none of these:
       it is never the baseline, never the seed and never read, so it cannot hide the restart after it. sqlserver_start_time is the server's own wall clock, so each
       row carries the offset and the zone of its own capture. */
    private static readonly string SnapshotsSql = @"
SELECT p.collection_time, p.sqlserver_start_time, p.physical_memory_mb, p.cpu_count, p.utc_offset_minutes, p.time_zone_id
FROM server_properties AS p
WHERE p.server_id = $1 AND p.sqlserver_start_time IS NOT NULL AND p.collection_time <= $3 AND " + PlausibleStartSql("p") + @"
  AND (p.collection_time >= coalesce((SELECT max(b.collection_time) FROM server_properties AS b
                                      WHERE b.server_id = $1 AND b.sqlserver_start_time IS NOT NULL AND b.collection_time <= $2 AND " + PlausibleStartSql("b") + @"), '-infinity'::timestamp)
       OR p.collection_time = (SELECT h.collection_time FROM server_properties AS h
                               WHERE h.server_id = $1 AND h.sqlserver_start_time IS NOT NULL AND h.collection_time <= $2 AND " + PlausibleStartSql("h") + @"
                               ORDER BY h.sqlserver_start_time DESC, h.collection_time DESC LIMIT 1))
ORDER BY p.collection_time";

    /// <summary>One <c>server_properties</c> snapshot that holds a start time.</summary>
    internal sealed record Snapshot(
        DateTime CollectionTime, DateTime StartLocal, long? PhysicalMemoryMb, int? CpuCount, int? UtcOffsetMinutes, string? TimeZoneId);

    /// <summary>
    /// Whether two snapshots show the same instance: their start times are within <see cref="ObjectUsageWindow.StartTimeTolerance"/> of each other. The server
    /// computes <c>sqlserver_start_time</c> from its tick counter, so it wobbles by a fraction of a second between reads of the same instance, and a start time
    /// that only wobbles is the same start (the object usage stepper reads it the same way).
    /// </summary>
    internal static bool SameInstance(Snapshot previous, Snapshot current) =>
        (current.StartLocal - previous.StartLocal).Duration() <= ObjectUsageWindow.StartTimeTolerance;

    /// <summary>The start time of a snapshot as UTC, through the clock that snapshot was captured on (its zone, else its offset).</summary>
    internal static DateTime StartUtc(Snapshot snapshot) =>
        ServerClock.Resolve(snapshot.TimeZoneId, snapshot.UtcOffsetMinutes).ToUtc(snapshot.StartLocal);

    /// <summary>
    /// Whether the snapshot's start time is later than its own capture by more than <see cref="FutureStartTolerance"/> (as UTC, through the clock of that snapshot): an
    /// instance cannot have started after the capture that shows it, so the start time comes from a wrong clock. <see cref="Diff"/> and <see cref="DiffResizes"/> leave
    /// such a snapshot out, and <see cref="PlausibleStartSql"/> is the same rule in the SQL reads, through the offset of the capture instead of its zone (it differs from this
    /// exact check only for a start within an hour of a clock change, as that documentation says).
    /// </summary>
    internal static bool StartsAfterCapture(Snapshot snapshot) => StartUtc(snapshot) - snapshot.CollectionTime > FutureStartTolerance;

    /// <summary>
    /// The restarts between consecutive <paramref name="snapshots"/>, oldest first: each snapshot whose start time is later than the newest start time any
    /// earlier snapshot of the read held (by more than <see cref="ObjectUsageWindow.StartTimeTolerance"/>). A restart always starts a new instance after every
    /// earlier one began, so a start time that is not past that high-water mark is an instance already seen: the other node of a target whose listener answers from
    /// either replica, and a change of answering node is not a restart of either node. The alternation A, B, A, B therefore records one restart at most (the first
    /// B), and a real restart of either node, whose start time is past the mark, is still recorded. <c>server_properties</c> does not record which node answered,
    /// so the mark is the one fact the snapshots hold. The decision is made on the start time as the server wrote it (its own wall clock, as
    /// <see cref="SameInstance"/> compares), never on the UTC of it: a clock change moves the UTC of one unchanged local start by the offset step between the two
    /// captures, and that is no restart. The start time is turned into UTC (through the clock of the snapshot that showed it) only to date the restart: at the start
    /// when it falls after the previous snapshot (the old instance was alive then) and no later than this one, otherwise at this snapshot's capture. A snapshot whose
    /// start time is later than its own capture by more than <see cref="FutureStartTolerance"/> shows a wrong clock and is left out: it is no restart and it does not
    /// raise the mark.
    /// </summary>
    internal static List<ChangeWatchRestart> Diff(IReadOnlyList<Snapshot> snapshots)
    {
        ArgumentNullException.ThrowIfNull(snapshots);
        var restarts = new List<ChangeWatchRestart>();
        Snapshot? previous = null;
        DateTime? newestStartLocal = null;
        foreach (var current in snapshots.OrderBy(s => s.CollectionTime))
        {
            if (StartsAfterCapture(current))
            {
                /* An instance cannot have started after the capture that shows it: this start time comes from a wrong clock. It is left out of the restarts and out of
                   the high-water mark, which it would otherwise raise past every later real restart until the wrong clock's time came. */
                continue;
            }

            var start = StartUtc(current);
            if (previous is not null && newestStartLocal is { } newest && current.StartLocal - newest > ObjectUsageWindow.StartTimeTolerance)
            {
                var dated = start > previous.CollectionTime && start <= current.CollectionTime ? start : current.CollectionTime;
                restarts.Add(new ChangeWatchRestart(dated, start, current.CollectionTime, previous.PhysicalMemoryMb, current.PhysicalMemoryMb, previous.CpuCount, current.CpuCount));
            }

            if (newestStartLocal is not { } seen || current.StartLocal > seen)
            {
                newestStartLocal = current.StartLocal;
            }

            previous = current;
        }

        return restarts;
    }

    /// <summary>
    /// The resizes between consecutive <paramref name="snapshots"/> that held the SAME start time, oldest first: memory or cores moved and the instance did not
    /// restart (a hot add). Each is dated at the capture that first showed it. A pair whose start time differs is a restart (<see cref="Diff"/>), which names the
    /// resize in its own text, so a resize is never recorded beside the restart that came with it, and a resize followed by a restart is two changes.
    /// </summary>
    internal static List<ChangeWatchResize> DiffResizes(IReadOnlyList<Snapshot> snapshots)
    {
        ArgumentNullException.ThrowIfNull(snapshots);
        var resizes = new List<ChangeWatchResize>();
        Snapshot? previous = null;
        foreach (var current in snapshots.OrderBy(s => s.CollectionTime))
        {
            if (StartsAfterCapture(current))
            {
                /* The same rule as Diff: a snapshot from a wrong clock is neither end of a pair, so a resize across it is the pair of the snapshots on each side. */
                continue;
            }

            if (previous is not null && SameInstance(previous, current)
                && ChangeWatchRestart.ResizeText(previous.PhysicalMemoryMb, current.PhysicalMemoryMb, previous.CpuCount, current.CpuCount) is not null)
            {
                resizes.Add(new ChangeWatchResize(current.CollectionTime, previous.PhysicalMemoryMb, current.PhysicalMemoryMb, previous.CpuCount, current.CpuCount));
            }

            previous = current;
        }

        return resizes;
    }

    /// <summary>
    /// The restarts the snapshots captured up to <paramref name="upTo"/> show, found by reading from the snapshot at or before <paramref name="after"/> and the
    /// snapshot with the newest start time at or before it (<see cref="SnapshotsSql"/>): a restart whose first snapshot is after <paramref name="after"/>, whichever
    /// snapshot the read began on, with one key for one restart whatever the wobble of its start time between reads. The caller filters by
    /// <see cref="ChangeWatchRestart.SeenUtc"/> or by <see cref="ChangeWatchRestart.DatedUtc"/>. A server with no snapshot that holds a start time has none.
    /// </summary>
    internal static async Task<List<ChangeWatchRestart>> ReadAsync(
        NpgsqlDataSource source, int serverId, DateTime after, DateTime upTo, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(source);
        await using var command = source.CreateCommand(SnapshotsSql);
        return Diff(await ReadSnapshotsAsync(command, serverId, after, upTo, commandTimeoutSeconds, cancellationToken));
    }

    /// <summary>The same read on an open connection, for a caller that holds one under its own session name.</summary>
    internal static async Task<List<ChangeWatchRestart>> ReadAsync(
        NpgsqlConnection connection, int serverId, DateTime after, DateTime upTo, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        return Diff(await ReadSnapshotsAsync(connection, serverId, after, upTo, commandTimeoutSeconds, cancellationToken));
    }

    /// <summary>The snapshots <see cref="SnapshotsSql"/> returns on an open connection, oldest first, before <see cref="Diff"/> reads them.</summary>
    internal static async Task<List<Snapshot>> ReadSnapshotsAsync(
        NpgsqlConnection connection, int serverId, DateTime after, DateTime upTo, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        await using var command = new NpgsqlCommand(SnapshotsSql, connection);
        return await ReadSnapshotsAsync(command, serverId, after, upTo, commandTimeoutSeconds, cancellationToken);
    }

    /// <summary>The restarts and the resizes with no restart that the snapshots in the same range show, from one read.</summary>
    internal static async Task<(List<ChangeWatchRestart> Restarts, List<ChangeWatchResize> Resizes)> ReadBothAsync(
        NpgsqlDataSource source, int serverId, DateTime after, DateTime upTo, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(source);
        await using var command = source.CreateCommand(SnapshotsSql);
        var snapshots = await ReadSnapshotsAsync(command, serverId, after, upTo, commandTimeoutSeconds, cancellationToken);
        return (Diff(snapshots), DiffResizes(snapshots));
    }

    /// <summary>The same read as <see cref="ReadBothAsync(NpgsqlDataSource, int, DateTime, DateTime, int, CancellationToken)"/> on an open connection, for a caller that holds one under its own session name.</summary>
    internal static async Task<(List<ChangeWatchRestart> Restarts, List<ChangeWatchResize> Resizes)> ReadBothAsync(
        NpgsqlConnection connection, int serverId, DateTime after, DateTime upTo, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var snapshots = await ReadSnapshotsAsync(connection, serverId, after, upTo, commandTimeoutSeconds, cancellationToken);
        return (Diff(snapshots), DiffResizes(snapshots));
    }

    /// <summary>Whether the server has any <c>server_properties</c> snapshot that holds a start time.</summary>
    internal static async Task<bool> HasSnapshotsAsync(NpgsqlDataSource source, int serverId, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(source);
        await using var command = source.CreateCommand("SELECT EXISTS (SELECT 1 FROM server_properties WHERE server_id = $1 AND sqlserver_start_time IS NOT NULL)");
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter { Value = serverId });
        return (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    private static async Task<List<Snapshot>> ReadSnapshotsAsync(
        NpgsqlCommand command, int serverId, DateTime after, DateTime upTo, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var snapshots = new List<Snapshot>();
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter { Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(after, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(upTo, DateTimeKind.Unspecified) });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            snapshots.Add(new Snapshot(
                reader.GetDateTime(0), reader.GetDateTime(1),
                reader.IsDBNull(2) ? null : Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture),
                reader.IsDBNull(3) ? null : Convert.ToInt32(reader.GetValue(3), CultureInfo.InvariantCulture),
                reader.IsDBNull(4) ? null : reader.GetInt32(4),
                reader.IsDBNull(5) ? null : reader.GetString(5)));
        }

        return snapshots;
    }
}
