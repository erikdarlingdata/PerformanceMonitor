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

namespace PerformanceMonitor.Darling.Service.ChangeWatch;

/// <summary>
/// #10253: one restart of a SQL Server instance, read from its <c>server_properties</c> snapshots. A restart is a snapshot whose
/// <c>sqlserver_start_time</c> differs from the previous snapshot's. A resize that came with it (memory or cores moved between the same two snapshots) is
/// part of the one restart, not a change of its own.
/// </summary>
/// <param name="DatedUtc">When the change is dated: the start time when it falls after the previous snapshot and no later than this one, else the capture that first showed it (an instance that had been up longer than the previous snapshot, such as the other node of a failover).</param>
/// <param name="StartUtc">The instance's start time as UTC.</param>
/// <param name="SeenUtc">The capture time of the first snapshot that showed the new start time.</param>
internal sealed record ChangeWatchRestart(
    DateTime DatedUtc, DateTime StartUtc, DateTime SeenUtc, long? MemoryBeforeMb, long? MemoryAfterMb, int? CoresBefore, int? CoresAfter)
{
    /// <summary>Stable per restart, so a later pass that reads the same snapshots records it once.</summary>
    public string Key => ChangeWatchRestarts.Kind + ":" + ChangeWatchPass.Stamp(DatedUtc);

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
            var resized = new List<string>();
            if (MemoryBeforeMb is { } memoryBefore && MemoryAfterMb is { } memoryAfter && memoryBefore != memoryAfter)
            {
                resized.Add($"memory {memoryBefore.ToString(CultureInfo.InvariantCulture)} MB to {memoryAfter.ToString(CultureInfo.InvariantCulture)} MB");
            }

            if (CoresBefore is { } coresBefore && CoresAfter is { } coresAfter && coresBefore != coresAfter)
            {
                resized.Add($"cores {coresBefore.ToString(CultureInfo.InvariantCulture)} to {coresAfter.ToString(CultureInfo.InvariantCulture)}");
            }

            if (resized.Count > 0)
            {
                text.Append(" and was resized: ").Append(string.Join(", ", resized));
            }

            return text.ToString();
        }
    }

    /// <summary>The time as the change texts spell it, to the minute.</summary>
    internal static string Minute(DateTime time) => time.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture);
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

    /* $1 server_id, $2 the baseline bound and $3 the upper bound, both naive UTC. The read starts at the newest snapshot at or before $2, so the first
       snapshot after it has a previous one to differ from, and a snapshot without a start time is left out (nothing to compare). sqlserver_start_time is the
       server's own wall clock, so each row carries the offset and the zone of its own capture. */
    private const string SnapshotsSql = @"
SELECT collection_time, sqlserver_start_time, physical_memory_mb, cpu_count, utc_offset_minutes, time_zone_id
FROM server_properties
WHERE server_id = $1 AND sqlserver_start_time IS NOT NULL AND collection_time <= $3
  AND collection_time >= coalesce((SELECT max(b.collection_time) FROM server_properties AS b
                                   WHERE b.server_id = $1 AND b.sqlserver_start_time IS NOT NULL AND b.collection_time <= $2), '-infinity'::timestamp)
ORDER BY collection_time";

    /// <summary>One <c>server_properties</c> snapshot that holds a start time.</summary>
    internal sealed record Snapshot(
        DateTime CollectionTime, DateTime StartLocal, long? PhysicalMemoryMb, int? CpuCount, int? UtcOffsetMinutes, string? TimeZoneId);

    /// <summary>
    /// The restarts between consecutive <paramref name="snapshots"/>, oldest first: each snapshot whose start time differs from the one before it. The start time
    /// is turned into UTC through the clock of the snapshot that showed it. It dates the restart when it falls after the previous snapshot (the old instance was
    /// alive then) and no later than this one; any other start time is dated at this snapshot's capture.
    /// </summary>
    internal static List<ChangeWatchRestart> Diff(IReadOnlyList<Snapshot> snapshots)
    {
        ArgumentNullException.ThrowIfNull(snapshots);
        var restarts = new List<ChangeWatchRestart>();
        Snapshot? previous = null;
        foreach (var current in snapshots.OrderBy(s => s.CollectionTime))
        {
            if (previous is not null && current.StartLocal != previous.StartLocal)
            {
                var start = ServerClock.Resolve(current.TimeZoneId, current.UtcOffsetMinutes).ToUtc(current.StartLocal);
                var dated = start > previous.CollectionTime && start <= current.CollectionTime ? start : current.CollectionTime;
                restarts.Add(new ChangeWatchRestart(dated, start, current.CollectionTime, previous.PhysicalMemoryMb, current.PhysicalMemoryMb, previous.CpuCount, current.CpuCount));
            }

            previous = current;
        }

        return restarts;
    }

    /// <summary>
    /// The restarts the snapshots captured up to <paramref name="upTo"/> show, found by reading from the snapshot at or before <paramref name="after"/>: a restart
    /// whose first snapshot is after <paramref name="after"/>. The caller filters by <see cref="ChangeWatchRestart.SeenUtc"/> or by <see cref="ChangeWatchRestart.DatedUtc"/>.
    /// A server with no snapshot that holds a start time has none.
    /// </summary>
    internal static async Task<List<ChangeWatchRestart>> ReadAsync(
        NpgsqlDataSource source, int serverId, DateTime after, DateTime upTo, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(source);
        await using var command = source.CreateCommand(SnapshotsSql);
        return await ReadAsync(command, serverId, after, upTo, commandTimeoutSeconds, cancellationToken);
    }

    /// <summary>The same read on an open connection, for a caller that holds one under its own session name.</summary>
    internal static async Task<List<ChangeWatchRestart>> ReadAsync(
        NpgsqlConnection connection, int serverId, DateTime after, DateTime upTo, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        await using var command = new NpgsqlCommand(SnapshotsSql, connection);
        return await ReadAsync(command, serverId, after, upTo, commandTimeoutSeconds, cancellationToken);
    }

    private static async Task<List<ChangeWatchRestart>> ReadAsync(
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

        return Diff(snapshots);
    }
}
