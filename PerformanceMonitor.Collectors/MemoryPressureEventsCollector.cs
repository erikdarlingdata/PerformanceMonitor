/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Memory pressure notifications from RING_BUFFER_RESOURCE_MONITOR (the sp_pressuredetector source):
/// IndicatorsProcess/IndicatorsSystem (0-1 normal, 2 medium, 3+ severe) plus the notification type. Not applicable to
/// Azure SQL DB (sys.dm_os_ring_buffers is not exposed). The computed sample_time cannot be filtered server-side, so
/// ReadAsync skips rows by the watermark and by the raw ring buffer timestamp it remembers per server (#7441).
/// </summary>
public sealed class MemoryPressureEventsCollector : CollectorDefinitionBase<MemoryPressureEventsCollector.Row>
{
    public static MemoryPressureEventsCollector Instance { get; } = new();

    private MemoryPressureEventsCollector()
    {
    }

    /// <summary>
    /// <c>NodeId</c> is the memory node the record came from (<c>/Record/ResourceMonitor/NodeId</c>, #7691). A server with
    /// several memory nodes writes one record per node for the same event, so two rows at one <c>sample_time</c> are two nodes,
    /// not a double insert. NULL when the record carries no node.
    /// </summary>
    public readonly record struct Row(DateTime SampleTime, string MemoryNotification, int IndicatorsProcess, int IndicatorsSystem, int? NodeId = null);

    private const string QueryText = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

DECLARE
    @ms_ticks bigint,
    @start_time datetime,
    /* SYSUTCDATETIME(), not SYSDATETIME(): @now is the base for a STORED sample_time, and both readers of
       memory_pressure_events.sample_time treat it as naive UTC -- Darling passes it to
       ViewerTimeHelper.ForDisplay, which takes naive-UTC input, and Lite windows it with the UTC-based
       GetTimeRange and adds UtcOffsetMinutes when plotting. A local clock here therefore put the whole
       memory-pressure series one UTC offset away from every other lane: measured at exactly 4h behind the
       collection_time written by the same collector run, on 42 of 42 us-east-2 servers, with the collector
       reporting SUCCESS throughout (#2932).

       Not the same answer as CpuUtilizationCollector, which shares this ring-buffer arithmetic and
       deliberately KEEPS SYSDATETIME(): its sample_time is documented as the monitored server's local wall
       clock and #1262 de-skews it in SQL per collection batch, so UTC there would break that correction and
       Lite's server-local window. The frame is a property of each column's readers, not of the store, and
       CollectorTimestampFrameTests pins both directions. */
    @now datetime2(7) = SYSUTCDATETIME();

SELECT /* PerformanceMonitorLite */
    @ms_ticks = dosi.ms_ticks,
    @start_time = dosi.sqlserver_start_time
FROM sys.dm_os_sys_info AS dosi;

SELECT /* PerformanceMonitorLite */
    /* MILLISECOND, not SECOND-truncated -- see CpuUtilizationCollector's identical fix (#2749) for the
       full explanation: dividing by 1000 before DATEADD(SECOND, ...) discards the sub-second remainder,
       which differs on every poll, so re-reading the same ring-buffer entry on a later cycle recomputes a
       slightly different sample_time and the client-side watermark dedup below can treat it as new.
       Split into SECOND + MILLISECOND-remainder DATEADD calls -- see CpuUtilizationCollector's identical
       fix (#2755) for the full explanation: a single DATEADD(MILLISECOND, ...) overflows once the offset
       exceeds int range (~24.8 days of ms), which this collector's wider ring-buffer retention window hit
       in production within minutes of the single-step version shipping. */
    sample_time = DATEADD(
        MILLISECOND, -((@ms_ticks - t.timestamp) % 1000),
        DATEADD(SECOND, -((@ms_ticks - t.timestamp) / 1000), @now)),
    memory_notification = t.record.value('(/Record/ResourceMonitor/Notification)[1]', 'nvarchar(100)'),
    memory_indicators_process = t.record.value('(/Record/ResourceMonitor/IndicatorsProcess)[1]', 'integer'),
    memory_indicators_system = t.record.value('(/Record/ResourceMonitor/IndicatorsSystem)[1]', 'integer'),
    /* The raw ring buffer timestamp (ms since the server started). It does not move with the clocks that
       skew sample_time, so ReadAsync uses it as the record's identity (#7441). */
    ring_timestamp = t.timestamp,
    /* When this SQL Server instance started. It changes on a service restart and on a reboot, and does not
       change on a VM suspend or a clock step, so ReadAsync can tell a new raw timestamp series from a
       sample_time that merely moved (#7441). */
    start_time = @start_time,
    /* #7691: the memory node. A server with several memory nodes writes one record per node for the same event, which reads as a twin row
       without it. Last, so the positions above stay where ReadAsync reads them. */
    memory_node_id = t.record.value('(/Record/ResourceMonitor/NodeId)[1]', 'integer')
FROM
(
    SELECT
        dorb.timestamp,
        record = CONVERT(xml, dorb.record)
    FROM sys.dm_os_ring_buffers AS dorb
    WHERE dorb.ring_buffer_type = N'RING_BUFFER_RESOURCE_MONITOR'
) AS t
ORDER BY t.timestamp
OPTION(RECOMPILE);

/* The instance start time on its own: the ring buffer can be empty just after a restart (#13026). */
SELECT /* PerformanceMonitorLite */
    start_time = @start_time;";

    public override string Name => "memory_pressure_events";

    public override string TargetTable => "memory_pressure_events";

    public override string? WatermarkColumn => "sample_time";

    /// <summary>#4197 part b: lets the host cache this collector's server-scoped watermark in memory.</summary>
    public override Func<Row, DateTime?>? WatermarkValueAccessor => static row => row.SampleTime;

    /// <summary>Ring buffers are not exposed on Azure SQL DB — skip the cycle entirely.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) => !target.IsAzureSqlDb;

    public override bool RunsPerDatabase(CollectorTargetInfo target) => false;

    public override CollectorQuery BuildQuery(CollectorContext context) => new(QueryText);

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("sample_time", CollectorColumnType.Timestamp),
        new CollectorColumn("memory_notification", CollectorColumnType.Varchar),
        new CollectorColumn("memory_indicators_process", CollectorColumnType.Integer),
        new CollectorColumn("memory_indicators_system", CollectorColumnType.Integer),
        /* #7691: LAST, so a store that predates it comes up to shape with one ADD COLUMN (Darling's V250, Lite's v81). */
        new CollectorColumn("memory_node_id", CollectorColumnType.Integer),
    };

    /// <summary>
    /// #7441: how far the record the watermark holds may sit from its stored stamp on a cold start. <c>sample_time</c> is derived
    /// each poll from two clocks that drift apart, so a strict <c>&lt;= watermark</c> test re-stored the newest record forever, and
    /// a fixed tolerance only delays that, since a skipped row never moves the watermark.
    /// <para>Memory of the raw ring buffer <c>timestamp</c>, which does not drift, is the exact answer (<see cref="ReadMemory"/>,
    /// persisted per #8981 through <see cref="MemoryStateKey"/>). This bound only guesses the held row as the nearest by absolute
    /// gap, so at worst it is stored once more. It also stops the nearest row standing in for a held record aged out of the buffer.
    /// <see cref="CpuUtilizationCollector"/> keeps a fixed tolerance (#5644): its records arrive every minute.</para>
    /// </summary>
    internal static readonly TimeSpan HeldRecordMaxSkew = TimeSpan.FromMinutes(10);

    /// <summary>
    /// What the last read left for a server. A different <c>StartTime</c> (<c>sqlserver_start_time</c>) means a restart, so raw
    /// timestamps are a new series. A VM suspend or clock step moves <c>sample_time</c> only. Rows at or below <c>Confirmed</c> are
    /// skipped. <c>Pending</c> becomes <c>Confirmed</c> only when the watermark passes <c>PendingBasis</c>, since the host moves it
    /// only after a successful write and a failed write must find its rows again.
    /// </summary>
    private sealed record ReadMemory(DateTime StartTime, long? Confirmed, long? Pending, DateTime? PendingBasis);

    private readonly ConcurrentDictionary<int, ReadMemory> _memory = new();

    /// <summary>
    /// #8981: the per-server state this collector persists through the host (both hosts load and save
    /// <see cref="StateKeys"/> around the cycle). It holds <see cref="ReadMemory"/> so a service restart does not start the
    /// dedupe cold, where the guess spares only the one row nearest the watermark.
    /// </summary>
    internal const string MemoryStateKey = "memory_pressure_ring_position";

    /// <summary>The instance start time at the last run whose read and write both succeeded. <see cref="MemoryStateKey"/>
    /// moves when a write fails.</summary>
    internal const string StartTimeStateKey = "memory_pressure_instance_start";

    /// <summary>1 when SQL Server restarted since the last successful run, so the ring buffer started empty (#13026).</summary>
    public const string ServerRestartedMeasurement = "sql_server_restarted";

    public override IReadOnlyList<string> StateKeys { get; } = new[] { MemoryStateKey, StartTimeStateKey };

    /// <summary>Stages the start time, and <see cref="ServerRestartedMeasurement"/> when the stored one is known and differs.</summary>
    private static void StageInstanceStart(CollectorContext context, DateTime startTime)
    {
        var text = startTime.ToString("o", CultureInfo.InvariantCulture);
        context.State.TryGetValue(StartTimeStateKey, out var saved);
        if (string.Equals(saved, text, StringComparison.Ordinal))
        {
            return;
        }

        context.StagedItemState[StartTimeStateKey] = text;
        if (DateTime.TryParseExact(saved, "o", CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var prior)
            && (startTime - prior).Duration() > RingBufferLoss.RestartTolerance)
        {
            context.StagedItemMeasurements.Measure(ServerRestartedMeasurement, 1);
        }
    }

    private static string SerializeMemory(ReadMemory memory) => string.Join(
        "|",
        memory.StartTime.Ticks.ToString(CultureInfo.InvariantCulture),
        memory.Confirmed?.ToString(CultureInfo.InvariantCulture) ?? "",
        memory.Pending?.ToString(CultureInfo.InvariantCulture) ?? "",
        memory.PendingBasis?.Ticks.ToString(CultureInfo.InvariantCulture) ?? "");

    /// <summary>A value that does not parse is no state: the read takes the cold-start guess, as it did before the state existed.</summary>
    private static bool TryParseMemory(string? text, out ReadMemory memory)
    {
        memory = null!;
        var parts = text?.Split('|');
        if (parts is not { Length: 4 }
            || !long.TryParse(parts[0], NumberStyles.None, CultureInfo.InvariantCulture, out var startTicks)
            || startTicks < DateTime.MinValue.Ticks || startTicks > DateTime.MaxValue.Ticks
            || !TryParseOptional(parts[1], out var confirmed)
            || !TryParseOptional(parts[2], out var pending)
            || !TryParseOptional(parts[3], out var basisTicks)
            || (basisTicks is { } b && (b < DateTime.MinValue.Ticks || b > DateTime.MaxValue.Ticks)))
        {
            return false;
        }

        memory = new ReadMemory(new DateTime(startTicks), confirmed, pending, basisTicks is { } ticks ? new DateTime(ticks) : null);
        return true;
    }

    private static bool TryParseOptional(string text, out long? value)
    {
        value = null;
        if (text.Length == 0)
        {
            return true;
        }

        if (!long.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out var parsed))
        {
            return false;
        }

        value = parsed;
        return true;
    }

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var all = new List<(Row Row, bool NullStamp, long Raw)>();
        DateTime? readStart = null;

        while (await reader.ReadAsync(cancellationToken))
        {
            var nullStamp = reader.IsDBNull(0);
            all.Add((new Row(
                nullStamp ? DateTime.MinValue : reader.GetDateTime(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt32(2),
                reader.IsDBNull(3) ? 0 : reader.GetInt32(3),
                reader.IsDBNull(6) ? null : reader.GetInt32(6)), nullStamp, reader.IsDBNull(4) ? 0 : reader.GetInt64(4)));
            if (readStart is null && !reader.IsDBNull(5))
            {
                readStart = reader.GetDateTime(5);
            }
        }

        if (await reader.NextResultAsync(cancellationToken)
            && await reader.ReadAsync(cancellationToken)
            && !reader.IsDBNull(0))
        {
            StageInstanceStart(context, reader.GetDateTime(0));
        }

        var watermark = context.Watermark;
        _memory.TryGetValue(context.ServerId, out var memory);

        /* #8981: a service restart empties _memory. The host hands back what the earlier process left (the same
           memory, persisted after each cycle), so the first read after a restart skips by raw timestamp too. The
           Pending part is judged below exactly as in-process memory is: only a watermark that has moved past
           its basis confirms it. Absent or unreadable state leaves memory null and the guess below runs. */
        if (memory is null
            && context.State.TryGetValue(MemoryStateKey, out var savedMemory)
            && TryParseMemory(savedMemory, out var restored))
        {
            memory = restored;
        }

        /* The last read's rows count as stored only if the watermark has moved since: the host advances it after
           a successful write, so an unmoved watermark means the write failed (or nothing was handed over) and
           those rows have to come back. */
        if (memory?.Pending is { } pending)
        {
            var stored = watermark is { } w && (memory.PendingBasis is not { } basis || w > basis);
            memory = memory with
            {
                Confirmed = stored ? Math.Max(memory.Confirmed ?? long.MinValue, pending) : memory.Confirmed,
                Pending = null,
                PendingBasis = null,
            };
        }

        /* A different instance start time is a restart or a reboot: the raw timestamps are a new series and the
           remembered ones mean nothing. Any other change, a suspended VM or a stepped clock included, leaves the
           raw series alone, so the memory is kept and no record is stored twice. */
        var restarted = false;
        if (memory is not null && readStart is { } start && start != memory.StartTime)
        {
            memory = null;
            restarted = true;
        }

        var confirmed = memory?.Confirmed;
        var filtering = watermark.HasValue || confirmed.HasValue;
        var skipUpTo = watermark ?? DateTime.MinValue;

        /* Cold start: no memory of this server, so the held record can only be guessed. The row nearest the
           watermark is taken as the held record, with every earlier row (see HeldRecordMaxSkew for why this is
           a guess and what it costs). After a restart there is no held record in the ring buffer at all, so
           nothing is guessed. A NULL stamp is skipped, as before. On a tie the earlier row is the held one: that
           keeps a possibly new record rather than risk dropping it. The watermark and the stamps are both UTC
           (the column is stored from SYSUTCDATETIME(), see @now above). */
        if (confirmed is null && !restarted && watermark is { } cold)
        {
            var nearestGap = TimeSpan.MaxValue;
            var nearest = DateTime.MinValue;
            foreach (var (row, nullStamp, _) in all)
            {
                if (nullStamp)
                {
                    continue;
                }

                var gap = (row.SampleTime - cold).Duration();
                if (gap < nearestGap || (gap == nearestGap && row.SampleTime < nearest))
                {
                    nearestGap = gap;
                    nearest = row.SampleTime;
                }
            }

            if (nearestGap <= HeldRecordMaxSkew && nearest > skipUpTo)
            {
                skipUpTo = nearest;
            }
        }

        /* With memory a row is skipped by raw timestamp, which skew cannot move. The stamp test stays as well: a
           row at or before the watermark is already stored whatever the memory says. Rows come in ring buffer
           order, so the skipped ones are always a prefix. */
        var rows = new List<Row>();
        long? skippedMax = null;
        long? keptMax = null;
        foreach (var (row, nullStamp, raw) in all)
        {
            if (!filtering)
            {
                rows.Add(row);
                if (!nullStamp)
                {
                    keptMax = keptMax is { } k1 && k1 > raw ? k1 : raw;
                }

                continue;
            }

            if (nullStamp)
            {
                continue;
            }

            if (row.SampleTime > skipUpTo && (confirmed is not { } c || raw > c))
            {
                rows.Add(row);
                keptMax = keptMax is { } k2 && k2 > raw ? k2 : raw;
            }
            else
            {
                skippedMax = skippedMax is { } s && s > raw ? s : raw;
            }
        }

        if (readStart is { } newStart)
        {
            var newConfirmed = confirmed;
            if (skippedMax is { } sm)
            {
                newConfirmed = confirmed is { } old ? Math.Max(old, sm) : sm;
            }

            memory = new ReadMemory(newStart, newConfirmed, keptMax, keptMax is null ? null : watermark);
        }

        if (memory is not null)
        {
            _memory[context.ServerId] = memory;

            /* Persist only a change: a quiet server's memory is the same on most cycles. The host saves this after the
               cycle's write, and a cycle that threw saves nothing, so the older state stands and its rows come back. */
            var text = SerializeMemory(memory);
            if (!context.State.TryGetValue(MemoryStateKey, out var persisted) || !string.Equals(persisted, text, StringComparison.Ordinal))
            {
                context.PendingState[MemoryStateKey] = text;
            }
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.SampleTime)            /* sample_time TIMESTAMP */
            .Value(row.MemoryNotification)    /* memory_notification VARCHAR */
            .Value(row.IndicatorsProcess)     /* memory_indicators_process INTEGER */
            .Value(row.IndicatorsSystem)      /* memory_indicators_system INTEGER */
            .Value(row.NodeId);               /* memory_node_id INTEGER, NULL when the record has none (#7691) */
    }
}
