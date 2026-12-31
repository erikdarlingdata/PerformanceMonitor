/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// CPU utilization from the ring buffer (on-prem, MI, RDS) or sys.dm_db_resource_stats (Azure SQL DB).
/// Parity with Lite's RemoteCollectorService.Cpu.cs: Linux stores NULL other-process CPU when SystemIdle is 0 (#1048),
/// incomplete SystemHealth records are skipped (#989), Azure filters on the watermark in SQL, the ring buffer client-side.
///
/// <para>Carries the identity epoch for SQL Server targets (#3653): a second result set feeds
/// <see cref="ServerEpoch.ObserveInstance"/>. Azure SQL DB never touches that DMV (#1535). <see cref="StateKeys"/> makes
/// both hosts persist the pair (#1962). <see cref="WaitStatsCollector"/> runs first and normally does the forgetting
/// (#3694), but <c>wait_stats</c> can be disabled.</para>
///
/// <para>Two clocks per row (#3653). <c>sample_time</c> is server LOCAL time, <c>sample_time_utc</c> the same instant in
/// UTC, and UTC readers use <c>COALESCE(sample_time_utc, ...)</c> because offsets are wrong across a DST change.
/// Rows with a NULL are not backfilled: their server offset was never recorded (V134).</para>
///
/// <para>Dedup (#3778, #3744): a local stamp drops the repeated autumn hour, so the watermark is
/// <c>MAX(sample_time_utc)</c> (<see cref="UtcWatermarkColumn"/>), else <c>MAX(sample_time)</c>, and
/// <see cref="CollectorContext.WatermarkFromUtcColumn"/> says which. Each is compared only in its own frame. A NULL
/// watermark would re-collect the whole ring buffer window as duplicates.</para>
///
/// <para>On Azure SQL DB both columns hold the same value: <c>end_time</c> is UTC.</para>
/// </summary>
public sealed class CpuUtilizationCollector : CollectorDefinitionBase<CpuUtilizationCollector.Row>
{
    public static CpuUtilizationCollector Instance { get; } = new();

    private CpuUtilizationCollector()
    {
    }

    /// <summary>
    /// One CPU sample. <paramref name="SampleTime"/> is the server's LOCAL clock, the dedup key under a local watermark.
    /// <paramref name="SampleTimeUtc"/> is the same instant in UTC (#3653 item 13), the dedup key under a UTC watermark
    /// (#3778). It is nullable because the stored column is, and has no default so every constructor site states it.
    /// </summary>
    public readonly record struct Row(DateTime SampleTime, int SqlServerCpuUtilization, int? OtherProcessCpuUtilization, DateTime? SampleTimeUtc);

    /* Both Azure arms project sample_time_utc = drs.end_time, the same column sample_time already reads:
       end_time is documented UTC, and Azure SQL Database's own clock is UTC, so the local frame and the UTC
       frame are one value there. Projected LAST, after the three pre-rung columns, so the reader's ordinals
       and the positional writer's payload order (sample_time_utc appended last in PayloadColumns) agree. */
    private const string AzureSqlDbQueryText = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT /* PerformanceMonitorLite */ TOP (60)
    sample_time = drs.end_time,
    sqlserver_cpu_utilization = CONVERT(integer, drs.avg_cpu_percent),
    other_process_cpu_utilization = 0,
    sample_time_utc = drs.end_time
FROM sys.dm_db_resource_stats AS drs
ORDER BY
    drs.end_time DESC
OPTION(RECOMPILE);";

    private const string AzureSqlDbWatermarkedQueryText = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT /* PerformanceMonitorLite */
    sample_time = drs.end_time,
    sqlserver_cpu_utilization = CONVERT(integer, drs.avg_cpu_percent),
    other_process_cpu_utilization = 0,
    sample_time_utc = drs.end_time
FROM sys.dm_db_resource_stats AS drs
WHERE drs.end_time > @last_sample_time
ORDER BY
    drs.end_time DESC
OPTION(RECOMPILE);";

    /// <summary>A UTC watermark older than this gets the whole ring (#14261). It is under the 60 minutes a normal run returns, so the two overlap.</summary>
    private static readonly TimeSpan SmallReadReach = TimeSpan.FromMinutes(50);

    /* Two fixed texts, so the server keeps two plans. 256 is every record the ring holds. */
    private static readonly string s_ringBufferQueryText = RingBufferQueryText(returned: 60, converted: 90);
    private static readonly string s_ringBufferCatchUpQueryText = RingBufferQueryText(returned: 256, converted: 256);

    private static string RingBufferQueryText(int returned, int converted) => $@"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

DECLARE
    @ms_ticks bigint,
    @start_time datetime2(7),
    @is_linux bit = 0;

SELECT /* PerformanceMonitorLite */
    @ms_ticks = dosi.ms_ticks,
    @start_time = dosi.sqlserver_start_time
FROM sys.dm_os_sys_info AS dosi;

/* Detect SQL Server on Linux. SystemIdle reports 0 in the SCHEDULER_MONITOR
   ring buffer on some Linux/SQL Server version combos, so 100 - SystemIdle - ProcessUtilization
   fabricates a host figure that pins total CPU at 100% (Issue #1048). The ring-buffer metrics
   fix shipped in SQL Server 2025 CU1 (KB5078298 fix 4796293), so real SystemIdle values start
   there, not at 2025 RTM. Prior to that no DMV exposes true host CPU when SystemIdle is 0, so
   other_process is stored as NULL. sys.dm_os_linux_cpu_stats (2025 CU1+) exposes real host CPU
   time but is a cumulative counter requiring a two-sample delta, not a point-in-time snapshot
   like SCHEDULER_MONITOR, so it isn't used here. sys.dm_os_host_info is 2017+; referenced via
   sp_executesql so SQL 2016 never binds it (@is_linux = 0). */
IF OBJECT_ID(N'sys.dm_os_host_info', N'V') IS NOT NULL
    EXEC sys.sp_executesql
        N'SELECT /* PerformanceMonitorLite */ @linux = CASE WHEN hi.host_platform = N''Linux'' THEN 1 ELSE 0 END FROM sys.dm_os_host_info AS hi;',
        N'@linux bit OUTPUT', @linux = @is_linux OUTPUT;

SELECT /* PerformanceMonitorLite */ TOP ({returned})
    /* MILLISECOND, not SECOND-truncated: dividing by 1000 before DATEADD(SECOND, ...) discards the
       sub-second remainder of the elapsed-ticks offset, and that remainder is different on every poll
       (SYSDATETIME() keeps moving while a given ring-buffer entry's own timestamp does not). Since this
       query re-reads the ring buffer's whole retained history every cycle and dedups client-side on this
       COMPUTED value (the store keeps no column for the record id; see RingBufferResampleTolerance and RingPositionStateKey), a recomputed sample_time that drifts forward
       by a fraction of a second on a later poll can land just above the watermark and re-insert the same
       entry as a fresh row - a near-duplicate a moment after the original. Issue #2749: this duplicate
       pattern (two samples ~200ms-1s apart, then a real ~60s gap to the next) collapses
       TimeSeriesGaps.BreakAtGaps's median-derived threshold to sub-second, breaking the CPU chart's line
       at every genuine interval and leaving only the tiny intra-duplicate dash. Millisecond arithmetic
       keeps the full offset, so recomputing the same entry on a later poll reproduces the same instant.
       Issue #2755: passing the full elapsed-ticks offset straight to DATEADD(MILLISECOND, ...) overflows
       once it exceeds int range (~24.8 days of milliseconds) on server uptimes past that point - hit in
       production on a long-uptime box within minutes of #2749's fix shipping. Split into a SECOND-scale
       DATEADD (safely inside int range for realistic uptimes, ~68 years) plus a MILLISECOND-scale DATEADD
       for the 0-999 remainder: same result as the single-step version (verified bit-identical against a
       live SQL Server across the full delta range, including values past the int boundary), because no
       intermediate value ever leaves int range. */
    sample_time = DATEADD(
        MILLISECOND, -((@ms_ticks - t.timestamp) % 1000),
        DATEADD(SECOND, -((@ms_ticks - t.timestamp) / 1000), SYSDATETIME())),
    sqlserver_cpu_utilization = x.process_utilization,
    other_process_cpu_utilization =
        CASE
            WHEN @is_linux = 1 AND x.system_idle = 0
            THEN NULL
            WHEN (100 - x.system_idle - x.process_utilization) < 0
            THEN 0
            ELSE 100 - x.system_idle - x.process_utilization
        END,
    /* #3653 item 13 (Q7): the SAME instant as sample_time, in UTC — the identical two-step DATEADD (the
       #2749 millisecond precision and the #2755 overflow split both apply, because the age arithmetic is
       the same) anchored on SYSUTCDATETIME() instead of SYSDATETIME(). Both clock functions are runtime
       constants, folded once per statement, so the two columns differ by exactly the server's UTC offset
       at the moment of the poll. sample_time itself is deliberately NOT changed to UTC: it is the
       server-local display value and the watermark a store with no post-rung rows still hands back (see
       the class remarks; #3778 moved the watermark and the dedup onto THIS column wherever the store has
       it); readers that want the UTC frame take this column and fall back to their pre-rung derivation
       where it is NULL. */
    sample_time_utc = DATEADD(
        MILLISECOND, -((@ms_ticks - t.timestamp) % 1000),
        DATEADD(SECOND, -((@ms_ticks - t.timestamp) / 1000), SYSUTCDATETIME())),
    /* #13645: the record's own tick stamp, which no clock change moves. Read for RingPositionStateKey, not stored. */
    ring_timestamp = t.timestamp
FROM
(
    /* #9530: cut to the newest records BEFORE the xml convert. The ring holds up to 256 one-minute records
       and a normal run returns only the newest 60, so converting the whole ring parses about four times
       the xml it returns. A normal run converts 30 spare records: the #989 filter below drops a record
       with no complete SystemHealth block, and the spare ones keep such a drop from shortening the
       window. A run after an outage reads the whole ring (#14261). The timestamp order is the outer
       order, so the cut and the outer TOP agree on which records are newest. */
    SELECT TOP ({converted})
        dorb.timestamp,
        record = CONVERT(xml, dorb.record)
    FROM sys.dm_os_ring_buffers AS dorb
    WHERE dorb.ring_buffer_type = N'RING_BUFFER_SCHEDULER_MONITOR'
    ORDER BY
        dorb.timestamp DESC
) AS t
CROSS APPLY
(
    SELECT
        process_utilization = t.record.value('(Record/SchedulerMonitorEvent/SystemHealth/ProcessUtilization)[1]', 'integer'),
        system_idle = t.record.value('(Record/SchedulerMonitorEvent/SystemHealth/SystemIdle)[1]', 'integer')
) AS x
/* Skip ring-buffer records lacking a complete SystemHealth block — their
   XML values extract as NULL and would store NULL samples (Issue #989). */
WHERE x.process_utilization IS NOT NULL
AND   x.system_idle IS NOT NULL
ORDER BY t.timestamp DESC
OPTION(RECOMPILE);

/* #8884: the memory dumps, three values read in this round trip. The view is read in its own sp_executesql inside a TRY/CATCH, because a
   missing view or a refused permission is a compile-time error in this scope, which a TRY/CATCH in this scope would not catch. Any failure
   leaves all three NULL, and a NULL total means unknown, never no dumps: the alert treats it as no stamp. The newest creation time is moved
   to UTC (creation_time is a datetimeoffset), so the stored stamp is one clock. */
DECLARE
    @dump_count bigint,
    @dump_newest_utc datetime2(7),
    @dump_recent_count bigint;

IF OBJECT_ID(N'sys.dm_server_memory_dumps', N'V') IS NOT NULL
BEGIN
    BEGIN TRY
        EXECUTE sys.sp_executesql
            N'SELECT /* PerformanceMonitorLite */
                  @count = COUNT_BIG(*),
                  @newest = CONVERT(datetime2(7), SWITCHOFFSET(MAX(smd.creation_time), 0)),
                  @recent = COUNT_BIG(CASE WHEN smd.creation_time >= DATEADD(MINUTE, -10 /* InstanceEvents.RecentWindowMinutes */, SYSDATETIMEOFFSET()) THEN 1 END)
              FROM sys.dm_server_memory_dumps AS smd
              OPTION(RECOMPILE);',
            N'@count bigint OUTPUT, @newest datetime2(7) OUTPUT, @recent bigint OUTPUT',
            @count = @dump_count OUTPUT,
            @newest = @dump_newest_utc OUTPUT,
            @recent = @dump_recent_count OUTPUT;
    END TRY
    BEGIN CATCH
        SELECT
            @dump_count = NULL,
            @dump_newest_utc = NULL,
            @dump_recent_count = NULL;
    END CATCH;
END;

/* #3653 A5: the instance identity, as a second result set off the payload (the default_trace_events
   idiom for a per-run fact the rows cannot carry). @start_time is the sqlserver_start_time this batch
   read above; a login without VIEW SERVER STATE fails this batch at its first DMV and never reaches
   this set, so an unknown start time here means the column was NULL, not that the read was refused. */
SELECT /* PerformanceMonitorLite */
    server_start_time = @start_time,
    server_name = @@SERVERNAME,
    dump_count = @dump_count,
    dump_newest_utc = @dump_newest_utc,
    dump_recent_count = @dump_recent_count;";

    public override string Name => "cpu_utilization";

    public override string TargetTable => "cpu_utilization_stats";

    public override string? WatermarkColumn => "sample_time";

    /// <summary>
    /// #3778: prefers <c>MAX(sample_time_utc)</c> as the watermark and falls back to <c>MAX(sample_time)</c> while the
    /// store holds no UTC row. See the class remarks.
    /// </summary>
    public override string? UtcWatermarkColumn => "sample_time_utc";

    public override bool AppliesTo(CollectorTargetInfo target) => true;

    public override bool RunsPerDatabase(CollectorTargetInfo target) => false;

    /// <summary>
    /// The identity pair this collector persists per server (#3653 A5). The previous-pair key is written only on an epoch.
    /// </summary>
    public override IReadOnlyList<string> StateKeys { get; } = new[]
    {
        ServerEpoch.IdentityStateKey,
        ServerEpoch.IdentityPreviousStateKey,
        /* #8884: the memory dump stamp, and the one a rise replaced. Same change-only discipline as the pair above. */
        InstanceEvents.MemoryDumpsStateKey,
        InstanceEvents.MemoryDumpsPreviousStateKey,
        RingPositionStateKey,
    };

    /// <summary>#13645: the newest ring-buffer record stored, as <see cref="RingPosition"/>. When the server's clock moves forward every
    /// record gets a stamp past the watermark, and only the record's own ticks tell a stored one from a new one.</summary>
    internal const string RingPositionStateKey = "cpu_ring_position";

    /// <summary>The instance start, the newest stored record's <c>ms_ticks</c> stamp and the UTC time it was stored with. A restart can
    /// reset the ticks, and a stored time that is not the watermark means the store does not end at this record.</summary>
    internal readonly record struct RingPosition(DateTime InstanceStart, long RingTimestamp, DateTime SampleTimeUtc)
    {
        public string Serialize() => string.Create(CultureInfo.InvariantCulture, $"{InstanceStart.Ticks}|{RingTimestamp}|{SampleTimeUtc.Ticks}");

        public static RingPosition? Parse(string? text)
        {
            var parts = text?.Split('|');
            return parts is { Length: 3 }
                && TryTime(parts[0], out var start)
                && long.TryParse(parts[1], NumberStyles.Integer, CultureInfo.InvariantCulture, out var ring)
                && TryTime(parts[2], out var sample)
                    ? new RingPosition(start, ring, sample)
                    : null;
        }

        private static bool TryTime(string text, out DateTime value)
        {
            var valid = long.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var ticks)
                && ticks >= DateTime.MinValue.Ticks && ticks <= DateTime.MaxValue.Ticks;
            value = valid ? new DateTime(ticks) : default;
            return valid;
        }
    }

    /// <summary>
    /// Drops the records the store already holds by their ticks, then stages the newest kept one. The stored position counts only for
    /// the same instance start and when its time is the store's watermark (the store keeps microseconds, so within a millisecond).
    /// </summary>
    private static void ApplyRingPosition(List<Row> rows, List<long> ringTimestamps, DateTime instanceStart, CollectorContext context)
    {
        context.State.TryGetValue(RingPositionStateKey, out var text);
        if (context.WatermarkFromUtcColumn
            && context.Watermark is { } watermark
            && RingPosition.Parse(text) is { } stored
            && stored.InstanceStart == instanceStart
            && (stored.SampleTimeUtc - watermark).Duration() < TimeSpan.FromMilliseconds(1))
        {
            /* The query returns the newest record first, so the stored ones are the tail. */
            var kept = ringTimestamps.FindIndex(ring => ring <= stored.RingTimestamp);
            if (kept >= 0)
            {
                rows.RemoveRange(kept, rows.Count - kept);
            }
        }

        if (rows.Count > 0 && rows[0].SampleTimeUtc is { } newest)
        {
            context.StagedItemState[RingPositionStateKey] = new RingPosition(instanceStart, ringTimestamps[0], newest).Serialize();
        }
    }

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("sample_time", CollectorColumnType.Timestamp),
        new CollectorColumn("sqlserver_cpu_utilization", CollectorColumnType.Integer),
        new CollectorColumn("other_process_cpu_utilization", CollectorColumnType.Integer),
        /* Appended (never inserted) so a fresh generated store and an ALTER-migrated one (Darling V134 /
           Lite v63, #3653 item 13) keep an identical physical column order for the positional writers
           (Lite DuckDB appender / Darling binary COPY). The same instant as sample_time, in UTC; NULL on
           every row written before the rung. */
        new CollectorColumn("sample_time_utc", CollectorColumnType.Timestamp),
    };

    public override CollectorQuery BuildQuery(CollectorContext context)
    {
        if (context.Target.IsAzureSqlDb && context.Watermark.HasValue)
        {
            /* Azure SQL DB: end_time is a real column, so the watermark filters server-side. */
            return new CollectorQuery(
                AzureSqlDbWatermarkedQueryText,
                new[] { new CollectorParameter("@last_sample_time", context.Watermark.Value, CollectorParameterType.DateTime2) });
        }

        if (context.Target.IsAzureSqlDb)
        {
            return new CollectorQuery(AzureSqlDbQueryText);
        }

        /* A local watermark cannot be compared with the UTC run time. */
        var catchesUp = context.WatermarkFromUtcColumn
            && context.Watermark is { } watermark
            && context.CollectionTime - watermark > SmallReadReach;
        return new CollectorQuery(catchesUp ? s_ringBufferCatchUpQueryText : s_ringBufferQueryText);
    }

    /// <summary>
    /// #5644: how far past the watermark a ring-buffer stamp may be and still be the same record. <c>sample_time</c> is
    /// recomputed each poll from <c>SYSDATETIME()</c> and <c>ms_ticks</c>, which drift, so a re-read can land just above
    /// its stored stamp. Records are 60 s apart, so this separates drift from a new record.
    /// </summary>
    internal static readonly TimeSpan RingBufferResampleTolerance = TimeSpan.FromSeconds(20);

    private static DateTime WithRingBufferTolerance(DateTime watermark) =>
        watermark > DateTime.MaxValue - RingBufferResampleTolerance ? watermark : watermark + RingBufferResampleTolerance;

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();
        var ringTimestamps = new List<long>();

        while (await reader.ReadAsync(cancellationToken))
        {
            var sampleTime = reader.GetDateTime(0);

            /* The UTC twin (#3653 item 13). Every arm projects it non-null; the guard is for the store's
               nullable column and the writer's one-value-per-column contract, not for a case the queries
               above produce. Read BEFORE the dedup since #3778, because the dedup may key on it. */
            var sampleTimeUtc = reader.IsDBNull(3) ? (DateTime?)null : reader.GetDateTime(3);

            /* Client-side dedup for the ring buffer (computed sample_time can't be filtered in SQL), IN THE
               WATERMARK'S FRAME (#3778): the host says which column it read the watermark from, and the row
               is compared on the same column. Under a UTC watermark (every run after the first post-upgrade
               one) that is the twin, which never repeats an hour, so the autumn fall-back's repeated local
               hour lands; under a LOCAL watermark (pre-rung rows only, the first post-upgrade run) it is the
               local stamp, the pre-#3778 rule exactly, so that run neither duplicates nor drops anything the
               old rule would not have. A row with no twin under a UTC watermark cannot be placed in that
               frame at all: C#'s lifted `<=` on a null left operand is false, so such a row is KEPT rather
               than compared across frames or dropped on a guess. No arm produces one — the pins say so —
               and if one ever did, a visible duplicate beats a silent hole. */
            var stampInWatermarkFrame = context.WatermarkFromUtcColumn ? sampleTimeUtc : sampleTime;
            if (!context.Target.IsAzureSqlDb && context.Watermark.HasValue
                && stampInWatermarkFrame <= WithRingBufferTolerance(context.Watermark.Value))
            {
                continue;
            }

            rows.Add(new Row(
                sampleTime,
                reader.IsDBNull(1) ? 0 : reader.GetInt32(1),
                /* NULL = host/other CPU not derivable (SystemIdle reported 0, Issue #1048) */
                reader.IsDBNull(2) ? (int?)null : reader.GetInt32(2),
                sampleTimeUtc));

            if (reader.FieldCount > 4 && !reader.IsDBNull(4))
            {
                ringTimestamps.Add(reader.GetInt64(4));
            }
        }

        /* #3653 A5: the batch's SECOND result set — the instance identity. Read off the payload and after
           it, because this collector subtracts nothing itself (CPU samples are gauges), so nothing here is
           ordered before a delta call. With wait_stats carrying the same pair first in the order, the forget
           has normally already happened by the time this runs and ObserveInstance only records the
           observation; when wait_stats is disabled, this is the forget, and the families that subtract
           after this collector are the ones it protects on the pass itself (see ServerEpoch's remarks).
           The Azure batch has no second set; the explicit engine gate says so rather than leaving it to a
           NextResult that happens to return false. A NULL start time (never on this path today, but the
           column is nullable) observes an unknown, which ServerEpoch treats as no evidence. */
        if (!context.Target.IsAzureSqlDb
            && await reader.NextResultAsync(cancellationToken)
            && await reader.ReadAsync(cancellationToken))
        {
            ServerEpoch.ObserveInstance(
                context,
                new ServerEpoch.Stamp(
                    reader.IsDBNull(0) ? null : reader.GetDateTime(0),
                    reader.IsDBNull(1) ? null : reader.GetString(1)));

            if (!reader.IsDBNull(0) && ringTimestamps.Count == rows.Count)
            {
                ApplyRingPosition(rows, ringTimestamps, reader.GetDateTime(0), context);
            }

            /* #8884: the memory dumps ride the same row. A NULL total is a failed or refused read (the batch's TRY/CATCH) and observes
               nothing; a reader with only the two identity columns (an older query text) observes nothing either. */
            if (reader.FieldCount > 4 && !reader.IsDBNull(2))
            {
                InstanceEvents.ObserveMemoryDumps(
                    context,
                    new InstanceEvents.MemoryDumpStamp(
                        reader.IsDBNull(3) ? null : DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Utc),
                        reader.GetInt64(2),
                        reader.IsDBNull(4) ? 0 : reader.GetInt64(4)));
            }
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.SampleTime)                  /* sample_time TIMESTAMP (server-local; the watermark only while the store has no twin, #3778) */
            .Value(row.SqlServerCpuUtilization)     /* sqlserver_cpu_utilization INTEGER */
            .Value(row.OtherProcessCpuUtilization)  /* other_process_cpu_utilization INTEGER (nullable) */
            .Value(row.SampleTimeUtc);              /* sample_time_utc TIMESTAMP (nullable; the same instant in UTC, #3653 item 13; the watermark where present, #3778) */
    }
}
