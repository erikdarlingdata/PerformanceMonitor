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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common.QueryTags;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Always-on server events read from the built-in Default Trace via <c>sys.traces</c> and <c>sys.fn_trace_gettable</c>, the events
/// no DMV captures: data/log file auto-grow/shrink stalls (plus sub-second <c>tempdb</c> auto-grows, capped per cycle), severe
/// ErrorLog writes, schema DDL, security audits, and Server Memory Change. One definition serves both SKUs.
///
/// <para>Agentless: <c>fn_trace_gettable</c> runs server-side against the trace's own rollover files.</para>
///
/// <para>Steady state reads the CURRENT file (#1962). <c>fn_trace_gettable</c> materializes every file it is handed and the
/// StartTime watermark filters afterwards, so the base path with <c>max_files</c> re-reads every file each cycle. Steady-state
/// cycles pass the current file with <c>1</c>, and fall back to base path + <c>max_files</c> when the trace file moved since
/// the last cycle, judged against <see cref="LastTraceFilePathStateKey"/>. No stored path (first run, restart, failed cycle)
/// reads the whole set. The comparison and the read use one captured <c>t.path</c>.</para>
///
/// <para>Read-only: the collector never runs sp_configure/RECONFIGURE or restarts the trace. When the trace is off, the
/// <c>status = 1</c> guard yields zero rows.</para>
///
/// <para>Stateful dedup: an <c>event_time</c> watermark bounds the read at <c>ft.StartTime &gt;= @cutoff_time</c> (at-or-after,
/// #5644 W6: an event in the watermark's own 3.33 ms tick can be flushed after a poll), and rows already stored for that tick
/// are dropped by <c>EventSequence</c> (<see cref="WatermarkTickSequencesStateKey"/>). A StartTime watermark alone loses
/// late-written events (#5644 W6): auto grow/shrink stalls carry the time they BEGAN but reach the file when they END. So the
/// read also takes every event of the running trace whose <c>EventSequence</c> exceeds the last recorded
/// (<see cref="TraceSequenceStateKey"/>), keyed to the trace's identity because the sequence restarts with the trace. That rule
/// only adds rows. The FIRST run collects everything still in the trace files (far-past cutoff), because the trace keeps hours to
/// days of history on disk.</para>
///
/// <para>Config changes (#3740): the <c>server_config</c> / <c>database_config</c> / <c>trace_flags</c> snapshot diff owns WHAT
/// changed, so the trace's config event classes are not collected. The diff only knows when a value was first OBSERVED. The
/// error-log line <c>sp_configure</c> writes (msg 15457) is the one record of WHEN, and the default trace records it as an
/// <c>ErrorLog</c> event (class 22). The ErrorLog arm collects it and <c>ConfigChangeAttribution</c> anchors its +/-4 h compare on
/// it. That row sits OUTSIDE every database predicate in the WHERE: the trace stamps it with the session's database context,
/// often <c>master</c>, so the system-database exclusion and the excluded-database splice would drop it. <c>Audit DBCC Event</c>
/// stays because it audits "someone ran DBCC", which the snapshot diff does not track.</para>
///
/// <para>Not applied on Azure SQL Database, which has no default trace (<see cref="AppliesTo"/>). Managed Instance, on-prem and
/// RDS collect normally.</para>
/// </summary>
public sealed class DefaultTraceEventsCollector : CollectorDefinitionBase<DefaultTraceEventsCollector.Row>
{
    public static DefaultTraceEventsCollector Instance { get; } = new();

    private DefaultTraceEventsCollector()
    {
    }

    /// <summary>
    /// First-run cutoff sentinel: with no watermark AND no prior SUCCESS for this collector and server in the host's collection_log,
    /// collect everything on disk in the trace's rollover files, since the XE collectors' 10-minute fallback would drop real history.
    /// Not used when retention or archival merely emptied the hot store, see <see cref="ArchivalEmptyFallbackHours"/>.
    /// </summary>
    private static readonly DateTime FirstRunCutoff = new(1900, 1, 1, 0, 0, 0, DateTimeKind.Utc);

    /// <summary>
    /// The bounded fallback window (hours) used when the watermark is null but the collector HAS succeeded before
    /// (<see cref="CollectorContext.HasCollectedBefore"/>), meaning retention or archival emptied the hot store. Re-reading all
    /// on-disk .trc history would re-insert events already aged into Lite's parquet archive, and <c>v_default_trace_events</c>
    /// UNIONs hot and parquet with no dedup, so those rows would double-count every archival cycle.
    ///
    /// <para>Computed server-side against <c>SYSDATETIME()</c>: <c>ft.StartTime</c> is the monitored server's LOCAL wall clock, so a
    /// host-supplied UTC bound is skewed by the server's offset (at UTC-7 a 24-hour request reads 17 hours, leaving a hole nothing
    /// refills, and at UTC+10 it reads 34, re-ingesting archived events). The watermark branch is already in the server's clock.
    /// Same fix as <see cref="JobHistoryCollector"/>'s <c>GETDATE()</c>-relative fallback.</para>
    /// </summary>
    private const int ArchivalEmptyFallbackHours = 24;

    /// <summary>
    /// The archival-empty floor, in the monitored server's own clock. Behind a <c>COALESCE</c> so the watermark and first-run branches
    /// keep binding <c>@cutoff_time</c> verbatim and only the archival branch, which binds NULL, reaches the server clock.
    /// Non-sargable, which costs nothing: no predicate on <c>ft.StartTime</c> pushes down into <c>fn_trace_gettable</c>.
    /// </summary>
    private static readonly string CutoffExpression = string.Format(
        CultureInfo.InvariantCulture,
        "COALESCE(@cutoff_time, DATEADD(HOUR, -{0}, SYSDATETIME()))",
        ArchivalEmptyFallbackHours);

    /// <summary>
    /// The <see cref="CollectorContext.State"/> key holding the trace file path this collector read on its previous cycle (#1962).
    /// It is host state and not a payload column because the cycles that most need it collect NOTHING: a trace that churns through
    /// files with no curated events would never record a rollover and never leave the expensive fallback.
    /// </summary>
    public const string LastTraceFilePathStateKey = "last_trace_file_path";

    /// <summary>
    /// The <see cref="CollectorContext.State"/> key holding the EventSequence of every event read at the newest StartTime tick, as
    /// <c>"&lt;DateTime ticks&gt;:&lt;seq&gt;,&lt;seq&gt;..."</c> (#5644 W6). The at-or-after read returns the rows already stored for
    /// the watermark's tick and any event flushed into that tick after the last poll. <see cref="ReadAsync"/> drops the first and
    /// keeps the second. Absent, stale or malformed state drops nothing: a repeat that the readers' DISTINCT collapses is cheaper than a
    /// lost event.
    /// </summary>
    public const string WatermarkTickSequencesStateKey = "watermark_tick_event_sequences";

    /// <summary>
    /// The <see cref="CollectorContext.State"/> key holding the running trace's identity and the newest <c>EventSequence</c> read from
    /// it, as <c>"&lt;start ticks&gt;:&lt;sequence&gt;"</c> (#5644 W6). A sequence and not a time, because the trace stamps an event
    /// with when it BEGAN but writes it when it ENDS, so stalls over one second reach the file after later-starting events were read,
    /// past a <c>StartTime</c> watermark. <c>EventSequence</c> is assigned when the trace takes the event, so "greater than the last one
    /// stored" reads each event once. The query ORs it onto the <c>StartTime</c> floor, so it only adds rows.
    ///
    /// <para>Identity: the sequence restarts at 1 whenever the trace restarts, and the rollover set can hold the previous trace's
    /// files. The identity is <c>sys.traces.start_time</c> (the trace's first event carries that <c>StartTime</c>). A changed identity
    /// makes the query read the running trace from its first event, since the poll that first sees a new trace is the first that can
    /// read it. The older trace's files fall under the <c>StartTime</c> floor and the tick dedup.</para>
    ///
    /// <para>Absent, malformed or half-known state (first poll after an upgrade, a failed state save): no identity turns the sequence
    /// rule off and reads the whole rollover set once. An identity with no sequence (<c>"&lt;start ticks&gt;:"</c>, written when a poll
    /// read no row of the running trace) keeps the rule off until a row records one. A state behind the store costs a repeat of rows
    /// that both readers collapse, never an event.</para>
    /// </summary>
    public const string TraceSequenceStateKey = "trace_event_sequence";

    /* #9107: the measurement label for a switched-off default trace. A literal on purpose (the measurement-label scan reads a
       const string declared in this file); it must equal PerformanceMonitor.Common.DefaultTraceOffNote.Label, which the readers parse,
       and the off-setting behaviour test runs this label through DefaultTraceOffNote.TryParse so a drift fails. */
    private const string DefaultTraceOffMeasurementLabel = "default_trace_off";

    /// <summary>
    /// #10351: maximum sub-1-second <c>tempdb</c> (<c>DatabaseID = 2</c>) Data/Log File Auto Grow rows kept per cycle. 50 captures a
    /// normal storm (8 data files growing several times) without loss, while a runaway 1 MB autogrowth storm cannot flood
    /// <c>default_trace_events</c>. Excess rows are counted in <see cref="SubSecondTempDbAutoGrowsDroppedMeasurement"/>.
    /// </summary>
    public const int MaxSubSecondTempDbAutoGrowRowsPerCycle = 50;

    /// <summary>
    /// #10351: duration ceiling (microseconds) for the sub-1-second <c>tempdb</c> auto-grow cap, the complement of the SQL stall
    /// predicate (<c>ISNULL(ft.Duration, 0) &gt; 1000000</c>), so stalls over one second are never capped.
    /// </summary>
    public const long SubSecondDurationThresholdUs = 1_000_000;

    /// <summary>
    /// #10351: measurement label recorded in <c>collection_log</c> when a cycle caps excess sub-1-second
    /// <c>tempdb</c> auto-grow rows. Written only when at least one row was dropped.
    /// </summary>
    public const string SubSecondTempDbAutoGrowsDroppedMeasurement = "tempdb_autogrows_dropped";

    public sealed class Row
    {
        public DateTime? EventTime { get; set; }
        public string? EventName { get; set; }
        public int? EventClass { get; set; }
        public int? Spid { get; set; }
        public string? DatabaseName { get; set; }
        public int? DatabaseId { get; set; }
        public string? LoginName { get; set; }
        public string? HostName { get; set; }
        public string? ApplicationName { get; set; }
        public string? ObjectName { get; set; }
        public string? Filename { get; set; }
        public long? IntegerData { get; set; }
        public long? IntegerData2 { get; set; }
        public string? TextData { get; set; }
        public string? SessionLoginName { get; set; }
        public int? ErrorNumber { get; set; }
        public int? Severity { get; set; }
        public int? State { get; set; }
        public long? EventSequence { get; set; }
        public long? DurationUs { get; set; }
        public DateTime? EndTime { get; set; }
    }

    /* The curated, config-slice-free event set (see the class remarks), plus the one ErrorLog row that is
       exempt from every database predicate: msg 15457, the sp_configure line whose StartTime is the real
       moment a server setting changed (#3740). A {0} placeholder is spliced with the per-server
       excluded-database clause on ft.DatabaseName; it sits INSIDE the curated arm so that the 15457 row is
       kept whatever database the operator's session happened to be in when it ran sp_configure.

       The trace's live path is captured into @current_trace_path FIRST and everything downstream reads
       that ONE value — the arm decision, the file(s) handed to fn_trace_gettable, and the path handed
       back for the next cycle. That is what makes "the path we stored" and "the file we read" the same
       fact rather than two reads of sys.traces that a rollover can land between: whenever a rollover DOES
       fall inside the batch, the stored path is the file that was read, so the next cycle sees the
       inequality and takes the fallback. Deciding host-side instead would need a separate pre-read, and a
       rollover between that read and this one would store a path nothing had read yet — silently skipping
       the previous file's tail (#1962).

       Steady state (@current_trace_path = @last_trace_path — the path stored by the previous cycle) reads
       ONLY the current file. Any other case reads the whole rollover set via the base path + max_files:
       a moved path (rollover), and — because a NULL @last_trace_path makes the comparison UNKNOWN rather
       than true — no stored path at all (first run, restarted host, upgraded store, failed prior cycle).
       The base-path normalization (strip _NN + re-append the extension) is the proven Dashboard idiom,
       unchanged: the strip only fires when the LAST underscore sits in the FILENAME, i.e. after the last
       path separator (either family — the collector runs against Windows and Linux targets): SQL Server on
       Linux names the initial trace file without a rollover suffix (log.trc, not log_1.trc), so an
       unguarded strip mangles the path (log.trc.trc — #1633), and a trace DIRECTORY containing an
       underscore would mangle it a second way (/var/opt/my_sql/log/log.trc -> /var/opt/my.trc — #1636);
       fn_trace_gettable then errors on the nonexistent file (Msg 19049) and no events are collected.
       Falling back to the unmodified path in both cases keeps the Windows behavior (which always has the
       _N suffix) unchanged.

       The trailing SELECT returns the captured path (NULL when there is no running default trace, so
       nothing is recorded and the next cycle stays on the fallback). It is a SECOND RESULT SET read by
       ReadAsync — not a row on the payload, which a cycle collecting zero events would never carry.

       sys.traces stays in the FROM: its is_default/status predicate is what keeps fn_trace_gettable from
       being invoked at all on a server whose default trace is off, and max_files still comes from it.
       READ UNCOMMITTED like every collector; OPTION(RECOMPILE) because the cutoff selectivity varies
       wildly between the all-history first run and the tiny steady-state windows.

       NO ORDER BY, and MAXDOP 1 (#6304). fn_trace_gettable carries no row-count statistics: the optimizer
       guesses 80,000 rows of ~2 KB each, so an ORDER BY became a Sort asking for a 57-75 MB memory grant to
       return the dozens of rows the trace really holds (MaxUsedMemory 2 MB). On a server whose workspace
       memory is smaller than that (the 1 GB test VMs: the query workspace was 85 MB) the request queued on
       RESOURCE_SEMAPHORE at 15 ms of CPU until the host's 60 s command timeout, and the cycle failed with
       "Execution Timeout Expired" and no rows. Whether the grant was available at that moment decided the
       whole run, which is why runs were either fast or 60 s. Without the Sort the grant is the hash join's
       1.5 MB, and the rows come back in file order; ReadAsync puts them newest-first on the host, which has
       the memory. Serial because one trace read has nothing to spread across threads and a parallel plan
       adds exchange buffers to the request. */
    /* Parsed once — the template is re-formatted every collection cycle (CA1863). */
    private static readonly System.Text.CompositeFormat QueryTemplateFormat =
        System.Text.CompositeFormat.Parse(QueryTemplate);

    private const string QueryTemplate = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

DECLARE
    @current_trace_path nvarchar(260),
    @current_trace_start datetime,
    @trace_continues bit,
    @default_trace_enabled int;

/*#9107: the server setting, read BEFORE sys.traces. sys.configurations needs no special permission, so it answers on a
  login that sys.traces refuses. NULL (no such row) is unknown and never reads as off.*/
SELECT /* PerformanceMonitorLite */
    @default_trace_enabled = CONVERT(int, c.value_in_use)
FROM sys.configurations AS c
WHERE c.name = N'default trace enabled';

BEGIN TRY
    SELECT /* PerformanceMonitorLite */
        @current_trace_path = t.path,
        @current_trace_start = t.start_time
    FROM sys.traces AS t
    WHERE t.is_default = 1
    AND   t.status = 1;
END TRY
BEGIN CATCH
    /*#9107: sys.traces refuses a login without ALTER TRACE (Msg 8189). With the default trace turned off there is
      nothing to read, so the refusal is not the story and the run goes on to report the setting. With the trace on
      the refusal is a real denial and is re-thrown unchanged (the PERMISSIONS answer).*/
    IF ERROR_NUMBER() <> 8189
    OR ISNULL(@default_trace_enabled, 1) <> 0
    BEGIN
        THROW;
    END;
END CATCH;

/*#5644 W6: is the running trace the one the stored EventSequence came from? NULL = no stored identity (the
  sequence rule stays off, and the whole rollover set is read); 1 = the same trace; 0 = a new trace, whose
  EventSequence restarted at 1.*/
SET @trace_continues =
    CASE
        WHEN @last_trace_start IS NULL
        THEN NULL
        WHEN CONVERT(datetime, @last_trace_start) = @current_trace_start
        THEN 1
        ELSE 0
    END;

/*#6381: SQL Server on Linux answers a read of the ACTIVE trace file with Msg 568 ('Encountered an error or an
  unexpected end of trace file') while the server is growing that file: it extends it in 1 MB steps, and for 5-7 seconds
  at each step the read cannot reach a clean end of file (measured on two SQL Server 2022 Linux containers: 4 windows in
  15 minutes, none longer than 7.2 s, each clearing by itself; a collector polling every few minutes lands in one about
  1 run in 80, which is what the lab logged). The read goes into a table variable (a temp table writes Object:Created/Deleted rows into the very trace file being read, which makes the file grow, and so the window, more often) inside TRY...CATCH and ONLY Msg 568 is
  retried, up to 5 more times 2 s apart (10 s, past the longest window), on the server, where nothing has reached the
  client yet: a retry in the host would double the rows already streamed, and an error that lands before the first row
  never reaches ReadAsync at all. A 568 that outlasts the retries, and every other error, is re-thrown unchanged: a trace
  file that is missing (Msg 19049), not a trace file (19050) or really corrupt still fails the cycle.*/
DECLARE
    @read_attempt tinyint = 1;

DECLARE
    @default_trace_events table
    (
        event_time datetime NULL,
        event_name nvarchar(128) NULL,
        event_class int NULL,
        spid int NULL,
        database_name nvarchar(256) NULL,
        database_id int NULL,
        login_name nvarchar(256) NULL,
        host_name nvarchar(256) NULL,
        application_name nvarchar(256) NULL,
        object_name nvarchar(256) NULL,
        filename nvarchar(256) NULL,
        integer_data int NULL,
        integer_data_2 int NULL,
        text_data nvarchar(max) NULL,
        session_login_name nvarchar(256) NULL,
        error_number int NULL,
        severity int NULL,
        state int NULL,
        event_sequence bigint NULL,
        duration_us bigint NULL,
        end_time datetime NULL
    );

/*#9107: no running default trace (off, or sys.traces refused a login while the trace is off) leaves nothing to read, and the read
  below would hit the same refusal again. Skipping the loop returns the same empty answer a trace-off server with the grant returned.*/
WHILE @read_attempt <= 6
AND   @current_trace_path IS NOT NULL
BEGIN
    BEGIN TRY
        DELETE @default_trace_events;

INSERT @default_trace_events
SELECT /* PerformanceMonitorLite */
    event_time = ft.StartTime,
    event_name = te.name,
    event_class = ft.EventClass,
    spid = ft.SPID,
    database_name = ft.DatabaseName,
    database_id = ft.DatabaseID,
    login_name = ft.LoginName,
    host_name = ft.HostName,
    application_name = ft.ApplicationName,
    object_name = ft.ObjectName,
    filename = ft.FileName,
    integer_data = ft.IntegerData,
    integer_data_2 = ft.IntegerData2,
    text_data = CONVERT(nvarchar(max), ft.TextData),
    session_login_name = ft.SessionLoginName,
    error_number = ft.Error,
    severity = ft.Severity,
    state = ft.State,
    event_sequence = ft.EventSequence,
    duration_us = ft.Duration,
    end_time = ft.EndTime
FROM sys.traces AS t
CROSS APPLY sys.fn_trace_gettable
(
    CASE
        /*Steady state: the trace has not rolled since the previous cycle (and is the same trace), so every
          post-watermark event is in the file we are already pointed at*/
        WHEN @current_trace_path = @last_trace_path
        AND  @trace_continues = 1
        THEN @current_trace_path
        WHEN CHARINDEX(N'_', REVERSE(@current_trace_path)) > 0
        AND (CHARINDEX(N'\', REVERSE(@current_trace_path)) = 0 OR CHARINDEX(N'_', REVERSE(@current_trace_path)) < CHARINDEX(N'\', REVERSE(@current_trace_path)))
        AND (CHARINDEX(N'/', REVERSE(@current_trace_path)) = 0 OR CHARINDEX(N'_', REVERSE(@current_trace_path)) < CHARINDEX(N'/', REVERSE(@current_trace_path)))
        THEN LEFT(@current_trace_path, LEN(@current_trace_path) - CHARINDEX(N'_', REVERSE(@current_trace_path))) + RIGHT(@current_trace_path, 4)
        ELSE @current_trace_path
    END,
    CASE
        WHEN @current_trace_path = @last_trace_path
        AND  @trace_continues = 1
        THEN 1
        ELSE t.max_files
    END
) AS ft
JOIN sys.trace_events AS te
  ON ft.EventClass = te.trace_event_id
WHERE t.is_default = 1
AND   t.status = 1
AND
(
    ft.StartTime >= CONVERT(datetime, {1})
    OR
    /*#5644 W6: events the trace WROTE after the last one stored, whatever their StartTime. A grow/shrink
      stall starts at StartTime but reaches the file when it ends, by which time the StartTime watermark
      has moved past it. Only rows of the running trace count (an earlier trace's files can be in the
      rollover set, with sequences from a different run); a changed trace is read from its first event.*/
    (
        ft.StartTime >= @current_trace_start
        AND
        (
            (@trace_continues = 1 AND ft.EventSequence > @last_event_sequence)
            OR @trace_continues = 0
        )
    )
)
AND
(
    /*The sp_configure line (msg 15457, an ErrorLog write): kept regardless of the session's database
      context, because a server setting is server-scoped and the trace stamps the row with whatever
      database the operator happened to be in - master, for most - which the exclusions below would
      drop. Its StartTime is the clock the config-change attribution anchors on (#3740).*/
    (te.name = N'ErrorLog' AND ft.Error = 15457)
    OR
    (
        ISNULL(ft.DatabaseID, 0) < 32761 /*exclude contained AG system databases*/{0}
        AND
        (
            ISNULL(ft.DatabaseID, 0) NOT IN (1, 3, 4) /*master, model, msdb*/
            /*#12635: DBCC, audit changes and severe errors are kept from any session. Alter Trace is not: reading
              sys.traces raises it, so this collector would store one for every run of its own.*/
            OR te.name IN (N'Audit Change Audit Event', N'Audit DBCC Event')
            OR (te.name = N'ErrorLog' AND ft.Severity >= 16)
        )
        AND
        (
            /*Server Memory Change events*/
            (te.name LIKE N'%Server Memory Change%')
            OR
            /*Data/Log file auto grow/shrink STALLS (duration over one second only for user databases and shrinks)*/
            (
                ISNULL(ft.Duration, 0) > 1000000
                AND
                (
                    te.name LIKE N'%Data File Auto Grow%'
                    OR te.name LIKE N'%Log File Auto Grow%'
                    OR te.name LIKE N'%Data File Auto Shrink%'
                    OR te.name LIKE N'%Log File Auto Shrink%'
                )
            )
            OR
            /*#10351: tempdb (DatabaseID = 2) Data/Log file auto-grows at ANY duration (including sub-1-second);
              capped per cycle in ReadAsync so a 1 MB autogrowth storm cannot flood default_trace_events.*/
            (
                ft.DatabaseID = 2
                AND
                (
                    te.name LIKE N'%Data File Auto Grow%'
                    OR te.name LIKE N'%Log File Auto Grow%'
                )
            )
            OR
            /*ErrorLog writes (severity gating happens in the significant-set layer, not here)*/
            (te.name = N'ErrorLog')
            OR
            /*Schema DDL (@include_object_ddl gates the whole slice; exclude tempdb and auto-created _WA_ statistics)*/
            (
                @include_object_ddl = 1
                AND ISNULL(ft.DatabaseID, 0) <> 2
                AND ISNULL(ft.ObjectName, N'') NOT LIKE N'[_]WA[_]%'
                AND te.name IN (N'Object:Created', N'Object:Altered', N'Object:Deleted')
                /*#5644 W6: SQL Server writes each DDL twice, EventSubClass 0 (Begin) and 1 (Commit), identical
                  but for EventSequence. Keep the Commit: it is the one that took effect. A rolled-back DDL
                  leaves only its Begin, which the trace shows but nothing changed. NULL stays in case a build
                  writes no subclass.*/
                AND ISNULL(ft.EventSubClass, 1) = 1
            )
            OR
            /*Security audit events (audit-change, DBCC, alter-trace)*/
            (te.name IN (N'Audit Change Audit Event', N'Audit DBCC Event', N'Audit Server Alter Trace Event'))
        )
    )
)
OPTION(RECOMPILE, MAXDOP 1);

        SET @read_attempt = 7; /*read through: leave the loop*/
    END TRY
    BEGIN CATCH
        IF ERROR_NUMBER() <> 568
        OR @read_attempt >= 6
        BEGIN
            THROW;
        END;

        SET @read_attempt = @read_attempt + 1;
        WAITFOR DELAY '00:00:02';
    END CATCH;
END;

SELECT /* PerformanceMonitorLite */
    *
FROM @default_trace_events;

SELECT /* PerformanceMonitorLite */
    current_trace_path = @current_trace_path,
    current_trace_start = @current_trace_start,
    default_trace_enabled = @default_trace_enabled;";

    public override string Name => "default_trace_events";

    public override string TargetTable => "default_trace_events";

    /// <summary>Lite schema names this table's prefix id "default_trace_event_id"; Darling mirrors it.</summary>
    public override string PrefixIdColumnName => "default_trace_event_id";

    /// <summary>
    /// Events at or after the newest collected StartTime are fetched, and rows already stored for that tick are dropped by
    /// EventSequence (<see cref="WatermarkTickSequencesStateKey"/>). Events the trace WROTE after the last recorded EventSequence are
    /// fetched whatever their StartTime (<see cref="TraceSequenceStateKey"/>, #5644 W6), since a stall's StartTime is when it began.
    /// First run has no watermark and collects all on-disk history.
    /// </summary>
    public override string? WatermarkColumn => "event_time";

    /// <summary>#4197 part b: lets the host cache this collector's server-scoped watermark in memory.</summary>
    public override Func<Row, DateTime?>? WatermarkValueAccessor => static row => row.EventTime;

    /// <summary>
    /// The last-seen trace file path (see <see cref="LastTraceFilePathStateKey"/>): the host loads it before the query is built and
    /// persists what this cycle observed once the cycle completes.
    /// </summary>
    public override IReadOnlyList<string> StateKeys { get; } = new[] { LastTraceFilePathStateKey, WatermarkTickSequencesStateKey, TraceSequenceStateKey };

    /// <summary>
    /// Collects on SQL Server, Azure SQL Managed Instance, and AWS RDS. Azure SQL Database (edition 5) has no default trace, a
    /// platform gap gated here.
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) => !target.IsAzureSqlDb;

    public override CollectorQuery BuildQuery(CollectorContext context)
    {
        /* Per-server excluded databases apply to the trace's own NULLABLE DatabaseName — NULL-safe, so
           server-level curated events (Server Memory Change, server-scoped audits/ErrorLog) that carry a
           NULL DatabaseName are KEPT rather than silently dropped by a bare `NOT IN`. Spliced onto its own
           line (empty => nothing added) so the generated T-SQL stays readable. */
        var (exclusionClause, exclusionParameters) = BuildNullSafeDatabaseExclusion(context.ExcludedDatabases);
        var exclusionSplice = exclusionClause.Length == 0 ? string.Empty : "\r\n        " + exclusionClause;

        var text = string.Format(CultureInfo.InvariantCulture, QueryTemplateFormat, exclusionSplice, CutoffExpression);

        /* Cutoff selection (the Dashboard's first-run guard, ported):
             - watermark present            -> steady state, collect newer than it. Already the server's own
                                               clock: the watermark IS a stored event_time (ft.StartTime).
             - watermark null, never succeeded -> TRUE first run, collect ALL on-disk .trc history. A far-past
                                               sentinel, so which clock reads it cannot matter.
             - watermark null, HAS succeeded   -> hot store emptied by retention/archival. NULL here, and the
                                               query's COALESCE supplies the bound from SYSDATETIME() — see
                                               ArchivalEmptyFallbackHours for why the host's UTC clock cannot
                                               express this window against a server-local ft.StartTime. */
        var cutoffTime = context.Watermark
            ?? (context.HasCollectedBefore
                ? (DateTime?)null
                : FirstRunCutoff);

        /* The path this collector read last cycle, or null when it has none — a first run, a host that
           restarted before it could store one, a store upgraded onto this build, or a previous cycle that
           failed. Null binds as DBNull, so the query's `@current_trace_path = @last_trace_path` is UNKNOWN
           and the read takes the whole rollover set: not knowing what you missed is not the same as
           knowing you missed nothing (#1962). */
        context.State.TryGetValue(LastTraceFilePathStateKey, out var lastTracePath);

        /* The trace identity and newest EventSequence from the previous cycle (#5644 W6), or null/null when
           there is none or it does not parse: the query then leaves the sequence rule off and reads the
           whole rollover set, which is the StartTime rule alone, as before. */
        context.State.TryGetValue(TraceSequenceStateKey, out var traceSequenceState);
        TryParseTraceSequence(traceSequenceState, out var lastTraceStartTicks, out var lastEventSequence);
        DateTime? lastTraceStart = lastTraceStartTicks is { } startTicks
            ? new DateTime(startTicks, DateTimeKind.Unspecified)
            : null;

        var parameters = new List<CollectorParameter>(exclusionParameters.Count + 5)
        {
            new("@cutoff_time", cutoffTime, CollectorParameterType.DateTime2),
            new("@last_trace_path", lastTracePath, CollectorParameterType.NVarChar260),
            new("@last_trace_start", lastTraceStart, CollectorParameterType.DateTime2),
            new("@last_event_sequence", lastEventSequence, CollectorParameterType.BigInt),
            /* Operator toggle mirroring the Dashboard proc's @include_object_events: 1 keeps the Object DDL
               slice (today's behavior), 0 drops it so a create/drop-happy workload can't flood the tab. */
            new("@include_object_ddl", context.CollectSchemaChangeEvents ? 1 : 0, CollectorParameterType.Int32),
        };
        parameters.AddRange(exclusionParameters);

        return new CollectorQuery(text, parameters);
    }

    /// <summary>
    /// The NULL-safe per-server excluded-database predicate for the trace's nullable <c>DatabaseName</c>. Server-level events carry a
    /// NULL DatabaseName, and a bare <c>NOT IN (...)</c> evaluates NULL to UNKNOWN and would drop the whole category whenever any
    /// database is excluded, so NULL rows are kept (<c>ft.DatabaseName IS NULL OR ...</c>). The shared
    /// <see cref="DatabaseExclusionFilter"/> clause is not used as is, because its other callers filter a non-nullable column. Only its
    /// terms are reused, so a name and a #9050 pattern mean the same here as in every other collector.
    /// </summary>
    internal static (string Clause, List<CollectorParameter> Parameters) BuildNullSafeDatabaseExclusion(
        IReadOnlyList<string> excludedDatabaseNames)
    {
        /* The shared builder's terms (exact names and #9050 patterns), wrapped in the NULL arm. A list with no
           pattern is one term, so its text is what it was before patterns existed. */
        var (terms, parameters) = DatabaseExclusionFilter.BuildTerms(excludedDatabaseNames, "ft.DatabaseName");
        if (terms.Count == 0)
        {
            return (string.Empty, parameters);
        }

        var kept = terms.Count == 1 ? terms[0] : "(" + string.Join(" AND ", terms) + ")";
        return ($"AND (ft.DatabaseName IS NULL OR {kept})", parameters);
    }

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("event_time", CollectorColumnType.Timestamp),
        new CollectorColumn("event_name", CollectorColumnType.Varchar),
        new CollectorColumn("event_class", CollectorColumnType.Integer),
        new CollectorColumn("spid", CollectorColumnType.Integer),
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("database_id", CollectorColumnType.Integer),
        new CollectorColumn("login_name", CollectorColumnType.Varchar),
        new CollectorColumn("host_name", CollectorColumnType.Varchar),
        new CollectorColumn("application_name", CollectorColumnType.Varchar),
        new CollectorColumn("object_name", CollectorColumnType.Varchar),
        new CollectorColumn("filename", CollectorColumnType.Varchar),
        new CollectorColumn("integer_data", CollectorColumnType.BigInt),
        new CollectorColumn("integer_data_2", CollectorColumnType.BigInt),
        new CollectorColumn("text_data", CollectorColumnType.Varchar),
        new CollectorColumn("session_login_name", CollectorColumnType.Varchar),
        new CollectorColumn("error_number", CollectorColumnType.Integer),
        new CollectorColumn("severity", CollectorColumnType.Integer),
        new CollectorColumn("state", CollectorColumnType.Integer),
        new CollectorColumn("event_sequence", CollectorColumnType.BigInt),
        new CollectorColumn("duration_us", CollectorColumnType.BigInt),
        new CollectorColumn("end_time", CollectorColumnType.Timestamp),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();
        /* #4348: the statement text goes through the statement filter where it first enters a row. */
        var scrub = context.BeginStatementScrub();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row
            {
                EventTime = reader.IsDBNull(0) ? null : reader.GetDateTime(0),
                EventName = reader.IsDBNull(1) ? null : reader.GetString(1),
                EventClass = reader.IsDBNull(2) ? null : Convert.ToInt32(reader.GetValue(2), CultureInfo.InvariantCulture),
                Spid = reader.IsDBNull(3) ? null : Convert.ToInt32(reader.GetValue(3), CultureInfo.InvariantCulture),
                DatabaseName = reader.IsDBNull(4) ? null : reader.GetString(4),
                DatabaseId = reader.IsDBNull(5) ? null : Convert.ToInt32(reader.GetValue(5), CultureInfo.InvariantCulture),
                LoginName = reader.IsDBNull(6) ? null : reader.GetString(6),
                HostName = reader.IsDBNull(7) ? null : reader.GetString(7),
                ApplicationName = reader.IsDBNull(8) ? null : reader.GetString(8),
                ObjectName = reader.IsDBNull(9) ? null : reader.GetString(9),
                Filename = reader.IsDBNull(10) ? null : reader.GetString(10),
                IntegerData = reader.IsDBNull(11) ? null : Convert.ToInt64(reader.GetValue(11), CultureInfo.InvariantCulture),
                IntegerData2 = reader.IsDBNull(12) ? null : Convert.ToInt64(reader.GetValue(12), CultureInfo.InvariantCulture),
                TextData = reader.IsDBNull(13) ? null : scrub.Text(reader.GetString(13)),
                SessionLoginName = reader.IsDBNull(14) ? null : reader.GetString(14),
                ErrorNumber = reader.IsDBNull(15) ? null : Convert.ToInt32(reader.GetValue(15), CultureInfo.InvariantCulture),
                Severity = reader.IsDBNull(16) ? null : Convert.ToInt32(reader.GetValue(16), CultureInfo.InvariantCulture),
                State = reader.IsDBNull(17) ? null : Convert.ToInt32(reader.GetValue(17), CultureInfo.InvariantCulture),
                EventSequence = reader.IsDBNull(18) ? null : Convert.ToInt64(reader.GetValue(18), CultureInfo.InvariantCulture),
                DurationUs = reader.IsDBNull(19) ? null : Convert.ToInt64(reader.GetValue(19), CultureInfo.InvariantCulture),
                EndTime = reader.IsDBNull(20) ? null : reader.GetDateTime(20),
            });
        }

        /* The batch's SECOND result set: the trace file path this read actually used, recorded for the
           next cycle's rollover comparison (#1962). Read here, off the payload, because the cycles that
           depend on it hardest are the ones that returned no rows at all — a quiet server still has to
           notice its trace rolled. A missing/NULL path (no running default trace) records nothing, which
           leaves the next cycle on the safe fallback. */
        DateTime? traceStart = null;
        var haveTail = await reader.NextResultAsync(cancellationToken)
            && await reader.ReadAsync(cancellationToken);

        /* #9107: no running default trace, and the server's own setting says it is turned off (a third column; a tail without it, or a
           NULL, is unknown and says nothing). A count, not a verdict: the readers derive "needs setup" from it on every call. */
        if (haveTail
            && reader.IsDBNull(0)
            && reader.FieldCount > 2
            && !reader.IsDBNull(2)
            && Convert.ToInt32(reader.GetValue(2), CultureInfo.InvariantCulture) == 0)
        {
            context.Measure(DefaultTraceOffMeasurementLabel, 1);
        }

        if (haveTail && !reader.IsDBNull(0))
        {
            context.PendingState[LastTraceFilePathStateKey] = reader.GetString(0);

            /* The running trace's identity (sys.traces.start_time), read in the same statement batch as the
               path and the rows. A trailing set without the column records no identity (#5644 W6). */
            if (reader.FieldCount > 1 && !reader.IsDBNull(1))
            {
                traceStart = reader.GetDateTime(1);
            }
        }

        /* Newest first, as the query's ORDER BY ft.StartTime DESC used to deliver. The server no longer sorts: that
           Sort asked for a memory grant a small server could not give, and the cycle timed out waiting for it (#6304).
           The host sorts the rows it already holds. A stable sort, so events of one tick stay in file order. */
        rows = rows.OrderByDescending(static row => row.EventTime).ToList();

        RecordTraceSequence(rows, traceStart, context);
        rows = DropStoredWatermarkTickRows(rows, context);
        return CapSubSecondTempDbAutoGrows(rows, context);
    }

    /// <summary>
    /// #10351: identifies a sub-1-second <c>tempdb</c> (<c>DatabaseID = 2</c>) Data/Log File Auto Grow row, the complement of the SQL
    /// stall predicate (<c>ISNULL(ft.Duration, 0) &gt; 1000000</c>), so longer rows are never subject to the cap.
    /// </summary>
    internal static bool IsSubSecondTempDbAutoGrow(Row row)
    {
        if (row.DatabaseId != 2)
        {
            return false;
        }

        if ((row.DurationUs ?? 0) > SubSecondDurationThresholdUs)
        {
            return false;
        }

        if (row.EventClass is 92 or 93)
        {
            return true;
        }

        return row.EventName is not null
            && (row.EventName.Contains("Data File Auto Grow", StringComparison.OrdinalIgnoreCase)
                || row.EventName.Contains("Log File Auto Grow", StringComparison.OrdinalIgnoreCase));
    }

    /// <summary>
    /// #10351: caps sub-1-second <c>tempdb</c> auto-grow rows per cycle (keeping the newest
    /// <see cref="MaxSubSecondTempDbAutoGrowRowsPerCycle"/> and dropping the oldest excess). It runs AFTER
    /// <see cref="RecordTraceSequence"/> and <see cref="DropStoredWatermarkTickRows"/> on the newest-first list, so the
    /// <see cref="TraceSequenceStateKey"/> and <see cref="WatermarkTickSequencesStateKey"/> state already cover the dropped rows, the
    /// stored <c>MAX(event_time)</c> watermark equals the newest read <c>EventTime</c>, and dropped rows are never re-read. Other
    /// events and &gt; 1 s <c>tempdb</c> stalls are never dropped.
    /// </summary>
    private static List<Row> CapSubSecondTempDbAutoGrows(List<Row> rows, CollectorContext context)
    {
        int subSecondTempDbKept = 0;
        int dropped = 0;
        List<Row>? kept = null;

        for (int i = 0; i < rows.Count; i++)
        {
            var row = rows[i];
            if (IsSubSecondTempDbAutoGrow(row))
            {
                if (subSecondTempDbKept >= MaxSubSecondTempDbAutoGrowRowsPerCycle)
                {
                    if (kept is null)
                    {
                        kept = new List<Row>(rows.Count);
                        for (int j = 0; j < i; j++)
                        {
                            kept.Add(rows[j]);
                        }
                    }

                    dropped++;
                    continue;
                }

                subSecondTempDbKept++;
            }

            kept?.Add(row);
        }

        if (dropped > 0)
        {
            context.Measure(SubSecondTempDbAutoGrowsDroppedMeasurement, dropped);
        }

        return kept ?? rows;
    }

    /// <summary>
    /// #5644 W6: records the running trace's identity and the newest EventSequence read from it (see <see cref="TraceSequenceStateKey"/>).
    /// Only rows whose StartTime is at or after the trace's start count, because an earlier trace's files carry sequences from another
    /// run. The sequence never moves backwards within one trace. A new trace read to the end with no curated row records sequence 0, and
    /// a first record with no row records the identity alone, which keeps the sequence rule off.
    /// </summary>
    private static void RecordTraceSequence(List<Row> rows, DateTime? traceStart, CollectorContext context)
    {
        if (traceStart is not { } start)
        {
            return;
        }

        long? newest = null;
        foreach (var row in rows)
        {
            if (row.EventTime is { } time && time >= start && row.EventSequence is { } sequence
                && (newest is null || sequence > newest.Value))
            {
                newest = sequence;
            }
        }

        context.State.TryGetValue(TraceSequenceStateKey, out var stored);
        bool haveStored = TryParseTraceSequence(stored, out var storedStartTicks, out var storedSequence)
            && storedStartTicks.HasValue;
        bool sameTrace = haveStored && storedStartTicks == start.Ticks;

        long? recorded;
        if (sameTrace)
        {
            recorded = storedSequence is { } known && (newest is null || known > newest.Value) ? known : newest;
        }
        else if (haveStored)
        {
            /* A different trace than the one the stored sequence came from: its events are read from the
               first one, so with none curated the bound is 0, not "unknown". */
            recorded = newest ?? 0;
        }
        else
        {
            recorded = newest;
        }

        context.PendingState[TraceSequenceStateKey] =
            start.Ticks.ToString(CultureInfo.InvariantCulture) + ":"
            + (recorded is { } value ? value.ToString(CultureInfo.InvariantCulture) : string.Empty);
    }

    /// <summary>
    /// Parses <see cref="TraceSequenceStateKey"/> (<c>"ticks:sequence"</c>, sequence optional). False and both
    /// outputs null for absent or malformed text, which every caller treats as "no stored identity".
    /// </summary>
    private static bool TryParseTraceSequence(string? value, out long? startTicks, out long? sequence)
    {
        startTicks = null;
        sequence = null;
        if (string.IsNullOrEmpty(value))
        {
            return false;
        }

        int colon = value.IndexOf(':', StringComparison.Ordinal);
        if (colon <= 0
            || !long.TryParse(value.AsSpan(0, colon), NumberStyles.None, CultureInfo.InvariantCulture, out var ticks)
            || ticks < DateTime.MinValue.Ticks || ticks > DateTime.MaxValue.Ticks)
        {
            return false;
        }

        var tail = value.AsSpan(colon + 1);
        long parsedSequence = 0;
        if (!tail.IsEmpty && !long.TryParse(tail, NumberStyles.None, CultureInfo.InvariantCulture, out parsedSequence))
        {
            return false;
        }

        startTicks = ticks;
        sequence = tail.IsEmpty ? null : parsedSequence;
        return true;
    }

    /// <summary>
    /// #5644 W6: the query reads at-or-after the watermark tick, so rows already stored for that tick come back with any new event of
    /// the same tick. Drops exactly the stored ones (same tick, EventSequence in the recorded state) and records this cycle's
    /// newest-tick sequences. A row with no EventSequence is kept: a repeat beats a lost event.
    /// </summary>
    private static List<Row> DropStoredWatermarkTickRows(List<Row> rows, CollectorContext context)
    {
        context.State.TryGetValue(WatermarkTickSequencesStateKey, out var stored);
        var storedSequences = TryParseTickSequences(stored, out var storedTicks, out var parsed)
            ? parsed
            : new HashSet<long>();
        long? watermarkTicks = context.Watermark?.Ticks;
        bool storedIsForWatermark = watermarkTicks.HasValue && storedTicks == watermarkTicks.Value;

        var kept = new List<Row>(rows.Count);
        long newestTicks = long.MinValue;
        foreach (var row in rows)
        {
            if (row.EventTime is not { } time)
            {
                kept.Add(row);
                continue;
            }

            newestTicks = Math.Max(newestTicks, time.Ticks);
            bool alreadyStored = storedIsForWatermark
                && time.Ticks == watermarkTicks!.Value
                && row.EventSequence is { } sequence
                && storedSequences.Contains(sequence);
            if (!alreadyStored)
            {
                kept.Add(row);
            }
        }

        if (newestTicks != long.MinValue)
        {
            /* Every sequence this cycle read at the newest tick, dropped ones included, plus the earlier ones
               when that tick is still the stored one (a rolled-over trace may no longer return them). */
            var newest = new SortedSet<long>();
            foreach (var row in rows)
            {
                if (row.EventTime is { } t && t.Ticks == newestTicks && row.EventSequence is { } q)
                {
                    newest.Add(q);
                }
            }

            if (storedIsForWatermark && newestTicks == watermarkTicks!.Value)
            {
                newest.UnionWith(storedSequences);
            }

            context.PendingState[WatermarkTickSequencesStateKey] =
                newestTicks.ToString(CultureInfo.InvariantCulture) + ":"
                + string.Join(",", newest.Select(static v => v.ToString(CultureInfo.InvariantCulture)));
        }

        return kept;
    }

    private static bool TryParseTickSequences(string? value, out long ticks, out HashSet<long> sequences)
    {
        ticks = 0;
        sequences = new HashSet<long>();
        if (string.IsNullOrEmpty(value))
        {
            return false;
        }

        int colon = value.IndexOf(':', StringComparison.Ordinal);
        if (colon <= 0 || !long.TryParse(value.AsSpan(0, colon), NumberStyles.None, CultureInfo.InvariantCulture, out ticks))
        {
            return false;
        }

        foreach (var part in value.Substring(colon + 1).Split(',', StringSplitOptions.RemoveEmptyEntries))
        {
            if (!long.TryParse(part, NumberStyles.Integer, CultureInfo.InvariantCulture, out var sequence))
            {
                sequences.Clear();
                return false;
            }

            sequences.Add(sequence);
        }

        return true;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.EventTime)          /* event_time TIMESTAMP (watermark) */
            .Value(row.EventName)          /* event_name VARCHAR */
            .Value(row.EventClass)         /* event_class INTEGER */
            .Value(row.Spid)               /* spid INTEGER */
            .Value(row.DatabaseName)       /* database_name VARCHAR */
            .Value(row.DatabaseId)         /* database_id INTEGER */
            .Value(row.LoginName)          /* login_name VARCHAR */
            .Value(row.HostName)           /* host_name VARCHAR */
            .Value(row.ApplicationName)    /* application_name VARCHAR */
            .Value(row.ObjectName)         /* object_name VARCHAR */
            .Value(row.Filename)           /* filename VARCHAR */
            .Value(row.IntegerData)        /* integer_data BIGINT */
            .Value(row.IntegerData2)       /* integer_data_2 BIGINT */
            .Value(row.TextData)           /* text_data VARCHAR */
            .Value(row.SessionLoginName)   /* session_login_name VARCHAR */
            .Value(row.ErrorNumber)        /* error_number INTEGER */
            .Value(row.Severity)           /* severity INTEGER */
            .Value(row.State)              /* state INTEGER */
            .Value(row.EventSequence)      /* event_sequence BIGINT */
            .Value(row.DurationUs)         /* duration_us BIGINT */
            .Value(row.EndTime);           /* end_time TIMESTAMP */
    }

    /// <summary>
    /// #5980: one caller sighting for the row's login, host, application and database. A trace event has no query_hash and its text is
    /// not a query's, so there is no hash sighting or text sample. Null when the row names no login, host or application.
    /// </summary>
    public override IReadOnlyList<QueryTagSighting>? DescribeQueryTagSightings(Row row)
        => QueryTagSightings.Collect(
            QueryTagSightings.Caller(row.DatabaseName, row.ApplicationName, row.LoginName, row.HostName, null));
}
