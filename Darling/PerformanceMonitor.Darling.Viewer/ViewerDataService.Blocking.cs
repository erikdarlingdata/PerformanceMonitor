/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Blocked Process Reports grid's rows, and where a read that filled its own cap stops the grid being complete
/// (<see cref="ViewerDataService.ReadRecentBlockedProcessReportsAsync"/>, #4966).
/// </summary>
/// <param name="Rows">The merged rows, newest first, at most <see cref="ViewerDataService.BlockedProcessReportsRowCap"/>.</param>
/// <param name="CappedSourceStartUtc">The oldest event time the XE read or the DMV read returned, for the one that returned a
/// full page (the later, when both did): the older reports of that read are not in the grid, whatever the merged count is.
/// Null when neither read filled its cap.</param>
public sealed record ViewerBlockedProcessReportsRead(List<ViewerBlockedProcessRow> Rows, DateTime? CappedSourceStartUtc);

/// <summary>
/// The Blocking-tab grid row — widened to Lite parity (W1e). All alert-consumed members (event time,
/// database, SPID pair, wait/lock, the query pair, report XML, contentious object, Source) live on the
/// shared <see cref="BlockedProcessAlertRow"/> base — the same shape Lite's grid row derives from — so
/// the viewer's store reads flow through the shared XE→DMV fallback merge
/// (<see cref="BlockedProcessReportMerge"/>) without a mapping copy. The grid-display extras below mirror
/// Lite's <c>BlockedProcessReportRow</c> exactly. event_time is stored naive-UTC (the XE @timestamp is
/// UTC; the DMV snapshot stamps the collector's UTC collection time), so <see cref="EventTimeLocal"/>
/// converts to viewer-local like every other collection_time — Lite's per-server
/// <c>ServerTimeHelper.FormatServerTime</c> becomes <see cref="ViewerTimeHelper.ForDisplay"/> (the
/// viewer's mode-aware Server/Local/UTC text conversion).
/// </summary>
public sealed class ViewerBlockedProcessRow : BlockedProcessAlertRow
{
    public DateTime CollectionTime { get; set; }
    public int BlockedEcid { get; set; }
    public int BlockingEcid { get; set; }
    public int? MonitorLoop { get; set; }

    public string WaitResource { get; set; } = "";
    public string BlockedStatus { get; set; } = "";
    public string BlockedIsolationLevel { get; set; } = "";
    public long BlockedLogUsed { get; set; }
    public int BlockedTransactionCount { get; set; }
    public string BlockedClientApp { get; set; } = "";
    public string BlockedHostName { get; set; } = "";
    public string BlockedLoginName { get; set; } = "";
    public string BlockingStatus { get; set; } = "";
    public string BlockingIsolationLevel { get; set; } = "";
    public string BlockingClientApp { get; set; } = "";
    public string BlockingHostName { get; set; } = "";
    public string BlockingLoginName { get; set; } = "";
    public string BlockedTransactionName { get; set; } = "";
    public string BlockingTransactionName { get; set; } = "";
    public DateTime? BlockedLastTranStarted { get; set; }
    public DateTime? BlockingLastTranStarted { get; set; }
    public DateTime? BlockedLastBatchStarted { get; set; }
    public DateTime? BlockingLastBatchStarted { get; set; }
    public DateTime? BlockedLastBatchCompleted { get; set; }
    public DateTime? BlockingLastBatchCompleted { get; set; }
    public int BlockedPriority { get; set; }
    public int BlockingPriority { get; set; }

    /* #5632 part 4: the head blocker's session. The login and last-request-end times and the log bytes are DMV-snapshot rows only (null on an XE report row unless a same-minute DMV row for
       the pair was folded into it, and on a row captured before the columns existed). The open transaction count (#7497) is also on a report row, from the report's trancount for the
       blocking process, and a folded DMV value fills it only when it is null. The two times are the monitored server's own clock, stored raw. */
    public DateTime? BlockingLoginTime { get; set; }
    public DateTime? BlockingLastRequestEndTime { get; set; }
    public int? BlockingOpenTransactionCount { get; set; }
    public long? BlockingTranLogBytesUsed { get; set; }

    /// <inheritdoc/>
    public override void FillHeadEvidenceFrom(BlockedProcessAlertRow dmvRow)
    {
        if (dmvRow is not ViewerBlockedProcessRow dmv) return;
        BlockingLastTranStarted ??= dmv.BlockingLastTranStarted;
        BlockingLoginTime ??= dmv.BlockingLoginTime;
        BlockingLastRequestEndTime ??= dmv.BlockingLastRequestEndTime;
        BlockingOpenTransactionCount ??= dmv.BlockingOpenTransactionCount;
        BlockingTranLogBytesUsed ??= dmv.BlockingTranLogBytesUsed;
    }

    /// <summary>When the head blocker's session signed in, rendered as the server's clock (the stored value is not UTC); empty for NULL.</summary>
    public string BlockingLoginTimeLocal => ViewerDataService.FormatServerClock(BlockingLoginTime);

    /// <summary>When the head blocker's last request ended, rendered as the server's clock; empty for NULL.</summary>
    public string BlockingLastRequestEndTimeLocal => ViewerDataService.FormatServerClock(BlockingLastRequestEndTime);

    /// <summary>The head blocker's open transaction count; empty for NULL, never 0.</summary>
    public string BlockingOpenTransactionCountText => BlockingHeadEvidenceText.FormatCount(BlockingOpenTransactionCount);

    /// <summary>The head blocker's transaction log used in KB / MB / GB; empty for NULL. The column sorts on <see cref="BlockingTranLogBytesUsed"/>.</summary>
    public string BlockingTranLogBytesUsedText => BlockingHeadEvidenceText.FormatLogBytes(BlockingTranLogBytesUsed);

    /// <summary>The stored naive-UTC event time in the viewer machine's local time (Lite's grid format).</summary>
    public string EventTimeLocal
        => EventTime is { } eventTime ? ViewerTimeHelper.FormatForDisplay(eventTime, "yyyy-MM-dd HH:mm:ss") : "";

    /// <summary>Lite's wait-time rendering: sub-second in ms, else one-decimal seconds.</summary>
    public string WaitTimeFormatted => ViewerDataService.FormatWaitTime(WaitTimeMs);

    /// <summary>Lite's long-block tint threshold: over 30 seconds waiting.</summary>
    public bool IsLongBlock => WaitTimeMs > 30000;

    /// <summary>
    /// The blocked / blocking query plans the Darling collector resolved BEST-EFFORT alongside the report
    /// (blocked_process_reports.blocked_query_plan_xml / blocking_query_plan_xml, #1368 / V7 — from the
    /// report's sql_handle via dm_exec_query_stats → dm_exec_text_query_plan, only when the host sets
    /// CapturePlanXml; often NULL, and always NULL on the DMV-snapshot fallback rows and under Lite). The
    /// Has* flags gate the two "View Plan" context items per row so a plan-less row shows them disabled
    /// rather than shown-and-failed. The XML rides in-row (like blocked_process_report_xml already does),
    /// so "View Plan" opens it with no second fetch.
    /// </summary>
    public string? BlockedQueryPlanXml { get; set; }
    public string? BlockingQueryPlanXml { get; set; }
    public bool HasBlockedQueryPlan => !string.IsNullOrEmpty(BlockedQueryPlanXml);
    public bool HasBlockingQueryPlan => !string.IsNullOrEmpty(BlockingQueryPlanXml);

    /* HasReportXml is inherited from BlockedProcessAlertRow (same expression over the same base
       BlockedProcessReportXml). The viewer gates the "Fetch Live Plan" items on it: the report XML's
       executionStack frames carry the sql_handle those items key on, so a DMV-snapshot fallback row
       (which has no report XML) shows them disabled. */
}

public sealed partial class ViewerDataService
{
    /// <summary>
    /// The XE blocked-process-report read — Lite's <c>GetRecentBlockedProcessReportsAsync</c> full
    /// 37-column SELECT ported to Postgres, including <c>blocked_process_report_xml</c> (the block-chain /
    /// XML-save surface needs it) and the two BEST-EFFORT plan columns (#1368 / V7) the grid's "View Plan"
    /// items open. Same WHERE / ORDER BY event_time DESC / LIMIT 200 semantics.
    ///
    /// <para>Reads the BASE <c>blocked_process_reports</c> table, not <c>v_blocked_process_reports</c>
    /// (deliberate divergence from the other blocking reads' v_-view twinning): the V7 plan columns are
    /// projected reliably only by the base table. Postgres pins <c>SELECT *</c> in a view to the column
    /// list at view-creation time (V4, before V7 added the plan columns), and V8 only <c>ALTER VIEW … SET
    /// SCHEMA</c>s the view (it never re-creates it) — so on a store upgraded across the V7 boundary the
    /// view would not expose the plan columns and this read would fail. The plan columns are Darling-only
    /// (Lite's DuckDB view has no such column), so a plan-carrying read was never twinnable with Lite
    /// anyway. The shared alert read (<c>DarlingAlertReadAdapter</c>) already reads this base table.</para>
    /// $1 server_id, $2 window start, $3 window end (naive UTC), $4 database filter. Windows on the report's
    /// own <c>event_time</c> (when it happened), like <see cref="BlockingPairRowsSql"/> and Lite, so "last 4
    /// hours" lists the same reports everywhere. $5 is the <see cref="EventWindowFloor"/> for $2 — the table is
    /// a hypertable partitioned on <c>collection_time</c>, and an event collected late is still inside the
    /// window, so the floor has no upper bound.
    /// </summary>
    public const string BlockedProcessReportsSql = """
        SELECT
            collection_time,
            event_time,
            database_name,
            blocked_spid,
            blocked_ecid,
            blocking_spid,
            blocking_ecid,
            wait_time_ms,
            wait_resource,
            lock_mode,
            blocked_status,
            blocked_isolation_level,
            blocked_log_used,
            blocked_transaction_count,
            blocked_client_app,
            blocked_host_name,
            blocked_login_name,
            blocked_sql_text,
            blocking_status,
            blocking_isolation_level,
            blocking_client_app,
            blocking_host_name,
            blocking_login_name,
            blocking_sql_text,
            blocked_process_report_xml,
            blocked_transaction_name,
            blocking_transaction_name,
            blocked_last_tran_started,
            blocking_last_tran_started,
            blocked_last_batch_started,
            blocking_last_batch_started,
            blocked_last_batch_completed,
            blocking_last_batch_completed,
            blocked_priority,
            blocking_priority,
            contentious_object,
            monitor_loop,
            blocked_query_plan_xml,
            blocking_query_plan_xml,
            blocking_open_transaction_count
        FROM blocked_process_reports
        WHERE server_id = $1
        AND   event_time > $2
        AND   event_time <= $3
        AND   collection_time >= $5
        AND   ($4::text[] IS NULL OR database_name = ANY($4))
        ORDER BY event_time DESC
        LIMIT 200
        """;

    /// <summary>
    /// The always-on DMV blocking-snapshot fallback read for the grid — Lite's
    /// <c>AppendDmvBlockedProcessGridRowsAsync</c> 19-column SELECT ported to Postgres
    /// (dmv_blocking_snapshots carries no report XML). Same parameters as
    /// <see cref="BlockedProcessReportsSql"/>.
    /// </summary>
    public const string DmvBlockingSnapshotsSql = """
        SELECT
            collection_time,
            event_time,
            database_name,
            blocked_spid,
            blocked_ecid,
            blocking_spid,
            blocking_ecid,
            wait_time_ms,
            lock_mode,
            blocking_status,
            contentious_object,
            blocked_sql_text,
            blocking_sql_text,
            blocked_login_name,
            blocked_host_name,
            blocked_client_app,
            blocked_last_tran_started,
            blocking_last_tran_started,
            monitor_loop,
            blocking_login_name,
            blocking_host_name,
            blocking_client_app,
            blocking_login_time,
            blocking_last_request_end_time,
            blocking_open_transaction_count,
            blocking_tran_log_bytes_used
        FROM v_dmv_blocking_snapshots
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   ($4::text[] IS NULL OR database_name = ANY($4))
        ORDER BY event_time DESC
        LIMIT 200
        """;

    /// <summary>
    /// The pair-row read for the block-chain viewer — Lite's <c>GetBlockingPairRowsAsync</c> ported to
    /// Postgres, built from the shared <see cref="PgBlockingPairRowQuery"/> column fragments (the same
    /// source of truth the Darling drill-down + fact collectors use, so the apex and column order can't
    /// drift). Selects the full SQL text (the chain viewer renders it). <see cref="PgBlockingPairRowQuery.SpidFilter"/>
    /// drops the missing-blocker sentinel so no consumer invents a SPID-0 apex. $4 is the
    /// <see cref="EventWindowFloor"/> for $2 — <c>v_blocked_process_reports</c> is a hypertable partitioned on
    /// <c>collection_time</c>, which this event-time window alone gives the planner nothing to exclude a
    /// chunk on (#4229); the floor lets it skip every chunk older than the window, without being able to
    /// drop a row (an event is collected after it happens).
    /// </summary>
    public const string BlockingPairRowsSql = PgBlockingPairRowQuery.WindowRowsSql;

    /// <summary>
    /// Recent blocked-process events for one server — XE-preferred with the always-on DMV
    /// snapshot as fallback, merged through the shared <see cref="BlockedProcessReportMerge"/>
    /// (keep every XE row; append a DMV row only when no XE row covers the same
    /// blocked/blocker SPID pair within the same minute; re-cap to the 200 newest) — EXACTLY
    /// the alert path's semantics, on the shared row shape.
    /// </summary>
    public async Task<List<ViewerBlockedProcessRow>> GetRecentBlockedProcessReportsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default) =>
        (await ReadRecentBlockedProcessReportsAsync(serverId, startUtc, endUtc, databaseNames, cancellationToken)).Rows;

    /// <summary>
    /// The grid's rows (<see cref="GetRecentBlockedProcessReportsAsync"/>) and where the grid stops being complete when one
    /// of the two reads behind it filled its own cap (#4966). Each read keeps its newest 200 rows, and the merge then drops
    /// the DMV rows an XE report already covers and the DMV rows that repeat a pair within a minute, so the merged list can
    /// hold fewer than 200 rows while the DMV read stopped at its LIMIT and left older reports out. The count of the merged
    /// list cannot show that, so each read's own count is checked here, before the merge
    /// (<see cref="ViewerEventDataStart.CappedSourceStart"/>).
    /// </summary>
    public async Task<ViewerBlockedProcessReportsRead> ReadRecentBlockedProcessReportsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default)
    {
        var items = await ReadBlockedProcessRowsAsync(serverId, startUtc, endUtc, databaseNames, cancellationToken);
        var dmvItems = await ReadDmvBlockedProcessRowsAsync(serverId, startUtc, endUtc, databaseNames, cancellationToken);

        var cappedSourceStart = ViewerEventDataStart.CappedSourceStart(
            BlockedProcessReportsRowCap, items.Select(r => r.EventTime).ToList(), dmvItems.Select(r => r.EventTime).ToList());

        BlockedProcessReportMerge.AppendDmvFallbackRows(items, dmvItems);

        return new ViewerBlockedProcessReportsRead(items, cappedSourceStart);
    }

    /// <summary>The grid's row cap: the newest 200 reports, after the DMV fallback rows are merged in. The SQL's own LIMIT is the same number.</summary>
    public const int BlockedProcessReportsRowCap = BlockedProcessReportMerge.DefaultCap;

    /// <summary>
    /// Where this server's coverage of the Blocked Process Reports grid starts for the window, through the shared probe
    /// (<see cref="DataWindowFloor"/>): the later of its first collection and the table's retention edge, or its first
    /// row in the window if that is earlier (#4966). The grid is fed by two collectors, the XE blocked_process_reports
    /// table and the always-on DMV snapshots beside it, which stand in for it when XE collection is off (a server whose
    /// blocked process threshold is unset); the coverage is the EARLIER of the two, so a server with only the DMV
    /// collector running does not read as uncovered, and one whose DMV rows are quiet at the start does not read as cut.
    /// The grid windows on the report's own event time, which can reach before the coverage (the server's first
    /// collection stores its history), so the caller names the earlier of this and the earliest report it shows
    /// (<see cref="ViewerEventDataStart.Of"/>). Null when neither collector holds a row or a logged run in the window, and
    /// when the window lies wholly before both coverages. A probe that throws throws here, so the caller's notice hides.
    /// </summary>
    public async Task<DateTime?> GetBlockedProcessReportsDataStartAsync(int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        /* The two probes run side by side, so the deadline each is handed is priced for two reads in flight. */
        using var readFanOut = ViewerReadFanOut.Of(2);
        var xe = DataWindowFloor.GetForServerAsync(_dataSource, DataWindowFloor.Source.ForCollectorTable("blocked_process_reports"), serverId, startUtc, endUtc,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
        var dmv = DataWindowFloor.GetForServerAsync(_dataSource, DataWindowFloor.Source.ForCollectorTable("dmv_blocking_snapshots"), serverId, startUtc, endUtc,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);

        var answers = await Task.WhenAll(xe, dmv);

        return answers.Where(a => a is not null).Min();
    }

    /// <summary>
    /// Whether the XE blocked_process_reports source holds a report in the window: the same predicate the Blocking charts' reads
    /// use for their <c>bpr</c> arm (event time in the window, the event-window floor on collection time, the database filter,
    /// and <see cref="BlockingWaits.NotSelfWaitSql"/>: a parallel query waiting on itself is not blocking, #6705), so true here
    /// means the charts draw from XE rows and not from the DMV fallback beside them.
    /// </summary>
    public const string BlockedProcessReportsInWindowSql = $"""
        SELECT EXISTS (
            SELECT 1
            FROM v_blocked_process_reports
            WHERE server_id = $1 AND event_time > $2 AND event_time <= $3
            AND   collection_time >= $5
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            AND   {PerformanceMonitor.Common.BlockingWaits.NotSelfWaitSql}
        )
        """;

    /// <summary>Whether the XE blocked-process-report source has a report in the window for the optional database filter (see <see cref="BlockedProcessReportsInWindowSql"/>).</summary>
    public async Task<bool> HasBlockedProcessReportsInWindowAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(BlockedProcessReportsInWindowSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddBlockingParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(startUtc) });
        return await command.ExecuteScalarAsync(ViewerReadScope.Effective(cancellationToken)) is true;
    }

    /// <summary>
    /// Where the Blocking charts' data starts for the window (#5098). The Trends, Stats and Overview-lane reads draw from the XE
    /// table when it holds a report in the window and from the DMV snapshots only when it holds none, so when it does the XE
    /// collector alone names the start (its first logged run, or its earliest report in the window if that is earlier): the DMV
    /// collector's longer history is not what the chart shows. With no XE report in the window it is the grid's two-source probe
    /// (<see cref="GetBlockedProcessReportsDataStartAsync"/>). A window that starts before the collection log's horizon falls back
    /// to the XE table rule, since the log cannot prove a first run that far back. The existence check and the probe run one after
    /// the other, so the caller's fan-out count is unchanged. A check or probe that throws throws here.
    /// </summary>
    public async Task<DateTime?> GetBlockingChartDataStartAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default)
    {
        /* A window no longer than the truncation slack can never get a note: no query runs for it (the probe it replaces answers null too). */
        if (endUtc - startUtc <= DurationTrendRouting.TruncationSlack)
            return null;

        if (!await HasBlockedProcessReportsInWindowAsync(serverId, startUtc, endUtc, databaseNames, cancellationToken))
            return await GetBlockedProcessReportsDataStartAsync(serverId, startUtc, endUtc, cancellationToken);

        /* The run log keeps CollectionLogRetentionDays, so a window that starts before its horizon cannot prove a first run: the log's
           oldest run is its purge edge, not the collector's start, and a store that keeps the XE table longer would get a false notice.
           There the old table rule answers, as the grid's probe does. */
        if (startUtc < DarlingRetentionHorizons.CollectionLogHorizon(DateTime.UtcNow))
            return await DataWindowFloor.GetForServerAsync(_dataSource, DataWindowFloor.Source.ForCollectorTable("blocked_process_reports"), serverId, startUtc, endUtc,
                ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);

        /* The XE collector's own start, not the table rule of DataWindowFloor.Source.ForCollectorTable or the run rule of ForCollectorRuns:
           both answer the later of the retention edge and the server's registration, so a long-registered server reads covered however
           late the collector began. The coverage here is the collector's first logged run, and an XE report carries its own event time,
           which can come before it (the first collection stores history): the earlier of the two is where the charts' data starts. */
        await using var command = _dataSource.CreateCommand(BlockingChartXeStartSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddBlockingParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(startUtc) });
        DateTime? collectorCoverage;
        DateTime? earliestReport;
        await using (var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken)))
        {
            await reader.ReadAsync(cancellationToken);
            collectorCoverage = reader.IsDBNull(0) ? null : reader.GetDateTime(0);
            earliestReport = reader.IsDBNull(1) ? null : reader.GetDateTime(1);
        }

        /* The threshold's history (#5098): the collector can run for days before blocked process threshold (s) is switched on, and the
           zeros it logs for that stretch are not coverage. The read runs after the one above, on this same branch only (the DMV branch
           above never draws reports), so the fan-out count is unchanged. */
        var threshold = await GetBlockedProcessThresholdOnAsync(serverId, startUtc, endUtc, cancellationToken);
        var answer = BlockingThresholdCoverage.Combine(
            collectorCoverage, earliestReport, threshold.OnAtWindowStart, threshold.FirstOnInWindow, threshold.SawZeroSnapshot);
        return answer is { } start && start < endUtc ? start : null;
    }

    /// <summary>
    /// What the daily <c>server_config</c> snapshots say about <c>blocked process threshold (s)</c> over a window (#5098), the three
    /// inputs of <see cref="BlockingThresholdCoverage.Combine"/>: whether the newest snapshot at or before $2 read above zero, the first
    /// snapshot in <c>($2, $3]</c> that did, and whether a snapshot read zero before the threshold was seen on (the newest one at or before $2, or one in the window dated before that first nonzero one; a zero after it means the threshold was turned off later, which is not a late start). $1 server, $2 window start, $3 window
    /// end. Two bounded reads: the newest row at or before $2 and the rows in the window. #11009: the newest-row read is held to the server's newest capture at or before $2, a scalar subquery (an InitPlan) so TimescaleDB drops the older chunks at run time, because the table's only index is on capture_time and the read would otherwise walk every capture the server has written.
    /// </summary>
    public const string BlockedProcessThresholdOnSql = """
        WITH before AS (
            SELECT c.value_in_use
            FROM v_server_config AS c
            WHERE c.server_id = $1 AND c.configuration_name = 'blocked process threshold (s)' AND c.capture_time <= $2
            AND   c.capture_time = (SELECT MAX(n.capture_time) FROM v_server_config AS n WHERE n.server_id = $1 AND n.capture_time <= $2)
            ORDER BY c.capture_time DESC
            LIMIT 1),
        inside AS (
            SELECT c.capture_time, c.value_in_use
            FROM v_server_config AS c
            WHERE c.server_id = $1 AND c.configuration_name = 'blocked process threshold (s)' AND c.capture_time > $2 AND c.capture_time <= $3),
        first_on AS (
            SELECT MIN(i.capture_time) AS capture_time FROM inside AS i WHERE i.value_in_use > 0)
        SELECT
            COALESCE((SELECT b.value_in_use > 0 FROM before AS b), FALSE),
            (SELECT f.capture_time FROM first_on AS f),
            EXISTS (SELECT 1 FROM before AS b WHERE b.value_in_use = 0)
                OR EXISTS (SELECT 1 FROM inside AS i CROSS JOIN first_on AS f
                           WHERE i.value_in_use = 0 AND (f.capture_time IS NULL OR i.capture_time < f.capture_time))
        """;

    /// <summary>The threshold's history over the window (see <see cref="BlockedProcessThresholdOnSql"/>); no snapshots at all reads as "on at start: no, first on: none, saw zero: no", which <see cref="BlockingThresholdCoverage.Combine"/> leaves unchanged.</summary>
    public async Task<(bool OnAtWindowStart, DateTime? FirstOnInWindow, bool SawZeroSnapshot)> GetBlockedProcessThresholdOnAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(BlockedProcessThresholdOnSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddBlockingParameters(command, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        await reader.ReadAsync(cancellationToken);
        return (reader.GetBoolean(0), reader.IsDBNull(1) ? null : reader.GetDateTime(1), reader.GetBoolean(2));
    }

    /// <summary>
    /// Where the XE blocked-process-report data starts for one server, as two columns: the XE collector's first logged run
    /// in the window (or the window's start when a run exists before it, which is covered), and the earliest XE report in the
    /// window, a self-wait report included (it still proves the XE session was capturing, so this read leaves out the
    /// <see cref="PerformanceMonitor.Common.BlockingWaits.NotSelfWaitSql"/> filter that <see cref="BlockedProcessReportsInWindowSql"/> takes, #6705).
    /// The caller takes the earlier of the two,
    /// through <see cref="BlockingThresholdCoverage.Combine"/>, which also folds in the threshold's history.
    /// $1 server, $2 window start, $3 window end, $4 database filter, $5 the event-window floor on collection time. Both run
    /// reads are bounded, the first run in <c>($2, $3]</c> and the newest run at or before $2, and ride
    /// <c>idx_collection_log_watermark (server_id, collector_name, collection_time DESC)</c>.
    /// </summary>
    public const string BlockingChartXeStartSql = """
        SELECT
            CASE WHEN EXISTS (SELECT 1
                              FROM collect.collection_log AS p
                              WHERE p.server_id = $1 AND p.collector_name = 'blocked_process_report' AND p.collection_time <= $2
                              ORDER BY p.collection_time DESC
                              LIMIT 1)
                 THEN $2::timestamp
                 ELSE (SELECT c.collection_time
                       FROM collect.collection_log AS c
                       WHERE c.server_id = $1 AND c.collector_name = 'blocked_process_report'
                       AND   c.collection_time > $2 AND c.collection_time <= $3
                       ORDER BY c.collection_time
                       LIMIT 1)
            END,
            (SELECT MIN(b.event_time)
             FROM v_blocked_process_reports AS b
             WHERE b.server_id = $1 AND b.event_time > $2 AND b.event_time <= $3
             AND   b.collection_time >= $5
             AND   ($4::text[] IS NULL OR b.database_name = ANY($4)))
        """;

    /// <summary>Maps the full 37-column blocked-process-report read into the widened grid row.</summary>
    private async Task<List<ViewerBlockedProcessRow>> ReadBlockedProcessRowsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames, CancellationToken cancellationToken)
    {
        var rows = new List<ViewerBlockedProcessRow>();

        await using var command = _dataSource.CreateCommand(BlockedProcessReportsSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddBlockingParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(startUtc) });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new ViewerBlockedProcessRow
            {
                CollectionTime = reader.GetDateTime(0),
                EventTime = reader.IsDBNull(1) ? null : reader.GetDateTime(1),
                DatabaseName = reader.IsDBNull(2) ? "" : reader.GetString(2),
                BlockedSpid = reader.IsDBNull(3) ? 0 : reader.GetInt32(3),
                BlockedEcid = reader.IsDBNull(4) ? 0 : reader.GetInt32(4),
                BlockingSpid = reader.IsDBNull(5) ? 0 : reader.GetInt32(5),
                BlockingEcid = reader.IsDBNull(6) ? 0 : reader.GetInt32(6),
                WaitTimeMs = reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                WaitResource = reader.IsDBNull(8) ? "" : reader.GetString(8),
                LockMode = reader.IsDBNull(9) ? "" : reader.GetString(9),
                BlockedStatus = reader.IsDBNull(10) ? "" : reader.GetString(10),
                BlockedIsolationLevel = reader.IsDBNull(11) ? "" : reader.GetString(11),
                BlockedLogUsed = reader.IsDBNull(12) ? 0 : reader.GetInt64(12),
                BlockedTransactionCount = reader.IsDBNull(13) ? 0 : reader.GetInt32(13),
                BlockedClientApp = reader.IsDBNull(14) ? "" : reader.GetString(14),
                BlockedHostName = reader.IsDBNull(15) ? "" : reader.GetString(15),
                BlockedLoginName = reader.IsDBNull(16) ? "" : reader.GetString(16),
                BlockedSqlText = reader.IsDBNull(17) ? "" : reader.GetString(17),
                BlockingStatus = reader.IsDBNull(18) ? "" : reader.GetString(18),
                BlockingIsolationLevel = reader.IsDBNull(19) ? "" : reader.GetString(19),
                BlockingClientApp = reader.IsDBNull(20) ? "" : reader.GetString(20),
                BlockingHostName = reader.IsDBNull(21) ? "" : reader.GetString(21),
                BlockingLoginName = reader.IsDBNull(22) ? "" : reader.GetString(22),
                BlockingSqlText = reader.IsDBNull(23) ? "" : reader.GetString(23),
                BlockedProcessReportXml = reader.IsDBNull(24) ? "" : reader.GetString(24),
                BlockedTransactionName = reader.IsDBNull(25) ? "" : reader.GetString(25),
                BlockingTransactionName = reader.IsDBNull(26) ? "" : reader.GetString(26),
                BlockedLastTranStarted = reader.IsDBNull(27) ? null : reader.GetDateTime(27),
                BlockingLastTranStarted = reader.IsDBNull(28) ? null : reader.GetDateTime(28),
                BlockedLastBatchStarted = reader.IsDBNull(29) ? null : reader.GetDateTime(29),
                BlockingLastBatchStarted = reader.IsDBNull(30) ? null : reader.GetDateTime(30),
                BlockedLastBatchCompleted = reader.IsDBNull(31) ? null : reader.GetDateTime(31),
                BlockingLastBatchCompleted = reader.IsDBNull(32) ? null : reader.GetDateTime(32),
                BlockedPriority = reader.IsDBNull(33) ? 0 : reader.GetInt32(33),
                BlockingPriority = reader.IsDBNull(34) ? 0 : reader.GetInt32(34),
                ContentiousObject = reader.IsDBNull(35) ? "" : reader.GetString(35),
                MonitorLoop = reader.IsDBNull(36) ? null : reader.GetInt32(36),
                BlockedQueryPlanXml = reader.IsDBNull(37) ? null : reader.GetString(37),
                BlockingQueryPlanXml = reader.IsDBNull(38) ? null : reader.GetString(38),
                /* #7497: the report's own trancount for the blocking process; NULL on a row stored before V241 and on a report without the attribute. */
                BlockingOpenTransactionCount = reader.IsDBNull(39) ? null : reader.GetInt32(39),
                Source = BlockedProcessAlertRow.XeReportSource,
            });
        }

        return rows;
    }

    /// <summary>Maps the 26-column DMV blocking-snapshot fallback read into the widened grid row.</summary>
    private async Task<List<ViewerBlockedProcessRow>> ReadDmvBlockedProcessRowsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames, CancellationToken cancellationToken)
    {
        var rows = new List<ViewerBlockedProcessRow>();

        await using var command = _dataSource.CreateCommand(DmvBlockingSnapshotsSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddBlockingParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(MapDmvRow(reader));
        }

        return rows;
    }

    /// <summary>Maps one row of <see cref="DmvBlockingSnapshotsSql"/> (26 columns, in the SELECT's order).</summary>
    internal static ViewerBlockedProcessRow MapDmvRow(System.Data.Common.DbDataReader reader)
    {
        return new ViewerBlockedProcessRow
        {
            CollectionTime = reader.GetDateTime(0),
            EventTime = reader.IsDBNull(1) ? null : reader.GetDateTime(1),
            DatabaseName = reader.IsDBNull(2) ? "" : reader.GetString(2),
            BlockedSpid = reader.IsDBNull(3) ? 0 : reader.GetInt32(3),
            BlockedEcid = reader.IsDBNull(4) ? 0 : reader.GetInt32(4),
            BlockingSpid = reader.IsDBNull(5) ? 0 : reader.GetInt32(5),
            BlockingEcid = reader.IsDBNull(6) ? 0 : reader.GetInt32(6),
            WaitTimeMs = reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
            LockMode = reader.IsDBNull(8) ? "" : reader.GetString(8),
            BlockingStatus = reader.IsDBNull(9) ? "" : reader.GetString(9),
            ContentiousObject = reader.IsDBNull(10) ? "" : reader.GetString(10),
            BlockedSqlText = reader.IsDBNull(11) ? "" : reader.GetString(11),
            BlockingSqlText = reader.IsDBNull(12) ? "" : reader.GetString(12),
            BlockedLoginName = reader.IsDBNull(13) ? "" : reader.GetString(13),
            BlockedHostName = reader.IsDBNull(14) ? "" : reader.GetString(14),
            BlockedClientApp = reader.IsDBNull(15) ? "" : reader.GetString(15),
            BlockedLastTranStarted = reader.IsDBNull(16) ? null : reader.GetDateTime(16),
            BlockingLastTranStarted = reader.IsDBNull(17) ? null : reader.GetDateTime(17),
            MonitorLoop = reader.IsDBNull(18) ? null : reader.GetInt32(18),
            /* Blocking-side identity — the DMV snapshot is the only blocking source on AWS RDS / when the
               BPR threshold is unset, so surface it here too (the XE path already sets these). */
            BlockingLoginName = reader.IsDBNull(19) ? "" : reader.GetString(19),
            BlockingHostName = reader.IsDBNull(20) ? "" : reader.GetString(20),
            BlockingClientApp = reader.IsDBNull(21) ? "" : reader.GetString(21),
            /* #5632 part 4: the head blocker's session, columns 22 to 25 (the two times raw, in the server's clock). */
            BlockingLoginTime = reader.IsDBNull(22) ? null : reader.GetDateTime(22),
            BlockingLastRequestEndTime = reader.IsDBNull(23) ? null : reader.GetDateTime(23),
            BlockingOpenTransactionCount = reader.IsDBNull(24) ? null : reader.GetInt32(24),
            BlockingTranLogBytesUsed = reader.IsDBNull(25) ? null : reader.GetInt64(25),
            Source = BlockedProcessAlertRow.DmvSnapshotSource,
        };
    }

    /// <summary>
    /// Fetches the blocked/blocker pair rows for a window, for the block-chain viewer to feed
    /// <see cref="BlockingChainReconstructor"/>. Internal (not public): <see cref="BlockingPairRow"/> is
    /// internal to the analysis assembly — a public method returning it would be CS0050 (mirror of Lite's
    /// <c>GetBlockingPairRowsAsync</c>). Opens one pooled connection so the BPR fetch and the DMV-snapshot
    /// append share it (the append takes a command factory, the Lite shape). Uses
    /// <see cref="PgBlockingPairRowQuery"/> so the viewer agrees with the drill-down + fact collectors on
    /// the apex.
    /// </summary>
    internal async Task<List<BlockingPairRow>> GetBlockingPairRowsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var rows = new List<BlockingPairRow>();

        await using var connection = await _dataSource.OpenConnectionAsync(ViewerReadScope.Effective(cancellationToken));
        await using (var command = connection.CreateCommand())
        {
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.CommandText = BlockingPairRowsSql;
            AddBlockingParameters(command, serverId, startUtc, endUtc);
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(startUtc) });
            await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            while (await reader.ReadAsync(cancellationToken))
                rows.Add(PgBlockingPairRowQuery.Read(reader));
        }

        // Always-on DMV blocking snapshot: merge in the fallback rows so the viewer works even when the
        // blocked-process-report XE captured nothing (threshold unset / AWS RDS). Same connection.
        /* #2443: the viewer passes its own window token — this read serves a person waiting at a
           grid, not an analysis pass, so there is no budget or service stop for it to abandon under. */
        /* A FACTORY that stamps the deadline, not the bare `connection.CreateCommand` method group
           (#2874). This command is constructed inside PgBlockingPairRowQuery, so a deadline set here
           is the only one it can get - and a method-group hand-off is invisible to both of #2874's
           census regexes, which is how this site survived the sweep of the other 192. */
        await PgBlockingPairRowQuery.AppendDmvSnapshotRowsAsync(
            () =>
            {
                var command = connection.CreateCommand();
                command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
                return command;
            },
            rows, serverId, startUtc, endUtc, cancellationToken);

        return rows;
    }

    /// <summary>The three blocking-window parameters ($1 server_id, $2/$3 naive-UTC window bounds).</summary>
    private static void AddBlockingParameters(NpgsqlCommand command, int serverId, DateTime startUtc, DateTime endUtc)
    {
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified),
        });
    }

    /// <summary>Lite's wait-time rendering: &lt; 1000 ms as "N ms", else "N.N sec".</summary>
    public static string FormatWaitTime(long waitTimeMs)
        => waitTimeMs < 1000 ? $"{waitTimeMs} ms" : $"{waitTimeMs / 1000.0:F1} sec";
}
