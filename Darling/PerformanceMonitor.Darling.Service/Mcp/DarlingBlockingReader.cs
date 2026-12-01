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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Service-side reads for the blocking / deadlock MCP tools (<see cref="DarlingMcpBlockingTools"/>) —
/// the SAME collected data the viewer's <c>ViewerDataService.Blocking.cs</c> / <c>.Deadlock.cs</c>
/// partials read, adapted here so the MCP host never references the WPF viewer project. Each read is a
/// STORED read (no live monitored-server hit), keyed by <c>server_id</c> and windowed on the naive-UTC
/// <c>collection_time</c> prefix.
///
/// <para>
/// The blocked-process read reproduces the viewer's / alert adapter's XE-preferred + DMV-fallback merge
/// via the shared <see cref="BlockedProcessReportMerge"/>, and the row types derive from the shared
/// <see cref="BlockedProcessAlertRow"/> / <see cref="DeadlockAlertRow"/> so the merge and the parsed
/// <see cref="DeadlockAlertRow.ProcessSummary"/> come for free and cannot drift from Lite. The reads hit
/// the BASE tables <c>blocked_process_reports</c> / <c>deadlocks</c> (like the viewer's grid reads and the
/// merged <see cref="DarlingAlertReadAdapter"/>) — the V7 best-effort plan columns are not reliably
/// projected through the frozen <c>SELECT *</c> views on an upgraded store — and <c>v_dmv_blocking_snapshots</c>
/// for the always-on DMV fallback (which carries no report XML). Every SQL string is a public const so
/// Darling.Tests can pin the dialect + columns without a live Postgres.
/// </para>
///
/// <para><b>Two clock frames in one row, reconciled at the read boundary (load-bearing).</b> A
/// blocked-process row carries an <c>event_time</c> that is already naive UTC on BOTH arms — the XE
/// <c>@timestamp</c> for the report rows, the collector's own <c>collection_time</c> for the DMV snapshot —
/// while the six transaction/batch stamps beside it are the monitored server's LOCAL wall clock: the report
/// arm parses them out of the blocked-process-report XML's <c>lasttranstarted</c> / <c>lastbatchstarted</c> /
/// <c>lastbatchcompleted</c> attributes, and the DMV arm ships
/// <c>sys.dm_tran_active_transactions.transaction_begin_time</c> verbatim. So the mixture is inside a single
/// ROW, not merely a single payload. The SQL returns all six as stored, and the reader converts each
/// row to naive UTC in C# through the server's <see cref="ServerClock"/> (<see cref="DarlingServerClockReader"/>),
/// leaving the STORED frame local so the collectors keep comparing local against local. The clock follows the
/// server's time zone where SQL Server reports one, so a stamp from before a daylight saving change is not an
/// hour off (#4793); otherwise it is the newest collected <c>server_properties.utc_offset_minutes</c> (V16),
/// and a server with no offset yet collected reads as UTC.
/// </para>
///
/// <para><b>Why converting matters here specifically.</b> These six are how a reader establishes whether a
/// blocker's transaction PREDATES the blocking event — that ordering is the whole diagnostic. Read as UTC
/// when they are local they are early by the server's offset (4 hours on the production fleet), which
/// inverts the ordering and makes a transaction that began during the block look like it began before it.
/// The window stays on the naive-UTC <c>collection_time</c>, so the conversion changes no row SELECTION — only
/// the values returned.
/// </para>
///
/// <para>
/// The tool result shapes mirror LITE's <c>McpBlockingTools</c> (get_blocked_process_reports /
/// get_deadlocks / get_deadlock_detail / get_blocked_process_xml) field-for-field — the store-faithful
/// shape Darling's collector-mirror schema can serve, the precedent slices 1+2 set. The Dashboard's
/// get_blocking additionally carries a pre-computed <c>blocking_tree</c> / <c>wait_time_sec</c> /
/// <c>activity</c> from its SQL-Server-side wide store; those columns do NOT exist in the Postgres store,
/// so get_blocking here returns the store-native blocked/blocking pair rows (the same rows the viewer's
/// chain reconstructor consumes) under the Dashboard tool name + param contract.
/// </para>
/// </summary>
internal static class DarlingBlockingReader
{
    /// <summary>
    /// How many rows the incident readers scan when a <c>dedup_key</c> is supplied (#3541 A3).
    ///
    /// <para>#2159 promised that the fingerprint filter runs over the WHOLE window before <c>limit</c> is
    /// applied, so the cap can never discard the incident the key names. The reads then quietly capped at
    /// 200 rows newest-first, so the promise held for the newest 200 rows of the window and silently failed
    /// for everything older — and a no-match answer said "examined 200 rows" as if that were the window. The
    /// scan is now bounded by THIS constant, over-fetched by one so the tool can see the ceiling bite and say
    /// so in the no-match message, rather than by a cap the caller cannot see.</para>
    ///
    /// <para>2,000 and not unbounded, because a fingerprint scan has to carry the row's heavy columns: the
    /// deadlock key is derived from the graph XML and the blocking key from both SQL texts, so a scan row is
    /// several kilobytes on the production fleet (blocked-process-report XML runs 3-6 KB). 2,000 keeps a
    /// worst-case scan in the low tens of megabytes on a path that is a targeted lookup from an alert, and
    /// is ten times the old cap — a busy server's day of blocking events on the measured population. Not
    /// 5,000, which the analysis pair-row readers use, because those project the pair columns without the
    /// XML. A window whose rows exceed it is reported as <c>scan_truncated</c>, and the remedy — anchor
    /// <c>as_of</c> at the alert time with a narrow <c>hours_back</c> — is named in the message.</para>
    /// </summary>
    public const int FingerprintScanCeiling = 2000;

    /* ─────────────────────────── result rows ─────────────────────────── */

    /// <summary>One blocked-process event — the shared alert-row fields (used by the XE→DMV merge and the
    /// context builders) plus the fuller per-report columns Lite's get_blocked_process_reports surfaces.
    /// DMV-fallback rows leave the XE-only columns at their defaults (the DMV snapshot has no report XML,
    /// isolation levels, transaction/batch times, or priorities).</summary>
    public sealed class BlockedProcessReadRow : BlockedProcessAlertRow
    {
        public int BlockedEcid { get; set; }
        public int BlockingEcid { get; set; }
        public string? WaitResource { get; set; }
        public string? BlockedStatus { get; set; }
        public string? BlockedIsolationLevel { get; set; }
        public long BlockedLogUsed { get; set; }
        public int BlockedTransactionCount { get; set; }
        public string? BlockedClientApp { get; set; }
        public string? BlockedHostName { get; set; }
        public string? BlockedLoginName { get; set; }
        public string? BlockingStatus { get; set; }
        public string? BlockingIsolationLevel { get; set; }
        public string? BlockingClientApp { get; set; }
        public string? BlockingHostName { get; set; }
        public string? BlockingLoginName { get; set; }
        public string? BlockedTransactionName { get; set; }
        public string? BlockingTransactionName { get; set; }
        public DateTime? BlockedLastTranStartedUtc { get; set; }
        public DateTime? BlockingLastTranStartedUtc { get; set; }
        public DateTime? BlockedLastBatchStartedUtc { get; set; }
        public DateTime? BlockingLastBatchStartedUtc { get; set; }
        public DateTime? BlockedLastBatchCompletedUtc { get; set; }
        public DateTime? BlockingLastBatchCompletedUtc { get; set; }
        public int BlockedPriority { get; set; }
        public int BlockingPriority { get; set; }

        /// <summary>#5632, DMV-snapshot rows only (the report XML carries none of these three, so it is null on an XE report row unless a
        /// same-minute DMV row for the pair was folded into it by BlockedProcessReportMerge; the fourth, the open transaction count, is
        /// also on a report row, #7497): when the head blocker's session signed in,
        /// converted from the monitored server's clock to UTC at the read. A later kill step compares it with the server's own value. On a
        /// folded row it is the login time of the session the DMV snapshot saw in that minute, which is the session a kill would match.</summary>
        public DateTime? BlockingLoginTimeUtc { get; set; }

        /// <summary>#5632: when the head blocker's last request ended, in UTC. For an idle (<c>sleeping</c>) head it is how long it has been idle.</summary>
        public DateTime? BlockingLastRequestEndTimeUtc { get; set; }

        /// <summary>#5632: the head blocker's open transaction count (<c>sys.dm_exec_sessions.open_transaction_count</c>). On a report row
        /// it is the report's own <c>trancount</c> for the blocking process (#7497), null when the report has none or the row was stored
        /// before V241; a folded DMV row's value fills it only when it is null.</summary>
        public int? BlockingOpenTransactionCount { get; set; }

        /// <summary>#5632: exact bytes of transaction log the head blocker's open transactions have used, summed over every database.
        /// 0 is a transaction that has written no log (a kill rolls back nothing); null is a session with no transaction row.</summary>
        public long? BlockingTranLogBytesUsed { get; set; }

        /// <inheritdoc/>
        public override void FillHeadEvidenceFrom(BlockedProcessAlertRow dmvRow)
        {
            if (dmvRow is not BlockedProcessReadRow dmv) return;
            BlockingLastTranStartedUtc ??= dmv.BlockingLastTranStartedUtc;
            BlockingLoginTimeUtc ??= dmv.BlockingLoginTimeUtc;
            BlockingLastRequestEndTimeUtc ??= dmv.BlockingLastRequestEndTimeUtc;
            BlockingOpenTransactionCount ??= dmv.BlockingOpenTransactionCount;
            BlockingTranLogBytesUsed ??= dmv.BlockingTranLogBytesUsed;
        }

        /// <summary>The report's own <c>collection_time</c> (#5236): half of the store key that
        /// <see cref="ReadBlockedPlanFlagsAsync"/> re-reads a page's rows by. Null on a DMV-snapshot row, which has no key.</summary>
        public DateTime? CollectionTime { get; set; }

        /// <summary>The report's own <c>blocked_report_id</c> (#5236): the other half of that key. Null on a DMV-snapshot row.</summary>
        public long? BlockedReportId { get; set; }

        /// <summary>Whether this report carries a stored plan for the BLOCKED process (#5236). Filled in by
        /// <see cref="ReadBlockedPlanFlagsAsync"/> for a page's rows, never by the list read itself, and it answers with
        /// <c>IS NOT NULL AND &lt;&gt; ''</c>, the presence predicate the plan read (<c>BlockedPlanSql</c>) uses, so a
        /// flagged row cannot come back "no plan". False until then, and on a DMV-snapshot row, which never has one.</summary>
        public bool HasBlockedPlan { get; set; }

        /// <summary>The same for the BLOCKING process's plan (#5236).</summary>
        public bool HasBlockingPlan { get; set; }
    }

    /// <summary>One deadlock event — the shared alert-row fields (victim id/SQL, graph XML, the parsed
    /// <see cref="DeadlockAlertRow.ProcessSummary"/>) plus the two store timestamps the grid/tool surface.</summary>
    public sealed class DeadlockReadRow : DeadlockAlertRow
    {
        public DateTime CollectionTime { get; set; }
        public DateTime? DeadlockTime { get; set; }

        /// <summary>The database the deadlock was captured for. On an Azure SQL Database <c>master</c>
        /// target this is the user database whose deadlock it is.</summary>
        public string? DatabaseName { get; set; }

        /// <summary>The deadlock's own <c>deadlock_id</c> (#5236): with <see cref="CollectionTime"/>, the store key that
        /// <see cref="ReadVictimPlanFlagsAsync"/> re-reads a page's rows by.</summary>
        public long? DeadlockId { get; set; }

        /// <summary>Whether this deadlock carries a stored plan for its victim (#5236), by the presence predicate
        /// <c>DeadlockVictimPlanSql</c> reads with (<c>IS NOT NULL AND &lt;&gt; ''</c>). Filled in by
        /// <see cref="ReadVictimPlanFlagsAsync"/> for a page's rows, never by the list read itself; false until then.</summary>
        public bool HasVictimPlan { get; set; }
    }

    /* ─────────────────────────── blocked-process reports (XE + DMV fallback) ─────────────────────────── */

    /// <summary>
    /// The XE blocked-process-report read — the viewer's <c>BlockedProcessReportsSql</c> projection trimmed
    /// to the columns Lite's get_blocked_process_reports surfaces. Reads the BASE table (the viewer reads
    /// base here too, for the V7 plan-column safety). The six transaction/batch stamps come back as the server's
    /// local clock and <see cref="MapXeRow"/> converts them to naive UTC with the server's clock (#4793);
    /// <c>event_time</c> is the XE <c>@timestamp</c> and is already UTC, so it is deliberately left alone. $1 server_id, $2/$3 window (naive UTC), $4 row cap, $5 the <see cref="EventWindowFloor"/>,
    /// $6 database filter (<c>text[]</c>, NULL = all; #5244).
    ///
    /// <para><b>The database predicate is the list form (#5244).</b> <see cref="DatabaseFilter.Clause"/> on <c>database_name</c> at $6,
    /// so one name and several names are the same statement text; it sits in the WHERE before the ORDER BY / LIMIT, so the cap is the
    /// top N of the chosen databases.</para>
    ///
    /// <para>The cap is a PARAMETER, not a literal (#3541 A3). It was <c>LIMIT 200</c> while the tool advertised
    /// a caller-supplied <c>limit</c> and applied it with <c>Take(limit)</c>, so a window with 5,000 blocking
    /// events answered a 24-hour question from its newest 200 and nothing in the payload said so; the tool
    /// now passes <c>limit + 1</c> and reads the extra row as the truncation signal.</para>
    ///
    /// <para>Two consts share one body: this one, which every blocked-process row satisfies, and
    /// <see cref="BlockedProcessReportsWithXmlSql"/>, which adds the report-XML predicate in SQL so
    /// <c>get_blocked_process_xml</c> can page over exactly the rows it can return. Filtering for XML in C#
    /// after a capped fetch was the shape of the defect: a page of graph-less rows read as "no XML in the
    /// window" while older rows with reports sat behind the cap.</para>
    /// </summary>
    public static readonly string BlockedProcessReportsSql = $$"""
        {{BlockedProcessReportsBody}}
        {{DatabaseFilter.All.Clause("database_name", 6)}}
        ORDER BY event_time DESC, collection_time DESC, blocked_report_id DESC
        LIMIT $4
        """;

    /// <summary>The same read restricted to rows that CARRY a report XML — the population
    /// <c>get_blocked_process_xml</c> pages over. Same parameters as <see cref="BlockedProcessReportsSql"/>.
    /// The predicate is on the base-table column, not on the projection, so the planner can apply it before
    /// the ORDER BY / LIMIT rather than after materializing every row's XML.</summary>
    public static readonly string BlockedProcessReportsWithXmlSql = $$"""
        {{BlockedProcessReportsBody}}
        {{DatabaseFilter.All.Clause("database_name", 6)}}
        AND   blocked_process_report_xml IS NOT NULL
        AND   blocked_process_report_xml <> ''
        ORDER BY event_time DESC, collection_time DESC, blocked_report_id DESC
        LIMIT $4
        """;

    /// <summary>The shared projection + window predicate behind the two XE consts above. Windows on the
    /// report's own <c>event_time</c> (when it happened), as the viewer grid and Lite do; $5 is the
    /// <see cref="EventWindowFloor"/> for $2 — a partition-column bound with NO upper limit, so an event
    /// collected late (after an outage) still lists. Private so the
    /// executable statements stay the two public consts the tests pin.
    ///
    /// <para>Columns 35 and 36 (#5236) are the row's store key, <c>collection_time</c> and <c>blocked_report_id</c>; <c>blocking_open_transaction_count</c> (#7497) is last. The plan
    /// columns are deliberately NOT in this projection. In a compressed chunk every column a statement names is
    /// decompressed for each batch it scans, and the list scans every row from the floor to now (there is no
    /// <c>event_time</c> index) and sorts. A flag computed here was evaluated only after the per-chunk sorts, so each row's whole
    /// plan text (about 29 KB) went through them: on a server where half the rows carry plans, a 7-day list read moved
    /// from 0.5 s to 0.6 s and 9,153 to 13,937 buffers, and the deadlock list from 0.3 s to 1.9 s with 217 MB of sort spill.
    /// The flags come from <see cref="BlockedPlanFlagsSql"/> instead, one statement for the page's rows only, so only the batches
    /// holding the page's own rows decompress a plan column. (<c>&lt;&gt; ''</c> compares lengths and does not detoast a
    /// heap tuple, which is why an uncompressed chunk never showed the cost.)</para></summary>
    private const string BlockedProcessReportsBody = """
        SELECT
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
            blocked_process_report_xml,
            contentious_object,
            collection_time,
            blocked_report_id,
            blocking_open_transaction_count,
        """ + "\n    " + BlockingWaits.SelfWaitSql + " AS self_wait\n" + """
        FROM blocked_process_reports
        WHERE server_id = $1
        AND   event_time > $2
        AND   event_time <= $3
        AND   collection_time >= $5
        """;

    /// <summary>
    /// The plan-presence flags for ONE PAGE of <see cref="BlockedProcessReportsSql"/> rows (#5236), found by the rows' own store
    /// key: $1 server_id, $2 the page's <c>collection_time</c> values (<c>timestamp[]</c>), $3 the page's <c>blocked_report_id</c>
    /// values (<c>bigint[]</c>). Both arrays name the same rows, so the result is mapped back by the (time, id) pair in
    /// <see cref="ApplyBlockedPlanFlags"/>. The segment column and the time column let TimescaleDB skip every chunk and batch
    /// that holds none of the page's rows, so only those batches decompress the two plan columns.
    ///
    /// <para>The predicate is <c>IS NOT NULL AND &lt;&gt; ''</c>, the same one <see cref="DarlingStoredPlanReader.BlockedPlanSql"/>
    /// and <see cref="DarlingStoredPlanReader.BlockingPlanSql"/> read with, so a row flagged here is a row those reads can answer.</para>
    /// </summary>
    public const string BlockedPlanFlagsSql = """
        SELECT
            collection_time,
            blocked_report_id,
            (blocked_query_plan_xml IS NOT NULL AND blocked_query_plan_xml <> '') AS has_blocked_plan,
            (blocking_query_plan_xml IS NOT NULL AND blocking_query_plan_xml <> '') AS has_blocking_plan
        FROM blocked_process_reports
        WHERE server_id = $1
        AND   collection_time = ANY($2)
        AND   blocked_report_id = ANY($3)
        """;

    /// <summary>
    /// The always-on DMV blocking-snapshot fallback read — the viewer's <c>DmvBlockingSnapshotsSql</c>
    /// projection (the DMV snapshot carries no report XML, isolation levels, transaction/batch times, or
    /// priorities). Its <c>event_time</c> is the collector's own naive-UTC <c>collection_time</c>
    /// (<c>DmvBlockingSnapshotCollector</c> stamps it from <c>context.CollectionTime</c>), while its two
    /// transaction stamps come straight off <c>sys.dm_tran_active_transactions</c> and are server-local — so
    /// the same conversion applies here (in <see cref="MapDmvRow"/>), on two columns instead of six. $1 server_id, $2/$3 window (naive UTC), $4 row cap, $5 database filter
    /// (<c>text[]</c>, NULL = all; #5244; the DMV arm has no floor, so the filter takes $5 where the XE read's takes $6).
    /// </summary>
    public static readonly string DmvBlockingSnapshotsSql = $$"""
        SELECT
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
            blocking_login_name,
            blocking_host_name,
            blocking_client_app,
            blocked_last_tran_started,
            blocking_last_tran_started,
            blocking_login_time,
            blocking_last_request_end_time,
            blocking_open_transaction_count,
            blocking_tran_log_bytes_used,
            {{BlockingWaits.SelfWaitSql}} AS self_wait
        FROM v_dmv_blocking_snapshots
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        {{DatabaseFilter.All.Clause("database_name", 5)}}
        ORDER BY event_time DESC
        LIMIT $4
        """;

    /// <summary>
    /// #9518: what the run log says about the two blocking collectors over one read's window ($2, $3]: the note of the report
    /// collector's newest successful run, and whether the DMV blocking snapshot collector had a successful run. The newest run
    /// decides, as it does for every count a collector leaves (<see cref="BlockedProcessThresholdOffNote"/>): a threshold set
    /// during the window is on by its end, and the read says so by itself. Two index walks on the run log, made only for an
    /// answer that found no event.
    /// <para>$1 server_id, $2 window start, $3 window end, $4 the report collector's name, $5 the snapshot collector's name.</para>
    /// </summary>
    public const string ReportsOffInWindowSql = """
        SELECT
            (
                SELECT r.error_message
                FROM v_collection_log AS r
                WHERE r.server_id = $1
                AND   r.collector_name = $4
                AND   r.collection_time > $2
                AND   r.collection_time <= $3
                AND   r.status = 'SUCCESS'
                ORDER BY r.collection_time DESC
                LIMIT 1
            ) AS newest_report_run_note,
            EXISTS
            (
                SELECT 1
                FROM v_collection_log AS s
                WHERE s.server_id = $1
                AND   s.collector_name = $5
                AND   s.collection_time > $2
                AND   s.collection_time <= $3
                AND   s.status = 'SUCCESS'
            ) AS snapshot_ran
        """;

    /// <summary>
    /// Runs <see cref="ReportsOffInWindowSql"/>: true when the report collector's newest successful run in the window found
    /// <c>blocked process threshold (s)</c> at 0 (so it read no session) AND the DMV blocking snapshot collector ran in the
    /// window. Both halves are needed for the sentence an empty answer adds: it says reports are off and that the snapshots
    /// still answer, and the second is only true of a window the snapshot collector covered. False leaves the answer as it is.
    /// </summary>
    public static async Task<bool> ReportsOffWithSnapshotCoverAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(ReportsOffInWindowSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        DarlingMcpReadParameters.AddTimestamp(command, startUtc);
        DarlingMcpReadParameters.AddTimestamp(command, endUtc);
        DarlingMcpReadParameters.AddText(command, BlockedProcessReportCollector.Instance.Name);
        DarlingMcpReadParameters.AddText(command, DmvBlockingSnapshotCollector.Instance.Name);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken)
            && !reader.IsDBNull(0)
            && BlockedProcessThresholdOffNote.TryParse(reader.GetString(0))
            && reader.GetBoolean(1);
    }

    /// <summary>
    /// The recent blocked-process reports over the window — the XE rows plus the DMV-fallback rows for any
    /// (blocked, blocker) SPID pair the XE session did not capture in the same minute, merged and re-capped
    /// to the newest <paramref name="cap"/> via the shared <see cref="BlockedProcessReportMerge"/> (Lite's
    /// exact semantics).
    ///
    /// <para><b>The cap is the caller's, and the two arms are fetched so that a merged result LARGER than
    /// the cap is observable whenever the window holds one.</b> A caller wanting to detect truncation passes
    /// <c>limit + 1</c> and checks whether the extra row came back — the pattern every honest page in this
    /// store uses (<c>get_collection_log</c>, <c>get_query_heatmap</c>). The XE arm fetches exactly
    /// <paramref name="cap"/>; the DMV arm fetches <paramref name="cap"/> PLUS the number of XE rows that came
    /// back, because the merge drops a DMV row for every (pair, minute) an XE row already covers, and the DMV
    /// collector samples once per cycle so at most one DMV row hides behind each XE row. Fetching the DMV arm
    /// at the bare cap would let a surplus made entirely of XE-covered rows vanish in the merge and report a
    /// full page as complete. The merge then re-caps to <paramref name="cap"/>, so a result of exactly
    /// <paramref name="cap"/> rows means "at least this many" and a shorter one means "all of them".</para>
    /// </summary>
    public static Task<List<BlockedProcessReadRow>> GetRecentBlockedProcessReportsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int cap, CancellationToken cancellationToken = default) =>
        GetRecentBlockedProcessReportsAsync(postgres, serverId, startUtc, endUtc, cap, DatabaseFilter.All, cancellationToken);

    /// <summary>
    /// The same read over a SET of databases (#5244): <paramref name="databases"/> empty (<see cref="DatabaseFilter.All"/>) is every
    /// database, otherwise both arms (the XE reports AND the DMV fallback) keep only the named databases' rows, so the cap, the
    /// DMV arm's <c>cap + XE rows</c> over-fetch and the merge all run over the chosen databases.
    /// </summary>
    public static async Task<List<BlockedProcessReadRow>> GetRecentBlockedProcessReportsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int cap, DatabaseFilter databases,
        CancellationToken cancellationToken = default)
    {
        var items = new List<BlockedProcessReadRow>();
        var dmvItems = new List<BlockedProcessReadRow>();

        /* Read the clock before a connection is held, so the two never sit in the pool at once. */
        var clock = await DarlingServerClockReader.ReadAsync(postgres, serverId, cancellationToken);
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);

        await ReadXeRowsAsync(connection, BlockedProcessReportsSql, serverId, startUtc, endUtc, cap, databases, clock, items, cancellationToken);

        await using (var command = new NpgsqlCommand(DmvBlockingSnapshotsSql, connection))
        {
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
            /* cap + the XE rows in hand: one DMV row can hide behind each XE row in the merge (see the
               method remarks), so this is what keeps a surplus observable after the dedupe. */
            DarlingMcpReadParameters.AddInt(command, cap + items.Count);
            command.Parameters.Add(databases.Parameter());
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                dmvItems.Add(MapDmvRow(reader, clock));
            }
        }

        /* Lite's XE-preferred fallback, verbatim via the shared merge: keep all BPR rows; append a DMV row
           only where no BPR covers the same SPID pair in the same minute; re-cap to the caller's newest. */
        BlockedProcessReportMerge.AppendDmvFallbackRows(items, dmvItems, cap);

        return items;
    }

    /// <summary>
    /// The newest <paramref name="cap"/> XE blocked-process reports that CARRY a report XML — the population
    /// <c>get_blocked_process_xml</c> pages over. XE arm only: the DMV fallback never has a report, so merging
    /// it in would only add rows the caller has to discard, and discarding after a cap is the defect this
    /// exists to remove. Callers detecting truncation pass <c>limit + 1</c>.
    /// </summary>
    public static Task<List<BlockedProcessReadRow>> GetRecentBlockedProcessReportsWithXmlAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int cap, CancellationToken cancellationToken = default) =>
        GetRecentBlockedProcessReportsWithXmlAsync(postgres, serverId, startUtc, endUtc, cap, DatabaseFilter.All, cancellationToken);

    /// <summary>The same XE-only read over a SET of databases (#5244): <see cref="DatabaseFilter.All"/> is every database, otherwise
    /// only the named databases' reports are the population the cap runs over.</summary>
    public static async Task<List<BlockedProcessReadRow>> GetRecentBlockedProcessReportsWithXmlAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int cap, DatabaseFilter databases,
        CancellationToken cancellationToken = default)
    {
        var items = new List<BlockedProcessReadRow>();
        var clock = await DarlingServerClockReader.ReadAsync(postgres, serverId, cancellationToken);
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await ReadXeRowsAsync(connection, BlockedProcessReportsWithXmlSql, serverId, startUtc, endUtc, cap, databases, clock, items, cancellationToken);
        return items;
    }

    /// <summary>Runs one of the two XE consts (same projection, same parameters) and appends its rows. One
    /// mapper for both so the with-XML variant cannot drift a column from the unfiltered one.</summary>
    private static async Task ReadXeRowsAsync(
        NpgsqlConnection connection, string sql, int serverId, DateTime startUtc, DateTime endUtc, int cap, DatabaseFilter databases,
        ServerClock clock, List<BlockedProcessReadRow> items, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        DarlingMcpReadParameters.AddInt(command, cap);
        DarlingMcpReadParameters.AddTimestamp(command, EventWindowFloor.For(startUtc));
        command.Parameters.Add(databases.Parameter());
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(MapXeRow(reader, clock));
        }
    }

    /// <summary>Maps one row of <see cref="BlockedProcessReportsSql"/> / <see cref="BlockedProcessReportsWithXmlSql"/>
    /// (39 columns, in the SELECT's order; columns 35 and 36 are the row's store key, #5236, and the plan flags stay false until
    /// <see cref="ReadBlockedPlanFlagsAsync"/> fills them for a page). One mapper for both, so the with-XML
    /// variant cannot drift a column from the unfiltered one.</summary>
    internal static BlockedProcessReadRow MapXeRow(DbDataReader reader, ServerClock clock)
    {
        var row = new BlockedProcessReadRow
        {
            EventTime = reader.IsDBNull(0) ? null : reader.GetDateTime(0),
            DatabaseName = reader.IsDBNull(1) ? "" : reader.GetString(1),
            BlockedSpid = reader.IsDBNull(2) ? 0 : reader.GetInt32(2),
            BlockedEcid = reader.IsDBNull(3) ? 0 : reader.GetInt32(3),
            BlockingSpid = reader.IsDBNull(4) ? 0 : reader.GetInt32(4),
            BlockingEcid = reader.IsDBNull(5) ? 0 : reader.GetInt32(5),
            WaitTimeMs = reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
            WaitResource = reader.IsDBNull(7) ? null : reader.GetString(7),
            LockMode = reader.IsDBNull(8) ? "" : reader.GetString(8),
            BlockedStatus = reader.IsDBNull(9) ? null : reader.GetString(9),
            BlockedIsolationLevel = reader.IsDBNull(10) ? null : reader.GetString(10),
            BlockedLogUsed = reader.IsDBNull(11) ? 0 : reader.GetInt64(11),
            BlockedTransactionCount = reader.IsDBNull(12) ? 0 : reader.GetInt32(12),
            BlockedClientApp = reader.IsDBNull(13) ? null : reader.GetString(13),
            BlockedHostName = reader.IsDBNull(14) ? null : reader.GetString(14),
            BlockedLoginName = reader.IsDBNull(15) ? null : reader.GetString(15),
            BlockedSqlText = reader.IsDBNull(16) ? "" : reader.GetString(16),
            BlockingStatus = reader.IsDBNull(17) ? null : reader.GetString(17),
            BlockingIsolationLevel = reader.IsDBNull(18) ? null : reader.GetString(18),
            BlockingClientApp = reader.IsDBNull(19) ? null : reader.GetString(19),
            BlockingHostName = reader.IsDBNull(20) ? null : reader.GetString(20),
            BlockingLoginName = reader.IsDBNull(21) ? null : reader.GetString(21),
            BlockingSqlText = reader.IsDBNull(22) ? "" : reader.GetString(22),
            BlockedTransactionName = reader.IsDBNull(23) ? null : reader.GetString(23),
            BlockingTransactionName = reader.IsDBNull(24) ? null : reader.GetString(24),
            BlockedLastTranStartedUtc = DarlingServerClockReader.ToUtc(clock, reader, 25),
            BlockingLastTranStartedUtc = DarlingServerClockReader.ToUtc(clock, reader, 26),
            BlockedLastBatchStartedUtc = DarlingServerClockReader.ToUtc(clock, reader, 27),
            BlockingLastBatchStartedUtc = DarlingServerClockReader.ToUtc(clock, reader, 28),
            BlockedLastBatchCompletedUtc = DarlingServerClockReader.ToUtc(clock, reader, 29),
            BlockingLastBatchCompletedUtc = DarlingServerClockReader.ToUtc(clock, reader, 30),
            BlockedPriority = reader.IsDBNull(31) ? 0 : reader.GetInt32(31),
            BlockingPriority = reader.IsDBNull(32) ? 0 : reader.GetInt32(32),
            BlockedProcessReportXml = reader.IsDBNull(33) ? "" : reader.GetString(33),
            ContentiousObject = reader.IsDBNull(34) ? "" : reader.GetString(34),
            CollectionTime = reader.IsDBNull(35) ? null : reader.GetDateTime(35),
            BlockedReportId = reader.IsDBNull(36) ? null : reader.GetInt64(36),
            /* #7497: the report's own trancount for the blocking process. NULL on a row stored before V241 and on a report without the attribute. */
            BlockingOpenTransactionCount = reader.IsDBNull(37) ? null : reader.GetInt32(37),
            /* #10168: the self_wait column (BlockingWaits.SelfWaitSql), the counting reads' rule. */
            SelfWait = !reader.IsDBNull(38) && reader.GetBoolean(38),
        };
        ClearSentinelStamps(row);
        return row;
    }

    /// <summary>
    /// The report writes 1900-01-01T00:00:00, in the server's clock, for a session with no last batch or no open transaction
    /// (<see cref="BlockedProcessReportSentinel"/>). Shifted to UTC it is still a day inside the floor, so each of the six stamps
    /// is nulled here rather than answered as a date near 1900 that reads as measured.
    /// </summary>
    private static void ClearSentinelStamps(BlockedProcessReadRow row)
    {
        row.BlockedLastTranStartedUtc = BlockedProcessReportSentinel.OrNull(row.BlockedLastTranStartedUtc);
        row.BlockingLastTranStartedUtc = BlockedProcessReportSentinel.OrNull(row.BlockingLastTranStartedUtc);
        row.BlockedLastBatchStartedUtc = BlockedProcessReportSentinel.OrNull(row.BlockedLastBatchStartedUtc);
        row.BlockingLastBatchStartedUtc = BlockedProcessReportSentinel.OrNull(row.BlockingLastBatchStartedUtc);
        row.BlockedLastBatchCompletedUtc = BlockedProcessReportSentinel.OrNull(row.BlockedLastBatchCompletedUtc);
        row.BlockingLastBatchCompletedUtc = BlockedProcessReportSentinel.OrNull(row.BlockingLastBatchCompletedUtc);
    }

    /// <summary>
    /// Fills <c>HasBlockedPlan</c> / <c>HasBlockingPlan</c> on the XE rows of one page of <c>get_blocking</c> (#5236), by
    /// <see cref="BlockedPlanFlagsSql"/>: one statement over the page's own rows, issued after the page is known. A page with
    /// no keyed row (every row a DMV snapshot) issues none.
    /// </summary>
    public static async Task ReadBlockedPlanFlagsAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyCollection<BlockedProcessReadRow> page, CancellationToken cancellationToken = default)
    {
        var keyed = new List<BlockedProcessReadRow>(page.Count);
        foreach (var row in page)
        {
            if (row.CollectionTime is not null && row.BlockedReportId is not null)
            {
                keyed.Add(row);
            }
        }

        if (keyed.Count == 0)
        {
            return;
        }

        var times = new DateTime[keyed.Count];
        var ids = new long[keyed.Count];
        for (var i = 0; i < keyed.Count; i++)
        {
            times[i] = DateTime.SpecifyKind(keyed[i].CollectionTime!.Value, DateTimeKind.Unspecified);
            ids[i] = keyed[i].BlockedReportId!.Value;
        }

        var flags = new Dictionary<(DateTime Time, long Id), (bool Blocked, bool Blocking)>();
        await using var command = postgres.CreateCommand(BlockedPlanFlagsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Timestamp, Value = times });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Bigint, Value = ids });
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                flags[(reader.GetDateTime(0), reader.GetInt64(1))] =
                    (!reader.IsDBNull(2) && reader.GetBoolean(2), !reader.IsDBNull(3) && reader.GetBoolean(3));
            }
        }

        ApplyBlockedPlanFlags(keyed, flags);
    }

    /// <summary>Sets the two flags on every row whose (collection_time, blocked_report_id) pair is in <paramref name="flags"/>;
    /// a row with no entry (its report purged between the two statements) keeps both false.</summary>
    internal static void ApplyBlockedPlanFlags(
        IEnumerable<BlockedProcessReadRow> rows, IReadOnlyDictionary<(DateTime Time, long Id), (bool Blocked, bool Blocking)> flags)
    {
        foreach (var row in rows)
        {
            if (row.CollectionTime is { } time && row.BlockedReportId is { } id && flags.TryGetValue((time, id), out var found))
            {
                row.HasBlockedPlan = found.Blocked;
                row.HasBlockingPlan = found.Blocking;
            }
        }
    }

    /// <summary>Maps one row of <see cref="DmvBlockingSnapshotsSql"/> (25 columns, in the SELECT's order).</summary>
    internal static BlockedProcessReadRow MapDmvRow(DbDataReader reader, ServerClock clock)
    {
        return new BlockedProcessReadRow
        {
            EventTime = reader.IsDBNull(0) ? null : reader.GetDateTime(0),
            DatabaseName = reader.IsDBNull(1) ? "" : reader.GetString(1),
            BlockedSpid = reader.IsDBNull(2) ? 0 : reader.GetInt32(2),
            BlockedEcid = reader.IsDBNull(3) ? 0 : reader.GetInt32(3),
            BlockingSpid = reader.IsDBNull(4) ? 0 : reader.GetInt32(4),
            BlockingEcid = reader.IsDBNull(5) ? 0 : reader.GetInt32(5),
            WaitTimeMs = reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
            LockMode = reader.IsDBNull(7) ? "" : reader.GetString(7),
            BlockingStatus = reader.IsDBNull(8) ? null : reader.GetString(8),
            ContentiousObject = reader.IsDBNull(9) ? "" : reader.GetString(9),
            BlockedSqlText = reader.IsDBNull(10) ? "" : reader.GetString(10),
            BlockingSqlText = reader.IsDBNull(11) ? "" : reader.GetString(11),
            BlockedLoginName = reader.IsDBNull(12) ? null : reader.GetString(12),
            BlockedHostName = reader.IsDBNull(13) ? null : reader.GetString(13),
            BlockedClientApp = reader.IsDBNull(14) ? null : reader.GetString(14),
            BlockingLoginName = reader.IsDBNull(15) ? null : reader.GetString(15),
            BlockingHostName = reader.IsDBNull(16) ? null : reader.GetString(16),
            BlockingClientApp = reader.IsDBNull(17) ? null : reader.GetString(17),
            BlockedLastTranStartedUtc = DarlingServerClockReader.ToUtc(clock, reader, 18),
            BlockingLastTranStartedUtc = DarlingServerClockReader.ToUtc(clock, reader, 19),
            /* #5632: the head blocker's evidence. The two stamps are the server's local clock, like the transaction stamps above. */
            BlockingLoginTimeUtc = DarlingServerClockReader.ToUtc(clock, reader, 20),
            BlockingLastRequestEndTimeUtc = DarlingServerClockReader.ToUtc(clock, reader, 21),
            BlockingOpenTransactionCount = reader.IsDBNull(22) ? null : reader.GetInt32(22),
            BlockingTranLogBytesUsed = reader.IsDBNull(23) ? null : reader.GetInt64(23),
            SelfWait = !reader.IsDBNull(24) && reader.GetBoolean(24),
            Source = BlockedProcessAlertRow.DmvSnapshotSource,
        };
    }

    /* ─────────────────────────── deadlocks ─────────────────────────── */

    /// <summary>
    /// The recent deadlock events over the window — the viewer's <c>RecentDeadlocksSql</c> against the BASE
    /// <c>deadlocks</c> table (base, for the V7 victim-plan column). The parsed
    /// <see cref="DeadlockAlertRow.ProcessSummary"/> is computed on access from the graph XML. $1 server_id,
    /// $2/$3 window (naive UTC), $4 row cap — a parameter for the same reason as
    /// <see cref="BlockedProcessReportsSql"/>'s: it was <c>LIMIT 50</c> under a tool that advertised
    /// <c>limit</c>, so a caller asking for 100 deadlocks silently got 50 and a payload that called them
    /// <c>total_deadlocks</c>.
    /// </summary>
    public const string RecentDeadlocksSql = RecentDeadlocksBody + """

        ORDER BY deadlock_time DESC
        LIMIT $4
        """;

    /// <summary>The same read restricted to rows that CARRY a graph — the population <c>get_deadlock_detail</c>
    /// pages over, so its <c>limit</c> counts graphs rather than rows it will have to discard. Same parameters
    /// as <see cref="RecentDeadlocksSql"/>.</summary>
    public const string RecentDeadlocksWithGraphSql = RecentDeadlocksBody + """

        AND   deadlock_graph_xml IS NOT NULL
        AND   deadlock_graph_xml <> ''
        ORDER BY deadlock_time DESC
        LIMIT $4
        """;

    /// <summary>Windows on <c>deadlock_time</c> (when the deadlock happened); $5 is the
    /// <see cref="EventWindowFloor"/> for $2, with no upper bound so a late-collected deadlock still lists. The last
    /// column (#5236) is the row's <c>deadlock_id</c>, which with <c>collection_time</c> is its store key. The victim plan column is
    /// deliberately NOT in this projection, for the reason <see cref="BlockedProcessReportsSql"/> gives (a compressed chunk
    /// decompresses every named column of every batch it scans, and the plan text rode through the per-chunk sorts: a 7-day list
    /// read went from 0.3 s to 1.9 s on a server where half the deadlocks carry a plan). The flag comes from
    /// <see cref="DeadlockVictimPlanFlagsSql"/>, for the page's rows only.</summary>
    private const string RecentDeadlocksBody = """
        SELECT
            collection_time,
            deadlock_time,
            victim_process_id,
            victim_sql_text,
            deadlock_graph_xml,
            database_name,
            deadlock_id
        FROM deadlocks
        WHERE server_id = $1
        AND   deadlock_time > $2
        AND   deadlock_time <= $3
        AND   collection_time >= $5
        """;

    /// <summary>
    /// The victim-plan flag for ONE PAGE of <see cref="RecentDeadlocksSql"/> rows (#5236), found by the rows' own store key:
    /// $1 server_id, $2 the page's <c>collection_time</c> values (<c>timestamp[]</c>), $3 the page's <c>deadlock_id</c> values
    /// (<c>bigint[]</c>). The predicate is <c>IS NOT NULL AND &lt;&gt; ''</c>, the one
    /// <see cref="DarlingStoredPlanReader.DeadlockVictimPlanSql"/> reads with.
    /// </summary>
    public const string DeadlockVictimPlanFlagsSql = """
        SELECT
            collection_time,
            deadlock_id,
            (victim_query_plan_xml IS NOT NULL AND victim_query_plan_xml <> '') AS has_victim_plan
        FROM deadlocks
        WHERE server_id = $1
        AND   collection_time = ANY($2)
        AND   deadlock_id = ANY($3)
        """;

    /// <summary>
    /// Fills <c>HasVictimPlan</c> on one page of <c>get_deadlocks</c> (#5236), by <see cref="DeadlockVictimPlanFlagsSql"/>: one
    /// statement over the page's own rows, issued after the page is known.
    /// </summary>
    public static async Task ReadVictimPlanFlagsAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyCollection<DeadlockReadRow> page, CancellationToken cancellationToken = default)
    {
        var keyed = new List<DeadlockReadRow>(page.Count);
        foreach (var row in page)
        {
            if (row.DeadlockId is not null)
            {
                keyed.Add(row);
            }
        }

        if (keyed.Count == 0)
        {
            return;
        }

        var times = new DateTime[keyed.Count];
        var ids = new long[keyed.Count];
        for (var i = 0; i < keyed.Count; i++)
        {
            times[i] = DateTime.SpecifyKind(keyed[i].CollectionTime, DateTimeKind.Unspecified);
            ids[i] = keyed[i].DeadlockId!.Value;
        }

        var flags = new Dictionary<(DateTime Time, long Id), bool>();
        await using var command = postgres.CreateCommand(DeadlockVictimPlanFlagsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Timestamp, Value = times });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Bigint, Value = ids });
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                flags[(reader.GetDateTime(0), reader.GetInt64(1))] = !reader.IsDBNull(2) && reader.GetBoolean(2);
            }
        }

        ApplyVictimPlanFlags(keyed, flags);
    }

    /// <summary>Sets <c>HasVictimPlan</c> on every row whose (collection_time, deadlock_id) pair is in <paramref name="flags"/>.</summary>
    internal static void ApplyVictimPlanFlags(IEnumerable<DeadlockReadRow> rows, IReadOnlyDictionary<(DateTime Time, long Id), bool> flags)
    {
        foreach (var row in rows)
        {
            if (row.DeadlockId is { } id && flags.TryGetValue((row.CollectionTime, id), out var has))
            {
                row.HasVictimPlan = has;
            }
        }
    }

    /// <summary>The newest <paramref name="cap"/> deadlocks over the window — every row, or with
    /// <paramref name="graphOnly"/> only those carrying a graph. Callers detecting truncation pass
    /// <c>limit + 1</c> and read the extra row as the signal.</summary>
    public static async Task<List<DeadlockReadRow>> GetRecentDeadlocksAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int cap, bool graphOnly = false, CancellationToken cancellationToken = default)
    {
        var rows = new List<DeadlockReadRow>();
        await using var command = postgres.CreateCommand(graphOnly ? RecentDeadlocksWithGraphSql : RecentDeadlocksSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        DarlingMcpReadParameters.AddInt(command, cap);
        DarlingMcpReadParameters.AddTimestamp(command, EventWindowFloor.For(startUtc));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new DeadlockReadRow
            {
                CollectionTime = reader.GetDateTime(0),
                DeadlockTime = reader.IsDBNull(1) ? null : reader.GetDateTime(1),
                VictimProcessId = reader.IsDBNull(2) ? "" : reader.GetString(2),
                VictimSqlText = reader.IsDBNull(3) ? "" : reader.GetString(3),
                DeadlockGraphXml = reader.IsDBNull(4) ? "" : reader.GetString(4),
                DatabaseName = reader.IsDBNull(5) ? null : reader.GetString(5),
                DeadlockId = reader.IsDBNull(6) ? null : reader.GetInt64(6),
            });
        }

        return rows;
    }
}
