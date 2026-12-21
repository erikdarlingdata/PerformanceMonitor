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
/// Service-side stored reads for the blocking and deadlock MCP tools (<see cref="DarlingMcpBlockingTools"/>), keyed by
/// <c>server_id</c> and windowed on the naive-UTC <c>collection_time</c> prefix. They reproduce the viewer's
/// <c>ViewerDataService.Blocking.cs</c> / <c>.Deadlock.cs</c> reads because the MCP host cannot reference the WPF viewer.
/// <para>The blocked-process read uses the shared <see cref="BlockedProcessReportMerge"/> (XE preferred, DMV fallback), and
/// the row types derive from <see cref="BlockedProcessAlertRow"/> / <see cref="DeadlockAlertRow"/> so they cannot drift from
/// Lite. It reads the base tables, since the V7 best-effort plan columns are not reliably projected through the frozen
/// <c>SELECT *</c> views on an upgraded store, and <c>v_dmv_blocking_snapshots</c> for the DMV fallback (no report XML).
/// The SQL is in public consts so Darling.Tests can pin it without a live Postgres.</para>
/// <para>Two clock frames in one row, reconciled at the read boundary. A blocked-process row's <c>event_time</c> is naive UTC
/// on both arms, while the six transaction and batch stamps beside it are the monitored server's local clock (parsed from
/// the report XML's <c>lasttranstarted</c> / <c>lastbatchstarted</c> / <c>lastbatchcompleted</c> on the report arm, verbatim
/// <c>transaction_begin_time</c> on the DMV arm). The SQL returns them as stored, and the reader converts each to naive UTC
/// through the server's <see cref="ServerClock"/> (<see cref="DarlingServerClockReader"/>), leaving the stored frame local so
/// collectors compare local with local. The clock follows the server's time zone where SQL Server reports one, so a stamp
/// from before a daylight saving change is not an hour off (#4793). Otherwise it is the newest
/// <c>server_properties.utc_offset_minutes</c> (V16), and a server with none reads as UTC.</para>
/// <para>The conversion matters because these stamps show whether a blocker's transaction predates the blocking event. Read
/// as UTC while local, they are early by the server's offset, which inverts that ordering. The window stays on
/// <c>collection_time</c>, so no row selection changes.</para>
/// <para>Tool shapes mirror Lite's <c>McpBlockingTools</c> field for field. The Dashboard's <c>get_blocking</c> carries
/// <c>blocking_tree</c> / <c>wait_time_sec</c> / <c>activity</c> from its SQL Server wide store, which the Postgres store
/// lacks, so get_blocking here returns the store-native blocked/blocking pair rows under the Dashboard name and params.</para>
/// </summary>
internal static class DarlingBlockingReader
{
    /// <summary>
    /// How many rows the incident readers scan when a <c>dedup_key</c> is supplied (#3541).
    /// <para>The fingerprint filter must run over the whole window before <c>limit</c> applies (#2159), so a cap never discards
    /// the incident the key names. The scan is bounded by this constant, over-fetched by one so the tool can see the ceiling
    /// bite and say so in the no-match message.</para>
    /// <para>2,000 and not unbounded because a scan row carries heavy columns (the deadlock key comes from the graph XML, the
    /// blocking key from both SQL texts, 3-6 KB of report XML), keeping a worst-case scan in the low tens of megabytes. Not
    /// 5,000, which the analysis pair-row readers use, because those skip the XML. A window past it is reported as
    /// <c>scan_truncated</c> with the remedy named: anchor <c>as_of</c> at the alert time with a narrow <c>hours_back</c>.</para>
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

        /// <summary>#5632, DMV-snapshot rows only (the report XML has none of these three, so they are null on an XE report row unless a
        /// same-minute DMV row was folded in by BlockedProcessReportMerge, and the open transaction count is also on a report row,
        /// #7497): when the head blocker's session signed in, converted from the monitored server's clock to UTC at the read. A later
        /// kill step compares it with the server's own value. On a folded row it is the login time of the session the DMV snapshot
        /// saw in that minute, which is the session a kill would match.</summary>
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
    /// The XE blocked-process-report read: the viewer's <c>BlockedProcessReportsSql</c> projection trimmed to the columns Lite's
    /// get_blocked_process_reports surfaces, from the base table (V7 plan-column safety). The six transaction and batch stamps
    /// come back in the server's local clock and <see cref="MapXeRow"/> converts them to naive UTC (#4793). <c>event_time</c> is
    /// the XE <c>@timestamp</c>, already UTC, so it is left alone. $1 server_id, $2/$3 window (naive UTC), $4 row cap, $5 the
    /// <see cref="EventWindowFloor"/>, $6 database filter (<c>text[]</c>, NULL = all; #5244).
    /// <para><see cref="DatabaseFilter.Clause"/> on <c>database_name</c> at $6 sits in the WHERE before ORDER BY / LIMIT, so the
    /// cap is the top N of the chosen databases.</para>
    /// <para>The cap is a parameter (#3541) and the tool passes <c>limit + 1</c>, reading the extra row as the truncation signal.
    /// A literal <c>LIMIT 200</c> answered a 24-hour question from its newest 200 rows with nothing saying so.</para>
    /// <para>Two consts share one body: this one, and <see cref="BlockedProcessReportsWithXmlSql"/>, which adds the report-XML
    /// predicate in SQL so <c>get_blocked_process_xml</c> pages over exactly the rows it can return. Filtering for XML in C# after
    /// a capped fetch read a page of graph-less rows as "no XML in the window" while older rows sat behind the cap.</para>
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

    /// <summary>The shared projection and window predicate behind the two XE consts above. It windows on the report's own
    /// <c>event_time</c> as the viewer grid and Lite do. $5 is the <see cref="EventWindowFloor"/> for $2, a partition-column bound
    /// with no upper limit so an event collected late (after an outage) still lists. Private so the executable statements stay the
    /// two public consts the tests pin.
    /// <para>Columns 35 and 36 (#5236) are the row's store key, <c>collection_time</c> and <c>blocked_report_id</c>.
    /// <c>blocking_open_transaction_count</c> (#7497) is last. The plan columns are deliberately not in this projection: in a
    /// compressed chunk every named column is decompressed for each batch scanned, the list scans every row from the floor to now
    /// (no <c>event_time</c> index) and sorts, and a flag computed here ran after the per-chunk sorts, so each row's whole plan text
    /// (about 29 KB) went through them. A 7-day list read went from 0.5 s to 0.6 s and the deadlock list from 0.3 s to 1.9 s with
    /// 217 MB of sort spill. The flags come from <see cref="BlockedPlanFlagsSql"/>, one statement for the page's rows only.
    /// (<c>&lt;&gt; ''</c> compares lengths and does not detoast a heap tuple, so an uncompressed chunk never showed the cost.)</para></summary>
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
    /// The plan-presence flags for one page of <see cref="BlockedProcessReportsSql"/> rows (#5236), found by the rows' store key:
    /// $1 server_id, $2 the page's <c>collection_time</c> values (<c>timestamp[]</c>), $3 its <c>blocked_report_id</c> values
    /// (<c>bigint[]</c>). Both arrays name the same rows, so <see cref="ApplyBlockedPlanFlags"/> maps back by the (time, id) pair.
    /// The segment and time columns let TimescaleDB skip chunks and batches holding none of the page's rows, so only those
    /// decompress the plan columns.
    /// <para>The predicate is <c>IS NOT NULL AND &lt;&gt; ''</c>, the same as <see cref="DarlingStoredPlanReader.BlockedPlanSql"/>
    /// and <see cref="DarlingStoredPlanReader.BlockingPlanSql"/>, so a flagged row is one those reads can answer.</para>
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
    /// The always-on DMV blocking-snapshot fallback read: the viewer's <c>DmvBlockingSnapshotsSql</c> projection (no report XML,
    /// isolation levels, transaction and batch times, or priorities). Its <c>event_time</c> is the collector's naive-UTC
    /// <c>collection_time</c> (<c>DmvBlockingSnapshotCollector</c>), while its two transaction stamps come off
    /// <c>sys.dm_tran_active_transactions</c> in server-local time, so <see cref="MapDmvRow"/> converts those two columns.
    /// $1 server_id, $2/$3 window (naive UTC), $4 row cap, $5 database filter (<c>text[]</c>, NULL = all; #5244). The DMV arm
    /// has no floor, so its filter takes $5 where the XE read's takes $6.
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
    /// collector's newest successful run, and whether the DMV snapshot collector had a successful run. The newest run decides, as
    /// for every collector count (<see cref="BlockedProcessThresholdOffNote"/>), so a threshold set during the window is on by its
    /// end. Two index walks on the run log, made only for an answer that found no event.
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
    /// <c>blocked process threshold (s)</c> at 0 and the DMV snapshot collector ran in the window. Both are needed because the
    /// sentence an empty answer adds says reports are off and snapshots still answer, true only of a window the snapshot
    /// collector covered. False leaves the answer as it is.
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
    /// The recent blocked-process reports over the window: the XE rows plus the DMV-fallback rows for any (blocked, blocker)
    /// SPID pair the XE session did not capture in the same minute, merged and re-capped to the newest
    /// <paramref name="cap"/> by <see cref="BlockedProcessReportMerge"/> (Lite's semantics).
    /// <para>The cap is the caller's. A caller detecting truncation passes <c>limit + 1</c> and checks whether the extra row came
    /// back. The XE arm fetches exactly <paramref name="cap"/>. The DMV arm fetches <paramref name="cap"/> plus the XE row count,
    /// because the merge drops a DMV row for every (pair, minute) an XE row covers and the DMV collector samples once per
    /// cycle, so at most one DMV row hides behind each XE row. At the bare cap, a surplus made only of XE-covered rows would
    /// vanish in the merge and a full page would read as complete. A result of exactly <paramref name="cap"/> rows means "at
    /// least this many", a shorter one "all of them".</para>
    /// </summary>
    public static Task<List<BlockedProcessReadRow>> GetRecentBlockedProcessReportsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int cap, CancellationToken cancellationToken = default) =>
        GetRecentBlockedProcessReportsAsync(postgres, serverId, startUtc, endUtc, cap, DatabaseFilter.All, cancellationToken);

    /// <summary>
    /// The same read over a set of databases (#5244): <paramref name="databases"/> empty (<see cref="DatabaseFilter.All"/>) is
    /// every database, otherwise both arms keep only the named databases' rows, so the cap, the DMV arm's <c>cap + XE rows</c>
    /// over-fetch and the merge all run over the chosen databases.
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
    /// The newest <paramref name="cap"/> XE blocked-process reports that carry a report XML, the population
    /// <c>get_blocked_process_xml</c> pages over. XE arm only, since the DMV fallback never has a report and merging it in would
    /// add rows discarded after the cap. Callers detecting truncation pass <c>limit + 1</c>.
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
    /// The report writes 1900-01-01T00:00:00 in the server's clock for a session with no last batch or no open transaction
    /// (<see cref="BlockedProcessReportSentinel"/>). Shifted to UTC it is still a day inside the floor, so each of the six stamps
    /// is nulled here instead of reading as a measured date near 1900.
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
    /// Fills <c>HasBlockedPlan</c> / <c>HasBlockingPlan</c> on the XE rows of one <c>get_blocking</c> page (#5236) with one
    /// <see cref="BlockedPlanFlagsSql"/> statement over the page's rows. A page of only DMV snapshots issues none.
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
    /// The recent deadlock events over the window: the viewer's <c>RecentDeadlocksSql</c> against the base <c>deadlocks</c> table
    /// (V7 victim-plan column). <see cref="DeadlockAlertRow.ProcessSummary"/> is computed on access from the graph XML. $1
    /// server_id, $2/$3 window (naive UTC), $4 row cap, a parameter like <see cref="BlockedProcessReportsSql"/>'s, since a literal
    /// <c>LIMIT 50</c> silently trimmed a caller's <c>limit</c> of 100.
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

    /// <summary>Windows on <c>deadlock_time</c>. $5 is the <see cref="EventWindowFloor"/> for $2, with no upper bound so a
    /// late-collected deadlock still lists. The last column (#5236) is <c>deadlock_id</c>, which with <c>collection_time</c> is
    /// the store key. The victim plan column is not in this projection, for the reason <see cref="BlockedProcessReportsSql"/>
    /// gives: a compressed chunk decompresses every named column, and plan text through the per-chunk sorts took a 7-day list
    /// read from 0.3 s to 1.9 s. The flag comes from <see cref="DeadlockVictimPlanFlagsSql"/> for the page's rows only.</summary>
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
    /// The victim-plan flag for one page of <see cref="RecentDeadlocksSql"/> rows (#5236), found by store key: $1 server_id,
    /// $2 the page's <c>collection_time</c> values (<c>timestamp[]</c>), $3 its <c>deadlock_id</c> values (<c>bigint[]</c>).
    /// The predicate is <c>IS NOT NULL AND &lt;&gt; ''</c>, the one <see cref="DarlingStoredPlanReader.DeadlockVictimPlanSql"/> reads with.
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
