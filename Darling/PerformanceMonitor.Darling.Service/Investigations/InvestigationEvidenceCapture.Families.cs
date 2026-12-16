using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using System.Xml;
using System.Xml.Linq;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Investigations;

/// <summary>
/// The deadlock, blocking and regression evidence families (#6002, #5632 Phase C C6). Each read takes the store's collected
/// rows only and COPIES what it keeps into the frozen section: the section never points at a collected row, so it outlives the
/// row's retention (a deadlock on a temporary table keeps the temporary object's name after the graph row ages out).
/// Collected text sits under the keys <c>mcp.dataDetail</c> masks when the evidence is served: statements under
/// <c>sql_text</c>, <c>statement_text</c> and <c>input_buffer</c>, logins and hosts under their own keys, report XML by shape,
/// and compiled values under <c>compiled_value</c>.
/// </summary>
public sealed partial class InvestigationEvidenceCapture
{
    /// <summary>A deadlock party's statement is kept up to this many characters.</summary>
    public const int DeadlockStatementMaxChars = 1000;

    /// <summary>A deadlock keeps this many parties, the victims first, and says how many more it had (<c>parties_dropped</c>), so
    /// one deadlock of many parties cannot outgrow the section cap and take every row with it (#6002 review).</summary>
    public const int DeadlockPartiesMax = 8;

    /// <summary>A deadlock keeps this many of the objects its resources name, in graph order, and says how many more it had
    /// (<c>objects_dropped</c>).</summary>
    public const int DeadlockObjectsMax = 20;

    /// <summary>How far before the window end <c>regression_targets</c> looks for a target's plans: one day, so one capture
    /// reads one day of the server's Query Store rows and not the detector's fourteen.</summary>
    public static readonly TimeSpan RegressionLookback = TimeSpan.FromDays(1);

    /// <summary>A target's newest plan costs at least this many times its cheapest plan's CPU per call: the PLAN_REGRESSION
    /// detector's own 2x (aliased).</summary>
    public const int RegressionFactor = PlanInputComparison.PerRowFactor;

    /// <summary>How far before the window start the head blocker's statement is looked for in <c>query_stats</c>: a cached
    /// statement is re-collected every query_stats run, so a day holds any statement still in the plan cache.</summary>
    public static readonly TimeSpan StatementLookback = TimeSpan.FromDays(1);

    /// <summary>The deadlocks in the window, newest first. $1 server, $2 and $3 the window on <c>deadlock_time</c>, $4 the
    /// partition floor (<see cref="EventWindowFloor"/>).</summary>
    internal const string DeadlocksSql = $@"
SELECT deadlock_time, database_name, victim_process_id, deadlock_graph_xml
FROM deadlocks
WHERE server_id = $1
  AND deadlock_time >= $2
  AND deadlock_time <= $3
  AND collection_time >= $4
  AND deadlock_graph_xml IS NOT NULL
  AND deadlock_graph_xml <> ''
ORDER BY deadlock_time DESC
LIMIT 10";

    /// <summary>The blocked-process reports in the window, newest first, at most 500 of them. Same parameters as
    /// <see cref="DeadlocksSql"/>. In a window with more, the oldest are not read: a chain link only an older report shows is
    /// then missing, and the head is resolved over the links that were read (a blocked session's head can be named one link
    /// short of the true head, never an error).</summary>
    internal const string BlockedReportsSql = @"
SELECT event_time, database_name, blocked_spid, blocked_ecid, blocking_spid, blocking_ecid, wait_time_ms, wait_resource, lock_mode,
       contentious_object, blocked_sql_text, blocking_sql_text, blocked_login_name, blocking_login_name, blocked_host_name,
       blocking_host_name, blocking_client_app, blocking_status, blocked_process_report_xml
FROM blocked_process_reports
WHERE server_id = $1
  AND event_time >= $2
  AND event_time <= $3
  AND collection_time >= $4
  AND " + PerformanceMonitor.Common.BlockingWaits.NotSelfWaitSql + @"
ORDER BY event_time DESC, wait_time_ms DESC
LIMIT 500";

    /// <summary>The statements a set of (sql handle, statement offsets) triples name, newest per triple, from the store's
    /// <c>query_stats</c>, which keeps each statement's own text with its handle and offsets. One read for every head blocker
    /// of a capture (#6002 review: one lookup per head was up to ten reads on an unindexed handle). $1 server, $2 the handles as
    /// the collector writes them (<c>CONVERT(varchar, sql_handle, 1)</c>), $3 and $4 the offsets, aligned with $2, $5 the floor
    /// on <c>collection_time</c>.</summary>
    internal const string StatementsByOffsetSql = @"
SELECT DISTINCT ON (q.sql_handle, q.statement_start_offset, q.statement_end_offset)
       q.sql_handle, q.statement_start_offset, q.statement_end_offset, q.query_text
FROM v_query_stats AS q
JOIN unnest($2::text[], $3::integer[], $4::integer[]) AS k (sql_handle, stmt_start, stmt_end)
  ON q.sql_handle = k.sql_handle
 AND q.statement_start_offset = k.stmt_start
 AND q.statement_end_offset = k.stmt_end
WHERE q.server_id = $1
  AND q.collection_time >= $5
  AND q.query_text IS NOT NULL
  AND btrim(q.query_text) <> ''
ORDER BY q.sql_handle, q.statement_start_offset, q.statement_end_offset, q.collection_time DESC";

    /// <summary>
    /// The regression targets (#6002): per query, its newest plan against its cheapest plan over <see cref="RegressionLookback"/>,
    /// kept when the newest costs at least <see cref="RegressionFactor"/> times the cheapest per call, as the PLAN_REGRESSION
    /// detector compares them. The interval dedup is the detector's (latest collection per interval). A plan is a query_plan_hash
    /// (#10260): a plan_id that carries two hashes is two plans with their own costs, a hash with fewer than 25 executions or
    /// none is never compared, and the pair is two different hashes. Each side names the plan_id of its hash group that no other
    /// hash group holds, the one of the hash's newest row. A target that has not run since the window start is KEPT, with
    /// <c>window_executions</c> 0, and the capture marks it <c>stopped_running</c>.
    /// $1 server, $2 the lookback start, $3 the window start, $4 the window end, $5 the factor, $6 the row cap.
    /// </summary>
    internal const string RegressionTargetsSql = @"
WITH deduped AS (
    SELECT database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time,
           (array_agg(query_plan_hash ORDER BY collection_time DESC, execution_count DESC))[1] AS query_plan_hash,
           (array_agg(query_hash ORDER BY collection_time DESC, execution_count DESC))[1] AS query_hash,
           (array_agg(execution_count ORDER BY collection_time DESC, execution_count DESC))[1] AS execution_count,
           (array_agg(avg_cpu_time_us ORDER BY collection_time DESC, execution_count DESC))[1] AS avg_cpu_time_us,
           (array_agg(last_execution_time ORDER BY collection_time DESC, execution_count DESC))[1] AS last_execution_time
    FROM v_query_store_stats
    WHERE server_id = $1
      AND execution_type_desc = 'Regular'
      AND last_execution_time >= $2
      AND collection_time >= $2
      AND first_execution_time <= $4
    GROUP BY database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time
), plan_hashes AS (
    -- One row per (plan_id, hash) (#10260): Query Store reuses a plan_id after a clear, a restore or a database recreate renumbers its ids, so one plan_id can name two plans, each
    -- with its own cost. hashes_of_plan_id counts the hashes the plan_id carries in the query (a NULL hash names no plan), for the pick of a plan_id below.
    -- #10262: the two statements a renumbered query_id can hold are never two plans of one query, and #11408: a plan key (query, plan_id, plan hash)
    -- is one row, whose hash is the one its rows carry and NULL when they carry two or more or a NULL one (the pick the fact's plan_agg takes), so one
    -- statement whose hash moves is one query. hash_groups keys such a query by (database, query_id) alone. hashes_of_plan_id stays over every
    -- statement of the query_id: the stored plan is one per plan_id.
    SELECT database_name, query_id, plan_id, query_plan_hash,
           CASE WHEN COUNT(query_hash) = COUNT(*) AND MIN(query_hash) = MAX(query_hash) THEN MIN(query_hash) END AS query_hash,
           SUM(execution_count) AS executions,
           SUM(avg_cpu_time_us * execution_count)::double precision / NULLIF(SUM(execution_count), 0) AS cpu_per_exec_us,
           MAX(last_execution_time) AS last_execution_time,
           COALESCE(SUM(execution_count) FILTER (WHERE last_execution_time >= $3), 0) AS window_executions,
           COUNT(query_plan_hash) OVER (PARTITION BY database_name, query_id, plan_id) AS hashes_of_plan_id
    FROM deduped
    GROUP BY database_name, query_id, plan_id, query_plan_hash
    HAVING SUM(execution_count) > 0
), moving AS (
    -- #11408: the queries whose statement hash moves, as the fact's moving CTE reads them (PgFactCollector.QueryPerf.cs says why). This read keys a query by
    -- (database, query_id), as it always has, with no replica.
    SELECT DISTINCT database_name AS mv_database_name, query_id AS mv_query_id
    FROM plan_hashes
    WHERE query_hash IS NULL
      AND query_plan_hash IS NOT NULL
), hash_groups AS (
    -- The fact's plan_dedup grain: one group per (database, query, hash) over its plan_ids. A group is eligible to be compared when it has a hash and at least 25 executions, the
    -- fact's floor, so a one-execution group, and a group of rows with no hash, never take the newest or the cheapest rank. An ineligible group still feeds the query's last run and
    -- window executions, which say whether the query ran at all.
    -- plan_id is the group's pick: the third element of the largest (one hash, last run, id) triple, a plain max over text[] the planner can hash-aggregate. The first element is 1
    -- for a plan_id that carries one hash in the query, so a plan_id another hash group also holds is picked only when the group has no other. The time is a fixed-width digit
    -- string ('' for a NULL time, below every date), the id is left-padded, and every element carries COLLATE ""C"", so the max compares bytes.
    SELECT h.database_name, h.query_id, CASE WHEN m.mv_query_id IS NULL THEN h.query_hash END AS query_hash, h.query_plan_hash,
           SUM(h.executions) AS executions,
           SUM(h.cpu_per_exec_us * h.executions) / NULLIF(SUM(h.executions), 0) AS cpu_per_exec_us,
           MAX(h.last_execution_time) AS last_execution_time,
           SUM(h.window_executions) AS window_executions,
           ((max(ARRAY[CASE WHEN h.hashes_of_plan_id <= 1 THEN '1' ELSE '0' END COLLATE ""C"",
                       COALESCE(to_char(h.last_execution_time, 'YYYYMMDDHH24MISSUS'), '') COLLATE ""C"",
                       lpad(h.plan_id::text, 20, '0') COLLATE ""C""]))[3])::bigint AS plan_id,
           (h.query_plan_hash IS NOT NULL AND SUM(h.executions) >= 25) AS eligible
    FROM plan_hashes AS h
    LEFT JOIN moving AS m
      ON  m.mv_database_name = h.database_name
      AND m.mv_query_id = h.query_id
    GROUP BY h.database_name, h.query_id, CASE WHEN m.mv_query_id IS NULL THEN h.query_hash END, h.query_plan_hash
), ranked AS (
    SELECT h.*,
           ROW_NUMBER() OVER (PARTITION BY database_name, query_id, query_hash, eligible ORDER BY last_execution_time DESC NULLS LAST, query_plan_hash DESC) AS newest,
           ROW_NUMBER() OVER (PARTITION BY database_name, query_id, query_hash, eligible ORDER BY cpu_per_exec_us ASC NULLS LAST, query_plan_hash) AS cheapest
    FROM hash_groups AS h
), pairs AS (
    -- One row per query that holds its newest and its cheapest eligible hash group side by side: each side is the one row of its rank, taken with a conditional aggregate, so the
    -- statement has no join of the ranked rows to themselves, whose row estimate (a rank of one in a partition) the planner cannot tell from a handful of rows and so plans as a nested
    -- loop that rescans the CTE per row. The query's last run and its window executions are over every hash group of the query, an ineligible group included.
    SELECT database_name, query_id, query_hash,
           MAX(last_execution_time) AS query_last_execution,
           SUM(window_executions) AS query_window_executions,
           MAX(plan_id) FILTER (WHERE eligible AND cheapest = 1) AS good_plan_id,
           MAX(query_plan_hash) FILTER (WHERE eligible AND cheapest = 1) AS good_plan_hash,
           MAX(cpu_per_exec_us) FILTER (WHERE eligible AND cheapest = 1) AS good_cpu_per_exec_us,
           MAX(executions) FILTER (WHERE eligible AND cheapest = 1) AS good_executions,
           MAX(plan_id) FILTER (WHERE eligible AND newest = 1) AS bad_plan_id,
           MAX(query_plan_hash) FILTER (WHERE eligible AND newest = 1) AS bad_plan_hash,
           MAX(cpu_per_exec_us) FILTER (WHERE eligible AND newest = 1) AS bad_cpu_per_exec_us,
           MAX(executions) FILTER (WHERE eligible AND newest = 1) AS bad_executions
    FROM ranked
    GROUP BY database_name, query_id, query_hash
)
SELECT p.database_name, p.query_id,
       p.bad_cpu_per_exec_us / p.good_cpu_per_exec_us AS regression_factor,
       p.query_last_execution AS last_execution_time,
       CAST(p.query_window_executions AS bigint) AS window_executions,
       p.good_plan_id, p.good_plan_hash, p.good_cpu_per_exec_us,
       CAST(p.good_executions AS bigint) AS good_executions,
       p.bad_plan_id, p.bad_plan_hash, p.bad_cpu_per_exec_us,
       CAST(p.bad_executions AS bigint) AS bad_executions
FROM pairs AS p
WHERE p.good_plan_hash IS NOT NULL
  AND p.bad_plan_hash IS NOT NULL
  AND p.good_plan_hash <> p.bad_plan_hash
  AND p.good_cpu_per_exec_us > 0
  AND p.bad_cpu_per_exec_us >= $5 * p.good_cpu_per_exec_us
  -- #6548: SQL Server own housekeeping statements (change tracking cleanup and the like) are not application code. Left
  -- out BEFORE the row cap, so they cannot use up its rows.
  AND NOT EXISTS (SELECT 1 FROM query_store_text AS x
                  WHERE x.server_id = $1
                    AND x.database_name = p.database_name
                    AND x.query_id = p.query_id
                    AND (lower(x.query_sql_text) ~ '" + InternalStatements.LowerTextPattern + @"'
                          -- #6665: or the monitor's own statement (its collector-side drop never fires on Darling)
                          OR " + PerformanceMonitor.Darling.Storage.QueryStoreSelfStatement.SelfOfStoredText + @"))
ORDER BY p.bad_cpu_per_exec_us / p.good_cpu_per_exec_us DESC, p.database_name, p.query_id, p.query_hash NULLS LAST
LIMIT $6";

    /// <summary>
    /// <c>deadlocks</c>: each deadlock in the window with its parties (from the shared graph parser) and the objects and
    /// indexes its resources name, read from the graph at capture and COPIED into the row. A temporary object's generated name
    /// (<c>#orders_____…</c>) is kept as the graph spells it. The whole graph goes through the statement filter (#4348) before
    /// it is parsed or any statement is cut, so a cut can never hide a statement the filter would name. A deadlock keeps
    /// <see cref="DeadlockPartiesMax"/> parties and <see cref="DeadlockObjectsMax"/> objects, with counts of the rest. A graph
    /// the filter withholds whole (#9873: its read budget ran out, or it could not be read safely) has no parties or objects
    /// and carries <c>graph_withheld</c> with the reason, so a row with no parties is never read as a deadlock that had none;
    /// the time, database and victim id come from the row's own columns.
    /// </summary>
    private async Task<List<JsonObject>> ReadDeadlocksAsync(int serverId, DateTime from, DateTime to, CancellationToken cancellationToken)
    {
        var rows = new List<JsonObject>();
        await using var command = _store.CreateCommand(DeadlocksSql);
        command.CommandTimeout = CommandTimeoutSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, from, to);
        DarlingMcpReadParameters.AddTimestamp(command, EventWindowFloor.For(from));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            rows.Add(DeadlockRow(
                reader.GetDateTime(0), reader.IsDBNull(1) ? null : reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetString(2),
                FilterXml(reader.GetString(3)) ?? ""));
        }

        return rows;
    }

    /// <summary>One <c>deadlocks</c> row from the row's own columns and its graph AFTER the statement filter (#9873). A graph the
    /// filter withheld whole parses to no process, which would read as a deadlock that had none, so the row says the graph was
    /// withheld (<c>graph_withheld</c>), leaves the parties and objects empty and does not say whether the deadlock was parallel.
    /// A graph the filter only cut values out of is read as usual.</summary>
    internal static JsonObject DeadlockRow(DateTime deadlockTime, string? database, string? victimProcessId, string graph)
    {
        var withheld = IsWithheldWhole(graph);
        var model = withheld ? DeadlockGraphParser.Parse("") : DeadlockGraphParser.Parse(graph);
        var parties = new JsonArray();
        /* The victims first, then graph order, so the cap never drops the victim. */
        var kept = model.Processes.OrderByDescending(p => p.IsVictim).Take(DeadlockPartiesMax).ToList();
        foreach (var p in kept)
        {
            parties.Add(new JsonObject
            {
                ["process_id"] = p.Id,
                ["spid"] = p.Spid,
                ["is_victim"] = p.IsVictim,
                ["database_name"] = p.DatabaseName,
                ["proc_name"] = p.ProcName,
                ["lock_mode"] = p.LockMode,
                ["wait_resource"] = p.WaitResource,
                ["contentious_object"] = p.ContentiousObject,
                ["isolation_level"] = p.IsolationLevel,
                ["login_name"] = p.LoginName,
                ["host_name"] = p.HostName,
                ["client_app"] = p.ClientApp,
                ["sql_text"] = Cut(p.SqlText, DeadlockStatementMaxChars),
            });
        }

        var objects = withheld ? new JsonArray() : DeadlockObjects(graph);
        var objectsDropped = Math.Max(0, objects.Count - DeadlockObjectsMax);
        for (var i = 0; i < objectsDropped; i++)
            objects.RemoveAt(objects.Count - 1);
        var row = new JsonObject
        {
            ["deadlock_time"] = Value(deadlockTime),
            ["database_name"] = database,
            ["victim_process_id"] = victimProcessId,
            ["is_parallel"] = withheld ? null : model.IsParallel,
            ["objects"] = objects,
            ["parties"] = parties,
        };
        if (withheld)
            row["graph_withheld"] = InvestigationEvidenceWithheld.GraphReason;
        if (objectsDropped > 0)
            row["objects_dropped"] = objectsDropped;
        if (model.Processes.Count > kept.Count)
            row["parties_dropped"] = model.Processes.Count - kept.Count;
        return row;
    }

    /// <summary>Runs one whole document (a deadlock graph, a blocked-process report, a plan) through the statement filter
    /// under a fresh budget from <see cref="_newJudgeBudget"/> (#9873).</summary>
    private string? FilterXml(string? xml) =>
        string.IsNullOrEmpty(xml) ? xml : SensitiveStatements.Xml(xml, _newJudgeBudget());

    /// <summary>Whether the filter's answer for a document is the marker it returns for a document it withheld whole (#9873).
    /// A document the filter only cut values out of is not that marker.</summary>
    private static bool IsWithheldWhole(string? filtered) => SensitiveStatements.IsWithheldPlan(filtered);

    /// <summary>The objects and indexes a deadlock graph's resources name, once each: (resource kind, object name, index
    /// name, lock mode), in graph order. A graph that does not parse names none.</summary>
    internal static JsonArray DeadlockObjects(string? graphXml)
    {
        var objects = new JsonArray();
        var root = ParseXml(graphXml);
        if (root is null)
            return objects;

        var seen = new HashSet<(string, string?, string?)>();
        foreach (var list in root.DescendantsAndSelf().Where(e => e.Name.LocalName == "resource-list"))
        {
            foreach (var resource in list.Elements())
            {
                var objectName = (string?)resource.Attribute("objectname");
                var indexName = (string?)resource.Attribute("indexname");
                if (string.IsNullOrWhiteSpace(objectName) && string.IsNullOrWhiteSpace(indexName))
                    continue;
                var kind = resource.Name.LocalName;
                if (!seen.Add((kind, objectName, indexName)))
                    continue;
                objects.Add(new JsonObject
                {
                    ["kind"] = kind,
                    ["object_name"] = objectName,
                    ["index_name"] = indexName,
                    ["mode"] = (string?)resource.Attribute("mode"),
                });
            }
        }

        return objects;
    }

    /// <summary>One blocked-process report as the two blocking sections read it.</summary>
    private sealed record BlockedReport(
        DateTime EventTime, string? Database, int BlockedSpid, int BlockedEcid, int BlockingSpid, int BlockingEcid, long WaitMs,
        string? WaitResource, string? LockMode, string? ContentiousObject, string? BlockedSql, string? BlockingSql,
        string? BlockedLogin, string? BlockingLogin, string? BlockedHost, string? BlockingHost, string? BlockingApp,
        string? BlockingStatus, string? ReportXml);

    private async Task<List<BlockedReport>> ReadBlockedReportsAsync(int serverId, DateTime from, DateTime to, CancellationToken cancellationToken)
    {
        var reports = new List<BlockedReport>();
        await using var command = _store.CreateCommand(BlockedReportsSql);
        command.CommandTimeout = CommandTimeoutSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, from, to);
        DarlingMcpReadParameters.AddTimestamp(command, EventWindowFloor.For(from));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            string? S(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
            int I(int i) => reader.IsDBNull(i) ? 0 : Convert.ToInt32(reader.GetValue(i), CultureInfo.InvariantCulture);
            reports.Add(new BlockedReport(
                reader.GetDateTime(0), S(1), I(2), I(3), I(4), I(5),
                reader.IsDBNull(6) ? 0L : Convert.ToInt64(reader.GetValue(6), CultureInfo.InvariantCulture),
                S(7), S(8), S(9), S(10), S(11), S(12), S(13), S(14), S(15), S(16), S(17), S(18)));
        }

        return reports;
    }

    /// <summary>The session at the head of <paramref name="spid"/>'s chain: follow blocked to blocking through the window's
    /// reports (the newest report per blocked session) until a session that is not itself blocked; a cycle stops where it
    /// closes.</summary>
    private static int HeadOf(int spid, Dictionary<int, int> blockedBy)
    {
        var seen = new HashSet<int> { spid };
        var head = spid;
        while (blockedBy.TryGetValue(head, out var next) && next != 0 && seen.Add(next))
            head = next;
        return head;
    }

    /// <summary>
    /// <c>blocking_chains</c>: one row per blocked and blocking pair in the window (its longest wait), longest wait first, each
    /// with the head of its chain. Each row's report XML is returned beside the rows, aligned with them, for
    /// <see cref="FitReportXml"/> to fill in once the rows have their place under the cap.
    /// </summary>
    private async Task<SectionRead> ReadBlockingChainsAsync(int serverId, DateTime from, DateTime to, CancellationToken cancellationToken)
    {
        var reports = await ReadBlockedReportsAsync(serverId, from, to, cancellationToken).ConfigureAwait(false);
        var blockedBy = BlockedBy(reports);
        var chains = reports
            .GroupBy(r => (r.BlockedSpid, r.BlockingSpid))
            .Select(g => g.OrderByDescending(r => r.WaitMs).ThenByDescending(r => r.EventTime).First())
            .OrderByDescending(r => r.WaitMs).ThenBy(r => r.BlockedSpid).ThenBy(r => r.BlockingSpid)
            .Take(SectionRows)
            .ToList();
        var rows = chains.ConvertAll(r => new JsonObject
                {
                    ["event_time"] = Value(r.EventTime),
                    ["database_name"] = r.Database,
                    ["blocked_spid"] = r.BlockedSpid,
                    ["blocked_ecid"] = r.BlockedEcid,
                    ["blocking_spid"] = r.BlockingSpid,
                    ["blocking_ecid"] = r.BlockingEcid,
                    ["head_blocker_spid"] = HeadOf(r.BlockedSpid, blockedBy),
                    ["wait_time_ms"] = r.WaitMs,
                    ["wait_resource"] = r.WaitResource,
                    ["lock_mode"] = r.LockMode,
                    ["contentious_object"] = r.ContentiousObject,
                    ["blocked_sql_text"] = r.BlockedSql,
                    ["blocking_sql_text"] = r.BlockingSql,
                    ["blocked_login_name"] = r.BlockedLogin,
                    ["blocking_login_name"] = r.BlockingLogin,
                    ["blocked_host_name"] = r.BlockedHost,
                    ["blocking_host_name"] = r.BlockingHost,
                    ["report_xml"] = null,
                });
        /* #4348: each report goes through the statement filter whole, before FitReportXml cuts it. */
        return new SectionRead(rows, ReportXml: chains.ConvertAll(r => FilterXml(r.ReportXml)));
    }

    /// <summary>
    /// The <c>blocking_chains</c> content (#6002): the rows are placed first, by <see cref="Fit"/> with no report XML, and each kept
    /// row's report XML then takes what is left of <see cref="MaxSectionBytes"/>, in row order (longest wait first). A report that
    /// does not fit whole is cut at the cap and its row says <c>report_xml_truncated: true</c>; once the cap is spent, or when what is
    /// left is shorter than <see cref="MinReportXmlChars"/>, the report is cut to nothing and says so. A report is never left out
    /// silently and never cut at a fixed length. A cut report no
    /// longer parses as XML, so under <c>maskLiterals</c> or <c>metadataOnly</c> the masker withholds it whole.
    /// <para>#6002 review: every row with a report first takes its floor, <c>report_xml: ""</c> and <c>report_xml_truncated:
    /// true</c>, so a report placed earlier can never leave a later row's flag over the cap (the store refuses the whole write
    /// then). When the floors themselves do not fit, rows come off the tail, counted in <c>rows_dropped</c>.</para>
    /// </summary>
    internal static string FitReportXml(DateTime from, DateTime to, List<JsonObject> rows, IReadOnlyList<string?> reportXml)
    {
        var content = JsonNode.Parse(Fit(from, to, rows))!.AsObject();
        var kept = content["rows"]!.AsArray();
        for (var i = 0; i < kept.Count && i < reportXml.Count; i++)
        {
            if (string.IsNullOrEmpty(reportXml[i]))
                continue;
            kept[i]!.AsObject()["report_xml"] = "";
            kept[i]!.AsObject()["report_xml_truncated"] = true;
        }

        while (kept.Count > 0 && FittedBytes(content) > MaxSectionBytes)
        {
            kept.RemoveAt(kept.Count - 1);
            content["rows_dropped"] = (content["rows_dropped"]?.GetValue<int>() ?? 0) + 1;
        }

        for (var i = 0; i < kept.Count && i < reportXml.Count; i++)
        {
            var xml = reportXml[i];
            if (string.IsNullOrEmpty(xml))
                continue;
            var row = kept[i]!.AsObject();
            row.Remove("report_xml_truncated");
            row["report_xml"] = xml;
            if (FittedBytes(content) <= MaxSectionBytes)
                continue;

            /* The longest prefix that fits, by halving: the bytes a prefix takes grow with its length. The floor ("") is known
               to fit, so the search always ends inside the cap. */
            row["report_xml_truncated"] = true;
            int low = 0, high = xml.Length - 1;
            while (low < high)
            {
                var mid = (low + high + 1) / 2;
                row["report_xml"] = Prefix(xml, mid);
                if (FittedBytes(content) <= MaxSectionBytes)
                    low = mid;
                else
                    high = mid - 1;
            }

            /* #8090: a prefix shorter than an opening element's worth parses as nothing and costs a row of the reader's attention
               (a few bytes of room left "<" flagged truncated); it is cut to nothing instead, flagged the same way. */
            row["report_xml"] = Prefix(xml, low < MinReportXmlChars ? 0 : low);
        }

        return content.ToJsonString(Relaxed);
    }

    /// <summary>
    /// The fewest characters a cut <c>report_xml</c> keeps (#8090): an opening element's worth. When the longest prefix that fits
    /// under <see cref="MaxSectionBytes"/> is shorter, <see cref="FitReportXml"/> stores <c>""</c> with <c>report_xml_truncated:
    /// true</c>, the shape a report with no room at all already takes, rather than a fragment nothing can parse.
    /// </summary>
    internal const int MinReportXmlChars = 64;

    /// <summary>XML kept as written (<c>&lt;</c>, not its <c><</c> escape), as the jsonb column prints it, so the cap counts
    /// what is stored.</summary>
    private static readonly JsonSerializerOptions Relaxed = new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    private static int FittedBytes(JsonObject content) => StoredBytes(content.ToJsonString(Relaxed));

    /// <summary>The first <paramref name="length"/> characters, one fewer when that would split a surrogate pair.</summary>
    private static string Prefix(string text, int length) =>
        length > 0 && char.IsHighSurrogate(text[length - 1]) ? text[..(length - 1)] : text[..length];

    /// <summary>The newest report's blocking session per blocked session.</summary>
    private static Dictionary<int, int> BlockedBy(IEnumerable<BlockedReport> reports)
    {
        var blockedBy = new Dictionary<int, int>();
        foreach (var r in reports.OrderByDescending(r => r.EventTime))
            blockedBy.TryAdd(r.BlockedSpid, r.BlockingSpid);
        return blockedBy;
    }

    /// <summary>
    /// <c>head_blocker</c>: each session at the head of a chain in the window (a blocking session no report shows blocked),
    /// most sessions blocked first, from its newest report. Its statement comes from the blocking process's top execution
    /// frame: the frame's sql handle and statement offsets are looked up in the store's <c>query_stats</c>, and the
    /// statement found there is <c>statement_source</c> <c>exact</c>. A report has no statement TEXT in its frames (the
    /// blocked-process report carries only the handle and offsets, checked on a SQL Server 2019 capture for #6002), and a
    /// sleeping blocker has no frame at all, so when there is no frame or no stored statement matches it the input buffer is
    /// kept and the source is <c>inferred</c>: never a procedure header passed off as the statement.
    /// </summary>
    private async Task<List<JsonObject>> ReadHeadBlockersAsync(int serverId, DateTime from, DateTime to, CancellationToken cancellationToken)
    {
        var reports = await ReadBlockedReportsAsync(serverId, from, to, cancellationToken).ConfigureAwait(false);
        var blockedBy = BlockedBy(reports);
        /* #6002 review: the heads are the chains' own heads, grouped from every report, so each head has at least one report
           (a session blocked by 55 and later by 61 leaves 55 a blocker no chain resolves to, and that is no head). The head's
           newest report is the newest one that shows it blocking; a head no report shows blocking (a blocked session whose
           blocker is 0) has none to read a statement from and is left out. */
        var heads = reports
            .GroupBy(r => HeadOf(r.BlockedSpid, blockedBy))
            .Select(g => (Newest: reports.Where(r => r.BlockingSpid == g.Key).OrderByDescending(r => r.EventTime).FirstOrDefault(),
                          Blocked: g.Count(),
                          MaxWait: g.Max(r => r.WaitMs)))
            .Where(h => h.Newest is not null && h.Newest.BlockingSpid != 0)
            .OrderByDescending(h => h.Blocked).ThenByDescending(h => h.MaxWait).ThenBy(h => h.Newest!.BlockingSpid)
            .Take(SectionRows)
            .Select(h => (Newest: h.Newest!, h.Blocked, h.MaxWait,
                          /* #4348: the report goes through the statement filter whole before it is parsed. */
                          Filtered: FilterXml(h.Newest!.ReportXml)))
            .Select(h => (h.Newest, h.Blocked, h.MaxWait, Process: BlockingProcess(h.Filtered), Withheld: IsWithheldWhole(h.Filtered)))
            .ToList();

        var statements = await ReadStatementsAsync(
            serverId, heads.Where(h => h.Process.SqlHandle is not null).Select(h => h.Process).ToList(), from - StatementLookback,
            cancellationToken).ConfigureAwait(false);

        var rows = new List<JsonObject>();
        foreach (var (newest, blocked, maxWait, process, withheld) in heads)
        {
            string? statement = null;
            if (process.SqlHandle is not null)
                statements.TryGetValue((process.SqlHandle, process.StmtStart, process.StmtEnd), out statement);

            var exact = statement is not null;
            var row = new JsonObject
            {
                ["spid"] = newest.BlockingSpid,
                ["ecid"] = newest.BlockingEcid,
                ["database_name"] = newest.Database,
                ["reports_in_chain"] = blocked,
                ["max_wait_time_ms"] = maxWait,
                ["status"] = newest.BlockingStatus ?? process.Status,
                ["login_name"] = newest.BlockingLogin,
                ["host_name"] = newest.BlockingHost,
                ["client_app"] = newest.BlockingApp,
                ["sql_handle"] = process.SqlHandle,
                ["stmtstart"] = process.SqlHandle is null ? null : process.StmtStart,
                ["stmtend"] = process.SqlHandle is null ? null : process.StmtEnd,
                ["statement_source"] = exact ? "exact" : "inferred",
                ["statement_text"] = exact ? statement : process.InputBuffer ?? newest.BlockingSql,
                ["input_buffer"] = process.InputBuffer,
                ["report_time"] = Value(newest.EventTime),
            };
            /* #9873: a report the filter withheld whole has no frame or input buffer to read, which would pass for a blocker with
               none. The row says the report was withheld. */
            if (withheld)
                row["report_withheld"] = InvestigationEvidenceWithheld.ReportReason;
            rows.Add(row);
        }

        return rows;
    }

    /// <summary>What the head blocker's statement is resolved from: the blocking process's top execution frame (its sql
    /// handle in the collector's spelling, and the offsets, 0 and -1 when the frame leaves them out) and its input buffer.</summary>
    internal sealed record BlockingProcessFrame(string? SqlHandle, int StmtStart, int StmtEnd, string? InputBuffer, string? Status);

    /// <summary>Reads <see cref="BlockingProcessFrame"/> from a blocked-process report. A frame without a usable handle (absent,
    /// or all zeros as SQL Server writes for a frame it cannot name) counts as no frame.</summary>
    internal static BlockingProcessFrame BlockingProcess(string? reportXml)
    {
        var root = ParseXml(reportXml);
        var process = root?.DescendantsAndSelf().FirstOrDefault(e => e.Name.LocalName == "blocking-process")?
            .Elements().FirstOrDefault(e => e.Name.LocalName == "process");
        if (process is null)
            return new BlockingProcessFrame(null, 0, -1, null, null);

        var inputBuffer = process.Elements().FirstOrDefault(e => e.Name.LocalName == "inputbuf")?.Value.Trim();
        var status = (string?)process.Attribute("status");
        var frame = process.Elements().FirstOrDefault(e => e.Name.LocalName == "executionStack")?
            .Elements().FirstOrDefault(e => e.Name.LocalName == "frame");
        var handle = NormalizeHandle((string?)frame?.Attribute("sqlhandle"));
        var start = int.TryParse((string?)frame?.Attribute("stmtstart"), NumberStyles.Integer, CultureInfo.InvariantCulture, out var s) ? s : 0;
        var end = int.TryParse((string?)frame?.Attribute("stmtend"), NumberStyles.Integer, CultureInfo.InvariantCulture, out var e2) ? e2 : -1;
        return new BlockingProcessFrame(handle, start, end, string.IsNullOrEmpty(inputBuffer) ? null : inputBuffer, status);
    }

    /// <summary>A report's sql handle (<c>0x0200…</c>, lower-case hex) in the spelling <c>query_stats</c> stores
    /// (<c>CONVERT(varchar, sql_handle, 1)</c>: <c>0x</c> then upper-case hex); null for no handle or an all-zero one.</summary>
    internal static string? NormalizeHandle(string? handle)
    {
        if (string.IsNullOrWhiteSpace(handle) || !handle.StartsWith("0x", StringComparison.OrdinalIgnoreCase) || handle.Length <= 2)
            return null;
        var hex = handle[2..];
        if (hex.All(c => c == '0'))
            return null;
        return "0x" + hex.ToUpperInvariant();
    }

    /// <summary>The stored statement of each frame, by (handle, start, end), in one read; a frame no stored statement matches is
    /// absent.</summary>
    private async Task<Dictionary<(string Handle, int Start, int End), string>> ReadStatementsAsync(
        int serverId, List<BlockingProcessFrame> frames, DateTime floor, CancellationToken cancellationToken)
    {
        var statements = new Dictionary<(string, int, int), string>();
        if (frames.Count == 0)
            return statements;

        await using var command = _store.CreateCommand(StatementsByOffsetSql);
        command.CommandTimeout = CommandTimeoutSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = frames.ConvertAll(f => f.SqlHandle!).ToArray() });
        command.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = frames.ConvertAll(f => f.StmtStart).ToArray() });
        command.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = frames.ConvertAll(f => f.StmtEnd).ToArray() });
        DarlingMcpReadParameters.AddTimestamp(command, floor);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            statements[(reader.GetString(0), reader.GetInt32(1), reader.GetInt32(2))] = reader.GetString(3);
        return statements;
    }

    /// <summary>
    /// <c>regression_targets</c>: the targets of <see cref="RegressionTargetsSql"/>, each with its good (cheapest) and bad
    /// (newest) plan by id and hash, never XML, and both plans' parameter compiled values (<see cref="PlanInputComparison.CompiledValues"/>,
    /// the one stored copy) under <c>compiled_value</c>. A target that has not run since the window start is kept and marked
    /// <c>stopped_running</c>. A plan the store no longer holds, or cannot be read, has <c>compiled</c> null. A side whose stored plan names another
    /// plan hash than the side's (the store holds the newest plan behind a plan_id, #10260) has <c>compiled</c> null and <c>good_plan_hash_moved</c>
    /// or <c>bad_plan_hash_moved</c> true.
    /// </summary>
    private async Task<List<JsonObject>> ReadRegressionTargetsAsync(int serverId, DateTime from, DateTime to, CancellationToken cancellationToken)
    {
        List<JsonObject> targets;
        await using (var connection = await _store.OpenConnectionAsync(cancellationToken).ConfigureAwait(false))
        {
            /* #7730: the key table's test in place of the marker-only text test once its backfill has run. */
            var targetsSql = await QueryStoreSelfKeys.WithStoredTextKeyTestWhenReadyAsync(connection, null, CommandTimeoutSeconds, RegressionTargetsSql, cancellationToken).ConfigureAwait(false);
            targets = await ReadRowsWithCollectorWorkMemAsync(connection, targetsSql, command =>
            {
                DarlingMcpReadParameters.AddInt(command, serverId);
                DarlingMcpReadParameters.AddTimestamp(command, to - RegressionLookback);
                DarlingMcpReadParameters.AddTimestamp(command, from);
                DarlingMcpReadParameters.AddTimestamp(command, to);
                command.Parameters.Add(new NpgsqlParameter<double> { TypedValue = RegressionFactor });
                DarlingMcpReadParameters.AddInt(command, SectionRows);
            }, cancellationToken).ConfigureAwait(false);
        }

        foreach (var target in targets)
        {
            /* #6002 review round 2: the plan filter below is synchronous (up to 10 s a call, two calls a target), so the
               section's deadline is checked between targets. */
            cancellationToken.ThrowIfCancellationRequested();
            var database = target["database_name"]?.GetValue<string>() ?? "";
            var good = target["good_plan_id"]!.GetValue<long>();
            var bad = target["bad_plan_id"]!.GetValue<long>();
            var plans = await ReadPlansAsync(serverId, database, good, bad, cancellationToken).ConfigureAwait(false);
            /* #10260: the store holds one plan behind a plan_id, the newest, so the stored plan of a side whose hash is not the plan_id's current one is another
               plan's: its XML names a different QueryPlanHash than the side's. That side's compiled values are left out and the target says so. */
            var goodXml = plans.GetValueOrDefault(good);
            var goodMoved = PlanXmlNamesOnlyOtherHashes(goodXml, target["good_plan_hash"]?.GetValue<string>());
            /* #4348 review: each plan goes through the statement filter, as every MCP plan read does (DarlingStoredPlanReader),
               before a compiled value is read from it: a value inside a statement the filter names comes back withheld, and
               CompiledValues returns null for a plan with a withheld value or the withheld placeholder. */
            var goodPlan = FilterXml(goodXml);
            target["good_compiled"] = goodMoved ? null : Compiled(goodPlan);
            /* #9873: a plan the filter withheld whole has null compiled values, as a missing plan has; the target says it was withheld. */
            if (IsWithheldWhole(goodPlan))
                target["good_plan_withheld"] = InvestigationEvidenceWithheld.PlanReason;
            if (goodMoved)
                target["good_plan_hash_moved"] = true;
            cancellationToken.ThrowIfCancellationRequested();
            var badXml = plans.GetValueOrDefault(bad);
            var badMoved = PlanXmlNamesOnlyOtherHashes(badXml, target["bad_plan_hash"]?.GetValue<string>());
            var badPlan = FilterXml(badXml);
            target["bad_compiled"] = badMoved ? null : Compiled(badPlan);
            if (IsWithheldWhole(badPlan))
                target["bad_plan_withheld"] = InvestigationEvidenceWithheld.PlanReason;
            if (badMoved)
                target["bad_plan_hash_moved"] = true;
            target["stopped_running"] = target["window_executions"]?.GetValue<long>() == 0;
        }

        return targets;
    }

    /// <summary>
    /// <paramref name="sql"/>'s rows (<paramref name="bind"/> adds its parameters), read in a transaction that raises work_mem to 64MB first
    /// (<see cref="CollectionHealthRollupSupport.FleetReadWorkMemSql"/>): the regression read hashes and sorts every Query Store interval row
    /// of its lookback, which outgrows the default work_mem and spills to disk. Raise-only: a session already at 64MB or more (a store tuned
    /// above it) keeps its own value. The setting is local, so it ends with the transaction and never reaches the pooled connection.
    /// </summary>
    internal static async Task<List<JsonObject>> ReadRowsWithCollectorWorkMemAsync(
        NpgsqlConnection connection, string sql, Action<NpgsqlCommand> bind, CancellationToken cancellationToken)
    {
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        await using (var workMem = new NpgsqlCommand(CollectionHealthRollupSupport.FleetReadWorkMemSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            await workMem.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await using var command = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds };
        bind(command);
        var rows = await ReadRowsAsync(command, cancellationToken).ConfigureAwait(false);
        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return rows;
    }

    /// <summary>The stored plan XML of two Query Store plans, through the detector's own plan read (aliased).</summary>
    private async Task<Dictionary<long, string?>> ReadPlansAsync(int serverId, string database, long good, long bad, CancellationToken cancellationToken)
    {
        var plans = new Dictionary<long, string?>();
        await using var command = _store.CreateCommand(PgFactCollector.PlanRegressionPlansSql);
        command.CommandTimeout = CommandTimeoutSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        DarlingMcpReadParameters.AddText(command, database);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = new[] { good, bad } });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            plans[Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture)] = PayloadDimensions.ResolveContent(
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : (byte[])reader.GetValue(2));
        }

        return plans;
    }

    /// <summary>
    /// True when a plan's XML names a plan hash (a statement's <c>QueryPlanHash</c> attribute) and none of them is <paramref name="sideHash"/>, compared case-insensitively (#10260).
    /// A plan with no hash attribute, one that does not parse and a side with no hash are unknown, not moved: the XML is read as before. It is the shared
    /// <see cref="PlanInputComparison.IsComparedPlan"/> with no map hash, negated, which the fact's input check also calls, so the two cannot read a plan's hash apart.
    /// </summary>
    internal static bool PlanXmlNamesOnlyOtherHashes(string? planXml, string? sideHash) =>
        !string.IsNullOrWhiteSpace(sideHash) && !PlanInputComparison.IsComparedPlan(planXml, mapHash: null, sideHash);

    /// <summary>A plan's compiled values as <c>[{parameter, compiled_value}]</c>, or null when the plan is missing or unreadable.</summary>
    private static JsonArray? Compiled(string? planXml)
    {
        var values = PlanInputComparison.CompiledValues(planXml);
        if (values is null)
            return null;
        var array = new JsonArray();
        foreach (var (parameter, value) in values)
            array.Add(new JsonObject { ["parameter"] = parameter, ["compiled_value"] = value });
        return array;
    }

    /// <summary>Characters of a top statement's sample text kept in <c>client_timeouts</c>.</summary>
    internal const int ClientTimeoutStatementMaxChars = 1000;

    /// <summary>Characters of an active tempdb-using query's text kept in <c>tempdb</c> (#10352).</summary>
    internal const int TempDbQueryMaxChars = 500;

    /// <summary>Timeline points kept in <c>tempdb</c> (#10352).</summary>
    internal const int TempDbTimelineMaxRows = 20;

    internal static readonly string TempDbTimelineSql = $@"
SELECT collection_time, user_object_reserved_mb, internal_object_reserved_mb,
       version_store_reserved_mb, total_reserved_mb, unallocated_mb, max_size_mb,
       log_total_mb, log_used_mb, log_used_percent, log_reuse_wait_desc,
       log_truncation_holdup_reason
FROM v_tempdb_stats
WHERE server_id = $1
  AND collection_time > $2
  AND collection_time <= $3
ORDER BY collection_time DESC
LIMIT {TempDbTimelineMaxRows}";

    /// <summary>Distinct historical tempdb log holders in the window (#10352). Any row with a captured holder passes #9247.</summary>
    internal const string TempDbLogHoldersSql = @"
SELECT holder_session_id, holder_login_name, holder_program_name, holder_begin_time,
       MIN(collection_time) AS first_seen,
       MAX(collection_time) AS last_seen,
       CAST(COUNT(*) AS BIGINT) AS samples,
       MAX(holder_log_bytes_used) AS max_log_bytes_used,
       MAX(holder_log_bytes_reserved) AS max_log_bytes_reserved,
       MAX(log_used_percent) AS peak_log_used_percent
FROM v_tempdb_stats
WHERE server_id = $1
  AND collection_time > $2
  AND collection_time <= $3
  AND (
      holder_session_id IS NOT NULL
      OR holder_begin_time IS NOT NULL
      OR holder_log_bytes_used IS NOT NULL
  )
GROUP BY holder_session_id, holder_login_name, holder_program_name, holder_begin_time
ORDER BY MAX(holder_log_bytes_used) DESC NULLS LAST,
         MAX(log_used_percent) DESC NULLS LAST,
         MAX(collection_time) DESC
LIMIT 10";

    /// <summary>Active tempdb-using queries in the window from <c>query_snapshots</c> (#10352).
    /// Filtered and ranked on tempdb columns only: <c>tran_log_used_mb</c> sums across all databases,
    /// so it is returned as informational context and never used to qualify or rank tempdb consumers.</summary>
    internal const string TempDbActiveQueriesSql = $@"
SELECT collection_time, session_id, database_name, login_name, host_name, program_name,
       status, wait_type, total_elapsed_time_ms, tempdb_current_mb, tempdb_allocations_mb,
       tran_log_used_mb, tran_start_time, open_transaction_count, query_text
FROM (
    SELECT DISTINCT ON (session_id, COALESCE(request_id, 0), login_name)
           collection_time, session_id, database_name, login_name, host_name, program_name,
           status, wait_type, total_elapsed_time_ms, tempdb_current_mb, tempdb_allocations_mb,
           tran_log_used_mb, tran_start_time, open_transaction_count, query_text
    FROM v_query_snapshots
    WHERE server_id = $1
      AND collection_time > $2
      AND collection_time <= $3
      AND {PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorProgramNamePredicate}
      AND (
          COALESCE(tempdb_current_mb, 0) > 0
          OR COALESCE(tempdb_allocations_mb, 0) > 0
      )
    ORDER BY session_id, COALESCE(request_id, 0), login_name,
             COALESCE(tempdb_current_mb, 0) DESC,
             COALESCE(tempdb_allocations_mb, 0) DESC,
             collection_time DESC
) AS q
ORDER BY COALESCE(tempdb_current_mb, 0) DESC,
         COALESCE(tempdb_allocations_mb, 0) DESC,
         collection_time DESC,
         session_id
LIMIT 10";

    /// <summary>
    /// <c>tempdb</c> (#10352): freezes the tempdb capacity/log timeline from <c>v_tempdb_stats</c>, distinct historical log
    /// holders in the window (gated by #9247), and active tempdb-using queries from <c>v_query_snapshots</c>. One summary
    /// row; an empty list when none of the three reads found any rows in the window.
    /// </summary>
    private async Task<List<JsonObject>> ReadTempDbAsync(
        int serverId, DateTime from, DateTime to, CancellationToken cancellationToken, IReadOnlyList<string>? collectorsNotRun = null)
    {
        await using var connection = await _store.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);

        async Task<List<JsonObject>> QueryRows(string sql, Func<NpgsqlDataReader, JsonObject> map)
        {
            await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = CommandTimeoutSeconds };
            DarlingMcpReadParameters.AddWindow(command, serverId, from, to);
            var rows = new List<JsonObject>();
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                rows.Add(map(reader));
            return rows;
        }

        var timeline = await QueryRows(TempDbTimelineSql, r => new JsonObject
        {
            ["collection_time"] = Value(r.IsDBNull(0) ? null : r.GetValue(0)),
            ["user_object_reserved_mb"] = Value(r.IsDBNull(1) ? null : r.GetValue(1)),
            ["internal_object_reserved_mb"] = Value(r.IsDBNull(2) ? null : r.GetValue(2)),
            ["version_store_reserved_mb"] = Value(r.IsDBNull(3) ? null : r.GetValue(3)),
            ["total_reserved_mb"] = Value(r.IsDBNull(4) ? null : r.GetValue(4)),
            ["unallocated_mb"] = Value(r.IsDBNull(5) ? null : r.GetValue(5)),
            ["max_size_mb"] = Value(r.IsDBNull(6) ? null : r.GetValue(6)),
            ["log_total_mb"] = Value(r.IsDBNull(7) ? null : r.GetValue(7)),
            ["log_used_mb"] = Value(r.IsDBNull(8) ? null : r.GetValue(8)),
            ["log_used_percent"] = Value(r.IsDBNull(9) ? null : r.GetValue(9)),
            ["log_reuse_wait_desc"] = r.IsDBNull(10) ? null : r.GetString(10),
            ["log_truncation_holdup_reason"] = r.IsDBNull(11) ? null : r.GetString(11),
        }).ConfigureAwait(false);

        var holders = await QueryRows(TempDbLogHoldersSql, r => new JsonObject
        {
            ["session_id"] = Value(r.IsDBNull(0) ? null : r.GetValue(0)),
            ["login_name"] = r.IsDBNull(1) ? null : r.GetString(1),
            ["program_name"] = r.IsDBNull(2) ? null : r.GetString(2),
            ["begin_time"] = Value(r.IsDBNull(3) ? null : r.GetValue(3)),
            ["first_seen"] = Value(r.IsDBNull(4) ? null : r.GetValue(4)),
            ["last_seen"] = Value(r.IsDBNull(5) ? null : r.GetValue(5)),
            ["samples"] = Value(r.IsDBNull(6) ? null : r.GetValue(6)),
            ["max_log_bytes_used"] = Value(r.IsDBNull(7) ? null : r.GetValue(7)),
            ["max_log_bytes_reserved"] = Value(r.IsDBNull(8) ? null : r.GetValue(8)),
            ["peak_log_used_percent"] = Value(r.IsDBNull(9) ? null : r.GetValue(9)),
        }).ConfigureAwait(false);

        var queries = await QueryRows(TempDbActiveQueriesSql, r => new JsonObject
        {
            ["collection_time"] = Value(r.IsDBNull(0) ? null : r.GetValue(0)),
            ["session_id"] = Value(r.IsDBNull(1) ? null : r.GetValue(1)),
            ["database_name"] = r.IsDBNull(2) ? null : r.GetString(2),
            ["login_name"] = r.IsDBNull(3) ? null : r.GetString(3),
            ["host_name"] = r.IsDBNull(4) ? null : r.GetString(4),
            ["program_name"] = r.IsDBNull(5) ? null : r.GetString(5),
            ["status"] = r.IsDBNull(6) ? null : r.GetString(6),
            ["wait_type"] = r.IsDBNull(7) ? null : r.GetString(7),
            ["elapsed_ms"] = Value(r.IsDBNull(8) ? null : r.GetValue(8)),
            ["tempdb_current_mb"] = Value(r.IsDBNull(9) ? null : r.GetValue(9)),
            ["tempdb_allocations_mb"] = Value(r.IsDBNull(10) ? null : r.GetValue(10)),
            ["tran_log_used_mb"] = Value(r.IsDBNull(11) ? null : r.GetValue(11)),
            ["tran_start_time_server_local"] = FormatServerLocal(r.IsDBNull(12) ? null : r.GetValue(12)),
            ["open_transaction_count"] = Value(r.IsDBNull(13) ? null : r.GetValue(13)),
            ["sql_text"] = Cut(r.IsDBNull(14) ? null : r.GetString(14), TempDbQueryMaxChars),
        }).ConfigureAwait(false);

        if (timeline.Count == 0 && holders.Count == 0 && queries.Count == 0)
            return new List<JsonObject>();

        /* Scrub before fitting so placeholder expansion cannot push a near-cap row over MaxSectionBytes. */
        timeline = ScrubRows(timeline, cancellationToken);
        holders = ScrubRows(holders, cancellationToken);
        queries = ScrubRows(queries, cancellationToken);

        return new List<JsonObject> { FitTempDbRow(from, to, timeline, holders, queries, collectorsNotRun) };
    }

    /// <summary>Formats a server-local wall-clock timestamp (e.g. <c>query_snapshots.tran_start_time</c>) as naive ISO
    /// without a trailing <c>Z</c> so non-UTC servers are never mislabelled as UTC.</summary>
    private static JsonValue? FormatServerLocal(object? value) => value switch
    {
        null or DBNull => null,
        DateTime dt => JsonValue.Create(dt.ToString("yyyy-MM-dd'T'HH:mm:ss", CultureInfo.InvariantCulture)),
        DateTimeOffset dto => JsonValue.Create(dto.DateTime.ToString("yyyy-MM-dd'T'HH:mm:ss", CultureInfo.InvariantCulture)),
        _ => JsonValue.Create(Convert.ToString(value, CultureInfo.InvariantCulture)),
    };

    /// <summary>Builds the <c>tempdb</c> section row and trims from the tail of <c>active_queries</c> then <c>timeline</c>
    /// if the envelope would otherwise exceed <see cref="MaxSectionBytes"/>. A trim writes <c>active_queries_dropped</c> or
    /// <c>timeline_dropped</c> (#10367). <paramref name="collectorsNotRun"/> is the list <see cref="Fit"/> writes as
    /// <c>collectors_not_run</c> around this row: the fit check counts that key's bytes too, so <see cref="Fit"/> never has
    /// to drop the only row for them (#10519).</summary>
    internal static JsonObject FitTempDbRow(
        DateTime from, DateTime to, List<JsonObject> timeline, List<JsonObject> holders, List<JsonObject> queries,
        IReadOnlyList<string>? collectorsNotRun = null)
    {
        var row = new JsonObject
        {
            ["timeline"] = new JsonArray(timeline.Select(x => (JsonNode?)x.DeepClone()).ToArray()),
            ["log_holders"] = new JsonArray(holders.Select(x => (JsonNode?)x.DeepClone()).ToArray()),
            ["active_queries"] = new JsonArray(queries.Select(x => (JsonNode?)x.DeepClone()).ToArray()),
        };

        bool Fits()
        {
            var envelope = new JsonObject
            {
                ["window_start"] = from.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture),
                ["window_end"] = to.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture),
                ["rows"] = new JsonArray(row.DeepClone()),
            };
            /* #10519: Fit adds collectors_not_run around the one row, so the bytes measured here carry it too, built the
               same way. Without it a row within those bytes of the cap passed here and Fit then dropped the whole row. */
            if (collectorsNotRun is { Count: > 0 })
                envelope["collectors_not_run"] = new JsonArray(collectorsNotRun.Select(name => (JsonNode?)JsonValue.Create(name)).ToArray());
            return StoredBytes(envelope.ToJsonString()) <= MaxSectionBytes;
        }

        /* #10367: a cut says how many rows it took, the way deadlocks' objects_dropped does, and the count is set before
           each fit check so its own bytes count against the cap. Left out when nothing was cut. */
        var activeArray = (JsonArray)row["active_queries"]!;
        var timelineArray = (JsonArray)row["timeline"]!;
        var activeKept = activeArray.Count;
        var timelineKept = timelineArray.Count;

        void RecordDrops()
        {
            if (activeKept > activeArray.Count)
                row["active_queries_dropped"] = activeKept - activeArray.Count;
            if (timelineKept > timelineArray.Count)
                row["timeline_dropped"] = timelineKept - timelineArray.Count;
        }

        while (activeArray.Count > 0 && !Fits())
        {
            activeArray.RemoveAt(activeArray.Count - 1);
            RecordDrops();
        }

        while (timelineArray.Count > 1 && !Fits())
        {
            timelineArray.RemoveAt(timelineArray.Count - 1);
            RecordDrops();
        }

        return row;
    }

    /// <summary>
    /// <c>client_timeouts</c> (#6553): the blocks <c>get_client_timeouts</c> answers for the window, from the same shared statements
    /// (<see cref="AttentionWindowSql"/>, bounded: <c>collection_time &gt; from</c> and <c>&lt;= to</c>): the exact <c>count</c> of the
    /// window's event_counter rows, the <c>sampled_events</c> behind the lists, and the <c>top_client_apps</c>, <c>top_hosts</c>,
    /// <c>top_databases</c> and <c>top_statements</c> (a sample text each, cut to <see cref="ClientTimeoutStatementMaxChars"/>).
    /// One row. A window with no count and no sampled event is a true negative: an empty list. The lists are sampled events, a
    /// subset, so they say who was timing out and never how many; <c>count</c> is the exact figure.
    /// </summary>
    private async Task<List<JsonObject>> ReadClientTimeoutsAsync(int serverId, DateTime from, DateTime to, CancellationToken cancellationToken)
    {
        await using var connection = await _store.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);

        async Task<List<T>> Query<T>(string sql, Func<NpgsqlDataReader, T> map)
        {
            await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = CommandTimeoutSeconds };
            DarlingMcpReadParameters.AddWindow(command, serverId, from, to);
            var result = new List<T>();
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                result.Add(map(reader));
            return result;
        }

        /* #9024: while the store 277 copy runs, the older rows are in the legacy table, so the events read through the relation that counts each row once. */
        var (count, apps, hosts, databases, statements) = await AttentionReadRelation.ReadAsync(connection, async events =>
        {
            var counted = (await Query(AttentionWindowSql.Counts(events, bounded: true), r => r.GetInt64(1)).ConfigureAwait(false)).Sum();
            var appList = await Query(AttentionWindowSql.TopBy(events, "client_app_name", bounded: true), r => (Name: r.GetString(0), Events: r.GetInt64(1))).ConfigureAwait(false);
            var hostList = await Query(AttentionWindowSql.TopBy(events, "client_hostname", bounded: true), r => (Name: r.GetString(0), Events: r.GetInt64(1))).ConfigureAwait(false);
            var databaseList = await Query(AttentionWindowSql.TopBy(events, "database_name", bounded: true), r => (Name: r.GetString(0), Events: r.GetInt64(1))).ConfigureAwait(false);
            var statementList = await Query(AttentionWindowSql.TopStatements(events, bounded: true),
                r => (Fingerprint: r.GetString(0), Events: r.GetInt64(1), Text: r.IsDBNull(2) ? null : r.GetString(2))).ConfigureAwait(false);
            return (counted, appList, hostList, databaseList, statementList);
        }, cancellationToken).ConfigureAwait(false);
        if (count == 0 && apps.Count == 0 && hosts.Count == 0 && databases.Count == 0 && statements.Count == 0)
            return new List<JsonObject>();

        static JsonArray Named(IEnumerable<(string Name, long Events)> items, string key) =>
            new(items.Select(i => (JsonNode?)new JsonObject { [key] = i.Name, ["sampled_events"] = i.Events }).ToArray());

        return new List<JsonObject>
        {
            new()
            {
                ["count"] = count,
                ["top_client_apps"] = Named(apps, "client_app_name"),
                ["top_hosts"] = Named(hosts, "client_hostname"),
                ["top_databases"] = Named(databases, "database_name"),
                ["top_statements"] = new JsonArray(statements.Select(s => (JsonNode?)new JsonObject
                {
                    ["statement_fingerprint"] = s.Fingerprint,
                    ["sampled_events"] = s.Events,
                    ["sql_text"] = Cut(s.Text, ClientTimeoutStatementMaxChars),
                }).ToArray()),
                ["note"] = "count is exact (the session's event_counter). The lists come from sampled ring-buffer events, a subset: they show who and what was timing out, never how many.",
            },
        };
    }

    /* #6579: cut at a text-element boundary, like ClientTimeoutsRead, so a surrogate pair or combining sequence is never split. */
    private static string? Cut(string? text, int max) =>
        string.IsNullOrEmpty(text) ? null : text.Length <= max ? text : text[..McpHelpers.TextElementCutLength(text, max)];

    /// <summary>Parses collected XML with DTDs refused; null for none or XML that does not parse.</summary>
    private static XElement? ParseXml(string? xml)
    {
        if (string.IsNullOrWhiteSpace(xml))
            return null;
        try
        {
            using var text = new StringReader(xml);
            using var reader = XmlReader.Create(text, new XmlReaderSettings { DtdProcessing = DtdProcessing.Prohibit, XmlResolver = null });
            return XElement.Load(reader);
        }
        catch (XmlException)
        {
            return null;
        }
    }
}
