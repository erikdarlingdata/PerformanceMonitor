/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// PostgreSQL server-log events (#3601) — the classified pipeline's read surface: the SQL Server DBA's
/// "check the error log", answered from what <c>pg_log_events</c> stored off the target's log.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgLogEventTools
{
    /// <summary>The setup hint an empty answer keeps when its range was not watched to the end (#12948).</summary>
    private const string CutSettingsNote = " A family whose setting is off on the target is empty too (log_connections / log_disconnections for connection, "
        + "log_lock_waits for lock_wait, log_temp_files for temp_file, log_autovacuum_min_duration for autovacuum, log_min_duration_statement for "
        + "slow_statement, log_checkpoints for checkpoint): get_pg_server_config carries them.";

    /// <summary>The message widths the slow_statement reply steps down through when it runs past the response budget (#12049), widest first.</summary>
    private static readonly int[] SlowStatementMessageWidths = { 1000, 500, 300, 200, 120, 80 };

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_log_events"), Description("Gets PostgreSQL log events in the window ending at as_of, newest first, by family (error, connection, lock_wait, temp_file, autovacuum, slow_statement, lifecycle, checkpoint). Each family is gated by its own logging setting; an off family is EMPTY here, unaudited. Needs log_timezone = UTC or a named zone (else refused whole) and English lc_messages (else empty) - an all-family empty is ambiguous. min_severity ranks by SERIOUSNESS, not log_min_messages' order. total_events: the window's count; events_returned the page. times_seen is a sighting count, not an occurrence count. <<GUIDE>> client_address is the address the log line carries, without the port, and null where none was recorded. Gets the events PostgreSQL wrote to its server log in the window, newest first, classified by FAMILY: error (anything at WARNING or worse, plus the one LOG-level resource-exhaustion line it keeps, the postmaster's 'could not fork' - a cancelled statement, a FATAL connection refusal, a constraint violation, a deadlock's ERROR line), connection (log_connections / log_disconnections: received, authorized with user, database and application_name, disconnection with session time), lock_wait (log_lock_waits: 'process N still waiting for ShareLock on transaction M after 1000 ms', and the 'acquired' line that ends the same wait - the engine's own blocked-process report, written rather than sampled), temp_file (log_temp_files: one event per spilled file with its exact bytes and when it spilled - THIS execution at 03:07 wrote 4.2 GB, which pg_stat_database's temp_bytes delta and pg_stat_statements' temp_blks_written can only aggregate; a spill-storm alert - N events or X bytes in a window - is a custom-alert rule to write over this family, not something this tool judges), autovacuum (log_autovacuum_min_duration for vacuum runs, and on PostgreSQL 19 and later log_autoanalyze_min_duration for analyze runs, which log_autovacuum_min_duration covers below 19: one event per completed automatic vacuum or analyze with relation_name as schema.table, is_analyze, duration_ms, pages_removed / pages_remaining, tuples_removed / tuples_remaining, buffer_hits / buffer_misses / buffer_dirtied and wal_records / wal_bytes lifted from the report - what a run COST, where get_pg_autovacuum_health's catalog sample says only whether it ran; that tool carries the same runs per table as recent_runs), lifecycle (the server's own start, stop and crash lines: a process terminated by a signal, where signal 9 is the Linux out-of-memory killer, not properly shut down, ready to accept connections, a fast, immediate or smart shutdown request, and a standby promotion's received promote request, selected new timeline ID and archive recovery complete; English lc_messages only, the cause of a restart and the promotions get_pg_write_stats lists), corruption (an entry whose SQLSTATE is XX001 data_corrupted or XX002 index_corrupted: the server saying a page or an index on disk is damaged, stored under this family INSTEAD of error and judged by the code, never the message wording, so a log with no SQLSTATE - stderr without %e in log_line_prefix and not log_error_verbosity = verbose - is not classified and its corruption errors stay in the error family; csvlog and jsonlog always carry it), and checkpoint, which is recognised and stored with its message and nothing lifted. The lifted fields appear on an event only when the line carried them: an autoanalyze has no pages or tuples clause, a PostgreSQL 16/17 autoanalyze no WAL clause, and a row stored before the parsers landed has none. This is the SQL Server DBA's 'check the error log': errors, spills, autovacuum runs and connection churn land in this log and nowhere else, and between two counter samples they were invisible. Filter with family and min_severity; min_severity ranks by SERIOUSNESS - LOG/INFO < NOTICE < WARNING < ERROR < FATAL < PANIC - which is NOT log_min_messages' order (there LOG sits above ERROR, because that setting ranks by how hard a message is to suppress). WARNING is the 'errors only' setting, and it drops the LOG-level 'could not fork' row of family error; connection and lock_wait lines are LOG and are excluded by anything above it. Each row is one DISTINCT log entry; times_seen counts how often the collector saw the SAME entry, which on a target whose log is read by pg_read_file climbs while the entry stays in the re-read window and on RDS/Aurora is normally 1 - never a count of occurrences. Messages are shown as PostgreSQL wrote them, except that SQL text is normalized with literals replaced by ? (a deadlock's queries in detail, a function's statement in context) and a slow_statement event's message holds the statement with every literal masked. A STATEMENT companion line is never stored, only fingerprinted, and bound parameter values (the DETAIL of a slow statement) are never stored; the one stored statement text is a slow_statement event's, masked and cut to 4000 characters. get_pg_top_queries is where a statement shape's normalised text lives for every statement, not only the slow ones. sqlstate is null unless the target's log_line_prefix carries %e; database_name and user_name are null unless the prefix carries %u@%d or the pgBadger fields user=%u and db=%d, or the message names them. WHAT THE TARGET HAS TO HAVE ON for each family to carry anything: error needs only log_min_messages at WARNING or lower (the default; its LOG-level 'could not fork' line needs only LOG or lower, so it also survives an ERROR setting that drops the WARNINGs); connection needs log_connections / log_disconnections; lock_wait needs log_lock_waits; temp_file needs log_temp_files; autovacuum needs log_autovacuum_min_duration (and log_autoanalyze_min_duration for its analyze runs on PostgreSQL 19 and later); slow_statement needs log_min_duration_statement (a threshold in milliseconds, 0 logs every statement); checkpoint needs log_checkpoints. A family that is off on the target is EMPTY here and this tool does not audit the settings - get_pg_server_config carries them. Three preconditions are the same ones every target-side log read has: the log must be readable (GRANT EXECUTE ON pg_read_file(text, bigint, bigint) on top of pg_monitor self-hosted; the RDS log API on Aurora/RDS), stamped in a zero-offset zone (log_timezone = UTC) or in a named zone the target can prove (log_timezone = Europe/Berlin, say) - a log in any other zone is REFUSED whole rather than shifted, and written in English (lc_messages - a translated severity label matches nothing). The page is bounded by limit and the 32 KB response budget (budget_note) and says so: events_returned is the page, truncated is observed, oldest_returned_at / newest_returned_at bound the page, and total_events is the WINDOW's distinct-event count under the same family and severity filters on the same statement - so a 25-row page of a 4,000-event hour reads as 25 of 4,000, not as the hour. slow_statement (log_min_duration_statement): one event per statement past the threshold, with duration_ms, database, user and the SQL with every literal masked (bound parameter values are never stored); with family slow_statement the reply adds slowest, by_statement (per statement shape, database and user, ranked by total time) and hourly_trend. With family error the reply adds cancels: the stored statement-timeout, lock-timeout, user-request and idle-in-transaction-timeout lines counted by reason and database.")]
    public static Task<string> GetPgLogEvents(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to analyze. Default 24.")] int hours_back = 24,
        [Description("One family to return: error, connection, lock_wait, temp_file, autovacuum, slow_statement, lifecycle, corruption, checkpoint. Omit for every family.")] string? family = null,
        [Description("Lowest severity to return, by seriousness: LOG, INFO, NOTICE, WARNING, ERROR, FATAL, PANIC. Default LOG (everything). See the tool's reading guide.")] string? min_severity = null,
        [Description("Maximum events to return. Default 50. The page is truncated when the window holds more; total_events is the window's count.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Exact SQLSTATE, such as 28P01.")] string? sqlstate = null,
        [Description("Exact application name.")] string? application = null,
        [Description("Exact user name.")] string? user = null,
        [Description("Exact database name.")] string? database = null,
        [Description(FromDescription)] string? from = null,
        [Description("Exact client address, such as 10.0.0.5 or [local]. [none]: none recorded.")] string? client = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetPgLogEventsCore(postgres, server_name, hours_back, family, min_severity, limit, as_of, sqlstate, application, user, database, from, client, logger, McpResponseBudget.DefaultBytes, cancellationToken);

    /// <summary>get_pg_log_events with every row of the page (#12829): the web mirror draws them all.</summary>
    internal static Task<string> GetPgLogEventsUncapped(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? family, string? min_severity, int limit, string? as_of,
        string? sqlstate, string? application, string? user, string? database, string? from, string? client, CancellationToken cancellationToken) =>
        GetPgLogEventsCore(postgres, server_name, hours_back, family, min_severity, limit, as_of, sqlstate, application, user, database, from, client, null, null, cancellationToken);

    private static async Task<string> GetPgLogEventsCore(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? family, string? min_severity, int limit, string? as_of,
        string? sqlstate, string? application, string? user, string? database, string? from, string? client, ILogger? logger, int? responseByteBudget, CancellationToken cancellationToken)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;

        var limitError = McpHelpers.ValidateTop(limit);
        if (limitError != null) return limitError;

        /* The family filter is a closed vocabulary and a typo in it must not read as "no events of that
           kind" — an unknown family is the caller's mistake, said as one: the `invalid` envelope (#3739), not the
           `error` word this and the min_severity refusal below wore until then, which the web surface read as
           a server fault and answered 500 for a typo. */
        var familyFilter = string.IsNullOrWhiteSpace(family) ? null : family.Trim().ToLowerInvariant();
        if (familyFilter is not null && !PgLogFamilies.IsKnown(familyFilter))
        {
            return McpHelpers.Refusal("family",
                $"family '{family}' is not one this pipeline classifies. Known families: "
                + string.Join(", ", PgLogFamilies.All.Where(f => f != PgLogFamilies.Other)) + ".");
        }

        /* The severity floor is a label, ranked by PgLogEntry.RankOf — the same ranking the reader's SQL
           CASE spells, pinned to agree. An unknown label is refused for the family filter's reason. */
        var minRank = 0;
        var severityLabel = string.IsNullOrWhiteSpace(min_severity) ? "LOG" : min_severity.Trim().ToUpperInvariant();
        minRank = PgLogEntry.RankOf(severityLabel);
        if (minRank == 0)
        {
            return McpHelpers.Refusal("min_severity",
                $"min_severity '{min_severity}' is not a PostgreSQL severity label. Use one of LOG, INFO, "
                + "NOTICE, WARNING, ERROR, FATAL, PANIC (ranked by seriousness in that order).");
        }

        var windowStart = windowEnd.AddHours(-hours_back);
        var fromError = NarrowStart(from, windowEnd, ref windowStart);
        if (fromError != null) return fromError;
        var filters = PgLogFilters.From(database, user, application, sqlstate, client);

        try
        {
            /* limit + 1 so truncation is OBSERVED from the extra row rather than inferred from the count reaching
               the cap (#3594). */
            var page = await DarlingPgLogEventReader.GetEventsAsync(
                postgres, resolved.ServerId, windowStart, windowEnd,
                familyFilter, minRank, limit + 1, filters, cancellationToken);

            if (page.Rows.Count == 0)
            {
                /* Capability first, then what the collector's own last run recorded (#3410): a denied
                   pg_read_file grant, a missing file, a logging_collector that is off, a non-UTC
                   log_timezone — each lands in collection_log as a named skip, and quoting it here is what
                   turns "no events" into not-collected WITH THE REASON. Then the honest quiet answer, which
                   names the settings a family depends on, because an all-off target is the likeliest
                   reason a log has nothing for a family and nothing else on this surface says so. */
                var answer = await DarlingEngineCapability.NotCollectedStatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "pg_log_events", cancellationToken)
                    ?? await DarlingPgRdsOnlyStatus.CloudLogStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pg_log_events", cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, "pg_log_events", (windowEnd.AddHours(-hours_back), windowEnd), cancellationToken);
                if (answer is null)
                {
                    /* #4966: not_collected and the precondition stay bare. */
                    answer = await EmptyAnswerAsync(
                        postgres, resolved.ServerName, resolved.DisplayName, windowStart, windowEnd, hours_back, familyFilter, minRank, severityLabel, filters, from, logger, cancellationToken);
                }

                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, answer, cancellationToken, windowStart);
            }

            /* #12049: the analysis beside the page. The slow-statement family's slowest executions, per-statement roll-up and hourly
               trend, and the error family's stored cancels and timeouts counted by reason and database. Each only under its own family
               filter, so an all-family page does not pay for two more reads. */
            /* #12817: the analysis blocks count the whole family, so a filtered or narrowed page leaves them out. */
            var analyze = !filters.Any && string.IsNullOrWhiteSpace(from);
            var slowSummary = analyze && familyFilter == PgLogFamilies.SlowStatement
                ? await DarlingPgSlowStatementReader.GetSlowStatementsAsync(postgres, resolved.ServerId, windowStart, windowEnd, 10, cancellationToken)
                : (DarlingPgSlowStatementReader.SlowStatementSummary?)null;
            var capped = analyze && familyFilter == PgLogFamilies.SlowStatement
                ? await DarlingPgSlowStatementReader.GetCappedAsync(postgres, resolved.ServerId, windowStart, windowEnd, cancellationToken)
                : (Rows: 0L, Cycles: 0);
            var cancelReasons = analyze && familyFilter == PgLogFamilies.Error
                ? await DarlingPgSlowStatementReader.GetCancelReasonsAsync(postgres, resolved.ServerId, windowStart, windowEnd, 20, cancellationToken)
                : null;

            var truncated = page.Rows.Count > limit;
            var rows = truncated ? page.Rows.Take(limit).ToList() : page.Rows.ToList();

            /* #4966: the notice is always COVERAGE, whether or not the cap cut the page (the cap is reported by truncated). A sparse event
               list windowed on the event's own time: the floor is the earlier of the coverage probe (the schedule's retention edge and the
               server's first collection, never an oldest row) and the oldest event shown (a first run stores events from before itself).
               The response budget can leave the oldest events off the page, so a notice is read for every length it can be cut to (#12829). */
            var notices = await DarlingMcpWindowNotice.ReadEventPrefixesAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, "pg_log_events", resolved.ServerName, windowStart, windowEnd, cancellationToken),
                rows.Select(r => (DateTime?)r.OccurredAtUtc).ToList(), windowStart, windowEnd, "pg_log_events", logger: logger, cancellationToken: cancellationToken);

            var lastRead = await LogLastReadAsync(postgres, resolved.ServerName, windowStart, windowEnd, logger, cancellationToken);

            /* #12049: a slow_statement event carries the statement, up to 4000 characters, and the page, the slowest list and the
               roll-up samples each repeat it, so the reply can run past the 32 KB budget at the default limit. On any page holding a slow_statement row, with or
               without the family filter, Build is tried at full width and then at narrower message widths until the reply fits, and says so when it cut. */
            string Build(int? width, int kept)
            {
                var notice = notices[kept];
                var shown = rows.Take(kept).ToList();
                var cutCount = 0;
                string? Cut(string? text)
                {
                    if (width is not { } w || text is null) return text;
                    var preview = McpResponseBudget.Preview(text, w);
                    if (preview.Truncated) cutCount++;
                    return preview.Text;
                }

                string Msg(string message) => Cut(message)!;

                /* #12829: the collector keeps up to 64K characters of SQL in one detail or context, more than a whole reply. */
                string? Field(string? text) => responseByteBudget is null ? text : Cut(text);

                var pageTexts = shown.Select(r => (Message: Msg(r.Message), Detail: Field(r.Detail), Context: Field(r.Context))).ToList();
                var slowestRows = slowSummary?.Slowest.Select(x => new { occurred_at = x.OccurredAtUtc, database_name = x.DatabaseName, user_name = x.UserName, pid = x.Pid, duration_ms = x.DurationMs, message = Msg(x.Message) }).ToList();
                var statementRows = slowSummary?.ByStatement.Select(x => new { database_name = x.DatabaseName, user_name = x.UserName, executions = x.Executions, max_ms = x.MaxMs, total_ms = x.TotalMs, sample = Msg(x.SampleMessage) }).ToList();

                var built = JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                log_last_read_at = lastRead,
                log_last_read_note = LogLastReadNote(lastRead),
                family = familyFilter,
                min_severity = severityLabel,
                status = "events",
                events_returned = kept,
                /* The WINDOW's distinct-event count under the same filters, off the same statement (#3613) —
                   never the page's count under a total's name (#3594). */
                total_events = page.WindowTotal,
                truncated = truncated || kept < rows.Count,
                order = "newest first",
                /* Under newest-first the oldest stamp IS the reach of the read: events before it were not
                   shown, and total_events says how many the window held. */
                oldest_returned_at = McpHelpers.FormatEffectiveStart(shown[^1].OccurredAtUtc),
                newest_returned_at = McpHelpers.FormatEffectiveStart(rows[0].OccurredAtUtc),
                note = "occurred_at is when PostgreSQL wrote the line, not when the collector found it. "
                     + "times_seen counts sightings of the SAME entry, never occurrences: a target read with "
                     + "pg_read_file re-reads an overlapping log tail every cycle, so the count climbs while "
                     + "the entry stays in the window; on RDS, Aurora, Azure, Cloud SQL and AlloyDB each line is read once and it "
                     + "is normally 1. message, detail and context are as PostgreSQL wrote them, with the SQL "
                     + "in them normalized; a STATEMENT companion is never stored, only fingerprinted, and a slow_statement "
                     + "event's SQL is stored with every literal masked (bound parameter values are never stored). min_severity "
                     + "ranks by seriousness (LOG/INFO < NOTICE < WARNING < ERROR "
                     + "< FATAL < PANIC), not by log_min_messages' suppression order. total_events is the "
                     + "window's distinct-event count under these filters; events_returned is this page.",
                slowest = slowestRows,
                by_statement = statementRows,
                hourly_trend = slowSummary?.HourlyTrend.Select(x => new { hour_start = x.BucketStartUtc, executions = x.Executions, max_ms = x.MaxMs }),
                cancels = cancelReasons?.Select(x => new { reason = x.Reason, database_name = x.DatabaseName, events = x.Events, distinct_statement_shapes = x.DistinctStatementShapes, last_at = x.LastAtUtc }),
                events = shown.Select((r, i) => new
                {
                    occurred_at = r.OccurredAtUtc,
                    family = r.Family,
                    severity = r.Severity,
                    sqlstate = r.SqlState,
                    database_name = r.DatabaseName,
                    user_name = r.UserName,
                    application_name = r.ApplicationName,
                    client_address = r.ClientAddress,
                    pid = r.Pid,
                    message = pageTexts[i].Message,
                    detail = pageTexts[i].Detail,
                    context = pageTexts[i].Context,
                    /* Neither stored identity is returned (#3996's review, #4004): raw_line_hash and statement_fingerprint
                       hash text a reader can mostly rebuild, so a surface that returned them would hand out the thing a
                       guess is tested against. Both are keyed with the store's own secret now, and they still stay
                       inside the store: the reads dedupe on raw_line_hash, and times_seen is what that dedupe says. */
                    times_seen = r.TimesSeen,
                    /* V130 (#3602, #3603): the family's numbers, PRESENT only where the line carried them —
                       a nested object rather than thirteen nullable members, because a connection event
                       carrying thirteen nulls would be noise on every row of the volume family, and a null
                       here already has three meanings (not this family; this version did not print the
                       clause; stored before the parser landed) that the description spells out once. */
                    temp_file = r.Family == PgLogFamilies.TempFile && r.Metrics.Bytes is not null
                        ? new { bytes = r.Metrics.Bytes, mb = Math.Round(r.Metrics.Bytes.Value / 1024.0 / 1024.0, 2) }
                        : null,
                    slow_statement = r.Family == PgLogFamilies.SlowStatement && r.Metrics.DurationMs is not null
                        ? new { duration_ms = r.Metrics.DurationMs }
                        : null,
                    autovacuum = r.Family == PgLogFamilies.Autovacuum && r.Metrics.RelationName is not null
                        ? AutovacuumRunShape(r.Metrics)
                        : null,
                }),
                }, McpHelpers.JsonOptions);

                var widthCut = width is not null && cutCount > 0;
                var rowCut = kept < rows.Count;
                if (!widthCut && !rowCut && capped.Rows == 0) return notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(built) : built;

                var payload = (JsonObject)JsonNode.Parse(built)!;

                /* #12049: the collector stores at most PgSlowStatementCap.MaxRowsPerCycle slow-statement rows a cycle, the slowest, so a
                   window with cut cycles is not the whole of what the target logged and says so. */
                if (capped.Rows > 0)
                {
                    payload["collector_cap_dropped_rows"] = capped.Rows;
                    payload["collector_cap_note"] = FormattableString.Invariant(
                        $"INCOMPLETE: in {CountText.Plural(capped.Cycles, "collection cycle")} of this window the target logged more than {PgSlowStatementCap.MaxRowsPerCycle:#,0} slow statements, ")
                        + FormattableString.Invariant(
                            $"so the collector stored the slowest {PgSlowStatementCap.MaxRowsPerCycle:#,0} of each and left out {capped.Rows:#,0} in all. ")
                        + "A threshold above 0 in log_min_duration_statement logs fewer statements and keeps all of them.";
                }

                if (widthCut || rowCut)
                {
                    payload["budget_truncated"] = true;
                    /* as_of is inclusive, so a page of one instant would only return itself again. */
                    var readOn = McpResponseBudget.ReadOnRemedy(rows.Select(r => (DateTime?)r.OccurredAtUtc).ToList(), kept, "oldest_returned_at", "events",
                        null,
                        new("family", i => rows[i].Family),
                        /* min_severity keeps the rows at or above it, so it drops only the milder rows shown. */
                        new("min_severity", i => rows[i].Severity, (left, shown) => PgLogEntry.RankOf(rows[shown].Severity) < PgLogEntry.RankOf(rows[left].Severity)));
                    var budgetNote = rowCut
                        ? McpResponseBudget.PageCutNote(rows.Count, kept, "newest first", "events",
                            readOn)
                        : string.Empty;
                    if (widthCut)
                    {
                        var cutTo = width!.Value;
                        payload["message_cut_to_chars"] = cutTo;
                        /* The web route cuts only messages and holds no byte budget, so its note claims neither. */
                        var (texts, reason) = responseByteBudget is null
                            ? ("messages", "to keep the page small")
                            : ("message, detail or context texts", FormattableString.Invariant($"so the reply fits the {McpResponseBudget.DefaultBytes:#,0}-byte response budget"));
                        budgetNote = (budgetNote.Length > 0 ? budgetNote + " " : string.Empty)
                            + FormattableString.Invariant(
                                $"TRUNCATED: {cutCount:#,0} {texts} were longer than {cutTo:#,0} characters and were cut to that width {reason}. ")
                            + "The store keeps them whole (a slow statement up to 4,000 characters, every literal masked), only this reply shortens them. A lower limit leaves more room for the text of fewer events.";
                    }

                    payload["budget_note"] = budgetNote;
                }

                /* A failed probe costs the notice, never the rows (see DarlingMcpWindowNotice.ReadAsync). */
                var text = payload.ToJsonString(McpHelpers.JsonOptions);
                return notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(text) : text;
            }

            int? width = null;
            var json = Build(null, rows.Count);
            if (rows.Any(r => r.Family == PgLogFamilies.SlowStatement) && Encoding.UTF8.GetByteCount(json) > McpResponseBudget.DefaultBytes)
            {
                foreach (var tryWidth in SlowStatementMessageWidths)
                {
                    width = tryWidth;
                    json = Build(width, rows.Count);
                    if (Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes) break;
                }
            }
            else if (responseByteBudget is int whole && Encoding.UTF8.GetByteCount(json) > whole)
            {
                /* #12829: a page without a slow statement cuts only its longest texts, so one wide event cannot fill the reply by itself. */
                width = SlowStatementMessageWidths[0];
                json = Build(width, rows.Count);
            }

            /* #12829: the cut texts come first; whole rows are left off the end only when they are not enough. */
            return responseByteBudget is int budget && Encoding.UTF8.GetByteCount(json) > budget
                ? McpResponseBudget.FitPrefix(rows.Count, kept => Build(width, kept), budget).Json
                : json;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_log_events", ex);
        }
    }

    private const string FromDescription = "UTC time (ISO 8601) that narrows the window to events after it, up to as_of. Omit for the whole hours_back window.";

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_log_summary"), Description("Summarizes PostgreSQL log events in the window ending at as_of: counts by time and family, top errors, applications, users, databases, failed sign-ins (28P01, 28000, or an uncoded English sign-in FATAL), lock waits, temp files, checkpoints and autovacuum runs. Counts distinct events. Filters match exactly. get_pg_log_events lists lines.")]
    public static async Task<string> GetPgLogSummary(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to analyze. Default 24.")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Exact database name.")] string? database = null,
        [Description("Exact application name.")] string? application = null,
        [Description("Exact user name.")] string? user = null,
        [Description("Exact SQLSTATE, such as 28P01.")] string? sqlstate = null,
        [Description("Groups per top list. Default 10, at most 25.")] int top = 10,
        [Description("One family: error, connection, lock_wait, temp_file, autovacuum, slow_statement, lifecycle, corruption, checkpoint. Omit for every family.")] string? family = null,
        [Description(FromDescription)] string? from = null,
        [Description("Exact client address, such as 10.0.0.5 or [local]. [none]: none recorded.")] string? client = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, McpHelpers.MaxHoursBack, out var windowEnd);
        if (validation != null) return validation;

        if (top is < 1 or > 25) return McpHelpers.Refusal("top", $"top {top} is out of range. Use 1 to 25.");

        var familyFilter = string.IsNullOrWhiteSpace(family) ? null : family.Trim().ToLowerInvariant();
        if (familyFilter is not null && !PgLogFamilies.IsKnown(familyFilter))
        {
            return McpHelpers.Refusal("family",
                $"family '{family}' is not one this pipeline classifies. Known families: "
                + string.Join(", ", PgLogFamilies.All.Where(f => f != PgLogFamilies.Other)) + ".");
        }

        var windowStart = windowEnd.AddHours(-hours_back);
        var fromError = NarrowStart(from, windowEnd, ref windowStart);
        if (fromError != null) return fromError;
        var filters = PgLogFilters.From(database, user, application, sqlstate, client);

        try
        {
            var summary = await DarlingPgLogSummaryReader.GetSummaryAsync(
                postgres, resolved.ServerId, windowStart, windowEnd, familyFilter, filters, top, cancellationToken);

            if (summary.Families.Count == 0)
            {
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, await DarlingEngineCapability.NotCollectedStatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "pg_log_events", cancellationToken)
                    ?? await DarlingPgRdsOnlyStatus.CloudLogStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pg_log_events", cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, "pg_log_events", (windowEnd.AddHours(-hours_back), windowEnd), cancellationToken)
                    ?? await EmptyAnswerAsync(
                        postgres, resolved.ServerName, resolved.DisplayName, windowStart, windowEnd, hours_back, familyFilter, 0, "LOG", filters, from, logger, cancellationToken), cancellationToken, windowStart);
            }

            var capped = await DarlingPgSlowStatementReader.GetCappedAsync(postgres, resolved.ServerId, windowStart, windowEnd, cancellationToken);
            var notice = await DarlingMcpWindowNotice.ReadEventAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, "pg_log_events", resolved.ServerName, windowStart, windowEnd, cancellationToken),
                summary.Families.Min(f => f.First), windowStart, windowEnd, "pg_log_events", logger: logger, cancellationToken: cancellationToken);

            var lastRead = await LogLastReadAsync(postgres, resolved.ServerName, windowStart, windowEnd, logger, cancellationToken);

            static int NotShown<T>(DarlingPgLogSummaryReader.TopList<T> list) => list.Total - list.Rows.Count;
            static object NamedRow(DarlingPgLogSummaryReader.Named g) => new { name = g.Name ?? DarlingPgLogSummaryReader.NotRecorded, recorded = g.Name is not null, count = g.Count, errors = g.Errors };

            var json = JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                log_last_read_at = lastRead,
                log_last_read_note = LogLastReadNote(lastRead),
                status = "summary",
                window_start = DateTime.SpecifyKind(windowStart, DateTimeKind.Utc),
                window_end = DateTime.SpecifyKind(windowEnd, DateTimeKind.Utc),
                step_seconds = (int)summary.Step.TotalSeconds,
                total_events = summary.Families.Sum(f => f.Count),
                buckets = summary.Buckets.Select(b => new { time = b.StartUtc, counts = b.Families }),
                families = summary.Families.Select(f => new { family = f.Name, count = f.Count, first = f.First, last = f.Last }),
                errors = summary.Errors.Rows.Select(x => new
                {
                    sqlstate = x.SqlState ?? DarlingPgLogSummaryReader.NotRecorded,
                    recorded = x.SqlState is not null,
                    example_message = McpResponseBudget.Preview(x.ExampleMessage, 300).Text,
                    count = x.Count,
                    first = x.First,
                    last = x.Last,
                    databases = x.Databases,
                }),
                applications = summary.Applications.Rows.Select(NamedRow),
                users = summary.Users.Rows.Select(g => new { user_name = g.Name, recorded = g.Name is not null, count = g.Count, errors = g.Errors }),
                databases = summary.Databases.Rows.Select(NamedRow),
                /* mcp.dataDetail masks by key name, and would mask the text for a missing value too: null says it here. */
                failed_sign_ins = summary.FailedSignIns.Rows.Select(x => new { user_name = x.User, database = x.Database ?? DarlingPgLogSummaryReader.NotRecorded, database_recorded = x.Database is not null, client_address = x.Client, count = x.Count, first = x.First, last = x.Last }),
                failed_sign_ins_note = summary.SignInsNotCountable ? DarlingPgLogSummaryReader.SignInsNotCountableNote : null,
                lock_waits = summary.LockWaits.Rows.Select(x => new
                {
                    relation_name = x.Relation ?? DarlingPgLogSummaryReader.NotRecorded,
                    relation_recorded = x.Relation is not null,
                    lock_mode = x.Mode,
                    lock_object = x.Kind,
                    relation_oid = x.RelationOid,
                    database_oid = x.DatabaseOid,
                    count = x.Count,
                }),
                /* One row per statement shape and database, by rank: the stored statement identity stays inside the store (#4004). */
                temp_files = summary.TempFiles.Rows.Select((x, i) => new { statement = i + 1, database = x.Database ?? DarlingPgLogSummaryReader.NotRecorded, database_recorded = x.Database is not null, count = x.Count, bytes = x.Bytes, last = x.Last }),
                checkpoints = new { count = summary.Checkpoints },
                autovacuum = new { runs = summary.AutovacuumRuns.Runs, duration_ms = summary.AutovacuumRuns.DurationMs, pages_removed = summary.AutovacuumRuns.PagesRemoved },
                other_groups_not_shown = new
                {
                    errors = NotShown(summary.Errors),
                    applications = NotShown(summary.Applications),
                    users = NotShown(summary.Users),
                    databases = NotShown(summary.Databases),
                    failed_sign_ins = NotShown(summary.FailedSignIns),
                    lock_waits = NotShown(summary.LockWaits),
                    temp_files = NotShown(summary.TempFiles),
                },
                collector_cap_dropped_rows = capped.Rows > 0 ? capped.Rows : (long?)null,
                collector_cap_note = capped.Rows > 0
                    ? FormattableString.Invariant($"INCOMPLETE: in {CountText.Plural(capped.Cycles, "collection cycle")} of this window the collector stored only the slowest {PgSlowStatementCap.MaxRowsPerCycle:#,0} slow statements and left out {capped.Rows:#,0}.")
                    : null,
            }, McpHelpers.JsonOptions);

            return notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_log_summary", ex);
        }
    }

    /// <summary>When the log was last read, when that is too long before the window's end (<see cref="WatchedRange.Judge"/>), else null (#12817).</summary>
    private static async Task<DateTime?> LogLastReadAsync(
        NpgsqlDataSource postgres, string serverName, DateTime windowStart, DateTime windowEnd, ILogger? logger, CancellationToken cancellationToken) =>
        DarlingMcpWindowNotice.WatchedByTable(postgres, "pg_log_events", serverName, windowStart, windowEnd, logger, cancellationToken) is { } watched
            ? (await watched()).StoppedAtUtc
            : null;

    private static string? LogLastReadNote(DateTime? lastRead) =>
        lastRead is { } at ? FormattableString.Invariant($"The log was last read at {at:yyyy-MM-dd HH:mm:ss} UTC, so later events are missing.") : null;

    /// <summary>Moves <paramref name="windowStart"/> up to <paramref name="from"/>, or returns the refusal for a value that is not a time before the end.</summary>
    private static string? NarrowStart(string? from, DateTime windowEnd, ref DateTime windowStart)
    {
        if (string.IsNullOrWhiteSpace(from)) return null;
        if (!DateTime.TryParse(from, System.Globalization.CultureInfo.InvariantCulture,
                System.Globalization.DateTimeStyles.AssumeUniversal | System.Globalization.DateTimeStyles.AdjustToUniversal, out var start)
            || start >= windowEnd)
        {
            return McpHelpers.Refusal("from", $"from '{from}' is not a UTC time before the window's end.");
        }

        if (start > windowStart) windowStart = start;
        return null;
    }

    private static string FilteredEmptyNote(PgLogFilters filters, string? from) =>
        filters.Any || !string.IsNullOrWhiteSpace(from) ? " The filters given match no stored event, so this says nothing about the rest of the log." : string.Empty;

    /// <summary>The <c>empty</c> envelope of both log reads. A range that was not watched to its end loses the all-clear (#12948).</summary>
    private static async Task<string> EmptyAnswerAsync(
        NpgsqlDataSource postgres, string serverName, string displayName, DateTime windowStart, DateTime windowEnd, int hoursBack,
        string? familyFilter, int minRank, string severityLabel, PgLogFilters filters, string? from, ILogger? logger, CancellationToken cancellationToken)
    {
        /* #4966: a quiet answer carries the window keys under hints. */
        var notice = await DarlingMcpWindowNotice.ReadEventAsync(
            () => DarlingMcpWindowNotice.Probe(postgres, "pg_log_events", serverName, windowStart, windowEnd, cancellationToken),
            null, windowStart, windowEnd, "pg_log_events", emptyAnswer: true, logger: logger, cancellationToken: cancellationToken,
            watched: DarlingMcpWindowNotice.WatchedByTable(postgres, "pg_log_events", serverName, windowStart, windowEnd, logger, cancellationToken));
        var inTheLast = McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"));
        var text = EmptyMessage(familyFilter, minRank, severityLabel, displayName, inTheLast);
        /* A severity filter that excludes the family's rows claims nothing about the range, so that text stands. */
        var claimsNothing = (familyFilter == PgLogFamilies.Lifecycle && minRank > 1) || (familyFilter == PgLogFamilies.Corruption && minRank > 3);
        var settings = notice.WindowTruncated && familyFilter is not (PgLogFamilies.Lifecycle or PgLogFamilies.Corruption) ? CutSettingsNote : string.Empty;
        return McpHelpers.Status(
            "empty",
            (claimsNothing ? text : notice.QuietUnlessCutAfter(text, inTheLast) + settings) + FilteredEmptyNote(filters, from),
            notice.AsHints());
    }

    /// <summary>
    /// The empty answer's message (#12146). Families share one text naming the setting each depends on. The lifecycle family (#12098) depends on no
    /// setting, so a quiet window means no postmaster restart was seen, or the log is unreadable or non-English.
    /// </summary>
    internal static string EmptyMessage(string? familyFilter, int minRank, string severityLabel, string displayName, string inTheLast)
    {
        if (familyFilter == PgLogFamilies.Lifecycle && minRank > 1)
        {
            /* PgLifecycleEventParser stores every lifecycle line at severity LOG (rank 1), so any higher min_severity excludes all of them.
               An empty answer there says nothing about restarts, and must not read as the healthy answer. */
            return $"No lifecycle log line passes min_severity {severityLabel} for {displayName} {inTheLast}. Lifecycle lines (server start, "
                + "stop, crash recovery, promote) are all stored at severity LOG, so this severity filter excludes every one of them and the "
                + "result says nothing about whether the server restarted. Call get_pg_log_events again without min_severity (or with LOG) to "
                + "see them.";
        }

        if (familyFilter == PgLogFamilies.Corruption)
        {
            if (minRank > 3)
            {
                /* Corruption rows are stored at ERROR, or at WARNING under zero_damaged_pages (rank 3), so a min_severity above WARNING drops
                   the WARNING rows (ERROR) or all of them (FATAL, PANIC). An empty answer there is not the healthy answer (#12130). */
                return $"No corruption error passes min_severity {severityLabel} for {displayName} {inTheLast}. Corruption rows are stored at "
                    + "ERROR, or at WARNING when zero_damaged_pages is on, so this severity filter can exclude them (FATAL and PANIC exclude all of "
                    + "them) and the result says nothing about whether the log carries a corruption error. Call get_pg_log_events again without "
                    + "min_severity to see them.";
            }

            return $"No corruption error (SQLSTATE XX001 data_corrupted or XX002 index_corrupted) was stored for {displayName} {inTheLast}"
                + ". That is the healthy answer when the log carries the SQLSTATE. It does not when the log carries none: stderr without %e in "
                + "log_line_prefix (and without log_error_verbosity = verbose) writes no SQLSTATE, so nothing is classified here and a corruption "
                + "error stays in family 'error' (get_pg_log_events with family error shows it). csvlog and jsonlog always carry the code. The log "
                + "could also not be read (get_pg_plan_capture_readiness judges readability). get_pg_database_stats' checksum_failures counter is "
                + "the independent check for damaged pages.";
        }

        if (familyFilter == PgLogFamilies.Lifecycle)
        {
            return $"No postmaster restart was seen in the lifecycle log lines stored for {displayName} {inTheLast}"
                + ". That is the healthy answer: the server wrote no start, "
                + "stop, crash-recovery or promote line. No setting gates this family, because PostgreSQL writes those lines whatever it is set "
                + "to log. Otherwise the log could not be read (get_pg_plan_capture_readiness judges readability, because plan capture reads the "
                + "same file the same way), or it was read and PostgreSQL did not write it in English (lc_messages translates these lines, so "
                + "they match nothing - the readiness read's message_locale facet). get_pg_write_stats lists restarts from postmaster_start_time, "
                + "when the running postmaster started, which every sample carries and which does not depend on the log, so it is the independent check.";
        }

        return
                $"No log event{(familyFilter is null ? string.Empty : $" in family '{familyFilter}'")}"
                + $"{(minRank > 1 ? $" at {severityLabel} or worse" : string.Empty)} was stored for "
                + $"{displayName} {inTheLast}. Four things produce that: "
                + "the server wrote none, which is the healthy answer for the error and lock_wait "
                + "families; the setting that family depends on is off on the target "
                + "(log_connections / log_disconnections for connection, log_lock_waits for "
                + "lock_wait, log_temp_files for temp_file, log_autovacuum_min_duration for "
                + "autovacuum (plus log_autoanalyze_min_duration for its analyze runs on PostgreSQL 19 and later), "
                + "log_min_duration_statement for slow_statement, "
                + "log_checkpoints for checkpoint - get_pg_server_config carries them, "
                + "and a family whose setting is off is empty here by construction); the log could "
                + "not be read (get_pg_plan_capture_readiness judges readability, because plan "
                + "capture reads the same file the same way); or the log was read and PostgreSQL "
                + "did not write it in English (lc_messages translates the severity label, so a "
                + "FEHLER: line matches nothing - the readiness read's message_locale facet). "
                + "pg_stat_database's counters in get_pg_database_stats are the independent check "
                + "for the error and temp_file families: if they moved and nothing is here, the log "
                + "is the problem rather than the server.";
    }

    /// <summary>
    /// One autovacuum run's lifted figures, the JSON shape this tool and <c>get_pg_autovacuum_health</c>'s <c>recent_runs</c> share (#3603). Nulls are kept
    /// because a null means "this line did not carry the clause" (an autoanalyze has no pages or tuples).
    /// </summary>
    internal static object AutovacuumRunShape(DarlingPgLogEventReader.PgLogEventMetricsRow m) => new
    {
        relation_name = m.RelationName,
        kind = m.IsAnalyze == true ? "analyze" : "vacuum",
        duration_ms = m.DurationMs,
        pages_removed = m.PagesRemoved,
        pages_remaining = m.PagesRemaining,
        tuples_removed = m.TuplesRemoved,
        tuples_remaining = m.TuplesRemaining,
        buffer_hits = m.BufferHits,
        buffer_misses = m.BufferMisses,
        buffer_dirtied = m.BufferDirtied,
        wal_records = m.WalRecords,
        wal_bytes = m.WalBytes,
        /* Blocks read and dirtied as megabytes at the DEFAULT 8 kB block_size — the unit disks are quoted
           in, and the same constant PostgreSQL's own `avg read rate` line uses. A target built with another
           BLCKSZ (rare; pg_server_config carries block_size) is off by that ratio here and exact in the
           block counts beside it. Null where the clause was absent, never a fabricated zero. */
        read_mb = m.BufferMisses is null ? null : (double?)Math.Round(m.BufferMisses.Value * 8192.0 / 1024.0 / 1024.0, 2),
        written_mb = m.BufferDirtied is null ? null : (double?)Math.Round(m.BufferDirtied.Value * 8192.0 / 1024.0 / 1024.0, 2),
    };
}
