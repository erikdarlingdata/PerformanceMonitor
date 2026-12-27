/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #12277: <c>get_pg_index_candidates</c>, the indexes a PostgreSQL target's workload suggests, ranked. A STORED read through
/// <see cref="DarlingPgIndexCandidateReader"/>, <see cref="DarlingPgIndexGapsReader"/> and <see cref="PgIndexCandidates"/>. No candidate is checked
/// against the planner, so each says <c>verification.status</c> <c>not_run</c>. Sources are <c>pg_qualstats</c> predicates and foreign keys with no
/// supporting index, each listed with its state. A source that cannot run is never counted clean.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgIndexCandidateTools
{
    internal const int MaxListed = 100;

    internal const int DefaultListed = 25;

    /// <summary>Two days: the foreign key capture is daily, so one late run still answers, and the predicate counters are newest-per-predicate.</summary>
    internal const int DefaultHoursBack = 48;

    internal const int MaxHoursBack = 720;

    /// <summary>The most statements one candidate lists (the count of all of them is <c>queries_served_total</c>).</summary>
    internal const int MaxQueriesServed = 10;

    private const string CollectorTable = "pg_index_gaps";

    private static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture) : null;

    private static double? Round(double? v) => v is { } d ? Math.Round(d, 4) : null;

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_index_candidates"), Description(
        "Ranked index suggestions for a PostgreSQL target from stored data: sampled pg_qualstats predicates and foreign keys with no index, each with the indexes it overlaps, the table's write rate and a CREATE INDEX line. <<GUIDE>> " +
        "Reads the store, never a monitored server, and runs nothing: create_statement is a suggestion and verification.status is always not_run (no candidate has been checked against the planner). " +
        "sources[] lists each source with its state: used (supplied rows), empty (read clean, found none), not_collected (the engine has no such data), precondition (a setup step is missing, the reason says which), unavailable (no rows and no clean run, the rows of the window are purged, or the read failed). " +
        "A source in any state but used or empty cannot rule anything out. Top status: ok (candidates listed), empty (every source that can run read clean and found none), not_collected, precondition, unavailable (with hints.window_state not_held the window's rows are purged). " +
        "qualstats gives single columns only (the extension stores no AND-groups), for = and range operators. queries_served counts SAMPLED executions of each queryid, not calls: pg_qualstats records a fraction (sample_rate), and the counts are not scaled up. filtered_pct is rows discarded over rows evaluated, null when none were evaluated. " +
        "overlap.kind compares the columns with the stored btree indexes of the table (valid, not partial, not an expression): same, covered_by (the candidate is a leading prefix of overlap.index), covers (overlap.index is a leading prefix of the candidate), none, or unknown (the table has no stored index row: the usage collector skips an index under 64 kB). A same or covered_by candidate ranks last. " +
        "write_cost is the table's inserts, updates and deletes a day over up to seven days of hourly counters, and hot_update_share the share of updates that were HOT (they touch no index), null when the counters are absent. A new index adds that write work. " +
        "create_statement uses CONCURRENTLY, and leaves it out when the foreign key capture says the table is partitioned (is_partitioned null: the store does not say, a partitioned table then refuses CONCURRENTLY). Candidates are ordered by overlap, then sources agreeing, then rows filtered, then table size.")]
    public static Task<string> GetPgIndexCandidates(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of captures ending at as_of (default 48). The newest row of each predicate, the newest foreign key capture and the newest index usage capture of each table, in the window, are read.")] int hours_back = DefaultHoursBack,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        [Description("Maximum candidates to list. Default 25, most 100. The summary counts every candidate built from the rows read, which are the busiest predicate rows only when summary.predicates_truncated is true.")] int limit = DefaultListed,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        CancellationToken cancellationToken = default) =>
        GetPgIndexCandidatesCore(postgres, server_name, hours_back, database_name, limit, as_of, DarlingPgIndexCandidateReader.MaxPredicates, cancellationToken);

    /// <summary>The tool body, with the predicate cap a parameter so a test can reach it with a few rows (#12317).</summary>
    internal static async Task<string> GetPgIndexCandidatesCore(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? database_name, int limit, string? as_of, int maxPredicates, CancellationToken cancellationToken)
    {
        if (limit < 1 || limit > MaxListed)
            return McpHelpers.Refusal("limit", $"Invalid limit value '{limit}'. Must be 1-{MaxListed}.");

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, MaxHoursBack, out var windowEnd);
        if (validation != null) return validation;
        var start = windowEnd.AddHours(-hours_back);

        try
        {
            /* One composition for this tool and the Viewer's panel (#12277). Only the miss states are the service's own: its envelope helpers decide which of not_collected, precondition, empty and unavailable a source with no rows is. */
            (string Finding, McpWindowNotice Notice)? notHeld = null;
            var purged = new HashSet<string>(StringComparer.Ordinal);
            WatchVerdict? unwatched = null;
            var unwatchedSentences = new List<string>();
            /* #13018: one clean run says nothing for the part of the range the collector did not run in. */
            async Task<PgIndexCandidateComposition.SourceResult> WatchedAsync(
                PgIndexCandidateComposition.SourceResult quiet, string collector, DateTime s, DateTime e, CancellationToken ct)
            {
                var verdict = await DarlingMcpWindowNotice.WatchedBy(postgres, resolved.ServerName, s, e, null, ct, collector)();
                if (verdict.IsAllClear)
                {
                    return quiet;
                }

                unwatched = unwatched is null ? verdict : WatchVerdict.Both(unwatched, verdict);
                unwatchedSentences.Add($"{quiet.Name}: {verdict.Sentence}");
                return quiet with
                {
                    State = verdict.Kind == WatchKind.PartlyWatched ? "empty" : "unavailable",
                    Reason = $"{quiet.Reason} {verdict.Sentence}",
                };
            }

            var composed = await PgIndexCandidateComposition.ComposeAsync(
                postgres, resolved.ServerId, start, windowEnd, database_name, maxPredicates,
                async (source, collector, s, e, ct) =>
                {
                    var miss = await MissAsync(postgres, resolved, source, collector, database_name, s, e, ct);
                    /* #12963: a clean run whose rows were purged since proves nothing about the window. */
                    if (miss.State != "empty")
                    {
                        return miss;
                    }

                    if (await DarlingMcpWindowNotice.NotHeldAsync(
                        postgres, resolved.ServerId, collector, s, e,
                        () => DarlingMcpWindowNotice.ReadForCollectorTableAsync(postgres, collector, resolved.ServerName, s, e, emptyAnswer: true, null, ct),
                        collector, "this source rules nothing out", ct) is not { } found)
                    {
                        return await WatchedAsync(miss, collector, s, e, ct);
                    }

                    notHeld = found;
                    purged.Add(source);
                    return miss with { State = "unavailable", Reason = found.Finding };
                },
                cancellationToken, WatchedAsync);
            var sources = composed.Sources;
            var warnings = composed.Warnings;
            var predicatesTruncated = composed.PredicatesTruncated;
            var ranked = composed.Ranked;
            var listed = ranked.Take(limit).ToList();
            /* #12963: a purged source leaves the top status to the others, so a setup step or a failed read of theirs stays on top. */
            var others = sources.Where(s => !purged.Contains(s.Name)).ToList();
            var status = PgIndexCandidateComposition.TopStatus(others.Count == 0 ? sources : others, ranked.Count);

            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, CollectorTable, resolved.ServerName, start, windowEnd, cancellationToken),
                start, windowEnd, CollectorTable,
                "Only the newest row of each predicate and the newest foreign key capture in the window are read, so a short history changes nothing but the age of what is shown.",
                emptyAnswer: ranked.Count == 0, cancellationToken: cancellationToken);
            var watchCut = ranked.Count == 0 && status is "empty" or "unavailable" ? unwatched : null;
            if (watchCut is not null)
            {
                notice = notice.Judged(watchCut, windowEnd);
            }

            /* #12963: no candidate, and a source's rows of the window are gone: `unavailable` with the window keys under hints, as get_pg_blocking
               answers. */
            var message = PgIndexCandidateComposition.StatusMessage(status is "empty" && purged.Count > 0 ? "unavailable" : status, sources, hours_back, windowEnd,
                watchCut is null ? null : string.Join(" ", unwatchedSentences));
            var windowGone = ranked.Count == 0 && (others.Count == 0 || status is "empty" or "not_collected") ? notHeld : null;
            var json = JsonSerializer.Serialize(new
            {
                status = windowGone is null ? status : "unavailable",
                message = windowGone is { } gone ? message + " " + gone.Finding : message,
                server = resolved.DisplayName,
                as_of = Format(windowEnd),
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                sources = sources.Select(s => new { name = s.Name, state = s.State, reason = s.Reason, rows = s.Rows, captured_at = Format(s.CapturedAt), truncated = s.Truncated, cap = s.Cap }),
                warnings,
                summary = new
                {
                    predicates_truncated = predicatesTruncated,
                    candidates = ranked.Count,
                    from_qualstats = ranked.Count(c => c.Sources.Contains(PgIndexCandidates.SourceQualstats)),
                    from_foreign_keys = ranked.Count(c => c.Sources.Contains(PgIndexCandidates.SourceForeignKey)),
                    already_served = ranked.Count(c => c.Overlap.Kind is PgIndexCandidates.OverlapSame or PgIndexCandidates.OverlapCoveredBy),
                },
                candidates_returned = listed.Count,
                truncated = listed.Count < ranked.Count,
                candidates = listed.Select((c, i) => new
                {
                    rank = i + 1,
                    database = c.Database,
                    schema = c.Schema,
                    table = c.Table,
                    columns = c.Columns,
                    create_statement = c.CreateStatement,
                    sources = c.Sources,
                    is_partitioned = c.IsPartitioned,
                    queries_served_total = c.QueriesServed.Count,
                    queries_served = c.QueriesServed.Take(MaxQueriesServed).Select(q => new
                    {
                        queryid = q.QueryId.ToString(CultureInfo.InvariantCulture),
                        sampled_executions = q.SampledExecutions,
                    }),
                    evidence = new
                    {
                        rows_filtered = c.RowsFiltered,
                        filtered_pct = Round(c.FilteredPct),
                        sample_rate = Round(c.SampleRate),
                        table_bytes = c.TableBytes,
                        constraint = c.ConstraintName,
                    },
                    overlap = new { kind = c.Overlap.Kind, index = c.Overlap.Index },
                    write_cost = c.WriteCost is { } w
                        ? new { ins_upd_del_per_day = Round(w.InsUpdDelPerDay), hot_update_share = Round(w.HotUpdateShare), span_seconds = Round(w.SpanSeconds) }
                        : null,
                    verification = new { status = "not_run" },
                }),
                note = "Times are UTC. Nothing here was checked against the planner: verification.status is not_run for every candidate, and create_statement is a suggestion that Darling never runs. " +
                       "A candidate lists the columns of one index to build, not a promise that the planner would use it. Check the write cost before adding an index to a table that takes many writes.",
            }, McpHelpers.JsonOptions);

            json = DarlingMcpWindowNotice.Finish(json, notice);
            if (windowGone is null && watchCut is null)
            {
                return json;
            }

            var node = JsonNode.Parse(json)!.AsObject();
            node["hints"] = JsonSerializer.SerializeToNode((windowGone?.Notice ?? notice).AsHints(), McpHelpers.JsonOptions);
            return node.ToJsonString(McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_index_candidates", ex);
        }
    }

    /// <summary>
    /// The state of a source that returned no rows: <c>not_collected</c> or <c>precondition</c> when one applies, else <c>empty</c> if its collector logged
    /// a clean run in the window, else <c>unavailable</c>. The collector names are literals because the wiring pins scan the calls for them.
    /// </summary>
    private static async Task<PgIndexCandidateComposition.SourceResult> MissAsync(
        NpgsqlDataSource postgres, (int ServerId, string ServerName, string DisplayName) resolved, string source, string collector, string? databaseName, DateTime start, DateTime end, CancellationToken cancellationToken)
    {
        var envelope = collector == PgIndexCandidateComposition.ForeignKeyCollector
            ? await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pg_index_gaps", cancellationToken)
                ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pg_index_gaps", cancellationToken)
            : await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pg_predicate_stats", cancellationToken)
                ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pg_predicate_stats", cancellationToken);
        envelope ??= await DarlingRuntimePrecondition.DatabaseNotCollectedAsync(postgres, resolved.ServerId, resolved.DisplayName, databaseName, end, cancellationToken);

        if (envelope is not null)
        {
            var (word, message) = ReadEnvelope(envelope);
            return new PgIndexCandidateComposition.SourceResult(source, word is "not_collected" or "precondition" ? word : "unavailable", message, 0);
        }

        var ranAt = await DarlingRuntimePrecondition.CleanRunInWindowAsync(postgres, resolved.ServerId, collector, start, end, cancellationToken);
        if (ranAt is { } at)
            return new PgIndexCandidateComposition.SourceResult(source, "empty", $"The {collector} collector completed a clean run at {Format(at)}, and no row it stored in the window names a candidate.", 0);

        return collector == PgIndexCandidateComposition.QualstatsCollector
               && await DarlingPgIndexCandidateReader.HoldsPredicatesAsync(postgres, resolved.ServerId, start, end, StorageCommandDeadlines.McpReadSeconds, cancellationToken)
            ? new PgIndexCandidateComposition.SourceResult(source, "unavailable", PgIndexCandidateComposition.NoStoredPredicateNamesOne, 0)
            : new PgIndexCandidateComposition.SourceResult(source, "unavailable", $"No {collector} row in the window and no clean run of the {collector} collector is logged in it, so this is NOT an all-clear. get_collection_log shows its runs.", 0);
    }

    private static (string Word, string? Message) ReadEnvelope(string envelope)
    {
        try
        {
            using var doc = JsonDocument.Parse(envelope);
            var root = doc.RootElement;
            return (root.TryGetProperty("status", out var s) ? s.GetString() ?? "unavailable" : "unavailable",
                    root.TryGetProperty("message", out var m) ? m.GetString() : null);
        }
        catch (JsonException)
        {
            return ("unavailable", null);
        }
    }
}
