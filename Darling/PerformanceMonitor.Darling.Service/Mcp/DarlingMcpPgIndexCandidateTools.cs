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
/// #12277: <c>get_pg_index_candidates</c>, the indexes a PostgreSQL target's workload suggests, ranked. A STORED read through <see cref="DarlingPgIndexCandidateReader"/>,
/// <see cref="DarlingPgIndexGapsReader"/> and <see cref="PgIndexCandidates"/>, never a monitored server: no candidate is checked against the planner, so every one says
/// <c>verification.status</c> <c>not_run</c>. Two sources, the sampled single-column predicates of <c>pg_qualstats</c> and the foreign keys with no supporting index. Every source is
/// listed with the state it read in, and a source that cannot run is never counted clean.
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

    internal const string SourceOk = "used";

    private const string CollectorTable = "pg_index_gaps";

    private const string QualstatsCollector = "pg_predicate_stats";

    private static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture) : null;

    private static double? Round(double? v) => v is { } d ? Math.Round(d, 4) : null;

    /// <summary>One source's state: <c>used</c> (it supplied rows), <c>empty</c> (it read clean and found none), <c>not_collected</c>, <c>precondition</c> or <c>unavailable</c>.</summary>
    /// <param name="CapturedAt">When the rows were captured: the newest <c>pg_index_gaps</c> capture, or the newest predicate row (#12317). Null when the source supplied none.</param>
    /// <param name="Truncated">True for a source cut at <paramref name="Cap"/> rows: what is built from it covers the busiest rows only.</param>
    internal sealed record SourceResult(string Name, string State, string? Reason, int Rows, DateTime? CapturedAt = null, bool Truncated = false, int? Cap = null);

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_index_candidates"), Description(
        "Ranked index suggestions for a PostgreSQL target from stored data: sampled pg_qualstats predicates and foreign keys with no index, each with the indexes it overlaps, the table's write rate and a CREATE INDEX line. <<GUIDE>> " +
        "Reads the store, never a monitored server, and runs nothing: create_statement is a suggestion and verification.status is always not_run (no candidate has been checked against the planner). " +
        "sources[] lists each source with its state: used (supplied rows), empty (read clean, found none), not_collected (the engine has no such data), precondition (a setup step is missing, the reason says which), unavailable (no rows and no clean run, or the read failed). " +
        "A source in any state but used or empty cannot rule anything out. Top status: ok (candidates listed), empty (every source that can run read clean and found none), not_collected, precondition, unavailable. " +
        "qualstats gives single columns only (the extension stores no AND-groups), for = and range operators. queries_served counts SAMPLED executions of each queryid, not calls: pg_qualstats records a fraction (sample_rate), and the counts are not scaled up. filtered_pct is rows discarded over rows evaluated, null when none were evaluated. " +
        "overlap.kind compares the columns with the stored btree indexes of the table (valid, not partial, not an expression): same, covered_by (the candidate is a leading prefix of overlap.index), covers (overlap.index is a leading prefix of the candidate), none, or unknown (the table has no stored index row: the usage collector skips an index under 64 kB). A same or covered_by candidate ranks last. " +
        "write_cost is the table's inserts, updates and deletes a day over up to seven days of hourly counters, and hot_update_share the share of updates that were HOT (they touch no index), null when the counters are absent. A new index adds that write work. " +
        "create_statement uses CONCURRENTLY, and leaves it out when the foreign key capture says the table is partitioned (is_partitioned null: the store does not say, a partitioned table then refuses CONCURRENTLY). Candidates are ordered by overlap, then sources agreeing, then rows filtered, then table size.")]
    public static async Task<string> GetPgIndexCandidates(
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
            var sources = new List<SourceResult>();
            var warnings = new List<string>();

            /* Source 1: pg_qualstats. A read that throws is "unavailable" and never an empty source. */
            List<DarlingPgIndexCandidateReader.QualstatsRow> qualstats = [];
            var predicatesTruncated = false;
            try
            {
                var read = await DarlingPgIndexCandidateReader.ReadQualstatsAsync(postgres, resolved.ServerId, start, windowEnd, database_name, maxPredicates, cancellationToken);
                qualstats = read.Rows;
                predicatesTruncated = read.Truncated;
                /* A read cut at the cap says so: every count built from it is the busiest predicates' count, not the population's (#12317). */
                sources.Add(qualstats.Count > 0
                    ? new SourceResult(
                        PgIndexCandidates.SourceQualstats, SourceOk,
                        predicatesTruncated ? $"More than {maxPredicates} predicate rows matched, so the counts cover the busiest {maxPredicates} predicate rows (by rows filtered) and not every predicate." : null,
                        qualstats.Count, qualstats.Max(q => q.CollectedAt), predicatesTruncated, predicatesTruncated ? maxPredicates : null)
                    : await MissAsync(
                        postgres, resolved, PgIndexCandidates.SourceQualstats, QualstatsCollector,
                        await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pg_predicate_stats", cancellationToken)
                            ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pg_predicate_stats", cancellationToken),
                        start, windowEnd, cancellationToken));
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                sources.Add(new SourceResult(PgIndexCandidates.SourceQualstats, "unavailable", $"The stored read failed: {ex.Message}", 0));
            }

            /* Source 2: foreign keys without an index, the newest pg_index_gaps capture. A capture with only duplicate or overlapping index rows looked at the foreign keys and found none. */
            List<DarlingPgIndexGapsReader.PgIndexGapRow> gaps = [];
            var foreignKeys = new List<DarlingPgIndexGapsReader.PgIndexGapRow>();
            try
            {
                gaps = await DarlingPgIndexGapsReader.ReadAsync(postgres, resolved.ServerId, start, windowEnd, database_name, null, cancellationToken);
                foreignKeys = gaps.Where(g => g.Kind == PgIndexGapsCollector.KindForeignKey).ToList();
                sources.Add(foreignKeys.Count > 0
                    ? new SourceResult(PgIndexCandidates.SourceForeignKey, SourceOk, null, foreignKeys.Count, gaps.Max(g => g.CapturedAt))
                    : gaps.Count > 0
                        ? new SourceResult(PgIndexCandidates.SourceForeignKey, "empty", $"The pg_index_gaps capture of {Format(gaps.Max(g => g.CapturedAt))} lists no foreign key without an index.", 0, gaps.Max(g => g.CapturedAt))
                        : await MissAsync(
                            postgres, resolved, PgIndexCandidates.SourceForeignKey, CollectorTable,
                            await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pg_index_gaps", cancellationToken)
                                ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pg_index_gaps", cancellationToken),
                            start, windowEnd, cancellationToken));
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                sources.Add(new SourceResult(PgIndexCandidates.SourceForeignKey, "unavailable", $"The stored read failed: {ex.Message}", 0));
            }

            /* The existing indexes and the write rate of the tables the rows name. A failure costs the figure only: overlap reads unknown and write_cost null, and the answer says so. */
            var tables = qualstats.Select(q => PgIndexCandidates.TableKey(q.DatabaseName, q.SchemaName, q.TableName))
                .Concat(foreignKeys.Select(f => PgIndexCandidates.TableKey(f.DatabaseName, f.SchemaName, f.TableName)))
                .Where(t => t.Item1.Length > 0 && t.Item2.Length > 0 && t.Item3.Length > 0)
                .Distinct()
                .ToList();

            List<DarlingPgIndexCandidateReader.ExistingIndexRow> existing = [];
            var rates = new Dictionary<(string, string, string), PgIndexGapsFinding.TableRate>();
            if (tables.Count > 0)
            {
                try
                {
                    existing = await DarlingPgIndexCandidateReader.ReadExistingIndexesAsync(
                        postgres, resolved.ServerId, start, windowEnd,
                        tables.Select(t => ((string?)t.Item1, (string?)t.Item2, (string?)t.Item3)).ToList(), cancellationToken);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    warnings.Add($"The existing indexes could not be read ({ex.Message}), so overlap is unknown for every candidate.");
                }

                try
                {
                    rates = await PgIndexCandidateRates.ReadAsync(postgres, resolved.ServerId, windowEnd, tables, cancellationToken);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    warnings.Add($"The table write counters could not be read ({ex.Message}), so write_cost is null for every candidate.");
                }
            }

            if (predicatesTruncated)
                warnings.Add($"The predicate read was cut at {maxPredicates} rows, so summary counts, rows_filtered and filtered_pct cover the busiest {maxPredicates} predicate rows and not every predicate.");

            var ranked = PgIndexCandidates.Build(qualstats, foreignKeys, existing, rates);
            var listed = ranked.Take(limit).ToList();
            var status = TopStatus(sources, ranked.Count);

            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, CollectorTable, resolved.ServerName, start, windowEnd, cancellationToken),
                start, windowEnd, CollectorTable,
                "Only the newest row of each predicate and the newest foreign key capture in the window are read, so a short history changes nothing but the age of what is shown.",
                emptyAnswer: ranked.Count == 0, cancellationToken: cancellationToken);

            var json = JsonSerializer.Serialize(new
            {
                status,
                message = StatusMessage(status, sources, hours_back, windowEnd),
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

            return DarlingMcpWindowNotice.Finish(json, notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_index_candidates", ex);
        }
    }

    /// <summary>
    /// The state of a source that returned no rows, given the engine gate or collector skip envelope the caller read (the calls name their collector as a literal, which the wiring pins scan for): the engine gate (<c>not_collected</c>) or the collector's named skip (<c>precondition</c>) when one applies, else <c>empty</c> when its
    /// collector logged a clean run in the window, else <c>unavailable</c>. No clean run is not an all-clear: a new server has not been looked at yet.
    /// </summary>
    private static async Task<SourceResult> MissAsync(
        NpgsqlDataSource postgres, (int ServerId, string ServerName, string DisplayName) resolved, string source, string collector, string? envelope, DateTime start, DateTime end, CancellationToken cancellationToken)
    {
        if (envelope is not null)
        {
            var (word, message) = ReadEnvelope(envelope);
            return new SourceResult(source, word is "not_collected" or "precondition" ? word : "unavailable", message, 0);
        }

        return await DarlingRuntimePrecondition.CleanRunInWindowAsync(postgres, resolved.ServerId, collector, start, end, cancellationToken) is { } ranAt
            ? new SourceResult(source, "empty", $"The {collector} collector completed a clean run at {Format(ranAt)} and stored nothing for the window.", 0)
            : new SourceResult(source, "unavailable", $"No {collector} row in the window and no clean run of the {collector} collector is logged in it, so this is NOT an all-clear. get_collection_log shows its runs.", 0);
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

    /// <summary>
    /// ok with candidates. Otherwise the worst state of a source that could not read (unavailable, then precondition), then not_collected when no source can run at all, and empty only when
    /// every source that can run read clean and found nothing.
    /// </summary>
    internal static string TopStatus(IReadOnlyList<SourceResult> sources, int candidates)
    {
        if (candidates > 0)
            return "ok";
        if (sources.Any(s => s.State == "unavailable"))
            return "unavailable";
        if (sources.Any(s => s.State == "precondition"))
            return "precondition";
        return sources.All(s => s.State == "not_collected") ? "not_collected" : "empty";
    }

    private static string StatusMessage(string status, IReadOnlyList<SourceResult> sources, int hoursBack, DateTime end)
    {
        var cannot = sources.Where(s => s.State is "not_collected" or "precondition" or "unavailable").Select(s => s.Name).ToList();
        var tail = cannot.Count == 0 ? "" : $" Not read clean: {string.Join(", ", cannot)} (see sources).";
        return status switch
        {
            "ok" => $"Index candidates for the {hoursBack}-hour window ending {Format(end)}, none checked against the planner.{tail}",
            "empty" => $"Every source that can run read clean in the {hoursBack}-hour window ending {Format(end)} and found no index candidate, so this is a true negative for those sources.{tail}",
            _ => $"No index candidate in the {hoursBack}-hour window ending {Format(end)}, and this is NOT an all-clear: {string.Join("; ", sources.Select(s => $"{s.Name} {s.State}"))}.{tail}",
        };
    }
}
