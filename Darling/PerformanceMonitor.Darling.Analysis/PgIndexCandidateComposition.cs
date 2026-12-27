/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// #12277: the one composition of the index candidates, shared by <c>get_pg_index_candidates</c> and the Viewer's Index candidates panel so the
/// two cannot drift. Only the way a source with no rows is told apart differs: it needs the service's envelope helpers, which the Viewer cannot
/// reference, so each caller passes its own <see cref="MissResolver"/>.
/// </summary>
public static class PgIndexCandidateComposition
{
    /// <summary>The state of a source that supplied rows.</summary>
    public const string SourceOk = "used";

    /// <summary>One source's state: <c>used</c> (it supplied rows), <c>empty</c> (it read clean and found none), <c>not_collected</c>, <c>precondition</c> or <c>unavailable</c>.</summary>
    /// <param name="CapturedAt">When the rows were captured: the newest <c>pg_index_gaps</c> capture, or the newest predicate row (#12317). Null when the source supplied none.</param>
    /// <param name="Truncated">True for a source cut at <paramref name="Cap"/> rows: what is built from it covers the busiest rows only.</param>
    public sealed record SourceResult(string Name, string State, string? Reason, int Rows, DateTime? CapturedAt = null, bool Truncated = false, int? Cap = null, bool PartlyWatched = false);

    /// <summary>Answers for a source that returned no rows: <c>not_collected</c>, <c>precondition</c>, <c>empty</c> or <c>unavailable</c>, never <c>used</c>. The collector is the one that feeds the source.</summary>
    public delegate Task<SourceResult> MissResolver(string source, string collector, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken);

    /// <summary>#13018: checks an <c>empty</c> source whose newest capture held only other findings against the collector's runs over the range.</summary>
    public delegate Task<SourceResult> WatchCheck(SourceResult source, string collector, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken);

    /// <summary>What the composition read. <see cref="Qualstats"/> and <see cref="ForeignKeys"/> are the rows the ranking was built from.</summary>
    public sealed record Composition(
        List<SourceResult> Sources,
        List<string> Warnings,
        bool PredicatesTruncated,
        List<PgIndexCandidates.Candidate> Ranked,
        int MaxPredicates);

    public const string QualstatsCollector = "pg_predicate_stats";

    public const string ForeignKeyCollector = "pg_index_gaps";

    /// <summary>For stored predicates without a clean run: a run that could not read every database logs a note, so this is not an all-clear.</summary>
    public const string NoStoredPredicateNamesOne =
        "The predicates stored in the window name no candidate, but no run in it is logged as complete, so a database can be missing from them.";

    private static async Task<bool> HasCompleteRunAsync(
        NpgsqlDataSource postgres, int serverId, string collector, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(CollectorOutcomeStatements.CleanRunInWindowSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = collector });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
        return await command.ExecuteScalarAsync(cancellationToken) is DateTime;
    }

    /// <summary>A source that found nothing, under the verdict on its collector's runs over the range: a range not watched whole is no all-clear.</summary>
    public static SourceResult Watched(SourceResult quiet, WatchVerdict verdict)
    {
        ArgumentNullException.ThrowIfNull(quiet);
        ArgumentNullException.ThrowIfNull(verdict);
        if (verdict.IsAllClear)
            return quiet;

        var partly = verdict.Kind == WatchKind.PartlyWatched;
        return quiet with { State = partly ? "empty" : "unavailable", Reason = $"{quiet.Reason} {verdict.Sentence}", PartlyWatched = partly };
    }

    public static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture) : null;

    /// <summary>Reads the sources, the indexes and the write rates and ranks. A read that throws is named in the sources or the warnings and never counted as an empty source.</summary>
    public static async Task<Composition> ComposeAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, string? databaseName, int maxPredicates,
        MissResolver miss, CancellationToken cancellationToken, WatchCheck? watch = null)
    {
        var sources = new List<SourceResult>();
        var warnings = new List<string>();

        /* Source 1: pg_qualstats. A read that throws is "unavailable" and never an empty source. */
        List<DarlingPgIndexCandidateReader.QualstatsRow> qualstats = [];
        var predicatesTruncated = false;
        try
        {
            var read = await DarlingPgIndexCandidateReader.ReadQualstatsAsync(postgres, serverId, startUtc, endUtc, databaseName, maxPredicates, cancellationToken);
            qualstats = read.Rows;
            predicatesTruncated = read.Truncated;
            /* A read cut at the cap says so: every count built from it is the busiest predicates' count, not the population's (#12317). */
            sources.Add(qualstats.Count > 0
                ? new SourceResult(
                    PgIndexCandidates.SourceQualstats, SourceOk,
                    predicatesTruncated ? $"More than {maxPredicates} predicate rows matched, so the counts cover the busiest {maxPredicates} predicate rows (by rows filtered) and not every predicate." : null,
                    qualstats.Count, qualstats.Max(q => q.CollectedAt), predicatesTruncated, predicatesTruncated ? maxPredicates : null)
                : await miss(PgIndexCandidates.SourceQualstats, QualstatsCollector, startUtc, endUtc, cancellationToken));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            sources.Add(new SourceResult(PgIndexCandidates.SourceQualstats, "unavailable", $"The stored read failed: {ex.Message}", 0));
        }

        /* Source 2: foreign keys without an index, the newest pg_index_gaps capture. A capture with only duplicate or overlapping index rows looked at the foreign keys and found none. */
        var foreignKeys = new List<DarlingPgIndexGapsReader.PgIndexGapRow>();
        try
        {
            var gaps = await DarlingPgIndexGapsReader.ReadAsync(postgres, serverId, startUtc, endUtc, databaseName, null, cancellationToken);
            foreignKeys = gaps.Where(g => g.Kind == PgIndexGapsCollector.KindForeignKey).ToList();
            if (foreignKeys.Count == 0 && gaps.Count > 0)
            {
                var none = new SourceResult(PgIndexCandidates.SourceForeignKey, "empty", $"The pg_index_gaps capture of {Format(gaps.Max(g => g.CapturedAt))} lists no foreign key without an index.", 0, gaps.Max(g => g.CapturedAt));
                /* The rows of one database say nothing for a database the run could not read, which its log row notes (#13472). */
                /* The clean run must be the one that stored these rows, not one of an earlier day. A run logs its end up to minutes after the stamp of its rows (GapsSql has the same slack). */
                var captureStart = gaps.Max(g => g.CapturedAt).AddMinutes(-10);
                if (!await HasCompleteRunAsync(postgres, serverId, ForeignKeyCollector, captureStart > startUtc ? captureStart : startUtc, endUtc, cancellationToken))
                    sources.Add(none with { State = "unavailable", Reason = $"{none.Reason} That run is not logged as complete, so a database can be missing from it." });
                else
                    sources.Add(watch is null ? none : await watch(none, ForeignKeyCollector, startUtc, endUtc, cancellationToken));
            }
            else
            {
                sources.Add(foreignKeys.Count > 0
                    ? new SourceResult(PgIndexCandidates.SourceForeignKey, SourceOk, null, foreignKeys.Count, gaps.Max(g => g.CapturedAt))
                    : await miss(PgIndexCandidates.SourceForeignKey, ForeignKeyCollector, startUtc, endUtc, cancellationToken));
            }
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
                    postgres, serverId, startUtc, endUtc,
                    tables.Select(t => ((string?)t.Item1, (string?)t.Item2, (string?)t.Item3)).ToList(), cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                warnings.Add($"The existing indexes could not be read ({ex.Message}), so overlap is unknown for every candidate.");
            }

            try
            {
                rates = await PgIndexCandidateRates.ReadAsync(postgres, serverId, endUtc, tables, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                warnings.Add($"The table write counters could not be read ({ex.Message}), so write_cost is null for every candidate.");
            }
        }

        if (predicatesTruncated)
            warnings.Add($"The predicate read was cut at {maxPredicates} rows, so summary counts, rows_filtered and filtered_pct cover the busiest {maxPredicates} predicate rows and not every predicate.");

        var ranked = PgIndexCandidates.Build(qualstats, foreignKeys, existing, rates);
        if (ranked.Count > 0 && await DarlingPgIndexGapsReader.ReadReplicaNoteAsync(postgres, serverId, cancellationToken) is { } replicaNote)
            warnings.Add(replicaNote);

        return new Composition(sources, warnings, predicatesTruncated, ranked, maxPredicates);
    }

    /// <summary>
    /// ok with candidates. Otherwise the worst state of a source that could not read (unavailable, then precondition), then not_collected when no source can run at all, and empty only when
    /// every source that can run read clean and found nothing.
    /// </summary>
    public static string TopStatus(IReadOnlyList<SourceResult> sources, int candidates)
    {
        if (candidates > 0)
            return "ok";
        if (sources.Any(s => s.State == "unavailable"))
            return "unavailable";
        if (sources.Any(s => s.State == "precondition"))
            return "precondition";
        return sources.All(s => s.State == "not_collected") ? "not_collected" : "empty";
    }

    /// <summary>The MCP message for a status: the window, and the sources that were not read clean. <paramref name="notWatched"/> (#13018) says
    /// which part of the range a source watched and replaces the true negative.</summary>
    public static string StatusMessage(string status, IReadOnlyList<SourceResult> sources, int hoursBack, DateTime end, string? notWatched = null)
    {
        var cannot = sources.Where(s => s.State is "not_collected" or "precondition" or "unavailable").Select(s => s.Name).ToList();
        var tail = cannot.Count == 0 ? "" : $" Not read clean: {string.Join(", ", cannot)} (see sources).";
        return status switch
        {
            "ok" => $"Index candidates for the {hoursBack}-hour window ending {Format(end)}, none checked against the planner.{tail}",
            "empty" when notWatched is not null => $"No index candidate in the {hoursBack}-hour window ending {Format(end)}. {notWatched}{tail}",
            "empty" => $"Every source that can run read clean in the {hoursBack}-hour window ending {Format(end)} and found no index candidate, so this is a true negative for those sources.{tail}",
            _ => $"No index candidate in the {hoursBack}-hour window ending {Format(end)}, and this is NOT an all-clear: {string.Join("; ", sources.Select(s => $"{s.Name} {s.State}"))}.{(notWatched is null ? "" : " " + notWatched)}{tail}",
        };
    }
}
