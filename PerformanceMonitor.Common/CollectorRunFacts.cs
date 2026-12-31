/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Common;

/// <summary>
/// What <c>collection_log</c> says about one collector on one server, so an empty MCP read can tell "ran and found nothing"
/// from "barely ran" (#5633). Darling and Lite supply the numbers, and the sentences live here.
/// Only SUCCESS rows count: a PERMISSIONS or ERROR row is a collector that did not look.
/// </summary>
/// <param name="SuccessfulRuns">Successful runs in all retained history, capped at <see cref="RunsCap"/>.</param>
/// <param name="SuccessfulRunsInWindow">Successful runs inside the read's window, or null when no window was asked.</param>
/// <param name="LastSuccessUtc">The newest successful run, or null.</param>
/// <param name="LastSuccessRows"><c>rows_collected</c> of that run, or null when not recorded (an older log row).</param>
/// <param name="FirstSuccessInWindowUtc">The earliest successful run inside the window (#7442), or null. A window note measures
/// coverage from this instant.</param>
/// <param name="RowsCollectedInWindow">The sum of <c>rows_collected</c> over those runs (#9341), or null. Above zero, an empty
/// ranking is not "the collector found nothing".</param>
public sealed record CollectorRunFacts(
    long SuccessfulRuns,
    long? SuccessfulRunsInWindow,
    DateTime? LastSuccessUtc,
    long? LastSuccessRows,
    DateTime? FirstSuccessInWindowUtc = null,
    long? RowsCollectedInWindow = null)
{
    /// <summary>The count <see cref="SuccessfulRuns"/> stops at: the reads only need "none, one, or two or more".</summary>
    public const int RunsCap = 2;

    /// <summary>A delta collector (procedure stats, perfmon counters) needs two runs before it can show a delta.</summary>
    public const int RunsForDeltaBaseline = 2;

    /// <summary>No run known: a store that cannot say makes no claim, so every sentence falls back to its old text.</summary>
    public static CollectorRunFacts None { get; } = new(0, null, null, null);

    /// <summary>True when the collector has run successfully at least <see cref="RunsForDeltaBaseline"/> times, so a delta
    /// collector has had a baseline and an empty read is not explained by newness.</summary>
    public bool HasDeltaBaseline => SuccessfulRuns >= RunsForDeltaBaseline;

    /// <summary>True when the collector's newest successful run recorded zero rows: it looked, and found nothing there to
    /// store. A NULL row count is "not recorded", not zero.</summary>
    public bool LastRunFoundNothing => LastSuccessUtc is not null && LastSuccessRows == 0;

    /// <summary>
    /// The status and sentence for an empty <c>get_top_procedures_by_cpu</c> page.
    /// <list type="bullet">
    /// <item>Fewer than two successful runs: <c>unavailable</c>, the two-cycles explanation, unless <paramref name="watched"/> says that the
    /// run history or the rows of the range are gone, or that the server was added after it (#13750).</item>
    /// <item>Two or more, at least one inside the window: <c>empty</c>.</item>
    /// <item>Two or more, none inside: <c>unavailable</c>, because the collector did not look at this window.</item>
    /// </list>
    /// A positive <paramref name="databasesLeftOut"/> (dropped databases, #5633) limits the <c>empty</c> claim to the databases
    /// the server still has. A <paramref name="watched"/> verdict that is not an all-clear ends the <c>empty</c> sentence (#12948).
    /// </summary>
    public (string Status, string Message) ProcedureStatsEmpty(int hoursBack, int databasesLeftOut = 0, WatchVerdict? watched = null)
    {
        /* #12948: runs in one part of the range say nothing for the part nobody watched. */
        var notWatched = watched is { IsAllClear: false } ? " " + watched.Sentence : "";

        if (!HasDeltaBaseline)
        {
            /* #13750: the runs are counted up to the range's end, so a count over a pruned log does not show a new collector. */
            if (watched is { Kind: WatchKind.NotHeld } or { EndsBeforeServerAdded: true } or { StartsBeforeRunHistory: true, Sentence: not null })
            {
                return ("unavailable", $"No procedure stats are stored for this range. {watched.Sentence}");
            }

            return ("unavailable",
                "No procedure stats available. Delta-based collection requires at least two collection cycles (~30 minutes) to produce non-zero values, and the procedure_stats collector has not yet completed two successful runs for this server.");
        }

        if (SuccessfulRunsInWindow is > 0 && databasesLeftOut > 0)
        {
            /* #5633 review (finding D): the read left out databases the server no longer lists, so "recorded nothing for it" would
               deny rows the collector did record there. Say what was measured: nothing in the databases it still has. */
            return ("empty",
                string.Create(CultureInfo.InvariantCulture,
                    $"No procedure ran {McpHelpers.InTheLast($"{hoursBack}h")} in a database this server still has: the procedure_stats collector ran successfully {CountText.Plural(SuccessfulRunsInWindow ?? 0, "time")} in the window and recorded nothing for them.{notWatched}"));
        }

        if (SuccessfulRunsInWindow is > 0)
        {
            return ("empty",
                string.Create(CultureInfo.InvariantCulture,
                    $"No procedure executed {McpHelpers.InTheLast($"{hoursBack}h")} that matches this request: the procedure_stats collector ran successfully {CountText.Plural(SuccessfulRunsInWindow ?? 0, "time")} in the window and recorded nothing for it.{notWatched}"));
        }

        var last = LastSuccessUtc is { } at ? string.Create(CultureInfo.InvariantCulture, $" (its last successful run was {at:yyyy-MM-dd HH:mm:ss} UTC)") : "";
        return ("unavailable",
            $"The procedure_stats collector has no successful run {McpHelpers.InTheLast($"{hoursBack}h")}{last}, so this window was not measured. This is a collection gap, not an all-clear: check collection health.");
    }

    /// <summary>
    /// #6226: the sentence for a ranking empty over a window the collector ran in, or null when it has no successful run there
    /// (the caller keeps <c>unavailable</c>). A watermark collector logs SUCCESS with zero rows when nothing changed, so that is a
    /// measurement. <paramref name="found"/> is the noun phrase looked for, <paramref name="scope"/> a filtered database,
    /// <paramref name="storedRowsExplanation"/> the reason when runs stored rows (#9341). <paramref name="requireDeltaBaseline"/>
    /// is for a collector whose first run stores nothing.
    /// </summary>
    public string? RanFoundNothing(string collectorName, int hoursBack, string found, string? scope = null, bool requireDeltaBaseline = false,
        string? storedRowsExplanation = null, WatchVerdict? watched = null)
    {
        if (SuccessfulRunsInWindow is not > 0 || (requireDeltaBaseline && !HasDeltaBaseline))
        {
            return null;
        }

        /* #12948: runs in one part of the range say nothing for the part nobody watched. */
        var notWatched = watched is { IsAllClear: false } ? watched.Sentence : null;

        /* #9341: the runs stored rows, so the collector did find something. An empty ranking over them is a filter or a window
           placement, never "found no X to store". The caller's explanation says which one, when it knows. */
        if (RowsCollectedInWindow is > 0)
        {
            var storedAll = scope is null ? "" : " across all databases";
            /* #12948: the run log counts rows that retention has removed since, so only the rows still stored were searched. */
            var searched = notWatched is null ? "none of them" : "none of those still stored";
            return string.Create(CultureInfo.InvariantCulture,
                $"{collectorName} ran {CountText.Plural(SuccessfulRunsInWindow ?? 0, "time")} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))} and stored {CountText.Plural(RowsCollectedInWindow ?? 0, "row")}{storedAll}, but {searched} match this request. {storedRowsExplanation ?? "Check the filters, or try a wider window."}{(notWatched is null ? "" : " " + notWatched)}");
        }

        var verdict = scope is null ? $"found no {found} to store" : $"stored no {found} for {scope}";
        return string.Create(CultureInfo.InvariantCulture,
            $"{collectorName} ran {CountText.Plural(SuccessfulRunsInWindow ?? 0, "time")} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))} and {verdict}. {notWatched ?? "This is not a collection gap: collection health showing successful runs that stored no rows is consistent with it."}");
    }

    /// <summary>
    /// The sentence for a trace-flag read that came back with no flags, or null when the collector's newest run does not show
    /// it found none. <c>DBCC TRACESTATUS(-1)</c> lists only flags that are on, so a successful run that stored zero rows
    /// means no trace flag is enabled.
    /// </summary>
    public string? NoTraceFlagsEnabled()
    {
        if (!LastRunFoundNothing)
        {
            return null;
        }

        return string.Create(CultureInfo.InvariantCulture, $"No trace flags are enabled as of the trace_flags collector's latest successful run ({LastSuccessUtc:yyyy-MM-dd HH:mm:ss} UTC).");
    }

    /// <summary>
    /// #7459: the answer for a trace-flag read that came back with no flags. <c>empty</c> only when the trace_flags collector's
    /// newest successful run stored nothing (<see cref="NoTraceFlagsEnabled"/>). Otherwise <c>unavailable</c>, so
    /// <c>empty</c> always means somebody looked.
    /// </summary>
    public (string Status, string Message) TraceFlagsEmpty()
    {
        if (NoTraceFlagsEnabled() is { } none)
        {
            return ("empty", none);
        }

        return NoFindingOnRecord("trace_flags", "trace flags");
    }

    /// <summary>
    /// #7459: the answer for a running-jobs read that came back with no jobs. A successful running_jobs run means no SQL
    /// Agent job was running as of that run, so <c>empty</c> with the run's time. With no successful run, <c>unavailable</c>.
    /// </summary>
    public (string Status, string Message) RunningJobsEmpty()
    {
        if (LastSuccessUtc is { } at)
        {
            return ("empty", string.Create(CultureInfo.InvariantCulture, $"No running SQL Agent jobs found as of the running_jobs collector's latest successful run ({at:yyyy-MM-dd HH:mm:ss} UTC)."));
        }

        return NoFindingOnRecord("running_jobs", "running SQL Agent jobs");
    }

    private (string Status, string Message) NoFindingOnRecord(string collectorName, string what)
    {
        if (LastSuccessUtc is { } at)
        {
            return ("unavailable", string.Create(CultureInfo.InvariantCulture,
                $"No {what} are stored, and the {collectorName} collector's latest successful run ({at:yyyy-MM-dd HH:mm:ss} UTC) did not record finding none, so this is not a report that there are none. Check collection health."));
        }

        return ("unavailable", $"The {collectorName} collector has not completed a run yet, so there is nothing to report on {what}. This is not a report that there are none. Check collection health.");
    }
}
