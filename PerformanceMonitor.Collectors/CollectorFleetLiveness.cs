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
using System.Text.Json;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// #6074: the fleet form of <c>get_collection_health</c> (<c>server_name</c> "*" with a <c>collector_name</c>): for one
/// collector, every enabled server's newest successful run and newest failure in a window, and the servers it does not
/// apply to. Both SKUs run the one <see cref="LivenessSql"/> over their own <c>collection_log</c>, so the shape is shared.
/// </summary>
public static class CollectorFleetLiveness
{
    /// <summary>The statuses that count as a failed run: a run that RAN and could not read or finish. SKIPPED, YIELDED and WARNING are not failures.</summary>
    public const string FailureStatusSqlList = "'ERROR', 'PERMISSIONS', 'EXTENSION_MISSING', 'SESSION_MISSING', 'ABANDONED'";

    /// <summary>The longest failure text one row carries; the rest is cut and says so.</summary>
    public const int MaxMessageChars = 300;

    /// <summary>
    /// One row per server with a run of the collector in the window. $1 collector, $2 window start, $3 window end (inclusive),
    /// $4 the health window start (<see cref="BandWindowStart"/>). <paramref name="logRelation"/> is <c>collection_log</c>
    /// (Darling) or <c>v_collection_log</c> (Lite, hot plus archive).
    ///
    /// <para>Columns through <c>failure_message</c> cover $2 to $3. <c>success_runs</c> through <c>total_runs</c> (#9202) feed
    /// <see cref="CollectorHealthClassifier"/> over $4 to $3, so an old success followed by skips is not a setup state.
    /// Only a server whose band could change reads that longer window (skipping, no error with an EXTENSION_MISSING run,
    /// or neither error nor success, #9213), so the fleet scan stays on the asked window.
    /// <c>total_runs</c> shares the window of the counts it is compared with. <c>runs</c> stays the <c>hours_back</c> count.</para>
    ///
    /// <para>The <c>streak_*</c> columns (#12147) feed the stopped-producing check: runs after the newest run that was not an
    /// empty SUCCESS, the sum of their gaps up to <see cref="ObservedQuietGaps.GapFloorMinutes"/> minutes, each longer gap
    /// comma separated, and the newest run that stored rows. Runs and gaps come from the window when it holds the run that
    /// broke the streak, else the seven days, and so does the newest productive run. $2 starts no earlier than $4.
    /// No streak is read when <paramref name="countEmptySuccessStreak"/> is false
    /// (<see cref="CollectorHealthClassifier.CanProduceThenStop"/>).</para>
    /// </summary>
    public static string LivenessSql(string logRelation, bool countEmptySuccessStreak = true) => $@"
WITH w AS (
    SELECT server_id, status, error_message, collection_time, rows_collected
    FROM {logRelation}
    WHERE collector_name = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
),
agg AS (
    SELECT server_id,
           MAX(collection_time) FILTER (WHERE status = 'SUCCESS') AS last_success,
           MAX(collection_time) FILTER (WHERE status IN ({FailureStatusSqlList})) AS last_failure,
           COUNT(*) AS runs,
           COUNT(*) FILTER (WHERE status IN ({FailureStatusSqlList})) AS failures,
           COUNT(*) FILTER (WHERE status = 'SUCCESS' AND NOT {EnumeratedCollectorDriver.AbandonedByNotePredicateSql}) AS success_runs,
           COUNT(*) FILTER (WHERE status = 'ERROR') AS error_runs,
           COUNT(*) FILTER (WHERE status = 'EXTENSION_MISSING') AS extension_missing_runs,
           MAX(collection_time) AS last_run,
           MAX(collection_time) FILTER (WHERE status IS NULL OR status NOT IN ({CollectorRuntimePrecondition.NamedSkipStatusSqlList})) AS last_non_skip,
           MAX(collection_time) FILTER (WHERE rows_collected > 0) AS last_productive,
           MAX(collection_time) FILTER (WHERE NOT {EmptySuccessSql}) AS last_streak_break
    FROM w
    GROUP BY server_id
),
cand AS (
    SELECT server_id,
           {BandCandidateSql} AS reads_band
    FROM agg
    WHERE {BandCandidateSql}{(countEmptySuccessStreak ? StreakCandidateSql : "")}
),
band AS (
    SELECT l.server_id,
           COUNT(*) AS total_runs,
           COUNT(*) FILTER (WHERE l.status = 'SUCCESS' AND NOT {EnumeratedCollectorDriver.AbandonedByNotePredicateSql}) AS success_runs,
           COUNT(*) FILTER (WHERE l.status = 'ERROR') AS error_runs,
           COUNT(*) FILTER (WHERE l.status = 'EXTENSION_MISSING') AS extension_missing_runs,
           MAX(l.collection_time) AS last_run,
           MAX(l.collection_time) FILTER (WHERE l.status IS NULL OR l.status NOT IN ({CollectorRuntimePrecondition.NamedSkipStatusSqlList})) AS last_non_skip,
           MAX(l.collection_time) FILTER (WHERE l.rows_collected > 0) AS last_productive,
           MAX(l.collection_time) FILTER (WHERE NOT {EmptySuccessSql}) AS last_streak_break
    FROM {logRelation} l
    WHERE l.collector_name = $1
    AND   l.collection_time >= $4
    AND   l.collection_time <= $3
    AND   l.server_id IN (SELECT server_id FROM cand)
    GROUP BY l.server_id
),
streak AS (
    SELECT g.server_id,
           COUNT(*) AS runs,
           COALESCE(SUM(g.gap_minutes) FILTER (WHERE g.gap_minutes <= {GapFloorSql}), 0) AS short_minutes,
           string_agg(CAST(g.gap_minutes AS VARCHAR), ',') FILTER (WHERE g.gap_minutes > {GapFloorSql}) AS long_gaps
    FROM (
        SELECT r.server_id,
               CAST(EXTRACT(EPOCH FROM (r.collection_time - COALESCE(LAG(r.collection_time) OVER (PARTITION BY r.server_id ORDER BY r.collection_time), r.last_streak_break))) AS FLOAT8) / 60.0 AS gap_minutes
        FROM (
            SELECT w.server_id, w.collection_time, a.last_streak_break
            FROM w
            JOIN agg a ON a.server_id = w.server_id
            WHERE {(countEmptySuccessStreak ? "1 = 1" : "1 = 0")}
            AND   w.collection_time > a.last_streak_break
            UNION ALL
            SELECT l.server_id, l.collection_time, k.last_streak_break
            FROM {logRelation} l
            JOIN band k ON k.server_id = l.server_id
            JOIN agg a ON a.server_id = l.server_id
            WHERE {(countEmptySuccessStreak ? "1 = 1" : "1 = 0")}
            AND   l.collector_name = $1
            AND   l.collection_time >= $4
            AND   l.collection_time <= $3
            AND   a.last_streak_break IS NULL
            AND   l.collection_time > k.last_streak_break
        ) r
    ) g
    GROUP BY g.server_id
)
SELECT a.server_id,
       a.last_success,
       a.last_failure,
       a.runs,
       a.failures,
       f.status AS failure_status,
       f.error_message AS failure_message,
       COALESCE(CASE WHEN c.reads_band THEN b.success_runs END, a.success_runs) AS success_runs,
       COALESCE(CASE WHEN c.reads_band THEN b.error_runs END, a.error_runs) AS error_runs,
       COALESCE(CASE WHEN c.reads_band THEN b.extension_missing_runs END, a.extension_missing_runs) AS extension_missing_runs,
       COALESCE(CASE WHEN c.reads_band THEN b.last_run END, a.last_run) AS last_run,
       COALESCE(CASE WHEN c.reads_band THEN b.last_non_skip END, a.last_non_skip) AS last_non_skip,
       COALESCE(CASE WHEN c.reads_band THEN b.last_productive END, a.last_productive) AS last_productive,
       COALESCE(CASE WHEN c.reads_band THEN b.total_runs END, a.runs) AS total_runs,
       s.runs AS streak_runs,
       s.short_minutes AS streak_short_minutes,
       s.long_gaps AS streak_long_gaps,
       COALESCE(b.last_productive, a.last_productive) AS streak_last_productive
FROM agg a
LEFT JOIN cand c ON c.server_id = a.server_id
LEFT JOIN band b ON b.server_id = a.server_id
LEFT JOIN streak s ON s.server_id = a.server_id
LEFT JOIN LATERAL (
    SELECT x.status, x.error_message
    FROM {logRelation} x
    WHERE x.server_id = a.server_id
    AND   x.collector_name = $1
    AND   x.collection_time = a.last_failure
    AND   x.status IN ({FailureStatusSqlList})
    LIMIT 1
) f ON true
ORDER BY a.server_id";

    /// <summary>An empty SUCCESS as every health read defines it: a SUCCESS that stored nothing and is not an abandoned run by its note.</summary>
    private const string EmptySuccessSql =
        "(status = 'SUCCESS' AND COALESCE(rows_collected, 0) = 0 AND NOT " + EnumeratedCollectorDriver.AbandonedByNotePredicateSql + ")";

    /// <summary>The servers whose band inputs come from the seven days: one that is currently skipping, or has no error and an EXTENSION_MISSING run, or has neither an error nor a success.</summary>
    private const string BandCandidateSql =
        "((error_runs = 0 AND extension_missing_runs > 0) OR (error_runs = 0 AND success_runs = 0) OR last_non_skip IS NULL OR last_non_skip < last_run)";

    /// <summary>The candidate arm of the longer read for a server whose newest run is an empty SUCCESS and whose window does not hold what the streak needs:
    /// the run that broke it, or a run that stored rows. Only its newest productive run and, when the window holds no break, its streak come from the seven days.</summary>
    private const string StreakCandidateSql = @"
    OR    last_streak_break IS NULL
    OR    (last_streak_break < last_run AND last_productive IS NULL)";

    private static readonly string GapFloorSql = ObservedQuietGaps.GapFloorMinutes.ToString(CultureInfo.InvariantCulture);

    /// <summary>
    /// The streak columns of one <see cref="LivenessSql"/> row as the classifier reads them, or null when the row has no streak. The long gaps
    /// arrive as text because one statement serves PostgreSQL and DuckDB.
    /// </summary>
    public static ObservedQuietGaps? ReadEmptySuccessStreak(long? runs, double? shortGapMinutes, string? longGaps) =>
        runs is not > 0
            ? null
            : new ObservedQuietGaps(
                runs.Value,
                shortGapMinutes ?? 0,
                string.IsNullOrEmpty(longGaps)
                    ? []
                    : longGaps.Split(',').Select(g => double.Parse(g, CultureInfo.InvariantCulture)).ToList());

    /// <summary>The start of the seven-day health window the one-server read bands over, ending at <paramref name="windowEndUtc"/>: the $4 of <see cref="LivenessSql"/>.</summary>
    public static DateTime BandWindowStart(DateTime windowEndUtc) => windowEndUtc.AddMinutes(-CollectorHealthClassifier.HealthWindowMinutes);

    /// <summary>One enabled server and what the registry knows of its engine (the inputs of <see cref="CollectorEngineCapability.NotCollectedMessage"/>; the Amazon RDS kind is required, and is AwsRdsKind.None when the host does not know it, #6894 and #6893). <paramref name="FrequencyMinutes"/> (#11926) is the collector's resolved cadence on this server, a schedule override first, or null for the shipped one. <paramref name="PostgresMajorVersion"/> (0 when not probed or not PostgreSQL) and <paramref name="IsInRecovery"/> (#12033: the stored role, true on a read replica, null when no connect has reported it) let a PostgreSQL server's role and version gates answer here as they do on the one-server read. Both default to no claim, so Lite, which collects no PostgreSQL, leaves them unset.</summary>
    public sealed record ServerFacts(int ServerId, string ServerName, string? DisplayName, int EngineEdition, string? EngineKind, AwsRdsKind AwsRdsKind, int SqlMajorVersion = 0, int? FrequencyMinutes = null, int PostgresMajorVersion = 0, bool? IsInRecovery = null);

    /// <summary>One row of <see cref="LivenessSql"/>. The last six fields (#9202) feed <see cref="CollectorHealthClassifier"/> over
    /// the one-server read's seven-day window, and <paramref name="BandRuns"/> (#9213) is that window's run count, null reading as
    /// <see cref="Runs"/>. <paramref name="EmptySuccessStreak"/> (#12147) is the trailing run of empty successes
    /// (<see cref="ReadEmptySuccessStreak"/>), null when the newest run is not one. <paramref name="StreakLastProductiveUtc"/> is the
    /// newest run that stored rows in the seven days, null reading as <paramref name="LastProductiveUtc"/>.</summary>
    public sealed record RunFacts(
        int ServerId, DateTime? LastSuccessUtc, DateTime? LastFailureUtc, long Runs, long Failures, string? FailureStatus, string? FailureMessage,
        long SuccessRuns = 0, long ErrorRuns = 0, long ExtensionMissingRuns = 0,
        DateTime? LastRunUtc = null, DateTime? LastNonSkipUtc = null, DateTime? LastProductiveUtc = null, long? BandRuns = null,
        ObservedQuietGaps? EmptySuccessStreak = null, DateTime? StreakLastProductiveUtc = null);

    /// <summary>The refusal for a collector name this build does not know, or null when it is known. A typo would otherwise read as "no run on any server".</summary>
    public static string? ValidateCollector(string? collectorName)
    {
        if (string.IsNullOrWhiteSpace(collectorName))
        {
            return Refusal(
                "collector_name",
                "collector_name is required with server_name \"*\": the one collector to report on every server (for example query_store or wait_stats; get_collection_health on one server lists the names).");
        }

        return CollectorCatalog.Find(collectorName.Trim()) is null
            ? Refusal("collector_name", $"'{collectorName.Trim()}' is not a collector this build knows. The closest names are {string.Join(", ", ClosestCollectors(collectorName.Trim()))}. get_collection_health lists the names for a server.")
            : null;
    }

    /// <summary>The three catalog names nearest <paramref name="name"/>: one that holds it or is held by it first, then by edit distance.</summary>
    internal static IReadOnlyList<string> ClosestCollectors(string name)
    {
        var typed = name.ToLowerInvariant();
        return CollectorCatalog.All
            .Select(c => c.Name)
            .Distinct(StringComparer.Ordinal)
            .OrderBy(n => typed.Length >= 3 && (n.Contains(typed, StringComparison.Ordinal) || typed.Contains(n, StringComparison.Ordinal)) ? 0 : 1)
            .ThenBy(n => EditDistance(typed, n))
            .ThenBy(n => n, StringComparer.Ordinal)
            .Take(3)
            .ToList();
    }

    private static int EditDistance(string left, string right)
    {
        var row = Enumerable.Range(0, right.Length + 1).ToArray();
        for (var i = 1; i <= left.Length; i++)
        {
            var diagonal = row[0];
            row[0] = i;
            for (var j = 1; j <= right.Length; j++)
            {
                var above = row[j];
                row[j] = Math.Min(Math.Min(above, row[j - 1]) + 1, diagonal + (left[i - 1] == right[j - 1] ? 0 : 1));
                diagonal = above;
            }
        }

        return row[right.Length];
    }

    /// <summary>
    /// The answer: applicable servers (newest success and failure, or no run) and servers the collector does not apply to.
    /// <paramref name="noRunReasons"/> (#8361) gives by server id why a server with no run is not collected on this host, listed
    /// under <c>not_applicable</c> instead of <c>no_run_in_window</c>. A succeeding row with no failure carries only names and
    /// outcome (#12147) unless <paramref name="fullDetail"/> is true.
    /// </summary>
    public static string Build(
        string collectorName, int hoursBack, DateTime windowStartUtc, DateTime windowEndUtc,
        IReadOnlyList<ServerFacts> servers, IReadOnlyList<RunFacts> runs,
        IReadOnlyDictionary<int, string>? noRunReasons = null, bool fullDetail = false)
    {
        var byServer = runs.ToDictionary(r => r.ServerId);
        var applicable = new List<object>();
        var notApplicable = new List<object>();
        var ranCount = 0;
        var succeededCount = 0;
        var noRunCount = 0;
        var needsSetupCount = 0;
        var failingCount = 0;
        var noCompletedRunCount = 0;
        var stoppedProducingCount = 0;
        var compactCount = 0;

        foreach (var server in servers.OrderBy(s => s.ServerName, StringComparer.OrdinalIgnoreCase))
        {
            var gap = CollectorEngineCapability.NotCollectedMessage(server.ServerName, server.EngineEdition, server.EngineKind, collectorName, server.AwsRdsKind, sqlMajorVersion: server.SqlMajorVersion, postgresMajorVersion: server.PostgresMajorVersion, postgresIsInRecovery: server.IsInRecovery);
            if (gap is not null)
            {
                notApplicable.Add(new { server_name = server.ServerName, display_name = Name(server.DisplayName, server.ServerName), reason = gap });
                continue;
            }

            if (!byServer.TryGetValue(server.ServerId, out var run))
            {
                if (noRunReasons is not null && noRunReasons.TryGetValue(server.ServerId, out var reason))
                {
                    notApplicable.Add(new { server_name = server.ServerName, display_name = Name(server.DisplayName, server.ServerName), reason });
                    continue;
                }

                noRunCount++;
                applicable.Add(new
                {
                    server_name = server.ServerName,
                    display_name = Name(server.DisplayName, server.ServerName),
                    outcome = "no_run_in_window",
                    regressed_from_productive = false,
                    last_success_at = (string?)null,
                    last_failure_at = (string?)null,
                    runs = 0L,
                    failures = 0L,
                    last_failure_status = (string?)null,
                    last_failure_message = (string?)null,
                });
                continue;
            }

            ranCount++;
            if (run.LastSuccessUtc is not null)
            {
                succeededCount++;
            }

            /* #9202: the one-server read's band decides whether this is a setup state, so the fleet form cannot answer "is it failing" differently.
               The inputs are over that read's seven-day window (LivenessSql), not hours_back. The ladder returns EXTENSION_MISSING before any rung that
               reads a clock, so the time inputs here are only the ones SuccessCountForLadder reads. */
            var bandRuns = run.BandRuns ?? run.Runs;
            /* #11926: pg_cpu_utilization tells a stale lost extension from a fresh one by the age of its last success and its cadence. LastSuccessUtc is over hours_back, not the seven-day window, so the age comes from the newest run that was not a named skip: in the window that rule reads (successes then EXTENSION_MISSING alone) that is the newest success, over the same seven days.
               #12407: the same value is the age of the newest error or success, the one-server row's hours since the last non-skip run, so both forms read an error inside the cutoff as failing. */
            var hoursSinceLastNonSkip = run.LastNonSkipUtc is { } lastNonSkip ? (windowEndUtc - lastNonSkip).TotalHours : 999;
            /* The cadence is the server's resolved one (a per-server or fleet schedule override first), the value the one-server rows
               pass, so the stale cutoff is the same on both forms. A caller that does not resolve it leaves FrequencyMinutes null and gets the shipped cadence. */
            var frequencyMinutes = server.FrequencyMinutes
                ?? (CollectorScheduleDefaults.All.TryGetValue(collectorName, out var schedule)
                    ? CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(schedule.FrequencyMinutes)
                    : 0);
            var needsSetup = CollectorHealthClassifier.Classify(
                bandRuns,
                CollectorHealthClassifier.SuccessCountForLadder(
                    bandRuns, run.SuccessRuns, run.ExtensionMissingRuns, run.LastRunUtc, run.LastNonSkipUtc, run.LastProductiveUtc,
                    collectorName, hoursSinceLastNonSkip, frequencyMinutes, run.ErrorRuns, hoursSinceLastNonSkip),
                CollectorHealthClassifier.ErrorCountForLadder(
                    bandRuns, run.SuccessRuns, run.ErrorRuns, run.ExtensionMissingRuns, run.LastRunUtc, run.LastNonSkipUtc,
                    collectorName, hoursSinceLastNonSkip, frequencyMinutes),
                0, run.ExtensionMissingRuns, 0, 0, 0, 0, null, 0) == CollectorHealthClassifier.ExtensionMissing;

            /* The outcome is the newer of the two: a failure after the last success is the collector's current state; a success after the last failure means it recovered.
               A setup state (#9202) is neither: it has a remedy, and it reads the same as the one-server band and the fleet overview. */
            var outcome = needsSetup ? "needs_setup"
                : run.LastSuccessUtc is null && run.Failures == 0 ? "no_completed_run"
                : run.LastSuccessUtc is null ? "failing"
                : run.LastFailureUtc is { } failure && failure > run.LastSuccessUtc ? "failing_since_last_success"
                : "succeeding";

            /* #12147: the one-server read's second regression class. The collector stored rows earlier in the seven days and its newest runs
               are successes that stored nothing, past the bar that read applies. Its newest run is a success, so without this it reads succeeding. */
            var emptyRuns = run.EmptySuccessStreak?.Runs ?? 0;
            var lastProductive = run.StreakLastProductiveUtc ?? run.LastProductiveUtc;
            var stoppedProducing = CollectorHealthClassifier.ProducedThenStopped(
                collectorName, emptyRuns, lastProductive, windowEndUtc, frequencyMinutes, run.EmptySuccessStreak?.Minutes(frequencyMinutes));
            if (stoppedProducing && outcome == "succeeding")
            {
                outcome = "stopped_producing";
            }

            if (needsSetup)
            {
                needsSetupCount++;
            }
            else if (outcome == "stopped_producing")
            {
                stoppedProducingCount++;
            }
            else if (outcome == "no_completed_run")
            {
                noCompletedRunCount++;
            }
            else if (outcome != "succeeding")
            {
                failingCount++;
            }

            /* #9202: the one-server read's regressed_from_productive, either class: rows were stored earlier in the seven days and every run since
               is a named skip, or (#12147) every run since is a success that stored nothing. */
            var regressed = stoppedProducing
                || CollectorHealthClassifier.RegressedFromProductive(run.LastRunUtc, run.LastNonSkipUtc, run.LastProductiveUtc);
            /* The compact row keeps last_success_at: a collector that stopped running reads succeeding, and that instant is how its age shows. */
            if (!fullDetail && outcome == "succeeding" && !regressed && run.Failures == 0)
            {
                compactCount++;
                applicable.Add(new
                {
                    server_name = server.ServerName,
                    display_name = Name(server.DisplayName, server.ServerName),
                    outcome,
                    last_success_at = Stamp(run.LastSuccessUtc),
                });
                continue;
            }

            applicable.Add(new
            {
                server_name = server.ServerName,
                display_name = Name(server.DisplayName, server.ServerName),
                outcome,
                regressed_from_productive = regressed,
                last_success_at = Stamp(run.LastSuccessUtc),
                last_failure_at = Stamp(run.LastFailureUtc),
                runs = run.Runs,
                failures = run.Failures,
                last_failure_status = run.FailureStatus,
                last_failure_message = Cut(run.FailureMessage),
                /* #12147: what a stopped_producing row is judged on; null on every other row. */
                last_productive_at = stoppedProducing ? Stamp(lastProductive) : null,
                empty_success_runs_since = stoppedProducing ? emptyRuns : (long?)null,
            });
        }

        /* #9202: the reply is held to the response budget, whole rows only. The applicable rows come first and the not-applicable rows after
           them, so a cut leaves off the end of the second list before the first. The counts at the top are over every server, cut or not. */
        var rowTotal = applicable.Count + notApplicable.Count;
        string Reply(int kept)
        {
            var keptApplicable = Math.Min(kept, applicable.Count);
            var cut = kept < rowTotal;
            return JsonSerializer.Serialize(new
            {
                scope = "fleet",
                collector_name = collectorName,
                hours_back = hoursBack,
                window_start = Stamp(windowStartUtc),
                window_end = Stamp(windowEndUtc),
                servers_with_a_run = ranCount,
                servers_with_a_success = succeededCount,
                servers_with_no_run = noRunCount,
                servers_needing_setup = needsSetupCount,
                servers_failing = failingCount,
                servers_with_no_completed_run = noCompletedRunCount,
                servers_stopped_producing = stoppedProducingCount,
                servers_not_applicable = notApplicable.Count,
                servers_compacted = compactCount,
                note = Note,
                budget_truncated = cut,
                budget_note = cut
                    ? McpResponseBudget.PageCutNote(rowTotal, kept, "applicable servers first, each group in server-name order", "server rows",
                        "The counts at the top cover every server. Call get_collection_health with one server_name for a server whose row was left out.")
                    : null,
                servers = applicable.Take(keptApplicable),
                not_applicable = notApplicable.Take(Math.Max(0, kept - applicable.Count)),
            }, s_json);
        }

        return McpResponseBudget.FitPrefix(rowTotal, Reply).Json;
    }

    private const string Note =
        "One row per enabled server. outcome: succeeding = the newest run in the window succeeded or no failure came after it; "
        + "failing_since_last_success = a failure is newer than the last success; failing = a failure and no success in the window; "
        + "no_completed_run = the collector ran in the window and no run succeeded or failed (every run yielded to a lock timeout, was skipped or was cancelled), so it stored nothing to judge: it is not a fault by itself, and last_success_at is null because the window holds no success; "
        + "needs_setup = the one-server collection health band is EXTENSION_MISSING, which that read decides over the last seven days whatever hours_back is: the window holds an EXTENSION_MISSING run and no success or error, whatever other statuses it holds, or it holds only successes and EXTENSION_MISSING runs, no run stored a row (a pg_cpu_utilization success may have, once its newest success is older than the stale cutoff) and the newest run is an EXTENSION_MISSING one, or for a Performance Insights collector (pg_cpu_utilization, pg_wait_insights) the window holds an error, every run in it is a success, an error or EXTENSION_MISSING, the newest error or success is older than the server's stale cutoff, and every run after it found the extension absent: old errors are forgiven once the collector reports the extension missing (a setup state with a remedy, not a fault); "
        + "stopped_producing = the collector stored rows earlier in the last seven days, whatever hours_back is, and its newest runs are successes that stored nothing, past the bar the one-server read applies (three runs, and for a collector whose source is quiet on an idle server a longer quiet): last_productive_at and empty_success_runs_since say since when and for how many runs; "
        + "no_run_in_window = the collector did not run on this server in the window (a stopped service, a gate that is off, or a collector on a longer cadence than the window). "
        + "regressed_from_productive is the one-server read's flag, true for a stopped_producing row and when the collector stored rows earlier in the last seven days, whatever hours_back is, and every run since is a named skip such as EXTENSION_MISSING: that is a regression, not rest, and it reads failing_since_last_success, or failing or no_completed_run when its last success is older than hours_back. "
        + "servers_needing_setup, servers_stopped_producing and servers_with_no_completed_run count those rows apart from servers_failing, which counts failing and failing_since_last_success. "
        + "A succeeding row with no failure in the window carries only server_name, display_name, outcome and last_success_at (servers_compacted counts them); full_detail=true returns every field on every row. "
        + "last_failure_* and failures count every ERROR, PERMISSIONS, EXTENSION_MISSING, SESSION_MISSING or ABANDONED run, so a needs_setup row still shows its EXTENSION_MISSING runs there; SKIPPED, YIELDED and WARNING are not failures. "
        + "not_applicable lists the servers where this collector does not run: an engine that never runs it, or a PostgreSQL read replica for a collector that runs on the writer only.";

    private static readonly JsonSerializerOptions s_json = new() { WriteIndented = false };

    /// <summary>The <c>invalid</c> envelope <c>McpHelpers.Refusal</c> writes (that helper is internal to the Common assembly): status, message, hints.parameter.</summary>
    private static string Refusal(string parameter, string sentence) =>
        JsonSerializer.Serialize(new { status = "invalid", message = sentence, hints = new { parameter } }, s_json);

    private static string? Name(string? displayName, string serverName) =>
        string.IsNullOrWhiteSpace(displayName) || string.Equals(displayName, serverName, StringComparison.Ordinal) ? null : displayName;

    private static string? Stamp(DateTime? utc) =>
        utc is { } value ? DateTime.SpecifyKind(value, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture) : null;

    private static string? Cut(string? text) =>
        text is null ? null : text.Length <= MaxMessageChars ? text : text[..MaxMessageChars] + "... (cut at " + MaxMessageChars + " characters)";
}
