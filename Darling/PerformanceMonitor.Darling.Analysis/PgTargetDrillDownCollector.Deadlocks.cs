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
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetDrillDownCollector
{
    /// <summary>The drill-down section a deadlock-rooted finding carries: one object, never a bare list.</summary>
    internal const string DeadlockExemplarsSection = "pg_deadlock_exemplars";

    /// <summary>
    /// How many shapes the drill-down carries, most recurrent first. The measured population (§B7 of the #3691
    /// calibration: 50 clusters, 14 days) never had more than four reports on one server, so three is enough.
    /// <c>distinct_shapes</c> says how many were not shown and <c>get_pg_deadlocks</c> has the rest.
    /// </summary>
    internal const int DeadlockExemplarCap = 3;

    /// <summary>
    /// The line bound on a carried graph. A deadlock DETAIL block is two lines per participant, so 24 lines holds a
    /// twelve-way cycle whole, and every measured graph was two-participant. Past the bound the graph is cut at a line
    /// boundary and <c>graph_text_truncated</c> says so.
    /// </summary>
    internal const int GraphTextLineCap = 24;

    /// <summary>
    /// The character bound on a carried graph, applied before the line bound. Twice <see cref="StatementTextCap"/>
    /// because a two-participant graph carries two statements. Applied in memory after the graph is normalized (#4005),
    /// because a cut before it can land inside a literal and withhold the query it cut. The read's own bound is
    /// <c>PgDeadlockLogParser.NormalizeReadCap</c>.
    /// </summary>
    internal const int GraphTextCharCap = 2 * StatementTextCap;

    /// <summary>
    /// The prose fingerprint of a victim statement: whitespace collapsed, the first <see cref="VictimFingerprintCap"/>
    /// characters, an ellipsis when cut. Not a hash, because a hash says nothing about the access pattern the exemplar
    /// exists to show. The bounded full text rides beside it.
    /// </summary>
    internal const int VictimFingerprintCap = 120;

    /// <summary>What the frozen prose names in place of a victim fingerprint the normalized graph withholds, when a
    /// stored finding's exemplars are brought to #4005's rules (<see cref="NormalizeStoredDeadlockExemplars"/>).</summary>
    internal const string VictimWithheld = "(withheld)";

    /// <summary>
    /// The anomaly's spelling of the counter delta. <c>PgTargetAnomalyDetector.DetectDeadlockRateAnomalies</c> stamps
    /// the same literal every anomaly detector and <c>PgTargetAdvice.Anomaly</c>'s reader use.
    /// </summary>
    internal const string AnomalyCurrentCountKey = "current_count";

    /// <summary>
    /// The window's deadlock reports grouped into shapes, ranked by recurrence. <c>$1</c> server_id, <c>$2</c>/<c>$3</c>
    /// window (naive UTC), <c>$4</c> shape cap. Text comes back whole (#5320): caps are applied after normalizing.
    /// <para><c>deadlock_hash</c> covers timestamp and pids, so it identifies a report, not a shape. Transaction numbers
    /// and tuple positions are new each time a deadlock repeats, so the shape key leaves them out (#14455).
    /// <c>count(*)</c> also counts <c>pg_read_file</c> tail re-reads.</para>
    /// <para>Windowed on <c>COALESCE(occurred_at, collection_time)</c>, as the rate fact and grid are. <c>$5</c>
    /// (<see cref="PerformanceMonitor.Darling.Storage.EventWindowFloor"/>) bounds <c>collection_time</c> below only, so a
    /// late report still counts.</para>
    /// <para>The repeated rows of a report become one before the shape key is built, and a graph is read only for the shapes
    /// that are listed: a long run of one deadlock would else sort and hold every stored graph (#14467).</para>
    /// <para>Each shape's exemplar is its latest report, with the hash or <c>PgDeadlockLogParser.ReportIdentity</c> <c>get_pg_deadlock_detail</c> needs
    /// (#4005, <c>latest_hash_is_raw</c>). <c>OVER ()</c> puts the window totals on every row of the capped result.</para>
    /// </summary>
    public const string PgTargetDeadlockExemplarsSql = @"
WITH reports AS (
    SELECT
        participant_count,
        lock_modes,
        resources,
        victim_statement,
        deadlock_hash,
        count(*)               AS rows_captured,
        MIN(occurred_at)       AS first_seen,
        MAX(occurred_at)       AS last_seen,
        MAX(collection_time)   AS last_collected
    FROM pg_deadlocks
    WHERE server_id = $1
    AND   COALESCE(occurred_at, collection_time) >= $2
    AND   COALESCE(occurred_at, collection_time) <= $3
    AND   collection_time >= $5
    GROUP BY participant_count, lock_modes, resources, victim_statement, deadlock_hash
),
keyed AS (
    SELECT
        participant_count,
        lock_modes,
        regexp_replace(
            regexp_replace(
                regexp_replace(resources, 'tuple \([0-9]+,[0-9]+\) of', 'tuple of', 'g'),
                'transaction -?[0-9]+(/[0-9]+)?', 'transaction', 'g'),
            '(?<!virtual )transaction(, transaction)+', 'transactions', 'g') AS resources,
        regexp_replace(victim_statement, '\s+', ' ', 'g')                   AS victim_key,
        deadlock_hash,
        rows_captured,
        first_seen,
        last_seen,
        last_collected
    FROM reports
),
shapes AS (
    SELECT
        participant_count,
        lock_modes,
        resources,
        CAST(SUM(rows_captured) AS integer)              AS rows_captured,
        CAST(count(DISTINCT deadlock_hash) AS integer)   AS reports,
        MIN(first_seen)                                  AS first_seen,
        MAX(last_seen)                                   AS last_seen,
        (array_agg(deadlock_hash  ORDER BY last_seen DESC NULLS LAST, last_collected DESC))[1] AS latest_hash,
        (array_agg(last_collected ORDER BY last_seen DESC NULLS LAST, last_collected DESC))[1] AS latest_collected
    FROM keyed
    GROUP BY participant_count, lock_modes, resources, victim_key
),
listed AS (
    SELECT
        shapes.*,
        CAST(count(*) OVER () AS integer)                AS distinct_shapes,
        CAST(SUM(reports) OVER () AS integer)            AS total_reports
    FROM shapes
    ORDER BY reports DESC, last_seen DESC NULLS LAST, participant_count DESC
    LIMIT $4
)
SELECT
    participant_count,
    lock_modes,
    resources,
    rows_captured,
    reports,
    first_seen,
    last_seen,
    latest_hash,
    latest_victim_pid,
    latest_victim_statement                              AS victim_statement,
    length(latest_victim_statement)                      AS victim_statement_length,
    latest_graph_text                                    AS graph_text,
    length(latest_graph_text)                            AS graph_text_length,
    distinct_shapes,
    total_reports,
    latest_occurred_at,
    /* Whether the latest report's hash is over its raw graph (#4005), tested on the whole graph before the
       cut: PgDeadlockLogParser.RawGraphHashSql, spelled out because this is a constant; a test holds the two
       equal. */
    (upper(left(encode(sha256(convert_to(latest_graph_text, 'UTF8')), 'hex'), 32)) = latest_hash) AS latest_hash_is_raw
FROM listed
LEFT JOIN LATERAL (
    SELECT
        d.victim_pid         AS latest_victim_pid,
        d.victim_statement   AS latest_victim_statement,
        d.graph_text         AS latest_graph_text,
        d.occurred_at        AS latest_occurred_at
    FROM pg_deadlocks AS d
    WHERE d.server_id = $1
    AND   d.deadlock_hash = listed.latest_hash
    AND   d.collection_time = listed.latest_collected
    AND   d.occurred_at IS NOT DISTINCT FROM listed.last_seen
    LIMIT 1
) AS latest ON true
ORDER BY reports DESC, last_seen DESC NULLS LAST, participant_count DESC";

    /// <summary>
    /// The deadlock exemplar drill-down (#3691) for a finding rooted on <see cref="PgTargetFactKeys.DeadlockRate"/> or
    /// <see cref="PgTargetFactKeys.AnomalyDeadlockRate"/>. The counter comes from the root fact's metadata
    /// (<see cref="AnalysisFinding.RootFactMetadata"/>), never recomputed. <c>log_captured_source</c> says where
    /// <c>log_captured</c> came from.
    /// <para>The anomaly root is included because a rare deadlock usually fires only the first-occurrence anomaly.</para>
    /// <para>An empty capture is a sentence, never an empty array: the counter is complete and the log tail lossy.
    /// Setting values are not named, since this pass does not read them (<c>get_pg_server_config</c> does).</para>
    /// <para>The advice is re-frozen here because <see cref="FactAdvice.PopulateStoryText"/> runs before any
    /// drill-down. An empty or legacy <c>StoryText</c> is left as it was.</para>
    /// </summary>
    private async partial Task CollectDeadlockExemplarsAsync(AnalysisFinding finding, AnalysisContext context)
    {
        var exemplars = new List<PgTargetDeadlockExemplar>(DeadlockExemplarCap);
        int distinctShapes = 0, totalReports = 0;

        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisDrillDown, context.CancellationToken);
        using var cmd = new NpgsqlCommand(PgTargetDeadlockExemplarsSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        cmd.Parameters.AddWithValue(DeadlockExemplarCap);
        /* #5320: the read returns the whole statement and graph; normalizing withholds one past what the lexer
           reads, then the statement filter judges the whole normalized text, and the caps are applied after both. */
        cmd.Parameters.AddWithValue(PerformanceMonitor.Darling.Storage.EventWindowFloor.For(context.TimeRangeStart));

        using (var reader = await cmd.ExecuteReaderAsync(context.CancellationToken))
        {
            while (await reader.ReadAsync(context.CancellationToken))
            {
                distinctShapes = reader.IsDBNull(13) ? 0 : Convert.ToInt32(reader.GetValue(13));
                totalReports = reader.IsDBNull(14) ? 0 : Convert.ToInt32(reader.GetValue(14));

                /* Normalized, then cut to the caps (#4005), as DarlingPgDeadlockReader normalizes every read (a row stored
                   before #4005 holds its SQL raw). In that order because a cut first can land inside a literal and the lexer
                   then withholds the whole statement. The flags say whether the caps cut what the reader is shown. */
                var latestPid = reader.IsDBNull(8) ? (int?)null : Convert.ToInt32(reader.GetValue(8));
                var latestHash = reader.IsDBNull(7) ? null : reader.GetString(7);
                var graphMasked = PgDeadlockLogParser.NormalizeGraph(reader.IsDBNull(11) ? null : reader.GetString(11));
                /* The victim shown is the normalized graph's own (PgDeadlockLogParser.VictimStatementOf), whatever
                   state the row's hash is in and whichever build stored it: the stored statement normalized alone can
                   keep a value the graph withholds, and a row an earlier build's pass rewrote holds it so. Only a row
                   with no stored graph falls back to its statement. Both go through the statement filter last. */
                var victimNormalized = SensitiveStatements.Text(graphMasked is not null
                    ? PgDeadlockLogParser.VictimStatementOf(graphMasked.TrimEnd('\n'), latestPid)
                    : PgDeadlockLogParser.NormalizeStatement(reader.IsDBNull(9) ? null : reader.GetString(9)));
                var victimStatement = victimNormalized is { Length: > StatementTextCap } ? victimNormalized[..StatementTextCap] : victimNormalized;
                var graphNormalized = SensitiveStatements.Text(graphMasked);
                var graphCharCut = graphNormalized is { Length: > GraphTextCharCap };
                var (boundedGraph, graphLines, graphTruncated) = BoundGraphText(
                    graphCharCut ? graphNormalized![..GraphTextCharCap] : graphNormalized, readCut: graphCharCut);

                exemplars.Add(new PgTargetDeadlockExemplar(
                    Rank: exemplars.Count + 1,
                    ParticipantCount: reader.IsDBNull(0) ? null : Convert.ToInt32(reader.GetValue(0)),
                    LockModes: reader.IsDBNull(1) ? null : reader.GetString(1),
                    Resources: reader.IsDBNull(2) ? null : reader.GetString(2),
                    Reports: reader.IsDBNull(4) ? 0 : Convert.ToInt32(reader.GetValue(4)),
                    RowsCaptured: reader.IsDBNull(3) ? 0 : Convert.ToInt32(reader.GetValue(3)),
                    FirstSeen: reader.IsDBNull(5) ? null : reader.GetDateTime(5),
                    LastSeen: reader.IsDBNull(6) ? null : reader.GetDateTime(6),
                    /* Never a hash over a raw graph (#4005, #4004): the identity get_pg_deadlock_detail takes. */
                    DeadlockHash: latestHash is null
                        ? null
                        : DarlingPgDeadlockReader.IdentityOf(
                            latestHash,
                            !reader.IsDBNull(16) && reader.GetBoolean(16),
                            reader.IsDBNull(15) ? default : reader.GetDateTime(15),
                            latestPid ?? 0),
                    VictimPid: latestPid,
                    VictimStatement: victimStatement,
                    VictimStatementMayBeTruncated: victimNormalized is not null && victimNormalized.Length > victimStatement!.Length,
                    VictimStatementFingerprint: Fingerprint(victimStatement),
                    GraphText: boundedGraph,
                    GraphTextLinesTotal: graphLines,
                    GraphTextTruncated: graphTruncated));
            }
        }

        /* The counter, reused. The rate fact and the anomaly spell the delta differently; both are the same
           reset-aware difference over the same observed window. */
        var metadata = finding.RootFactMetadata;
        double? engineCounted = null;
        if (metadata is not null)
        {
            if (metadata.TryGetValue(PgTargetScorer.DeadlockCounterCountKey, out var counter)) engineCounted = counter;
            else if (metadata.TryGetValue(AnomalyCurrentCountKey, out var current)) engineCounted = current;
        }

        var factStampedCapture = metadata is not null && metadata.TryGetValue(PgTargetScorer.DeadlockExemplarCountKey, out var stamped) ? (int?)(int)stamped : null;
        var summary = new PgTargetDeadlockExemplarSummary(
            EngineCounted: engineCounted is { } c ? (int)Math.Round(c) : null,
            LogCaptured: factStampedCapture ?? totalReports,
            LogCapturedSource: factStampedCapture is not null
                ? $"{PgTargetFactKeys.DeadlockRate}.{PgTargetScorer.DeadlockExemplarCountKey}"
                : "drill-down read of pg_deadlocks",
            ReportsCaptured: totalReports,
            DistinctShapes: distinctShapes,
            Exemplars: exemplars);

        finding.DrillDown![DeadlockExemplarsSection] = new
        {
            engine_counted = summary.EngineCounted,
            log_captured = summary.LogCaptured,
            log_captured_source = summary.LogCapturedSource,
            reports_captured = summary.ReportsCaptured,
            distinct_shapes = summary.DistinctShapes,
            exemplars_shown = exemplars.Count,
            exemplars = exemplars.Select(e => new
            {
                rank = e.Rank,
                participant_count = e.ParticipantCount,
                lock_modes = e.LockModes,
                resources = e.Resources,
                reports = e.Reports,
                rows_captured = e.RowsCaptured,
                first_seen = e.FirstSeen?.ToString("o", CultureInfo.InvariantCulture),
                last_seen = e.LastSeen?.ToString("o", CultureInfo.InvariantCulture),
                /* The LATEST report of this shape — what get_pg_deadlock_detail takes. */
                deadlock_hash = e.DeadlockHash,
                victim_pid = e.VictimPid,
                victim_statement_fingerprint = e.VictimStatementFingerprint,
                /* Null when the server could not recover the victim's text — never "". */
                victim_statement = e.VictimStatement,
                victim_statement_may_be_truncated = e.VictimStatementMayBeTruncated,
                graph_text = e.GraphText,
                graph_text_lines_total = e.GraphTextLinesTotal,
                graph_text_truncated = e.GraphTextTruncated,
            }).ToList(),
            shape_note = "A shape is (participant_count, lock_modes, resources without transaction numbers and tuple positions, victim statement); deadlock_hash identifies one REPORT (pids included), so recurrence is reports per shape, not distinct hashes.",
            /* #4005: what tells a stored finding from one written before its SQL was normalized, which
               NormalizeStoredDeadlockExemplars rewrites on the way out. A statement this build cut to its cap
               can end inside a `'?'`, and read again it would be withheld, so this one is left as written. */
            sql_normalized = true,
            text_rules_version = DeadlockTextRulesVersion,
            note = PgTargetAdvice.DeadlockExemplarSentence(summary),
        };

        /* Re-freeze the card's prose with the exemplar sentence — see the summary. */
        var frozen = FactAdvice.TryReadStoryText(finding.StoryText);
        if (frozen is not null)
            finding.StoryText = FactAdvice.SerializeForStoryText(PgTargetAdvice.WithDeadlockExemplars(frozen, summary));
    }

    /// <summary>
    /// The graph, cut at <see cref="GraphTextLineCap"/> lines; the total line count and whether either bound
    /// (the read's characters, which <paramref name="readCut"/> says, this method's lines) cut it. Tab
    /// indenting was stripped at capture; line ends are normalised here because the two log transports differ.
    /// </summary>
    internal static (string? Text, int Lines, bool Truncated) BoundGraphText(string? graphText, bool readCut)
    {
        if (string.IsNullOrEmpty(graphText))
            return (graphText, 0, false);

        var charTruncated = readCut;
        var lines = graphText.Replace("\r\n", "\n", StringComparison.Ordinal).Split('\n');
        if (lines.Length <= GraphTextLineCap)
            return (string.Join('\n', lines), lines.Length, charTruncated);

        return (string.Join('\n', lines.Take(GraphTextLineCap)), lines.Length, true);
    }

    /// <summary>The version of the rules a deadlock exemplar section's text is held to: the victim statement is the
    /// normalized graph's own, whole (<see cref="PgDeadlockLogParser.VictimStatementOf"/>). A section this build writes, or
    /// the repair pass rewrites, carries it as <see cref="DeadlockTextRulesVersionKey"/> and is not repaired again, because
    /// its graph is the bounded one and deriving the statement again would withhold the statement of an exemplar whose
    /// graph was cut. <c>PgDeadlockRemask.RulesVersion</c> is this number.</summary>
    public const int DeadlockTextRulesVersion = 2;

    /// <summary>The key of <see cref="DeadlockTextRulesVersion"/> in a deadlock exemplar section; its alert field reads
    /// <c>Text Rules Version</c>.</summary>
    public const string DeadlockTextRulesVersionKey = "text_rules_version";

    /// <summary>
    /// Brings a stored finding's deadlock exemplars to #4005's rules on the way out, since a stored finding can hold
    /// literal values. Each statement and graph is normalized again, and every <c>deadlock_hash</c> (possibly
    /// over a raw graph) is replaced by <see cref="PgDeadlockLogParser.ReportIdentity"/>. Idempotent: a section
    /// stamped <c>sql_normalized</c> is skipped.
    /// <para><paramref name="restamped"/> reads a <c>sql_normalized</c> section anyway (its stamp may cover statements
    /// only), unless <see cref="DeadlockTextRulesVersionKey"/> is at this version.</para>
    /// <para>Returns whether it rewrote the section. <paramref name="markNormalized"/> stamps <c>sql_normalized</c> for
    /// the write-back pass (#4012).</para>
    /// </summary>
    internal static bool NormalizeStoredDeadlockExemplars(AnalysisFinding finding, bool markNormalized = false, bool restamped = false)
    {
        if (finding.DrillDown is null
            || !finding.DrillDown.TryGetValue(DeadlockExemplarsSection, out var section)
            || section is not JsonElement { ValueKind: JsonValueKind.Object } element
            || JsonNode.Parse(element.GetRawText()) is not JsonObject node
            || node["exemplars"] is not JsonArray exemplars
            || (node[DeadlockTextRulesVersionKey] is JsonValue version && version.TryGetValue<int>(out var written) && written >= DeadlockTextRulesVersion)
            || (!restamped && node["sql_normalized"] is JsonValue marker && marker.TryGetValue<bool>(out var normalized) && normalized))
            return false;

        var fingerprints = new List<(string Stored, string Normalized)>();
        foreach (var exemplar in exemplars.OfType<JsonObject>())
        {
            /* The victim statement is the normalized graph's own (PgDeadlockLogParser.VictimStatementOf), as every
               read shows a stored report's: the stored statement normalized alone can keep a value the graph
               withholds. The graph is the bounded one the finding kept, so a statement past its bound is withheld
               with it, and the prose then names no victim. */
            var graph = PgDeadlockLogParser.NormalizeGraph(StringOf(exemplar["graph_text"]));
            var statement = PgDeadlockLogParser.VictimStatementOf(
                graph?.TrimEnd('\n'),
                exemplar["victim_pid"] is JsonValue pidValue && pidValue.TryGetValue<int>(out var exemplarPid) ? exemplarPid : null);
            var storedFingerprint = StringOf(exemplar["victim_statement_fingerprint"]);
            var fingerprint = Fingerprint(statement);
            exemplar["victim_statement"] = statement;
            exemplar["victim_statement_fingerprint"] = fingerprint;
            exemplar["graph_text"] = graph;
            if (storedFingerprint is not null && storedFingerprint != fingerprint)
                fingerprints.Add(($"`{storedFingerprint}`", fingerprint is null ? VictimWithheld : $"`{fingerprint}`"));

            var identity = StringOf(exemplar["deadlock_hash"]);
            if (identity is not null && !PgDeadlockLogParser.TryParseReportIdentity(identity, out _, out _))
            {
                exemplar["deadlock_hash"] =
                    DateTime.TryParse(StringOf(exemplar["last_seen"]), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var lastSeen)
                    && exemplar["victim_pid"] is JsonValue pid && pid.TryGetValue<int>(out var victimPid)
                        ? PgDeadlockLogParser.ReportIdentity(lastSeen, victimPid)
                        : null;
            }
        }

        if (StringOf(node["note"]) is { } note)
            node["note"] = Replace(note, fingerprints);

        if (markNormalized)
        {
            node["sql_normalized"] = true;
            node[DeadlockTextRulesVersionKey] = DeadlockTextRulesVersion;
        }

        finding.DrillDown[DeadlockExemplarsSection] = JsonSerializer.SerializeToElement(node);

        if (fingerprints.Count > 0 && FactAdvice.TryReadStoryText(finding.StoryText) is { } advice)
        {
            finding.StoryText = FactAdvice.SerializeForStoryText(advice with
            {
                Headline = Replace(advice.Headline, fingerprints),
                Investigation = Replace(advice.Investigation, fingerprints),
                Remediation = Replace(advice.Remediation, fingerprints),
            });
        }

        return true;

        static string? StringOf(JsonNode? value) =>
            value is JsonValue text && text.TryGetValue<string>(out var s) ? s : null;

        static string Replace(string text, List<(string Stored, string Normalized)> pairs)
        {
            foreach (var (stored, normalized) in pairs)
                text = text.Replace(stored, normalized, StringComparison.Ordinal);
            return text;
        }
    }

    private static readonly Regex s_whitespaceRun = new(@"\s+", RegexOptions.Compiled);

    /// <summary>Whitespace collapsed, bounded to <see cref="VictimFingerprintCap"/>, an ellipsis when cut; null for no statement.</summary>
    internal static string? Fingerprint(string? statement)
    {
        if (string.IsNullOrWhiteSpace(statement))
            return null;

        var collapsed = s_whitespaceRun.Replace(statement, " ").Trim();
        return collapsed.Length <= VictimFingerprintCap
            ? collapsed
            : string.Concat(collapsed.AsSpan(0, VictimFingerprintCap).TrimEnd(), "…");
    }
}
