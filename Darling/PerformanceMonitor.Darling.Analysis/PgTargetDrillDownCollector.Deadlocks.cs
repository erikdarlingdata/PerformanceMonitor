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
    /// The captured deadlock reports in the window, grouped into shapes and ranked by recurrence. <c>$1</c> server_id,
    /// <c>$2</c>/<c>$3</c> window (naive UTC), <c>$4</c> the shape cap. The statement and graph come back whole (#5320):
    /// normalizing withholds one longer than the lexer reads (<c>PgDeadlockLogParser.NormalizeReadCap</c>), the statement
    /// filter judges the whole normalized text, and the drill-down's caps are applied last.
    ///
    /// <para>A shape is <c>(participant_count, lock_modes, resources)</c>, not <c>deadlock_hash</c>. The hash is
    /// <c>PgDeadlockLogParser.IdentityOf</c>, SHA-256 over the timestamp and the DETAIL block with pids, and exists so
    /// the same report re-read from an overlapping log tail is stored once. Two deadlocks of the same statements on the
    /// same tables carry different pids and hashes, so counting distinct hashes counts reports and would call a shape
    /// that fired forty times "forty one-offs". <c>lock_modes</c> and <c>resources</c> are the parser's sorted,
    /// de-duplicated edge labels with no pid. <c>count(DISTINCT deadlock_hash)</c> per shape is the recurrence and
    /// <c>count(*)</c> is how many rows the tail re-read left, which differ only on the <c>pg_read_file</c> route.</para>
    ///
    /// <para>Windowed on <c>COALESCE(occurred_at, collection_time)</c>, the expression the rate fact's
    /// <c>exemplar_count</c> and <c>DarlingPgDeadlockReader</c> use, so <c>log_captured</c> agrees with the card and the
    /// grid. <c>occurred_at</c> is nullable, hence the fallback. <c>$5</c> is the
    /// <see cref="PerformanceMonitor.Darling.Storage.EventWindowFloor"/> for <c>$2</c>, bound last. It bounds
    /// <c>collection_time</c> from below only, so a report collected late still counts.</para>
    ///
    /// <para>The exemplar of each shape is its latest report (<c>array_agg(… ORDER BY occurred_at DESC NULLS LAST)</c>,
    /// first element), with the identity <c>get_pg_deadlock_detail</c> needs: the hash, or the
    /// <c>PgDeadlockLogParser.ReportIdentity</c> of a report whose hash is over its raw graph (#4005), told apart by
    /// <c>latest_hash_is_raw</c>. The statement and graph are normalized in memory and cut to their caps, which the
    /// flags report, and the stored lengths ride beside them. <c>count(*) OVER ()</c> and the two <c>SUM(…) OVER ()</c>
    /// put the window totals on every row of the capped result, so the shape count is known when only <c>$4</c> shapes
    /// return.</para>
    /// </summary>
    public const string PgTargetDeadlockExemplarsSql = @"
WITH shapes AS (
    SELECT
        participant_count,
        lock_modes,
        resources,
        CAST(count(*) AS integer)                        AS rows_captured,
        CAST(count(DISTINCT deadlock_hash) AS integer)   AS reports,
        MIN(occurred_at)                                 AS first_seen,
        MAX(occurred_at)                                 AS last_seen,
        (array_agg(deadlock_hash     ORDER BY occurred_at DESC NULLS LAST, collection_time DESC))[1] AS latest_hash,
        (array_agg(victim_pid        ORDER BY occurred_at DESC NULLS LAST, collection_time DESC))[1] AS latest_victim_pid,
        (array_agg(victim_statement  ORDER BY occurred_at DESC NULLS LAST, collection_time DESC))[1] AS latest_victim_statement,
        (array_agg(graph_text        ORDER BY occurred_at DESC NULLS LAST, collection_time DESC))[1] AS latest_graph_text,
        (array_agg(occurred_at       ORDER BY occurred_at DESC NULLS LAST, collection_time DESC))[1] AS latest_occurred_at
    FROM pg_deadlocks
    WHERE server_id = $1
    AND   COALESCE(occurred_at, collection_time) >= $2
    AND   COALESCE(occurred_at, collection_time) <= $3
    AND   collection_time >= $5
    GROUP BY participant_count, lock_modes, resources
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
    CAST(count(*) OVER () AS integer)                    AS distinct_shapes,
    CAST(SUM(reports) OVER () AS integer)                AS total_reports,
    CAST(SUM(rows_captured) OVER () AS integer)          AS total_rows,
    latest_occurred_at,
    /* Whether the latest report's hash is over its raw graph (#4005), tested on the whole graph before the
       cut: PgDeadlockLogParser.RawGraphHashSql, spelled out because this is a constant; a test holds the two
       equal. */
    (upper(left(encode(sha256(convert_to(latest_graph_text, 'UTF8')), 'hex'), 32)) = latest_hash) AS latest_hash_is_raw
FROM shapes
ORDER BY reports DESC, last_seen DESC NULLS LAST, participant_count DESC
LIMIT $4";

    /// <summary>
    /// The deadlock exemplar drill-down (#3691) for a finding rooted on <see cref="PgTargetFactKeys.DeadlockRate"/> or
    /// <see cref="PgTargetFactKeys.AnomalyDeadlockRate"/>: what the log captured, grouped into shapes and ranked by
    /// recurrence, beside the counter the card was graded on.
    ///
    /// <para>The counter is reused from the root fact's metadata, never recomputed. The rate fact stamps
    /// <c>counter_count</c> and <c>exemplar_count</c>, the anomaly stamps <c>current_count</c>
    /// (<see cref="AnalysisFinding.RootFactMetadata"/>), so <c>engine_counted</c> is the number the card states.
    /// <c>log_captured</c> is the rate fact's own count when it stamped one. When the root is the anomaly (which never
    /// reads the log) or the fact's exemplar read degraded, it is this read's row total and
    /// <c>log_captured_source</c> says which.</para>
    ///
    /// <para>Both roots run behind the 0.5 gate. On the measured population the regular rate never reached 5 per hour,
    /// so <c>PG_DEADLOCK_RATE</c> never roots, and what fires is the first-occurrence anomaly at the 1-per-hour bar. A
    /// drill-down keyed on the regular fact alone would run for nobody who has the problem. The read is one indexed
    /// range on <c>(server_id, collection_time)</c>, capped at <see cref="DeadlockExemplarCap"/> shapes and
    /// <see cref="GraphTextCharCap"/> characters a graph.</para>
    ///
    /// <para>An empty capture is a sentence, never an empty array. The counter is complete and the log tail is lossy,
    /// so "the engine counted 6 and the log captured none" is normal when logging does not write deadlock reports
    /// (<c>log_lock_waits</c> off, or <c>log_min_messages</c> above the report's level) or log volume out-ran the tail.
    /// The setting values are not stated, because the config snapshot does not read those names, and naming a value the
    /// pass did not read is the fabrication the advice rules forbid. <c>get_pg_server_config</c> is the read.</para>
    ///
    /// <para>The summary is folded into the finding's frozen advice here, because <see cref="FactAdvice.PopulateStoryText"/>
    /// composes the prose from facts alone before any drill-down runs. <see cref="PgTargetAdvice.WithDeadlockExemplars"/>
    /// writes the words and this method re-freezes them. A finding whose <c>StoryText</c> is empty or legacy is left as
    /// it was and the payload section still carries the numbers.</para>
    /// </summary>
    private async partial Task CollectDeadlockExemplarsAsync(AnalysisFinding finding, AnalysisContext context)
    {
        var exemplars = new List<PgTargetDeadlockExemplar>(DeadlockExemplarCap);
        int distinctShapes = 0, totalReports = 0, totalRows = 0;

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
                totalRows = reader.IsDBNull(15) ? 0 : Convert.ToInt32(reader.GetValue(15));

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
                            !reader.IsDBNull(17) && reader.GetBoolean(17),
                            reader.IsDBNull(16) ? default : reader.GetDateTime(16),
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
            LogCaptured: factStampedCapture ?? totalRows,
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
            /* Distinct deadlock_hash — the tail re-read de-duplicated; equal to log_captured off pg_read_file. */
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
            shape_note = "A shape is (participant_count, lock_modes, resources); deadlock_hash identifies one REPORT (pids included), so recurrence is reports per shape, not distinct hashes.",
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
    /// A stored finding's deadlock exemplars brought to #4005's rules on the way out, as
    /// <see cref="DarlingPgDeadlockReader"/> does for a stored report. A finding written before #4005 kept each victim
    /// statement, its fingerprint in the advice sentence, and its graph with their literals. Each is normalized again and
    /// the fingerprint replaced in the prose. The stored <c>deadlock_hash</c> may be over a raw graph, which a finding
    /// cannot tell apart, so every one is replaced by the <see cref="PgDeadlockLogParser.ReportIdentity"/> of the
    /// exemplar's latest report, which <c>get_pg_deadlock_detail</c> takes. Idempotent, and a no-op with no exemplars or
    /// on a section this build wrote (<c>sql_normalized</c>).
    /// <para><paramref name="restamped"/> reads a <c>sql_normalized</c> section anyway, because an earlier build stamped
    /// sections whose victim statements it had normalized alone. A section with <see cref="DeadlockTextRulesVersionKey"/>
    /// at this version is left as it is either way.</para>
    /// <para>Returns whether it rewrote the section. <paramref name="markNormalized"/> stamps it <c>sql_normalized</c> for
    /// the pass that writes it back to the store (#4012).</para>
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
