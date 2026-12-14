/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Darling.Storage.FinOps;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>One check of one projected period: the actual (CPU percent in the saved box, or a data file's used MB) and whether it missed.</summary>
public sealed record PerfCastProjectionCheck(string Metric, DateTime PeriodStart, double Actual, bool Missed, DateTime CheckedAt);

/// <summary>A listed projection's check counts and outcome. <see cref="InnerCoverage"/> is the share of its checked cpu_p95 hours that have a
/// band (<see cref="PerfCastProjectionCheckRules.HasBand"/>) inside the 80% band with no tolerance, null with none checked.</summary>
public sealed record PerfCastProjectionCheckFacts(
    long ProjectionId, int ChecksTotal, int ChecksMissed, double? InnerCoverage, bool? OutcomeCalledRight, DateTime? OutcomeAt);

/// <summary>The success count over all of one server's saved projections.</summary>
public sealed record PerfCastSuccessCounts(int Total, int Scored, int CalledRight, int NotScored, int WhatIfs);

/// <summary>What one check pass did.</summary>
public sealed record PerfCastCheckPassResult(int Checked, int Missed, int Skipped, int Outcomes, int Deferred, int Failed, bool DeadlineReached);

/// <summary>
/// V340 (#10531): saved PerfCast projections checked against what happened. <c>config.perfcast_projection_checks</c> holds one row per checked
/// period, insert only: <c>metric</c> is exactly the key of the <c>config.perfcast_projection_hours</c> row it checks, so the two join on
/// (projection_id, metric, period_start). <c>actual</c> is what happened (CPU percent in the saved box, or a data file's used MB that day) and
/// <c>missed</c> is true when it landed outside the 80% band (inner_low to inner_high) by more than the tolerance (CPU) or at all (storage). A
/// period saved with no band (every band column equal to its point, as <c>cpu_mean</c> is) is checked and never missed. An
/// unmeasured period has no row, never a 0. A check goes with its projection (<c>ON DELETE CASCADE</c>), so the 1-year purge of saved
/// projections takes it. The two outcome columns on <c>config.perfcast_saved_projections</c> are written once.
///
/// <para>A new table and two nullable columns an older build never reads, so rolling back past this rung loses nothing it uses.</para>
/// </summary>
public static class PerfCastProjectionCheckStore
{
    /// <summary>The store schema version that has the table and the outcome columns.</summary>
    public const int Version = 340;

    /// <summary>The check table, and the viewer probe's sentinel.</summary>
    public const string Table = "config.perfcast_projection_checks";

    /// <summary>The DDL of the rung.</summary>
    public const string MigrationSql = """
CREATE TABLE IF NOT EXISTS config.perfcast_projection_checks
(
    projection_id bigint NOT NULL,
    metric text NOT NULL,
    period_start timestamptz NOT NULL,
    actual double precision NOT NULL,
    missed boolean NOT NULL,
    checked_at timestamptz NOT NULL,
    CONSTRAINT pk_perfcast_projection_checks PRIMARY KEY (projection_id, metric, period_start),
    CONSTRAINT fk_perfcast_projection_checks_projection FOREIGN KEY (projection_id)
        REFERENCES config.perfcast_saved_projections (projection_id) ON DELETE CASCADE
);

ALTER TABLE config.perfcast_saved_projections ADD COLUMN IF NOT EXISTS outcome_called_right boolean;
ALTER TABLE config.perfcast_saved_projections ADD COLUMN IF NOT EXISTS outcome_at timestamptz;
""";

    /* A saved period is still checkable while it ended under PerfCastProjectionCheckRules.GiveUpAfter (3 days) ago: a storage row's period
       is its UTC day, a CPU row's its hour. One not checked by then is never checked, so a projection stops being read once its periods are
       checked or given up and its outcome is written. The same rule with the time as $2 or $3. */
    private const string StillCheckableAt2 =
        "(h.hour_start + CASE WHEN starts_with(h.metric, 'storage_used_mb:') THEN interval '1 day' ELSE interval '1 hour' END + interval '3 days' > $2)";

    private const string StillCheckableAt3 =
        "(h.hour_start + CASE WHEN starts_with(h.metric, 'storage_used_mb:') THEN interval '1 day' ELSE interval '1 hour' END + interval '3 days' > $3)";

    /// <summary>The store's first cut at a saved projection that has a decision: a decision object and no <c>what_if</c> true. It keeps every
    /// decision object, so the pass and <see cref="ReadSuccessAsync"/> then read the decision with <see cref="PerfCastDecision.FromDetail"/>,
    /// and one it cannot read (a field missing) is a what-if.</summary>
    internal const string HasDecision =
        "(jsonb_typeof(p.detail -> 'decision') IS NOT DISTINCT FROM 'object' AND (p.detail -> 'what_if') IS DISTINCT FROM 'true'::jsonb)";

    /// <summary>A CPU hour is checked and scored only when it starts at or after the projection's saved_at (<paramref name="savedAt"/>), so a
    /// partial first hour, which holds CPU from before the save, is neither (#10531). A storage day keeps its own rule.</summary>
    private static string FromSavedAt(string savedAt) => $"(starts_with(h.metric, 'storage_used_mb:') OR h.hour_start >= {savedAt})";

    /// <summary>Every saved projection with a decision whose outcome is not written yet, or that has an unchecked period starting at or before
    /// $1 and still checkable at $2.</summary>
    internal static readonly string PendingSql = """
SELECT p.projection_id, p.server_id, p.saved_at, p.cpu_count, p.detail::text
FROM config.perfcast_saved_projections AS p
WHERE
""" + HasDecision + """

AND
(
    p.outcome_at IS NULL
    OR EXISTS
    (
        SELECT 1
        FROM config.perfcast_projection_hours AS h
        WHERE h.projection_id = p.projection_id
        AND   h.hour_start <= $1
        AND
""" + FromSavedAt("p.saved_at") + """

        AND
""" + StillCheckableAt2 + """

        AND   NOT EXISTS
              (
                  SELECT 1
                  FROM config.perfcast_projection_checks AS c
                  WHERE c.projection_id = h.projection_id
                  AND   c.metric = h.metric
                  AND   c.period_start = h.hour_start
              )
    )
)
ORDER BY p.server_id, p.projection_id
""";

    /// <summary>One projection's unchecked periods starting at or before $2 and still checkable at $3, by metric and period. A CPU hour starts at
    /// or after the saved_at $4.</summary>
    internal static readonly string UncheckedHoursSql = """
SELECT h.metric, h.hour_start, h.inner_low, h.inner_high, h.point, h.outer_low, h.outer_high
FROM config.perfcast_projection_hours AS h
WHERE h.projection_id = $1
AND   h.hour_start <= $2
AND
""" + FromSavedAt("$4") + """

AND
""" + StillCheckableAt3 + """

AND   NOT EXISTS
      (
          SELECT 1
          FROM config.perfcast_projection_checks AS c
          WHERE c.projection_id = h.projection_id
          AND   c.metric = h.metric
          AND   c.period_start = h.hour_start
      )
ORDER BY h.metric, h.hour_start
""";

    /// <summary>One check row. A rerun or an overlapping pass writes nothing: a check is never rewritten.</summary>
    internal const string InsertCheckSql =
        "INSERT INTO config.perfcast_projection_checks (projection_id, metric, period_start, actual, missed, checked_at) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING";

    /// <summary>The decision window of one projection's metric $2: each projected hour starting in [$3, $4) with its check's actual, if any. $3
    /// is saved_at and $4 the window's end by <see cref="PerfCastProjectionCheckRules.WindowEnd"/>. A partial first CPU hour, which starts before
    /// saved_at, is not in the window (<see cref="FromSavedAt"/>). A storage day overlapping $3 is.</summary>
    internal const string WindowSql = """
SELECT h.hour_start, c.actual
FROM config.perfcast_projection_hours AS h
LEFT JOIN config.perfcast_projection_checks AS c
    ON  c.projection_id = h.projection_id
    AND c.metric = h.metric
    AND c.period_start = h.hour_start
WHERE h.projection_id = $1
AND   h.metric = $2
AND   (h.hour_start >= $3 OR (starts_with(h.metric, 'storage_used_mb:') AND h.hour_start + interval '1 hour' > $3))
AND   h.hour_start < $4
ORDER BY h.hour_start
""";

    /// <summary>The outcome, written once.</summary>
    internal const string OutcomeSql =
        "UPDATE config.perfcast_saved_projections SET outcome_called_right = $2, outcome_at = $3 WHERE projection_id = $1 AND outcome_at IS NULL";

    /// <summary>The saved projection <c>p</c>'s band was measured: its detail does not carry <c>band_measured</c> false
    /// (<see cref="PerfCastProjectionCheckRules.BandMeasured"/>). A detail with no such key counts as measured.</summary>
    internal const string BandMeasuredSql = "((p.detail -> 'band_measured') IS DISTINCT FROM 'false'::jsonb)";

    /// <summary>
    /// Whether the check <c>c</c> of the saved hour <c>h</c> of projection <c>p</c> missed, judged from its stored actual and the saved band at the
    /// tolerance <paramref name="tolerance"/> (a parameter), the rule of <see cref="PerfCastProjectionCheckRules.CanMiss"/> and
    /// <see cref="PerfCastProjectionCheckRules.IsMiss"/>. So a reader reports misses at the tolerance in force now, not the one a check was
    /// written at (#10531). A cpu_p95 hour misses when its band was measured (<see cref="BandMeasuredSql"/>), zero width included. cpu_mean
    /// never misses. A storage day is judged with no tolerance, so its stored verdict stands.
    /// </summary>
    private static string MissAt(string tolerance) =>
        $"(CASE WHEN c.metric = 'cpu_p95' THEN {BandMeasuredSql} AND (c.actual < h.inner_low - {tolerance} OR c.actual > h.inner_high + {tolerance}) " +
        "WHEN c.metric = 'cpu_mean' THEN false ELSE c.missed END)";

    /// <summary>The check counts, inner coverage and outcome of the projections in $1, with checks_missed judged at the tolerance $2
    /// (<see cref="MissAt"/>). inner_share is over the checked cpu_p95 hours of a projection whose band was measured
    /// (<see cref="BandMeasuredSql"/>), null with none, so a projection saved without a band has no inner coverage rather than one near 0.</summary>
    internal static readonly string FactsSql = """
SELECT
    p.projection_id,
    coalesce(k.total, 0),
    coalesce(k.missed, 0),
    k.inner_share,
    p.outcome_called_right,
    p.outcome_at
FROM config.perfcast_saved_projections AS p
LEFT JOIN LATERAL
(
    SELECT
        count(*)::integer AS total,
        (count(*) FILTER (WHERE
""" + MissAt("$2") + """
))::integer AS missed,
        (count(*) FILTER (WHERE c.metric = 'cpu_p95' AND
""" + BandMeasuredSql + """
 AND c.actual >= h.inner_low AND c.actual <= h.inner_high))::double precision
            / nullif(count(*) FILTER (WHERE c.metric = 'cpu_p95' AND
""" + BandMeasuredSql + """
), 0) AS inner_share
    FROM config.perfcast_projection_checks AS c
    JOIN config.perfcast_projection_hours AS h
        ON  h.projection_id = c.projection_id
        AND h.metric = c.metric
        AND h.hour_start = c.period_start
    WHERE c.projection_id = p.projection_id
) AS k ON true
WHERE p.projection_id = ANY($1)
""";

    /// <summary>One row per saved projection of server $1, for the success counts: its outcome, whether it has one, and, with none yet, its
    /// <c>what_if</c> and <c>decision</c> keys, which <see cref="ReadSuccessAsync"/> reads with <see cref="PerfCastDecision.FromDetail"/>, the
    /// rule the list and the check pass decide a what-if by. A projection with an outcome had a decision the pass could read, so it is never a
    /// what-if.</summary>
    internal const string SuccessSql = """
SELECT
    p.outcome_called_right,
    p.outcome_at IS NOT NULL,
    CASE WHEN p.outcome_at IS NULL THEN jsonb_build_object('what_if', p.detail -> 'what_if', 'decision', p.detail -> 'decision')::text END
FROM config.perfcast_saved_projections AS p
WHERE p.server_id = $1
""";

    /// <summary>The newest checked cpu_p95 hours of server $1 as known at $3, across its saved projections that have a decision and a measured
    /// band, newest first, at most $2. Each hour is one verdict: missed when any of those projections' checks of it missed at the tolerance $4
    /// (<see cref="MissAt"/>, from the stored actual and the saved band), so projections that overlap count an hour once and a tolerance change
    /// re-judges old checks. Only a check written at or before $3 of an hour that ended by $3 counts, so an as_of answer is never shaped by a
    /// later check. A projection saved with <c>band_measured</c> false has no band to miss, so its hours are left out. A detail with no
    /// <c>band_measured</c> key counts as measured.</summary>
    internal static readonly string LastCpuChecksSql = """
SELECT bool_or
""" + MissAt("$4") + """

FROM config.perfcast_projection_checks AS c
JOIN config.perfcast_saved_projections AS p
    ON p.projection_id = c.projection_id
JOIN config.perfcast_projection_hours AS h
    ON  h.projection_id = c.projection_id
    AND h.metric = c.metric
    AND h.hour_start = c.period_start
WHERE p.server_id = $1
AND   c.metric = 'cpu_p95'
AND   c.checked_at <= $3
AND   c.period_start < $3
AND   c.period_start + interval '1 hour' <= $3
AND
""" + BandMeasuredSql + """

AND
""" + HasDecision + """

GROUP BY c.period_start
ORDER BY c.period_start DESC
LIMIT $2
""";

    /// <summary>One projection's checks, by metric and period, each missed judged at the tolerance $2 (<see cref="MissAt"/>), the same rule
    /// as the facts' checks_missed.</summary>
    internal static readonly string ChecksSql = """
SELECT c.metric, c.period_start, c.actual,
""" + MissAt("$2") + """
, c.checked_at
FROM config.perfcast_projection_checks AS c
JOIN config.perfcast_saved_projections AS p
    ON p.projection_id = c.projection_id
JOIN config.perfcast_projection_hours AS h
    ON  h.projection_id = c.projection_id
    AND h.metric = c.metric
    AND h.hour_start = c.period_start
WHERE c.projection_id = $1
ORDER BY c.metric, c.period_start
""";

    /// <summary>The check counts, inner coverage and outcome of each projection in <paramref name="projectionIds"/>, by id, with
    /// checks_missed judged at <paramref name="toleranceCpuPoints"/>.</summary>
    public static async Task<IReadOnlyDictionary<long, PerfCastProjectionCheckFacts>> ReadFactsAsync(
        NpgsqlDataSource postgres, IReadOnlyCollection<long> projectionIds, double toleranceCpuPoints, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(projectionIds);
        var facts = new Dictionary<long, PerfCastProjectionCheckFacts>();
        if (projectionIds.Count == 0)
        {
            return facts;
        }

        await using var command = postgres.CreateCommand(FactsSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = projectionIds.ToArray() });
        command.Parameters.AddWithValue(toleranceCpuPoints);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var id = reader.GetInt64(0);
            facts[id] = new PerfCastProjectionCheckFacts(
                id, reader.GetInt32(1), reader.GetInt32(2), reader.IsDBNull(3) ? null : reader.GetDouble(3),
                reader.IsDBNull(4) ? null : reader.GetBoolean(4), reader.IsDBNull(5) ? null : AsUtc(reader.GetDateTime(5)));
        }

        return facts;
    }

    /// <summary>The success counts over every saved projection of the server. A what-if is a projection with no outcome whose decision
    /// <see cref="PerfCastDecision.FromDetail"/> cannot read, the same rule the list's <c>what_if</c> uses, so an unreadable decision is
    /// counted as a what-if and never as not decided yet.</summary>
    public static async Task<PerfCastSuccessCounts> ReadSuccessAsync(
        NpgsqlDataSource postgres, int serverId, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(SuccessSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        int total = 0, scored = 0, calledRight = 0, notScored = 0, whatIfs = 0;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            total++;
            if (reader.GetBoolean(1))
            {
                if (reader.IsDBNull(0))
                {
                    notScored++;
                }
                else
                {
                    scored++;
                    calledRight += reader.GetBoolean(0) ? 1 : 0;
                }
            }
            else if (PerfCastDecision.FromDetail(reader.IsDBNull(2) ? null : reader.GetString(2)) is null)
            {
                whatIfs++;
            }
        }

        return new PerfCastSuccessCounts(total, scored, calledRight, notScored, whatIfs);
    }

    /// <summary>The guardrail's read: whether each of the server's newest <see cref="PerfCastGuardrail.Window"/> checked cpu_p95 hours missed,
    /// newest first, across its saved projections that have a decision, as known at <paramref name="asOfUtc"/>, each judged at
    /// <paramref name="toleranceCpuPoints"/> (see <see cref="LastCpuChecksSql"/>).</summary>
    public static async Task<IReadOnlyList<bool>> ReadLastCpuChecksAsync(
        NpgsqlDataSource postgres, int serverId, DateTime asOfUtc, double toleranceCpuPoints, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(LastCpuChecksSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(PerfCastGuardrail.Window);
        command.Parameters.Add(Stamp(asOfUtc));
        command.Parameters.AddWithValue(toleranceCpuPoints);
        var missed = new List<bool>(PerfCastGuardrail.Window);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            missed.Add(reader.GetBoolean(0));
        }

        return missed;
    }

    /// <summary>One projection's checks, by metric and period, each missed judged at <paramref name="toleranceCpuPoints"/>.</summary>
    public static async Task<IReadOnlyList<PerfCastProjectionCheck>> ReadChecksAsync(
        NpgsqlDataSource postgres, long projectionId, double toleranceCpuPoints, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(ChecksSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(projectionId);
        command.Parameters.AddWithValue(toleranceCpuPoints);
        var checks = new List<PerfCastProjectionCheck>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            checks.Add(new PerfCastProjectionCheck(
                reader.GetString(0), AsUtc(reader.GetDateTime(1)), reader.GetDouble(2), reader.GetBoolean(3), AsUtc(reader.GetDateTime(4))));
        }

        return checks;
    }

    private static DateTime AsUtc(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Utc);

    private static NpgsqlParameter Stamp(DateTime value) =>
        new() { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = PerfCastSavedProjectionStore.Utc(value) };

    private sealed record Pending(long ProjectionId, int ServerId, DateTime SavedAt, int? CpuCount, PerfCastDecision Decision, bool BandMeasured);

    /// <summary>One saved period to check. <see cref="Banded"/> is <see cref="PerfCastProjectionCheckRules.CanMiss"/>: false for cpu_mean, for
    /// cpu_p95 saved with no measured band, and for a storage day with every band column at its point. Such a period is never a miss.</summary>
    private sealed record HourRow(string Metric, DateTime HourStart, double InnerLow, double InnerHigh, bool Banded);

    /// <summary>
    /// The hourly check pass (#10531), its own pass with its own deadline. For each saved projection that has a decision, oldest server and id
    /// first, it checks every saved hour not checked yet and then writes the outcome once it is due. It stops at <paramref name="budget"/>
    /// (measured on <paramref name="clock"/>, between projections and through a linked token for the statement running), and the next pass
    /// resumes: the projections it did not reach are still pending.
    /// <list type="bullet">
    /// <item>CPU (<c>cpu_p95</c>, <c>cpu_mean</c>): an hour is checked once it ended <see cref="PerfCastProjectionCheckRules.CpuSettleLag"/> before
    /// <paramref name="nowUtc"/>. The actual is <see cref="DarlingHeadroomReader"/>'s, the read the projection used, counted only with at least
    /// <see cref="CpuHeadroomEngine.MinimumSampledMinutes"/> sampled minutes, and converted to the saved box with that hour's CPU count. Only
    /// whole hours that start at or after saved_at are checked: a save at 14:45 stores the 14:00 hour, which holds CPU from before the save, so
    /// that hour is neither checked nor in the outcome's window.</item>
    /// <item>Storage (<see cref="PerfCastSavedMetricKeys.StorageUsedMb"/>): a day is checked once the UTC day is over and the server has a size
    /// collection at or after its end. The actual is the file's used size that day by <see cref="DarlingPerfCastStorageReader"/>'s last
    /// sample of the day rule. A storage miss has no tolerance.</item>
    /// <item>A period not checked by <see cref="PerfCastProjectionCheckRules.GiveUpAfter"/> after it ended (it stayed unmeasured that long)
    /// is never checked, and stops holding back the outcome.</item>
    /// </list>
    /// A failure on one server's read is logged and counted, and the pass goes on to the next server.
    /// </summary>
    /// <param name="afterProjection">Runs after each projection, so a test can hold the pass there. Null in the service.</param>
    [SuppressMessage("Design", "CA1031:Do not catch general exception types", Justification = "A failure on one server is logged and counted, never thrown.")]
    public static async Task<PerfCastCheckPassResult> RunPassAsync(
        NpgsqlDataSource postgres, DateTime nowUtc, double toleranceCpuPoints, TimeSpan budget, TimeProvider clock, ILogger logger,
        CancellationToken cancellationToken, Func<long, CancellationToken, Task>? afterProjection = null)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(clock);
        ArgumentNullException.ThrowIfNull(logger);
        var started = clock.GetTimestamp();
        using var deadline = new CancellationTokenSource(budget, clock);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, deadline.Token);
        var token = linked.Token;
        var now = PerfCastSavedProjectionStore.Utc(nowUtc);
        int checkedCount = 0, missedCount = 0, skipped = 0, outcomes = 0, failed = 0, done = 0;
        var pending = new List<Pending>();
        bool PastDeadline() => clock.GetElapsedTime(started) >= budget || deadline.IsCancellationRequested;

        try
        {
            /* The newest hour start any metric can be checked at: a CPU hour that ended the settle lag ago. A storage day is judged by its
               own rule on the rows this returns. */
            var latestHour = now - PerfCastProjectionCheckRules.CpuSettleLag - TimeSpan.FromHours(1);
            await using (var command = postgres.CreateCommand(PendingSql))
            {
                command.CommandTimeout = (int)Math.Max(1, Math.Ceiling(budget.TotalSeconds));
                command.Parameters.Add(Stamp(latestHour));
                command.Parameters.Add(Stamp(now));
                await using var reader = await command.ExecuteReaderAsync(token);
                while (await reader.ReadAsync(token))
                {
                    /* The SQL keeps every decision object. One the rules cannot read (a field missing) is a what-if: never checked or scored. */
                    var detail = reader.GetString(4);
                    if (PerfCastDecision.FromDetail(detail) is { } decision)
                    {
                        pending.Add(new Pending(
                            reader.GetInt64(0), reader.GetInt32(1), AsUtc(reader.GetDateTime(2)), reader.IsDBNull(3) ? null : reader.GetInt32(3), decision,
                            PerfCastProjectionCheckRules.BandMeasured(detail)));
                    }
                }
            }

            foreach (var server in pending.GroupBy(p => p.ServerId))
            {
                if (PastDeadline())
                {
                    break;
                }

                try
                {
                    var projections = server.ToList();
                    var hours = new Dictionary<long, List<HourRow>>();
                    foreach (var p in projections)
                    {
                        hours[p.ProjectionId] = await ReadUncheckedAsync(postgres, p, latestHour, now, token);
                    }

                    var cpu = await ReadCpuAsync(postgres, server.Key, hours.Values.SelectMany(h => h).Where(h => PerfCastSavedMetricKeys.IsCpu(h.Metric)), now, token);
                    var storage = await ReadStorageAsync(postgres, server.Key, hours.Values.SelectMany(h => h).Any(h => !PerfCastSavedMetricKeys.IsCpu(h.Metric)), now, logger, token);

                    foreach (var p in projections)
                    {
                        if (PastDeadline())
                        {
                            break;
                        }

                        var rows = new List<PerfCastProjectionCheck>();
                        foreach (var h in hours[p.ProjectionId])
                        {
                            var check = Check(h, p, cpu, storage, now, toleranceCpuPoints);
                            if (check is null)
                            {
                                skipped++;
                            }
                            else
                            {
                                rows.Add(check);
                            }
                        }

                        /* Only rows this pass inserted count: a row an overlapping pass wrote first is not this pass's check or miss. */
                        var (written, writtenMissed) = await InsertAsync(postgres, p.ProjectionId, rows, token);
                        checkedCount += written;
                        missedCount += writtenMissed;
                        if (await WriteOutcomeIfDueAsync(postgres, p, now, token))
                        {
                            outcomes++;
                        }

                        done++;
                        if (afterProjection is not null)
                        {
                            await afterProjection(p.ProjectionId, token);
                        }
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    failed++;
                    logger.LogWarning("PerfCast projection checks: server {ServerId} could not be checked; the next pass retries: {Message}", server.Key, ex.Message);
                }
            }
        }
        catch (OperationCanceledException) when (deadline.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            /* The deadline cut a statement short. What was written stays, and the next pass resumes from it. */
        }

        var deadlineReached = PastDeadline() && done < pending.Count;
        var deferred = pending.Count - done;
        logger.LogInformation(
            "PerfCast projection checks: {Checked} checked, {Missed} missed, {Skipped} skipped (not measured or not settled), {Outcomes} outcomes written, {Deferred} projections left for the next pass, {Failed} failed",
            checkedCount, missedCount, skipped, outcomes, deferred, failed);
        return new PerfCastCheckPassResult(checkedCount, missedCount, skipped, outcomes, deferred, failed, deadlineReached);
    }

    private static async Task<List<HourRow>> ReadUncheckedAsync(
        NpgsqlDataSource postgres, Pending p, DateTime latestHour, DateTime now, CancellationToken token)
    {
        var rows = new List<HourRow>();
        await using var command = postgres.CreateCommand(UncheckedHoursSql);
        command.CommandTimeout = McpReadSeconds;
        command.Parameters.AddWithValue(p.ProjectionId);
        command.Parameters.Add(Stamp(latestHour));
        command.Parameters.Add(Stamp(now));
        command.Parameters.Add(Stamp(p.SavedAt));
        await using var reader = await command.ExecuteReaderAsync(token);
        while (await reader.ReadAsync(token))
        {
            var metric = reader.GetString(0);
            var innerLow = reader.GetDouble(2);
            var innerHigh = reader.GetDouble(3);
            rows.Add(new HourRow(metric, AsUtc(reader.GetDateTime(1)), innerLow, innerHigh, PerfCastProjectionCheckRules.CanMiss(
                metric, p.BandMeasured, PerfCastProjectionCheckRules.HasBand(reader.GetDouble(4), innerLow, innerHigh, reader.GetDouble(5), reader.GetDouble(6)))));
        }

        return rows;
    }

    /// <summary>The server's counted CPU hours (by hour start) and its CPU counts from the first hour to check up to <paramref name="now"/>, from
    /// one <see cref="DarlingHeadroomReader"/> read. The read ends at now, not at the last hour's end: it keeps only rows collected before its
    /// end, and the minutes of an hour collected after the hour ended (the ones <see cref="PerfCastProjectionCheckRules.CpuSettleLag"/> waits
    /// for) belong to its actual.</summary>
    private static async Task<(Dictionary<DateTime, CpuHourSample> Hours, IReadOnlyList<CpuCountSample> Counts)?> ReadCpuAsync(
        NpgsqlDataSource postgres, int serverId, IEnumerable<HourRow> cpuHours, DateTime now, CancellationToken token)
    {
        var list = cpuHours.ToList();
        if (list.Count == 0)
        {
            return null;
        }

        var start = list.Min(h => h.HourStart);
        var read = await DarlingHeadroomReader.ReadAsync(postgres, serverId, start, now, McpReadSeconds, token);
        var counted = read.CpuHours
            .Where(h => h.SampledMinutes >= CpuHeadroomEngine.MinimumSampledMinutes)
            .ToDictionary(h => AsUtc(h.HourUtc));
        return (counted, read.CpuCounts);
    }

    /// <summary>The server's daily used size per (database, file id, UTC day) by the storage reader's rule, and its latest size collection.</summary>
    private static async Task<(Dictionary<(string Database, int FileId, DateTime Day), double> Used, DateTime? Latest)?> ReadStorageAsync(
        NpgsqlDataSource postgres, int serverId, bool any, DateTime now, ILogger logger, CancellationToken token)
    {
        if (!any)
        {
            return null;
        }

        /* A database dropped after a projection was saved keeps its samples up to the newest database states snapshot, so its saved days
           before the drop are judged on them (#10793). */
        var series = (await DarlingPerfCastStorageReader.ReadFileSeriesAsync(postgres, serverId, null, now, McpReadSeconds, token, logger, keepSamplesBeforeDrop: true)).Series;
        /* The server's latest size collection is its newest file row, read in the same statement as the samples, so it is never newer than
           the rows it is compared with. */
        var latest = series.Max(static f => f.LastSeenUtc);
        var used = new Dictionary<(string, int, DateTime), double>();
        foreach (var file in series)
        {
            foreach (var sample in file.Samples)
            {
                if (sample.UsedSizeMb is { } mb)
                {
                    used[(file.DatabaseName, file.FileId, sample.CollectionTimeUtc.Date)] = (double)mb;
                }
            }
        }

        return (used, latest);
    }

    /// <summary>The statement timeout of the pass's reads and writes, the MCP read deadline's 30 s. The pass's deadline token bounds them too.</summary>
    private const int McpReadSeconds = 30;

    private static PerfCastProjectionCheck? Check(
        HourRow h, Pending p,
        (Dictionary<DateTime, CpuHourSample> Hours, IReadOnlyList<CpuCountSample> Counts)? cpu,
        (Dictionary<(string Database, int FileId, DateTime Day), double> Used, DateTime? Latest)? storage,
        DateTime now, double tolerance)
    {
        if (PerfCastSavedMetricKeys.IsCpu(h.Metric))
        {
            if (h.HourStart.AddHours(1) + PerfCastProjectionCheckRules.CpuSettleLag > now || cpu is not { } c || !c.Hours.TryGetValue(h.HourStart, out var hour))
            {
                return null;
            }

            var percent = h.Metric == PerfCastSavedMetricKeys.CpuP95 ? hour.P95Percent : hour.MeanPercent;
            var actual = PerfCastProjectionCheckRules.ToSavedBox(percent, CpuHeadroomEngine.CpuCountForHour(c.Counts, h.HourStart), p.CpuCount);
            return new PerfCastProjectionCheck(h.Metric, h.HourStart, actual, h.Banded && PerfCastProjectionCheckRules.IsMiss(actual, h.InnerLow, h.InnerHigh, tolerance), now);
        }

        if (PerfCastSavedMetricKeys.TryParseStorageUsedMb(h.Metric, out var database, out var fileId))
        {
            var day = h.HourStart.Date;
            var dayEnd = day.AddDays(1);
            if (dayEnd > now || storage is not { } s || s.Latest is not { } latest || latest < dayEnd || !s.Used.TryGetValue((database, fileId, day), out var used))
            {
                return null;
            }

            return new PerfCastProjectionCheck(h.Metric, h.HourStart, used, h.Banded && PerfCastProjectionCheckRules.IsMiss(used, h.InnerLow, h.InnerHigh, 0), now);
        }

        return null;
    }

    /// <summary>Inserts the rows and returns how many this call wrote and how many of those missed. A row a check already holds is skipped
    /// (ON CONFLICT DO NOTHING) and counted in neither.</summary>
    private static async Task<(int Written, int Missed)> InsertAsync(NpgsqlDataSource postgres, long projectionId, List<PerfCastProjectionCheck> rows, CancellationToken token)
    {
        if (rows.Count == 0)
        {
            return (0, 0);
        }

        await using var connection = await postgres.OpenConnectionAsync(token);
        await using var batch = new NpgsqlBatch(connection) { Timeout = McpReadSeconds };
        foreach (var r in rows)
        {
            var command = new NpgsqlBatchCommand(InsertCheckSql);
            command.Parameters.AddWithValue(projectionId);
            command.Parameters.AddWithValue(r.Metric);
            command.Parameters.Add(Stamp(r.PeriodStart));
            command.Parameters.AddWithValue(r.Actual);
            command.Parameters.AddWithValue(r.Missed);
            command.Parameters.Add(Stamp(r.CheckedAt));
            batch.BatchCommands.Add(command);
        }

        await batch.ExecuteNonQueryAsync(token);
        int written = 0, missed = 0;
        for (var i = 0; i < rows.Count; i++)
        {
            if (batch.BatchCommands[i].RecordsAffected > 0)
            {
                written++;
                missed += rows[i].Missed ? 1 : 0;
            }
        }

        return (written, missed);
    }

    /// <summary>Writes the outcome once it is due: the decision's window (<see cref="PerfCastProjectionCheckRules.WindowEnd"/>, through the hour
    /// a "crosses" decision names, or to the lookahead's end) has passed and every hour of the decision's metric starting in it at or after
    /// saved_at is checked or ended <see cref="PerfCastProjectionCheckRules.GiveUpAfter"/> ago. An hour given up counts in the window unmeasured,
    /// so <see cref="PerfCastProjectionCheckRules.Outcome"/> scores no "stays under" over it. True when this call wrote it.</summary>
    private static async Task<bool> WriteOutcomeIfDueAsync(NpgsqlDataSource postgres, Pending p, DateTime now, CancellationToken token)
    {
        var windowEnd = PerfCastProjectionCheckRules.WindowEnd(p.Decision);
        if (windowEnd > now)
        {
            return false;
        }

        var windowHours = 0;
        var measured = new List<double>();
        var waiting = false;
        await using (var command = postgres.CreateCommand(WindowSql))
        {
            command.CommandTimeout = McpReadSeconds;
            command.Parameters.AddWithValue(p.ProjectionId);
            command.Parameters.AddWithValue(p.Decision.Metric);
            command.Parameters.Add(Stamp(p.SavedAt));
            command.Parameters.Add(Stamp(windowEnd));
            await using var reader = await command.ExecuteReaderAsync(token);
            while (await reader.ReadAsync(token))
            {
                windowHours++;
                if (!reader.IsDBNull(1))
                {
                    measured.Add(reader.GetDouble(1));
                }
                else if (AsUtc(reader.GetDateTime(0)).AddHours(1) + PerfCastProjectionCheckRules.GiveUpAfter > now)
                {
                    waiting = true;
                }
            }
        }

        if (waiting)
        {
            return false;
        }

        var outcome = PerfCastProjectionCheckRules.Outcome(p.Decision, windowHours, measured);
        await using var update = postgres.CreateCommand(OutcomeSql);
        update.CommandTimeout = McpReadSeconds;
        update.Parameters.AddWithValue(p.ProjectionId);
        update.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Boolean, Value = (object?)outcome.CalledRight ?? DBNull.Value });
        update.Parameters.Add(Stamp(now));
        return await update.ExecuteNonQueryAsync(token) > 0;
    }
}
