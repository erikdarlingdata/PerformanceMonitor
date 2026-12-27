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
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>The longest run of saturated samples, read as the vacuum advice reads it: <see cref="DarlingPgAutovacuumWorkersReader.SaturationSql"/>.</summary>
    public const string PgTargetAutovacuumWorkersSaturationSql = DarlingPgAutovacuumWorkersReader.SaturationSql;

    /// <summary>
    /// #12132: the worker that has run longest on one relation and was still running at the newest readable sample, from its own <c>xact_start</c>.
    /// <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC, start exclusive), <c>$4</c> the floor in seconds. Zero rows when none runs past the
    /// floor. An unreadable sample is not read at all, so a login that cannot see workers produces no fact rather than "no long run".
    /// <c>runs_on_relation</c> counts the runs on the same relation. More than one on an anti-wraparound run is a vacuum that restarted, which the
    /// hourly table sample cannot show.
    /// </summary>
    public const string PgTargetAutovacuumLongRunSql = @"
WITH seen AS (
    SELECT collection_time, pid, datname, relation, is_analyze, phase, heap_blks_total, heap_blks_scanned,
           index_vacuum_count, to_prevent_wraparound, xact_start
    FROM pg_autovacuum_workers
    WHERE server_id = $1
    AND   collection_time > $2
    AND   collection_time <= $3
    AND   readable IS DISTINCT FROM false
),
newest AS (
    SELECT max(collection_time) AS t FROM seen
),
runs AS (
    SELECT datname, relation, pid, xact_start,
           max(collection_time) AS last_seen,
           bool_or(to_prevent_wraparound) AS wraparound,
           max(index_vacuum_count) AS passes
    FROM seen
    WHERE pid IS NOT NULL
    AND   xact_start IS NOT NULL
    GROUP BY datname, relation, pid, xact_start
)
SELECT
    r.datname, r.relation, r.pid, extract(epoch FROM (r.last_seen - r.xact_start)) AS run_seconds,
    r.wraparound, r.passes, s.is_analyze, s.phase, s.heap_blks_total, s.heap_blks_scanned,
    (SELECT count(*) FROM runs AS x
     WHERE x.datname IS NOT DISTINCT FROM r.datname
     AND   x.relation IS NOT DISTINCT FROM r.relation)::int AS runs_on_relation
FROM runs AS r
JOIN newest AS n ON r.last_seen = n.t
JOIN seen AS s
  ON  s.collection_time = r.last_seen
  AND s.pid = r.pid
  AND s.xact_start = r.xact_start
WHERE r.last_seen - r.xact_start >= make_interval(secs => $4)
ORDER BY run_seconds DESC, r.pid
LIMIT 1";

    /// <summary>
    /// #13475: the tables whose joined name is <c>$5</c> in database <c>$4</c>, from the newest day of <c>pg_autovacuum_stats</c>. A worker's activity
    /// text has no quotes, so a name with more than one dot does not say where the schema ends. <c>$1</c> server_id, <c>$2</c>/<c>$3</c> range.
    /// </summary>
    public const string PgTargetWorkerRelationNameSql = @"
SELECT DISTINCT s.schema_name, s.table_name
FROM pg_autovacuum_stats AS s
WHERE s.server_id = $1
AND   s.collection_time > $2
AND   s.collection_time <= $3
AND   s.database_name = $4
AND   s.schema_name || '.' || s.table_name = $5
LIMIT 2";

    /// <summary>
    /// #13475: the table that owns the TOAST table named <c>$5</c>, from the newest capture of the last day in <c>pg_wraparound_tables</c>. That table
    /// keeps only each database's oldest relations, so an owner can be missing. The parameters are those of <see cref="PgTargetWorkerRelationNameSql"/>.
    /// </summary>
    public const string PgTargetWorkerToastOwnerSql = @"
SELECT w.owner_schema, w.owner_table
FROM pg_wraparound_tables AS w
WHERE w.server_id = $1
AND   w.collection_time > $2
AND   w.collection_time <= $3
AND   w.database_name = $4
AND   w.schema_name || '.' || w.relation_name = $5
AND   w.owner_table IS NOT NULL
ORDER BY w.collection_time DESC
LIMIT 1";

    /// <summary>
    /// The parts of the one relation <paramref name="sql"/> finds, null for none, for more than one, or when the read fails. A failure costs the
    /// command its name and nothing else: the facts it belongs to are already read.
    /// </summary>
    private async Task<PgRelationName?> ReadWorkerNameAsync(string sql, NpgsqlConnection connection, AnalysisContext context, string database, string joined)
    {
        try
        {
            using var cmd = new NpgsqlCommand(sql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd).AddDays(-1));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            cmd.Parameters.AddWithValue(database);
            cmd.Parameters.AddWithValue(joined);
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (!await reader.ReadAsync(context.CancellationToken))
                return null;
            var found = PgRelationName.From(reader.IsDBNull(0) ? null : reader.GetString(0), reader.GetString(1));
            return await reader.ReadAsync(context.CancellationToken) ? null : found;
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
            return null;
        }
    }

    /// <summary>
    /// #12132: the three autovacuum settings the advice names, from the newest server-wide <c>pg_server_config</c> snapshot at or before <c>$2</c>,
    /// bounded below by <c>$3</c> as <see cref="PgTargetConfigSnapshotSql"/> is (#3928). <c>vacuum_cost_limit</c> and <c>vacuum_cost_delay</c> ride along
    /// because the autovacuum variants mean "use it" at -1.
    /// </summary>
    public const string PgTargetAutovacuumWorkersConfigSql = @"
WITH snap AS (
    SELECT MAX(collection_time) AS collection_time
    FROM pg_server_config
    WHERE server_id = $1
    AND   collection_time >= $3
    AND   collection_time <= $2
)
SELECT c.name, c.setting, c.unit
FROM snap
JOIN pg_server_config AS c
  ON  c.server_id = $1
  AND c.collection_time = snap.collection_time
  AND c.collection_time >= $3
  AND coalesce(c.source, '') NOT IN ('client', 'session', 'override')
  AND coalesce(c.source, '') NOT IN ('user', 'database', 'database user')
  AND c.database_name IS NULL
  AND c.role_name IS NULL
  AND c.name IN ('autovacuum_max_workers', 'autovacuum_vacuum_cost_limit', 'autovacuum_vacuum_cost_delay', 'vacuum_cost_limit', 'vacuum_cost_delay')";

    /// <summary>
    /// #12132: <c>PG_AUTOVACUUM_WORKERS_SATURATED</c> and <c>PG_AUTOVACUUM_LONG_RUN</c>. Two reads over <c>pg_autovacuum_workers</c>, each behind its own
    /// degrade, then one config read when either fact exists. No sample, an unreadable stretch, or a run under its gate emits nothing, never a zero.
    /// </summary>
    private async Task ReadAutovacuumWorkersFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        var added = new List<Fact>(2);
        Fact? longRun = null;
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using (var cmd = new NpgsqlCommand(PgTargetAutovacuumWorkersSaturationSql, connection) { CommandTimeout = FactCommandTimeoutSeconds })
            {
                cmd.Parameters.AddWithValue(context.ServerId);
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
                cmd.Parameters.AddWithValue(DarlingPgAutovacuumWorkersReader.SaturatedRunGapSeconds);
                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                if (await reader.ReadAsync(context.CancellationToken) && !reader.IsDBNull(5))
                {
                    var runSamples = reader.GetInt32(5);
                    var measured = reader.GetInt32(0);
                    var runLast = reader.GetDateTime(7);
                    var newest = reader.IsDBNull(8) ? runLast : reader.GetDateTime(8);
                    if (runSamples >= PgTargetScorer.SaturationMinSamples)
                    {
                        var runMinutes = Convert.ToDouble(reader.GetValue(6), CultureInfo.InvariantCulture);
                        added.Add(new Fact
                        {
                            Source = PgTargetSources.VacuumSource,
                            Key = PgTargetFactKeys.AutovacuumWorkersSaturated,
                            Value = runMinutes,
                            ServerId = context.ServerId,
                            Metadata =
                            {
                                [PgTargetScorer.WorkersRunSamplesKey] = runSamples,
                                [PgTargetScorer.WorkersRunMinutesKey] = runMinutes,
                                [PgTargetScorer.WorkersRunOngoingKey] = runLast >= newest ? 1 : 0,
                                [PgTargetScorer.WorkersMinutesSinceRunKey] = Math.Max(0.0, (AsNaive(context.TimeRangeEnd) - runLast).TotalMinutes),
                                [PgTargetScorer.WorkersMeasuredSamplesKey] = measured,
                                [PgTargetScorer.WorkersSaturatedSamplesKey] = reader.GetInt32(2),
                                [PgTargetScorer.WorkersSaturatedShareKey] = measured > 0 ? (double)reader.GetInt32(2) / measured : 0.0,
                                [PgTargetScorer.WorkersUnreadableSamplesKey] = reader.GetInt32(1),
                                [PgTargetScorer.WorkersPeakWorkersKey] = reader.GetInt32(3),
                                [PgTargetScorer.WorkersMaxWorkersKey] = reader.IsDBNull(4) ? 0 : reader.GetInt32(4),
                            },
                        });
                    }
                }
            }

            using (var cmd = new NpgsqlCommand(PgTargetAutovacuumLongRunSql, connection) { CommandTimeout = FactCommandTimeoutSeconds })
            {
                cmd.Parameters.AddWithValue(context.ServerId);
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
                cmd.Parameters.AddWithValue(PgTargetScorer.LongRunConcerningHours * 3600.0);
                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                if (await reader.ReadAsync(context.CancellationToken))
                {
                    var hours = Convert.ToDouble(reader.GetValue(3), CultureInfo.InvariantCulture) / 3600.0;
                    var total = reader.IsDBNull(8) ? 0L : reader.GetInt64(8);
                    var scanned = reader.IsDBNull(9) ? 0L : reader.GetInt64(9);
                    var fact = new Fact
                    {
                        Source = PgTargetSources.VacuumSource,
                        Key = PgTargetFactKeys.AutovacuumLongRun,
                        Value = hours,
                        ServerId = context.ServerId,
                        DatabaseName = reader.IsDBNull(0) ? null : reader.GetString(0),
                        ObjectName = reader.IsDBNull(1) ? null : reader.GetString(1),
                        Metadata =
                        {
                            [PgTargetScorer.LongRunHoursKey] = hours,
                            [PgTargetScorer.LongRunPidKey] = reader.GetInt32(2),
                            [PgTargetScorer.LongRunWraparoundKey] = !reader.IsDBNull(4) && reader.GetBoolean(4) ? 1 : 0,
                            [PgTargetScorer.LongRunIndexPassesKey] = reader.IsDBNull(5) ? 0L : reader.GetInt64(5),
                            [PgTargetScorer.LongRunAnalyzeKey] = !reader.IsDBNull(6) && reader.GetBoolean(6) ? 1 : 0,
                            [PgTargetScorer.LongRunPhaseKey] = PgTargetScorer.PhaseCode(reader.IsDBNull(7) ? null : reader.GetString(7)),
                            [PgTargetScorer.LongRunProgressKey] = total > 0 ? Math.Min(1.0, (double)scanned / total) : 0.0,
                            [PgTargetScorer.LongRunRunsOnRelationKey] = reader.GetInt32(10),
                        },
                    };
                    longRun = fact;
                    /* Heap blocks scanned of total is only meaningful with a total: without one the key is dropped so the advice does not state 0 %. */
                    if (total <= 0)
                        fact.Metadata.Remove(PgTargetScorer.LongRunProgressKey);
                    added.Add(fact);
                }
            }

            if (longRun is { DatabaseName: { } database, ObjectName: { } joined })
            {
                if (PgTargetAdvice.IsToastTable(joined))
                    longRun.ToastOwner = await ReadWorkerNameAsync(PgTargetWorkerToastOwnerSql, connection, context, database, joined);
                else if (joined.Split('.').Length > 2)
                    longRun.Relation = await ReadWorkerNameAsync(PgTargetWorkerRelationNameSql, connection, context, database, joined);
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* pg_autovacuum_workers arrived in V379: a pre-migration store raises 42P01, classified quiet. An abandonment is NOT swallowed (#2443). */
            ReportCollectionFailure(ex, context);
            return;
        }

        if (added.Count == 0)
            return;

        var settings = await ReadAutovacuumWorkersConfigAsync(context);
        foreach (var fact in added)
        {
            foreach (var (key, value) in settings)
                fact.Metadata[key] = value;
            facts.Add(fact);
        }
    }

    /// <summary>The settings the advice names, as metadata. A setting the snapshot lacks (or no snapshot at all) is simply absent, so the advice says it does not know the value.</summary>
    private async Task<Dictionary<string, double>> ReadAutovacuumWorkersConfigAsync(AnalysisContext context)
    {
        var settings = new Dictionary<string, double>(StringComparer.Ordinal);
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);
            foreach (var lowerBound in ConfigSnapshotLowerBounds(context.TimeRangeEnd))
            {
                var any = false;
                using var cmd = new NpgsqlCommand(PgTargetAutovacuumWorkersConfigSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
                cmd.Parameters.AddWithValue(context.ServerId);
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
                cmd.Parameters.AddWithValue(lowerBound);
                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                double? workers = null, avCost = null, plainCost = null, avDelay = null, plainDelay = null;
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    any = true;
                    if (reader.IsDBNull(0) || reader.IsDBNull(1) || !double.TryParse(reader.GetString(1), NumberStyles.Float, CultureInfo.InvariantCulture, out var v))
                        continue;
                    switch (reader.GetString(0))
                    {
                        case "autovacuum_max_workers": workers = v; break;
                        case "autovacuum_vacuum_cost_limit": avCost = v; break;
                        case "vacuum_cost_limit": plainCost = v; break;
                        case "autovacuum_vacuum_cost_delay": avDelay = v; break;
                        case "vacuum_cost_delay": plainDelay = v; break;
                    }
                }

                if (workers is { } w) settings[PgTargetScorer.WorkersConfigMaxWorkersKey] = w;
                /* -1 means "inherit vacuum_cost_limit", which is what the workers actually run with. */
                var cost = avCost is { } a && a >= 0 ? a : plainCost;
                if (cost is { } c) settings[PgTargetScorer.WorkersConfigCostLimitKey] = c;
                /* The same -1 rule for the delay: -1 follows vacuum_cost_delay, so a plain delay above 0 still throttles the workers. */
                var delay = avDelay is { } ad && ad >= 0 ? ad : plainDelay;
                if (delay is { } d) settings[PgTargetScorer.WorkersConfigCostDelayMsKey] = d;
                if (any)
                    break;
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }

        return settings;
    }
}
