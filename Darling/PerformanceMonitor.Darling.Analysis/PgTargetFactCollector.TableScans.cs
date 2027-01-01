/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// How often each large table was read whole in the window: rows its sequential scans read / its live rows, per hour between its
    /// first and last sample, so a gap in the samples does not lower the rate. Tables over the rate bar come first, then by rate x size.
    /// <para>The counters are cumulative. The clamp is a CASE because <c>GREATEST</c> ignores NULL. One scan reads the table at most
    /// once, so <c>seq_scan</c> caps the reads when <c>live_tuples</c> (an estimate) is far too low.</para>
    /// <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC), <c>$4</c> heap floor bytes, <c>$5</c> full reads an hour, <c>$6</c> tables returned.
    /// </summary>
    public const string PgTargetTableScansSql = @"
WITH " + PgCurrentCapture.TableBloatCte + @",
sampled AS (
    SELECT
        database_name, schema_name, table_name, collection_time, heap_bytes, live_tuples,
        seq_tup_read - LAG(seq_tup_read) OVER series AS c_seq_tup_read,
        seq_scan     - LAG(seq_scan)     OVER series AS c_seq_scan,
        idx_scan     - LAG(idx_scan)     OVER series AS c_idx_scan,
        LEAD(collection_time) OVER series IS NULL AS is_newest
    FROM pg_table_bloat_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   seq_tup_read IS NOT NULL
    WINDOW series AS (PARTITION BY database_name, schema_name, table_name ORDER BY collection_time)
),
per_table AS (
    SELECT
        database_name, schema_name, table_name,
        COUNT(*) AS samples,
        EXTRACT(EPOCH FROM MAX(collection_time) - MIN(collection_time))::double precision / 3600.0 AS observed_hours,
        MAX(heap_bytes)  FILTER (WHERE is_newest) AS heap_bytes,
        MAX(live_tuples) FILTER (WHERE is_newest) AS live_tuples,
        SUM(CASE WHEN c_seq_tup_read < 0 THEN 0 ELSE c_seq_tup_read END)::double precision AS rows_read,
        SUM(CASE WHEN c_seq_scan < 0 THEN 0 ELSE c_seq_scan END)::double precision AS seq_scans,
        SUM(CASE WHEN c_idx_scan < 0 THEN 0 ELSE c_idx_scan END)::double precision AS idx_scans
    FROM sampled
    GROUP BY database_name, schema_name, table_name
    /* Only tables the newest run still found (#12636). */
    HAVING MAX(collection_time) > " + PgCurrentCapture.CutSql + @"
    AND    MAX(collection_time) > MIN(collection_time)
),
read_whole AS (
    SELECT p.*, LEAST(p.rows_read / p.live_tuples, p.seq_scans) AS full_reads
    FROM per_table AS p
    WHERE p.heap_bytes >= $4
    AND   p.live_tuples > 0
    AND   p.rows_read > 0
),
rated AS (
    SELECT
        r.*,
        r.full_reads / r.observed_hours AS reads_per_hour,
        COUNT(*) FILTER (WHERE r.full_reads / r.observed_hours >= $5) OVER () AS tables_clearing
    FROM read_whole AS r
)
SELECT
    database_name,
    schema_name,
    table_name,
    samples,
    observed_hours,
    heap_bytes,
    live_tuples,
    idx_scans,
    full_reads,
    reads_per_hour,
    tables_clearing
FROM rated
ORDER BY (reads_per_hour >= $5) DESC, reads_per_hour * heap_bytes DESC, database_name, schema_name, table_name
LIMIT $6";

    /// <summary><c>PG_TABLE_SCANS</c> (#14430): one fact for the window, its subject the first table of the read. No table with two
    /// samples, counters and live rows gives no fact.</summary>
    private async Task ReadTableScansAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(PgTargetTableScansSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            cmd.Parameters.AddWithValue(PgTargetScorer.SeqScanLargeRelationBytes);
            cmd.Parameters.AddWithValue(PgTargetScorer.TableScansConcerningPerHour);
            cmd.Parameters.AddWithValue(PgTargetScorer.TableScansCarriedTables);

            Fact? fact = null;
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                var databaseName = reader.IsDBNull(0) ? null : reader.GetString(0);
                var schema = reader.IsDBNull(1) ? null : reader.GetString(1);
                var table = reader.IsDBNull(2) ? null : reader.GetString(2);
                var perHour = reader.GetDouble(9);
                var figures = new Dictionary<string, double>(StringComparer.Ordinal)
                {
                    [PgTargetScorer.TableScansReadsPerHourKey] = perHour,
                    [PgTargetScorer.TableScansReadsKey] = reader.GetDouble(8),
                    [PgTargetScorer.TableScansHeapBytesKey] = ToInt64(reader.GetValue(5)),
                    [PgTargetScorer.TableScansLiveRowsKey] = ToInt64(reader.GetValue(6)),
                    [PgTargetScorer.TableScansObservedHoursKey] = reader.GetDouble(4),
                    [PgTargetScorer.TableScansSamplesKey] = ToInt64(reader.GetValue(3)),
                };
                if (!reader.IsDBNull(7))
                    figures[PgTargetScorer.TableScansIndexScansKey] = reader.GetDouble(7);

                if (fact is null)
                {
                    fact = new Fact
                    {
                        Source = PgTargetSources.PlansSource,
                        Key = PgTargetFactKeys.TableScans,
                        Value = perHour,
                        ServerId = context.ServerId,
                        DatabaseName = databaseName,
                        ObjectName = TableObjectName(schema, table),
                        Relation = PgRelationName.From(schema, table),
                        Metadata = { [PgTargetScorer.TableScansTablesClearingKey] = ToInt64(reader.GetValue(10)) },
                    };
                    foreach (var (key, value) in figures)
                        fact.Metadata[key] = value;
                }

                fact.Ranked.Add(new RankedObject(TableObjectName(schema, table), databaseName, perHour, figures));
            }

            if (fact is not null)
                facts.Add(fact);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }
}
