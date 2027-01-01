/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// #12137: the decisions behind <see cref="PgTargetFactKeys.DuplicateIndex"/> and <see cref="PgTargetFactKeys.FkWithoutIndex"/>. Both read the
/// newest stored <c>pg_index_gaps</c> capture through <see cref="DarlingPgIndexGapsReader"/>, then add the hourly table counters of
/// <c>pg_table_bloat_stats</c> for the write rate and the ungranted locks of <c>pg_lock_stats</c>. A figure the store does not have is left
/// out of the fact, never counted as zero.
/// </summary>
public static class PgIndexGapsFinding
{
    /// <summary>The window of captures read, the same as the read's default: the collector runs daily, so two days leave room for one late run.</summary>
    public const int WindowHours = 48;

    /// <summary>The table counters are differenced over this many days, so a table's rate is a daily figure and not one quiet hour's.</summary>
    public const int CounterLookbackDays = 7;

    /// <summary>Lock waits count when stored in this many hours (the lock collector runs every few minutes).</summary>
    public const int LockLookbackHours = 24;

    /// <summary>One table's counters differenced over the lookback. <c>SpanSeconds</c> is the time from its first to its last sample, which the sums cover.</summary>
    public sealed record TableRate(long Inserts, long Updates, long Deletes, long HotUpdates, double SpanSeconds)
    {
        /// <summary>Row changes a day that maintain an index: inserts, deletes and the updates that were not HOT (a HOT update touches no index).</summary>
        public double? IndexWritesPerDay => PerDay(Inserts + Deletes + Math.Max(0, Updates - HotUpdates));

        /// <summary>Updates plus deletes a day: each runs the foreign key check against the referencing table.</summary>
        public double? KeyChangesPerDay => PerDay(Updates + Deletes);

        private double? PerDay(long n) => SpanSeconds > 0 ? n / SpanSeconds * 86400.0 : null;
    }

    /// <summary>Ungranted lock captures on one table in the lookback.</summary>
    public sealed record LockWait(long Captures, double? MaxWaitMs);

    public static (string Database, string Schema, string Table) TableKey(string? database, string? schema, string? table) =>
        (database ?? string.Empty, schema ?? string.Empty, table ?? string.Empty);

    private static string IndexName(DarlingPgIndexGapsReader.PgIndexGapRow r) => $"{r.SchemaName}.{r.IndexName}";

    /// <summary>The fact for the droppable indexes of <paramref name="rows"/>, or null when none is. <paramref name="rates"/> is keyed by <see cref="TableKey"/>, <paramref name="end"/> is the window end the statistics age is measured to.</summary>
    public static Fact? DuplicateFact(
        IEnumerable<DarlingPgIndexGapsReader.PgIndexGapRow> rows,
        IReadOnlyDictionary<(string, string, string), TableRate> rates,
        DateTime end,
        int serverId)
    {
        ArgumentNullException.ThrowIfNull(rows);
        ArgumentNullException.ThrowIfNull(rates);

        /* An index can be a duplicate of one index and a prefix of another: it counts once, against the cover that names it first (a duplicate before an overlap). */
        var droppable = rows
            .Where(r => r.Kind != PgIndexGapsCollector.KindForeignKey && r.Droppable == true && r.IndexName is not null && r.CoveringIndexName is not null)
            .GroupBy(r => (r.DatabaseName, r.SchemaName, r.IndexName))
            .Select(g => g.OrderBy(r => r.Kind == PgIndexGapsCollector.KindDuplicate ? 0 : 1).ThenBy(r => r.CoveringIndexName, StringComparer.Ordinal).First())
            .Select(r =>
            {
                var rate = rates.GetValueOrDefault(TableKey(r.DatabaseName, r.SchemaName, r.TableName))?.IndexWritesPerDay;
                return (Row: r, Writes: rate, Score: PgTargetScorer.DuplicateIndexSeverity(r.IndexBytes ?? 0, rate, r.Scans));
            })
            .OrderByDescending(x => x.Score)
            .ThenByDescending(x => x.Row.IndexBytes ?? 0)
            .ThenBy(x => x.Row.DatabaseName, StringComparer.Ordinal)
            .ThenBy(x => x.Row.SchemaName, StringComparer.Ordinal)
            .ThenBy(x => x.Row.IndexName, StringComparer.Ordinal)
            .ToList();
        if (droppable.Count == 0)
            return null;

        Dictionary<string, double> Figures((DarlingPgIndexGapsReader.PgIndexGapRow Row, double? Writes, double Score) x)
        {
            var f = new Dictionary<string, double>(StringComparer.Ordinal)
            {
                [PgTargetAdvice.IndexGapOverlappingKey] = x.Row.Kind == PgIndexGapsCollector.KindOverlapping ? 1 : 0,
                [PgTargetAdvice.IndexGapPartitionedKey] = x.Row.IsPartitioned == true ? 1 : 0,
            };
            /* A size the collector could not take (a partitioned index on PostgreSQL 11 or older stores NULL) is left out, so the advice says "size unknown" and never "0 bytes" (#12137 review). */
            if (x.Row.IndexBytes is { } ib)
                f[PgTargetAdvice.IndexGapIndexBytesKey] = ib;
            if (x.Row.CoveringBytes is { } cb)
                f[PgTargetAdvice.IndexGapCoveringBytesKey] = cb;
            if (x.Row.Scans is { } s)
                f[PgTargetAdvice.IndexGapScansKey] = s;
            if (x.Row.CoveringScans is { } cs)
                f[PgTargetAdvice.IndexGapCoveringScansKey] = cs;
            if (x.Writes is { } w)
                f[PgTargetAdvice.IndexGapWritesPerDayKey] = Math.Round(w, 0);
            if (x.Row.StatsReset is { } reset && reset <= end)
                f[PgTargetAdvice.IndexGapStatsResetDaysKey] = Math.Round((end - reset).TotalDays, 1);
            return f;
        }

        string Name(DarlingPgIndexGapsReader.PgIndexGapRow r) =>
            $"{IndexName(r)}{PgTargetAdvice.IndexGapTableSeparator}{r.TableName}{PgTargetAdvice.IndexGapCoverSeparator}{r.CoveringIndexName}";

        var top = droppable[0];
        var fact = new Fact
        {
            Source = PgTargetSources.ConfigSource,
            Key = PgTargetFactKeys.DuplicateIndex,
            Value = droppable.Count,
            ServerId = serverId,
            DatabaseName = top.Row.DatabaseName,
            ObjectName = Name(top.Row),
        };
        foreach (var (key, value) in Figures(top))
            fact.Metadata[key] = value;
        /* "X in all" is a total, so it is stated only when every index in it has a stored size: a partial sum would read as the whole. */
        if (droppable.All(x => x.Row.IndexBytes is not null))
            fact.Metadata[PgTargetAdvice.IndexGapReclaimableBytesKey] = droppable.Sum(x => x.Row.IndexBytes!.Value);
        foreach (var x in droppable.Take(FactRanked.MaxObjects))
            fact.Ranked.Add(new RankedObject(Name(x.Row), x.Row.DatabaseName, x.Row.IndexBytes ?? 0, Figures(x), PgRelationName.From(x.Row.SchemaName, x.Row.IndexName)));
        return fact;
    }

    /// <summary>The fact for the unindexed foreign keys of <paramref name="rows"/>, or null when there are none. <paramref name="locks"/> is keyed by (database, table name) as <c>pg_lock_stats</c> names a relation (no schema).</summary>
    public static Fact? ForeignKeyFact(
        IEnumerable<DarlingPgIndexGapsReader.PgIndexGapRow> rows,
        IReadOnlyDictionary<(string, string, string), TableRate> rates,
        IReadOnlyDictionary<(string, string), LockWait> locks,
        int serverId)
    {
        ArgumentNullException.ThrowIfNull(rows);
        ArgumentNullException.ThrowIfNull(rates);
        ArgumentNullException.ThrowIfNull(locks);

        var foreignKeys = rows
            .Where(r => r.Kind == PgIndexGapsCollector.KindForeignKey && r.TableName is not null && r.IndexColumns is not null)
            .GroupBy(r => (r.DatabaseName, r.SchemaName, r.TableName, r.ConstraintName))
            .Select(g => g.First())
            .Select(r =>
            {
                var churn = rates.GetValueOrDefault(TableKey(r.DatabaseName, r.ReferencedSchema, r.ReferencedTable))?.KeyChangesPerDay;
                var wait = locks.GetValueOrDefault((r.DatabaseName ?? string.Empty, r.TableName ?? string.Empty));
                return (Row: r, Churn: churn, Wait: wait, Score: PgTargetScorer.FkWithoutIndexSeverity(r.TableBytes ?? 0, churn, wait is { Captures: > 0 }));
            })
            .OrderByDescending(x => x.Score)
            .ThenByDescending(x => x.Row.TableBytes ?? 0)
            .ThenBy(x => x.Row.DatabaseName, StringComparer.Ordinal)
            .ThenBy(x => x.Row.SchemaName, StringComparer.Ordinal)
            .ThenBy(x => x.Row.TableName, StringComparer.Ordinal)
            .ThenBy(x => x.Row.ConstraintName, StringComparer.Ordinal)
            .ToList();
        if (foreignKeys.Count == 0)
            return null;

        Dictionary<string, double> Figures((DarlingPgIndexGapsReader.PgIndexGapRow Row, double? Churn, LockWait? Wait, double Score) x)
        {
            var f = new Dictionary<string, double>(StringComparer.Ordinal)
            {
                [PgTargetAdvice.IndexGapPartitionedKey] = x.Row.IsPartitioned == true ? 1 : 0,
            };
            /* A size the collector could not take (a partitioned table on PostgreSQL 11 or older stores NULL) is left out, so the advice says "size unknown" and never "0 bytes" (#12137 review). */
            if (x.Row.TableBytes is { } tb)
                f[PgTargetAdvice.IndexGapTableBytesKey] = tb;
            if (x.Churn is { } c)
                f[PgTargetAdvice.IndexGapParentChurnKey] = Math.Round(c, 0);
            if (x.Wait is { Captures: > 0 } w)
            {
                f[PgTargetAdvice.IndexGapLockWaitCapturesKey] = w.Captures;
                if (w.MaxWaitMs is { } ms)
                    f[PgTargetAdvice.IndexGapLockMaxWaitMsKey] = Math.Round(ms, 0);
            }

            return f;
        }

        string Name(DarlingPgIndexGapsReader.PgIndexGapRow r) =>
            $"{r.SchemaName}.{r.TableName}{PgTargetAdvice.IndexGapColumnsOpen}{r.IndexColumns}{PgTargetAdvice.IndexGapReferenceSeparator}{r.ReferencedSchema}.{r.ReferencedTable}";

        var top = foreignKeys[0];
        var fact = new Fact
        {
            Source = PgTargetSources.ConfigSource,
            Key = PgTargetFactKeys.FkWithoutIndex,
            Value = foreignKeys.Count,
            ServerId = serverId,
            DatabaseName = top.Row.DatabaseName,
            ObjectName = Name(top.Row),
        };
        foreach (var (key, value) in Figures(top))
            fact.Metadata[key] = value;
        foreach (var x in foreignKeys.Take(FactRanked.MaxObjects))
            fact.Ranked.Add(new RankedObject(Name(x.Row), x.Row.DatabaseName, x.Row.TableBytes ?? 0, Figures(x), new PgRelationName(x.Row.SchemaName, x.Row.TableName!, x.Row.IndexColumns)));
        return fact;
    }
}

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// The newest <c>pg_table_bloat_stats</c> samples for the wanted tables, differenced like
    /// <c>DarlingPgTableBloatReader.PgTableCountersSql</c> (positive differences summed, so a counter that went down after a reset adds
    /// nothing), over only samples that carry the counters (rows stored before V367 hold none), with the seconds of the counted steps. A step
    /// to another node of a cluster counts neither rows nor seconds, and a table with no counted step has NULL in every figure.
    /// $1 server_id, $2/$3 window (naive UTC), $4/$5/$6 database, schema and table names, position by position.
    /// </summary>
    internal const string IndexGapsTableRatesSql = @"
WITH wanted AS (
    SELECT database_name, schema_name, table_name
    FROM unnest($4::text[], $5::text[], $6::text[]) AS w(database_name, schema_name, table_name)
),
" + PostmasterRestart.NodeChangesCte + @",
sampled AS (
    SELECT t.database_name, t.schema_name, t.table_name, t.collection_time,
           LAG(t.collection_time) OVER series AS previous_time,
           t.n_tup_ins     - LAG(t.n_tup_ins)     OVER series AS c_ins,
           t.n_tup_upd     - LAG(t.n_tup_upd)     OVER series AS c_upd,
           t.n_tup_del     - LAG(t.n_tup_del)     OVER series AS c_del,
           t.n_tup_hot_upd - LAG(t.n_tup_hot_upd) OVER series AS c_hot
    FROM pg_table_bloat_stats AS t
    JOIN wanted AS w
      ON  w.database_name IS NOT DISTINCT FROM t.database_name
      AND w.schema_name   IS NOT DISTINCT FROM t.schema_name
      AND w.table_name    IS NOT DISTINCT FROM t.table_name
    WHERE t.server_id = $1
    AND   t.collection_time >  $2
    AND   t.collection_time <= $3
    AND   t.n_tup_ins IS NOT NULL
    WINDOW series AS (PARTITION BY t.database_name, t.schema_name, t.table_name ORDER BY t.collection_time)
),
steps AS (
    SELECT s.*, " + PostmasterRestart.NotAcrossNodesSql + @" AS counts
    FROM sampled AS s
)
SELECT database_name, schema_name, table_name,
       CAST(SUM(CASE WHEN c_ins < 0 THEN 0 ELSE c_ins END) FILTER (WHERE counts) AS bigint) AS n_tup_ins,
       CAST(SUM(CASE WHEN c_upd < 0 THEN 0 ELSE c_upd END) FILTER (WHERE counts) AS bigint) AS n_tup_upd,
       CAST(SUM(CASE WHEN c_del < 0 THEN 0 ELSE c_del END) FILTER (WHERE counts) AS bigint) AS n_tup_del,
       CAST(SUM(CASE WHEN c_hot < 0 THEN 0 ELSE c_hot END) FILTER (WHERE counts) AS bigint) AS n_tup_hot_upd,
       CAST(EXTRACT(EPOCH FROM SUM(collection_time - previous_time) FILTER (WHERE counts)) AS double precision) AS span_seconds
FROM steps
GROUP BY database_name, schema_name, table_name";

    /// <summary>
    /// #12137: <c>PG_DUPLICATE_INDEX</c> and <c>PG_FK_WITHOUT_INDEX</c>. Reads the newest <c>pg_index_gaps</c> capture of the last
    /// <see cref="PgIndexGapsFinding.WindowHours"/> hours ending at the window's end (a run that found nothing stores no row), then the write
    /// rates of the named tables and lock waits on the referencing tables. A failed side read costs only that figure.
    /// </summary>
    private async Task ReadIndexGapsFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            var end = context.TimeRangeEnd;
            var rows = await DarlingPgIndexGapsReader.ReadAsync(
                _postgres, context.ServerId, end.AddHours(-PgIndexGapsFinding.WindowHours), end, null, null, context.CancellationToken);
            if (rows.Count == 0)
                return;

            var droppable = rows.Where(r => r.Kind != PgIndexGapsCollector.KindForeignKey && r.Droppable == true)
                .Select(r => PgIndexGapsFinding.TableKey(r.DatabaseName, r.SchemaName, r.TableName));
            var parents = rows.Where(r => r.Kind == PgIndexGapsCollector.KindForeignKey)
                .Select(r => PgIndexGapsFinding.TableKey(r.DatabaseName, r.ReferencedSchema, r.ReferencedTable));
            var wanted = droppable.Concat(parents).Distinct().ToList();

            var rates = new Dictionary<(string, string, string), PgIndexGapsFinding.TableRate>();
            if (wanted.Count > 0)
            {
                try
                {
                    await ReadIndexGapRatesAsync(context, end, wanted, rates);
                }
                catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
                {
                    rates.Clear();
                    ReportCollectionFailure(ex, context);
                }
            }

            var locks = new Dictionary<(string, string), PgIndexGapsFinding.LockWait>();
            if (rows.Any(r => r.Kind == PgIndexGapsCollector.KindForeignKey))
            {
                try
                {
                    var stats = await DarlingPgLockStatsReader.GetPgLockStatsAsync(
                        _postgres, context.ServerId, end.AddHours(-PgIndexGapsFinding.LockLookbackHours), end, 500, context.CancellationToken);
                    foreach (var s in stats.Where(s => !s.Granted && s.RelationName is not null && s.Captures > 0))
                    {
                        var key = (s.DatabaseName ?? string.Empty, s.RelationName!);
                        locks[key] = locks.TryGetValue(key, out var seen)
                            ? new PgIndexGapsFinding.LockWait(Math.Max(seen.Captures, s.Captures), seen.MaxWaitMs is { } a && s.MaxWaitMs is { } b ? Math.Max(a, b) : seen.MaxWaitMs ?? s.MaxWaitMs)
                            : new PgIndexGapsFinding.LockWait(s.Captures, s.MaxWaitMs);
                    }
                }
                catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
                {
                    locks.Clear();
                    ReportCollectionFailure(ex, context);
                }
            }

            if (PgIndexGapsFinding.DuplicateFact(rows, rates, end, context.ServerId) is { } duplicate)
                facts.Add(duplicate);
            if (PgIndexGapsFinding.ForeignKeyFact(rows, rates, locks, context.ServerId) is { } foreignKey)
                facts.Add(foreignKey);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }

    private async Task ReadIndexGapRatesAsync(
        AnalysisContext context, DateTime end, List<(string Database, string Schema, string Table)> wanted,
        Dictionary<(string, string, string), PgIndexGapsFinding.TableRate> rates)
    {
        await using var command = _postgres.CreateCommand(IndexGapsTableRatesSql);
        command.CommandTimeout = PgFactCollector.FactCommandTimeoutSeconds;
        command.Parameters.AddWithValue(context.ServerId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(end.AddDays(-PgIndexGapsFinding.CounterLookbackDays), DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, wanted.Select(w => w.Database).ToArray());
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, wanted.Select(w => w.Schema).ToArray());
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, wanted.Select(w => w.Table).ToArray());
        await using var reader = await command.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            /* A table with a single sample has no difference: every sum is NULL and it has no rate. */
            if (reader.IsDBNull(3) || reader.IsDBNull(4) || reader.IsDBNull(5) || reader.IsDBNull(7))
                continue;
            rates[PgIndexGapsFinding.TableKey(
                reader.IsDBNull(0) ? null : reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetString(2))] =
                new PgIndexGapsFinding.TableRate(
                    reader.GetInt64(3), reader.GetInt64(4), reader.GetInt64(5), reader.IsDBNull(6) ? 0 : reader.GetInt64(6), reader.GetDouble(7));
        }
    }
}
