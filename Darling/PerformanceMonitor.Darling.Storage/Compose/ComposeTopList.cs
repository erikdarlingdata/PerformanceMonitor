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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #13613: a ranked panel by database and query hash, answered from the stored top lists (<see cref="QueryStatsTopLists"/>) and a few looked-up pairs.
/// The rows equal those of the compiled statement: a pair is left out only when the lists' cuts prove it is not in the top. Without that proof
/// <see cref="TryReadAsync"/> gives null and the compiled statement answers.
/// </summary>
internal sealed record ComposeTopListRead
{
    /// <summary>A list holds <see cref="QueryStatsTopLists.PairsPerMeasure"/> pairs per measure. A limit near that leaves no pairs to prove the rank with.</summary>
    internal const int MaxLimit = 200;

    /// <summary>The newest days whose io daily rows the refresh policy can still change.</summary>
    private const int RefreshedDays = 5;

    private static readonly TimeSpan s_day = TimeSpan.FromDays(1);

    public required DateTime EndUtc { get; init; }

    /// <summary>The compiled statement's last arm reads raw rows, which include the window's end.</summary>
    public required bool IncludesEnd { get; init; }

    public required DateTime NowUtc { get; init; }

    /// <summary>The arms before <see cref="FirstDay"/>, all inside the day before it.</summary>
    public required IReadOnlyList<ComposeRollupLeg> Head { get; init; }

    /// <summary>The first day read whole, and the end of the days the io daily holds as the io hourly does.</summary>
    public required DateTime FirstDay { get; init; }
    public required DateTime DaysEnd { get; init; }

    /// <summary>Raw holds every row from here on.</summary>
    public required DateTime RawFromUtc { get; init; }

    public required int Limit { get; init; }

    /// <summary>The raw columns summed. The first one ranks.</summary>
    public required IReadOnlyList<string> DeltaColumns { get; init; }

    /// <summary>The compiled statement's own value expressions, over <c>*_sum</c> columns under the fact alias, each with its output name.</summary>
    public required IReadOnlyList<string> Values { get; init; }

    /// <summary>The two dimensions' source columns and output names, in the panel's order.</summary>
    public required IReadOnlyList<(string Column, string Name)> Dimensions { get; init; }

    private IEnumerable<string> Bases => DeltaColumns.Select(c => ComposeHybridColumns.Measures[c]);

    private string RankBase => ComposeHybridColumns.Measures[DeltaColumns[0]];

    /// <summary>The first day whose list is used. The day of the head needs one: its whole-day sums and its cut bound the head's sums.</summary>
    private DateTime FirstList => Head.Count == 0 ? FirstDay : FirstDay - s_day;

    /// <summary>The read for a compiled panel, or null when the lists cannot answer it. <paramref name="valueOf"/> builds the select list's value.</summary>
    public static ComposeTopListRead? For(
        PanelPlan plan, ComposeRunContext context, ComposeRollupEdges? edges, Func<ComposeMeasure, ComposeAggregate, string, string> valueOf)
    {
        var limit = plan.TopNDefaulted ? plan.TopN + 1 : plan.TopN;
        if (plan.Mode != PanelMode.Ranked
            || limit is < 1 or > MaxLimit
            || plan.Filters.Count > 0
            || context.Servers is { Count: > 0 }
            || context.AuthorizedServerIds is not null
            || plan.GroupBy.Count != 2
            || !plan.GroupBy.Any(d => IsDimension(d, "database_name"))
            || !plan.GroupBy.Any(d => IsDimension(d, "query_hash"))
            || edges is not { Legs: { } legs, KeepsUnmeasuredRows: false, CountedToUtc: null }
            || context.Coverage.RawOldestOf("query_stats") is not DateTime rawOldest)
        {
            return null;
        }

        var measures = new List<(ComposeMeasure Measure, ComposeAggregate Aggregate, string Unit)> { (plan.Measure, plan.Aggregate, plan.Unit) };
        if (plan.Overlay is { } overlay)
        {
            measures.Add((overlay.Measure, overlay.Aggregate, overlay.Unit));
        }

        if (!measures.All(m => IsListedSum(m.Measure, m.Aggregate)))
        {
            return null;
        }

        var at = legs.ToList().FindIndex(l => l.Grain == s_day);
        if (at < 0
            || legs[at] is not { FromClause: { } clause } days
            || !string.Equals(clause, $"{PgSchemaGenerator.CollectSchema}.{TimescaleSupport.QueryStatsIoDailyView} AS {ComposeRoute.FactAlias}", StringComparison.Ordinal)
            || days.FromUtc.TimeOfDay != TimeSpan.Zero
            || days.ToUtc.TimeOfDay != TimeSpan.Zero
            || days.ToUtc - days.FromUtc < 2 * s_day)
        {
            return null;
        }

        /* One list bounds the head, so the head is part of one day. Past the days the lists and raw count every row, so the arms there have no gap. */
        if ((at > 0 && legs[0].FromUtc <= days.FromUtc - s_day)
            || legs[^1].ToUtc != context.EndUtc
            || Enumerable.Range(at + 1, legs.Count - at - 1).Any(i => legs[i].FromUtc != legs[i - 1].ToUtc))
        {
            return null;
        }

        var retained = context.NowUtc - TimescaleSupport.RawRetentionSpan;
        return new ComposeTopListRead
        {
            EndUtc = context.EndUtc,
            IncludesEnd = legs[^1].IncludesEnd,
            NowUtc = context.NowUtc,
            Head = legs.Take(at).ToList(),
            FirstDay = days.FromUtc,
            DaysEnd = days.ToUtc,
            RawFromUtc = rawOldest > retained ? rawOldest : retained,
            Limit = limit,
            DeltaColumns = measures.Select(m => m.Measure.DeltaColumn!).Distinct(StringComparer.Ordinal).ToList(),
            Values = measures.Select((m, i) => valueOf(m.Measure, m.Aggregate, m.Unit) + (i == 0 ? " AS value" : " AS value2")).ToList(),
            Dimensions = plan.GroupBy.Select(d => (d.Column, d.Name)).ToList(),
        };
    }

    private static bool IsDimension(ComposeDimension dimension, string column) =>
        !dimension.ViaModuleJoin && string.Equals(dimension.Column, column, StringComparison.Ordinal);

    private static bool IsListedSum(ComposeMeasure measure, ComposeAggregate aggregate) =>
        aggregate == ComposeAggregate.Sum
        && measure.Kind != MeasureKind.Ratio
        && measure.Archetype == MeasureArchetype.Cumulative
        && string.Equals(measure.SourceTable, "query_stats", StringComparison.Ordinal)
        && measure.DeltaColumn is { } delta
        && ComposeHybridColumns.Measures.ContainsKey(delta);

    /// <summary>The panel's rows and the statement that gave them, or null when the lists do not prove the answer.</summary>
    public async Task<(JsonArray Rows, string Sql)?> TryReadAsync(NpgsqlDataSource postgres, int clientDeadlineSeconds, CancellationToken cancellationToken)
    {
        await using var connection = await ComposePanelRunner.OpenComposeConnectionAsync(postgres, cancellationToken);
        await using var transaction = await ComposePanelRunner.BeginComposeReadOnlyTransactionAsync(connection, cancellationToken);
        try
        {
            /* A missing table would end the transaction with an error. */
            await using (var exists = new NpgsqlCommand(
                $"SELECT to_regclass('{PgSchemaGenerator.CollectSchema}.{QueryStatsTopLists.ListTable}') IS NOT NULL", connection, transaction) { CommandTimeout = clientDeadlineSeconds })
            {
                if (await exists.ExecuteScalarAsync(cancellationToken) is not true)
                {
                    return null;
                }
            }

            if (await FindSoFarAsync(connection, transaction, clientDeadlineSeconds, cancellationToken) is not { } soFar)
            {
                return null;
            }

            var proofArgs = new Args();
            await using (var proof = new NpgsqlCommand(ProofSql(soFar.Bucket, proofArgs), connection, transaction) { CommandTimeout = clientDeadlineSeconds })
            {
                proofArgs.AddTo(proof);
                if (await proof.ExecuteScalarAsync(cancellationToken) is not true)
                {
                    return null;
                }
            }

            var readArgs = new Args();
            var sql = ReadSql(soFar.Bucket, soFar.Through, readArgs);
            await using var command = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = clientDeadlineSeconds };
            readArgs.AddTo(command);
            return await ReadRowsAsync(command, cancellationToken) is { } rows ? (rows, sql) : null;
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
        {
            return null;
        }
        catch (NpgsqlException ex) when (ex.InnerException is TimeoutException)
        {
            throw new ComposePanelRunner.ComposeStatementClientTimeoutException(ex);
        }
    }

    /// <summary>The rows without the last column, which is false when a pair with a NULL key could be in the top. The joins drop such a pair.</summary>
    private static async Task<JsonArray?> ReadRowsAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        var rows = new JsonArray();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var exact = reader.FieldCount - 1;
            if (reader.IsDBNull(exact) || !reader.GetBoolean(exact))
            {
                return null;
            }

            var row = new JsonObject();
            for (var i = 0; i < exact; i++)
            {
                row[reader.GetName(i)] = reader.IsDBNull(i) ? null : ComposePanelRunner.BucketAwareJson(reader.GetName(i), reader.GetValue(i));
            }

            rows.Add(row);
        }

        return rows.Count == 0 ? null : rows;
    }

    /// <summary>The bounds of the so-far list, or null unless it and a list for every day before it cover the window and are fresh.</summary>
    private async Task<(DateTime Bucket, DateTime Through)?> FindSoFarAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int clientDeadlineSeconds, CancellationToken cancellationToken)
    {
        var args = new Args();
        await using var command = new NpgsqlCommand(
            $"SELECT so_far, bucket, through_at, built_at FROM {PgSchemaGenerator.CollectSchema}.{QueryStatsTopLists.ListTable} WHERE bucket >= {args.At(FirstList)}",
            connection, transaction) { CommandTimeout = clientDeadlineSeconds };
        args.AddTo(command);

        var days = new Dictionary<DateTime, DateTime>();
        (DateTime Bucket, DateTime Through, DateTime BuiltAt)? newest = null;
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                var bucket = reader.GetDateTime(1);
                if (!reader.GetBoolean(0))
                {
                    days[bucket] = reader.GetDateTime(3);
                }
                else if (newest is null || bucket > newest.Value.Bucket)
                {
                    newest = (bucket, reader.GetDateTime(2), reader.GetDateTime(3));
                }
            }
        }

        /* A so-far list that starts past the io daily's settled days leaves a day whose list and hours can differ. */
        if (newest is not { } soFar
            || soFar.BuiltAt < NowUtc - QueryStatsTopLists.SoFarMaxAge
            || soFar.Bucket < FirstDay + 2 * s_day
            || soFar.Bucket > DaysEnd
            || soFar.Through > EndUtc
            || soFar.Through < RawFromUtc)
        {
            return null;
        }

        for (var day = FirstList; day < soFar.Bucket; day += s_day)
        {
            if (!days.TryGetValue(day, out var builtAt)
                || (day >= NowUtc.Date.AddDays(-RefreshedDays) && builtAt < NowUtc - QueryStatsTopLists.RefreshedDayMaxAge))
            {
                return null;
            }
        }

        return (soFar.Bucket, soFar.Through);
    }

    /// <summary>The lists the read uses. A day list and the so-far list can both exist for one bucket.</summary>
    private string UsedLists(DateTime soFarBucket, Args args) =>
        $"((NOT so_far AND bucket >= {args.At(FirstList)} AND bucket < {args.At(soFarBucket)}) OR (so_far AND bucket = {args.At(soFarBucket)}))";

    /// <summary>True when the lists alone hold enough pairs whose sums are above the most that a pair on no list can have.</summary>
    private string ProofSql(DateTime soFarBucket, Args args)
    {
        var used = UsedLists(soFarBucket, args);
        return $@"SELECT coalesce(
    (SELECT sum({RankBase}_cut) FROM {PgSchemaGenerator.CollectSchema}.{QueryStatsTopLists.ListTable} WHERE {used})
    < (SELECT coalesce(sum({RankBase}_sum), 0) AS low FROM {PgSchemaGenerator.CollectSchema}.{QueryStatsTopLists.PairTable} WHERE {used} AND bucket >= {args.At(FirstDay)}
       GROUP BY database_name, query_hash ORDER BY low DESC OFFSET {Number(Limit - 1)} LIMIT 1), false)";
    }

    /// <summary>
    /// The read. <c>lb</c> bounds each listed pair from below and above, <c>f</c> is the lowest sum that is surely in the top, <c>cand</c> the pairs that
    /// can reach it, <c>lc</c> their listed days (so the search for missing days stays
    /// small under any plan), and <c>r</c> every part of their exact sums: listed, tail, looked up on the days that do not list them, and head.
    /// </summary>
    private string ReadSql(DateTime soFarBucket, DateTime through, Args args)
    {
        const string Collect = PgSchemaGenerator.CollectSchema;
        var used = UsedLists(soFarBucket, args);
        var firstDay = args.At(FirstDay);
        var w = RankBase + "_sum";
        string Sums(string prefix) => string.Join(", ", Bases.Select(b => $"{prefix}{b}_sum"));

        var arms = new List<string>
        {
            $"SELECT db, q, {Sums("")} FROM lc WHERE d >= {firstDay}",
            $"SELECT cand.db, cand.q, {Sums("t.")} FROM cand JOIN t ON t.db = cand.db AND t.q = cand.q",
        };

        string MissArm(string view, DateTime day, DateTime to) =>
            $"SELECT database_name AS db, query_hash AS q, {args.At(day)} AS d, {Sums("")} FROM {Collect}.{view}"
            + $" WHERE bucket >= {args.At(day)} AND bucket < {args.At(to)} AND sample_count IS NOT NULL"
            + $" AND query_hash = ANY (ARRAY(SELECT DISTINCT q FROM miss WHERE d = {args.At(day)}))";
        var misses = new List<string>();
        for (var day = FirstDay; day < soFarBucket; day += s_day)
        {
            misses.Add(MissArm(TimescaleSupport.QueryStatsIoDailyView, day, day + s_day));
        }

        misses.Add(MissArm(TimescaleSupport.QueryStatsIoHourlyView, soFarBucket, through));
        arms.Add($"SELECT miss.db, miss.q, {Sums("a.")} FROM miss JOIN (\n    {string.Join("\n    UNION ALL ", misses)}\n  ) AS a ON a.d = miss.d AND a.db = miss.db AND a.q = miss.q");

        if (Head.Count > 0)
        {
            const string F = ComposeRoute.FactAlias;
            var head = Head.Select(leg =>
            {
                var (time, sums, from, extra) = leg.FromClause is { } clause
                    ? (ComposeRoute.CaggTimeColumn, Sums(F + "."), clause, "")
                    : ("collection_time", RawColumns(), $"{Collect}.query_stats AS {F}", $" AND {F}.{ComposeCompiler.MeasuredDeltaPredicate}");
                return $"SELECT {F}.database_name AS db, {F}.query_hash AS q, {sums} FROM {from} WHERE {F}.{time} >= {args.At(leg.FromUtc)} AND {F}.{time} < {args.At(leg.ToUtc)}{extra}"
                    + $" AND {F}.query_hash = ANY (ARRAY(SELECT DISTINCT q FROM cand))";
            });
            arms.Add($"SELECT cand.db, cand.q, {Sums("h.")} FROM cand JOIN (\n    {string.Join("\n    UNION ALL ", head)}\n  ) AS h ON h.db = cand.db AND h.q = cand.q");
        }

        string RawColumns() => string.Join(", ", DeltaColumns.Select(c => $"CAST({ComposeRoute.FactAlias}.{c} AS numeric) AS {ComposeHybridColumns.Measures[c]}_sum"));
        var tail = string.Join(", ", DeltaColumns.Select(c => $"sum(CAST({c} AS numeric)) AS {ComposeHybridColumns.Measures[c]}_sum"));
        string Key(string column) => column == "query_hash" ? "q" : "db";
        var dims = string.Join(", ", Dimensions.Select(d => $"{ComposeRoute.FactAlias}.{Key(d.Column)} AS {d.Name}"));

        return $@"WITH l AS MATERIALIZED (SELECT bucket AS d, database_name AS db, query_hash AS q, {Sums("")} FROM {Collect}.{QueryStatsTopLists.PairTable} WHERE {used}),
c AS MATERIALIZED (SELECT bucket AS d, {RankBase}_cut AS cut FROM {Collect}.{QueryStatsTopLists.ListTable} WHERE {used}),
k AS MATERIALIZED (SELECT sum(cut) AS s FROM c),
t AS MATERIALIZED (SELECT database_name AS db, query_hash AS q, {tail} FROM {Collect}.query_stats
  WHERE collection_time >= {args.At(through)} AND collection_time {(IncludesEnd ? "<=" : "<")} {args.At(EndUtc)} AND {ComposeCompiler.MeasuredDeltaPredicate} GROUP BY 1, 2),
ls AS MATERIALIZED (SELECT l.db, l.q, coalesce(sum(l.{w}) FILTER (WHERE l.d >= {firstDay}), 0) AS low, coalesce(sum(l.{w}), 0) - sum(c.cut) + (SELECT s FROM k) AS high
  FROM l JOIN c ON c.d = l.d GROUP BY 1, 2),
lb AS MATERIALIZED (SELECT ls.db, ls.q, ls.low + coalesce(t.{w}, 0) AS low, ls.high + coalesce(t.{w}, 0) AS high FROM ls LEFT JOIN t ON t.db = ls.db AND t.q = ls.q),
f AS MATERIALIZED (SELECT low AS floor FROM lb ORDER BY low DESC OFFSET {Number(Limit - 1)} LIMIT 1),
cand AS MATERIALIZED (SELECT db, q FROM lb WHERE high >= (SELECT floor FROM f)
  UNION ALL SELECT t.db, t.q FROM t WHERE t.{w} >= (SELECT floor FROM f) - (SELECT s FROM k) AND NOT EXISTS (SELECT 1 FROM ls WHERE ls.db = t.db AND ls.q = t.q)),
lc AS MATERIALIZED (SELECT l.d, l.db, l.q, {Sums("l.")} FROM cand JOIN l ON l.db = cand.db AND l.q = cand.q),
miss AS MATERIALIZED (SELECT cand.db, cand.q, c.d FROM cand CROSS JOIN c
  WHERE c.d >= {firstDay} AND NOT EXISTS (SELECT 1 FROM lc WHERE lc.d = c.d AND lc.db = cand.db AND lc.q = cand.q)),
r AS (
  {string.Join("\n  UNION ALL ", arms)})
SELECT {dims}, {string.Join(", ", Values)}, (SELECT bool_and(db IS NOT NULL AND q IS NOT NULL) FROM cand) AS exact
FROM r AS {ComposeRoute.FactAlias}
GROUP BY {ComposeRoute.FactAlias}.db, {ComposeRoute.FactAlias}.q
ORDER BY value DESC NULLS LAST, {string.Join(", ", Dimensions.Select(d => d.Name))}
LIMIT {Number(Limit)}";
    }

    private static string Number(int value) => value.ToString(CultureInfo.InvariantCulture);

    /// <summary>The instants a statement binds, each once.</summary>
    private sealed class Args
    {
        private readonly List<DateTime> _instants = [];

        public string At(DateTime instant)
        {
            var at = _instants.IndexOf(instant);
            if (at < 0)
            {
                at = _instants.Count;
                _instants.Add(instant);
            }

            return "$" + Number(at + 1);
        }

        public void AddTo(NpgsqlCommand command)
        {
            foreach (var instant in _instants)
            {
                command.Parameters.Add(new NpgsqlParameter { Value = DateTime.SpecifyKind(instant, DateTimeKind.Unspecified), NpgsqlDbType = NpgsqlDbType.Timestamp });
            }
        }
    }
}
