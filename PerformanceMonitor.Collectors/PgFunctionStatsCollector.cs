/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Calls and time per function from <c>pg_stat_user_functions</c> (#12757), one fan-out connection per database. The counters are cumulative and the read
/// differences them. The view is empty unless <c>track_functions</c> is <c>pl</c> or <c>all</c>. Function bodies are never read.
/// </summary>
public sealed class PgFunctionStatsCollector : PostgresCollectorDefinitionBase<PgFunctionStatsCollector.Row>
{
    public static PgFunctionStatsCollector Instance { get; } = new();

    private PgFunctionStatsCollector()
    {
    }

    /// <summary>
    /// The most functions kept per database by each of total time and self time, so a database holds at most twice this per capture. A schema can hold many
    /// thousands of functions, and storing them all every few minutes costs far more than the long tail that takes no time is worth. Both orders are kept
    /// because a thin wrapper ranks high by total time and low by self time.
    /// </summary>
    internal const int TopFunctionsPerOrder = 200;

    public readonly record struct Row(
        string DatabaseName,
        long FunctionOid,
        string SchemaName,
        string FunctionName,
        string IdentityArguments,
        string LanguageName,
        long Calls,
        double TotalTimeMs,
        double SelfTimeMs,
        DateTime? StatsReset);

    internal static readonly string QueryText = $"""
        WITH f AS
        (
            SELECT
                s.funcid,
                s.schemaname,
                s.funcname,
                s.calls,
                s.total_time,
                s.self_time,
                row_number() OVER (ORDER BY s.total_time DESC, s.funcid) AS by_total,
                row_number() OVER (ORDER BY s.self_time DESC, s.funcid) AS by_self
            FROM pg_catalog.pg_stat_user_functions AS s
        )
        SELECT
            current_database()::text,
            f.funcid::bigint,
            f.schemaname::text,
            f.funcname::text,
            pg_catalog.pg_get_function_identity_arguments(f.funcid),
            l.lanname::text,
            f.calls::bigint,
            f.total_time::double precision,
            f.self_time::double precision,
            ((SELECT d.stats_reset FROM pg_catalog.pg_stat_database AS d
              WHERE d.datname = current_database()) AT TIME ZONE 'UTC')
        FROM f
        JOIN pg_catalog.pg_proc AS p
          ON p.oid = f.funcid
        JOIN pg_catalog.pg_language AS l
          ON l.oid = p.prolang
        WHERE f.by_total <= {TopFunctionsPerOrder}
        OR    f.by_self <= {TopFunctionsPerOrder}
        """;

    public override string Name => "pg_function_stats";

    public override string TargetTable => "pg_function_stats";

    /// <summary>Darling only: Lite does not collect it (#12757).</summary>
    public override bool IsDarlingOnly => true;

    /// <summary>Every PostgreSQL target: a standby counts the functions that run on it.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) => true;

    /// <summary>Per-database: the view shows the connected database only.</summary>
    public override bool RunsPerDatabase(CollectorTargetInfo target) => true;

    public override CollectorQuery BuildQuery(CollectorContext context) => new(QueryText);

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("function_oid", CollectorColumnType.BigInt),
        new CollectorColumn("schema_name", CollectorColumnType.Varchar),
        new CollectorColumn("function_name", CollectorColumnType.Varchar),
        new CollectorColumn("identity_arguments", CollectorColumnType.Varchar),
        new CollectorColumn("language_name", CollectorColumnType.Varchar),
        new CollectorColumn("calls", CollectorColumnType.BigInt),
        new CollectorColumn("total_time_ms", CollectorColumnType.Double),
        new CollectorColumn("self_time_ms", CollectorColumnType.Double),
        new CollectorColumn("stats_reset", CollectorColumnType.Timestamp),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                reader.GetString(0),
                reader.GetInt64(1),
                reader.GetString(2),
                reader.GetString(3),
                reader.IsDBNull(4) ? string.Empty : reader.GetString(4),
                reader.GetString(5),
                reader.GetInt64(6),
                reader.GetDouble(7),
                reader.GetDouble(8),
                reader.IsDBNull(9) ? null : reader.GetDateTime(9)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.DatabaseName)
            .Value(row.FunctionOid)
            .Value(row.SchemaName)
            .Value(row.FunctionName)
            .Value(row.IdentityArguments)
            .Value(row.LanguageName)
            .Value(row.Calls)
            .Value(row.TotalTimeMs)
            .Value(row.SelfTimeMs)
            .Value(row.StatsReset);
    }
}
