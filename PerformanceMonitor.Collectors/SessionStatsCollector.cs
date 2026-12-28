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
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Per-application session statistics from sys.dm_exec_sessions, grouped by program_name. Extracted verbatim from Lite's
/// RemoteCollectorService.SessionStats.cs.
/// <para>On Azure SQL Database one run reads every database and stores one row per program over all of them.</para>
/// </summary>
public sealed class SessionStatsCollector : CollectorDefinitionBase<SessionStatsCollector.Row>
{
    public static SessionStatsCollector Instance { get; } = new();

    private SessionStatsCollector()
    {
    }

    public readonly record struct Row(
        string ProgramName,
        long ConnectionCount,
        int RunningCount,
        int SleepingCount,
        int DormantCount,
        long? TotalCpuTimeMs,
        long? TotalReads,
        long? TotalWrites,
        long? TotalLogicalReads);

    private const string IsolationLevel = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;
";

    private const string CountsText = $@"
SELECT /* PerformanceMonitorLite */
    program_name =
        ISNULL(des.program_name, N''),
    connection_count =
        COUNT_BIG(*),
    running_count =
        SUM
        (
            CASE
                WHEN des.status = N'running'
                THEN 1
                ELSE 0
            END
        ),
    sleeping_count =
        SUM
        (
            CASE
                WHEN des.status = N'sleeping'
                THEN 1
                ELSE 0
            END
        ),
    dormant_count =
        SUM
        (
            CASE
                WHEN des.status = N'dormant'
                THEN 1
                ELSE 0
            END
        ),
    total_cpu_time_ms =
        SUM(des.cpu_time),
    total_reads =
        SUM(des.reads),
    total_writes =
        SUM(des.writes),
    total_logical_reads =
        SUM(des.logical_reads)
FROM sys.dm_exec_sessions AS des
WHERE des.session_id > 50
AND   des.is_user_process = 1
AND   des.program_name IS NOT NULL
AND   des.program_name <> N''
AND   des.program_name NOT LIKE N'{PerformanceMonitor.Common.MonitorApplicationNames.SqlProgramNameLikePattern}'
GROUP BY
    des.program_name
ORDER BY
    COUNT_BIG(*) DESC
OPTION(RECOMPILE);";

    private const string QueryText = IsolationLevel + CountsText;

    private const string AzureQueryText = IsolationLevel + AzureSessionVisibility.CheckSql + CountsText;

    public override string Name => "session_stats";

    public override string TargetTable => "session_stats";

    /// <summary>
    /// Azure SQL Database shows only the connected database's sessions, so the statement runs once in each database (#13667).
    /// A server added with a database name has a list of that one database.
    /// </summary>
    public override bool RunsPerDatabase(CollectorTargetInfo target) => target.IsAzureSqlDb;

    /// <summary>A pass over many databases stops starting new ones here, and its note says so. The first database is always read.</summary>
    public override TimeSpan? PassWallClockBudget => TimeSpan.FromSeconds(40);

    /// <summary>The databases of one pass are added up, so they are one write.</summary>
    public override bool StoresPassAsOneBatch => true;

    /// <summary>A database this pass did not read counts with its last rows.</summary>
    public override bool CompletesPartialPass => true;

    /// <summary>A database monitored as its own server is counted there.</summary>
    public override bool SkipsSeparatelyMonitoredDatabases => true;

    /// <summary>
    /// One row per program over all databases, largest first as in the statement. Names compare without case, as the server
    /// collation of Azure SQL Database does. A sum is NULL only when it is NULL in every database.
    /// </summary>
    public override List<Row> MergePassRows(List<Row> rows) =>
        rows.GroupBy(r => r.ProgramName, StringComparer.OrdinalIgnoreCase)
            .Select(g => new Row(
                g.Key,
                g.Sum(r => r.ConnectionCount),
                g.Sum(r => r.RunningCount),
                g.Sum(r => r.SleepingCount),
                g.Sum(r => r.DormantCount),
                SumOrNull(g.Select(r => r.TotalCpuTimeMs)),
                SumOrNull(g.Select(r => r.TotalReads)),
                SumOrNull(g.Select(r => r.TotalWrites)),
                SumOrNull(g.Select(r => r.TotalLogicalReads))))
            .OrderByDescending(r => r.ConnectionCount)
            .ToList();

    /* Enumerable.Sum over nullable values answers 0, not NULL, when every value is NULL. */
    private static long? SumOrNull(IEnumerable<long?> values) =>
        values.Aggregate((long?)null, (sum, value) => value is null ? sum : (sum ?? 0) + value);

    /// <summary>
    /// When the first run counted the sessions of every database of an Azure SQL Database server added without a database name.
    /// Its earlier rows hold the sessions of <c>master</c> alone, so a baseline starts here (#13667).
    /// </summary>
    public const string AllDatabasesSinceKey = "all_databases_since";

    /// <summary>The stored time of <see cref="AllDatabasesSinceKey"/> for server $1, on both stores.</summary>
    public const string AllDatabasesSinceSql = @"
SELECT state_value
FROM collector_state
WHERE server_id = $1
AND   collector_name = 'session_stats'
AND   state_key = 'all_databases_since'";

    /* Both stores keep microseconds, so the text equals the first run's stored collection_time. */
    private const string SinceFormat = "yyyy-MM-ddTHH:mm:ss.ffffff";

    /// <summary>The later of <paramref name="windowStart"/> and the time <see cref="AllDatabasesSinceSql"/> answered, if it answered one.</summary>
    public static DateTime BaselineStart(DateTime windowStart, object? stateValue) =>
        DateTime.TryParseExact(stateValue as string, SinceFormat, CultureInfo.InvariantCulture, DateTimeStyles.None, out var since) && since > windowStart
            ? DateTime.SpecifyKind(since, windowStart.Kind)
            : windowStart;

    public override IReadOnlyList<string> StateKeys { get; } = [AllDatabasesSinceKey];

    public override CollectorQuery BuildQuery(CollectorContext context)
    {
        if (context.AzureRegistrationIsLogicalServer && !context.State.ContainsKey(AllDatabasesSinceKey))
        {
            context.PendingState[AllDatabasesSinceKey] = context.CollectionTime.ToString(SinceFormat, CultureInfo.InvariantCulture);
        }

        return new(context.Target.IsAzureSqlDb ? AzureQueryText : QueryText);
    }

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("program_name", CollectorColumnType.Varchar),
        new CollectorColumn("connection_count", CollectorColumnType.BigInt),
        new CollectorColumn("running_count", CollectorColumnType.Integer),
        new CollectorColumn("sleeping_count", CollectorColumnType.Integer),
        new CollectorColumn("dormant_count", CollectorColumnType.Integer),
        new CollectorColumn("total_cpu_time_ms", CollectorColumnType.BigInt),
        new CollectorColumn("total_reads", CollectorColumnType.BigInt),
        new CollectorColumn("total_writes", CollectorColumnType.BigInt),
        new CollectorColumn("total_logical_reads", CollectorColumnType.BigInt),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                reader.GetString(0),
                Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture),
                Convert.ToInt32(reader.GetValue(2), CultureInfo.InvariantCulture),
                Convert.ToInt32(reader.GetValue(3), CultureInfo.InvariantCulture),
                Convert.ToInt32(reader.GetValue(4), CultureInfo.InvariantCulture),
                reader.IsDBNull(5) ? null : Convert.ToInt64(reader.GetValue(5), CultureInfo.InvariantCulture),
                reader.IsDBNull(6) ? null : Convert.ToInt64(reader.GetValue(6), CultureInfo.InvariantCulture),
                reader.IsDBNull(7) ? null : Convert.ToInt64(reader.GetValue(7), CultureInfo.InvariantCulture),
                reader.IsDBNull(8) ? null : Convert.ToInt64(reader.GetValue(8), CultureInfo.InvariantCulture)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.ProgramName)        /* program_name VARCHAR */
            .Value(row.ConnectionCount)    /* connection_count BIGINT */
            .Value(row.RunningCount)       /* running_count INTEGER */
            .Value(row.SleepingCount)      /* sleeping_count INTEGER */
            .Value(row.DormantCount)       /* dormant_count INTEGER */
            .Value(row.TotalCpuTimeMs)     /* total_cpu_time_ms BIGINT */
            .Value(row.TotalReads)         /* total_reads BIGINT */
            .Value(row.TotalWrites)        /* total_writes BIGINT */
            .Value(row.TotalLogicalReads); /* total_logical_reads BIGINT */
    }
}
