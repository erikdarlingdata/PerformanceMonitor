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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// A server-wide session summary from sys.dm_exec_sessions and sys.dm_exec_requests (port of install/36_collect_session_stats.sql),
/// the connection-leak and idle-session signal: one aggregate row per collection, no deltas.
/// <see cref="SessionStatsCollector"/> is one row per program_name.
/// <para>Runs on every edition. On Azure SQL Database sys.dm_exec_sessions shows only the connected database, so one run reads every
/// database and stores one row over all of them (#13667). The monitor's own sessions are not counted there.</para>
/// </summary>
public sealed class SessionSummaryStatsCollector : CollectorDefinitionBase<SessionSummaryStatsCollector.Row>
{
    public static SessionSummaryStatsCollector Instance { get; } = new();

    private SessionSummaryStatsCollector()
    {
    }

    public readonly record struct Row(
        int TotalSessions,
        int RunningSessions,
        int SleepingSessions,
        int BackgroundSessions,
        int DormantSessions,
        int IdleSessionsOver30Min,
        int SessionsWaitingForMemory,
        int DatabasesWithConnections,
        string? TopApplicationName,
        int? TopApplicationConnections,
        string? TopHostName,
        int? TopHostConnections)
    {
        /// <summary>Connections per program in one Azure SQL Database, for <see cref="MergePassRows"/>. Never stored.</summary>
        public IReadOnlyList<NameCount> Programs { get; init; } = [];

        /// <summary>Connections per host in one Azure SQL Database, for <see cref="MergePassRows"/>. Never stored.</summary>
        public IReadOnlyList<NameCount> Hosts { get; init; } = [];
    }

    /// <summary>The connections of one program or one host.</summary>
    public readonly record struct NameCount(string Name, int Connections);

    /* Ported verbatim from install/36_collect_session_stats.sql's SELECT (the point-in-time
       aggregate — one row, no GROUP BY). The only additions over the proc body are explicit
       CONVERT(integer, ...) wrappers the proc relied on the INSERT into its integer columns to do
       implicitly (COUNT_BIG for total_sessions / databases_with_connections, and MAX-of-COUNT_BIG
       for the two top_*_connections) so the positional reader gets clean int32s — mirroring the
       CONVERT(integer, COUNT_BIG(*)) the plan_cache_stats port added. Values stored are identical to
       the Dashboard table (all counts integer NOT NULL; the four top_* columns nullable). */
    private const string QueryText = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT /* PerformanceMonitorLite */
    total_sessions = CONVERT(integer, COUNT_BIG(*)),
    running_sessions =
        SUM
        (
            CASE
                WHEN des.status = N'running'
                THEN 1
                ELSE 0
            END
        ),
    sleeping_sessions =
        SUM
        (
            CASE
                WHEN des.status = N'sleeping'
                THEN 1
                ELSE 0
            END
        ),
    background_sessions =
        SUM
        (
            CASE
                WHEN des.is_user_process = 0
                THEN 1
                ELSE 0
            END
        ),
    dormant_sessions =
        SUM
        (
            CASE
                WHEN des.status = N'dormant'
                THEN 1
                ELSE 0
            END
        ),
    idle_sessions_over_30min =
        SUM
        (
            CASE
                WHEN des.status = N'sleeping'
                AND des.last_request_end_time < DATEADD(MINUTE, -30, SYSDATETIME())
                AND des.is_user_process = 1
                THEN 1
                ELSE 0
            END
        ),
    sessions_waiting_for_memory =
        SUM
        (
            CASE
                WHEN der.wait_type LIKE N'%MEMORY%'
                THEN 1
                ELSE 0
            END
        ),
    databases_with_connections = CONVERT(integer, COUNT_BIG(DISTINCT des.database_id)),
    top_application_name = MAX(top_app.program_name),
    top_application_connections = CONVERT(integer, MAX(top_app.connection_count)),
    top_host_name = MAX(top_host.host_name),
    top_host_connections = CONVERT(integer, MAX(top_host.connection_count))
FROM sys.dm_exec_sessions AS des
LEFT JOIN sys.dm_exec_requests AS der
  ON der.session_id = des.session_id
OUTER APPLY
(
    SELECT TOP (1)
        program_name = des2.program_name,
        connection_count = COUNT_BIG(*)
    FROM sys.dm_exec_sessions AS des2
    WHERE des2.session_id > 50
    AND   des2.is_user_process = 1
    AND   des2.program_name IS NOT NULL
    GROUP BY
        des2.program_name
    ORDER BY
        COUNT_BIG(*) DESC
) AS top_app
OUTER APPLY
(
    SELECT TOP (1)
        host_name = des3.host_name,
        connection_count = COUNT_BIG(*)
    FROM sys.dm_exec_sessions AS des3
    WHERE des3.session_id > 50
    AND   des3.is_user_process = 1
    AND   des3.host_name IS NOT NULL
    GROUP BY
        des3.host_name
    ORDER BY
        COUNT_BIG(*) DESC
) AS top_host
WHERE des.session_id > 50
OPTION(RECOMPILE);";

    /* One database of an Azure SQL Database server. The monitor's own sessions are left out: it connects to every database, so
       each would count as a database with connections. The second and third result sets are every program and every host,
       because the top one of the server need not be the top one of any database. */
    private const string AzureQueryText = $@"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;
{AzureSessionVisibility.CheckSql}
SELECT /* PerformanceMonitorLite */
    total_sessions = CONVERT(integer, COUNT_BIG(*)),
    running_sessions =
        ISNULL
        (
            SUM
            (
                CASE
                    WHEN des.status = N'running'
                    THEN 1
                    ELSE 0
                END
            ),
            0
        ),
    sleeping_sessions =
        ISNULL
        (
            SUM
            (
                CASE
                    WHEN des.status = N'sleeping'
                    THEN 1
                    ELSE 0
                END
            ),
            0
        ),
    background_sessions =
        ISNULL
        (
            SUM
            (
                CASE
                    WHEN des.is_user_process = 0
                    THEN 1
                    ELSE 0
                END
            ),
            0
        ),
    dormant_sessions =
        ISNULL
        (
            SUM
            (
                CASE
                    WHEN des.status = N'dormant'
                    THEN 1
                    ELSE 0
                END
            ),
            0
        ),
    idle_sessions_over_30min =
        ISNULL
        (
            SUM
            (
                CASE
                    WHEN des.status = N'sleeping'
                    AND  des.last_request_end_time < DATEADD(MINUTE, -30, SYSDATETIME())
                    AND  des.is_user_process = 1
                    THEN 1
                    ELSE 0
                END
            ),
            0
        ),
    sessions_waiting_for_memory =
        ISNULL
        (
            SUM
            (
                CASE
                    WHEN der.wait_type LIKE N'%MEMORY%'
                    THEN 1
                    ELSE 0
                END
            ),
            0
        )
FROM sys.dm_exec_sessions AS des
LEFT JOIN sys.dm_exec_requests AS der
  ON der.session_id = des.session_id
WHERE des.session_id > 50
AND   (des.program_name IS NULL OR des.program_name NOT LIKE N'{PerformanceMonitor.Common.MonitorApplicationNames.SqlProgramNameLikePattern}')
OPTION(RECOMPILE);

SELECT /* PerformanceMonitorLite */
    program_name = des.program_name,
    connection_count = CONVERT(integer, COUNT_BIG(*))
FROM sys.dm_exec_sessions AS des
WHERE des.session_id > 50
AND   des.is_user_process = 1
AND   des.program_name IS NOT NULL
AND   (des.program_name IS NULL OR des.program_name NOT LIKE N'{PerformanceMonitor.Common.MonitorApplicationNames.SqlProgramNameLikePattern}')
GROUP BY
    des.program_name
OPTION(RECOMPILE);

SELECT /* PerformanceMonitorLite */
    host_name = des.host_name,
    connection_count = CONVERT(integer, COUNT_BIG(*))
FROM sys.dm_exec_sessions AS des
WHERE des.session_id > 50
AND   des.is_user_process = 1
AND   des.host_name IS NOT NULL
AND   (des.program_name IS NULL OR des.program_name NOT LIKE N'{PerformanceMonitor.Common.MonitorApplicationNames.SqlProgramNameLikePattern}')
GROUP BY
    des.host_name
OPTION(RECOMPILE);";

    public override string Name => "session_summary_stats";

    public override string TargetTable => "session_summary_stats";

    public override string? WatermarkColumn => null;

    public override bool AppliesTo(CollectorTargetInfo target) => true;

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
    /// One row over all databases. The top program and host are picked after the counts are added up, and a database counts as
    /// one with connections when it had a session: its rows can name another database_id than its own.
    /// </summary>
    public override List<Row> MergePassRows(List<Row> rows)
    {
        var program = Top(rows.SelectMany(r => r.Programs));
        var host = Top(rows.SelectMany(r => r.Hosts));

        return
        [
            new Row(
                TotalSessions: rows.Sum(r => r.TotalSessions),
                RunningSessions: rows.Sum(r => r.RunningSessions),
                SleepingSessions: rows.Sum(r => r.SleepingSessions),
                BackgroundSessions: rows.Sum(r => r.BackgroundSessions),
                DormantSessions: rows.Sum(r => r.DormantSessions),
                IdleSessionsOver30Min: rows.Sum(r => r.IdleSessionsOver30Min),
                SessionsWaitingForMemory: rows.Sum(r => r.SessionsWaitingForMemory),
                DatabasesWithConnections: rows.Count(r => r.TotalSessions > 0),
                TopApplicationName: program?.Name,
                TopApplicationConnections: program?.Connections,
                TopHostName: host?.Name,
                TopHostConnections: host?.Connections),
        ];
    }

    /* Names compare without case, as the server collation of Azure SQL Database does. Equal counts go by name, so the answer is stable. */
    private static NameCount? Top(IEnumerable<NameCount> counts) =>
        counts.GroupBy(c => c.Name, StringComparer.OrdinalIgnoreCase)
            .Select(g => (NameCount?)new NameCount(g.Key, g.Sum(c => c.Connections)))
            .OrderByDescending(c => c!.Value.Connections)
            .ThenBy(c => c!.Value.Name, StringComparer.OrdinalIgnoreCase)
            .FirstOrDefault();

    public override CollectorQuery BuildQuery(CollectorContext context) =>
        new(context.Target.IsAzureSqlDb ? AzureQueryText : QueryText);

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("total_sessions", CollectorColumnType.Integer),
        new CollectorColumn("running_sessions", CollectorColumnType.Integer),
        new CollectorColumn("sleeping_sessions", CollectorColumnType.Integer),
        new CollectorColumn("background_sessions", CollectorColumnType.Integer),
        new CollectorColumn("dormant_sessions", CollectorColumnType.Integer),
        new CollectorColumn("idle_sessions_over_30min", CollectorColumnType.Integer),
        new CollectorColumn("sessions_waiting_for_memory", CollectorColumnType.Integer),
        new CollectorColumn("databases_with_connections", CollectorColumnType.Integer),
        new CollectorColumn("top_application_name", CollectorColumnType.Varchar),
        new CollectorColumn("top_application_connections", CollectorColumnType.Integer),
        new CollectorColumn("top_host_name", CollectorColumnType.Varchar),
        new CollectorColumn("top_host_connections", CollectorColumnType.Integer),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        if (context.Target.IsAzureSqlDb)
        {
            return await ReadAzureDatabaseAsync(reader, cancellationToken);
        }

        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                TotalSessions: reader.GetInt32(0),
                RunningSessions: reader.GetInt32(1),
                SleepingSessions: reader.GetInt32(2),
                BackgroundSessions: reader.GetInt32(3),
                DormantSessions: reader.GetInt32(4),
                IdleSessionsOver30Min: reader.GetInt32(5),
                SessionsWaitingForMemory: reader.GetInt32(6),
                DatabasesWithConnections: reader.GetInt32(7),
                /* The three top_* OUTER APPLYs yield NULL when no user session qualifies (no program /
                   host); the name and its count are nullable, matching the Dashboard columns. */
                TopApplicationName: reader.IsDBNull(8) ? null : reader.GetString(8),
                TopApplicationConnections: reader.IsDBNull(9) ? null : reader.GetInt32(9),
                TopHostName: reader.IsDBNull(10) ? null : reader.GetString(10),
                TopHostConnections: reader.IsDBNull(11) ? null : reader.GetInt32(11)));
        }

        return rows;
    }

    private static async ValueTask<List<Row>> ReadAzureDatabaseAsync(DbDataReader reader, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        if (!await reader.ReadAsync(cancellationToken))
        {
            return rows;
        }

        var row = new Row(
            TotalSessions: reader.GetInt32(0),
            RunningSessions: reader.GetInt32(1),
            SleepingSessions: reader.GetInt32(2),
            BackgroundSessions: reader.GetInt32(3),
            DormantSessions: reader.GetInt32(4),
            IdleSessionsOver30Min: reader.GetInt32(5),
            SessionsWaitingForMemory: reader.GetInt32(6),
            DatabasesWithConnections: 0,
            TopApplicationName: null,
            TopApplicationConnections: null,
            TopHostName: null,
            TopHostConnections: null);

        var programs = await ReadCountsAsync(reader, cancellationToken);
        var hosts = await ReadCountsAsync(reader, cancellationToken);

        rows.Add(row with { Programs = programs, Hosts = hosts });
        return rows;
    }

    private static async Task<List<NameCount>> ReadCountsAsync(DbDataReader reader, CancellationToken cancellationToken)
    {
        var counts = new List<NameCount>();

        if (await reader.NextResultAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                counts.Add(new NameCount(reader.GetString(0), reader.GetInt32(1)));
            }
        }

        return counts;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.TotalSessions)             /* total_sessions INTEGER */
            .Value(row.RunningSessions)           /* running_sessions INTEGER */
            .Value(row.SleepingSessions)          /* sleeping_sessions INTEGER */
            .Value(row.BackgroundSessions)        /* background_sessions INTEGER */
            .Value(row.DormantSessions)           /* dormant_sessions INTEGER */
            .Value(row.IdleSessionsOver30Min)     /* idle_sessions_over_30min INTEGER */
            .Value(row.SessionsWaitingForMemory)  /* sessions_waiting_for_memory INTEGER */
            .Value(row.DatabasesWithConnections)  /* databases_with_connections INTEGER */
            .Value(row.TopApplicationName)        /* top_application_name VARCHAR (nullable) */
            .Value(row.TopApplicationConnections) /* top_application_connections INTEGER (nullable) */
            .Value(row.TopHostName)               /* top_host_name VARCHAR (nullable) */
            .Value(row.TopHostConnections);       /* top_host_connections INTEGER (nullable) */
    }
}
