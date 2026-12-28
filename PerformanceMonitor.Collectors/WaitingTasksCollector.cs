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
/// Point-in-time waiting tasks from sys.dm_os_waiting_tasks. On Azure SQL Database one run reads every database (#13667).
/// Session ids read as smallint and widened to int, resource_description
/// stays a NULL placeholder, the database-exclusion filter splices at /*EXCLUSION_FILTER*/. Ignored wait types
/// are skipped in <see cref="ReadAsync"/> via <c>context.IgnoredWaitTypes</c>, the same filter
/// <see cref="WaitStatsCollector"/> applies.
/// </summary>
public sealed class WaitingTasksCollector : CollectorDefinitionBase<WaitingTasksCollector.Row>
{
    public static WaitingTasksCollector Instance { get; } = new();

    private WaitingTasksCollector()
    {
    }

    public readonly record struct Row(short SessionId, string? WaitType, long WaitDurationMs, short? BlockingSessionId, string? DatabaseName, string? ProgramName);

    private const string QueryText = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT /* PerformanceMonitorLite */
    session_id = wt.session_id,
    wait_type = wt.wait_type,
    wait_duration_ms = wt.wait_duration_ms,
    /* #6896: a memory-grant wait can name this collector's own session as the blocker. The wait is real, so keep the row and drop the blocker. */
    blocking_session_id = NULLIF(wt.blocking_session_id, @@SPID),
    database_name = d.name,
    /* #7573: the session's program name, so a reader can leave the monitor's own waits out. NULL when the session is gone by the time of the join. */
    program_name = es.program_name
FROM sys.dm_os_waiting_tasks AS wt
LEFT JOIN sys.dm_exec_sessions AS es
  ON es.session_id = wt.session_id
LEFT JOIN sys.dm_exec_requests AS er
  ON er.session_id = wt.session_id
LEFT JOIN sys.databases AS d
  ON d.database_id = er.database_id
WHERE wt.session_id >= 50
AND   wt.session_id <> @@SPID
AND   wt.wait_type IS NOT NULL
AND   er.database_id <> ISNULL(DB_ID(N'PerformanceMonitor'), 0)
/*EXCLUSION_FILTER*/
OPTION(RECOMPILE);";

    public override string Name => "waiting_tasks";

    public override string TargetTable => "waiting_tasks";

    /// <summary>
    /// Azure SQL Database limits the session and wait views to the connected database, so the statement runs once in each
    /// (#13667). A server added with a database name has a list of that one database.
    /// </summary>
    public override bool RunsPerDatabase(CollectorTargetInfo target) => target.IsAzureSqlDb;

    /// <summary>A database that is also monitored as its own server is read there. <c>master</c> is read here (#13667).</summary>
    public override bool SkipsSeparatelyMonitoredDatabases => true;

    /// <summary>A pass over many databases stops starting new ones here, and the next pass goes on after the last one read (#13667).</summary>
    public override TimeSpan? PassWallClockBudget => TimeSpan.FromSeconds(40);

    /// <summary>One snapshot is one write, so a reader of the newest one never sees only some of the databases (#13667).</summary>
    public override bool StoresPassAsOneBatch => true;

    public override CollectorQuery BuildQuery(CollectorContext context)
    {
        /* #13667: on Azure SQL Database the host leaves excluded databases out of its list, and d.name can be NULL or another
           database's name there, because sys.databases can carry another database_id than sys.dm_exec_requests. */
        var isAzureSqlDb = context.Target.IsAzureSqlDb;
        var (exclusionClause, exclusionParameters) = DatabaseExclusionFilter.BuildKeepingUnnamed(
            isAzureSqlDb ? Array.Empty<string>() : context.ExcludedDatabases, "d.name");
        var text = isAzureSqlDb
            ? QueryText.Replace("database_name = d.name", "database_name = DB_NAME()", StringComparison.Ordinal)
            : QueryText;
        return new CollectorQuery(
            text.Replace("/*EXCLUSION_FILTER*/", exclusionClause, StringComparison.Ordinal),
            exclusionParameters);
    }

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("session_id", CollectorColumnType.Integer),
        new CollectorColumn("wait_type", CollectorColumnType.Varchar),
        new CollectorColumn("wait_duration_ms", CollectorColumnType.BigInt),
        new CollectorColumn("blocking_session_id", CollectorColumnType.Integer),
        new CollectorColumn("resource_description", CollectorColumnType.Varchar),
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        /* #7573: appended LAST (the writer is a positional COPY), nullable; NULL on a row stored before it. */
        new CollectorColumn("program_name", CollectorColumnType.Varchar),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            /* Trimmed first, exactly as WaitStatsCollector.ReadAsync does (see WaitTypeName): a name with a
               trailing space would miss its ignore entry and be stored under a key no lookup uses. */
            var waitType = reader.IsDBNull(1) ? null : WaitTypeName.Trim(reader.GetString(1));

            /* Skip ignored (benign) wait types so "Current Waits" honors the same filter as wait_stats
               — mirrors WaitStatsCollector.ReadAsync. The query already drops NULL wait_type; the null
               guard keeps the Contains call safe regardless. */
            if (waitType is not null && context.IgnoredWaitTypes.Contains(waitType))
            {
                continue;
            }

            /* session_id and blocking_session_id are smallint in sys.dm_os_waiting_tasks */
            rows.Add(new Row(
                reader.IsDBNull(0) ? (short)0 : reader.GetInt16(0),
                waitType,
                reader.IsDBNull(2) ? 0L : reader.GetInt64(2),
                reader.IsDBNull(3) ? null : reader.GetInt16(3),
                reader.IsDBNull(4) ? context.CurrentDatabaseName : reader.GetString(4),
                reader.IsDBNull(5) ? null : reader.GetString(5)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value((int)row.SessionId)                                              /* session_id INTEGER (widened) */
            .Value(row.WaitType)                                                    /* wait_type VARCHAR */
            .Value(row.WaitDurationMs)                                              /* wait_duration_ms BIGINT */
            .Value(row.BlockingSessionId.HasValue ? row.BlockingSessionId.Value : (int?)null) /* blocking_session_id INTEGER (widened) */
            .Value((string?)null)                                                   /* resource_description — no longer collected */
            .Value(row.DatabaseName)                                                /* database_name VARCHAR */
            .Value(row.ProgramName);                                                /* program_name VARCHAR, nullable (#7573) */
    }
}
