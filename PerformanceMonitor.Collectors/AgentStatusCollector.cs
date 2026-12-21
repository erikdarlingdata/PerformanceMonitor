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
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// SQL Agent service status snapshot (#1433): the current-state facts retained job history can't hold. Whether the Agent
/// is Running/Stopped (<c>sys.dm_server_services</c>), its startup type, and the next scheduled run across enabled jobs
/// (<c>msdb.dbo.sysjobschedules</c>). One row per cycle per server. The Job History tab header reads the latest row, and
/// Darling's self-alert path raises "Agent Not Running" off it.
///
/// <para>Snapshot, not incremental: no watermark, readers take the newest row. <c>next_scheduled_run</c> is decoded from
/// <c>sysjobschedules.next_run_date/next_run_time</c> via <c>msdb.dbo.agent_datetime</c> (msdb-readable, unlike the
/// <c>syssessions</c> path RunningJobsCollector uses, so no running-jobs AWS RDS gate). It is the MIN over enabled jobs'
/// future runs.</para>
///
/// <para>Azure SQL Database has no SQL Agent and no <c>sys.dm_server_services</c>. AWS RDS does not expose the
/// service-control state that DMV reads. <see cref="AppliesTo"/> (<c>!IsAzureSqlDb &amp;&amp; !IsAwsRds</c>) is the one
/// gate both hosts consult, mirroring <see cref="RunningJobsCollector"/>. A login without msdb access is not a gate
/// (#2559): the decode fails into PERMISSIONS (error 916), which bands NO_PERMISSIONS and raises no alert (see
/// <see cref="CollectorTargetInfo.HasMsdbAccess"/>). Managed Instance returns no <c>sys.dm_server_services</c> rows, so
/// the query reports it as running (#6886): the platform owns the Agent.</para>
/// </summary>
public sealed class AgentStatusCollector : CollectorDefinitionBase<AgentStatusCollector.Row>
{
    public static AgentStatusCollector Instance { get; } = new();

    private AgentStatusCollector()
    {
    }

    public readonly record struct Row(
        bool AgentRunning,
        string? AgentStatusDesc,
        string? AgentStartupDesc,
        DateTime? NextScheduledRun);

    /* Agent service status from sys.dm_server_services (the service row whose name starts "SQL Server
       Agent"), plus the next scheduled run across all enabled jobs decoded from sysjobschedules via
       msdb.dbo.agent_datetime. Scalar subqueries with no outer FROM => exactly one row every cycle, even
       when the Agent service row is absent (agent_running 0, descriptions NULL). Azure SQL Managed Instance
       (#6886) returns no rows from sys.dm_server_services, yet its Agent is always on and cannot be stopped, so
       EngineEdition 8 reads as running with a description that says the platform manages it; every other engine
       keeps the service-view read. READ UNCOMMITTED like every collector; OPTION(RECOMPILE) for a trivially
       cheap plan. */
    private const string QueryText = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT /* PerformanceMonitorLite */
    agent_running =
        CASE
            WHEN CONVERT(integer, SERVERPROPERTY(N'EngineEdition')) = 8
            THEN CONVERT(bit, 1)
            WHEN EXISTS
            (
                SELECT 1
                FROM sys.dm_server_services
                WHERE servicename LIKE N'SQL Server Agent%'
                AND   status_desc = N'Running'
            )
            THEN CONVERT(bit, 1)
            ELSE CONVERT(bit, 0)
        END,
    agent_status_desc =
        CASE
            WHEN CONVERT(integer, SERVERPROPERTY(N'EngineEdition')) = 8
            THEN CONVERT(nvarchar(256), N'Running (managed by Azure SQL Managed Instance)')
            ELSE
            (
                SELECT TOP (1) dss.status_desc
                FROM sys.dm_server_services AS dss
                WHERE dss.servicename LIKE N'SQL Server Agent%'
                ORDER BY dss.servicename
            )
        END,
    agent_startup_desc =
    (
        SELECT TOP (1) dss.startup_type_desc
        FROM sys.dm_server_services AS dss
        WHERE dss.servicename LIKE N'SQL Server Agent%'
        ORDER BY dss.servicename
    ),
    next_scheduled_run =
    (
        SELECT MIN(msdb.dbo.agent_datetime(sjs.next_run_date, sjs.next_run_time))
        FROM msdb.dbo.sysjobschedules AS sjs
        JOIN msdb.dbo.sysjobs AS j
          ON j.job_id = sjs.job_id
        WHERE j.enabled = 1
        AND   sjs.next_run_date > 0
    )
OPTION(RECOMPILE);";

    public override string Name => "agent_status";

    public override string TargetTable => "agent_status";

    /// <summary>
    /// SQL Server and Azure SQL Managed Instance. Not Azure SQL Database (no Agent or sys.dm_server_services). Not AWS RDS,
    /// whose managed OS the DMV does not expose, so the query returns nothing useful and would drive a false "Agent Not
    /// Running" alert. A login without msdb access is not gated (#2559, see <see cref="CollectorTargetInfo.HasMsdbAccess"/>).
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) =>
        !target.IsAzureSqlDb && !target.IsAwsRds;

    public override CollectorQuery BuildQuery(CollectorContext context) => new(QueryText);

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("agent_running", CollectorColumnType.Boolean),
        new CollectorColumn("agent_status_desc", CollectorColumnType.Varchar),
        new CollectorColumn("agent_startup_desc", CollectorColumnType.Varchar),
        new CollectorColumn("next_scheduled_run", CollectorColumnType.Timestamp),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                !reader.IsDBNull(0) && Convert.ToBoolean(reader.GetValue(0), CultureInfo.InvariantCulture),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetDateTime(3)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.AgentRunning)       /* agent_running BOOLEAN */
            .Value(row.AgentStatusDesc)    /* agent_status_desc VARCHAR */
            .Value(row.AgentStartupDesc)   /* agent_startup_desc VARCHAR */
            .Value(row.NextScheduledRun);  /* next_scheduled_run TIMESTAMP */
    }
}
