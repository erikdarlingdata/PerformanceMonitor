/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Models;

namespace PerformanceMonitorLite.Services;

public partial class RemoteCollectorService
{
    /// <summary>
    /// Collects currently running SQL Agent jobs via <see cref="RunningJobsCollector"/>. The failed-jobs alert query rides
    /// <see cref="FailedJobsQuery"/>.
    /// </summary>
    private Task<int> CollectRunningJobsAsync(ServerConnection server, CancellationToken cancellationToken)
        => RunCollectorDefinitionAsync(RunningJobsCollector.Instance, server, cancellationToken);

    /// <summary>
    /// Live query against msdb for Agent job runs that failed within the lookback window, run at alert-check time
    /// (see <see cref="FailedJobsQuery"/> for the semantics). Any error, such as a login without SELECT on
    /// msdb.dbo.sysjobs, returns an empty list rather than failing the alert cycle. The caller skips Azure SQL DB and
    /// no-msdb logins.
    /// </summary>
    public async Task<List<FailedJobInfo>> GetRecentlyFailedJobsAsync(
        ServerConnection server,
        int lookbackMinutes,
        CancellationToken cancellationToken = default)
    {
        var items = new List<FailedJobInfo>();

        try
        {
            using var sqlConnection = await CreateConnectionAsync(server, cancellationToken);
            using var command = new SqlCommand(FailedJobsQuery.Sql, sqlConnection);
            command.CommandTimeout = CommandTimeoutSeconds;
            command.Parameters.AddWithValue(FailedJobsQuery.LookbackMinutesParameter, lookbackMinutes);

            using var reader = await command.ExecuteReaderAsync(cancellationToken);
            items = await FailedJobsQuery.ReadAsync(reader, cancellationToken);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Microsoft.Data.SqlClient.SqlException ex) when (SqlServerPermissionErrors.IsPermissionDenied(ex.Number))
        {
            /* #2512: the shared set, so this and Darling's twin cannot drift apart again — they were
               already identical here, which is precisely why the next number added to one of them
               would have been added to only one.
               Login cannot read the msdb job tables — expected for read-only monitoring accounts;
               skip quietly so a permission gap doesn't fail the whole alert cycle. The remedy is
               direct table SELECTs, NOT SQLAgentReaderRole (#1823): that role gates the sp_help_job*
               procedures, which this product never calls, and grants no SELECT on the base tables. */
            _logger?.LogDebug("Skipping failed-job check for '{Server}' (needs SELECT on msdb.dbo.sysjobs and sysjobhistory — SQLAgentReaderRole alone is not enough; see the monitoring-login grants in the README): {Message}", server.DisplayName, ex.Message);
            return new List<FailedJobInfo>();
        }
        catch (Exception ex)
        {
            /* Unexpected error (timeout, transient, etc.) — surface at Warning so a genuine read
               failure can't masquerade as "no failed jobs", but still don't fault the alert cycle. */
            _logger?.LogWarning("Failed-job check for '{Server}' errored: {Message}", server.DisplayName, ex.Message);
            return new List<FailedJobInfo>();
        }

        return items;
    }

    /// <summary>
    /// #3497: the Agent-job name lookup for a firing Long-Running Query card, via <see cref="AgentJobStepQuery"/> run live
    /// against msdb. A login without SELECT on the msdb job tables, or any transient fault, answers an empty map, and the
    /// card renders with the raw job-id marker. The caller gates Azure SQL DB and no-msdb logins.
    /// </summary>
    public async Task<IReadOnlyDictionary<AgentJobStepKey, AgentJobStepNames>> GetAgentJobStepNamesAsync(
        ServerConnection server,
        IReadOnlyList<AgentJobStepKey> keys,
        CancellationToken cancellationToken = default)
    {
        if (keys.Count == 0)
        {
            return new Dictionary<AgentJobStepKey, AgentJobStepNames>();
        }

        try
        {
            using var sqlConnection = await CreateConnectionAsync(server, cancellationToken);
            using var command = new SqlCommand(AgentJobStepQuery.BuildSql(keys.Count), sqlConnection);
            command.CommandTimeout = CommandTimeoutSeconds;
            for (int i = 0; i < keys.Count; i++)
            {
                /* Bound as uniqueidentifier so the engine's type system does the compare — the byte-order
                   conversion already happened once, in AgentJobStepQuery.TryParseProgramName. */
                command.Parameters.Add(new SqlParameter(AgentJobStepQuery.JobIdParameter(i), System.Data.SqlDbType.UniqueIdentifier) { Value = keys[i].JobId });
                command.Parameters.Add(new SqlParameter(AgentJobStepQuery.StepIdParameter(i), System.Data.SqlDbType.Int) { Value = keys[i].StepId });
            }

            using var reader = await command.ExecuteReaderAsync(cancellationToken);
            return await AgentJobStepQuery.ReadAsync(reader, cancellationToken);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Microsoft.Data.SqlClient.SqlException ex) when (SqlServerPermissionErrors.IsPermissionDenied(ex.Number))
        {
            /* #2512's shared set, the failed-jobs arm's exact reasoning: expected for read-only
               monitoring accounts, and the remedy is direct table SELECTs (msdb.dbo.sysjobs and
               sysjobsteps), NOT SQLAgentReaderRole (#1823). */
            _logger?.LogDebug("Skipping the Agent job-name lookup for '{Server}' (needs SELECT on msdb.dbo.sysjobs and sysjobsteps — SQLAgentReaderRole alone is not enough; see the monitoring-login grants in the README). The Long-Running Query card renders the unresolved form: {Message}", server.DisplayName, ex.Message);
            return new Dictionary<AgentJobStepKey, AgentJobStepNames>();
        }
        catch (Exception ex)
        {
            /* Unexpected error — Warning for the same reason as the failed-jobs arm, and the same
               refusal to fault the alert cycle over an annotation. */
            _logger?.LogWarning("Agent job-name lookup for '{Server}' errored — the Long-Running Query card renders the unresolved form: {Message}", server.DisplayName, ex.Message);
            return new Dictionary<AgentJobStepKey, AgentJobStepNames>();
        }
    }
}
