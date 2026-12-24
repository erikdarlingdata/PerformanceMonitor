/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

public sealed partial class DarlingCollectorRunner
{
    /// <summary>
    /// <c>pg_plan_capture</c> as the dispatch runs it: the log phase, then the estimated-plan phase (<see cref="PgGenericPlanPhase"/>,
    /// #12361), only where <c>estimated_plans</c> is on and its hypothetical-index login is set up. It serves targets whose log gives no
    /// plan, so it runs whatever the log phase returned or threw, and a log phase fault is rethrown unchanged afterwards. The run's
    /// status stays the log phase's: estimated plans never turn a precondition into success, nor a failed estimate a success into error.
    /// <para>Counts join the run's note when the log phase returned a result, else they go to the service log, since the worker writes
    /// the fault's message as the note.</para>
    /// </summary>
    internal async Task<CollectorRunResult> RunPlanCaptureWithEstimatedPlansAsync(
        ServerRuntime server, Func<Task<CollectorRunResult>> logPhase, CancellationToken cancellationToken)
    {
        CollectorRunResult? result = null;
        ExceptionDispatchInfo? fault = null;
        try
        {
            result = await logPhase();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            fault = ExceptionDispatchInfo.Capture(ex);
        }

        string? note = null;
        try
        {
            /* The phase plans statement texts a database user chose, which can run that user's functions as the hypothetical-index login, so it runs
               only on a server whose operator turned on its estimated_plans switch (set_server_action, off by default) and that has the login set up.
               The phase checks both before any store read. */
            var outcome = await PgGenericPlanPhase.RunAsync(
                _postgres,
                server.ServerId,
                ct => ServerActionSwitches.IsOnAsync(_postgres, server.ServerId, ServerActionNames.EstimatedPlans, ct),
                HypotheticalIndexLogin.Resolve(server.Config, server.ConnectionString).ConnectionString is not null,
                server.Target.PostgresMajorVersion,
                database => HypotheticalIndexLogin.Resolve(server.Config, server.ConnectionString, database),
                PgGenericPlanPhase.StoreWriter(_postgres, _logger, server.ServerId, server.StorageName),
                _logger,
                DateTime.UtcNow,
                PgGenericPlanPhase.Budget,
                cancellationToken);
            note = outcome?.Note();
            if (note is not null && fault is not null)
            {
                _logger?.LogInformation("[{Server}] pg_plan_capture: {Note}", server.Config.DisplayName, note);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* The phase is on top of the run: its own fault is logged and never replaces the log phase's outcome. */
            _logger?.LogWarning(ex, "[{Server}] pg_plan_capture: the estimated-plan phase failed", server.Config.DisplayName);
        }

        fault?.Throw();
        return note is null ? result! : result! with { HostNote = EnumeratedCollectorDriver.MergeNotes(result!.HostNote, note) };
    }
}
