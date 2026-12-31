/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using System.Windows.Input;
using System.Windows;
using PerformanceMonitor.PlanAnalysis;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The shared "Get Actual Plan" flow for every viewer surface (Top Queries, Query-Stats history, Query Store history, Wait
/// drill-down, FinOps High Impact): read-only-seat guard, data-modification detection with a prominent consent flag, enqueue
/// and poll of <c>execute_actual_plan</c>, and the error messages. Enqueuing is a config write, so a read-only seat is
/// short-circuited (<see cref="ViewerReadOnlyException"/> is the backstop).
/// </summary>
public static class ViewerActualPlanFlow
{
    /// <summary>
    /// Runs the shared flow and returns the captured plan XML with the statement that ran, or null when it should not be opened (every null
    /// path has shown a message). Hand <see cref="ActualPlanCapture.QueryText"/> to the plan host, never the grid row's text: for a
    /// <paramref name="queryStatsHash"/> or <paramref name="queryStoreQueryId"/> request it is the stored statement the service ran
    /// (#5639). Consent runs BEFORE
    /// <paramref name="onStarted"/>.
    /// </summary>
    /// <param name="serverDisplayName">The server the prompt names (and the query runs on).</param>
    /// <param name="fetchPlanXml">Reads the stored estimated plan BEFORE the prompt to detect modification. Null, a null result, a failed
    /// read or an unparseable plan count as "modifying" (#5639). Ignored for a <paramref name="queryStatsHash"/> or
    /// <paramref name="queryStoreQueryId"/> request.</param>
    /// <param name="databaseCount">How many databases the row's figures cover (#7695). Above 1, the prompt says the query also ran in the
    /// others.</param>
    /// <param name="queryStatsHash">Set for a <c>query_stats</c> request: the flow uses the latest stored text for this hash and
    /// <paramref name="databaseName"/> for prompt, modification check and request digest, ignoring <paramref name="queryText"/>,
    /// <paramref name="fetchPlanXml"/> and <paramref name="argsJson"/> (#5639). Null for Query Store and snapshot requests.</param>
    /// <param name="queryStoreQueryId">Set for a Query Store request, which works as a <paramref name="queryStatsHash"/> one does (#14224).</param>
    public static async Task<ActualPlanCapture?> RequestActualPlanAsync(
        Window owner,
        ViewerDataService dataService,
        int serverId,
        string serverDisplayName,
        string databaseName,
        string? queryText,
        Func<Task<string?>>? fetchPlanXml,
        string argsJson,
        Action? onStarted,
        Action? onFinished,
        CancellationToken cancellationToken,
        string? queryStatsHash = null,
        int databaseCount = 1,
        long? queryStoreQueryId = null)
    {
        /* A read-only seat can't enqueue a command — short-circuit with the explanation (the enqueue's
           ViewerReadOnlyException is the belt-and-braces backstop, handled below too). */
        if (dataService.IsReadOnly)
        {
            ShowReadOnly(owner);
            return null;
        }

        /* #5639: one actual-plan request at a time. The plan read below can take a while, and a second click
           meanwhile would queue a second read and a second prompt. */
        if (s_requestInProgress)
        {
            return null;
        }

        s_requestInProgress = true;
        try
        {
            string? estimatedPlanXml = null;
            if (queryStatsHash != null || queryStoreQueryId != null)
            {
                /* The service runs the text stored now, which can differ from the grid row's (#5639, #14224). Read it with
                   the service's own SQL, so the prompt shows it and the request carries its digest. Nothing found, or a
                   failed read, shows a message and sends nothing. */
                ActualPlanPreparation prepared;
                try
                {
                    Mouse.OverrideCursor = Cursors.Wait;
                    prepared = queryStoreQueryId is long queryId
                        ? await ViewerDataService.PrepareQueryStoreActualPlanAsync(
                            () => Task.Run(() => dataService.ResolveQueryStoreActualPlanQueryAsync(
                                serverId, databaseName, queryId, cancellationToken), cancellationToken),
                            queryId, databaseName)
                        : await ViewerDataService.PrepareQueryStatsActualPlanAsync(
                            () => Task.Run(() => dataService.ResolveQueryStatsActualPlanQueryAsync(
                                serverId, databaseName, queryStatsHash!, cancellationToken), cancellationToken),
                            queryStatsHash!, databaseName);
                }
                catch (OperationCanceledException)
                {
                    return null;
                }
                finally
                {
                    Mouse.OverrideCursor = null;
                }

                if (prepared.Lookup != ActualPlanLookup.Ready)
                {
                    ShowStoredTextUnavailable(owner, prepared);
                    return null;
                }

                queryText = prepared.QueryText;
                estimatedPlanXml = prepared.PlanXml;
                argsJson = prepared.ArgsJson;
            }
            else if (fetchPlanXml != null)
            {
                try
                {
                    Mouse.OverrideCursor = Cursors.Wait;
                    estimatedPlanXml = await fetchPlanXml();
                }
                catch (Exception)
                {
                    estimatedPlanXml = null; /* a failed read is the same as no plan: the warning shows */
                }
                finally
                {
                    Mouse.OverrideCursor = null;
                }
            }

            /* A closed window or server tab asks nothing and runs nothing (#13503). */
            if (owner.IsGone() || cancellationToken.IsCancellationRequested)
            {
                return null;
            }

            var modification = QueryModificationDetector.Detect(estimatedPlanXml, queryText);
            if (!Confirm(owner, serverDisplayName, databaseName, queryText, modification, databaseCount))
            {
                return null;
            }

            onStarted?.Invoke();
            try
            {
                var result = await dataService.ExecuteActualPlanAsync(serverId, argsJson, cancellationToken);
                cancellationToken.ThrowIfCancellationRequested(); /* a plan that comes after the cancel is not opened */
                var capture = ActualPlanCapture.FromResult(result, queryText);
                if (capture != null)
                {
                    return capture;
                }

                ShowOutcome(owner, result);
                return null;
            }
            catch (OperationCanceledException)
            {
                return null;
            }
            catch (ViewerReadOnlyException)
            {
                ShowReadOnly(owner);
                return null;
            }
            catch (Exception ex)
            {
                MessageBox.Show(owner, $"Failed to capture the actual plan:\n\n{ex.Message}", "Actual Plan Error",
                    MessageBoxButton.OK, MessageBoxImage.Error);
                return null;
            }
            finally
            {
                onFinished?.Invoke();
            }
        }
        finally
        {
            s_requestInProgress = false;
        }
    }

    private static bool s_requestInProgress;

    /// <summary>
    /// Opens a captured plan in a <see cref="PlanViewerControl"/> floated above <paramref name="owner"/> via
    /// <see cref="GraphViewerWindow"/>, for the history and drill-down windows that have no Plan Viewer tab.
    /// </summary>
    public static async Task OpenFloatingPlanAsync(
        Window owner, ViewerDataService dataService, int serverId, string planXml, string label, string? queryText,
        string? databaseName = null)
    {
        var viewer = new PlanViewerControl { AccuracyRatioDivergenceLimit = ViewerExportSettings.AccuracyRatioDivergenceLimit };
        viewer.AnalyzerConfig = ViewerSettings.CurrentAnalyzerConfig;
        try
        {
            /* #4530/#4597: best-effort — a failed metadata read leaves ServerMetadata null, same as the
               pre-#4530 behaviour, so a viewer with no store row for this server still opens the plan. */
            viewer.ServerMetadata = await dataService.GetPlanAnalysisServerMetadataAsync(serverId, databaseName);
            await viewer.LoadPlan(planXml, label, queryText);
        }
        catch (Exception ex)
        {
            viewer.Cleanup();
            MessageBox.Show(owner, $"Failed to load the execution plan:\n\n{ex.Message}",
                "Plan Load Error", MessageBoxButton.OK, MessageBoxImage.Warning);
            return;
        }

        /* The owner can close while the plan is read. */
        if (GraphViewerWindow.ShowGraph(owner, viewer, label) is not { } window)
        {
            viewer.Cleanup();
            return;
        }

        window.Closed += (_, _) => viewer.Cleanup();
    }

    /// <summary>
    /// The informed-consent gate: warns the query WILL EXECUTE, and when the detector says it writes data, adds a prominent
    /// block naming the statement types and stating that re-executing RE-APPLIES those changes. True only on OK.
    /// </summary>
    private static bool Confirm(Window owner, string serverDisplayName, string databaseName, string? queryText, QueryModificationInfo modification, int databaseCount = 1)
    {
        var prompt = new StringBuilder();

        var modificationWarning = QueryModificationDetector.BuildConsentWarning(modification, databaseName);
        if (modificationWarning.Length > 0)
        {
            prompt.AppendLine(modificationWarning);
            prompt.AppendLine("──────────────────────────────────────────");
            prompt.AppendLine();
        }

        prompt.AppendLine("The service will EXECUTE this query on " +
            QueryModificationDetector.BuildConsentTarget(serverDisplayName, databaseName) + " to capture its actual plan.");
        /* #7695: a FinOps High Impact row summed across several databases runs in the one with the most CPU. */
        var otherDatabases = QueryModificationDetector.BuildOtherDatabasesNote(databaseCount);
        if (otherDatabases.Length > 0) prompt.AppendLine(otherDatabases);
        prompt.AppendLine();
        prompt.AppendLine(QueryModificationDetector.BuildConsentQueryText(queryText));
        prompt.AppendLine("It runs as the service's stored monitoring login, with SET STATISTICS XML ON. All data results are discarded. Only the plan is returned.");
        prompt.AppendLine();
        prompt.AppendLine(QueryModificationDetector.CapturedQueryNotice);

        var result = MessageBox.Show(
            owner,
            prompt.ToString(),
            QueryModificationDetector.BuildConsentTitle(modification),
            MessageBoxButton.OKCancel,
            MessageBoxImage.Warning);

        return result == MessageBoxResult.OK;
    }

    /// <summary>
    /// #5639: the gate before a <c>query_stats</c> actual-plan request. A row whose hash is empty or all zeros names no
    /// query, so it is refused with a message and no request is made.
    /// </summary>
    public static bool TryCheckQueryStatsHash(Window owner, string? queryHash)
    {
        if (ViewerDataService.TryCheckActualPlanQueryHash(queryHash, out var refusal))
        {
            return true;
        }

        MessageBox.Show(owner, refusal, "Actual Plan", MessageBoxButton.OK, MessageBoxImage.Information);
        return false;
    }

    /// <summary>#5639: nothing is prompted or sent when the text the service would run cannot be read.</summary>
    private static void ShowStoredTextUnavailable(Window owner, ActualPlanPreparation prepared)
    {
        if (prepared.Lookup == ActualPlanLookup.NothingStored)
        {
            InAppMessage.Show(owner, "No Plan Available",
                "No stored query text was found for this query, so there is nothing to run. Nothing was run.");
            return;
        }

        MessageBox.Show(owner,
            $"The stored query text could not be read, so the request was not made. Nothing was run.\n\n{prepared.Error}",
            "Actual Plan Error", MessageBoxButton.OK, MessageBoxImage.Warning);
    }

    /// <summary>Surfaces a non-captured outcome (no-plan info, or a failure/timeout warning with the service's message).</summary>
    private static void ShowOutcome(Window owner, ActualPlanResult result)
    {
        var (caption, icon) = result.Status switch
        {
            ActualPlanStatus.NoPlanCaptured => ("No Plan Captured", MessageBoxImage.Information),
            ActualPlanStatus.TimedOut => ("Actual Plan Still Running", MessageBoxImage.Warning),
            _ => ("Actual Plan Failed", MessageBoxImage.Warning),
        };
        MessageBox.Show(owner, result.Message ?? "The actual plan could not be captured.", caption, MessageBoxButton.OK, icon);
    }

    /// <summary>The shared read-only-seat explanation (a read-only viewer cannot enqueue a command).</summary>
    private static void ShowReadOnly(Window owner)
        => MessageBox.Show(owner,
            "Capturing an actual plan asks the service to re-execute the query, which it does by running a " +
            "command: a read-only connection can't send commands. The command is queued in the MONITORING " +
            "STORE, not on the monitored server. Reconnect with a read-write store profile to capture actual " +
            "plans.",
            "Read-Only Viewer", MessageBoxButton.OK, MessageBoxImage.Information);
}
