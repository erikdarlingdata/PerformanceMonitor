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
using System.Windows;
using System.Windows.Input;
using PerformanceMonitor.PlanAnalysis;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Ui;

/// <summary>
/// Shared "View Plan" / "Get Actual Plan" behavior for every query-identifying surface in both apps. The host supplies two
/// delegates so this class never references an app-specific type:
///   <c>showPlan</c>      - open the app's PlanViewerWindow and load the plan XML.
///   <c>executeActual</c> - run the app's ActualPlanExecutor against the right connection string.
/// </summary>
public sealed class PlanNavigationController
{
    private readonly Window _owner;
    private readonly Func<string, string, string?, Task> _showPlan;
    private readonly Func<string, string, string?, string?, CancellationToken, Task<string?>> _executeActual;
    private readonly string _serverName;
    private readonly Action<string>? _setStatus;
    private readonly Func<Exception, string> _describeError;
    private BackgroundCancelSource? _actualPlanCts;
    private bool _actualPlanInProgress;

    /// <param name="owner">Host window, owns the dialogs and cancels a running capture when closed.</param>
    /// <param name="showPlan">(planXml, label, queryText) =&gt; opens the plan in the app's viewer.</param>
    /// <param name="executeActual">(databaseName, queryText, estimatedPlanXml, isolationLevel, ct) =&gt; captured actual-plan XML.</param>
    /// <param name="serverName">The server the confirm dialog names (#5639). A host whose server can change between clicks passes the per-click server in <see cref="ActualPlanRunTarget"/> instead.</param>
    /// <param name="setStatus">Optional status-text callback for hosts that have a status line.</param>
    /// <param name="describeError">Words a failed plan read. Null uses the exception's own message.</param>
    public PlanNavigationController(
        Window owner,
        Func<string, string, string?, Task> showPlan,
        Func<string, string, string?, string?, CancellationToken, Task<string?>> executeActual,
        string serverName,
        Action<string>? setStatus = null,
        Func<Exception, string>? describeError = null)
    {
        _owner = owner;
        _showPlan = showPlan;
        _executeActual = executeActual;
        _serverName = serverName;
        _setStatus = setStatus;
        _describeError = describeError ?? (static ex => ex.Message);

        // Closing the host cancels any in-flight actual-plan capture.
        _owner.Closed += (_, _) => _actualPlanCts?.Cancel();
    }

    /// <summary>
    /// Fetches a collected/cached plan via <paramref name="fetchPlanXml"/> and opens it in the viewer.
    /// Shows a friendly message when no plan is available.
    /// </summary>
    /// <param name="labelNote">Read after the fetch and added to the label: what the fetch found out about the plan (#13520).</param>
    public async Task ViewPlanAsync(Func<Task<string?>> fetchPlanXml, string label, string? queryText, Func<string?>? labelNote = null)
    {
        string? planXml;
        try
        {
            _setStatus?.Invoke("Fetching query plan...");
            using (SetBusy())
                planXml = await fetchPlanXml();
        }
        catch (Exception ex)
        {
            if (_owner.IsGone())
            {
                return;
            }

            _setStatus?.Invoke("Error fetching query plan.");
            MessageBox.Show(_owner, $"Error fetching the query plan:\n\n{_describeError(ex)}",
                "Error", MessageBoxButton.OK, MessageBoxImage.Error);
            return;
        }

        if (_owner.IsGone())
        {
            return;
        }

        if (string.IsNullOrWhiteSpace(planXml))
        {
            _setStatus?.Invoke("No plan available.");
            InAppMessage.Show(_owner, "No Plan Available",
                "No query plan is available for this row. The plan may have been evicted from the plan cache since it was last collected.");
            return;
        }

        _setStatus?.Invoke("Ready");
        var note = labelNote?.Invoke();
        await _showPlan(planXml, string.IsNullOrEmpty(note) ? label : $"{label} - {note}", queryText);
    }

    /// <summary>
    /// After confirmation, re-executes <paramref name="queryText"/> on the monitored server with SET STATISTICS XML ON
    /// and opens the actual plan. No-op without query text (procedure rows). The prompt leads with a data-modification
    /// warning when the stored plan writes data or is missing or unreadable (#5639).
    /// </summary>
    /// <param name="fetchPlanXml">Reads the stored plan for that check BEFORE the prompt. Null, a null result or a
    /// failed read count as "no plan" and show the warning. A failed read is said before the prompt (#13796).</param>
    /// <param name="databaseCount">How many databases the row's figures cover (FinOps High Impact, #7695). Above 1, the
    /// prompt says the query also ran in the others.</param>
    /// <param name="target">The server clicked, when the host can change server between clicks (shared FinOps tab).
    /// Prompt and run use it, and the run stops if the selection moved.</param>
    public async Task GetActualPlanAsync(string? queryText, string databaseName, string label,
        Func<Task<string?>>? fetchPlanXml = null, string? isolationLevel = null, ActualPlanRunTarget? target = null, int databaseCount = 1)
    {
        if (string.IsNullOrWhiteSpace(queryText) || queryText == Common.QueryHashIdentity.SharedText)
        {
            MessageBox.Show(_owner, "No query text is available for this row.", "No Query Text",
                MessageBoxButton.OK, MessageBoxImage.Warning);
            return;
        }

        /* #5639: one actual-plan request at a time. The plan lookup below can take a while, and a second click
           meanwhile would queue a second lookup and a second prompt. */
        if (_actualPlanInProgress) return;
        _actualPlanInProgress = true;
        try
        {
            string? estimatedPlanXml = null;
            Exception? planNotRead = null;
            if (fetchPlanXml != null)
            {
                try
                {
                    _setStatus?.Invoke("Looking up the stored plan...");
                    using (SetBusy())
                        estimatedPlanXml = await fetchPlanXml();
                }
                catch (Exception ex)
                {
                    planNotRead = ex; /* a failed lookup is the same as no plan: the warning shows */
                }
            }

            if (planNotRead is not null && !_owner.IsGone() && target?.IsCurrent() != false)
            {
                InAppMessage.Show(_owner, "Plan Not Read",
                    $"The plan of this row could not be read, so whether the query changes data is judged without it: {_describeError(planNotRead)}");
            }

            /* A closed window asks nothing and runs nothing (#13503). */
            if (_owner.IsGone())
            {
                return;
            }

            if (target != null && !target.IsCurrent())
            {
                _setStatus?.Invoke("The selected server changed; nothing was run.");
                return;
            }

            /* #5639: the same data-modification check every other actual-plan entry point runs. The stored plan
               decides it; a missing or unreadable plan is treated as modifying, and the prompt says so. */
            var modification = QueryModificationDetector.Detect(estimatedPlanXml, queryText);
            var modificationWarning = QueryModificationDetector.BuildConsentWarning(modification, databaseName);

            var prompt = new StringBuilder();
            if (modificationWarning.Length > 0)
            {
                prompt.AppendLine(modificationWarning);
                prompt.AppendLine("──────────────────────────────────────────");
                prompt.AppendLine();
            }
            prompt.AppendLine("You are about to execute this query on " +
                QueryModificationDetector.BuildConsentTarget(target?.ServerName ?? _serverName, databaseName) + ".");
            /* #7695: a FinOps High Impact row summed across several databases runs in the one with the most CPU. */
            var otherDatabases = QueryModificationDetector.BuildOtherDatabasesNote(databaseCount);
            if (otherDatabases.Length > 0) prompt.AppendLine(otherDatabases);
            prompt.AppendLine();
            prompt.AppendLine(QueryModificationDetector.BuildConsentQueryText(queryText));
            prompt.AppendLine("Make sure you understand what the query does before proceeding.");
            prompt.AppendLine("The query will execute with SET STATISTICS XML ON to capture the actual plan.");
            prompt.AppendLine("All data results will be discarded.");
            prompt.AppendLine();
            prompt.AppendLine(QueryModificationDetector.CapturedQueryNotice);

            var confirm = MessageBox.Show(_owner, prompt.ToString(),
                QueryModificationDetector.BuildConsentTitle(modification), MessageBoxButton.OKCancel, MessageBoxImage.Warning);
            if (confirm != MessageBoxResult.OK) return;
            if (target != null && !target.IsCurrent())
            {
                _setStatus?.Invoke("The selected server changed; nothing was run.");
                return;
            }

            _actualPlanCts?.Dispose();
            _actualPlanCts = new BackgroundCancelSource();

            string? actualPlanXml;
            try
            {
                _setStatus?.Invoke("Executing query for actual plan...");
                var executeActual = _executeActual;
                if (target != null)
                {
                    executeActual = ((IActualPlanRunner)target).RunQuery;
                }

                using (SetBusy())
                    actualPlanXml = await executeActual(databaseName ?? "", queryText, estimatedPlanXml, isolationLevel, _actualPlanCts.Token);
            }
            catch (Exception) when (_owner.IsGone())
            {
                return; /* the close cancelled the run */
            }
            catch (OperationCanceledException)
            {
                _setStatus?.Invoke("Actual plan capture cancelled.");
                MessageBox.Show(_owner, "The query was cancelled or timed out.", "Cancelled",
                    MessageBoxButton.OK, MessageBoxImage.Information);
                return;
            }
            catch (Exception ex)
            {
                _setStatus?.Invoke("Actual plan capture failed.");
                MessageBox.Show(_owner, $"Failed to get the actual plan:\n\n{ex.Message}", "Error",
                    MessageBoxButton.OK, MessageBoxImage.Error);
                return;
            }

            if (_owner.IsGone())
            {
                return;
            }

            if (string.IsNullOrWhiteSpace(actualPlanXml))
            {
                _setStatus?.Invoke("No actual plan captured.");
                MessageBox.Show(_owner, "The query executed but no execution plan was captured.",
                    "No Plan", MessageBoxButton.OK, MessageBoxImage.Information);
                return;
            }

            _setStatus?.Invoke("Actual plan captured successfully.");
            await _showPlan(actualPlanXml, label, queryText);
        }
        finally
        {
            _actualPlanInProgress = false;
        }
    }

    /// <summary>
    /// The server one "Get Actual Plan" click was made against, captured at click time because the selection can change
    /// while the lookup or prompt is open (#5639). The prompt names <see cref="ServerName"/>, the run uses that server,
    /// and a false <see cref="IsCurrent"/> stops the request.
    /// <para>Runnable only from the controller's gated <c>GetActualPlanAsync</c>: the executor sits in a private field
    /// behind <see cref="IActualPlanRunner"/>, since <c>internal</c> would be visible to both host apps.</para>
    /// </summary>
    public sealed class ActualPlanRunTarget : IActualPlanRunner
    {
        private readonly Func<string, string, string?, string?, CancellationToken, Task<string?>> _execute;

        public ActualPlanRunTarget(
            string serverName,
            Func<bool> isCurrent,
            Func<string, string, string?, string?, CancellationToken, Task<string?>> execute)
        {
            ServerName = serverName;
            IsCurrent = isCurrent;
            _execute = execute;
        }

        public string ServerName { get; }

        public Func<bool> IsCurrent { get; }

        Task<string?> IActualPlanRunner.RunQuery(string databaseName, string queryText, string? estimatedPlanXml, string? isolationLevel, CancellationToken cancellationToken)
            => _execute(databaseName, queryText, estimatedPlanXml, isolationLevel, cancellationToken);
    }

    /// <summary>Runs a target's executor. Private to the controller, so no other type can call it.</summary>
    private interface IActualPlanRunner
    {
        Task<string?> RunQuery(string databaseName, string queryText, string? estimatedPlanXml, string? isolationLevel, CancellationToken cancellationToken);
    }

    private static BusyScope SetBusy()
    {
        Mouse.OverrideCursor = Cursors.Wait;
        return new BusyScope();
    }

    private sealed class BusyScope : IDisposable
    {
        public void Dispose() => Mouse.OverrideCursor = null;
    }
}
