/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Input;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// #12277 part C: the "Index candidates" panel beside the single hypothetical-index check. One tick per ranked candidate (at most
/// <see cref="PgIndexCandidateSelection.MaxChecked"/>), and "Check selected" sends ONE <c>test_hypothetical_indexes</c> command.
/// </summary>
public partial class ViewerServerTab
{
    private PgIndexCandidateSelection? _pgCandidateSelection;

    private string? _pgCandidateLoginReason;

    private bool _pgCandidateCheckRunning;

    /// <summary>Test seam: answers the check in place of the service.</summary>
    internal Func<Task<CommandResult?>>? PgCandidateCheckOverride { get; set; }

    private void UpdatePgCandidateButton()
    {
        var reason = _pgCandidateSelection?.DisabledReason ?? PgIndexCandidateSelection.NothingCheckedText;
        PgCheckSelectedButton.IsEnabled = _pgCandidateSelection is { CanRun: true } && !_pgCandidateCheckRunning;
        PgCheckSelectedButton.ToolTip = PgCheckSelectedButton.IsEnabled ? null : reason;
        PgCheckSelectedReason.Text = _pgCandidateSelection is null || _pgCandidateSelection.CanRun ? string.Empty : reason;
    }

    private async void PgCheckSelected_Click(object sender, RoutedEventArgs e)
    {
        if (_pgCandidateSelection is not { CanRun: true } selection || _pgCandidateCheckRunning)
        {
            return;
        }

        /* The range, not the list: every refresh makes a new list, and a check can outlast a refresh. */
        var range = HeldRange;
        _pgCandidateCheckRunning = true;
        UpdatePgCandidateButton();
        PerformanceMonitor.Ui.EmptyState.SetMessage(PgIndexCandidateResultsNote, $"Checking {selection.Checked.Count} candidates. The service plans every statement twice, so this can take a minute or two.");

        try
        {
            Mouse.OverrideCursor = Cursors.Wait;

            var result = await (PgCandidateCheckOverride?.Invoke() ?? _dataService.RunCommandAsync(
                "test_hypothetical_indexes", _server.ServerId, selection.BuildArgs(), requestedBy: Environment.UserName,
                timeout: PgIndexCandidateSelection.CommandTimeout));

            if (HeldRange.Equals(range))
            {
                ShowPgCandidateResults(result);
            }
            else
            {
                ShowPgCandidateRangeChanged();
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !HeldRange.Equals(range))
        {
            ShowPgCandidateRangeChanged();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            PgIndexCandidateResultsGrid.ItemsSource = null;
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgIndexCandidateResultsNote, $"The check could not be run: {ex.Message}");
        }
        finally
        {
            Mouse.OverrideCursor = null;
            _pgCandidateCheckRunning = false;
            UpdatePgCandidateButton();
        }
    }

    private void ShowPgCandidateRangeChanged()
    {
        PgIndexCandidateResultsGrid.ItemsSource = null;
        PerformanceMonitor.Ui.EmptyState.SetMessage(PgIndexCandidateResultsNote, "The range changed during the check. Check again.");
    }

    private void ShowPgCandidateResults(CommandResult? result)
    {
        if (result is null)
        {
            PgIndexCandidateResultsGrid.ItemsSource = null;
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgIndexCandidateResultsNote, "The service has started the check and has not answered in time. Nothing is left behind on the server: the session is reset even when the call is abandoned. Try again later.");
            return;
        }

        if (!string.Equals(result.Status, "succeeded", StringComparison.OrdinalIgnoreCase))
        {
            PgIndexCandidateResultsGrid.ItemsSource = null;
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgIndexCandidateResultsNote, "The check did not run: " + (Explanation(result.ResultJson) ?? result.ResultStatus ?? "No reason was given."));
            return;
        }

        var rows = PgIndexCandidateResults.Parse(result.ResultJson);
        PgIndexCandidateResultsGrid.ItemsSource = rows;
        PerformanceMonitor.Ui.EmptyState.SetMessage(PgIndexCandidateResultsNote, rows.Count == 0
            ? "The check ran and returned no candidate."
            : string.Format(CultureInfo.CurrentCulture,
                "{0} candidates, best saving first. A saving is the planner's estimated cost drop over the statements checked, not a measured time. Expand a row for its statements.",
                rows.Count));
    }
}
