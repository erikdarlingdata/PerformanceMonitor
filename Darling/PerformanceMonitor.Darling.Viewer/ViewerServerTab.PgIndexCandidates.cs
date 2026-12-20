/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Input;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// #12277 part C: the "Index candidates" panel beside the single hypothetical-index check. It lists the ranked candidates for the selected window, one tick per row (at most
/// <see cref="PgIndexCandidateSelection.MaxChecked"/>), and "Check selected" sends ONE <c>test_hypothetical_indexes</c> command through the same command plane and poll the single check uses.
/// The rules (what can be ticked, what a result row says) are in <see cref="PgIndexCandidateSelection"/> and <see cref="PgIndexCandidateResults"/> so they are tested without a window.
/// </summary>
public partial class ViewerServerTab
{
    private PgIndexCandidateSelection? _pgCandidateSelection;

    private string? _pgCandidateLoginReason;

    private bool _pgCandidateCheckRunning;

    /// <summary>Loads the candidate list for the window. A failure shows its sentence on the panel and never breaks the tab.</summary>
    private async Task LoadPgIndexCandidatesAsync(DateTime startUtc, DateTime endUtc)
    {
        try
        {
            var hasLogin = await _dataService.HasHypotheticalIndexLoginAsync(_server.ServerId);
            _pgCandidateLoginReason = hasLogin switch
            {
                true => null,
                false => HypotheticalIndexLoginText.NoLogin(_server.DisplayName),
                null => "Whether this server has a hypothetical-index login could not be read from the store.",
            };

            var read = await _dataService.GetPgIndexCandidatesAsync(_server.ServerId, startUtc, endUtc);
            var rows = read.Candidates.Take(PgIndexCandidateListLimit).ToList();

            _pgCandidateSelection = new PgIndexCandidateSelection(rows, _pgCandidateLoginReason);
            _pgCandidateSelection.Changed += UpdatePgCandidateButton;
            PgIndexCandidatesGrid.ItemsSource = _pgCandidateSelection.Rows;

            PgIndexCandidatesNote.Text = rows.Count == 0
                ? "No index candidate in this window: no sampled predicate and no foreign key without an index. " + string.Join(" ", read.Notes)
                : $"{rows.Count} ranked candidates for this window (best first), none checked against the planner yet. Tick up to {PgIndexCandidateSelection.MaxChecked} of one database "
                  + "and press Check selected. Nothing is executed and no index is built. " + string.Join(" ", read.Notes);

            UpdatePgCandidateButton();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _pgCandidateSelection = null;
            PgIndexCandidatesGrid.ItemsSource = null;
            PgIndexCandidatesNote.Text = $"The index candidates could not be read: {ex.Message}";
            UpdatePgCandidateButton();
        }
    }

    /// <summary>The panel lists the busiest candidates only: the check takes ten, so a longer list is a scroll with nothing behind it.</summary>
    private const int PgIndexCandidateListLimit = 50;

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

        _pgCandidateCheckRunning = true;
        UpdatePgCandidateButton();
        PgIndexCandidateResultsNote.Text = $"Checking {selection.Checked.Count} candidates. The service plans every statement twice, so this can take a minute or two.";

        try
        {
            Mouse.OverrideCursor = Cursors.Wait;

            var result = await _dataService.RunCommandAsync(
                "test_hypothetical_indexes", _server.ServerId, selection.BuildArgs(), requestedBy: Environment.UserName,
                timeout: PgIndexCandidateSelection.CommandTimeout);

            ShowPgCandidateResults(result);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            PgIndexCandidateResultsGrid.ItemsSource = null;
            PgIndexCandidateResultsNote.Text = $"The check could not be run: {ex.Message}";
        }
        finally
        {
            Mouse.OverrideCursor = null;
            _pgCandidateCheckRunning = false;
            UpdatePgCandidateButton();
        }
    }

    private void ShowPgCandidateResults(CommandResult? result)
    {
        if (result is null)
        {
            PgIndexCandidateResultsGrid.ItemsSource = null;
            PgIndexCandidateResultsNote.Text = "The service has started the check and has not answered in time. Nothing is left behind on the server: the session is reset even when the call is abandoned. Try again later.";
            return;
        }

        if (!string.Equals(result.Status, "succeeded", StringComparison.OrdinalIgnoreCase))
        {
            PgIndexCandidateResultsGrid.ItemsSource = null;
            PgIndexCandidateResultsNote.Text = "The check did not run. " + (Explanation(result.ResultJson) ?? result.ResultStatus ?? "No reason was given.");
            return;
        }

        var rows = PgIndexCandidateResults.Parse(result.ResultJson);
        PgIndexCandidateResultsGrid.ItemsSource = rows;
        PgIndexCandidateResultsNote.Text = rows.Count == 0
            ? "The check ran and returned no candidate."
            : string.Format(CultureInfo.CurrentCulture,
                "{0} candidates, best saving first. A saving is the planner's estimated cost drop over the statements checked, not a measured time. Expand a row for its statements.",
                rows.Count);
    }
}
