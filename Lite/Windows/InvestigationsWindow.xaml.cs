/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Investigations;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Windows;

/// <summary>
/// The investigations panel (#5904): requests newest first, with the reports and journal of the picked one. Read only,
/// through <see cref="InvestigationPanelReader"/> at full detail (mcp_data_detail masks agents over MCP only). The Agent Identities tab (#14085) can also mark and unmark.
/// </summary>
public partial class InvestigationsWindow : Window
{
    private sealed record Choice(string Value, string Label);

    private static readonly Choice[] States =
    {
        new("", "All states"), new("open", "Open"), new("claimed", "Claimed"),
        new("reported", "Reported"), new("closed", "Closed"), new("expired", "Expired"),
    };

    private static readonly Choice[] Families =
    {
        new("", "All families"), new("blocking", "Blocking"), new("query_performance", "Query performance"),
        new("resources", "Resources"), new("availability", "Availability"), new("jobs", "Jobs"),
        new("self_monitor", "Self monitor"), new("security", "Security"), new("other", "Other"),
    };

    private readonly InvestigationPanelReader _reader;
    private readonly string _noMatchText;
    private int _listSeq;
    private int _detailSeq;
    private bool _ready;

    internal InvestigationsWindow(InvestigationPanelReader reader, AgentIdentitiesViewModel? agentIdentities = null)
    {
        InitializeComponent();
        if (agentIdentities is null)
        {
            AgentIdentitiesItem.Visibility = Visibility.Collapsed;
        }
        else
        {
            AgentIdentities.Initialize(agentIdentities);
        }

        /* Opens taller than a 768 screen's work area, so cap it to the work area of the monitor it is on the way the Add Server
           dialog does, once there is an HWND to ask which monitor, and again when the window is dragged to another. */
        SourceInitialized += (_, _) => WindowWorkArea.Clamp(this);
        LocationChanged += (_, _) => WindowWorkArea.Clamp(this);
        _reader = reader;
        _noMatchText = NoRequestsMessage.Text;
        StateCombo.ItemsSource = States;
        StateCombo.SelectedIndex = 0;
        FamilyCombo.ItemsSource = Families;
        FamilyCombo.SelectedIndex = 0;
        _ready = true;
        Loaded += async (_, _) => await LoadListAsync();
    }

    private async Task LoadListAsync()
    {
        var seq = ++_listSeq;
        var state = StateCombo.SelectedValue as string;
        var family = FamilyCombo.SelectedValue as string;
        StatusText.Text = "Loading...";
        try
        {
            var (requests, truncated) = await Task.Run(() => _reader.ListAsync(state, family));
            if (seq != _listSeq)
            {
                return;
            }

            var pending = requests.Count == 0 ? _reader.PendingRestoreMessage() : null;
            RequestsGrid.ItemsSource = requests;
            NoRequestsMessage.Text = pending ?? _noMatchText;
            NoRequestsMessage.Visibility = requests.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
            StatusText.Text = requests.Count == 0
                ? pending is null ? "No investigation requests." : "The saved investigation requests are not loaded."
                : requests.Count + " requests shown" + (truncated ? "; older ones are not listed. Narrow the state or family." : "");
            /* #8007: the new list clears the pick. InvestigationPanelRequest is a record, so a new list that holds an equal request
               keeps it selected unless the pick is cleared here; a null pick starts no detail read. A detail read still out is then
               for a request the window no longer has picked, and maybe no longer lists. Its answer is discarded, or it would draw
               that request's pane under a cleared grid. */
            RequestsGrid.SelectedItem = null;
            ++_detailSeq;
            ClearDetail("Pick a request to see its reports and journal.");
        }
        catch (Exception ex)
        {
            AppLogger.Error("Investigations", $"Could not read the investigation requests: {ex.Message}", ex);
            if (seq == _listSeq)
            {
                StatusText.Text = "Could not read the investigation requests: " + ex.Message;
            }
        }
    }

    private async Task LoadDetailAsync(Guid requestId)
    {
        var seq = ++_detailSeq;
        ClearDetail("Loading this request...");
        try
        {
            var detail = await Task.Run(() => _reader.ReadDetailAsync(requestId));
            if (seq != _detailSeq)
            {
                return;
            }

            if (detail is null)
            {
                ClearDetail(_reader.PendingRestoreMessage() ?? "This request is gone.");
                return;
            }

            ShowDetail(detail);
        }
        catch (Exception ex)
        {
            AppLogger.Error("Investigations", $"Could not read investigation request {requestId}: {ex.Message}", ex);
            if (seq == _detailSeq)
            {
                ClearDetail("Could not read this request: " + ex.Message);
            }
        }
    }

    private void ShowDetail(InvestigationPanelDetail detail)
    {
        var r = detail.Request;
        var facts = string.Join(", ", new[]
        {
            "State " + r.State,
            r.ClaimedBy is null ? "no agent" : "agent " + r.ClaimedBy,
            detail.Claimed.Length > 0 ? "claimed " + detail.Claimed : "never claimed",
            r.ReportedAtUtc is null ? "not reported" : "reported " + InvestigationPanelReader.LocalText(r.ReportedAtUtc),
        });
        DetailHead.Text = "Request on " + detail.ServerName + " (" + r.Family + "): " + facts;
        ReportsList.ItemsSource = detail.Reports;
        NoReportsText.Visibility = detail.Reports.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
        var hasBrief = detail.Brief is not null;
        BriefHead.Visibility = BriefBox.Visibility = hasBrief ? Visibility.Visible : Visibility.Collapsed;
        BriefBox.Text = detail.Brief ?? "";
        JournalGrid.ItemsSource = detail.Journal;
        JournalNote.Visibility = detail.JournalTruncated ? Visibility.Visible : Visibility.Collapsed;
        NoJournalMessage.Visibility = detail.Journal.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
    }

    private void ClearDetail(string head)
    {
        DetailHead.Text = head;
        ReportsList.ItemsSource = Array.Empty<InvestigationPanelReport>();
        NoReportsText.Visibility = Visibility.Collapsed;
        BriefHead.Visibility = BriefBox.Visibility = Visibility.Collapsed;
        JournalGrid.ItemsSource = Array.Empty<InvestigationPanelJournalRow>();
        JournalNote.Visibility = Visibility.Collapsed;
        NoJournalMessage.Visibility = Visibility.Collapsed;
    }

    private async void Filter_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (_ready)
        {
            await LoadListAsync();
        }
    }

    private async void Refresh_Click(object sender, RoutedEventArgs e) => await LoadListAsync();

    private async void RequestsGrid_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (RequestsGrid.SelectedItem is InvestigationPanelRequest picked)
        {
            await LoadDetailAsync(picked.RequestId);
        }
    }
}
