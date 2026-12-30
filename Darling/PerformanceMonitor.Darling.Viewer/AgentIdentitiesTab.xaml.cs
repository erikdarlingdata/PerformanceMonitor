/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>The Agent Identities tab of the Investigations window (#14040). It only reads. A failed read goes to <see cref="Status"/>.</summary>
public partial class AgentIdentitiesTab : UserControl
{
    private static readonly AgentIdentityServer s_allServers = new(0, "All servers");
    private readonly ReloadOrder _order = new();
    private ViewerDataService? _dataService;
    private bool _filling;

    public AgentIdentitiesTab()
    {
        InitializeComponent();
        ReadIdentities = serverId => _dataService!.ReadAgentIdentitiesAsync(serverId);
    }

    /// <summary>The read of every list. Settable for tests.</summary>
    internal Func<int?, Task<AgentIdentitiesRead>> ReadIdentities { get; set; }

    /// <summary>The sentence of a failed read, for the host's status line.</summary>
    public event Action<string>? Status;

    internal void Initialize(ViewerDataService dataService) => _dataService = dataService ?? throw new ArgumentNullException(nameof(dataService));

    internal async Task LoadAsync()
    {
        if (_dataService is null)
            return;
        var load = _order.Begin();
        var timer = new ViewerLoadTimer();
        if (IdentitiesGrid.ItemsSource is null)
            Clear();
        try
        {
            var picked = ServerPicker.SelectedItem as AgentIdentityServer ?? s_allServers;
            var read = await ViewerServerTab.Timed(timer, "agent identities read",
                ReadIdentities(ReferenceEquals(picked, s_allServers) ? null : picked.ServerId));
            if (!_order.IsNewest(load))
                return;
            Show(read, picked);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            var line = ViewerRefreshFailure.Report("Agent Identities", timer, ex);
            if (!_order.IsNewest(load))
                return;
            if (IdentitiesGrid.ItemsSource is null)
            {
                foreach (var grid in Grids)
                    EmptyState.Show(grid, true, "Could not be read.");
            }

            Status?.Invoke(line);
        }
    }

    private DataGrid[] Grids => [IdentitiesGrid, GrantsGrid, ChangesGrid, AlertsGrid, ActivityGrid];

    internal void Show(AgentIdentitiesRead read, AgentIdentityServer picked)
    {
        var shown = FillServers(read.Servers, picked);
        Fill(read, ReferenceEquals(shown, s_allServers) ? null : shown.ServerName);
    }

    /// <summary>Shows the loading text in place of any rows, so a read that is slow or fails leaves none of the last picked server's under the new name.</summary>
    private void Clear()
    {
        CutText.Text = "";
        foreach (var grid in Grids)
        {
            grid.ItemsSource = null;
            EmptyState.Show(grid, false);
            EmptyState.ShowLoading(grid, true);
        }
    }

    private void Fill(AgentIdentitiesRead read, string? pickedServer)
    {
        IdentitiesGrid.ItemsSource = read.Permissions.Identities.Select(i => new AgentIdentityViewRow(i, read.Names)).ToList();
        var grants = read.Permissions.Identities.SelectMany(i => i.Grants.Select(g => new AgentGrantViewRow(i, g, read.Names))).ToList();
        GrantsGrid.ItemsSource = grants;
        ChangesGrid.ItemsSource = read.Changes.Select(c => new AgentGrantChangeViewRow(c, read.Names)).ToList();
        AlertsGrid.ItemsSource = read.Alerts.Select(a => new AgentIdentityAlertViewRow(a, read.Names)).ToList();
        ActivityGrid.ItemsSource = read.ActivityRows;
        CutText.Text = read.CutText;
        EmptyState.Show(IdentitiesGrid, read.Permissions.Identities.Count == 0,
            read.Permissions.MarkCount > 0 ? "No marked identity applies to a SQL Server that Darling reads." : AgentIdentitiesRead.NoMarkText(pickedServer));
        /* An identity past the cut can hold grants, so a cut list speaks only for the ones it shows. */
        EmptyState.Show(GrantsGrid, grants.Count == 0,
            read.Permissions.IdentityCount > read.Permissions.Identities.Count ? "No grant is stored for the identities shown." : "No grant is stored.");
        EmptyState.Show(ChangesGrid, read.Changes.Count == 0, read.ChangesEmptyText(pickedServer));
        EmptyState.Show(AlertsGrid, read.Alerts.Count == 0, "No agent identity alert in the last 30 days, not counting dismissed ones.");
        EmptyState.Show(ActivityGrid, read.Activity.Count == 0, read.ActivityEmptyText(pickedServer));
    }

    /// <summary>Fills the picker and returns the item it shows.</summary>
    private AgentIdentityServer FillServers(IReadOnlyList<AgentIdentityServer> servers, AgentIdentityServer picked)
    {
        _filling = true;
        try
        {
            /* A picked server that left the registry stays in the list, so the picker names what the grids show. */
            var items = new List<AgentIdentityServer> { s_allServers };
            var labels = ServerPickerLabels.Of(servers.Select(static s => (s.ServerName, s.Address)).ToList());
            items.AddRange(servers.Select((s, i) => s with { ServerName = labels[i] }));
            var shown = items.FirstOrDefault(s => s.ServerId == picked.ServerId);
            if (shown is null)
                items.Add(shown = picked);
            ServerPicker.ItemsSource = items;
            ServerPicker.SelectedItem = shown;
            return shown;
        }
        finally
        {
            _filling = false;
        }
    }

    private void ListsScroll_PreviewMouseWheel(object sender, System.Windows.Input.MouseWheelEventArgs e) => PageScroll.ForwardWheel(sender, e);

    private async void ServerPicker_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (_filling)
            return;
        Clear();
        await LoadAsync();
    }
}
