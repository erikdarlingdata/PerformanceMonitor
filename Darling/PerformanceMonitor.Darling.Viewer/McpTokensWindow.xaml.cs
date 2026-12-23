/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>Every personal MCP token, and revoke, for an administrator (#12805). The web page makes them.</summary>
public partial class McpTokensWindow : Window
{
    private readonly ViewerDataService _dataService;
    private readonly bool _readOnly;
    private bool _busy;

    public McpTokensWindow(ViewerDataService dataService)
        : this(dataService, dataService?.IsReadOnly ?? false)
    {
        Loaded += async (_, _) => await LoadAsync();
    }

    /// <summary>The seam the tests use: the seat's role is given and nothing is read on load.</summary>
    internal McpTokensWindow(ViewerDataService dataService, bool readOnly)
    {
        InitializeComponent();
        _dataService = dataService ?? throw new ArgumentNullException(nameof(dataService));
        _readOnly = readOnly;
        Confirm = row => MessageBox.Show(this, ConfirmationText(row), "Revoke token", MessageBoxButton.OKCancel, MessageBoxImage.Warning)
            == MessageBoxResult.OK;
        SetButtons();
    }

    /// <summary>Asks before a revoke and answers whether to go on. A message box by default.</summary>
    internal Func<PersonalTokenViewRow, bool> Confirm { get; set; }

    internal static string ConfirmationText(PersonalTokenViewRow row) =>
        "Revoke the token \"" + row.Name + "\""
        + (row.Subject.Length > 0 ? " (belonging to " + row.Subject + ")" : "")
        + "? Any MCP client using it stops working at once, and it cannot be undone.";

    private PersonalTokenViewRow? Selected => TokensGrid.SelectedItem as PersonalTokenViewRow;

    private void SetButtons()
    {
        RefreshButton.Visibility = _readOnly ? Visibility.Collapsed : Visibility.Visible;
        RevokeButton.Visibility = RefreshButton.Visibility;
        RefreshButton.IsEnabled = !_busy;
        RevokeButton.IsEnabled = !_busy && !_readOnly && Selected?.IsLive == true;
    }

    internal async Task LoadAsync(string? note = null)
    {
        if (_readOnly)
        {
            EmptyState.SetText(TokensGrid, ViewerDataService.PersonalTokensNeedEditText);
            return;
        }

        _busy = true;
        SetButtons();
        StatusText.Text = "Loading...";
        try
        {
            Show(await _dataService.RequestPersonalTokensAsync(), note);
        }
        catch (ViewerReadOnlyException)
        {
            Show(new PersonalTokenListAnswer([], false, ViewerDataService.PersonalTokensNeedEditText), note);
        }
        catch (Exception ex)
        {
            ViewerLogger.Error("McpTokens", "Could not list MCP tokens", ex);
            Show(new PersonalTokenListAnswer([], false, ViewerDataService.PersonalTokensListFailedText), note);
        }
        finally
        {
            _busy = false;
            SetButtons();
        }
    }

    /// <summary>Draws one answer. A failed read says why in the grid, never "no tokens".</summary>
    internal void Show(PersonalTokenListAnswer answer, string? note = null)
    {
        TokensGrid.ItemsSource = answer.Rows;
        EmptyState.SetText(TokensGrid, answer.Message ?? "No tokens.");
        var cut = answer.Truncated
            ? "Only " + answer.Rows.Count + " tokens are shown; expired and revoked ones are left out first, then the oldest active ones."
            : "";
        StatusText.Text = string.Join(" ", note ?? "", cut).Trim();
    }

    private void TokensGrid_SelectionChanged(object sender, SelectionChangedEventArgs e) => SetButtons();

    private async void Refresh_Click(object sender, RoutedEventArgs e) => await LoadAsync();

    private async void Revoke_Click(object sender, RoutedEventArgs e)
    {
        if (_busy || _readOnly || Selected is not { IsLive: true } row || !Confirm(row))
        {
            return;
        }

        _busy = true;
        SetButtons();
        string? failure;
        try
        {
            failure = await _dataService.RevokePersonalTokenAsync(row.Id);
        }
        catch (ViewerReadOnlyException)
        {
            failure = ViewerDataService.PersonalTokensNeedEditText;
        }
        catch (Exception ex)
        {
            ViewerLogger.Error("McpTokens", "Could not revoke an MCP token", ex);
            failure = ViewerDataService.PersonalTokensRevokeFailedText;
        }

        await LoadAsync(failure);
    }

    private void Close_Click(object sender, RoutedEventArgs e) => Close();
}
