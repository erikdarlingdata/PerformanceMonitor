/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Threading.Tasks;
using System.Windows;

namespace PerformanceMonitorLite.Windows;

/// <summary>
/// A single-line prompt for the tag toolbar actions (New Tag, New Child Tag, Rename). Returns the trimmed name via
/// <see cref="TagName"/>. <see cref="Ok_Click"/> rejects an empty name. With a save function the dialog writes the name
/// itself: it closes when the function returns null, and otherwise stays open with the returned refusal under the box.
/// </summary>
public partial class TagNameDialog : Window
{
    private readonly Func<string, Task<string?>>? _save;
    private readonly string _initial;
    private bool _saving;

    /// <summary>The entered name, trimmed. Only meaningful when the dialog returned true.</summary>
    public string TagName => NameBox.Text.Trim();

    public TagNameDialog(string title, string prompt, string initial = "", Func<string, Task<string?>>? save = null)
    {
        InitializeComponent();
        _save = save;
        _initial = initial;

        Title = title;
        PromptLabel.Text = prompt;
        NameBox.Text = initial;

        Loaded += (_, _) =>
        {
            NameBox.Focus();
            NameBox.SelectAll();
        };
    }

    /* Closing during the write would hide its refusal. */
    protected override void OnClosing(CancelEventArgs e)
    {
        e.Cancel = _saving;
        base.OnClosing(e);
    }

    private async void Ok_Click(object sender, RoutedEventArgs e)
    {
        if (string.IsNullOrWhiteSpace(NameBox.Text))
        {
            return;
        }

        if (_save is not null && TagName != _initial)
        {
            _saving = true;
            IsEnabled = false;
            string? refusal;
            try
            {
                refusal = await _save(TagName);
            }
            catch (Exception ex)
            {
                refusal = ex.Message;
            }

            _saving = false;
            IsEnabled = true;
            if (refusal is not null)
            {
                RefusalText.Text = refusal;
                RefusalText.Visibility = Visibility.Visible;
                NameBox.Focus();
                return;
            }
        }

        DialogResult = true;
    }
}
