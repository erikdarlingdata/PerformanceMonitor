/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using System.Windows;
using PerformanceMonitor.Ui;

namespace PerformanceMonitorLite.Windows;

/// <summary>
/// A single-line prompt for the tag toolbar actions (New Tag, New Child Tag, Rename). Returns the trimmed name via
/// <see cref="TagName"/>. <see cref="Ok_Click"/> refuses an empty name.
/// </summary>
public partial class TagNameDialog : Window
{
    /// <summary>Writes the entered name while the prompt is open (#12968): null when it saved, else the text to show. An unchanged name
    /// is not written. Unset, OK only closes.</summary>
    internal Func<string, Task<string?>>? Save { get; init; }

    private readonly DialogSave _saver;
    private readonly string _initial;

    /// <summary>The entered name, trimmed. Only meaningful when the dialog returned true.</summary>
    public string TagName => NameBox.Text.Trim();

    public TagNameDialog(string title, string prompt, string initial = "")
    {
        InitializeComponent();
        _saver = new DialogSave(this, SaveButton, StatusText);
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

    private void Ok_Click(object sender, RoutedEventArgs e)
    {
        if (string.IsNullOrWhiteSpace(NameBox.Text))
        {
            StatusText.Text = "A name is required.";
            StatusText.Visibility = Visibility.Visible;
            return;
        }

        var name = TagName;
        _saver.Run(Save is null || name == _initial ? null : () => Save(name));
    }
}
