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

namespace PerformanceMonitor.Ui;

/// <summary>
/// Runs an edit dialog's store write while the dialog is open (#12961). A refusal or an exception shows in the dialog's status
/// line and keeps everything typed. The dialog closes with true only when the write succeeded.
/// </summary>
public sealed class DialogSave
{
    private readonly Window _dialog;
    private readonly Button _saveButton;
    private readonly TextBlock _status;
    private bool _saving;

    public DialogSave(Window dialog, Button saveButton, TextBlock status)
    {
        _dialog = dialog ?? throw new ArgumentNullException(nameof(dialog));
        _saveButton = saveButton ?? throw new ArgumentNullException(nameof(saveButton));
        _status = status ?? throw new ArgumentNullException(nameof(status));
        /* A save in flight keeps the window open, so its answer has somewhere to show. */
        _dialog.Closing += (_, e) => e.Cancel |= _saving;
    }

    /// <summary>Runs <paramref name="save"/>, which answers null when it saved and otherwise the text to show. A null delegate closes the dialog.</summary>
    public void Run(Func<Task<string?>>? save)
    {
        if (save is null)
        {
            _dialog.DialogResult = true;
            return;
        }

        RunSave(save);
    }

    private async void RunSave(Func<Task<string?>> save)
    {
        _saveButton.IsEnabled = false;
        _status.Text = "";
        _saving = true;
        string? refusal;
        try
        {
            refusal = await save();
        }
        catch (Exception ex)
        {
            refusal = ex.Message;
        }

        _saving = false;
        _saveButton.IsEnabled = true;
        if (refusal is not null)
        {
            _status.Text = refusal;
            _status.SetResourceReference(TextBlock.ForegroundProperty, "WarningTextBrush");
            _status.Visibility = Visibility.Visible;
            return;
        }

        _dialog.DialogResult = true;
    }
}
