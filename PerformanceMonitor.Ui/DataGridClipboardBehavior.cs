/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using System.Windows;
using System.Windows.Controls;

namespace PerformanceMonitor.Ui;

/// <summary>
/// Attached behavior that fixes DataGrid clipboard copy when column headers
/// are elements: a panel (e.g. filter button + text in a StackPanel or DockPanel) or a TextBlock. Without this, copied headers
/// show "System.Windows.Controls.StackPanel" or "System.Windows.Controls.TextBlock" instead of the column name.
/// </summary>
public static class DataGridClipboardBehavior
{
    public static readonly DependencyProperty FixHeaderCopyProperty =
        DependencyProperty.RegisterAttached(
            "FixHeaderCopy",
            typeof(bool),
            typeof(DataGridClipboardBehavior),
            new PropertyMetadata(false, OnFixHeaderCopyChanged));

    public static bool GetFixHeaderCopy(DependencyObject obj) => (bool)obj.GetValue(FixHeaderCopyProperty);
    public static void SetFixHeaderCopy(DependencyObject obj, bool value) => obj.SetValue(FixHeaderCopyProperty, value);

    private static void OnFixHeaderCopyChanged(DependencyObject d, DependencyPropertyChangedEventArgs e)
    {
        if (d is DataGrid grid && (bool)e.NewValue)
        {
            grid.CopyingRowClipboardContent += FixHeaderCopy;
        }
    }

    /// <summary>
    /// Extracts the display text from a DataGrid column header: the text of a TextBlock or panel
    /// header (see <see cref="ElementHeaderText"/>), else the header's ToString.
    /// </summary>
    public static string GetHeaderText(DataGridColumn column) =>
        ElementHeaderText(column.Header) ?? column.Header?.ToString() ?? "";

    /// <summary>
    /// A TextBlock header's own text, or the first TextBlock of a panel header (StackPanel, DockPanel); null for any other header.
    /// Both header readers use it so they cannot drift apart (#12259).
    /// </summary>
    private static string? ElementHeaderText(object? header) => header switch
    {
        TextBlock textBlock => textBlock.Text,
        Panel panel => panel.Children.OfType<TextBlock>().FirstOrDefault()?.Text,
        _ => null,
    };

    /// <summary>
    /// Event handler that can be wired directly to DataGrid.CopyingRowClipboardContent. It fixes the header
    /// row (see the class summary) and, on every data row, passes text cells through
    /// <see cref="SpreadsheetText.NeutralizeClipboardCell"/>: tabs and line breaks inside a cell become one space,
    /// and a cell that starts with a formula character is pasted into a spreadsheet as text. Cells that are not strings (numbers, dates) are left as they are.
    /// </summary>
    public static void FixHeaderCopy(object? sender, DataGridRowClipboardEventArgs e)
    {
        for (int i = 0; i < e.ClipboardRowContent.Count; i++)
        {
            var cell = e.ClipboardRowContent[i];
            if (!e.IsColumnHeadersRow)
            {
                if (cell.Content is string text)
                {
                    var safe = SpreadsheetText.NeutralizeClipboardCell(text);
                    if (!ReferenceEquals(safe, text))
                    {
                        e.ClipboardRowContent[i] = new DataGridClipboardCellContent(cell.Item, cell.Column, safe);
                    }
                }

                continue;
            }

            if (ElementHeaderText(cell.Column?.Header) is { } headerText)
            {
                e.ClipboardRowContent[i] = new DataGridClipboardCellContent(cell.Item, cell.Column, headerText);
            }
        }
    }
}
