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
using System.Reflection;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using System.Windows.Documents;
using PerformanceMonitor.Ui;
using Xunit;

/// <summary>
/// Opens the column filter popup of a window or tab the way a click on the header's filter button does, and filters through its controls.
/// Lives in Darling.Tests and is compiled into Lite.Tests by a link; global namespace so both suites use it without a <c>using</c>.
/// </summary>
internal static class WindowFilterPopupProbe
{
    /// <summary>The window's popup lists a text column's values, filters stay over a refresh, and Clear all shows every row again.</summary>
    internal static void Check<TRow>(Window window, string gridName, string textColumn, string numberColumn, Func<string, long, TRow> row)
        where TRow : class =>
        Check(window, gridName, textColumn, numberColumn, row, null, null);

    /// <summary>The same check where <paramref name="load"/> gives the rows and <paramref name="texts"/> names the count and the empty sentence beside the grid.</summary>
    internal static void Check<TRow>(
        Window window, string gridName, string textColumn, string numberColumn, Func<string, long, TRow> row,
        Action<List<TRow>>? load, (string Count, string Empty)? texts)
        where TRow : class
    {
        var owner = window.Content as UserControl ?? (Control)window;
        var grid = (DataGrid)owner.FindName(gridName);
        /* Every header's button is in the visual tree, also for a column past the edge and for a grid with no rows. */
        grid.EnableColumnVirtualization = false;
        StaTestThread.ShowOffScreen(window);
        try
        {
            ClippedTextProbe.Settle(window);
            var manager = (DataGridFilterManager<TRow>)owner.GetType()
                .GetField("_filterManager", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(owner)!;
            load ??= manager.UpdateData;
            List<TRow> Rows() => [row("ValueA", 1), row("ValueB", 77), row("ValueB", 2)];
            void CountSays(string expected)
            {
                if (texts is not null)
                    Assert.Equal(expected, ((TextBlock)owner.FindName(texts.Value.Count)).Text.Split(' ')[0]);
            }
            void EmptySentenceIs(Visibility expected)
            {
                if (texts is not null)
                    Assert.Equal(expected, ((TextBlock)owner.FindName(texts.Value.Empty)).Visibility);
            }
            void DismissAllIs(bool enabled)
            {
                if (owner.FindName("DismissAllButton") is Button button)
                    Assert.Equal(enabled, button.IsEnabled);
            }
            load(Rows());

            var popup = Open(window, grid, textColumn);
            Assert.NotNull(popup.ListModel);
            Assert.Equal(["ValueA", "ValueB"], popup.ListModel.Entries.Where(e => !e.IsBlank).Select(e => e.Value!));
            Assert.Equal(Visibility.Collapsed, ClearAll(popup).Visibility);

            popup.ListModel.Entries.Single(e => e.Value == "ValueA").IsTicked = false;
            Click(ApplyButton(popup));
            Assert.Equal(2, grid.Items.Count);
            CountSays("2");

            load(Rows());
            Assert.Equal(2, grid.Items.Count);

            popup = Open(window, grid, numberColumn);
            Assert.Null(popup.ListModel);
            ((TextBox)popup.FindName("ValueTextBox")).Text = "77";
            Click(ApplyButton(popup));
            Assert.Single(grid.Items);

            /* A refresh while the filters hide every row, then Clear all. */
            popup = Open(window, grid, numberColumn);
            ((TextBox)popup.FindName("ValueTextBox")).Text = "999";
            Click(ApplyButton(popup));
            CountSays("");
            load(Rows());
            Assert.Empty(grid.Items);
            EmptySentenceIs(Visibility.Visible);

            popup = Open(window, grid, numberColumn);
            Assert.Equal(Visibility.Visible, ClearAll(popup).Visibility);
            Click(ClearAll(popup));
            Assert.Empty(manager.Filters);
            Assert.Equal(3, grid.Items.Count);
            CountSays("3");
            EmptySentenceIs(Visibility.Collapsed);
            if (texts is null)
                return;

            /* The link that the grid shows when its filters hide every row clears them the same way. */
            DismissAllIs(true);
            popup = Open(window, grid, numberColumn);
            ((TextBox)popup.FindName("ValueTextBox")).Text = "999";
            Click(ApplyButton(popup));
            DismissAllIs(false);
            load(Rows());
            ClippedTextProbe.Settle(window);
            var link = ClippedTextProbe.Descendants(window).OfType<TextBlock>().SelectMany(t => t.Inlines.OfType<Hyperlink>())
                .Single(h => h.Inlines.FirstInline is Run { Text: EmptyState.ClearFiltersLinkText });
            link.RaiseEvent(new RoutedEventArgs(Hyperlink.ClickEvent));
            Assert.Equal(3, grid.Items.Count);
            CountSays("3");
            EmptySentenceIs(Visibility.Collapsed);
            DismissAllIs(true);
        }
        finally
        {
            window.Close();
        }
    }

    private static ColumnFilterPopup Open(Window window, DataGrid grid, string columnName)
    {
        var column = grid.Columns.Single(c => c.Header is Panel header && header.Children.OfType<Button>().Any(b => (string?)b.Tag == columnName));
        ClippedTextProbe.Settle(window);

        var button = ((Panel)column.Header).Children.OfType<Button>().First();
        Click(button);
        return ContentAt(button);
    }

    /// <summary>The filter popup's content that a click on <paramref name="button"/> opened; its <c>Parent</c> is the <see cref="Popup"/>.</summary>
    internal static ColumnFilterPopup ContentAt(Button button) =>
        PresentationSource.CurrentSources.OfType<PresentationSource>()
            .Where(source => source.RootVisual is not null)
            .SelectMany(source => ClippedTextProbe.Descendants(source.RootVisual))
            .OfType<ColumnFilterPopup>()
            .Single(content => content.Parent is Popup popup && popup.PlacementTarget == button);

    private static Button ClearAll(ColumnFilterPopup popup) => (Button)popup.FindName("ClearAllButton");

    private static Button ApplyButton(ColumnFilterPopup popup) =>
        ClippedTextProbe.Descendants(popup).OfType<Button>().Single(b => b.Content is "Apply");

    private static void Click(Button button) => button.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
}
