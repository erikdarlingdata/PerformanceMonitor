/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Windows;

namespace PerformanceMonitor.Ui;

/// <summary>
/// Shared host window for a graph viewer control. If the content implements <see cref="IGraphViewer"/>, the window calls
/// <see cref="IGraphViewer.Cleanup"/> on close. Shown owned and non-modal so it stays interactive above a modal host.
/// </summary>
public partial class GraphViewerWindow : Window
{
    private readonly IGraphViewer? _viewer;

    public GraphViewerWindow(FrameworkElement content, string title)
    {
        InitializeComponent();

        if (!string.IsNullOrWhiteSpace(title))
            Title = title.Length > 100 ? title[..100] : title;

        _viewer = content as IGraphViewer;
        ContentHost.Children.Add(content);
        Closed += (_, _) => _viewer?.Cleanup();
    }

    /// <summary>
    /// Esc closes the window. Bubbling KeyDown, not PreviewKeyDown: a hosted control that wants Esc marks the event handled
    /// and never reaches here. There is no close button to hang <c>IsCancel</c> on.
    /// </summary>
    private void Window_KeyDown(object sender, System.Windows.Input.KeyEventArgs e)
    {
        if (e.Key == System.Windows.Input.Key.Escape)
        {
            e.Handled = true;
            Close();
        }
    }

    /// <summary>
    /// Opens a new, owned, non-modal graph window hosting <paramref name="content"/>. A new window per
    /// call lets the user compare graphs side by side; owned so it stays usable above a modal host window.
    /// Null, with nothing shown, when the owner, or the tab that asked, closed while the caller was reading (#13503, #13614).
    /// </summary>
    public static GraphViewerWindow? ShowGraph(Window? owner, FrameworkElement content, string title)
    {
        if (owner.IsGone())
        {
            (content as IGraphViewer)?.Cleanup();
            return null;
        }

        var window = new GraphViewerWindow(content, title) { Owner = owner };
        window.Show();
        return window;
    }
}
