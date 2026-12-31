/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Ui;

/// <summary>#13885: the time strip above a grid, as <see cref="FirstPaintLoading"/> sees it. Each desktop app has its own control.</summary>
public interface ITimeStrip
{
    /// <summary>Says "Loading..." on a first read, and in place of bars read for another choice, until a read of <paramref name="choice"/> fills or empties the strip.</summary>
    void ShowLoadingUntilRead(object? choice);

    /// <summary>The read ended without an answer: a strip that still says "Loading..." says that it did not load.</summary>
    void EndUnread();
}
