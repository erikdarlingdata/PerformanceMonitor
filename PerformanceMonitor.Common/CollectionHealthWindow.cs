/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>
/// The trailing window of the Collection Health read in Lite and the Viewer, anchored on now (not the tab's range
/// picker). Every consumer, including <see cref="CollectionConnectionFailures"/>'s sentence, takes it from here so none
/// covers different days from the rows beside it. The Darling service reads the same days through its own constants
/// (<c>ReadWindowBand.CollectionHealthHours</c>, <c>TimescaleSupport.CollectionHealthConsumerWindow</c>), held by tests.
/// </summary>
public static class CollectionHealthWindow
{
    /// <summary>The window in days.</summary>
    public const int Days = 7;
}
