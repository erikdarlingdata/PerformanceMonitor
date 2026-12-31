/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Viewer;

namespace Darling.Tests;

/// <summary>
/// Gives the viewer reads created until it is disposed the longest interactive deadline of the shipped seat, whatever pool
/// size another test's viewer published.
/// </summary>
internal sealed class WidestReadDeadline : IDisposable
{
    private readonly ViewerStorePool.Scope _pool = ViewerStorePool.Use(ViewerSettings.ManagedMaxPoolSize);
    private readonly ViewerReadFanOut.Scope _width = ViewerReadFanOut.Of(ViewerReadFanOut.MaxConcurrentReads);

    public void Dispose()
    {
        _width.Dispose();
        _pool.Dispose();
    }
}
