/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using Microsoft.Extensions.Logging;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The <see cref="ILogger"/> the Viewer hands to storage readers that take one (#6654), so a best-effort step that gives up
/// (the dropped-database read, <c>CurrentDatabaseScope</c>) logs a warning. Warnings and worse only, and none once <paramref name="left"/> is
/// cancelled: the driver can report that cancel as a failure of its own (#13688).
/// </summary>
internal sealed class ViewerStoreLogger(CancellationToken left = default) : ILogger
{
    public static readonly ViewerStoreLogger Instance = new();

    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
    {
        if (IsEnabled(logLevel) && !left.IsCancellationRequested)
        {
            ViewerLogger.Warn("ViewerDataService", formatter(state, exception));
        }
    }
}
