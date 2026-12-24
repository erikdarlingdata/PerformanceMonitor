/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using Microsoft.Extensions.Logging;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// Bridges the static AppLogger to <c>ILogger&lt;T&gt;</c> so services that accept it log to the same file as the rest of the app.
///
/// <para>The gate is <see cref="AppLogger.IsEnabled"/>, not a rule of this type's own (#3104). Lite constructs these directly,
/// so no <c>LoggerFilterOptions</c> filters upstream. A level fixed here would put the verbosity decision in two places and let
/// a site's level and its fate disagree.</para>
/// </summary>
public sealed class AppLoggerAdapter<T> : ILogger<T>
{
    private readonly string _categoryName = typeof(T).Name;

    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => AppLogger.IsEnabled(logLevel);

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
    {
        if (!IsEnabled(logLevel)) return;

        var message = formatter(state, exception);

        switch (logLevel)
        {
            case LogLevel.Trace:
            case LogLevel.Debug:
                AppLogger.Debug(_categoryName, message);
                break;
            case LogLevel.Information:
                AppLogger.Info(_categoryName, message);
                break;
            case LogLevel.Warning:
                AppLogger.Warn(_categoryName, message);
                break;
            case LogLevel.Error:
            case LogLevel.Critical:
                /* The level travels with the call. Both arms land on one sink, and that sink gates on what
                   it is handed — without it, the Critical arm would be gated as an Error and a minimum of
                   Critical would drop the very lines it names. The two arms still render as ERROR, which
                   is this switch's own collapse and predates the gate. */
                AppLogger.Error(logLevel, _categoryName, message, exception);
                break;
        }
    }
}
