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
using System.Runtime.ExceptionServices;
using System.Threading;
using Npgsql;

namespace Darling.Tests;

/// <summary>
/// A store pool of one connection, and every wait for a free one that ended without it. A read that holds a connection while it asks for
/// another cannot get it here, and the watch sees the failure also when the read catches it (#14182, #14237, #14245, #14252).
/// </summary>
internal sealed class OneConnectionWatch : IDisposable
{
    private readonly Lock _gate = new();
    private readonly Dictionary<Exception, string> _failures = new(ReferenceEqualityComparer.Instance);
    private readonly int _timeoutSeconds;

    /// <param name="timeoutSeconds">A number no other test uses: the message of a full pool names it, and that tells the pools apart.</param>
    public OneConnectionWatch(int timeoutSeconds)
    {
        _timeoutSeconds = timeoutSeconds;
        AppDomain.CurrentDomain.FirstChanceException += Note;
    }

    /// <summary>The login of <paramref name="connectionString"/> on a pool of one connection.</summary>
    public string PoolOfOne(string connectionString) =>
        new NpgsqlConnectionStringBuilder(connectionString) { MaxPoolSize = 1, Timeout = _timeoutSeconds }.ConnectionString;

    /// <summary>The failures since the last call, each with the calls it went through.</summary>
    public IReadOnlyList<string> TakeFailures()
    {
        lock (_gate)
        {
            var taken = _failures.Values.ToList();
            _failures.Clear();
            return taken;
        }
    }

    public void Dispose() => AppDomain.CurrentDomain.FirstChanceException -= Note;

    /* A rethrow after an await raises the event again with a longer stack, so the last one wins. */
    private void Note(object? sender, FirstChanceExceptionEventArgs e)
    {
        if (e.Exception is NpgsqlException && e.Exception.Message.Contains($"(currently {_timeoutSeconds} seconds)", StringComparison.Ordinal))
        {
            var stack = e.Exception.StackTrace ?? "";
            lock (_gate)
            {
                _failures[e.Exception] = string.Join(" < ", stack.Split('\n')
                    .Where(line => line.Contains("PerformanceMonitor.", StringComparison.Ordinal))
                    .Select(line => line.Trim()));
            }
        }
    }
}
