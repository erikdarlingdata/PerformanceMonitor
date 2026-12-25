/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The store connection one read or write runs on: the caller's own when it lends one, so it never waits for a second pool slot while it
/// holds the first (#13142), otherwise one from the pool. A lent one must be idle and used by one task at a time, and is handed back open unless the store
/// refuses the reopen.
/// </summary>
public sealed class StoreConnectionLease : IAsyncDisposable
{
    private readonly bool _lent;
    private readonly ILogger? _logger;
    private bool _reopenFailed;

    private StoreConnectionLease(NpgsqlConnection connection, bool lent, ILogger? logger)
    {
        Connection = connection;
        _lent = lent;
        _logger = logger;
    }

    /// <summary>The open connection to run on.</summary>
    public NpgsqlConnection Connection { get; }

    /// <summary>
    /// Takes <paramref name="lent"/>, reopened when it is known to be broken, or leases a connection named
    /// <paramref name="applicationName"/> (null keeps the pool's name). Throws the store's own fault when it cannot open.
    /// </summary>
    public static async ValueTask<StoreConnectionLease> TakeAsync(
        NpgsqlDataSource source, string? applicationName, NpgsqlConnection? lent, ILogger? logger, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(source);

        if (lent is null)
        {
            var leased = applicationName is null
                ? await source.OpenConnectionAsync(cancellationToken).ConfigureAwait(false)
                : await source.OpenConnectionAsync(applicationName, cancellationToken).ConfigureAwait(false);
            return new StoreConnectionLease(leased, lent: false, logger);
        }

        await TimescaleSupport.EnsureOpenAsync(lent, cancellationToken).ConfigureAwait(false);
        return new StoreConnectionLease(lent, lent: true, logger);
    }

    /// <summary>Reopens a lent connection that broke during the work. A failure throws, and dispose then does not wait for a second one.</summary>
    public async ValueTask ReopenAsync(CancellationToken cancellationToken)
    {
        try
        {
            await TimescaleSupport.EnsureOpenAsync(Connection, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _reopenFailed = true;
            throw;
        }
    }

    /// <summary>Gives a leased connection back to the pool. A lent one stays with its caller, reopened if this use broke it.</summary>
    public async ValueTask DisposeAsync()
    {
        if (!_lent)
        {
            await Connection.DisposeAsync().ConfigureAwait(false);
            return;
        }

        if (_reopenFailed)
        {
            return;
        }

        try
        {
            /* No token: a database's spent time budget is the likely cause, and the next database still needs the connection. */
            await TimescaleSupport.EnsureOpenAsync(Connection, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(ex, "The shared store connection broke and could not be reopened; the next use tries again");
        }
    }
}
