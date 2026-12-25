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
/// The store connection one read or write runs on (#13142): the caller's open one when it lends one, otherwise one leased from the
/// pool and given back on dispose. A caller that already holds a connection lends it, so it never waits for a second one from the
/// pool while it holds the first.
///
/// <para>A lent connection must be idle (no COPY, reader or transaction) and used by one task at a time. It is handed back open: a
/// failed or cancelled command can break it, so it is reopened under its own session name before use and again on dispose.</para>
/// </summary>
public readonly struct StoreConnectionLease : IAsyncDisposable
{
    private const string ReopenFailedTemplate =
        "The shared store connection broke and could not be reopened; the next statement on it tries again: {Message}";

    private readonly bool _lent;
    private readonly ILogger? _logger;

    private StoreConnectionLease(NpgsqlConnection connection, bool lent, ILogger? logger)
    {
        Connection = connection;
        _lent = lent;
        _logger = logger;
    }

    /// <summary>The open connection to run on.</summary>
    public NpgsqlConnection Connection { get; }

    /// <summary>
    /// Takes <paramref name="lent"/>, or leases a connection named <paramref name="applicationName"/> (null keeps the pool's name).
    /// Throws when neither can be opened, as a pool lease does.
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

        if (!await TimescaleSupport.ReopenBrokenConnectionAsync(lent, logger, cancellationToken, ReopenFailedTemplate).ConfigureAwait(false))
        {
            throw new InvalidOperationException("The shared store connection is broken and could not be reopened.");
        }

        return new StoreConnectionLease(lent, lent: true, logger);
    }

    /// <summary>Gives a leased connection back to the pool. A lent one stays with its caller, reopened if this use broke it.</summary>
    public async ValueTask DisposeAsync()
    {
        if (!_lent)
        {
            await Connection.DisposeAsync().ConfigureAwait(false);
            return;
        }

        /* No token: a database's spent time budget is the likely cause, and the next database still needs the connection. */
        await TimescaleSupport.ReopenBrokenConnectionAsync(Connection, _logger, CancellationToken.None, ReopenFailedTemplate).ConfigureAwait(false);
    }
}
