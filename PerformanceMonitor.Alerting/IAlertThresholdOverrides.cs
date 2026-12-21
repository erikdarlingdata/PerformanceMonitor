/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Alerting;

/// <summary>
/// Per-server and per-database threshold overrides for <see cref="AlertEngine"/> (#5910). The engine asks for every
/// tunable threshold (each <see cref="AlertThresholdKey"/>) through <see cref="Resolve"/>, passing the global value from
/// <see cref="IAlertEngineSettings"/>. An implementation returns the value for that server, or for that database on that
/// server, and returns <c>globalValue</c> when it holds no override.
/// <para>Optional: the engine takes a nullable constructor argument, and null means every threshold is the global one.
/// Lite passes none.</para>
/// <para>Called on the sweep path, once per check per server and once per row for database-scoped keys, so it must
/// answer from memory with no I/O or blocking. The engine uses the returned value as-is, so return only values the
/// global setting's validation would accept. The two Warning/Critical pairs (runnable queue, client timeouts) need no
/// care: each bar resolves alone and their evaluators clamp the pair into order. A throw is logged and the engine uses
/// the global value for that read.</para>
/// </summary>
public interface IAlertThresholdOverrides
{
    /// <summary>
    /// The value of <paramref name="key"/> for <paramref name="serverKey"/>, or for <paramref name="database"/> on that
    /// server. <paramref name="database"/> is non-null only for a key whose <see cref="AlertThresholdKeys.ScopeOf"/> is
    /// <see cref="AlertThresholdScope.ServerAndDatabase"/>, and only on a read that evaluates one database's row.
    /// Return <paramref name="globalValue"/> when nothing overrides it.
    /// </summary>
    int Resolve(AlertThresholdKey key, string serverKey, string? database, int globalValue);
}
