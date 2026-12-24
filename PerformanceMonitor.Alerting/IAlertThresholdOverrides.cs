/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Alerting;

/// <summary>
/// Per-server and per-database threshold overrides for <see cref="AlertEngine"/> (#5910), asked for every
/// <see cref="AlertThresholdKey"/> through <see cref="Resolve"/>, returning <c>globalValue</c> when there is none. Null means
/// all global, and Lite passes none.
/// <para>Called on the sweep path, so answer from memory with no I/O or blocking. The value is used as-is, so return only what
/// the global setting's validation would accept (the Warning/Critical pairs are clamped into order). A throw is logged and
/// the global value used.</para>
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
