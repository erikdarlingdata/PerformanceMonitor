/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Opt-in for a collector whose batch can repeat a row the store already holds with no watermark or key to prevent it:
/// on Azure SQL Database registered at master, one deadlock can come from both the ring buffer and server telemetry.
/// The host reads stored identities once before the write and calls <see cref="DropAlreadyStored"/>.
/// <para>Identity is event time (microseconds) plus the full graph, compared ordinally with no hash so no collision drops
/// a row. No time or graph means no identity, never dropped. Differently serialized copies are both kept.</para>
/// </summary>
public interface IStoredIdentityDedupedCollector<TRow>
{
    /// <summary>
    /// One row's identity, or null when the row has none (a null time, or a null or empty graph).
    /// </summary>
    (DateTime Time, string Graph)? GetIdentity(TRow row);

    /// <summary>
    /// Pure: the rows whose <see cref="GetIdentity"/> is null, or is neither in <paramref name="stored"/> nor carried by
    /// an earlier row of the list, in the same order. Mutates neither argument.
    /// </summary>
    List<TRow> DropAlreadyStored(List<TRow> rows, IReadOnlySet<(DateTime Time, string Graph)> stored);
}
