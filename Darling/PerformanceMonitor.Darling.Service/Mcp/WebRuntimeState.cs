/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Live web-dashboard enable/port state (#1562), twin of <see cref="McpRuntimeState"/>: the worker publishes it and
/// <see cref="DarlingWebHostService"/> rebinds with no restart. Before the first <see cref="Publish"/> the host uses
/// file values. web.network is not carried: network exposure stays file-defined and restart-only, and the store toggle
/// still works as a kill switch. One immutable record is swapped, so the reader never sees a torn pair.
/// </summary>
public sealed class WebRuntimeState
{
    /// <summary>A coherent published snapshot; null until the worker first publishes.</summary>
    public sealed record Snapshot(bool Enabled, int Port);

    private volatile Snapshot? _current;

    /// <summary>Publishes the live control-plane values (worker only; called at startup and on every reload).</summary>
    public void Publish(bool enabled, int port) => _current = new Snapshot(enabled, port);

    /// <summary>The latest published snapshot, or null when the worker has not published yet.</summary>
    public Snapshot? Read() => _current;
}
