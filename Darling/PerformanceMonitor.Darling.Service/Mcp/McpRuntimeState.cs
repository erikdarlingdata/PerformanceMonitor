/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The live MCP enable and port state, published by the worker and read by <see cref="DarlingMcpHostService"/>'s supervisor
/// loop (#1560), so the Settings toggle takes effect without a restart. Before the first <see cref="Publish"/> the host uses
/// the file values.
/// <para>The <c>mcp.network</c> exposure block is not carried: it is file-defined and restart-only, but the store toggle still
/// kills an exposed server at once. One writer (worker sweep thread), one reader. State is one immutable record reference, so
/// the reader never sees a torn (Enabled, Port) pair.</para>
/// </summary>
public sealed class McpRuntimeState
{
    /// <summary>A coherent published snapshot; null until the worker first publishes.</summary>
    public sealed record Snapshot(bool Enabled, int Port);

    private volatile Snapshot? _current;

    /// <summary>Publishes the live control-plane values (worker only; called at startup and on every reload).</summary>
    public void Publish(bool enabled, int port) => _current = new Snapshot(enabled, port);

    /// <summary>The latest published snapshot, or null when the worker has not published yet.</summary>
    public Snapshot? Read() => _current;
}
