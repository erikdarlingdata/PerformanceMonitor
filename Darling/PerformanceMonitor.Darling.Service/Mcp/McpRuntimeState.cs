/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The live MCP enable and port state, published by the worker and observed by <see cref="DarlingMcpHostService"/>'s
/// supervisor loop (#1560). It lets the viewer's Settings toggle (config_service.mcp_enabled / mcp_port) take effect
/// without a service restart: the worker's reload beacon publishes the store row and the host starts, stops or rebinds.
///
/// <para>Before the first <see cref="Publish"/> the host uses the file-loaded values. The LAN-exposure block
/// (mcp.network) is not carried here: exposure is file-defined and restart-only, but the store toggle still acts as an
/// instant kill switch for an exposed server.</para>
///
/// <para>One writer (the worker's sweep thread), one reader (the host's supervisor). State is one immutable record
/// reference, so the reader never sees a torn (Enabled, Port) pair.</para>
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
