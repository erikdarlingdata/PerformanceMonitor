/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The live web-dashboard enable/port state, published by the worker and observed by <see cref="DarlingWebHostService"/>'s supervisor loop (#1562),
/// the twin of <see cref="McpRuntimeState"/>. It lets the Viewer's Settings toggle (config_service.web_enabled / web_port) take effect without
/// a service restart: the worker's reload beacon publishes the store row here and the web host starts, stops or rebinds to match.
/// <para>Before the first <see cref="Publish"/> the host falls back to the file-loaded values. The LAN-exposure block (web.network) is not carried
/// here: network exposure stays file-defined and restart-only, while the store toggle still works as a kill switch for an exposed dashboard.</para>
/// <para>One writer (the worker's sweep thread), one reader (the web host's supervisor). One immutable record reference is swapped, so the
/// reader never sees a torn (Enabled, Port) pair.</para>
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
