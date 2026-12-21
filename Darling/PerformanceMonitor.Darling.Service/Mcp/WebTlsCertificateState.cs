/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The web dashboard's live TLS-certificate facts, published by <see cref="DarlingWebHostService"/> when it loads its LAN listener's certificate
/// and observed by the worker's alert sweep (#3514). The reverse of <see cref="WebRuntimeState"/>, which is worker to host and excludes
/// <c>web.network</c>. The expiry that matters is the served certificate's, which only the host knows.
/// <para>The host loads the certificate once at start (network exposure is restart-only), so a fresh file on disk does not change what is
/// served. It is published even when the host refused the certificate for lifetime, so the worker can still raise the Critical.</para>
/// <para>The snapshot carries the host's refusal decision, not only the dates (#3517). The host judged <c>NotBefore</c> against the clock once,
/// at load, refused, and stays loopback-only until the next start. A worker that re-derived that from <c>NotBefore</c> would resolve an alert
/// about a dashboard that is still unreachable, so it repeats <see cref="Snapshot.RefusedNotYetValid"/> until the host says otherwise.</para>
/// <para>One writer (the web host's start path), one reader (the worker's sweep), one immutable record swapped atomically. Null until the host
/// publishes, which it does when it has a loaded certificate or could not load the one it was told to
/// (<see cref="ListenerTlsCertificateState.Snapshot.LoadRefusal"/>). The worker reads null as "no LAN TLS certificate to watch".</para>
/// <para>The members live on <see cref="ListenerTlsCertificateState"/>, shared with <see cref="McpTlsCertificateState"/> (#5288). This subclass is the
/// web dashboard's own singleton, so a web restart never clears or resolves an MCP alert.</para>
/// </summary>
public sealed class WebTlsCertificateState : ListenerTlsCertificateState
{
}
