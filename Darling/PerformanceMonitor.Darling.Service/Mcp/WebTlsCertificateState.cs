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
/// The web dashboard's live TLS-certificate facts, published by <see cref="DarlingWebHostService"/> when it loads its LAN listener's
/// certificate and read by the worker's alert sweep (#3514). Only the host knows the served certificate's expiry: it loads once at start,
/// so a new file on disk changes nothing. Published even when the certificate was refused for lifetime, so the worker can raise the
/// Critical.
/// <para>It carries the host's refusal decision (#3517): the host judged <c>NotBefore</c> once at load and stays loopback-only until
/// restart, so the worker repeats <see cref="Snapshot.RefusedNotYetValid"/> and never re-derives it.</para>
/// <para>One writer (web host start), one reader (the sweep), one immutable record swapped atomically. Null until published (certificate
/// loaded or failed, <see cref="ListenerTlsCertificateState.Snapshot.LoadRefusal"/>), read as "no LAN TLS certificate to watch".</para>
/// <para>Members are on <see cref="ListenerTlsCertificateState"/>, shared with <see cref="McpTlsCertificateState"/> (#5288). This singleton
/// is the web's own, so a web restart never clears or resolves an MCP alert.</para>
/// </summary>
public sealed class WebTlsCertificateState : ListenerTlsCertificateState
{
}
