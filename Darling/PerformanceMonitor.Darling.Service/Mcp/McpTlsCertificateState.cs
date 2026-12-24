/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The MCP endpoint's live TLS-certificate facts (#5288): published by <see cref="DarlingMcpHostService"/> when it loads
/// the certificate for its LAN listener (<c>mcp.network.tls</c>) and observed by the worker's alert sweep for the "MCP TLS
/// Certificate Expiring" self-alert. The twin of <see cref="WebTlsCertificateState"/>, with every member on
/// <see cref="ListenerTlsCertificateState"/>. It is a separate singleton so a web restart can never clear or resolve an
/// MCP alert, and the reverse.
/// </summary>
public sealed class McpTlsCertificateState : ListenerTlsCertificateState
{
}
