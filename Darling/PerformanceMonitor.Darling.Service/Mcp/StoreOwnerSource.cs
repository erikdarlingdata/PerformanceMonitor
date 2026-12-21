/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using Npgsql;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The service's own (store owner) data source, handed to the one MCP tool that reads a monitored server's remediation slot (#5632).
/// The <c>mcp</c> store role cannot read that column, so the worker publishes the data source it holds, as it does the server registry
/// (<see cref="MonitoredServerRegistryState"/>). <see cref="DarlingMcpPlanForceTools"/> reads one server's login name and secret reference
/// from it and the remediation code resolves the secret. The web host also uses it outside its read pool to load and activate sealed
/// managed-group tokens. No tool or endpoint exposes it.
/// </summary>
public sealed class StoreOwnerSource
{
    private volatile NpgsqlDataSource? _current;

    /// <summary>Publishes the worker's data source (once at start). Null clears it.</summary>
    public void Publish(NpgsqlDataSource? source) => _current = source;

    /// <summary>The published data source, or null before the worker has published one.</summary>
    public NpgsqlDataSource? Read() => _current;
}
