/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>
    /// The server's probed <c>SERVERPROPERTY('EngineEdition')</c> from its newest collected <c>v_server_properties</c> row, or
    /// <see cref="CollectorEngineCapability.UnknownEngineEdition"/> when the server has no row yet.
    ///
    /// <para>The durable fact is the collected row, not a registry column: nothing in this SKU inserts a <c>servers</c> row, so a
    /// <c>servers.sql_engine_edition</c> read answers unknown for every server and the <c>not_collected</c> gate in
    /// <see cref="Mcp.McpEngineCapability"/> never fires on Azure SQL Database. The analysis engine reads its edition fact from the same row
    /// (<c>DuckDbFactCollector</c>).</para>
    ///
    /// <para>Read from the STORE, not the in-memory connection status (#2511): the MCP surface resolves a server to the storage-name hash, so the
    /// live <c>ServerConnectionStatus</c> is not reachable by the id a tool holds. Takes no <c>asOfUtc</c> on purpose: an engine edition is a
    /// property of the server, not of a window.</para>
    /// </summary>
    public async Task<int> GetSqlEngineEditionAsync(int serverId)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        /* #7216: the newest-snapshot lookup has no time bound, so through the v_ view it read every archived row of server_properties.
           The hot table holds the newest snapshot of any server still being collected; the view is read only for a server with no
           hot row (collection stopped and archival moved every row out), which still shows the last values it had. */
        var propertiesRelation = await HotTableHasServerAsync(connection, "server_properties", serverId) ? "server_properties" : "v_server_properties";

        command.CommandText = $@"
SELECT engine_edition
FROM {propertiesRelation}
WHERE server_id = $1
ORDER BY collection_time DESC
LIMIT 1";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });

        var scalar = await command.ExecuteScalarAsync();
        return scalar is null or DBNull
            ? CollectorEngineCapability.UnknownEngineEdition
            : Convert.ToInt32(scalar);
    }

    /// <summary>
    /// Every server's stored engine edition in one read, keyed by server id: the edition of the newest <c>v_server_properties</c> row, the row
    /// <see cref="GetSqlEngineEditionAsync"/> reads for one server. A server whose newest row has no edition is left out. Lite seeds the Azure
    /// master scope from it at startup (<see cref="KnownEngineEditions"/>).
    ///
    /// <para>One grouped read, not one per server, because each read scans the Parquet archive again. <c>arg_max_null</c>, not <c>arg_max</c>:
    /// <c>arg_max</c> skips a NULL edition (a row archived before the column existed) and would answer an older row's.</para>
    /// </summary>
    public async Task<IReadOnlyDictionary<int, int>> GetStoredEngineEditionsAsync()
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        command.CommandText = @"
SELECT server_id, arg_max_null(engine_edition, collection_time)
FROM v_server_properties
GROUP BY server_id";

        var editions = new Dictionary<int, int>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            if (!reader.IsDBNull(1))
            {
                editions[Convert.ToInt32(reader.GetValue(0))] = Convert.ToInt32(reader.GetValue(1));
            }
        }

        return editions;
    }

    /// <summary>This server's SQL Server major version (13 is SQL Server 2016) from the <c>product_version</c> of the newest stored
    /// <c>server_properties</c> row, the row <see cref="GetSqlEngineEditionAsync"/> reads. 0 when the store has no row or the version does not
    /// parse, which the collector gates take as unknown and assume newest. Read from the store because a desktop tab and the MCP tools resolve a
    /// server by storage id, not a live connection.</summary>
    public async Task<int> GetSqlMajorVersionAsync(int serverId)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var propertiesRelation = await HotTableHasServerAsync(connection, "server_properties", serverId) ? "server_properties" : "v_server_properties";

        command.CommandText = $@"
SELECT product_version
FROM {propertiesRelation}
WHERE server_id = $1
ORDER BY collection_time DESC
LIMIT 1";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });

        return SqlMajorVersionOf(await command.ExecuteScalarAsync() as string);
    }

    /// <summary>The major version in a <c>SERVERPROPERTY('ProductVersion')</c> string ("13.0.5026.0" is 13), or 0 when it has none.</summary>
    public static int SqlMajorVersionOf(string? productVersion)
    {
        if (string.IsNullOrEmpty(productVersion))
        {
            return 0;
        }

        var dot = productVersion.IndexOf('.', StringComparison.Ordinal);
        var head = dot < 0 ? productVersion : productVersion[..dot];
        return int.TryParse(head, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var major) ? major : 0;
    }
}
