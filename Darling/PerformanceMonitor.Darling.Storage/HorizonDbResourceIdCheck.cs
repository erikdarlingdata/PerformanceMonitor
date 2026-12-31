/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V412 (#13196): the CHECK on <c>config.config_monitored_servers.azure_resource_id</c> accepts the id of an Azure HorizonDB cluster
/// as well as a flexible server's. The exact rules live in <see cref="AzureResourceSettings"/>.
/// </summary>
public static class HorizonDbResourceIdCheck
{
    /// <summary>The store schema version that has this CHECK.</summary>
    public const int Version = 412;

    /// <summary>The rung's script: V390's CHECK replaced under the same name.</summary>
    public const string MigrationSql = """
ALTER TABLE config.config_monitored_servers
    DROP CONSTRAINT IF EXISTS config_monitored_servers_azure_resource_id_check;
ALTER TABLE config.config_monitored_servers
    ADD CONSTRAINT config_monitored_servers_azure_resource_id_check CHECK (
        azure_resource_id IS NULL OR (
            char_length(azure_resource_id) <= 400
            AND azure_resource_id ~* '^/subscriptions/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/resourcegroups/[a-z0-9_().-]+/providers/(microsoft\.dbforpostgresql/flexibleservers|microsoft\.horizondb/clusters)/[a-z0-9-]+$'));
""";
}
