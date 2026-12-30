/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V422 (#14043): the Agent Alert Fired alert's switch, <c>agent_alert_fired_enabled</c> (<c>boolean NOT NULL DEFAULT FALSE</c>) on
/// <c>config.config_alert_settings</c>, so an existing store keeps the alert off. Catalog-only, idempotent, no backfill.
/// </summary>
public static class AgentAlertFiredSwitch
{
    /// <summary>The store schema version that has the column.</summary>
    public const int Version = 422;

    /// <summary>The column the rung adds.</summary>
    public const string Column = "agent_alert_fired_enabled";

    /// <summary>The DDL of the rung.</summary>
    public const string MigrationSql = """
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS agent_alert_fired_enabled boolean NOT NULL DEFAULT FALSE;
""";
}
