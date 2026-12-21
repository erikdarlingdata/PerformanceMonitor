/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V328 (#8890): the Severe Error alert's switch, <c>severe_error_enabled</c> (<c>boolean NOT NULL DEFAULT FALSE</c>) on
/// <c>config.config_alert_settings</c>, so an existing store keeps the alert off like the other alerts that can fire on upgrade.
/// Catalog-only, idempotent, no backfill. The column is the viewer probe's sentinel. Rolling back past this rung loses the alert
/// and nothing else.
/// </summary>
public static class SevereErrorAlertSwitch
{
    /// <summary>The store schema version that has the column.</summary>
    public const int Version = 328;

    /// <summary>The column the rung adds, and the viewer probe's sentinel.</summary>
    public const string Column = "severe_error_enabled";

    /// <summary>The DDL of the rung.</summary>
    public const string MigrationSql = """
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS severe_error_enabled boolean NOT NULL DEFAULT FALSE;
""";
}
