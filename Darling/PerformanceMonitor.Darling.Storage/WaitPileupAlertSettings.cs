/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V342 (#10153): the Wait Pile-up alert's settings on <c>config.config_alert_settings</c>: the switch <c>wait_pileup_enabled</c>
/// (<c>boolean NOT NULL DEFAULT FALSE</c>, so an existing store keeps the alert off, like the other alerts that can fire on upgrade), the two bars
/// <c>wait_pileup_warning_requests</c> (default 10) and <c>wait_pileup_critical_requests</c> (default 20), and the window
/// <c>wait_pileup_window_minutes</c> (default 5). The defaults are <c>WaitPileupEvaluator</c>'s, written as literals here like the Runnable Queue rung
/// (V177) does. Catalog-only adds, idempotent, no backfill (the DEFAULTs fill the singleton row). The switch is the viewer probe's sentinel. An older
/// build never reads the columns and has no Wait Pile-up alert, so rolling back past this rung loses the alert and nothing else.
/// </summary>
public static class WaitPileupAlertSettings
{
    /// <summary>The store schema version that has the columns.</summary>
    public const int Version = 342;

    /// <summary>The switch column, and the viewer probe's sentinel.</summary>
    public const string Column = "wait_pileup_enabled";

    /// <summary>The DDL of the rung.</summary>
    public const string MigrationSql = """
ALTER TABLE config.config_alert_settings
    ADD COLUMN IF NOT EXISTS wait_pileup_enabled boolean NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS wait_pileup_warning_requests integer NOT NULL DEFAULT 10,
    ADD COLUMN IF NOT EXISTS wait_pileup_critical_requests integer NOT NULL DEFAULT 20,
    ADD COLUMN IF NOT EXISTS wait_pileup_window_minutes integer NOT NULL DEFAULT 5;
""";
}
