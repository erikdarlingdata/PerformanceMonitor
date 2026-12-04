/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V336 (#10413): <c>collect.plan_correction</c> gains <c>carried_from</c>, the <c>collection_time</c> of the full
/// ship a heartbeat row continues. An unchanged recommendation set ships one enablement row per database that
/// names the full ship it continues in this column, and a reader rebuilds the skipped recommendation rows from the
/// pointer. Every row the collector writes today leaves it NULL. The column is nullable <c>timestamp</c> with no
/// default, the same type as <c>collection_time</c>, so it is metadata-only in PostgreSQL, including on a
/// compressed hypertable, and a row stored before this rung reads NULL.
///
/// <para><b>An older build ignores the column.</b> Its writer names its own column list and its reads name theirs,
/// so it neither fills nor reads it. The rollback list says what that means once a newer collector writes
/// heartbeat rows: an older reader shows a short window without the carried recommendations.</para>
/// </summary>
public static class PlanCorrectionCarriedFrom
{
    /// <summary>
    /// The store schema version that adds the column. The one place the number is written: the migration, the
    /// schema version constant and the viewer's version map read it, so renumbering the rung is a change to this line.
    /// </summary>
    public const int Version = 336;

    /// <summary>The column added to <c>collect.plan_correction</c>.</summary>
    public const string ColumnName = "carried_from";

    /// <summary>The DDL of the rung. Nullable <c>timestamp</c> with no default. Idempotent.</summary>
    public const string AddColumnSql = """
ALTER TABLE collect.plan_correction ADD COLUMN IF NOT EXISTS carried_from timestamp;
""";
}
