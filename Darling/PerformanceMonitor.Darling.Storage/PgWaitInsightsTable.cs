/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V384 (#12055): <c>collect.pg_wait_insights</c>, AWS Performance Insights load by statement and wait event for an Aurora PostgreSQL target,
/// one row per statement and wait event for each collection window. A new empty plain table and its (server, time) index, nothing scanned and no
/// existing table altered. An older build never reads or writes it, so a rollback reads nothing differently. The text of the CREATE is what
/// <c>PgSchemaGenerator</c> emits from the collector's payload columns, which
/// <c>PgSchemaGeneratorTests.EveryPostgresRung_IsIdenticalToTheGeneratedSchema</c> asserts.
/// The text follows the collector's current columns, so it includes <c>sql_db_id</c> (V388, <see cref="PgWaitInsightsDbId"/>) and a store that never ran the older
/// text gets the column from V388's idempotent ADD COLUMN.
/// </summary>
public static class PgWaitInsightsTable
{
    /// <summary>The store schema version that has <see cref="TableName"/>. Versions 376 to 383 belong to open pull requests, so this
    /// renumbers when they merge.</summary>
    public const int Version = 384;

    public const string TableName = "pg_wait_insights";

    /// <summary>The index the generator emits, and the viewer probe's sentinel.</summary>
    public const string IndexName = "idx_pg_wait_insights_time";

    /// <summary>The rung's script: the table and its time index, in <c>collect</c>.</summary>
    public static readonly string MigrationSql =
        (PgSchemaGenerator.CreateTable(PgWaitInsightsCollector.Instance) + "\n\n" + PgSchemaGenerator.CreateIndex(PgWaitInsightsCollector.Instance))
            .Replace($"CREATE TABLE IF NOT EXISTS {TableName} (", $"CREATE TABLE IF NOT EXISTS collect.{TableName} (", System.StringComparison.Ordinal)
            .Replace($"ON {TableName}(", $"ON collect.{TableName}(", System.StringComparison.Ordinal);
}
