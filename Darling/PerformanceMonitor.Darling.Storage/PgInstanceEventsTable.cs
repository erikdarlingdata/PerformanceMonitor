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
/// V367 (#12056): <c>collect.pg_instance_events</c>, one row per control-plane event of an Aurora or RDS PostgreSQL instance (failover,
/// restart, parameter change, maintenance, low storage), written by <see cref="PgInstanceEventsCollector"/> from RDS <c>DescribeEvents</c>.
///
/// <para><b>The table</b> is generated from the definition's payload columns by <see cref="PgSchemaGenerator"/>, so a store upgraded by this
/// rung and a fresh store (V1 creates every catalog table) share one column order. <c>CREATE TABLE IF NOT EXISTS</c> makes it a no-op on a
/// fresh store. It is a plain table on every store (<see cref="PgInstanceEventsCollector.StaysPlainTable"/>): an instance reports a handful of
/// events a day, so the hypertable grid does not move. The retention purge is a time-sliced DELETE through the <c>(server_id, collection_time)</c> index.</para>
///
/// <para><b>The sentinel</b> for the viewer probe is the generator's own index, <see cref="IndexName"/> on <c>(server_id, collection_time)</c>, which
/// the retention purge also uses. The rung text is the generator's table and index with <c>collect.</c> in front of each name, so it stays
/// byte-identical to what a fresh store creates (<c>PgSchemaGeneratorTests</c> holds every collector rung to that).</para>
///
/// <para><b>Rolling back.</b> A new table and an index. An older build never reads or writes them, so a rollback reads nothing differently.</para>
/// </summary>
public static class PgInstanceEventsTable
{
    /// <summary>The rung that creates the table.</summary>
    public const int Version = 367;

    /// <summary>The index the generator emits for the table, and the viewer probe's sentinel.</summary>
    public const string IndexName = "idx_pg_instance_events_time";

    /// <summary>The table and its index, in <c>collect</c>.</summary>
    public static readonly string MigrationSql =
        (PgSchemaGenerator.CreateTable(PgInstanceEventsCollector.Instance) + "\n\n" + PgSchemaGenerator.CreateIndex(PgInstanceEventsCollector.Instance))
            .Replace("CREATE TABLE IF NOT EXISTS pg_instance_events (", "CREATE TABLE IF NOT EXISTS collect.pg_instance_events (", System.StringComparison.Ordinal)
            .Replace("ON pg_instance_events(", "ON collect.pg_instance_events(", System.StringComparison.Ordinal);
}
