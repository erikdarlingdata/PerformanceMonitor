/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V361 (#11516): plan content is stored in <c>collect.plan_content</c>, a table partitioned by day, and each plan's stamp
/// (<c>collect.query_plan_dim_seen</c>) records the day its content sits in (<c>content_day</c>). A NULL <c>content_day</c> means the
/// content is still in <c>collect.query_plan_dim</c>, the plain table every store holds until its plans age out of it.
///
/// <para><b>What the rung does.</b> Catalog only: it adds the nullable column (no default, so no row is rewritten), creates the empty
/// partitioned parent, its digest index, a DEFAULT partition and the day partitions for yesterday through three days ahead (UTC), and
/// re-emits the generated resolving view (<c>v_query_stats</c>) with the routed read (<see cref="PayloadDimensions.RoutedPlanContentLateral"/>).
/// No existing table is scanned. Every stamp keeps a NULL <c>content_day</c> until a writer routes it, so every read still finds its
/// content in <c>query_plan_dim</c>.</para>
///
/// <para><b>The partitions.</b> Each one is named <c>plan_content_pYYYYMMDD</c> for its day, the DEFAULT one <c>plan_content_default</c>, and each
/// carries <see cref="PartitionOptions"/> from its CREATE: a partition is written once and never updated, so vacuum visits it for
/// visibility and freezing and never for dead rows. The parent takes no storage parameters (PostgreSQL refuses them on a partitioned table).</para>
///
/// <para><b>An older build</b> never names <c>plan_content</c> or a partition: it reads and writes <c>query_plan_dim</c> and its stamps, whose
/// trigger and adopt statements leave <c>content_day</c> NULL. The rollback line is in <c>docs/darling/admin.md</c>.</para>
/// </summary>
public static class PlanContentPartitions
{
    /// <summary>The ladder number of the rung.</summary>
    public const int Version = 361;

    /// <summary>The partitioned parent, schema-qualified.</summary>
    public const string ParentTable = "collect.plan_content";

    /// <summary>The unqualified name of the partition that takes a row whose day has no partition of its own.</summary>
    public const string DefaultPartitionName = "plan_content_default";

    /// <summary>The stamp column that names the day of a plan's content (NULL: the content is in <c>query_plan_dim</c>).</summary>
    public const string ContentDayColumn = "content_day";

    /// <summary>The storage parameters every partition is created with (vacuum for visibility and freeze of an insert-only partition).</summary>
    public const string PartitionOptions = "autovacuum_vacuum_insert_scale_factor = 0.02";

    /// <summary>How many days before today the rung creates a partition for.</summary>
    public const int RungDaysBack = 1;

    /// <summary>How many days after today the rung creates a partition for, so the first write after the upgrade has a partition before any background step runs.</summary>
    public const int RungDaysAhead = 3;

    /// <summary>The unqualified name of the partition for <paramref name="day"/>.</summary>
    public static string PartitionName(DateOnly day) =>
        "plan_content_p" + day.ToString("yyyyMMdd", CultureInfo.InvariantCulture);

    /// <summary>
    /// A <c>CREATE TABLE IF NOT EXISTS ... PARTITION OF</c> for one day, from a C# date, schema-qualified, with <see cref="PartitionOptions"/>.
    /// </summary>
    public static string CreateDaySql(DateOnly day)
    {
        var from = day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
        var to = day.AddDays(1).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
        return
            $"CREATE TABLE IF NOT EXISTS collect.{PartitionName(day)} PARTITION OF {ParentTable} " +
            $"FOR VALUES FROM ('{from}') TO ('{to}') WITH ({PartitionOptions});";
    }

    /// <summary>The DEFAULT partition, created with <see cref="PartitionOptions"/>.</summary>
    public static readonly string CreateDefaultSql =
        $"CREATE TABLE IF NOT EXISTS collect.{DefaultPartitionName} PARTITION OF {ParentTable} DEFAULT WITH ({PartitionOptions});";

    /// <summary>
    /// A DO block that creates the day partitions from <paramref name="daysBack"/> days before to <paramref name="daysAhead"/> days after a
    /// date given as an SQL expression, so the rung computes UTC today inside the transaction and a test names the day it wants.
    /// A day that already has a partition is left alone.
    /// </summary>
    public static string CreateDaysSql(string todayExpression, int daysBack, int daysAhead) =>
        $@"DO $partitions$
DECLARE
    d date;
BEGIN
    FOR i IN -{daysBack.ToString(CultureInfo.InvariantCulture)}..{daysAhead.ToString(CultureInfo.InvariantCulture)} LOOP
        d := ({todayExpression}) + i;
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS collect.%I PARTITION OF {ParentTable} FOR VALUES FROM (%L) TO (%L) WITH ({PartitionOptions})',
            'plan_content_p' || to_char(d, 'YYYYMMDD'), d, d + 1);
    END LOOP;
END
$partitions$;";

    /// <summary>
    /// The rung's text: the lock timeout every rung sets, the stamp table's column, the parent and its index, the DEFAULT and the day
    /// partitions, then the generated resolving view re-emitted with the routed read. The payload columns are pre-added ahead of the
    /// view, as every rung that re-emits it does (<c>MigrationLadderPins</c>).
    /// </summary>
    public static readonly string MigrationSql = @"
SET LOCAL lock_timeout = '" + (PgMigrations.MigrationCommandTimeoutSeconds - 20) + @"s';

ALTER TABLE collect.query_plan_dim_seen ADD COLUMN IF NOT EXISTS content_day date NULL;

CREATE TABLE IF NOT EXISTS collect.plan_content (
    digest bytea NOT NULL,
    query_plan_xml text NULL,
    query_plan_gz bytea NULL,
    day date NOT NULL
) PARTITION BY RANGE (day);
CREATE INDEX IF NOT EXISTS ix_plan_content_digest ON collect.plan_content (digest);

" + CreateDefaultSql + @"
" + CreateDaysSql("(now() AT TIME ZONE 'UTC')::date", RungDaysBack, RungDaysAhead) + @"

" + PgSchemaGenerator.GenerateQueryStatsPayloadColumnPreAdds() + @"
" + PgSchemaGenerator.GenerateQueryStatsResolvingView(routedPlanContent: true);
}
