/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Which PostgreSQL extensions this target has, could have, or cannot have (#2545).
///
/// <para>Four states: <c>installed</c> (present in this database at the newest offered version), <c>outdated</c> (installed, <c>default_version</c> newer, which
/// can surface as a 42703 from a missing column, fixed with <c>ALTER EXTENSION ... UPDATE</c>), <c>available</c> (one <c>CREATE EXTENSION</c> away) and
/// <c>absent</c> (not offered by this server, so an OS-level install or not on a managed menu).</para>
///
/// <para>The catalogs differ in scope. <c>pg_available_extensions</c> is cluster-wide, <c>pg_extension</c> is per database, so <c>installed</c> and
/// <c>outdated</c> are claims about THIS DATABASE ONLY. Reporting "not installed" from the maintenance database about an extension in the application database is wrong.</para>
///
/// <para>Preload-only modules (<c>auto_explain</c>, <c>pg_wait_sampling</c>) have no <c>CREATE EXTENSION</c> and never appear in <c>pg_available_extensions</c>,
/// so they would be marked <c>absent</c> on a server running them (#2564, #2584). <see cref="PgPlanCaptureReadinessCollector"/> detects them through
/// <c>shared_preload_libraries</c> and their own GUCs.</para>
///
/// <para>Both catalogs read for a <c>pg_monitor</c>-only role, so no helper object is needed in the monitored database.</para>
/// </summary>
public sealed class PgExtensionAvailabilityCollector : PostgresCollectorDefinitionBase<PgExtensionAvailabilityCollector.Row>
{
    public static PgExtensionAvailabilityCollector Instance { get; } = new();

    private PgExtensionAvailabilityCollector()
    {
    }

    /// <param name="ExtensionName">The extension's name as PostgreSQL knows it.</param>
    /// <param name="State">One of <c>installed</c>, <c>outdated</c>, <c>available</c>, <c>absent</c>.</param>
    /// <param name="InstalledVersion">Version created IN THIS DATABASE, or null when not installed here.</param>
    /// <param name="DefaultVersion">Newest version the server offers, or null when it does not offer it.</param>
    /// <param name="IsMonitoringRelevant">Whether this product can use the extension.</param>
    public readonly record struct Row(
        string? DatabaseName,
        string ExtensionName,
        string State,
        string? InstalledVersion,
        string? DefaultVersion,
        bool IsMonitoringRelevant,
        string? Comment);

    /* The row set is a UNION of two things with different provenance, and the difference is the point.

       The DERIVED half is every extension the server offers or this database has installed - a full outer
       join of the two catalogs, so nothing is missed because it was not on somebody's list. That half cannot
       report `absent`, because absence is not a row in any catalog.

       The ENUMERATED half is the monitoring-relevant roster below, which exists ONLY so absence is
       reportable. It is the smallest enumerated list that makes the actionable state expressible, and it is
       marked as such (`is_monitoring_relevant`) rather than filtering the derived half - a server's other
       extensions are still worth recording, they simply carry no advice from us.

       auto_explain and pg_wait_sampling are absent from the roster ON PURPOSE. Both are preload-only modules
       that never appear in pg_available_extensions even where they are loaded, so including them here would
       manufacture a permanent false `absent`. See the type header. */
    private const string QueryText = @"
WITH relevant (name, comment) AS (
    VALUES
        ('pg_stat_statements', 'Per-statement execution counters. The spine every other query-level read joins to.'),
        ('pgstattuple',        'Exact heap and index bloat, and it runs for a pg_monitor role - a full relation scan, so it is a measurement rather than an estimate.'),
        ('pg_buffercache',     'What is resident in shared buffers, by relation.'),
        ('pg_stat_kcache',     'Real OS CPU and disk per query, on top of pg_stat_statements.'),
        ('pg_qualstats',       'Predicate statistics - which columns are filtered on and how selectively.'),
        ('hypopg',             'Hypothetical indexes, for testing an index without building it.'),
        ('pg_trgm',            'Trigram matching; its absence explains why some LIKE predicates cannot be indexed.'),
        ('pg_cron',            'In-database scheduling. Worth knowing about because its jobs are workload nobody attributes.')
),
present AS (
    SELECT
        coalesce(a.name, e.extname)  AS name,
        a.default_version            AS default_version,
        " + /* PER-DATABASE. pg_extension describes the CONNECTED database only, while pg_available_extensions
           above it is cluster-wide - the two are joined here precisely so the difference is visible rather
           than assumed away. */ @"
        e.extversion                 AS installed_version
    FROM pg_catalog.pg_available_extensions AS a
    FULL OUTER JOIN pg_catalog.pg_extension AS e
      ON e.extname = a.name
)
SELECT
    current_database()::text       AS database_name,
    coalesce(p.name, r.name)::text AS extension_name,
    CASE
        WHEN p.installed_version IS NULL AND p.default_version IS NULL THEN 'absent'
        WHEN p.installed_version IS NULL                               THEN 'available'
        WHEN p.default_version IS NOT NULL
         AND p.installed_version <> p.default_version                  THEN 'outdated'
        ELSE 'installed'
    END::text AS state,
    p.installed_version::text      AS installed_version,
    p.default_version::text        AS default_version,
    (r.name IS NOT NULL)           AS is_monitoring_relevant,
    r.comment::text                AS comment
FROM present AS p
FULL OUTER JOIN relevant AS r
  ON r.name = p.name
ORDER BY (r.name IS NOT NULL) DESC, coalesce(p.name, r.name)";

    public override string Name => "pg_extension_availability";

    public override string TargetTable => "pg_extension_availability";

    /// <summary>
    /// Every PostgreSQL target. A standby's AVAILABLE set depends on that machine's binaries and can differ from the primary's.
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) => true;

    /// <summary>
    /// Per database, because <c>installed</c> and <c>outdated</c> come from <c>pg_extension</c> (connected database only) while <c>available</c> and
    /// <c>absent</c> come from the cluster-wide <c>pg_available_extensions</c> (#2599). The cluster-wide half is repeated per database, which is cheap at a daily cadence.
    /// </summary>
    public override bool RunsPerDatabase(CollectorTargetInfo target) => true;

    public override CollectorQuery BuildQuery(CollectorContext context) => new(QueryText);

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        /* Two of the four states are per-database claims and two are cluster-wide, so the row is only
           interpretable alongside the database it was read in (#2599). See RunsPerDatabase below. */
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("extension_name", CollectorColumnType.Varchar),
        new CollectorColumn("state", CollectorColumnType.Varchar),
        /* Both versions are TEXT and neither is parsed. PostgreSQL extension versions are free-form strings
           ('1.11', '1.5', '2.0-beta') and are compared for EQUALITY only, never ordered - deciding that
           '1.10' is newer than '1.9' needs a version parser this has no business carrying, and the server
           already told us which one is default. */
        new CollectorColumn("installed_version", CollectorColumnType.Varchar),
        new CollectorColumn("default_version", CollectorColumnType.Varchar),
        new CollectorColumn("is_monitoring_relevant", CollectorColumnType.Boolean),
        new CollectorColumn("comment", CollectorColumnType.Varchar),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                DatabaseName: reader.IsDBNull(0) ? null : reader.GetString(0),
                ExtensionName: reader.IsDBNull(1) ? string.Empty : reader.GetString(1),
                State: reader.IsDBNull(2) ? "absent" : reader.GetString(2),
                InstalledVersion: reader.IsDBNull(3) ? null : reader.GetString(3),
                DefaultVersion: reader.IsDBNull(4) ? null : reader.GetString(4),
                /* An unreadable flag defaults to NOT relevant. The flag only decides whether we attach
                   advice, and claiming an extension is one we can use when we do not know is the direction
                   that produces a recommendation nobody can act on. */
                IsMonitoringRelevant: !reader.IsDBNull(5) && reader.GetBoolean(5),
                Comment: reader.IsDBNull(6) ? null : reader.GetString(6)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        /* No deltas. Every column is a current state; the history exists so somebody can see when an
           extension appeared, which is exactly the question asked after a plan changed shape. */
        writer
            .Value(row.DatabaseName)
            .Value(row.ExtensionName)
            .Value(row.State)
            .Value(row.InstalledVersion)
            .Value(row.DefaultVersion)
            .Value(row.IsMonitoringRelevant)
            .Value(row.Comment);
    }
}
