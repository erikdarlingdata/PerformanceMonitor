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
/// Database-scoped configurations from sys.database_scoped_configurations for each online user database (on-load only).
///
/// <para>On-prem, RDS and Managed Instance list databases, then EXECUTE <c>[db].sys.sp_executesql</c> per database on one
/// connection (#3755). Azure SQL DB rejects a three-part reference to any database but the current one, so the host
/// connects per database (<see cref="RunsPerDatabase"/>) and <see cref="BuildQuery"/> runs the payload bare.
/// Hosts test <c>RunsPerDatabase</c> before asking for an enumeration, and <see cref="BuildEnumerationQuery"/> returns null
/// on Azure. Both shapes are built from the single <see cref="PayloadBodyText"/>.</para>
///
/// <para>The payload screens system databases on <c>DB_ID()</c> (<c>database_id > 4 OR database_id = 2</c>). Redundant
/// on-prem, where the list applies it. Load-bearing on an Azure logical-server registration, whose list includes master.</para>
/// </summary>
public sealed class DatabaseScopedConfigCollector : CollectorDefinitionBase<DatabaseScopedConfigCollector.Row>
{
    public static DatabaseScopedConfigCollector Instance { get; } = new();

    private DatabaseScopedConfigCollector()
    {
    }

    public readonly record struct Row(string DbName, string ConfigName, string? Value, string? ValueForSecondary);

    private const string OnPremDatabaseListQueryText = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

" + NoDatabaseAccessNote.ScopeProjection + @"
FROM sys.databases AS d
LEFT JOIN sys.dm_hadr_database_replica_states AS drs
    ON d.database_id = drs.database_id
    AND drs.is_local = 1
WHERE (d.database_id > 4 OR d.database_id = 2)
AND   d.database_id < 32761
AND   d.name <> N'PerformanceMonitor'
" + DatabaseScopeFilter.VendorControlledDatabaseScreen + @"
AND   d.state_desc = N'ONLINE'
AND
(
    drs.database_id IS NULL          /*not in any AG*/
    OR drs.is_primary_replica = 1    /*primary replica*/
)
/*EXCLUSION_FILTER*/
ORDER BY d.name
OPTION(RECOMPILE);" + NoDatabaseAccessNote.ScopeResults;

    /// <summary>
    /// The per-database read, the ONE body both execution paths run (#3755). Plain T-SQL for Azure SQL DB's per-database
    /// connection. <see cref="BuildPerItemQuery"/> quote-doubles it to nest inside <c>[db].sys.sp_executesql N'...'</c> on-prem,
    /// so both select the same reader ordinals in the same order. The <c>DB_ID()</c> screen is described in the class remarks.
    /// </summary>
    private const string PayloadBodyText = @"
SELECT /* PerformanceMonitorLite */
    configuration_name = PerformanceMonitorLite.name,
    value = CONVERT(nvarchar(256), PerformanceMonitorLite.value),
    value_for_secondary = CONVERT(nvarchar(256), PerformanceMonitorLite.value_for_secondary)
FROM sys.database_scoped_configurations AS PerformanceMonitorLite
WHERE (DB_ID() > 4 OR DB_ID() = 2)
ORDER BY PerformanceMonitorLite.name
OPTION(RECOMPILE);";

    /// <summary>
    /// Whole-collector version floor (#9099): the SQL reads sys.database_scoped_configurations, which SQL Server 2014 and older
    /// lack, so below the floor the collector reads as not collected instead of failing every cycle. Unknown version (0)
    /// assumes newest, and Azure SQL Database and Managed Instance are never version-gated.
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) =>
        target.MeetsMinimumVersion(CollectorTargetInfo.SupportedFloorMajorVersion, unknownIsNewest: true);

    public override string Name => "database_scoped_config";

    public override string TargetTable => "database_scoped_config";

    /// <summary>The config snapshots' prefix is config_id/capture_time in Lite's schema; Darling mirrors it.</summary>
    public override string PrefixIdColumnName => "config_id";

    public override string PrefixTimeColumnName => "capture_time";

    /// <summary>
    /// Azure SQL DB only (#3755): the host opens one connection per database and drives <see cref="BuildQuery"/>.
    /// Every other target keeps the single connection and the enumeration/per-item pair.
    /// </summary>
    public override bool RunsPerDatabase(CollectorTargetInfo target) => target.IsAzureSqlDb;

    /// <summary>
    /// The Azure SQL DB per-database query (#3755): the shared payload, bare, against the connected database. It throws on
    /// any other target rather than silently collecting the connection's own catalog as if it were the whole instance.
    /// </summary>
    public override CollectorQuery BuildQuery(CollectorContext context)
    {
        if (!context.Target.IsAzureSqlDb)
        {
            throw new NotSupportedException("database_scoped_config enumerates databases on this target; BuildEnumerationQuery drives the cycle.");
        }

        return new CollectorQuery(PayloadBodyText);
    }

    /// <summary>
    /// On-prem / RDS / Managed Instance only: list the online user databases the login can enter (AG-aware), then collect
    /// each through <see cref="BuildPerItemQuery"/>. Null on Azure SQL DB, which rejects the per-item three-part reference (#3755).
    /// </summary>
    public override CollectorQuery? BuildEnumerationQuery(CollectorContext context)
    {
        if (context.Target.IsAzureSqlDb)
        {
            return null;
        }

        /* #3477: the composed scope+exclusion predicate rides the same splice point the exclusion
           always used — the placeholder keeps its name because it marks WHERE the filter lands, and
           the composition (allow-list AND NOT excluded) is DatabaseScopeFilter's to state once. */
        var (exclusionClause, exclusionParameters) = DatabaseScopeFilter.BuildEnumerationPredicate(context, "d.name");
        var text = OnPremDatabaseListQueryText
            .Replace("/*EXCLUSION_FILTER*/", exclusionClause, StringComparison.Ordinal);

        return new CollectorQuery(text, exclusionParameters);
    }

    /// <summary>
    /// On-prem / RDS / Managed Instance: the body <see cref="BuildQuery"/> runs on Azure, quote-doubled and nested inside
    /// <c>[db].sys.sp_executesql</c> so one connection reaches every database. Azure SQL DB rejects the three-part reference,
    /// so <see cref="RunsPerDatabase"/> routes it around this method (#3755).
    /// </summary>
    public override CollectorQuery BuildPerItemQuery(string item, CollectorContext context)
    {
        /* Double single quotes so the body survives nesting inside [db].sys.sp_executesql N'...' */
        var escapedBody = PayloadBodyText.Replace("'", "''", StringComparison.Ordinal);
        var escapedDbName = item.Replace("]", "]]", StringComparison.Ordinal);

        var text = $@"
EXECUTE [{escapedDbName}].sys.sp_executesql
    N'{escapedBody}'";

        return new CollectorQuery(text);
    }

    /// <summary>On-prem / RDS / MI: the enumerated item IS the database the per-item query ran in.</summary>
    public override ValueTask ReadItemAsync(string item, DbDataReader reader, List<Row> rows, CollectorContext context, CancellationToken cancellationToken)
        => new(ReadRowsAsync(item, reader, rows, cancellationToken));

    /// <summary>
    /// Azure SQL DB per-database path (#3755). The payload has no database_name column, so it comes from
    /// <see cref="CollectorContext.CurrentDatabaseName"/>, the database the host connected to. Same reader contract as the enumerated path.
    ///
    /// <para>Throws when CurrentDatabaseName is unset: rows under a blank database would be indistinguishable from each other in the
    /// Scoped Configuration grid and <c>get_database_scoped_config</c>.</para>
    /// </summary>
    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var databaseName = context.CurrentDatabaseName;
        if (string.IsNullOrEmpty(databaseName))
        {
            throw new InvalidOperationException(
                "database_scoped_config rows read on the per-database path need CollectorContext.CurrentDatabaseName; the host must set it before reading.");
        }

        var rows = new List<Row>();
        await ReadRowsAsync(databaseName, reader, rows, cancellationToken);
        return rows;
    }

    private static async Task ReadRowsAsync(string databaseName, DbDataReader reader, List<Row> rows, CancellationToken cancellationToken)
    {
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                databaseName,
                reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2)));
        }
    }

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("configuration_name", CollectorColumnType.Varchar),
        new CollectorColumn("value", CollectorColumnType.Varchar),
        new CollectorColumn("value_for_secondary", CollectorColumnType.Varchar),
    };

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.DbName)              /* database_name VARCHAR */
            .Value(row.ConfigName)          /* configuration_name VARCHAR */
            .Value(row.Value)               /* value VARCHAR */
            .Value(row.ValueForSecondary);  /* value_for_secondary VARCHAR */
    }
}
