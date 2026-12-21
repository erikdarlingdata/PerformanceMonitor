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
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Per-database state (<c>sys.databases.state_desc</c>) captured as a TIME SERIES, unlike the load-time
/// <see cref="DatabaseConfigCollector"/> snapshot: a database going OFFLINE / SUSPECT / RECOVERY_PENDING / RESTORING after a
/// server is added would not show in the snapshot, and the "database offline / unhealthy state" alert needs a periodic feed.
/// <c>is_in_standby</c> separates a read-only log-shipping secondary (permanently RESTORING) from a stuck restore.
///
/// <para>Unfiltered at collection time: a SUSPECT <c>msdb</c> or <c>model</c> is what the alert exists to catch, and the engine
/// re-applies the excluded-database list client-side.</para>
///
/// <para>Uses the default time-series prefix columns (<c>collection_id</c> / <c>collection_time</c>) because each cycle is a
/// point-in-time observation. Not collected on Azure SQL DB (see <see cref="AppliesTo"/>).</para>
/// </summary>
public sealed class DatabaseStateCollector : CollectorDefinitionBase<DatabaseStateCollector.Row>
{
    public static DatabaseStateCollector Instance { get; } = new();

    private DatabaseStateCollector()
    {
    }

    public readonly record struct Row(
        string DatabaseName,
        int DatabaseId,
        string? StateDesc,
        bool IsInStandby,
        string? LogReuseWaitDesc);

    public override string Name => "database_states";

    public override string TargetTable => "database_states";

    /// <summary>
    /// Not collected on Azure SQL DB: <c>sys.databases</c> there exposes only <c>master</c> and the connected database, whose state is
    /// Azure-managed and effectively always ONLINE. Managed Instance has a complete <c>sys.databases</c> and is not gated.
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) => !target.IsAzureSqlDb;

    public override CollectorQuery BuildQuery(CollectorContext context)
    {
        var query = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT /* PerformanceMonitorLite */
    database_name = d.name,
    database_id = d.database_id,
    state_desc = d.state_desc,
    is_in_standby = d.is_in_standby,
    log_reuse_wait_desc = d.log_reuse_wait_desc
FROM sys.databases AS d
ORDER BY d.name
OPTION(RECOMPILE);";

        return new CollectorQuery(query);
    }

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("database_id", CollectorColumnType.Integer),
        new CollectorColumn("state_desc", CollectorColumnType.Varchar),
        new CollectorColumn("is_in_standby", CollectorColumnType.Boolean),
        /* Appended LAST (V333 / v92, #10354): both stores' writers are positional and an upgraded store
           receives the column by ALTER TABLE ADD COLUMN, which can only land at the end. NULL on every
           row written before the rung. */
        new CollectorColumn("log_reuse_wait_desc", CollectorColumnType.Varchar),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                reader.GetString(0),
                Convert.ToInt32(reader.GetValue(1), CultureInfo.InvariantCulture),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                !reader.IsDBNull(3) && reader.GetBoolean(3),
                reader.IsDBNull(4) ? null : reader.GetString(4)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.DatabaseName)
            .Value(row.DatabaseId)
            .Value(row.StateDesc)
            .Value(row.IsInStandby)
            .Value(row.LogReuseWaitDesc);
    }
}
