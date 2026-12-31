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
/// Free space of every fixed drive on the host (#13309), one row per drive, from <c>sys.dm_os_enumerate_fixed_drives</c>. It covers a
/// drive that holds no database files, which <c>sys.dm_os_volume_stats</c> never lists. The view reports no total size.
/// </summary>
public sealed class FixedDriveStatsCollector : CollectorDefinitionBase<FixedDriveStatsCollector.Row>
{
    public static FixedDriveStatsCollector Instance { get; } = new();

    private FixedDriveStatsCollector()
    {
    }

    /// <summary>One fixed drive. <see cref="FreeMb"/> is NULL when the host reports no figure for it.</summary>
    public readonly record struct Row(string DrivePath, decimal? FreeMb);

    /* The target facts do not name the host platform, and on Linux the view lists only the root directory. The platform
       test makes the statement return no rows there. */
    private const string QueryText = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT /* PerformanceMonitorLite */
    drive_path = fd.fixed_drive_path,
    free_mb = CONVERT(decimal(19, 2), fd.free_space_in_bytes / 1048576.0)
FROM sys.dm_os_enumerate_fixed_drives AS fd
WHERE fd.drive_type_desc = N'DRIVE_FIXED'
AND   EXISTS
(
    SELECT
        1/0
    FROM sys.dm_os_host_info AS hi
    WHERE hi.host_platform = N'Windows'
)
ORDER BY
    fd.fixed_drive_path
OPTION(RECOMPILE);";

    public override string Name => "fixed_drive_stats";

    public override string TargetTable => "fixed_drive_stats";

    /// <summary>A plain table: a few rows per server per hour.</summary>
    public override bool StaysPlainTable => true;

    /// <summary>Darling stores and reads it. Lite has no twin.</summary>
    public override bool IsDarlingOnly => true;

    /// <summary>
    /// SQL Server 2017 or later. Azure SQL Database, Managed Instance, Amazon RDS and Google Cloud SQL refuse the view (error 229).
    /// An unknown version does not pass, because SQL Server 2016 has no such view.
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) =>
        !target.IsAzureSql
        && !target.IsAwsRds
        && !target.IsCloudSql
        && target.MeetsMinimumVersion(14, unknownIsNewest: false);

    public override CollectorQuery BuildQuery(CollectorContext context) => new(QueryText);

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("drive_path", CollectorColumnType.Varchar),
        new CollectorColumn("free_mb", CollectorColumnType.Decimal, 19, 2),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(reader);

        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                reader.GetString(0),
                reader.IsDBNull(1) ? null : Convert.ToDecimal(reader.GetValue(1), CultureInfo.InvariantCulture)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        ArgumentNullException.ThrowIfNull(writer);

        writer
            .Value(row.DrivePath)
            .Value(row.FreeMb);
    }
}
