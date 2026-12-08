/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Common;

/// <summary>
/// The vendor-controlled database names (#1565, #6889, #11071): Amazon RDS's admin database and Google Cloud SQL's. The platform creates
/// and owns them, so they are not system databases and not the operator's databases. The collectors' SQL screen
/// (<c>DatabaseScopeFilter.VendorControlledDatabaseNames</c>) and the PerfCast tenant engine both read these names. The platform names
/// them in lower case, so a name is a vendor database's only in that exact case, as a system database's is.
/// </summary>
public static class VendorControlledDatabase
{
    /// <summary>Amazon RDS for SQL Server's admin database.</summary>
    public const string RdsAdmin = "rdsadmin";

    /// <summary>Google Cloud SQL for SQL Server's admin database.</summary>
    public const string CloudSqlAdmin = "gcloud_cloudsqladmin";

    /// <summary>The vendor-controlled database names, in their own lower case.</summary>
    public static IReadOnlyList<string> Names { get; } = [RdsAdmin, CloudSqlAdmin];

    /// <summary>True when <paramref name="name"/> is exactly a vendor-controlled database's name.</summary>
    public static bool IsName(string? name) => name is not null && Names.Contains(name, StringComparer.Ordinal);
}
