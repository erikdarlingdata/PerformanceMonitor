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
/// The vendor-controlled database names (#1565, #6889, #11071): Amazon RDS's admin database and Google Cloud SQL's. The
/// platform owns them, so they are neither system databases nor the operator's. <c>DatabaseScopeFilter.VendorControlledDatabaseNames</c>
/// and the PerfCast tenant engine read these names. The platform names them in lower case, so only that exact case matches.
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

/// <summary>
/// The databases a managed PostgreSQL service keeps for itself. <c>datallowconn</c> is true for each, but pg_hba.conf refuses a customer
/// login or the operator cannot tune what runs there (#2995, #8970, #13195). Size and wraparound reads keep them: their storage and age are real.
/// </summary>
public static class VendorControlledPostgresDatabase
{
    /// <summary>The names, in the services' own lower case: Amazon RDS and Aurora, Google Cloud SQL, then Google AlloyDB's two.</summary>
    public static IReadOnlyList<string> Names { get; } = ["rdsadmin", "cloudsqladmin", "alloydbadmin", "alloydbmetadata"];

    /// <summary><see cref="Names"/> as SQL string literals, to splice inside <c>NOT IN (...)</c>.</summary>
    public static string SqlLiterals { get; } = string.Join(", ", Names.Select(n => "'" + n + "'"));
}
