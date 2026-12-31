/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// How a monitored server's version reads to an operator, per engine, in one place (#3145).
/// <para>A PostgreSQL target's <c>sql_major_version</c> is <c>0</c> and <c>17</c> is a real major in both engines, so
/// majors are separate parameters and the SQL Server table is private
/// (<c>PostgresMajorVersionRegistryTests.TheLookupReadsOnlyThePostgresColumn</c> is the store-side rule).</para>
/// <para>On Azure the major is an internal number (<c>12</c> is also SQL Server 2014's), so editions <c>5</c> (Azure
/// SQL Database) and <c>8</c> (Managed Instance) get the platform name with no year. The edition parameter is
/// required so a caller cannot forget it.</para>
/// </summary>
public static class MonitoredEngineVersion
{
    /// <summary>
    /// The version label for a registry row. Empty means "no version to show": callers append only when non-empty.
    /// <para>The arm order is the contract:</para>
    /// <list type="bullet">
    /// <item><b>Known PostgreSQL</b>: <see cref="MonitoredEngineKind.DescribeEngineKind"/>'s words plus the major
    /// when recorded. A missing or <c>0</c> major (failed probe, or V100 NULL until reconnect) gives the bare name.</item>
    /// <item><b>Unknown token</b>: the token verbatim with no version: a newer build wrote it, so neither major can
    /// be trusted (as <c>FleetServerCard.EngineDescription</c>).</item>
    /// <item><b>SQL Server or no claim, Azure edition</b>: the platform's name, no year. It precedes the year table
    /// because the major there equals an old product's.</item>
    /// <item><b>SQL Server or no claim</b>: the SQL Server table, the only safe default for rows unstamped since #2530.</item>
    /// </list>
    /// </summary>
    /// <param name="engineKind">The raw <c>collect.servers.engine_kind</c> token, or null.</param>
    /// <param name="sqlMajorVersion">Raw <c>sql_major_version</c>. SQL Server arm only, ignored for Azure editions.</param>
    /// <param name="postgresMajorVersion">Raw <c>postgres_major_version</c> (V100, #2653). PostgreSQL arm only.</param>
    /// <param name="sqlEngineEdition">Raw <c>sql_engine_edition</c> (<c>SERVERPROPERTY('EngineEdition')</c>) or null.
    /// SQL Server arm only, for the two Azure editions.</param>
    /// <param name="isHorizonDb">True when the host is an Azure HorizonDB cluster. Azure PostgreSQL only, ignored for any other kind.</param>
    public static string DescribeEngineVersion(
        string? engineKind, int? sqlMajorVersion, int? postgresMajorVersion, int? sqlEngineEdition,
        bool isHorizonDb = false)
    {
        if (MonitoredEngineKind.IsPostgres(engineKind))
        {
            var engine = MonitoredEngineKind.DescribeEngineKind(engineKind, isHorizonDb);

            return postgresMajorVersion is > 0
                ? engine + " " + postgresMajorVersion.Value.ToString(CultureInfo.InvariantCulture)
                : engine;
        }

        /* Present but unrecognised. Tested before the SQL Server arm because that arm is also where a NULL
           token lands, and these two absences are different facts: nothing stamped the row (keep today's
           behaviour) versus something newer than us stamped it (say what it said, claim nothing). */
        if (!string.IsNullOrWhiteSpace(engineKind) && !MonitoredEngineKind.IsKnown(engineKind))
        {
            return engineKind.Trim();
        }

        /* The two Azure platforms answer with their own name before the year table is asked: their major is
           not a product year (12 at an Azure SQL Database is SQL Server 2014's number), and the edition is
           the one fact that tells them from the SQL Server that shares it. No major needed. */
        if (sqlEngineEdition is CollectorEngineCapability.AzureSqlDatabaseEngineEdition
                             or CollectorEngineCapability.AzureManagedInstanceEngineEdition)
        {
            return CollectorEngineCapability.DescribeEngineEdition(sqlEngineEdition.Value);
        }

        return DescribeSqlServerVersion(sqlMajorVersion);
    }

    /// <summary>
    /// Product name for a <c>sql_major_version</c>, private so no label is engine-blind. <c>0</c> and below (unprobed)
    /// give empty, not "SQL Server v0".
    /// </summary>
    private static string DescribeSqlServerVersion(int? sqlMajorVersion) => sqlMajorVersion switch
    {
        null => "",
        <= 0 => "",
        11 => "SQL Server 2012",
        12 => "SQL Server 2014",
        13 => "SQL Server 2016",
        14 => "SQL Server 2017",
        15 => "SQL Server 2019",
        16 => "SQL Server 2022",
        17 => "SQL Server 2025",
        _ => $"SQL Server v{sqlMajorVersion}",
    };
}
