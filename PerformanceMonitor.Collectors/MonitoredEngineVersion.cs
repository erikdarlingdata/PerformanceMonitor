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
/// How a monitored server's VERSION reads to an operator, given the engine it runs. One copy of those words, like
/// <see cref="MonitoredEngineKind.DescribeEngineKind"/> (#3145).
///
/// <para>A PostgreSQL target's <c>sql_major_version</c> is <c>0</c> (<see cref="CollectorTargetInfo.SqlMajorVersion"/> is a
/// non-nullable <c>int</c> the PostgreSQL connect path never assigns), so an engine-blind SQL Server table labelled a
/// PostgreSQL 18 server "SQL Server v0". The majors are therefore separate parameters, because <c>17</c> is a real major in
/// BOTH engines. The SQL Server table is private so no caller can render a version without naming the engine.
/// <c>PostgresMajorVersionRegistryTests.TheLookupReadsOnlyThePostgresColumn</c> is the same rule on the store side.</para>
///
/// <para>The <c>$"SQL Server v{n}"</c> fallback stays: a major this build does not know is a SQL Server of unknown vintage.</para>
///
/// <para>On Azure the major is not a product year. Azure SQL Database (Hyperscale included) and Managed Instance report the
/// engine's internal <c>ProductMajorVersion</c>, which is <c>12</c> at Azure SQL Database and also SQL Server 2014's. The
/// engine EDITION (<c>collect.servers.sql_engine_edition</c>) separates them: <c>5</c> is Azure SQL Database and <c>8</c> is
/// Managed Instance. Those two get the platform's own name with no year, from
/// <see cref="CollectorEngineCapability.DescribeEngineEdition"/>. The edition is a required parameter, so a render site that
/// forgets it fails to compile instead of publishing a year.</para>
/// </summary>
public static class MonitoredEngineVersion
{
    /// <summary>
    /// The version label for a registry row, from its engine discriminator and the major belonging to that engine's
    /// vocabulary. Empty string means "no version to show": callers append it only when non-empty.
    ///
    /// <para>Four answers, and the order of the arms is the contract:</para>
    /// <list type="bullet">
    /// <item><b>Known PostgreSQL</b> (stock or Aurora) gives <see cref="MonitoredEngineKind.DescribeEngineKind"/>'s words plus
    /// <paramref name="postgresMajorVersion"/> when recorded ("PostgreSQL 18"). A missing or <c>0</c> major degrades to the bare
    /// engine name: <c>0</c> is what a probe that failed before reading <c>server_version_num</c> leaves, and
    /// <c>collect.servers.postgres_major_version</c> (V100) is NULL for targets that have not reconnected since.</item>
    /// <item><b>A token this build has never heard of</b> gives the token back verbatim with NO version: a store written by a
    /// NEWER build knows an engine this one cannot name, so neither major column can be trusted. Same as
    /// <c>FleetServerCard.EngineDescription</c>.</item>
    /// <item><b>Known SQL Server, or no claim, on an Azure edition</b> (<paramref name="sqlEngineEdition"/> <c>5</c> or <c>8</c>)
    /// gives the platform's name from <see cref="CollectorEngineCapability.DescribeEngineEdition"/> with no year. This arm
    /// comes before the year table because the major there is an internal number that equals an old product's
    /// (<c>12</c> is SQL Server 2014's). It needs no major.</item>
    /// <item><b>Known SQL Server, or no claim</b> gives the SQL Server table. Absence falls here because it is the only safe
    /// default for rows no connect has stamped since #2530, as the asymmetry of <see cref="MonitoredEngineKind.IsPostgres"/>
    /// requires.</item>
    /// </list>
    /// </summary>
    /// <param name="engineKind">The raw <c>collect.servers.engine_kind</c> token, or null when the store
    /// makes no claim.</param>
    /// <param name="sqlMajorVersion">The raw <c>collect.servers.sql_major_version</c>. Consulted only on the
    /// SQL Server arm, and not at all when <paramref name="sqlEngineEdition"/> is an Azure edition.</param>
    /// <param name="postgresMajorVersion">The raw <c>collect.servers.postgres_major_version</c> (V100,
    /// #2653). Consulted only on the PostgreSQL arm.</param>
    /// <param name="sqlEngineEdition">The raw <c>collect.servers.sql_engine_edition</c>
    /// (<c>SERVERPROPERTY('EngineEdition')</c>), or null when the store or the probe reply has none. Consulted only on the SQL
    /// Server arm, and only for the two Azure editions
    /// (<see cref="CollectorEngineCapability.AzureSqlDatabaseEngineEdition"/> and
    /// <see cref="CollectorEngineCapability.AzureManagedInstanceEngineEdition"/>). The PostgreSQL and unrecognised-token arms
    /// ignore it, so a PostgreSQL row is never labelled Azure SQL.</param>
    public static string DescribeEngineVersion(
        string? engineKind, int? sqlMajorVersion, int? postgresMajorVersion, int? sqlEngineEdition)
    {
        if (MonitoredEngineKind.IsPostgres(engineKind))
        {
            var engine = MonitoredEngineKind.DescribeEngineKind(engineKind);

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
    /// Product-name label for a <c>sql_major_version</c>. Private by design: an engine-blind version label is the defect (see
    /// the class remarks).
    ///
    /// <para><c>0</c> and below are empty rather than <c>"SQL Server v0"</c>, because <c>0</c> is the unset value of a
    /// non-nullable field when the version probe has not run. A future caller that forgets the engine axis gets a missing
    /// label, not a wrong engine.</para>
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
