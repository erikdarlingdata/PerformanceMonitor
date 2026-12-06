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

namespace PerformanceMonitor.Analysis.PerfCast;

/// <summary>Where a SQL Server engine runs, as PerfCast's edition and platform limits tell them apart (#10526).</summary>
public enum PerfCastPlatform
{
    /// <summary>SQL Server on a box or a virtual machine.</summary>
    SqlServer,

    /// <summary>An Azure SQL Database single database.</summary>
    AzureSqlDatabase,

    /// <summary>An Azure SQL Managed Instance.</summary>
    AzureSqlManagedInstance,
}

/// <summary>
/// One row of the edition and platform reference table (#10526): the cores, memory, database size and databases per
/// instance one SQL Server edition or one Azure service tier can use. A null cap means the source names no cap below
/// the operating system's, so PerfCast states no edition limit for it. Every row carries the Microsoft page it was
/// read from and the date it was checked, because the caps change between versions and tiers.
/// </summary>
/// <param name="Platform">Where the engine runs.</param>
/// <param name="MajorVersion">The SQL Server major version (13 is 2016, 17 is 2025), or null for an Azure tier.</param>
/// <param name="Edition">The edition or service tier, for example "Standard" or "General Purpose".</param>
/// <param name="ProductName">The name a sentence uses, for example "SQL Server 2022 Standard".</param>
/// <param name="MaxCores">The most cores (or vCores for an Azure tier) the edition can use, or null.</param>
/// <param name="MaxSockets">The most sockets the edition can use, or null.</param>
/// <param name="MaxMemoryMb">The most buffer pool memory the edition can use, in MB, or null.</param>
/// <param name="MaxDatabaseSizeMb">The largest database the edition allows, in MB, or for a managed instance the most instance storage, or null.</param>
/// <param name="MaxDatabasesPerInstance">The most databases per instance, or null when the engine cap applies.</param>
/// <param name="Note">What the source says about the row beyond its numbers, or null.</param>
/// <param name="SourceUrl">The Microsoft page the row was read from.</param>
/// <param name="CheckedOn">The date the row was checked against that page.</param>
public sealed record PlatformLimitRow(
    PerfCastPlatform Platform,
    int? MajorVersion,
    string Edition,
    string ProductName,
    int? MaxCores,
    int? MaxSockets,
    double? MaxMemoryMb,
    double? MaxDatabaseSizeMb,
    int? MaxDatabasesPerInstance,
    string? Note,
    string SourceUrl,
    DateOnly CheckedOn);

/// <summary>One cap of the SQL Server engine itself, the same for every edition (#10526).</summary>
/// <param name="Name">What is capped, for example "log file size".</param>
/// <param name="Value">The cap, in <paramref name="Unit"/>.</param>
/// <param name="Unit">The unit of <paramref name="Value"/>.</param>
/// <param name="SourceUrl">The Microsoft page the cap was read from.</param>
/// <param name="CheckedOn">The date the cap was checked against that page.</param>
public sealed record EngineCapRow(string Name, double Value, string Unit, string SourceUrl, DateOnly CheckedOn);

/// <summary>
/// The hand-written edition and platform reference table (#10526). It lives in code, not in the store, and every value
/// in it was read from the Microsoft page its row names on the date its row carries. Versions and tiers whose page
/// was not read have no row, and a server on one gets no edition limit rather than a guessed one.
/// </summary>
public static class PlatformLimitReference
{
    private const double MbPerGb = 1024d;
    private const double MbPerTb = 1024d * 1024d;

    private static readonly DateOnly Checked = new(2026, 12, 6);

    private const string Url2016 = "https://learn.microsoft.com/en-us/sql/sql-server/editions-and-components-of-sql-server-2016";
    private const string Url2017 = "https://learn.microsoft.com/en-us/sql/sql-server/editions-and-components-of-sql-server-2017";
    private const string Url2019 = "https://learn.microsoft.com/en-us/sql/sql-server/editions-and-components-of-sql-server-2019";
    private const string Url2022 = "https://learn.microsoft.com/en-us/sql/sql-server/editions-and-components-of-sql-server-2022";
    private const string Url2025 = "https://learn.microsoft.com/en-us/sql/sql-server/editions-and-components-of-sql-server-2025";
    private const string UrlCapacity = "https://learn.microsoft.com/en-us/sql/sql-server/maximum-capacity-specifications-for-sql-server";
    private const string UrlAzureDb = "https://learn.microsoft.com/en-us/azure/azure-sql/database/resource-limits-vcore-single-databases";
    private const string UrlAzureMi = "https://learn.microsoft.com/en-us/azure/azure-sql/managed-instance/resource-limits";

    /// <summary>The edition and service tier rows.</summary>
    public static IReadOnlyList<PlatformLimitRow> Rows { get; } = BuildRows();

    /// <summary>The engine's own caps, from the maximum capacity specifications page.</summary>
    public static IReadOnlyList<EngineCapRow> EngineCaps { get; } =
    [
        new("data file size", 16 * MbPerTb, "MB", UrlCapacity, Checked),
        new("log file size", 2 * MbPerTb, "MB", UrlCapacity, Checked),
        new("database size", 524_272 * MbPerTb, "MB", UrlCapacity, Checked),
        new("databases per instance", 32_767, "databases", UrlCapacity, Checked),
    ];

    /// <summary>The engine cap with this name, or null.</summary>
    public static EngineCapRow? EngineCap(string name) =>
        EngineCaps.FirstOrDefault(c => string.Equals(c.Name, name, StringComparison.Ordinal));

    /// <summary>
    /// The row for a server, or null when the table has none for it. A SQL Server edition is matched from the text
    /// <c>SERVERPROPERTY('Edition')</c> returns: Developer and Evaluation take the Enterprise row, because the edition
    /// pages say they include all of Enterprise edition's functionality, and SQL Server 2025's Standard Developer takes
    /// the Standard row for the same reason. An Azure tier is matched on its name with spaces and case ignored.
    /// </summary>
    public static PlatformLimitRow? Find(PerfCastPlatform platform, int? majorVersion, string? edition)
    {
        if (string.IsNullOrWhiteSpace(edition))
        {
            return null;
        }

        if (platform != PerfCastPlatform.SqlServer)
        {
            var tier = Squash(edition);
            return Rows.FirstOrDefault(r => r.Platform == platform && Squash(r.Edition) == tier);
        }

        if (majorVersion is null)
        {
            return null;
        }

        var family = EditionFamily(edition);
        return family is null
            ? null
            : Rows.FirstOrDefault(r => r.Platform == PerfCastPlatform.SqlServer
                && r.MajorVersion == majorVersion
                && r.Edition == family);
    }

    private static string? EditionFamily(string edition)
    {
        var e = edition.ToUpperInvariant();
        if (e.Contains("STANDARD", StringComparison.Ordinal))
        {
            return "Standard";
        }

        if (e.Contains("ENTERPRISE", StringComparison.Ordinal)
            || e.Contains("DEVELOPER", StringComparison.Ordinal)
            || e.Contains("EVALUATION", StringComparison.Ordinal))
        {
            return "Enterprise";
        }

        if (e.Contains("WEB", StringComparison.Ordinal))
        {
            return "Web";
        }

        return e.Contains("EXPRESS", StringComparison.Ordinal) ? "Express" : null;
    }

    private static string Squash(string s) =>
        new string(s.Where(c => !char.IsWhiteSpace(c) && c != '-' && c != '_').Select(char.ToUpperInvariant).ToArray());

    private static List<PlatformLimitRow> BuildRows()
    {
        var rows = new List<PlatformLimitRow>();

        // SQL Server 2016 to 2022 share one scale limits table on each version's page.
        foreach (var (major, year, url) in new[] { (13, 2016, Url2016), (14, 2017, Url2017), (15, 2019, Url2019), (16, 2022, Url2022) })
        {
            rows.Add(Box(major, year, "Enterprise", null, null, null, null, "Operating system maximum compute and buffer pool memory", url));
            rows.Add(Box(major, year, "Standard", 24, 4, 128 * MbPerGb, null, null, url));
            rows.Add(Box(major, year, "Web", 16, 4, 64 * MbPerGb, null, null, url));
            rows.Add(Box(major, year, "Express", 4, 1, 1_410, 10 * MbPerGb, null, url));
        }

        // SQL Server 2025 has no Web edition, and raises Standard and Express.
        rows.Add(Box(17, 2025, "Enterprise", null, null, null, null, "Operating system maximum compute and buffer pool memory", Url2025));
        rows.Add(Box(17, 2025, "Standard", 32, 4, 256 * MbPerGb, null, null, Url2025));
        rows.Add(Box(17, 2025, "Express", 4, 1, 1_410, 50 * MbPerGb, null, Url2025));

        rows.Add(new(PerfCastPlatform.AzureSqlDatabase, null, "General Purpose", "Azure SQL Database General Purpose",
            128, null, null, 4096 * MbPerGb, null, "Provisioned compute, standard-series (Gen5)", UrlAzureDb, Checked));
        rows.Add(new(PerfCastPlatform.AzureSqlDatabase, null, "General Purpose Serverless", "Azure SQL Database General Purpose serverless",
            80, null, null, 4096 * MbPerGb, null, "Serverless compute, standard-series (Gen5)", UrlAzureDb, Checked));
        rows.Add(new(PerfCastPlatform.AzureSqlDatabase, null, "Business Critical", "Azure SQL Database Business Critical",
            128, null, null, 4096 * MbPerGb, null, "Provisioned compute, standard-series (Gen5)", UrlAzureDb, Checked));
        rows.Add(new(PerfCastPlatform.AzureSqlDatabase, null, "Hyperscale", "Azure SQL Database Hyperscale",
            192, null, null, 128 * MbPerTb, null, "Provisioned compute, premium-series", UrlAzureDb, Checked));

        rows.Add(new(PerfCastPlatform.AzureSqlManagedInstance, null, "General Purpose", "Azure SQL Managed Instance General Purpose",
            80, null, null, 16 * MbPerTb, 100, "Standard-series hardware, instance storage", UrlAzureMi, Checked));
        rows.Add(new(PerfCastPlatform.AzureSqlManagedInstance, null, "Next-gen General Purpose", "Azure SQL Managed Instance Next-gen General Purpose",
            128, null, null, 32 * MbPerTb, 500, "Premium-series hardware, instance storage", UrlAzureMi, Checked));
        rows.Add(new(PerfCastPlatform.AzureSqlManagedInstance, null, "Business Critical", "Azure SQL Managed Instance Business Critical",
            128, null, null, 16 * MbPerTb, 100, "Premium-series hardware. Smaller regions limit instance storage to 5.5 TB", UrlAzureMi, Checked));

        return rows;
    }

    private static PlatformLimitRow Box(
        int major, int year, string edition, int? cores, int? sockets, double? memoryMb, double? databaseMb, string? note, string url) =>
        new(PerfCastPlatform.SqlServer, major, edition, $"SQL Server {year} {edition}", cores, sockets, memoryMb, databaseMb, null, note, url, Checked);
}
