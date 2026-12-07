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
/// One row of the edition and platform reference table (#10526): the cores, sockets, memory and database size one SQL Server edition,
/// one Azure SQL Database hardware generation or one of its service objectives can use. A null cap means the source names no cap below the operating system's, so
/// PerfCast states no edition limit for it. Every row carries the Microsoft page it was read from and the date it was checked, because
/// the caps change between versions and tiers.
/// </summary>
/// <param name="Platform">Where the engine runs.</param>
/// <param name="MajorVersion">The SQL Server major version (13 is 2016, 17 is 2025), or null for an Azure tier.</param>
/// <param name="Edition">The edition or service tier, for example "Standard" or "General Purpose".</param>
/// <param name="ServiceObjectivePrefix">For an Azure SQL Database row, the service objective prefix of its hardware (for example "HS_PRMS_"), or null.</param>
/// <param name="ProductName">The name a sentence uses, for example "SQL Server 2022 Standard".</param>
/// <param name="MaxCores">The most cores (or vCores for an Azure tier) the edition can use, or null.</param>
/// <param name="MaxSockets">The most sockets the edition can use, or null.</param>
/// <param name="MaxMemoryMb">The most buffer pool memory the edition can use, in MB, or null.</param>
/// <param name="MaxDatabaseSizeMb">The largest database the edition or tier allows, in MB, or null.</param>
/// <param name="Note">What the source says about the row beyond its numbers, or null.</param>
/// <param name="SourceUrl">The Microsoft page the row was read from.</param>
/// <param name="CheckedOn">The date the row was checked against that page.</param>
/// <param name="GenerallyAvailableCores">
/// For an Azure row whose top service objectives are a preview offering, the most vCores that are generally available, or null.
/// </param>
/// <param name="ObjectiveSizeCap">
/// True when <paramref name="MaxDatabaseSizeMb"/> is the limit of the service objectives the row matches. False for an Azure row whose
/// size cap is the most its hardware allows on scale-up, at its largest service objective.
/// </param>
/// <param name="MaxUserDatabases">For an Azure SQL Managed Instance tier, the most user databases one instance can hold, or null.</param>
/// <param name="MaxInstanceStorageMb">
/// For an Azure SQL Managed Instance tier, the most instance storage, in MB, the tier allows on scale-up (its largest vCores, on the
/// hardware that allows the most), or null.
/// </param>
/// <param name="TempdbInInstanceStorage">
/// For an Azure SQL Managed Instance tier, true when tempdb's files count toward the instance storage: Business Critical, where tempdb
/// shares the local SSD storage with the data and log files. In General Purpose tempdb is on local SSD storage of its own.
/// </param>
/// <param name="LowerRegionInstanceStorageMb">
/// For an Azure SQL Managed Instance tier whose instance storage cap depends on the region, the lower regional cap, in MB: Business
/// Critical's 5.5 TB in the regions without 16 TB. The store does not record the region, so a size between this and
/// <paramref name="MaxInstanceStorageMb"/> gets no verdict (#10891).
/// </param>
public sealed record PlatformLimitRow(
    PerfCastPlatform Platform,
    int? MajorVersion,
    string Edition,
    string? ServiceObjectivePrefix,
    string ProductName,
    int? MaxCores,
    int? MaxSockets,
    double? MaxMemoryMb,
    double? MaxDatabaseSizeMb,
    string? Note,
    string SourceUrl,
    DateOnly CheckedOn,
    int? GenerallyAvailableCores = null,
    bool ObjectiveSizeCap = false,
    int? MaxUserDatabases = null,
    double? MaxInstanceStorageMb = null,
    bool TempdbInInstanceStorage = false,
    double? LowerRegionInstanceStorageMb = null);

/// <summary>One cap of the SQL Server engine itself, the same for every edition (#10526).</summary>
/// <param name="Name">What is capped, for example "log file size".</param>
/// <param name="Value">The cap, in <paramref name="Unit"/>.</param>
/// <param name="Unit">The unit of <paramref name="Value"/>.</param>
/// <param name="SourceUrl">The Microsoft page the cap was read from.</param>
/// <param name="CheckedOn">The date the cap was checked against that page.</param>
public sealed record EngineCapRow(string Name, double Value, string Unit, string SourceUrl, DateOnly CheckedOn);

/// <summary>
/// The hand-written edition and platform reference table (#10526). It lives in code, not in the store, and every value in it was read
/// from the Microsoft page its row names on the date its row carries. Versions and tiers whose page was not read have no row, and a
/// server on one gets no edition limit rather than a guessed one. Azure SQL Managed Instance has one row per service tier (#10566), matched
/// on the tier the server properties collector reads from sys.server_resource_stats. A Managed Instance whose tier was not read has no row.
/// </summary>
public static class PlatformLimitReference
{
    private const double MbPerGb = 1024d;
    private const double MbPerTb = 1024d * 1024d;

    private static readonly DateOnly Checked = new(2026, 12, 6);

    /// <summary>The date the standard-series (Gen5) objective rows were checked against the vCore resource limits page (#10597).</summary>
    private static readonly DateOnly CheckedGen5Objectives = new(2026, 12, 7);

    private const string Url2016 = "https://learn.microsoft.com/en-us/previous-versions/sql/sql-server/editions-and-components-of-sql-server-2016";
    private const string Url2017 = "https://learn.microsoft.com/en-us/sql/sql-server/editions-and-components-of-sql-server-2017";
    private const string Url2019 = "https://learn.microsoft.com/en-us/sql/sql-server/editions-and-components-of-sql-server-2019";
    private const string Url2022 = "https://learn.microsoft.com/en-us/sql/sql-server/editions-and-components-of-sql-server-2022";
    private const string Url2025 = "https://learn.microsoft.com/en-us/sql/sql-server/editions-and-components-of-sql-server-2025";
    private const string UrlCompute = "https://learn.microsoft.com/en-us/sql/sql-server/compute-capacity-limits-by-edition-of-sql-server";
    private const string UrlCapacity = "https://learn.microsoft.com/en-us/sql/sql-server/maximum-capacity-specifications-for-sql-server";
    private const string UrlAzureDb = "https://learn.microsoft.com/en-us/azure/azure-sql/database/resource-limits-vcore-single-databases";
    private const string UrlManagedInstance = "https://learn.microsoft.com/en-us/azure/azure-sql/managed-instance/resource-limits";

    /// <summary>The date the Managed Instance rows were checked against the resource limits page (#10566).</summary>
    private static readonly DateOnly CheckedManagedInstance = new(2026, 12, 7);

    /// <summary>The edition and service tier rows.</summary>
    public static IReadOnlyList<PlatformLimitRow> Rows { get; } = BuildRows();

    /// <summary>The engine's own caps, from the maximum capacity specifications page.</summary>
    public static IReadOnlyList<EngineCapRow> EngineCaps { get; } =
    [
        new("data file size", 16 * MbPerTb, "MB", UrlCapacity, Checked),
        new("log file size", 2 * MbPerTb, "MB", UrlCapacity, Checked),
        new("databases per instance", 32_767, "databases", UrlCapacity, Checked),
    ];

    /// <summary>The engine cap with this name, or null.</summary>
    public static EngineCapRow? EngineCap(string name) =>
        EngineCaps.FirstOrDefault(c => string.Equals(c.Name, name, StringComparison.Ordinal));

    /// <summary>
    /// The row for a server, or null when the table has none for it.
    /// <para>SQL Server: <paramref name="engineEdition"/> decides the family where it can (4 is Express, 3 the Enterprise family, 2 the
    /// Standard family), and the edition text splits the rest. Text with "Standard" is Standard (SQL Server 2025's Standard Developer
    /// included). In the Enterprise family, core-based licensing, Developer and Evaluation take the Enterprise row (the edition pages say
    /// Developer and Evaluation include all of Enterprise edition's functionality), and any other Enterprise text is Server + CAL
    /// licensing, which the compute capacity page limits to 20 cores. Engine edition 2 with "Web" is Web, and any other text (Business
    /// Intelligence) has no row. With no engine edition the text alone decides.</para>
    /// <para>Azure SQL Database: the tier from the edition text, then the row for the whole service objective where the table holds one
    /// (<see cref="PlatformLimitRow.ObjectiveSizeCap"/>), else the row whose service objective prefix the objective starts with (the longest
    /// one). An objective no row's prefix fits, or no objective, has no row: another hardware's caps are never borrowed.
    /// An elastic pool or DTU objective (<see cref="NonVcoreObjectiveKind"/>) has no row, because every Azure row is a vCore single
    /// database limit.</para>
    /// <para>Azure SQL Managed Instance: the row of the tier the edition text names, whatever its hardware (#10566).</para>
    /// </summary>
    public static PlatformLimitRow? Find(
        PerfCastPlatform platform, int? majorVersion, string? edition, int? engineEdition = null, string? serviceObjective = null)
    {
        if (string.IsNullOrWhiteSpace(edition))
        {
            return null;
        }

        if (platform == PerfCastPlatform.AzureSqlDatabase && NonVcoreObjectiveKind(serviceObjective) is not null)
        {
            return null;
        }

        if (platform == PerfCastPlatform.AzureSqlManagedInstance)
        {
            // A Managed Instance row is a whole tier: no service objective picks its hardware.
            var miTier = Squash(edition);
            return Rows.FirstOrDefault(r => r.Platform == platform && Squash(r.Edition) == miTier);
        }

        if (platform != PerfCastPlatform.SqlServer)
        {
            var tier = Squash(edition);
            return Rows.Where(r => r.Platform == platform && Squash(r.Edition) == tier && MatchesObjective(r, serviceObjective))
                .MaxBy(r => r.ServiceObjectivePrefix!.Length);
        }

        if (majorVersion is null)
        {
            return null;
        }

        var family = EditionFamily(edition, engineEdition);
        return family is null
            ? null
            : Rows.FirstOrDefault(r => r.Platform == PerfCastPlatform.SqlServer
                && r.MajorVersion == majorVersion
                && r.Edition == family);
    }

    /// <summary>
    /// The row that names this one Azure SQL Database service objective (<see cref="PlatformLimitRow.ObjectiveSizeCap"/>), or null when the
    /// table holds no such row. A family row is the most its hardware allows on scale-up and is never one objective's limit, so it is not
    /// returned (#10597).
    /// </summary>
    public static PlatformLimitRow? FindObjectiveRow(string? serviceObjective) =>
        Rows.FirstOrDefault(r => r.Platform == PerfCastPlatform.AzureSqlDatabase && r.ObjectiveSizeCap && MatchesObjective(r, serviceObjective));

    /// <summary>
    /// The Azure SQL Database row for a service objective named without its tier, as a database's file rows name it (#10906): the row for
    /// the whole objective where the table holds one, else the row whose prefix the objective starts with (the longest one), as
    /// <see cref="Find"/> picks within a tier. Every row's prefix names its tier (GP_, BC_ or HS_), so no tier text is needed. An elastic
    /// pool or DTU objective, or one no row's prefix fits, has no row.
    /// </summary>
    public static PlatformLimitRow? FindAzureDatabaseObjective(string? serviceObjective)
    {
        var objective = serviceObjective?.Trim();
        if (string.IsNullOrEmpty(objective) || NonVcoreObjectiveKind(objective) is not null)
        {
            return null;
        }

        return Rows.Where(r => r.Platform == PerfCastPlatform.AzureSqlDatabase && MatchesObjective(r, objective))
            .MaxBy(r => r.ServiceObjectivePrefix!.Length);
    }

    /// <summary>True when the table holds rows for this Azure tier text, whatever the service objective.</summary>
    public static bool HasTier(PerfCastPlatform platform, string? tier) =>
        !string.IsNullOrWhiteSpace(tier) && Rows.Any(r => r.Platform == platform && Squash(r.Edition) == Squash(tier));

    /// <summary>
    /// True when <paramref name="row"/> has a service objective prefix and <paramref name="serviceObjective"/> starts with it. A row with
    /// <see cref="PlatformLimitRow.ObjectiveSizeCap"/> names one whole objective and matches only that objective, so BC_DC_4's row never
    /// matches BC_DC_40.
    /// </summary>
    public static bool MatchesObjective(PlatformLimitRow row, string? serviceObjective) =>
        row.ServiceObjectivePrefix is { } prefix
        && serviceObjective is not null
        && (row.ObjectiveSizeCap
            ? serviceObjective.Trim().Equals(prefix, StringComparison.OrdinalIgnoreCase)
            : serviceObjective.StartsWith(prefix, StringComparison.OrdinalIgnoreCase));

    /// <summary>
    /// "elastic pool" for a database in an elastic pool (its service objective is "ElasticPool"), "DTU" for a DTU objective (Basic, S0 to
    /// S12, P1 to P15), or null for any other objective.
    /// </summary>
    public static string? NonVcoreObjectiveKind(string? serviceObjective)
    {
        if (string.IsNullOrWhiteSpace(serviceObjective))
        {
            return null;
        }

        var o = serviceObjective.Trim();
        if (o.Equals("ElasticPool", StringComparison.OrdinalIgnoreCase))
        {
            return "elastic pool";
        }

        if (o.Equals("Basic", StringComparison.OrdinalIgnoreCase)
            || (o.Length > 1 && char.ToUpperInvariant(o[0]) is 'S' or 'P' && o[1..].All(char.IsAsciiDigit)))
        {
            return "DTU";
        }

        return null;
    }

    private static string? EditionFamily(string edition, int? engineEdition)
    {
        var e = edition.ToUpperInvariant();
        if (engineEdition == 4)
        {
            return "Express";
        }

        // Standard Developer is Standard's feature set, whichever engine edition it reports.
        if (e.Contains("STANDARD", StringComparison.Ordinal))
        {
            return engineEdition is null or 2 or 3 ? "Standard" : null;
        }

        switch (engineEdition)
        {
            case 3:
                return EnterpriseFamily(e);
            case 2:
                return e.Contains("WEB", StringComparison.Ordinal) ? "Web" : null;
            case not null:
                return null;
        }

        if (EnterpriseFamily(e) is { } enterprise)
        {
            return enterprise;
        }

        if (e.Contains("WEB", StringComparison.Ordinal))
        {
            return "Web";
        }

        return e.Contains("EXPRESS", StringComparison.Ordinal) ? "Express" : null;
    }

    private static string? EnterpriseFamily(string upper)
    {
        if (upper.Contains("CORE-BASED", StringComparison.Ordinal)
            || upper.Contains("DEVELOPER", StringComparison.Ordinal)
            || upper.Contains("EVALUATION", StringComparison.Ordinal))
        {
            return "Enterprise";
        }

        return upper.Contains("ENTERPRISE", StringComparison.Ordinal) ? ServerCal : null;
    }

    /// <summary>The edition name of the Enterprise rows for Server + CAL licensing.</summary>
    public const string ServerCal = "Enterprise Server + CAL";

    private static string Squash(string s) =>
        new string(s.Where(c => !char.IsWhiteSpace(c) && c != '-' && c != '_').Select(char.ToUpperInvariant).ToArray());

    private static List<PlatformLimitRow> BuildRows()
    {
        var rows = new List<PlatformLimitRow>();

        // SQL Server 2016 to 2022 share one scale limits table on each version's page. The compute capacity page covers 2017 and later.
        // For 2016 the Server + CAL limit comes from the 2016 editions page (Scale limits, footnote 1).
        foreach (var (major, year, url) in new[] { (13, 2016, Url2016), (14, 2017, Url2017), (15, 2019, Url2019), (16, 2022, Url2022) })
        {
            rows.Add(Box(major, year, "Enterprise", null, null, null, null, "Core-based licensing: operating system maximum compute and buffer pool memory", url));
            rows.Add(Box(major, year, ServerCal, 20, null, null, null, "Server + CAL licensing is limited to 20 cores per instance", major == 13 ? Url2016 : UrlCompute));
            rows.Add(Box(major, year, "Standard", 24, 4, 128 * MbPerGb, null, "The lesser of 4 sockets or 24 cores", url));
            rows.Add(Box(major, year, "Web", 16, 4, 64 * MbPerGb, null, "The lesser of 4 sockets or 16 cores", url));
            rows.Add(Box(major, year, "Express", 4, 1, 1_410, 10 * MbPerGb, "The lesser of 1 socket or 4 cores", url));
        }

        // SQL Server 2025 has no Web edition, and raises Standard and Express.
        rows.Add(Box(17, 2025, "Enterprise", null, null, null, null, "Core-based licensing: operating system maximum compute and buffer pool memory", Url2025));
        rows.Add(Box(17, 2025, ServerCal, 20, null, null, null, "Server + CAL licensing is limited to 20 cores per instance", UrlCompute));
        rows.Add(Box(17, 2025, "Standard", 32, 4, 256 * MbPerGb, null, "The lesser of 4 sockets or 32 cores", Url2025));
        rows.Add(Box(17, 2025, "Express", 4, 1, 1_410, 50 * MbPerGb, "The lesser of 1 socket or 4 cores", Url2025));

        // Azure SQL Database single databases, one row per hardware generation at its largest service objective: the most it allows on
        // scale-up. DC-series General Purpose and Business Critical objectives above 8 vCores are a preview offering (the resource limits
        // page, footnote 4). Where the page gives a smaller objective of a hardware generation less data than the generation's largest,
        // that objective has its own row, matched on the whole objective (#10597): every Business Critical DC-series objective under
        // BC_DC_32 (768 GB for BC_DC_2 to BC_DC_8, 2048 GB for BC_DC_10, 3072 GB for BC_DC_12 to BC_DC_20), GP_DC_2, GP_DC_4, GP_DC_14 and
        // GP_DC_16 under the 3 TB of the other General Purpose DC-series objectives (1024, 1536, 1024 and 1536 GB: the page's part 1 of 2 table
        // gives GP_DC_2 and GP_DC_4, and its part 2 of 2 table gives GP_DC_14 and GP_DC_16, then 3072 GB for GP_DC_18 to GP_DC_40), and every
        // General Purpose and Business Critical standard-series (Gen5) objective under 24 vCores, provisioned and serverless, under the
        // generation's 4 TB. Hyperscale keeps its family row.
        rows.Add(Azure("General Purpose", "GP_Gen5_", "standard-series (Gen5)", 128, 4 * MbPerTb));
        rows.Add(Azure("General Purpose", "GP_S_", "serverless, standard-series (Gen5)", 80, 4 * MbPerTb));
        rows.Add(Azure("General Purpose", "GP_DC_", "DC-series", 40, 3 * MbPerTb) with { GenerallyAvailableCores = 8 });
        rows.Add(Objective("General Purpose", "GP_DC_2", "DC-series", 40, 1_024 * MbPerGb) with { GenerallyAvailableCores = 8 });
        rows.Add(Objective("General Purpose", "GP_DC_4", "DC-series", 40, 1_536 * MbPerGb) with { GenerallyAvailableCores = 8 });
        rows.Add(Objective("General Purpose", "GP_DC_14", "DC-series", 40, 1_024 * MbPerGb) with { GenerallyAvailableCores = 8 });
        rows.Add(Objective("General Purpose", "GP_DC_16", "DC-series", 40, 1_536 * MbPerGb) with { GenerallyAvailableCores = 8 });
        rows.Add(Azure("Business Critical", "BC_Gen5_", "standard-series (Gen5)", 128, 4 * MbPerTb));
        rows.Add(Azure("Business Critical", "BC_DC_", "DC-series", 40, 4 * MbPerTb) with { GenerallyAvailableCores = 8 });
        foreach (var (objective, maxDataMb) in new[]
        {
            ("BC_DC_2", 768 * MbPerGb), ("BC_DC_4", 768 * MbPerGb), ("BC_DC_6", 768 * MbPerGb), ("BC_DC_8", 768 * MbPerGb),
            ("BC_DC_10", 2_048 * MbPerGb), ("BC_DC_12", 3 * MbPerTb),
            ("BC_DC_14", 3 * MbPerTb), ("BC_DC_16", 3 * MbPerTb), ("BC_DC_18", 3 * MbPerTb), ("BC_DC_20", 3 * MbPerTb),
        })
        {
            rows.Add(Objective("Business Critical", objective, "DC-series", 40, maxDataMb) with { GenerallyAvailableCores = 8 });
        }

        // Provisioned standard-series (Gen5): General Purpose and Business Critical give the same max data size to each vCore count
        // (part 1 to 3 of 3 of each tier's table). GP_Gen5_24 to GP_Gen5_128 and BC_Gen5_24 to BC_Gen5_128 allow the 4 TB of the family row.
        foreach (var (vcores, maxDataMb) in new[]
        {
            (2, 1_024 * MbPerGb), (4, 1_024 * MbPerGb), (6, 1_536 * MbPerGb), (8, 2_048 * MbPerGb), (10, 2_048 * MbPerGb),
            (12, 3 * MbPerTb), (14, 3 * MbPerTb), (16, 3 * MbPerTb), (18, 3 * MbPerTb), (20, 3 * MbPerTb),
        })
        {
            rows.Add(Objective("General Purpose", $"GP_Gen5_{vcores}", "standard-series (Gen5)", 128, maxDataMb) with { CheckedOn = CheckedGen5Objectives });
            rows.Add(Objective("Business Critical", $"BC_Gen5_{vcores}", "standard-series (Gen5)", 128, maxDataMb) with { CheckedOn = CheckedGen5Objectives });
        }

        // Serverless standard-series (Gen5), part 1 to 3 of 3 of its table. GP_S_Gen5_24 to GP_S_Gen5_80 allow the 4 TB of the family row.
        foreach (var (vcores, maxDataMb) in new[]
        {
            (1, 512 * MbPerGb), (2, 1_024 * MbPerGb), (4, 1_024 * MbPerGb), (6, 1_024 * MbPerGb), (8, 2_048 * MbPerGb), (10, 2_048 * MbPerGb),
            (12, 3 * MbPerTb), (14, 3 * MbPerTb), (16, 3 * MbPerTb), (18, 3 * MbPerTb), (20, 3 * MbPerTb),
        })
        {
            rows.Add(Objective("General Purpose", $"GP_S_Gen5_{vcores}", "serverless, standard-series (Gen5)", 80, maxDataMb) with { CheckedOn = CheckedGen5Objectives });
        }

        rows.Add(Azure("Hyperscale", "HS_Gen5_", "standard-series (Gen5)", 80, 128 * MbPerTb));
        rows.Add(Azure("Hyperscale", "HS_S_", "serverless, standard-series (Gen5)", 80, 128 * MbPerTb));
        rows.Add(Azure("Hyperscale", "HS_PRMS_", "premium-series", 192, 128 * MbPerTb));
        rows.Add(Azure("Hyperscale", "HS_MOPRMS_", "premium-series memory optimized", 80, 128 * MbPerTb));
        rows.Add(Azure("Hyperscale", "HS_DC_", "DC-series", 40, 128 * MbPerTb));

        // Azure SQL Managed Instance (#10566), one row per service tier at the most it allows on scale-up: the largest vCores of the
        // Number of vCores table on any hardware, and the largest of the Maximum instance storage size (reserved) table, at those vCores.
        // General Purpose: 80 vCores on every hardware, 16 TB above 8 vCores. Next-gen General Purpose: 128 vCores on premium-series,
        // 32 TB from 32 vCores. Business Critical: 128 vCores on premium-series, 16 TB at 64 vCores and above on premium-series (in the
        // regions that offer it, 5.5 TB in the others) and memory optimized premium-series. User databases: 100 for General Purpose and
        // Business Critical, 500 for Next-gen General Purpose (Service tier characteristics comparison, Max number of databases per
        // instance). A Managed Instance's per-database size is up to the instance's available storage, so no row has a database size cap.
        // tempdb uses local SSD storage in General Purpose and shares it with the data and log files in Business Critical (Data and log
        // storage), so only the Business Critical row counts tempdb in the instance storage. sys.server_resource_stats.sku reports General
        // Purpose for a Next-gen General Purpose instance too (#10891): Next-gen is an option of the General Purpose tier set through the
        // portal, PowerShell (-IsGeneralPurposeV2) or the CLI (--gpv2), and no collected value names it, so the Next-gen row is the upper
        // cap a General Purpose instance is also judged against (SqlLimitsEngine), not a row its sku finds.
        rows.Add(ManagedInstance("General Purpose", 80, 16 * MbPerTb, 100,
            "Up to 80 vCores and 16 TB of instance storage, 100 user databases"));
        rows.Add(ManagedInstance("Next-gen General Purpose", 128, 32 * MbPerTb, 500,
            "Up to 128 vCores (premium-series) and 32 TB of instance storage, 500 user databases"));
        rows.Add(ManagedInstance("Business Critical", 128, 16 * MbPerTb, 100,
            "Up to 128 vCores (premium-series) and 16 TB of instance storage (5.5 TB in regions without 16 TB), 100 user databases")
            with { TempdbInInstanceStorage = true, LowerRegionInstanceStorageMb = 5.5 * MbPerTb });

        return rows;
    }

    private static PlatformLimitRow ManagedInstance(string tier, int vcores, double storageMb, int userDatabases, string note) =>
        new(PerfCastPlatform.AzureSqlManagedInstance, null, tier, null, $"Azure SQL Managed Instance {tier}", vcores, null, null, null,
            note, UrlManagedInstance, CheckedManagedInstance, MaxUserDatabases: userDatabases, MaxInstanceStorageMb: storageMb);

    private static PlatformLimitRow Box(
        int major, int year, string edition, int? cores, int? sockets, double? memoryMb, double? databaseMb, string? note, string url) =>
        new(PerfCastPlatform.SqlServer, major, edition, null, $"SQL Server {year} {edition}", cores, sockets, memoryMb, databaseMb, note, url, Checked);

    private static PlatformLimitRow Azure(string tier, string prefix, string hardware, int vcores, double maxDataMb) =>
        new(PerfCastPlatform.AzureSqlDatabase, null, tier, prefix, $"Azure SQL Database {tier} {hardware}", vcores, null, null, maxDataMb,
            $"Service objectives {prefix}*", UrlAzureDb, Checked);

    /// <summary>An Azure SQL Database row for one whole service objective, whose size cap is that objective's own max data size.</summary>
    private static PlatformLimitRow Objective(string tier, string objective, string hardware, int vcores, double maxDataMb) =>
        Azure(tier, objective, hardware, vcores, maxDataMb) with { ObjectiveSizeCap = true, Note = $"Service objective {objective}" };
}
