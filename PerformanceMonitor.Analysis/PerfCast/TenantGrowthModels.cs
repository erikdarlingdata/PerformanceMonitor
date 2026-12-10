/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Analysis.PerfCast;

/// <summary>One UTC hour of the CPU tied to one database (#10528), from the query stats hourly rollup
/// (<c>query_stats_io_hourly</c>, the rows <c>get_cpu_by_database</c> reads): the worker time of the hour's statements that carry the
/// database, in milliseconds. <paramref name="CpuMs"/> is null where the hour was not collected, never 0 for a missing hour. An
/// hour the reader leaves out reads the same as a null.</summary>
public sealed record TenantDatabaseCpuHour(DateTime HourUtc, double? CpuMs);

/// <summary>One database on the server (#10528). <paramref name="CpuHours"/> are its hourly CPU (<see cref="TenantDatabaseCpuHour"/>).
/// <paramref name="SizeBytesNow"/> is its used size now and <paramref name="GrowthBytesPerDay"/> its growth per day, both from
/// <c>database_size_stats</c>, each null where not measured. <paramref name="IsSystemDatabase"/> marks master, model, msdb and
/// tempdb (database_id 4 or under): its CPU counts toward the CPU tied to databases, but it is never a tenant.</summary>
public sealed record TenantDatabaseInput(
    string DatabaseName,
    bool IsSystemDatabase,
    IReadOnlyList<TenantDatabaseCpuHour> CpuHours,
    long? SizeBytesNow,
    double? GrowthBytesPerDay,
    bool SizeIncludesLog = true)
{
    /// <summary>#10539: for the schema unit, the database the schema lives in. <see cref="DatabaseName"/> is then the unit's name,
    /// <c>database.schema</c>, and <see cref="SchemaName"/> the schema alone. Both null for the database unit.</summary>
    public string? HostDatabaseName { get; init; }

    /// <summary>#10539: for the schema unit, the schema's own name.</summary>
    public string? SchemaName { get; init; }
}

/// <summary>What the tenant unit is (#10539): a database (#10528) or a schema inside a database. Every number rule is the same for
/// both. The schema unit adds the placement floor before the line check, and its added storage grows its host database's files.</summary>
public enum TenantUnitKind
{
    /// <summary>A database, the #10528 unit.</summary>
    Database,

    /// <summary>A schema inside a database, its CPU the module CPU procedure stats place in the module's schema.</summary>
    Schema,

    /// <summary>A Resource Governor workload group, its CPU the group's own CPU counter. Workload groups hold no storage, so the unit
    /// leaves storage unchanged and its result's storage is null.</summary>
    WorkloadGroup,
}

/// <summary>
/// The schema unit's placement (#10539), over the counted hours that also have statement CPU. <paramref name="PlacedSharePercent"/> is
/// the CPU tied to schemas over server CPU, <paramref name="PlacedOfStatementPercent"/> the CPU tied to schemas over all statement
/// CPU, and <paramref name="UnplacedStatementPercent"/> 100 less that, floored at 0: statement CPU outside any module procedure stats
/// count. <paramref name="Passed"/> is the placement floor, <see cref="TenantGrowthEngine.SchemaPlacedFloorPercent"/>.
/// <paramref name="LargestUnitName"/> is the schema with the most CPU tied to it over those hours, and
/// <paramref name="LargestUnitSharePercent"/> its share of the CPU tied to schemas, so a shared-code dbo shows.
/// </summary>
public sealed record TenantPlacedShare(
    double? PlacedSharePercent,
    double? PlacedOfStatementPercent,
    double? UnplacedStatementPercent,
    int CountedHours,
    bool Passed,
    string? LargestUnitName,
    double? LargestUnitSharePercent,
    string Sentence);

/// <summary>What the size read found for one server (#10528), so a request with no tenant database says why: <paramref name="FilesRead"/>
/// is every file the size read holds, of any type, and <paramref name="DatabasesLeftOut"/> names the databases other than the system and
/// vendor-controlled databases with no size: every file the storage projection left out (no recent sample, no used size, not in the latest collection)
/// and no data file with an allocated size in a recent row. <paramref name="VendorDatabasesRead"/> names the vendor-controlled databases
/// (rdsadmin, gcloud_cloudsqladmin) the size read holds a file of (#11071), so a no-tenant reason names them, not a collector that has not
/// run. Null reads as none. <paramref name="UnnamedFilesRead"/> counts the files among <paramref name="FilesRead"/> with a blank database
/// name, so a no-tenant reason does not read them as system database files (#11071).</summary>
public sealed record TenantSizeInventory(int FilesRead, IReadOnlyList<string> DatabasesLeftOut, IReadOnlyList<string>? VendorDatabasesRead = null, int UnnamedFilesRead = 0);

/// <summary>What the tenant unit is asked for, for one server (#10528). <paramref name="ServerCpuHours"/> and
/// <paramref name="CpuCounts"/> are the server's hourly CPU and CPU counts as <see cref="CpuHeadroomEngine"/> reads them (the same
/// <see cref="CpuProjectionRequest.CpuHours"/> and <see cref="CpuProjectionRequest.CpuCounts"/>), so a database's milliseconds and
/// the server's percent are both put in percent of today's CPUs, the last count before <paramref name="AsOfUtc"/>.
/// <paramref name="TenantsToAdd"/> is a whole number of 1 or more. <paramref name="TemplateDatabaseName"/>, when set, names the one
/// database every added tenant is taken to look like. <paramref name="WindowStartUtc"/> and <paramref name="WindowEndUtc"/> are the
/// window the database CPU was read over (#10893): a database's CPU in a partial first or last hour covers only the part of the hour
/// inside the window, so it is put in percent of that part, as the server's mean percent is of its sampled minutes. A null edge takes
/// that side of every hour as whole.</summary>
public sealed record TenantGrowthRequest(
    IReadOnlyList<TenantDatabaseInput> Databases,
    IReadOnlyList<CpuHourSample> ServerCpuHours,
    IReadOnlyList<CpuCountSample> CpuCounts,
    DateTime AsOfUtc,
    int TenantsToAdd,
    string? TemplateDatabaseName = null,
    TenantSizeInventory? SizeInventory = null,
    DateTime? WindowStartUtc = null,
    DateTime? WindowEndUtc = null)
{
    /// <summary>#10539: the unit <see cref="Databases"/> hold. The database unit is the default.</summary>
    public TenantUnitKind Unit { get; init; } = TenantUnitKind.Database;

    /// <summary>#10539: names or LIKE patterns (<c>%</c> and <c>_</c>, case-insensitive). When set, only a unit matching one is a
    /// tenant or a template. A unit left out still counts toward the CPU tied to units.</summary>
    public IReadOnlyList<string>? Include { get; init; }

    /// <summary>#10539: names or LIKE patterns. A unit matching one is never a tenant or a template, and still counts toward the CPU
    /// tied to units.</summary>
    public IReadOnlyList<string>? Exclude { get; init; }

    /// <summary>#10539, the schema unit: the server's statement CPU per hour over every database (the #10528 CPU tied to databases),
    /// the placement floor's denominator. Null for the database unit.</summary>
    public IReadOnlyList<TenantDatabaseCpuHour>? StatementCpuHours { get; init; }

    /// <summary>#10539, the schema unit: the database tenant schemas are limited to and that hosts their storage
    /// (<c>database_name</c>), or null.</summary>
    public string? HostDatabaseName { get; init; }

    /// <summary>#10967, the schema unit: the databases the reads saw index or procedure_stats rows for, including those whose index rows
    /// are too old to give any schema a size and those whose procedure rows count no CPU, so <see cref="HostDatabaseName"/> naming one is a collected database with no tenant schema, not one that is
    /// not collected. Null or empty when only <see cref="Databases"/> names them.</summary>
    public IReadOnlyList<string>? ObservedHostDatabaseNames { get; init; }

    /// <summary>#10967, the schema unit: the newest index_object_stats run the read found at or before as_of, or null when it found
    /// none, so a server with no tenant schema is not told its index collector may not have run when the read found a run.</summary>
    public DateTime? NewestIndexRunUtc { get; init; }

    /// <summary>#10975, the workload group unit: the resource_governor_stats runs logged in the window, any status. Above 0 with no
    /// group read, the collector ran but no group row for the window is stored. 0 for the other units.</summary>
    public long CollectorRunsInWindow { get; init; }

    /// <summary>#11073, the workload group unit: the server's <c>SERVERPROPERTY('EngineEdition')</c> from the newest server properties row
    /// at or before as_of (2 Standard and Web, 3 Enterprise and Developer, 4 Express, 8 Managed Instance), null when the store has none.
    /// It picks the empty group note's edition sentence.</summary>
    public int? EngineEdition { get; init; }

    /// <summary>#11073, the workload group unit: the SQL Server major version from the same row (17 is SQL Server 2025), null when unknown.</summary>
    public int? SqlMajorVersion { get; init; }

    /// <summary>#11073, the workload group unit: the edition read failed or passed its deadline, so <see cref="EngineEdition"/> is null
    /// without saying the store holds no edition row, and the edition sentence says the edition could not be read.</summary>
    public bool EditionReadFailed { get; init; }
}

/// <summary>A database the tenant unit takes as a tenant (#10528): its mean CPU over the counted hours it was collected in, in percent
/// of today's CPUs, and how many hours that is.</summary>
public sealed record TenantProfile(string DatabaseName, double MeanCpuPercent, int CountedHours);

/// <summary>The share of server CPU tied to databases (#10528) on the hours both measured: the server's CPU hour counted (the CPU
/// engine's 30 sampled minutes, finite) and at least one database's CPU collected. <paramref name="SharePercent"/> is null with no
/// such hour. The hours left out are counted by reason: <paramref name="ServerCpuNotCountedHours"/> had database CPU but no counted
/// server hour, and <paramref name="DatabaseCpuNotCollectedHours"/> had a counted server hour but no database's CPU.</summary>
public sealed record TenantAttributedShare(
    double? SharePercent,
    int CountedHours,
    int ServerCpuNotCountedHours,
    int DatabaseCpuNotCollectedHours,
    string Sentence)
{
    /// <summary>#11158: for the workload group unit, the CPU of the groups that can be tenants under the call's include and exclude lists
    /// (default only when tenant_include names it exactly), in percent of server CPU over the same counted hours. Null for the other
    /// units, with no counted hour, with server CPU 0, or when it is not finite.</summary>
    public double? UserGroupsSharePercent { get; init; }
}

/// <summary>The per-server tenant check (#10528), fixed before any data is read: the server's hourly mean CPU fitted against the CPU
/// tied to databases on the quieter 80% of hours, judged on the busiest 20%, passing at most
/// <see cref="CpuHeadroomEngine.BusyErrorRatioLimit"/> times the in-sample error. It is the queries multiplier check's line with the
/// attributed CPU as the load. With <paramref name="Passed"/> false the tenant unit is not offered for CPU.</summary>
public sealed record TenantCpuCheck(
    bool Passed,
    int Hours,
    double Slope,
    double Intercept,
    double InSampleError,
    double BusyHourError,
    string Sentence);

/// <summary>
/// The CPU growth adding the tenants makes (#10528), in the form <see cref="CpuHeadroomEngine"/> takes it.
/// <paramref name="AttributedMeanPercent"/> is the mean CPU tied to databases over the counted hours, in percent of today's CPUs.
/// <paramref name="Multiplier"/> is (that mean plus the tenants times the tenant's mean) over that mean, and
/// <paramref name="UpperMultiplier"/> the same with the busiest tenth's tenant. <paramref name="LoadHours"/> are the counted hours'
/// CPU tied to databases, in percent of today's CPUs, carried in <see cref="LoadHourSample.BatchRequestsPerSecond"/>: the wiring
/// passes them as <see cref="CpuProjectionRequest.LoadHours"/> and a multiplier as <see cref="CpuProjectionRequest.QueriesMultiplier"/>,
/// so the CPU engine fits the checked line and moves each projected hour's mean by the line's slope times the multiplier less 1 times
/// the hour-of-the-week median of the CPU tied to databases, and its 95th percentile by that percentile's own slope. The part of
/// server CPU not tied to a database moves with it along the line.
/// </summary>
public sealed record TenantCpuGrowth(
    double AttributedMeanPercent,
    double Multiplier,
    double UpperMultiplier,
    IReadOnlyList<LoadHourSample> LoadHours,
    string Sentence);

/// <summary>
/// The storage growth adding the tenants makes (#10528), for the storage section. The tenant for storage is the median database by
/// size now among the databases with a size, and the upper edge the database at the 90th percentile; growth per day takes the
/// median and 90th percentile databases by growth among those with a growth. With a template, the template alone, for both.
/// <paramref name="AddedSizeBytes"/> and <paramref name="AddedGrowthBytesPerDay"/> are the tenants times the tenant's, and the
/// Upper fields the tenants times the upper edge's. A negative growth counts as 0, since a new tenant like a shrinking database adds
/// none. A field is null when no database (or the template) has that measure. <paramref name="DatabasesWithoutSize"/> and
/// <paramref name="DatabasesWithoutGrowth"/> name the databases left out: the tenant databases without that measure, or with a
/// template, the template alone when it lacks it.
/// </summary>
public sealed record TenantStorageGrowth(
    long? AddedSizeBytes,
    long? UpperAddedSizeBytes,
    double? AddedGrowthBytesPerDay,
    double? UpperAddedGrowthBytesPerDay,
    IReadOnlyList<string> DatabasesWithoutSize,
    IReadOnlyList<string> DatabasesWithoutGrowth,
    string Sentence)
{
    /// <summary>False when the database the added size is taken from has no log file in the size read, so the size is its data files'
    /// alone.</summary>
    public bool SizeIncludesLog { get; init; } = true;

    /// <summary>The same for the band's upper edge.</summary>
    public bool UpperSizeIncludesLog { get; init; } = true;

    /// <summary>#10539, the schema unit: the database whose data files take the added schemas' size and growth, or null for the
    /// database unit. It is the template's database, else <c>database_name</c>, else the database of the median schema by size.</summary>
    public string? HostDatabase { get; init; }

    /// <summary>#11040: how many tenants are added, the request's tenants_to_add.</summary>
    public int TenantsAdded { get; init; }

    /// <summary>#10539, the schema unit: how many databases hold tenant schemas. Over 1 with no template and no
    /// <c>database_name</c>, the host database took schemas that live in other databases too.</summary>
    public int TenantDatabases { get; init; }
}

/// <summary>
/// The tenant unit for one server (#10528). <paramref name="RefusalReason"/> is set, and every other field null, when the request
/// is refused: tenants under 1, no tenant database, or a template that matches no tenant database (the reason names up to
/// <see cref="TenantGrowthEngine.SentenceNamesShown"/> of the tenant databases, or says the template's database has no statement CPU
/// and no file size in the window), the last with <see cref="TemplateMismatch"/> true. <paramref name="Tenant"/> is the median database by mean CPU (or the template) and <paramref name="UpperTenant"/> the
/// busiest tenth's, both null when no tenant database has a counted CPU hour. <paramref name="Cpu"/> is null, with
/// <paramref name="CpuNotOfferedReason"/> saying why, when the tenant unit is not offered for CPU. Storage is offered either way.
/// </summary>
public sealed record TenantGrowthResult(
    string? RefusalReason,
    TenantProfile? Tenant,
    TenantProfile? UpperTenant,
    TenantAttributedShare? Share,
    TenantCpuCheck? Check,
    TenantCpuGrowth? Cpu,
    string? CpuNotOfferedReason,
    TenantStorageGrowth? Storage)
{
    /// <summary>True when the refusal is a template that matches no tenant database: the request is wrong, not the server's data.</summary>
    public bool TemplateMismatch { get; init; }

    /// <summary>#10539: true when the refusal is the request's include or exclude list: an include that matches no unit, or a
    /// template the lists leave out.</summary>
    public bool ListMismatch { get; init; }

    /// <summary>#10539: with <see cref="ListMismatch"/>, the list that left out the template or every unit: <c>tenant_include</c> or
    /// <c>tenant_exclude</c>.</summary>
    public string? ListMismatchParameter { get; init; }

    /// <summary>#10539, the schema unit: the placement floor, null for the database unit or with no counted hour.</summary>
    public TenantPlacedShare? Placed { get; init; }
}
