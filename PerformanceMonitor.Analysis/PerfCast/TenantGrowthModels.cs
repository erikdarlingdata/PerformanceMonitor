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
    bool SizeIncludesLog = true);

/// <summary>What the size read found for one server (#10528), so a request with no tenant database says why: <paramref name="FilesRead"/>
/// is every file the size read holds, of any type, and <paramref name="DatabasesLeftOut"/> names the databases other than the system
/// databases with no size: every file the storage projection left out (no recent sample, no used size, not in the latest collection)
/// and no data file with an allocated size in a recent row.</summary>
public sealed record TenantSizeInventory(int FilesRead, IReadOnlyList<string> DatabasesLeftOut);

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
    DateTime? WindowEndUtc = null);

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
    string Sentence);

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
}
