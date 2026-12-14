/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Analysis.PerfCast;

/// <summary>
/// The PerfCast tenant unit (#10528, part of #10523): "add 15 databases like the ones I have". Pure: per-database CPU, size and
/// growth and the server's hourly CPU in, the tenant, the attributed share, the per-server check and the growth out, with no store
/// access.
/// <list type="bullet">
/// <item>A new tenant is a typical database by each measure: for CPU the median tenant database by its mean CPU over the counted
/// hours, and the band's upper edge the database at the 90th percentile (the busiest tenth), each by nearest rank. Storage takes its
/// own median and 90th percentile databases by size now and by growth per day. A template names one database instead, for every measure.</item>
/// <item>Only part of server CPU is tied to a database. The share is stated on the hours both measured, and the CPU not tied to a
/// database moves with the checked line: the CPU engine moves server CPU along the line fitted against the CPU tied to databases.</item>
/// <item>The per-server check is the queries multiplier check's line (<c>CpuHeadroomEngine.FitQuieterJudgeBusiest</c>) with
/// the CPU tied to databases as the load. On a failing server the tenant unit is not offered for CPU. Storage still uses it.</item>
/// </list>
/// </summary>
public static class TenantGrowthEngine
{
    /// <summary>The most tenants a request may add.</summary>
    public const int MaxTenantsToAdd = 10_000;

    /// <summary>The tenant is the database at this fraction by nearest rank (the median).</summary>
    public const double TenantFraction = 0.5;

    /// <summary>The band's upper edge is the database at this fraction by nearest rank (the busiest tenth).</summary>
    public const double UpperFraction = 0.9;

    private const double MsPerHour = 3_600_000.0;

    private const double BytesPerMb = 1024.0 * 1024.0;
    private const decimal BytesPerMbDecimal = 1024m * 1024m;

    /// <summary>The tenant unit for the server in <paramref name="request"/>.</summary>
    public static TenantGrowthResult Project(TenantGrowthRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        int tenants = request.TenantsToAdd;
        if (tenants < 1 || tenants > MaxTenantsToAdd)
        {
            return RefusedResult(string.Create(CultureInfo.InvariantCulture, $"Tenants to add must be a whole number from 1 to {MaxTenantsToAdd}, and {tenants} is not."));
        }

        var w = WordsFor(request.Unit);
        /* #10942: database_name names one collected database, matched exactly first. With no exact match, the one collected name equal
           without case stands for it. On a case-sensitive instance two collected names can differ only in case: with neither exact,
           database_name names no one database and is refused naming them. */
        if (request.Unit == TenantUnitKind.Schema && !string.IsNullOrEmpty(request.HostDatabaseName))
        {
            // #10967: a database whose index rows are all too old for a size, or whose procedure rows count no CPU, has no unit, and is still collected.
            var observed = ObservedHosts(request);
            var collected = observed
                .Where(n => string.Equals(n, request.HostDatabaseName, StringComparison.OrdinalIgnoreCase))
                .Distinct(StringComparer.Ordinal)
                .OrderBy(n => n, StringComparer.Ordinal)
                .ToList();
            /* #11019: a system database's own name (master, model, msdb, tempdb in lower case) names that system database, so it is never
               rebound to a user database equal to it only without case, nor refused over such twins. It goes on to the system-database
               reason under its own name, and a user database Master stays reachable as Master. */
            // #11071: a vendor-controlled database's own name goes on to its reason the same way.
            if (!collected.Contains(request.HostDatabaseName, StringComparer.Ordinal) && !SystemDatabase.IsName(request.HostDatabaseName)
                && !VendorControlledDatabase.IsName(request.HostDatabaseName))
            {
                if (collected.Count > 1)
                {
                    return RefusedResult(string.Create(
                        CultureInfo.InvariantCulture,
                        $"database_name {request.HostDatabaseName} matches {collected.Count} databases on this server only without case ({string.Join(", ", collected)}), and none exactly, so it names no one database. Name one as collected.")) with { ListMismatch = true, ListMismatchParameter = DatabaseNameParameter };
                }

                if (collected.Count == 1)
                {
                    request = request with { HostDatabaseName = collected[0] };
                }
                else if (observed.Count > 0 && !SystemDatabase.Names.Contains(request.HostDatabaseName, StringComparer.OrdinalIgnoreCase))
                {
                    /* #10942: a database_name no read row carries is named as not collected, not as a database without tenant schemas.
                       #10998: a system database name no read row carries in any case is the exception. It has no tenant schema whether or
                       not a row carries it, so it goes on to the system-database reason. A name that is not a system database's own
                       lower-case name and equals a collected database without case is matched above first, so a user database named like
                       a system database keeps its own match, and two such names keep the refusal. */
                    return RefusedResult(string.Create(
                        CultureInfo.InvariantCulture,
                        $"database_name {request.HostDatabaseName} is not a database collected on this server: no module CPU or index size in the window carries it, in any case. The collected databases are: {NamesOf(observed)}.")) with { ListMismatch = true, ListMismatchParameter = DatabaseNameParameter };
                }
            }
        }

        var all = request.Databases
            .Where(d => !NeverTenant(d, request.Unit) && !string.IsNullOrEmpty(d.DatabaseName))
            .Where(d => request.Unit != TenantUnitKind.Schema
                || string.IsNullOrEmpty(request.HostDatabaseName)
                || string.Equals(d.HostDatabaseName, request.HostDatabaseName, StringComparison.Ordinal))
            .OrderBy(d => d.DatabaseName, StringComparer.Ordinal)
            .ToList();
        if (all.Count == 0)
        {
            return RefusedResult(request.Unit switch
            {
                TenantUnitKind.Schema => NoSchemaReason(request),
                TenantUnitKind.WorkloadGroup => NoGroupReason(request),
                _ => NoTenantReason(request),
            });
        }

        // #10539: a unit the include or exclude list leaves out still counts toward the CPU tied to units, but is never a tenant or a template.
        var include = Patterns(request.Include);
        var exclude = Patterns(request.Exclude);
        if (include.Count > 0 && !all.Any(d => include.Any(p => MatchesPattern(d.DatabaseName, p))))
        {
            return RefusedResult(string.Create(
                CultureInfo.InvariantCulture,
                $"tenant_include ({string.Join(", ", include)}) matches no tenant {w.Noun} on this server. The tenant {w.Noun}s are: {NamesOf(all.Select(d => d.DatabaseName).ToList())}.")) with { ListMismatch = true, ListMismatchParameter = IncludeParameter };
        }

        var candidates = all.Where(d => Listed(d.DatabaseName, include, exclude)).ToList();
        if (candidates.Count == 0)
        {
            // The include matches a unit (checked above), so the exclude is what leaves every unit out.
            return RefusedResult(string.Create(
                CultureInfo.InvariantCulture,
                $"tenant_include and tenant_exclude leave out every tenant {w.Noun} on this server ({NamesOf(all.Select(d => d.DatabaseName).ToList())}), so there is no tenant to add more of.")) with { ListMismatch = true, ListMismatchParameter = ExcludeParameter };
        }

        TenantDatabaseInput? template = null;
        if (!string.IsNullOrEmpty(request.TemplateDatabaseName))
        {
            /* #10962: tenant_template follows the rule database_name has (#10942). The unit named exactly wins, else the one unit equal
               without case. Two or more equal only without case name no one unit, and the template is refused naming them. The pick is
               made over every unit, so an include or exclude list does not decide which of two names the caller meant. */
            var named = FindTemplate(all, request, out var tiedOnCase);

            /* #11019: a template naming a system database by its own lower-case name (master, model, msdb, tempdb), or for the schema
               unit a database.schema template whose database is one, names that system database, which is never a tenant. With no unit
               equal to it exactly, it is refused under its own name before any case twin can stand for it: a user database Master on a
               case-sensitive instance is not master, and neither is a database the size read left out under another case. */
            if ((named is null || !IsTemplate(named, request, StringComparison.Ordinal))
                && SystemTemplateDatabase(request) is { } systemTemplate)
            {
                string templateTenants = NamesOf(candidates.Select(d => d.DatabaseName).ToList());
                return RefusedResult(request.Unit == TenantUnitKind.Schema
                    ? string.Create(
                        CultureInfo.InvariantCulture,
                        $"The template schema {request.TemplateDatabaseName} is in the system database {systemTemplate}, and no schema in master, model, msdb or tempdb is a tenant, so it cannot stand for the tenants. The tenant schemas are: {templateTenants}.")
                    : string.Create(
                        CultureInfo.InvariantCulture,
                        $"The template database {systemTemplate} is a system database, and master, model, msdb and tempdb are never tenants, so it cannot stand for the tenants. The tenant databases are: {templateTenants}.")) with { TemplateMismatch = true };
            }

            /* #11071: a template naming a vendor-controlled database (rdsadmin, gcloud_cloudsqladmin), or a schema in one, is refused the
               same way. That database is the cloud platform's own, not a system database. */
            if ((named is null || !IsTemplate(named, request, StringComparison.Ordinal))
                && VendorTemplateDatabase(request) is { } vendorTemplate)
            {
                string templateTenants = NamesOf(candidates.Select(d => d.DatabaseName).ToList());
                return RefusedResult(request.Unit == TenantUnitKind.Schema
                    ? string.Create(
                        CultureInfo.InvariantCulture,
                        $"The template schema {request.TemplateDatabaseName} is in {vendorTemplate}, the cloud platform's own database, and no schema in it is a tenant, so it cannot stand for the tenants. The tenant schemas are: {templateTenants}.")
                    : string.Create(
                        CultureInfo.InvariantCulture,
                        $"The template database {vendorTemplate} is the cloud platform's own database, which is never a tenant, so it cannot stand for the tenants. The tenant databases are: {templateTenants}.")) with { TemplateMismatch = true };
            }

            /* #10983: a database the size read left out is the template exactly when its name equals the template by Ordinal. Two collected
               databases equal only without case do not tie then: the exact one is on the server and was left out, and the left-out message
               below names it. The tie refusal stays first for every other case. */
            bool leftOutExactly = request.Unit == TenantUnitKind.Database
                && request.SizeInventory?.DatabasesLeftOut.Contains(request.TemplateDatabaseName, StringComparer.Ordinal) == true;
            if (tiedOnCase.Count > 1 && !leftOutExactly)
            {
                return RefusedResult(string.Create(
                    CultureInfo.InvariantCulture,
                    $"tenant_template {request.TemplateDatabaseName} matches {tiedOnCase.Count} {w.Noun}s on this server only without case ({string.Join(", ", tiedOnCase)}), and none exactly, so it names no one {w.Noun}. Name one as collected.")) with { ListMismatch = true, ListMismatchParameter = TemplateParameter };
            }

            /* #10983: the exact rule above reads only the units left after the host filter. When no unit there is the template exactly,
               a unit equal to it without case must not stand for it if the exact name is on the server outside that set. A database the
               size read left out is the template exactly, so the case twin is dropped and the left-out message below names it. A schema
               template that names a schema in another database is refused: the caller named database X in the template and Y in database_name. */
            if (named is null || !IsTemplate(named, request, StringComparison.Ordinal))
            {
                if (request.Unit != TenantUnitKind.Schema)
                {
                    if (named is not null && request.SizeInventory?.DatabasesLeftOut.Contains(request.TemplateDatabaseName, StringComparer.Ordinal) == true)
                    {
                        named = null;
                    }
                }
                else if (!string.IsNullOrEmpty(request.HostDatabaseName))
                {
                    var otherHosts = request.Databases
                        .Where(d => !NeverTenant(d, request.Unit) && !string.IsNullOrEmpty(d.DatabaseName)
                            && string.Equals(d.DatabaseName, request.TemplateDatabaseName, StringComparison.Ordinal)
                            && !string.Equals(d.HostDatabaseName, request.HostDatabaseName, StringComparison.Ordinal))
                        .Select(d => d.HostDatabaseName ?? string.Empty)
                        .Distinct(StringComparer.Ordinal)
                        .OrderBy(n => n, StringComparer.Ordinal)
                        .ToList();
                    if (otherHosts.Count > 0)
                    {
                        return RefusedResult(string.Create(
                            CultureInfo.InvariantCulture,
                            $"The template schema {request.TemplateDatabaseName} names a schema in database {string.Join(", ", otherHosts)}, while database_name is {request.HostDatabaseName}. A template schema is database.schema, or the schema alone with database_name, and it must be in the database database_name names.")) with { TemplateMismatch = true };
                    }
                }
            }

            template = named is not null && candidates.Contains(named) ? named : null;
            var listedOut = template is null ? named : null;
            if (listedOut is not null)
            {
                bool byInclude = include.Count > 0 && !include.Any(p => MatchesPattern(listedOut.DatabaseName, p));
                string why = byInclude
                    ? string.Create(CultureInfo.InvariantCulture, $"it matches no tenant_include entry ({string.Join(", ", include)})")
                    : string.Create(CultureInfo.InvariantCulture, $"tenant_exclude entry {exclude.First(p => MatchesPattern(listedOut.DatabaseName, p))} matches it");
                return RefusedResult(string.Create(
                    CultureInfo.InvariantCulture,
                    $"The template {w.Noun} {listedOut.DatabaseName} is left out of the tenants: {why}. A template must be a tenant {w.Noun}.")) with { ListMismatch = true, ListMismatchParameter = byInclude ? IncludeParameter : ExcludeParameter };
            }

            if (template is null && request.Unit == TenantUnitKind.Schema)
            {
                return RefusedResult(string.Create(
                    CultureInfo.InvariantCulture,
                    $"The template schema {request.TemplateDatabaseName} matches no tenant schema on this server. A template schema is database.schema, or the schema alone with database_name. The tenant schemas are: {NamesOf(candidates.Select(d => d.DatabaseName).ToList())}.")) with { TemplateMismatch = true };
            }

            if (template is null && request.Unit == TenantUnitKind.WorkloadGroup)
            {
                return RefusedResult(string.Create(
                    CultureInfo.InvariantCulture,
                    $"The template workload group {request.TemplateDatabaseName} matches no tenant workload group on this server. internal is never a tenant, and default is one only when the tenant include list names default exactly. The tenant workload groups are: {NamesOf(candidates.Select(d => d.DatabaseName).ToList())}.")) with { TemplateMismatch = true };
            }

            if (template is null)
            {
                // A database whose every file the size read left out, with no statement CPU, is on the server but cannot stand for the tenants.
                // #10983: the left-out name equal exactly, else the one equal without case. Two or more equal only without case name no
                // one database, and the template is named as typed.
                var leftOutNames = request.SizeInventory?.DatabasesLeftOut ?? [];
                var leftOutNoCase = leftOutNames.Where(n => string.Equals(n, request.TemplateDatabaseName, StringComparison.OrdinalIgnoreCase)).ToList();
                var leftOut = leftOutNoCase.Contains(request.TemplateDatabaseName, StringComparer.Ordinal)
                    ? request.TemplateDatabaseName
                    : leftOutNoCase.Count == 1 ? leftOutNoCase[0]
                    : leftOutNoCase.Count > 1 ? request.TemplateDatabaseName
                    : null;
                string names = NamesOf(candidates.Select(d => d.DatabaseName).ToList());
                bool leftOutTied = leftOutNoCase.Count > 1 && !leftOutNoCase.Contains(request.TemplateDatabaseName, StringComparer.Ordinal);
                if (leftOutTied)
                {
                    // No database has the spelling typed, so the sentence names every spelling that matches it without case.
                    string spellings = string.Join(", ", leftOutNoCase.Take(leftOutNoCase.Count - 1)) + " and " + leftOutNoCase[^1];
                    return RefusedResult(string.Create(
                        CultureInfo.InvariantCulture,
                        $"The template database {request.TemplateDatabaseName} matches {spellings} on this server without case, and none exactly. All {leftOutNoCase.Count} have no statement CPU and no file size in the window (every file of each was left out of the size read: no recent sample, no used or allocated size, or not in its database's latest size collection), so none can stand for the tenants. The tenant databases are: {names}.")) with { TemplateMismatch = true };
                }

                return RefusedResult(leftOut is not null
                    ? string.Create(
                        CultureInfo.InvariantCulture,
                        $"The template database {leftOut} is on this server, but it has no statement CPU and no file size in the window (every file of it was left out of the size read: no recent sample, no used or allocated size, or not in its database's latest size collection), so it cannot stand for the tenants. The tenant databases are: {names}.")
                    : string.Create(
                        CultureInfo.InvariantCulture,
                        $"The template database {request.TemplateDatabaseName} matches no tenant database on this server. The tenant databases are: {names}.")) with { TemplateMismatch = true };
            }
        }

        // #10539: workload groups hold no storage, so the group unit leaves storage unchanged.
        TenantStorageGrowth? storage = request.Unit == TenantUnitKind.WorkloadGroup ? null : StorageGrowth(candidates, template, tenants, w, request);

        // CPU counts as the CPU engine reads them: positive counts, UTC, oldest first. Today's count is the count at the as-of time.
        var counts = request.CpuCounts
            .Where(c => c.CpuCount > 0)
            .Select(c => c with { SampleTimeUtc = Utc(c.SampleTimeUtc) })
            .OrderBy(c => c.SampleTimeUtc)
            .ToList();
        int? today = counts.Count == 0 ? null : CpuHeadroomEngine.CpuCountForHour(counts, Utc(request.AsOfUtc).AddHours(-1));
        if (today is not int todayCount)
        {
            string noCount = $"The tenant unit is not offered for CPU: no CPU count was collected in this window, so the CPU tied to {w.Tied} cannot be put in percent of the server's CPUs.";
            return new TenantGrowthResult(null, null, null, null, null, null, noCount, storage);
        }

        // The server's counted hours, as the CPU engine counts and scales them: cores used, in percent of today's CPUs.
        var serverByHour = request.ServerCpuHours
            .Where(h => h.SampledMinutes >= CpuHeadroomEngine.MinimumSampledMinutes && double.IsFinite(h.MeanPercent) && double.IsFinite(h.P95Percent))
            .GroupBy(h => CpuHeadroomEngine.HourOf(h.HourUtc))
            .ToDictionary(g => g.Key, g =>
            {
                double then = CpuHeadroomEngine.CpuCountForHour(counts, g.Key) ?? todayCount;
                return g.First().MeanPercent * then / todayCount;
            });

        /* Each database's collected hours, in percent of today's CPUs over the part of the hour inside the window (#10893): a partial
           first or last hour's CPU covers only that part, so it is divided by that part, as the server's mean percent is of its sampled
           minutes. An hour with no time inside the window (a row stamped at the window's end, on the hour) keeps a whole hour: the
           server's read ends before it, so it is never counted. A null, non-finite or negative value is not collected. Statement CPU
           with no database name (read as '') counts toward the CPU tied to databases and is never a tenant. */
        double CoveredMs(DateTime hour)
        {
            var next = hour.AddHours(1);
            var from = request.WindowStartUtc is DateTime s && Utc(s) > hour ? Utc(s) : hour;
            var to = request.WindowEndUtc is DateTime e && Utc(e) < next ? Utc(e) : next;
            double covered = (to - from).TotalMilliseconds;
            return covered > 0 ? covered : MsPerHour;
        }

        Dictionary<DateTime, double> PercentByHour(IReadOnlyList<TenantDatabaseCpuHour> hours) => hours
            .Where(h => h.CpuMs is double ms && double.IsFinite(ms) && ms >= 0)
            .GroupBy(h => CpuHeadroomEngine.HourOf(h.HourUtc))
            .ToDictionary(g => g.Key, g => g.First().CpuMs!.Value / (CoveredMs(g.Key) * todayCount) * 100.0);

        var byDatabase = request.Databases
            .Select(d => (Database: d, Hours: PercentByHour(d.CpuHours)))
            .ToList();
        var attributedByHour = byDatabase
            .SelectMany(d => d.Hours)
            .GroupBy(kv => kv.Key)
            .ToDictionary(g => g.Key, g => g.Sum(kv => kv.Value));

        var countedHours = attributedByHour.Keys.Where(serverByHour.ContainsKey).OrderBy(h => h).ToList();
        var counted = new HashSet<DateTime>(countedHours);
        int serverNotCounted = attributedByHour.Keys.Count(h => !serverByHour.ContainsKey(h));
        int databaseNotCollected = serverByHour.Keys.Count(h => !attributedByHour.ContainsKey(h));
        /* #11158: for workload groups the share is split into the groups that can be tenants under this call's include and exclude lists
           (default among them only when tenant_include names it exactly) and the rest: internal, default when it is not a tenant, and any
           group a list leaves out. */
        GroupSplit? split = null;
        if (request.Unit == TenantUnitKind.WorkloadGroup)
        {
            var userGroups = new HashSet<TenantDatabaseInput>(candidates, ReferenceEqualityComparer.Instance);
            var userByHour = byDatabase
                .Where(d => userGroups.Contains(d.Database))
                .SelectMany(d => d.Hours)
                .GroupBy(kv => kv.Key)
                .ToDictionary(g => g.Key, g => g.Sum(kv => kv.Value));
            bool defaultIsUser = all.Any(d => string.Equals(d.DatabaseName, DefaultGroupName, StringComparison.OrdinalIgnoreCase));
            split = new GroupSplit(userByHour, candidates.Count, all.Count - candidates.Count, defaultIsUser);
        }

        var share = AttributedShare(countedHours, attributedByHour, serverByHour, serverNotCounted, databaseNotCollected, w, split);

        /* #10539: the schema unit's placement floor, over the counted hours that also have statement CPU. Every schema counts toward the
           CPU tied to schemas, a never-tenant or listed-out one too. */
        TenantPlacedShare? placed = request.Unit == TenantUnitKind.Schema
            ? Placement(countedHours, attributedByHour, serverByHour, request.StatementCpuHours is { } st ? PercentByHour(st) : null, byDatabase.Select(d => (d.Database.DatabaseName, d.Hours)).ToList())
            : null;

        /* Each tenant database's mean over every counted hour, the hours attributedMean runs over: a counted hour where the database has
           no statement rows is 0 CPU for it, not an hour left out. A database with no CPU in any counted hour is not a CPU tenant. */
        var tenantNames = new HashSet<string>(candidates.Select(d => d.DatabaseName), StringComparer.Ordinal);
        var profiles = byDatabase
            .Where(d => tenantNames.Contains(d.Database.DatabaseName))
            .Select(d => (d.Database.DatabaseName, Values: d.Hours.Where(kv => counted.Contains(kv.Key)).Select(kv => kv.Value).ToList()))
            .Where(d => d.Values.Count > 0)
            .Select(d => new TenantProfile(d.DatabaseName, d.Values.Sum() / countedHours.Count, countedHours.Count))
            .OrderBy(p => p.MeanCpuPercent)
            .ThenBy(p => p.DatabaseName, StringComparer.Ordinal)
            .ToList();
        TenantProfile? tenant, upper;
        if (template is not null)
        {
            tenant = profiles.FirstOrDefault(p => p.DatabaseName == template.DatabaseName);
            upper = tenant;
        }
        else
        {
            tenant = profiles.Count == 0 ? null : profiles[NearestRank(profiles.Count, TenantFraction)];
            upper = profiles.Count == 0 ? null : profiles[NearestRank(profiles.Count, UpperFraction)];
        }

        var check = Check(countedHours, attributedByHour, serverByHour, w);
        string? notOffered = placed is { Passed: false }
            ? placed.Sentence
            : !check.Passed
            ? check.Sentence
            : tenant is null || upper is null
                ? template is not null
                    ? string.Create(CultureInfo.InvariantCulture, $"The tenant unit is not offered for CPU: the template {w.Noun} {template.DatabaseName} has no CPU in a counted hour.")
                    : $"The tenant unit is not offered for CPU: no tenant {w.Noun} has CPU in a counted hour."
                : null;
        TenantCpuGrowth? cpu = notOffered is null
            ? CpuGrowth(countedHours, attributedByHour, tenant!, upper!, tenants, template is not null, w)
            : null;
        if (cpu is null && notOffered is null)
        {
            notOffered = $"The tenant unit is not offered for CPU: the CPU tied to {w.Tied} is 0 over the counted hours.";
        }

        return new TenantGrowthResult(null, tenant, upper, share, check, cpu, notOffered, storage) { Placed = placed };
    }

    /// <summary>#10539: the schema unit is offered for CPU only when at least this percent of the statement CPU over the counted hours
    /// is tied to schemas. Fixed before any data was read. Below it, more than half of the work the tenants add would move only because
    /// it correlates with module CPU.</summary>
    public const double SchemaPlacedFloorPercent = 50;

    /// <summary>The most entries <see cref="TenantGrowthRequest.Include"/> or <see cref="TenantGrowthRequest.Exclude"/> may hold.</summary>
    public const int MaxListEntries = 50;

    /// <summary>The longest entry a list may hold: a 128-character database name, a dot and a 128-character schema name.</summary>
    public const int MaxListEntryLength = 257;

    private static readonly string[] NeverTenantSchemas = ["sys", "INFORMATION_SCHEMA", "guest"];

    /// <summary>The words a unit's sentences take.</summary>
    private sealed record Words(string Noun, string Tied);

    private static Words WordsFor(TenantUnitKind unit) => unit switch
    {
        TenantUnitKind.Schema => new("schema", "schemas"),
        TenantUnitKind.WorkloadGroup => new("workload group", "workload groups"),
        _ => new("database", "databases"),
    };

    /// <summary>A unit that is never a tenant: a system database, a vendor-controlled database (rdsadmin, gcloud_cloudsqladmin), and for
    /// the schema unit any schema in either, and the sys, INFORMATION_SCHEMA and guest schemas. dbo is a tenant unless the request
    /// excludes it. A workload group named like a vendor database is an ordinary group.</summary>
    public static bool NeverTenant(TenantDatabaseInput unit, TenantUnitKind kind)
    {
        ArgumentNullException.ThrowIfNull(unit);
        if (unit.IsSystemDatabase)
        {
            return true;
        }

        // #11071: the platform's own database is never a tenant, and its CPU stays in the CPU tied to databases as a system database's does.
        if (kind == TenantUnitKind.Database && VendorControlledDatabase.IsName(unit.DatabaseName))
        {
            return true;
        }

        // #11019: a host is a system database by its exact lower-case name, so a user database Master on a case-sensitive instance hosts tenants.
        return kind == TenantUnitKind.Schema
            && (SystemDatabase.IsName(unit.HostDatabaseName)
                || VendorControlledDatabase.IsName(unit.HostDatabaseName)
                || NeverTenantSchemas.Contains(unit.SchemaName ?? "", StringComparer.OrdinalIgnoreCase));
    }

    /// <summary>The include list's parameter name, as a <see cref="TenantGrowthResult.ListMismatchParameter"/>.</summary>
    public const string IncludeParameter = "tenant_include";

    /// <summary>The exclude list's parameter name, as a <see cref="TenantGrowthResult.ListMismatchParameter"/>.</summary>
    public const string ExcludeParameter = "tenant_exclude";

    /// <summary>#10942: database_name, as a <see cref="TenantGrowthResult.ListMismatchParameter"/> when it matches two collected
    /// databases only without case.</summary>
    public const string DatabaseNameParameter = "database_name";

    /// <summary>#10962: tenant_template, as a <see cref="TenantGrowthResult.ListMismatchParameter"/> when it matches two units only
    /// without case.</summary>
    public const string TemplateParameter = "tenant_template";

    /// <summary>True when the whole of <paramref name="name"/> matches the LIKE <paramref name="pattern"/>: <c>%</c> is any run of
    /// characters, <c>_</c> exactly one character, every other character itself, compared by <see cref="char.ToUpperInvariant"/>. No
    /// escape character. A greedy two-pointer match that backs up only to the last <c>%</c>, so its time is at most the product of the
    /// two lengths, with no timeout.</summary>
    public static bool MatchesPattern(string name, string pattern)
    {
        ArgumentNullException.ThrowIfNull(name);
        ArgumentNullException.ThrowIfNull(pattern);
        int n = 0, p = 0, star = -1, resume = 0;
        while (n < name.Length)
        {
            if (p < pattern.Length && pattern[p] == '%')
            {
                star = p++;
                resume = n;
            }
            else if (p < pattern.Length && (pattern[p] == '_' || char.ToUpperInvariant(pattern[p]) == char.ToUpperInvariant(name[n])))
            {
                p++;
                n++;
            }
            else if (star >= 0)
            {
                p = star + 1;
                n = ++resume;
            }
            else
            {
                return false;
            }
        }

        while (p < pattern.Length && pattern[p] == '%')
            p++;
        return p == pattern.Length;
    }

    private static List<string> Patterns(IReadOnlyList<string>? list) => list is null
        ? []
        : list.Select(p => p.Trim()).Where(p => p.Length > 0).ToList();

    private static bool Listed(string name, List<string> include, List<string> exclude) =>
        (include.Count == 0 || include.Any(p => MatchesPattern(name, p))) && !exclude.Any(p => MatchesPattern(name, p));

    /// <summary>The unit <c>tenant_template</c> names (#10962): the unit equal to it exactly, else the one equal without case. When no
    /// unit is equal exactly and two or more are equal without case, none is returned and <paramref name="tiedOnCase"/> lists their
    /// names. A schema template is <c>database.schema</c>, or the schema alone when the request names its database.</summary>
    private static TenantDatabaseInput? FindTemplate(List<TenantDatabaseInput> units, TenantGrowthRequest request, out List<string> tiedOnCase)
    {
        tiedOnCase = [];
        var exact = units.FirstOrDefault(d => IsTemplate(d, request, StringComparison.Ordinal));
        if (exact is not null)
        {
            return exact;
        }

        var equalWithoutCase = units.Where(d => IsTemplate(d, request, StringComparison.OrdinalIgnoreCase)).ToList();
        if (equalWithoutCase.Count > 1)
        {
            tiedOnCase = equalWithoutCase.Select(d => d.DatabaseName).ToList();
            return null;
        }

        return equalWithoutCase.FirstOrDefault();
    }

    /// <summary>#11019: the system database a template names by its exact lower-case name, or null. For the database unit that is the
    /// template itself. For the schema unit it is the database part of a <c>database.schema</c> template. A workload group named like a
    /// system database is an ordinary group, so that unit has none.</summary>
    private static string? SystemTemplateDatabase(TenantGrowthRequest request) => request.Unit switch
    {
        TenantUnitKind.Database => SystemDatabase.IsName(request.TemplateDatabaseName) ? request.TemplateDatabaseName : null,
        TenantUnitKind.Schema => SystemDatabase.Names.FirstOrDefault(n => request.TemplateDatabaseName?.StartsWith(n + ".", StringComparison.Ordinal) == true),
        _ => null,
    };

    /// <summary>#11071: the vendor-controlled database a template names by its exact lower-case name, or null, by the rule
    /// <see cref="SystemTemplateDatabase"/> has.</summary>
    private static string? VendorTemplateDatabase(TenantGrowthRequest request) => request.Unit switch
    {
        TenantUnitKind.Database => VendorControlledDatabase.IsName(request.TemplateDatabaseName) ? request.TemplateDatabaseName : null,
        TenantUnitKind.Schema => VendorControlledDatabase.Names.FirstOrDefault(n => request.TemplateDatabaseName?.StartsWith(n + ".", StringComparison.Ordinal) == true),
        _ => null,
    };

    private static bool IsTemplate(TenantDatabaseInput unit, TenantGrowthRequest request, StringComparison comparison) =>
        string.Equals(unit.DatabaseName, request.TemplateDatabaseName, comparison)
        || (request.Unit == TenantUnitKind.Schema
            && !string.IsNullOrEmpty(request.HostDatabaseName)
            && string.Equals(unit.SchemaName, request.TemplateDatabaseName, comparison));

    /// <summary>Why there is no tenant schema.</summary>
    private static string NoSchemaReason(TenantGrowthRequest request)
    {
        /* #10967: a named system database has no tenant schema whatever its rows hold, so its reason comes before the freshness one.
           #11019: a name equal to a system name only without case that no read row carries exactly gets the next reason, and a user
           database Master that is collected gets the reasons of a collected database. */
        if (SystemDatabase.IsName(request.HostDatabaseName))
        {
            return string.Create(CultureInfo.InvariantCulture, $"{request.HostDatabaseName} is a system database, and no schema in master, model, msdb or tempdb is a tenant, so there is no tenant schema to add more of.");
        }

        // #11071: the platform's own database, by its exact lower-case name, hosts no tenant schema either.
        if (VendorControlledDatabase.IsName(request.HostDatabaseName))
        {
            return string.Create(CultureInfo.InvariantCulture, $"{request.HostDatabaseName} is the cloud platform's own database, and no schema in it is a tenant, so there is no tenant schema to add more of.");
        }

        /* The read cannot tell whether such a name is the system database on a case-insensitive instance or a user database on a
           case-sensitive one that holds no rows, so the reason says only what was read. */
        if (!string.IsNullOrEmpty(request.HostDatabaseName)
            && SystemDatabase.Names.FirstOrDefault(n => string.Equals(n, request.HostDatabaseName, StringComparison.OrdinalIgnoreCase)) is { } systemName
            && !ObservedHosts(request).Contains(request.HostDatabaseName, StringComparer.Ordinal))
        {
            return string.Create(CultureInfo.InvariantCulture, $"{request.HostDatabaseName} is the system database name {systemName} in another case, and no row was read under {request.HostDatabaseName}, so there is no tenant schema to add more of.");
        }

        if (!string.IsNullOrEmpty(request.HostDatabaseName)
            && ObservedHosts(request).Contains(request.HostDatabaseName, StringComparer.Ordinal)
            && !request.Databases.Any(d => string.Equals(d.HostDatabaseName, request.HostDatabaseName, StringComparison.Ordinal)))
        {
            /* #10967: the database is collected, but none of its schemas has module CPU or a recent size: the reads hold only index rows
               older than the recent days, procedure_stats rows that count no CPU, or both, and the request does not say which. */
            return string.Create(CultureInfo.InvariantCulture, $"{request.HostDatabaseName} is collected on this server, but no schema in it has module CPU in the window or an index size in the {StorageHeadroomProjection.RecentSampleDays} days before as_of, so there is no tenant schema to add more of. Its rows are index rows older than that, procedure_stats rows that count no CPU (baseline rows, with a sample interval of 0, or negative deltas), or both.");
        }

        if (request.Databases.Count == 0)
        {
            /* #11071: when every database the reads saw rows for is a system or vendor-controlled one (an RDS server whose only rows are
               rdsadmin's baselines, say), the collectors have run, so the reason names those databases rather than an unrun collector. */
            var observed = ObservedHosts(request);
            if (observed.Count > 0 && observed.All(n => SystemDatabase.IsName(n) || VendorControlledDatabase.IsName(n)))
            {
                var observedVendors = observed.Where(VendorControlledDatabase.IsName).ToList();
                return observedVendors.Count == 0 ? SystemSchemaSentence : VendorSchemaSentence(observedVendors);
            }

            /* #10967: when the read found an index run, the index collector has run, and the empty note names that run, so the reason
               says the run is too old to give a schema a size rather than that the collector may not have run. */
            return request.NewestIndexRunUtc is not null
                ? "No module CPU and no index size tied to a schema were read for this server in the window, so there is no tenant schema to add more of. The newest index usage collection is older than the recent days that give a schema its size, and no procedure_stats row in the window counts module CPU (the collector has not run in it, has stored only baseline rows, or the server runs no procedure, trigger or function)."
                : "No module CPU and no index size tied to a schema were read for this server in the window, so there is no tenant schema to add more of. The procedure_stats and index_object_stats collectors have not run in it, or the server runs no procedure, trigger or function.";
        }

        if (!string.IsNullOrEmpty(request.HostDatabaseName))
        {
            return string.Create(CultureInfo.InvariantCulture, $"No schema in {request.HostDatabaseName} other than sys, INFORMATION_SCHEMA and guest has module CPU or index size in the window, so there is no tenant schema to add more of.");
        }

        // #11071: schemas read in the platform's own database are named with it, so the sentence does not call them system schemas.
        var vendors = VendorDatabasesRead(request);
        return vendors.Count == 0 ? SystemSchemaSentence : VendorSchemaSentence(vendors);
    }

    /// <summary>The empty note when every schema read is in a system database or is sys, INFORMATION_SCHEMA or guest.</summary>
    private const string SystemSchemaSentence =
        "Every schema read is in a system database or is sys, INFORMATION_SCHEMA or guest, so there is no tenant schema to add more of.";

    /// <summary>#11071: the empty note when the schemas read are in system databases, in vendor-controlled ones, or are sys,
    /// INFORMATION_SCHEMA or guest.</summary>
    private static string VendorSchemaSentence(List<string> vendors) =>
        string.Create(CultureInfo.InvariantCulture, $"Every schema read is in a system database, in {VendorWords(vendors)}, or is sys, INFORMATION_SCHEMA or guest, so there is no tenant schema to add more of.");

    /// <summary>#11071: the vendor-controlled databases the request read, by exact lower-case name: a database unit's name, a schema
    /// unit's host and the databases the size read holds a file of, in ordinal order.</summary>
    private static List<string> VendorDatabasesRead(TenantGrowthRequest request) =>
        request.Databases.SelectMany(d => new[] { d.DatabaseName, d.HostDatabaseName })
            .Concat(request.SizeInventory?.VendorDatabasesRead ?? [])
            .OfType<string>()
            .Where(VendorControlledDatabase.IsName)
            .Distinct(StringComparer.Ordinal)
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToList();

    /// <summary>The vendor-controlled databases named for a sentence: "rdsadmin, the cloud platform's own database".</summary>
    private static string VendorWords(List<string> vendors) => vendors.Count == 1
        ? string.Create(CultureInfo.InvariantCulture, $"{vendors[0]}, the cloud platform's own database")
        : string.Create(CultureInfo.InvariantCulture, $"{string.Join(" and ", vendors)}, the cloud platforms' own databases");

    /// <summary>The databases that are never a tenant, as a no-tenant sentence names them: the system databases, and the vendor-controlled
    /// databases read (#11071).</summary>
    private static string NeverTenantWords(List<string> vendors) => vendors.Count == 0
        ? "the system databases"
        : string.Create(CultureInfo.InvariantCulture, $"the system databases and {VendorWords(vendors)}, {(vendors.Count == 1 ? "which is never a tenant" : "which are never tenants")}");

    /// <summary>#10967: every database the schema reads saw, the units' hosts and <see cref="TenantGrowthRequest.ObservedHostDatabaseNames"/>,
    /// by ordinal name.</summary>
    private static List<string> ObservedHosts(TenantGrowthRequest request) =>
        request.Databases.Select(d => d.HostDatabaseName)
            .Concat(request.ObservedHostDatabaseNames ?? [])
            .OfType<string>()
            .Where(n => n.Length > 0)
            .Distinct(StringComparer.Ordinal)
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToList();

    private static TenantPlacedShare Placement(
        List<DateTime> countedHours,
        Dictionary<DateTime, double> attributedByHour,
        Dictionary<DateTime, double> serverByHour,
        Dictionary<DateTime, double>? statementByHour,
        List<(string Name, Dictionary<DateTime, double> Hours)> units)
    {
        var hours = statementByHour is null ? [] : countedHours.Where(statementByHour.ContainsKey).ToList();
        double placedSum = hours.Sum(h => attributedByHour[h]);
        double statementSum = hours.Sum(h => statementByHour![h]);
        double serverSum = hours.Sum(h => serverByHour[h]);
        double? ofServer = serverSum > 0 ? Math.Round(placedSum / serverSum * 100.0, 2) : null;
        if (hours.Count == 0 || !(statementSum > 0))
        {
            return new TenantPlacedShare(ofServer, null, null, hours.Count, false, null, null,
                "The schema unit is not offered for CPU: no statement CPU was read on the counted hours, so the share of it that runs inside a procedure, trigger or function is not known.");
        }

        double ofStatement = placedSum / statementSum * 100.0;
        double unplaced = Math.Max(0, 100.0 - ofStatement);
        bool passed = ofStatement >= SchemaPlacedFloorPercent - 1e-9; // the tolerance keeps an exact 50% from reading as 49.999...
        var largest = placedSum > 0
            ? units
                .Select(u => (u.Name, Sum: hours.Sum(h => u.Hours.TryGetValue(h, out var v) ? v : 0)))
                .Where(u => !string.IsNullOrEmpty(u.Name))
                .OrderByDescending(u => u.Sum)
                .ThenBy(u => u.Name, StringComparer.Ordinal)
                .FirstOrDefault()
            : default;
        double? largestShare = largest.Name is null ? null : Math.Round(largest.Sum / placedSum * 100.0, 2);
        string largestWords = largest.Name is null
            ? ""
            : string.Create(CultureInfo.InvariantCulture, $" The largest schema, {largest.Name}, holds {largestShare:0.#}% of the CPU tied to schemas.");
        string sentence = !passed
            ? string.Create(CultureInfo.InvariantCulture, $"The schema unit is not offered for CPU: {ofStatement:0.#}% of this server's statement CPU runs inside a procedure, trigger or function, under the {SchemaPlacedFloorPercent:0}% the check needs, so a schema's share cannot stand for its load. The other {unplaced:0.#}% runs outside any module the procedure stats count, mostly ad hoc and prepared statements.")
            : ofStatement > 100.0
                ? string.Create(CultureInfo.InvariantCulture, $"The CPU tied to schemas is {ofStatement:0.#}% of this server's statement CPU over the {CountText.Plural(hours.Count, "hour")} both measured, more than the statement CPU. For example, a procedure, trigger or function called from another module counts its CPU in both modules' procedure stats, or the statement collection was capped, so the two measures do not compare hour for hour on this server. The placement floor counts it as passed, and no statement CPU is taken as unplaced.{largestWords}")
                : string.Create(CultureInfo.InvariantCulture, $"{ofStatement:0.#}% of this server's statement CPU over the {CountText.Plural(hours.Count, "hour")} both measured runs inside a procedure, trigger or function, at or over the {SchemaPlacedFloorPercent:0}% the check needs. The other {unplaced:0.#}% runs outside any module the procedure stats count, mostly ad hoc and prepared statements, and moves with the checked line.{largestWords}");
        return new TenantPlacedShare(ofServer, Math.Round(ofStatement, 2), Math.Round(unplaced, 2), hours.Count, passed, largest.Name, largestShare, sentence);
    }

    private static TenantGrowthResult RefusedResult(string reason) => new(reason, null, null, null, null, null, null, null);

    /// <summary>The most database names a sentence lists. Every count is kept.</summary>
    public const int SentenceNamesShown = 10;

    /// <summary>Up to <see cref="SentenceNamesShown"/> names, then how many more.</summary>
    private static string NamesOf(IReadOnlyList<string> names) => names.Count <= SentenceNamesShown
        ? string.Join(", ", names)
        : string.Create(CultureInfo.InvariantCulture, $"{string.Join(", ", names.Take(SentenceNamesShown))} and {names.Count - SentenceNamesShown} more");

    /// <summary>#10539: why a server has no tenant workload group: no group CPU read, or only internal and default, with the edition
    /// sentence of <see cref="EditionGroupSentence"/>. A window whose runs all failed is answered before the engine runs (#10975). With
    /// runs logged and no group row (#10975), the rows aged out (by default the run log keeps 60 days and the group rows 30) or were never
    /// written, so the collector is not said to have not run.</summary>
    private static string NoGroupReason(TenantGrowthRequest request) => !GroupNoteNamesEdition(request)
        ? request.CollectorRunsInWindow > 0
            ? string.Create(CultureInfo.InvariantCulture, $"No workload group CPU was read for this server in the window, so there is no tenant to add more of. The resource_governor_stats collector logged {CountText.Plural(request.CollectorRunsInWindow, "run")} in it, but the store holds no workload group row for the window: the rows aged out of the store's retention or were never written.")
            : "No workload group CPU was read for this server in the window, so there is no tenant to add more of. The resource_governor_stats collector has not run in it."
        : $"This server has only the internal and default workload groups, so there is no tenant workload group to add more of. {EditionGroupSentence(request.EngineEdition, request.SqlMajorVersion, request.EditionReadFailed)} The default group is a tenant only when the tenant include list names default exactly.";

    /// <summary>#11073: whether the note of a workload group request with no tenant group gives the edition sentence: only when the window
    /// read group rows (internal and default alone). A window with no group row says why there is none and names no edition, so the
    /// edition is read only when this is true.</summary>
    public static bool GroupNoteNamesEdition(TenantGrowthRequest request) => request.Databases.Count > 0;

    /// <summary>#11073: why a server holds only internal and default, by its engine edition. Standard and Web (EngineEdition 2) hold only
    /// those two before SQL Server 2025 (major version 17). SQL Server 2025 Standard can define user groups, and 2025 has no Web edition.
    /// Express (4) has no Resource Governor in any version, SQL Server 2025 included, so it always holds only those two. Enterprise and
    /// Developer (3) and Managed Instance (8) can always define them. An unknown edition gets no edition claim, and an edition read that
    /// failed says so, not that the store holds no edition. A sentence for an edition
    /// that can define user groups says none was read, not that none is defined, since the groups are as of the newest read.</summary>
    internal static string EditionGroupSentence(int? engineEdition, int? sqlMajorVersion, bool editionReadFailed = false) => editionReadFailed
        ? "Its edition could not be read from the store, so this note does not say whether its edition can define user workload groups."
        : engineEdition switch
    {
        2 when sqlMajorVersion is >= 17 => "Its edition can define user workload groups from SQL Server 2025, and no user group was read.",
        2 when sqlMajorVersion is not null => "It runs a Standard or Web edition before SQL Server 2025, which holds only those two.",
        2 => "Standard and Web editions before SQL Server 2025 hold only those two.",
        4 => "It runs Express edition, which has no Resource Governor and holds only those two.",
        3 or 8 => "Its edition can define user workload groups, and no user group was read.",
        null => "The store holds no edition for this server, and no user workload group was read.",
        _ => "No user workload group was read for this server.",
    };

    /// <summary>Why there is no tenant database. "Only the system databases" is said only when the size read held files and every database
    /// it and the CPU read name is a system database, and a vendor-controlled database read is named beside them (#11071). Collectors that
    /// read nothing, and databases whose every file was left out, say so.</summary>
    private static string NoTenantReason(TenantGrowthRequest request)
    {
        var inventory = request.SizeInventory;
        var vendors = VendorDatabasesRead(request);
        string neverTenants = NeverTenantWords(vendors);
        if (inventory is { DatabasesLeftOut.Count: > 0 } leftOut)
        {
            return string.Create(CultureInfo.InvariantCulture,
                $"Every file of {(leftOut.DatabasesLeftOut.Count == 1 ? "the 1 database" : $"the {leftOut.DatabasesLeftOut.Count} databases")} other than {neverTenants}{(vendors.Count > 0 ? "," : "")} was left out of the size read (no recent sample, no used or allocated size, or not in its database's latest size collection: {NamesOf(leftOut.DatabasesLeftOut)}), and no other database has statement CPU, so there is no tenant to add more of.");
        }

        if (request.Databases.Count == 0)
        {
            /* #11071: files read whose databases give no unit are the system databases', the platform's own or files with a blank
               database name (with no size a tenant can take), so the size collector has run and the sentence says which it read. */
            if (inventory is { FilesRead: > 0 })
            {
                // A file with a blank database name is named as such, not read as a system database's.
                int unnamed = inventory.UnnamedFilesRead;
                string unnamedWords = string.Create(CultureInfo.InvariantCulture, $"{CountText.Plural(unnamed, "file")} with no database name");
                if (vendors.Count > 0)
                {
                    return string.Create(CultureInfo.InvariantCulture, $"The only database files read for this server other than the system databases' are those of {VendorWords(vendors)}, {(vendors.Count == 1 ? "which is never a tenant" : "which are never tenants")}{(unnamed > 0 ? ", and " + unnamedWords : "")}, and no database statement CPU was read in the window, so there is no tenant to add more of.");
                }

                if (unnamed == 0)
                {
                    return "The only database files read for this server are the system databases', and no database statement CPU was read in the window, so there is no tenant to add more of.";
                }

                return inventory.FilesRead > unnamed
                    ? string.Create(CultureInfo.InvariantCulture, $"The only database files read for this server are the system databases' and {unnamedWords}, and no database statement CPU was read in the window, so there is no tenant to add more of.")
                    : string.Create(CultureInfo.InvariantCulture, $"The only database files read for this server are {unnamedWords}, and no database statement CPU was read in the window, so there is no tenant to add more of.");
            }

            return "No database statement CPU and no database file size were read for this server in the window, so there is no tenant to add more of. The query_stats and database_size_stats collectors have not run in it.";
        }

        return inventory is { FilesRead: 0 }
            ? string.Create(CultureInfo.InvariantCulture, $"No database file size was read for this server, so its databases are not known, and the statement CPU names no database other than {neverTenants}, so there is no tenant to add more of. The database_size_stats collector has not run in the window.")
            : string.Create(CultureInfo.InvariantCulture, $"The server has no database other than {neverTenants}, so there is no tenant to add more of.");
    }

    private static DateTime Utc(DateTime time) => time.Kind == DateTimeKind.Local ? time.ToUniversalTime() : time;

    /// <summary>The 0-based index of the nearest rank at <paramref name="fraction"/> of <paramref name="count"/> ascending values.</summary>
    private static int NearestRank(int count, double fraction) => Math.Clamp((int)Math.Ceiling(fraction * count - 1e-9) - 1, 0, count - 1);

    /// <summary>The name of the Resource Governor group that is a tenant only when tenant_include names it exactly.</summary>
    private const string DefaultGroupName = "default";

    /// <summary>#11158: the workload group share's split. <paramref name="UserByHour"/> is the CPU of the groups that can be tenants under
    /// the call's lists, per hour in percent of today's CPUs, <paramref name="UserGroups"/> how many such groups, <paramref name="ListedOut"/>
    /// how many other groups the lists leave out, and <paramref name="DefaultIsUser"/> whether default is among the groups that can be tenants.</summary>
    private sealed record GroupSplit(Dictionary<DateTime, double> UserByHour, int UserGroups, int ListedOut, bool DefaultIsUser);

    /// <summary>A percent as the share sentence shows it, to one decimal, with a value above 0 that rounds to 0 shown as under 0.1%.</summary>
    private static string SharePart(double percent) => percent > 0 && Math.Round(percent, 1) == 0
        ? "under 0.1%"
        : string.Create(CultureInfo.InvariantCulture, $"{percent:0.#}%");

    private static TenantAttributedShare AttributedShare(
        List<DateTime> countedHours,
        Dictionary<DateTime, double> attributedByHour,
        Dictionary<DateTime, double> serverByHour,
        int serverNotCounted,
        int databaseNotCollected,
        Words w,
        GroupSplit? split = null)
    {
        double attributed = countedHours.Sum(h => attributedByHour[h]);
        double server = countedHours.Sum(h => serverByHour[h]);
        double? share = countedHours.Count > 0 && server > 0 && double.IsFinite(attributed / server) ? attributed / server * 100.0 : null;
        /* #11158: the user groups' part over the same counted hours and the same server CPU, and the rest of the share beside it. */
        double? userShare = null;
        if (split is not null && share is not null)
        {
            double u = countedHours.Sum(h => split.UserByHour.GetValueOrDefault(h)) / server * 100.0;
            userShare = double.IsFinite(u) ? u : null;
        }
        string splitText = "";
        if (split is not null && share is double whole && userShare is double user)
        {
            string rest = split.DefaultIsUser ? "the internal group" : "the internal and default groups";
            if (split.ListedOut > 0)
                rest += string.Create(CultureInfo.InvariantCulture, $" and the {CountText.Plural(split.ListedOut, "group")} tenant_include and tenant_exclude leave out");
            string users = string.Create(CultureInfo.InvariantCulture, $"the {CountText.Plural(split.UserGroups, "user group")}");
            splitText = $"{SharePart(Math.Max(0, whole - user))} in {rest}, and {SharePart(user)} in {users}";
            if (user == 0)
                splitText += ". No user group used CPU in those hours";
        }

        /* The sentence names no cause for the CPU not tied to a database: the store does not say what it is. Over 100%, the statement CPU
           and the server's CPU disagree on this server, so the share is not a fraction of anything and the projection leans on the line. */
        string measured = share is double s
            ? s > 100.0
                ? string.Create(CultureInfo.InvariantCulture, $"The CPU tied to {w.Tied} is {s:0.#}% of server CPU over the {CountText.Plural(countedHours.Count, "hour")} both measured, more than the server's CPU, so the two measures do not compare hour for hour on this server. The projection follows the checked line, not the share.")
                    + (splitText.Length == 0 ? "" : $" Of the share, {splitText}.")
                : string.Create(CultureInfo.InvariantCulture, $"The CPU tied to {w.Tied} is {s:0.#}% of server CPU over the {CountText.Plural(countedHours.Count, "hour")} both measured{(splitText.Length == 0 ? "" : ": " + splitText)}. The CPU not tied to a {w.Noun} moves with the checked line.")
            : countedHours.Count == 0
                ? $"No hour has both a counted server CPU hour and {w.Noun} CPU, so no share of server CPU is tied to {w.Tied}."
                : string.Create(CultureInfo.InvariantCulture, $"Server CPU is 0 over the {CountText.Plural(countedHours.Count, "hour")} both measured, so no share of it is tied to {w.Tied}.");
        var leftOut = new List<string>();
        if (serverNotCounted > 0)
        {
            leftOut.Add(string.Create(CultureInfo.InvariantCulture, $"{serverNotCounted} hour{(serverNotCounted == 1 ? "" : "s")} with {w.Noun} CPU but no counted server CPU hour (fewer than {CpuHeadroomEngine.MinimumSampledMinutes} sampled minutes, not finite, or not collected)"));
        }

        if (databaseNotCollected > 0)
        {
            leftOut.Add(string.Create(CultureInfo.InvariantCulture, $"{databaseNotCollected} counted server CPU hour{(databaseNotCollected == 1 ? "" : "s")} with no {w.Noun} CPU collected"));
        }

        string sentence = leftOut.Count == 0 ? measured : measured + " Left out: " + string.Join(", and ", leftOut) + ".";
        return new TenantAttributedShare(share is double v ? Math.Round(v, 2) : null, countedHours.Count, serverNotCounted, databaseNotCollected, sentence)
        {
            UserGroupsSharePercent = userShare is double us ? Math.Round(us, 2) : null,
        };
    }

    private static TenantCpuCheck Check(List<DateTime> countedHours, Dictionary<DateTime, double> attributedByHour, Dictionary<DateTime, double> serverByHour, Words w)
    {
        var pairs = countedHours
            .Select(h => (Load: attributedByHour[h], Cpu: serverByHour[h]))
            .OrderBy(p => p.Load)
            .ToList();
        if (pairs.Count < CpuHeadroomEngine.MultiplierMinimumHours)
        {
            return new TenantCpuCheck(false, pairs.Count, 0, 0, 0, 0, string.Create(
                CultureInfo.InvariantCulture,
                $"The tenant unit is not offered for CPU: only {CountText.Plural(pairs.Count, "hour")} {(pairs.Count == 1 ? "has" : "have")} both server CPU and CPU tied to {w.Tied}, and the check needs {CpuHeadroomEngine.MultiplierMinimumHours}."));
        }

        var line = CpuHeadroomEngine.FitQuieterJudgeBusiest(pairs, p => p.Load, p => p.Cpu);
        string sentence = line.PassesCheck
            ? string.Create(CultureInfo.InvariantCulture, $"Server CPU fitted against the CPU tied to {w.Tied} on the quieter 80% of hours predicts the busiest 20% within {CpuHeadroomEngine.BusyErrorRatioLimit:0.#} times its in-sample error ({line.BusyError:0.##} against {line.InError:0.##} points), so the tenant unit scales CPU along that line.")
            : line.Slope <= 0
                ? $"The tenant unit is not offered for CPU: server CPU does not rise with the CPU tied to {w.Tied} on this server."
                : string.Create(CultureInfo.InvariantCulture, $"The tenant unit is not offered for CPU: server CPU fitted against the CPU tied to {w.Tied} on the quieter 80% of hours misses the busiest 20% by {line.BusyError:0.##} points against {line.InError:0.##} in sample, more than {CpuHeadroomEngine.BusyErrorRatioLimit:0.#} times.");
        return new TenantCpuCheck(line.PassesCheck, pairs.Count, line.Slope, line.Intercept, line.InError, line.BusyError, sentence);
    }

    /// <summary>#11054: the CPU sentence's tenant figure, "2.25% of today's CPUs each, over 1 counted hour" (hours for any other
    /// count, with a thousands separator).</summary>
    internal static string EachOverCountedHours(TenantProfile tenant) => string.Create(
        CultureInfo.InvariantCulture, $"{tenant.MeanCpuPercent:0.###}% of today's CPUs each, over {CountText.Plural(tenant.CountedHours, "counted hour")}");

    private static TenantCpuGrowth? CpuGrowth(List<DateTime> countedHours, Dictionary<DateTime, double> attributedByHour, TenantProfile tenant, TenantProfile upper, int tenants, bool isTemplate, Words w)
    {
        double attributedMean = countedHours.Average(h => attributedByHour[h]);
        if (!(attributedMean > 0))
        {
            return null;
        }

        double multiplier = (attributedMean + tenants * tenant.MeanCpuPercent) / attributedMean;
        double upperMultiplier = (attributedMean + tenants * upper.MeanCpuPercent) / attributedMean;
        var loadHours = countedHours.Select(h => new LoadHourSample(h, attributedByHour[h])).ToList();
        string like = isTemplate
            ? string.Create(CultureInfo.InvariantCulture, $"the template {tenant.DatabaseName}")
            : string.Create(CultureInfo.InvariantCulture, $"the median tenant {tenant.DatabaseName}");
        string upperWords = isTemplate
            ? ""
            : string.Create(CultureInfo.InvariantCulture, $" At the busiest tenth, {upper.DatabaseName} at {upper.MeanCpuPercent:0.###}%, it is {upperMultiplier:0.00}x.");
        string sentence = string.Create(
            CultureInfo.InvariantCulture,
            $"{CountText.Plural(tenants, "tenant")} like {like} ({EachOverCountedHours(tenant)}) {(tenants == 1 ? "adds" : "add")} {tenants * tenant.MeanCpuPercent:0.##}% to the {attributedMean:0.##}% tied to {w.Tied}, {multiplier:0.00}x the CPU tied to {w.Tied}.{upperWords} The CPU projection takes it as its queries multiplier with the CPU tied to {w.Tied} as the load, so CPU moves along the checked line, the CPU not tied to a {w.Noun} with it, up to the highest CPU tied to {w.Tied} the server has shown.");
        return new TenantCpuGrowth(Math.Round(attributedMean, 4), multiplier, upperMultiplier, loadHours, sentence);
    }

    /// <summary>#11073: a growth's rank among the units: 0 when it shows as 0 MB a day (under 0.005 MB a day either way, as
    /// <see cref="StorageHeadroomProjection.MbPerDay"/> prints it), so units that are not growing tie and sort by name. A growth or
    /// shrink that shows keeps its own value.</summary>
    private static double GrowthRank(double bytesPerDay) => Math.Round(bytesPerDay / BytesPerMb, 2) == 0 ? 0 : bytesPerDay;

    /// <summary>#11073: true when an added growth shows as more than 0 MB a day, so a growth that prints as 0 takes the no-growth
    /// sentence and every zero reads one way.</summary>
    private static bool Grows(double addedBytesPerDay) => Math.Round(addedBytesPerDay / BytesPerMb, 2) > 0;

    private static TenantStorageGrowth StorageGrowth(List<TenantDatabaseInput> candidates, TenantDatabaseInput? template, int tenants, Words w, TenantGrowthRequest request)
    {
        // With a template, only the template stands for the tenants, so the lists name it alone when it lacks the measure.
        IReadOnlyList<TenantDatabaseInput> listed = template is null ? candidates : new[] { template };
        var withoutSize = listed.Where(d => d.SizeBytesNow is not long sz || sz < 0).Select(d => d.DatabaseName).ToList();
        var withoutGrowth = listed.Where(d => d.GrowthBytesPerDay is not double g || !double.IsFinite(g)).Select(d => d.DatabaseName).ToList();
        long? size, upperSize;
        double? growth, upperGrowth;
        string sizeName, upperSizeName, growthName, upperGrowthName;
        bool sizeLog, upperSizeLog;
        if (template is not null)
        {
            sizeLog = upperSizeLog = template.SizeIncludesLog;
            size = upperSize = template.SizeBytesNow is long s && s >= 0 ? s : null;
            // #11086: the template adds the growth the automatic pick would add for the same database, so a slope that shows as 0 adds 0.
            growth = upperGrowth = template.GrowthBytesPerDay is double g && double.IsFinite(g) ? GrowthRank(g) : null;
            sizeName = upperSizeName = growthName = upperGrowthName = template.DatabaseName;
        }
        else
        {
            var bySize = candidates.Where(d => d.SizeBytesNow is long s && s >= 0).OrderBy(d => d.SizeBytesNow).ThenBy(d => d.DatabaseName, StringComparer.Ordinal).ToList();
            // #11073: every growth that shows as 0 MB a day ranks as 0, so units that are not growing tie on it and the name breaks the
            // tie, and the median by growth does not move with a slope's noise between two as_of values.
            var byGrowth = candidates.Where(d => d.GrowthBytesPerDay is double g && double.IsFinite(g)).OrderBy(d => GrowthRank(d.GrowthBytesPerDay!.Value)).ThenBy(d => d.DatabaseName, StringComparer.Ordinal).ToList();
            var sizeTenant = bySize.Count == 0 ? null : bySize[NearestRank(bySize.Count, TenantFraction)];
            var sizeUpper = bySize.Count == 0 ? null : bySize[NearestRank(bySize.Count, UpperFraction)];
            var growthTenant = byGrowth.Count == 0 ? null : byGrowth[NearestRank(byGrowth.Count, TenantFraction)];
            var growthUpper = byGrowth.Count == 0 ? null : byGrowth[NearestRank(byGrowth.Count, UpperFraction)];
            size = sizeTenant?.SizeBytesNow;
            upperSize = sizeUpper?.SizeBytesNow;
            sizeLog = sizeTenant?.SizeIncludesLog ?? true;
            upperSizeLog = sizeUpper?.SizeIncludesLog ?? true;
            // #11073: the growth the forecast takes is the one the ranking used, so a chosen unit whose growth shows as 0 adds 0.
            growth = growthTenant?.GrowthBytesPerDay is double tenantGrowth ? GrowthRank(tenantGrowth) : null;
            upperGrowth = growthUpper?.GrowthBytesPerDay is double upperTenantGrowth ? GrowthRank(upperTenantGrowth) : null;
            sizeName = sizeTenant?.DatabaseName ?? "";
            upperSizeName = sizeUpper?.DatabaseName ?? "";
            growthName = growthTenant?.DatabaseName ?? "";
            upperGrowthName = growthUpper?.DatabaseName ?? "";
        }

        long? addedSize = size is long a ? TenantBytes(a, tenants) : null;
        long? upperAddedSize = upperSize is long u ? TenantBytes(u, tenants) : null;

        // A shrinking database's negative slope is not growth a new tenant brings, so it counts as 0 and never offsets the size added.
        double? addedGrowth = growth is double tg ? Math.Max(tg, 0) * tenants : null;
        double? upperAddedGrowth = upperGrowth is double ug ? Math.Max(ug, 0) * tenants : null;
        // #11040: the verbs follow the count, and the MB figures take the storage projection's formats, so the answer states each one alike.
        bool one = tenants == 1;
        string who = CountText.Plural(tenants, "tenant");
        string add = one ? "adds" : "add";
        string theTenants = one ? "the tenant adds" : "the tenants add";
        string sizeWho = template is null ? string.Create(CultureInfo.InvariantCulture, $"{sizeName}, the median {w.Noun} by size") : string.Create(CultureInfo.InvariantCulture, $"the template {sizeName}");
        string growthWho = template is null ? string.Create(CultureInfo.InvariantCulture, $"{growthName}, the median {w.Noun} by growth") : string.Create(CultureInfo.InvariantCulture, $"the template {growthName}");
        string upperGrowthWords = template is not null || upperGrowth is not double
            ? ""
            : Grows(upperAddedGrowth!.Value)
                ? string.Create(CultureInfo.InvariantCulture, $" ({StorageHeadroomProjection.MbPerDay(upperAddedGrowth!.Value / BytesPerMb)} a day like {upperGrowthName}, the {w.Noun} at the 90th percentile by growth)")
                : string.Create(CultureInfo.InvariantCulture, $" ({upperGrowthName}, the {w.Noun} at the 90th percentile by growth, is not growing either)");
        var parts = new List<string>
        {
            addedSize is long added
                ? string.Create(CultureInfo.InvariantCulture, $"{who} {add} {StorageHeadroomProjection.Mb(added / BytesPerMbDecimal)} now, like {sizeWho}{(template is null ? string.Create(CultureInfo.InvariantCulture, $" ({StorageHeadroomProjection.Mb(upperAddedSize!.Value / BytesPerMbDecimal)} like {upperSizeName}, the {w.Noun} at the 90th percentile by size)") : "")}.")
                : template is not null
                    ? string.Create(CultureInfo.InvariantCulture, $"The template {template.DatabaseName} has no size, so the size {theTenants} is not known.")
                    : $"No tenant {w.Noun} has a size, so the size {theTenants} is not known.",
            growth is not double medianGrowth
                ? template is not null
                    ? string.Create(CultureInfo.InvariantCulture, $"The template {template.DatabaseName} has no growth measured, so the growth {theTenants} is not known.")
                    : $"No tenant {w.Noun} has a growth measured, so the growth {theTenants} is not known."
                : Grows(addedGrowth!.Value)
                    ? string.Create(CultureInfo.InvariantCulture, $"{(one ? "It adds" : "They add")} {StorageHeadroomProjection.MbPerDay(addedGrowth!.Value / BytesPerMb)} a day of growth, like {growthWho}{upperGrowthWords}.")
                    : string.Create(CultureInfo.InvariantCulture, $"{(one ? "It adds" : "They add")} no growth, since {growthWho}{(template is null ? "," : "")} is not growing, at {StorageHeadroomProjection.MbPerDay(medianGrowth / BytesPerMb)} a day{upperGrowthWords}."),
        };
        if (template is null && withoutSize.Count > 0)
        {
            parts.Add(string.Create(CultureInfo.InvariantCulture, $"Left out of the size, with no size measured: {NamesOf(withoutSize)}."));
        }

        if (template is null && withoutGrowth.Count > 0)
        {
            parts.Add(string.Create(CultureInfo.InvariantCulture, $"Left out of the growth, with no growth measured: {NamesOf(withoutGrowth)}."));
        }

        /* #10539: added schemas live in an existing database, so their storage grows that database's files: the template's database,
           else database_name, else the database of the median schema by size. Project has already turned database_name into the
           collected name (#10942), the name the database's files carry. */
        string? host = null;
        if (request.Unit == TenantUnitKind.Schema)
        {
            host = template?.HostDatabaseName
                ?? (string.IsNullOrEmpty(request.HostDatabaseName) ? null : request.HostDatabaseName)
                ?? candidates.FirstOrDefault(d => d.DatabaseName == sizeName)?.HostDatabaseName
                ?? candidates.Select(d => d.HostDatabaseName).FirstOrDefault(n => !string.IsNullOrEmpty(n));
        }

        return new TenantStorageGrowth(addedSize, upperAddedSize, addedGrowth, upperAddedGrowth, withoutSize, withoutGrowth, string.Join(" ", parts))
        {
            SizeIncludesLog = sizeLog,
            UpperSizeIncludesLog = upperSizeLog,
            HostDatabase = host,
            TenantsAdded = tenants,
            TenantDatabases = request.Unit == TenantUnitKind.Schema
                ? candidates.Select(d => d.HostDatabaseName ?? "").Distinct(StringComparer.Ordinal).Count()
                : 0,
        };
    }

    private static long TenantBytes(long bytes, int tenants) => (long)Math.Min((decimal)bytes * tenants, long.MaxValue);
}
