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

    /// <summary>The tenant unit for the server in <paramref name="request"/>.</summary>
    public static TenantGrowthResult Project(TenantGrowthRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        int tenants = request.TenantsToAdd;
        if (tenants < 1 || tenants > MaxTenantsToAdd)
        {
            return RefusedResult(string.Create(CultureInfo.InvariantCulture, $"Tenants to add must be a whole number from 1 to {MaxTenantsToAdd}, and {tenants} is not."));
        }

        var candidates = request.Databases
            .Where(d => !d.IsSystemDatabase && !string.IsNullOrEmpty(d.DatabaseName))
            .OrderBy(d => d.DatabaseName, StringComparer.Ordinal)
            .ToList();
        if (candidates.Count == 0)
        {
            return RefusedResult(NoTenantReason(request));
        }

        TenantDatabaseInput? template = null;
        if (!string.IsNullOrEmpty(request.TemplateDatabaseName))
        {
            template = candidates.FirstOrDefault(d => string.Equals(d.DatabaseName, request.TemplateDatabaseName, StringComparison.OrdinalIgnoreCase));
            if (template is null)
            {
                // A database whose every file the size read left out, with no statement CPU, is on the server but cannot stand for the tenants.
                var leftOut = request.SizeInventory?.DatabasesLeftOut.FirstOrDefault(n => string.Equals(n, request.TemplateDatabaseName, StringComparison.OrdinalIgnoreCase));
                string names = NamesOf(candidates.Select(d => d.DatabaseName).ToList());
                return RefusedResult(leftOut is not null
                    ? string.Create(
                        CultureInfo.InvariantCulture,
                        $"The template database {leftOut} is on this server, but it has no statement CPU and no file size in the window (every file of it was left out of the size read: no recent sample, no used or allocated size, or not in its database's latest size collection), so it cannot stand for the tenants. The tenant databases are: {names}.")
                    : string.Create(
                        CultureInfo.InvariantCulture,
                        $"The template database {request.TemplateDatabaseName} matches no tenant database on this server. The tenant databases are: {names}.")) with { TemplateMismatch = true };
            }
        }

        var storage = StorageGrowth(candidates, template, tenants);

        // CPU counts as the CPU engine reads them: positive counts, UTC, oldest first. Today's count is the count at the as-of time.
        var counts = request.CpuCounts
            .Where(c => c.CpuCount > 0)
            .Select(c => c with { SampleTimeUtc = Utc(c.SampleTimeUtc) })
            .OrderBy(c => c.SampleTimeUtc)
            .ToList();
        int? today = counts.Count == 0 ? null : CpuHeadroomEngine.CpuCountForHour(counts, Utc(request.AsOfUtc).AddHours(-1));
        if (today is not int todayCount)
        {
            const string noCount = "The tenant unit is not offered for CPU: no CPU count was collected in this window, so the CPU tied to databases cannot be put in percent of the server's CPUs.";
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

        var byDatabase = request.Databases
            .Select(d => (Database: d, Hours: d.CpuHours
                .Where(h => h.CpuMs is double ms && double.IsFinite(ms) && ms >= 0)
                .GroupBy(h => CpuHeadroomEngine.HourOf(h.HourUtc))
                .ToDictionary(g => g.Key, g => g.First().CpuMs!.Value / (CoveredMs(g.Key) * todayCount) * 100.0)))
            .ToList();
        var attributedByHour = byDatabase
            .SelectMany(d => d.Hours)
            .GroupBy(kv => kv.Key)
            .ToDictionary(g => g.Key, g => g.Sum(kv => kv.Value));

        var countedHours = attributedByHour.Keys.Where(serverByHour.ContainsKey).OrderBy(h => h).ToList();
        var counted = new HashSet<DateTime>(countedHours);
        int serverNotCounted = attributedByHour.Keys.Count(h => !serverByHour.ContainsKey(h));
        int databaseNotCollected = serverByHour.Keys.Count(h => !attributedByHour.ContainsKey(h));
        var share = AttributedShare(countedHours, attributedByHour, serverByHour, serverNotCounted, databaseNotCollected);

        /* Each tenant database's mean over every counted hour, the hours attributedMean runs over: a counted hour where the database has
           no statement rows is 0 CPU for it, not an hour left out. A database with no CPU in any counted hour is not a CPU tenant. */
        var profiles = byDatabase
            .Where(d => !d.Database.IsSystemDatabase && !string.IsNullOrEmpty(d.Database.DatabaseName))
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

        var check = Check(countedHours, attributedByHour, serverByHour);
        string? notOffered = !check.Passed
            ? check.Sentence
            : tenant is null || upper is null
                ? template is not null
                    ? string.Create(CultureInfo.InvariantCulture, $"The tenant unit is not offered for CPU: the template database {template.DatabaseName} has no CPU in a counted hour.")
                    : "The tenant unit is not offered for CPU: no tenant database has CPU in a counted hour."
                : null;
        TenantCpuGrowth? cpu = notOffered is null
            ? CpuGrowth(countedHours, attributedByHour, tenant!, upper!, tenants, template is not null)
            : null;
        if (cpu is null && notOffered is null)
        {
            notOffered = "The tenant unit is not offered for CPU: the CPU tied to databases is 0 over the counted hours.";
        }

        return new TenantGrowthResult(null, tenant, upper, share, check, cpu, notOffered, storage);
    }

    private static TenantGrowthResult RefusedResult(string reason) => new(reason, null, null, null, null, null, null, null);

    /// <summary>The most database names a sentence lists. Every count is kept.</summary>
    public const int SentenceNamesShown = 10;

    /// <summary>Up to <see cref="SentenceNamesShown"/> names, then how many more.</summary>
    private static string NamesOf(IReadOnlyList<string> names) => names.Count <= SentenceNamesShown
        ? string.Join(", ", names)
        : string.Create(CultureInfo.InvariantCulture, $"{string.Join(", ", names.Take(SentenceNamesShown))} and {names.Count - SentenceNamesShown} more");

    /// <summary>Why there is no tenant database. "Only the system databases" is said only when the size read held files and every database
    /// it and the CPU read name is a system database. Collectors that read nothing, and databases whose every file was left out, say so.</summary>
    private static string NoTenantReason(TenantGrowthRequest request)
    {
        var inventory = request.SizeInventory;
        if (inventory is { DatabasesLeftOut.Count: > 0 } leftOut)
        {
            return string.Create(CultureInfo.InvariantCulture,
                $"Every file of {(leftOut.DatabasesLeftOut.Count == 1 ? "the 1 database" : $"the {leftOut.DatabasesLeftOut.Count} databases")} other than the system databases was left out of the size read (no recent sample, no used or allocated size, or not in its database's latest size collection: {NamesOf(leftOut.DatabasesLeftOut)}), and no other database has statement CPU, so there is no tenant to add more of.");
        }

        if (request.Databases.Count == 0)
        {
            return "No database statement CPU and no database file size were read for this server in the window, so there is no tenant to add more of. The query_stats and database_size_stats collectors have not run in it.";
        }

        return inventory is { FilesRead: 0 }
            ? "No database file size was read for this server, so its databases are not known, and the statement CPU names no database other than the system databases, so there is no tenant to add more of. The database_size_stats collector has not run in the window."
            : "The server has no database other than the system databases, so there is no tenant to add more of.";
    }

    private static DateTime Utc(DateTime time) => time.Kind == DateTimeKind.Local ? time.ToUniversalTime() : time;

    /// <summary>The 0-based index of the nearest rank at <paramref name="fraction"/> of <paramref name="count"/> ascending values.</summary>
    private static int NearestRank(int count, double fraction) => Math.Clamp((int)Math.Ceiling(fraction * count - 1e-9) - 1, 0, count - 1);

    private static TenantAttributedShare AttributedShare(
        List<DateTime> countedHours,
        Dictionary<DateTime, double> attributedByHour,
        Dictionary<DateTime, double> serverByHour,
        int serverNotCounted,
        int databaseNotCollected)
    {
        double attributed = countedHours.Sum(h => attributedByHour[h]);
        double server = countedHours.Sum(h => serverByHour[h]);
        double? share = countedHours.Count > 0 && server > 0 ? attributed / server * 100.0 : null;
        /* The sentence names no cause for the CPU not tied to a database: the store does not say what it is. Over 100%, the statement CPU
           and the server's CPU disagree on this server, so the share is not a fraction of anything and the projection leans on the line. */
        string measured = share is double s
            ? s > 100.0
                ? string.Create(CultureInfo.InvariantCulture, $"The CPU tied to databases is {s:0.#}% of server CPU over the {countedHours.Count} hours both measured, more than the server's CPU, so the two measures do not compare hour for hour on this server. The projection follows the checked line, not the share.")
                : string.Create(CultureInfo.InvariantCulture, $"The CPU tied to databases is {s:0.#}% of server CPU over the {countedHours.Count} hours both measured. The CPU not tied to a database moves with the checked line.")
            : countedHours.Count == 0
                ? "No hour has both a counted server CPU hour and database CPU, so no share of server CPU is tied to databases."
                : string.Create(CultureInfo.InvariantCulture, $"Server CPU is 0 over the {countedHours.Count} hours both measured, so no share of it is tied to databases.");
        var leftOut = new List<string>();
        if (serverNotCounted > 0)
        {
            leftOut.Add(string.Create(CultureInfo.InvariantCulture, $"{serverNotCounted} hour{(serverNotCounted == 1 ? "" : "s")} with database CPU but no counted server CPU hour (fewer than {CpuHeadroomEngine.MinimumSampledMinutes} sampled minutes, not finite, or not collected)"));
        }

        if (databaseNotCollected > 0)
        {
            leftOut.Add(string.Create(CultureInfo.InvariantCulture, $"{databaseNotCollected} counted server CPU hour{(databaseNotCollected == 1 ? "" : "s")} with no database CPU collected"));
        }

        string sentence = leftOut.Count == 0 ? measured : measured + " Left out: " + string.Join(", and ", leftOut) + ".";
        return new TenantAttributedShare(share is double v ? Math.Round(v, 2) : null, countedHours.Count, serverNotCounted, databaseNotCollected, sentence);
    }

    private static TenantCpuCheck Check(List<DateTime> countedHours, Dictionary<DateTime, double> attributedByHour, Dictionary<DateTime, double> serverByHour)
    {
        var pairs = countedHours
            .Select(h => (Load: attributedByHour[h], Cpu: serverByHour[h]))
            .OrderBy(p => p.Load)
            .ToList();
        if (pairs.Count < CpuHeadroomEngine.MultiplierMinimumHours)
        {
            return new TenantCpuCheck(false, pairs.Count, 0, 0, 0, 0, string.Create(
                CultureInfo.InvariantCulture,
                $"The tenant unit is not offered for CPU: only {pairs.Count} hours have both server CPU and CPU tied to databases, and the check needs {CpuHeadroomEngine.MultiplierMinimumHours}."));
        }

        var line = CpuHeadroomEngine.FitQuieterJudgeBusiest(pairs, p => p.Load, p => p.Cpu);
        string sentence = line.PassesCheck
            ? string.Create(CultureInfo.InvariantCulture, $"Server CPU fitted against the CPU tied to databases on the quieter 80% of hours predicts the busiest 20% within {CpuHeadroomEngine.BusyErrorRatioLimit:0.#} times its in-sample error ({line.BusyError:0.##} against {line.InError:0.##} points), so the tenant unit scales CPU along that line.")
            : line.Slope <= 0
                ? "The tenant unit is not offered for CPU: server CPU does not rise with the CPU tied to databases on this server."
                : string.Create(CultureInfo.InvariantCulture, $"The tenant unit is not offered for CPU: server CPU fitted against the CPU tied to databases on the quieter 80% of hours misses the busiest 20% by {line.BusyError:0.##} points against {line.InError:0.##} in sample, more than {CpuHeadroomEngine.BusyErrorRatioLimit:0.#} times.");
        return new TenantCpuCheck(line.PassesCheck, pairs.Count, line.Slope, line.Intercept, line.InError, line.BusyError, sentence);
    }

    private static TenantCpuGrowth? CpuGrowth(List<DateTime> countedHours, Dictionary<DateTime, double> attributedByHour, TenantProfile tenant, TenantProfile upper, int tenants, bool isTemplate)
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
            $"{tenants} tenant{(tenants == 1 ? "" : "s")} like {like} ({tenant.MeanCpuPercent:0.###}% of today's CPUs each, over {tenant.CountedHours} counted hours) add {tenants * tenant.MeanCpuPercent:0.##}% to the {attributedMean:0.##}% tied to databases, {multiplier:0.00}x the CPU tied to databases.{upperWords} The CPU projection takes it as its queries multiplier with the CPU tied to databases as the load, so CPU moves along the checked line, the CPU not tied to a database with it, up to the highest CPU tied to databases the server has shown.");
        return new TenantCpuGrowth(Math.Round(attributedMean, 4), multiplier, upperMultiplier, loadHours, sentence);
    }

    private static TenantStorageGrowth StorageGrowth(List<TenantDatabaseInput> candidates, TenantDatabaseInput? template, int tenants)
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
            growth = upperGrowth = template.GrowthBytesPerDay is double g && double.IsFinite(g) ? g : null;
            sizeName = upperSizeName = growthName = upperGrowthName = template.DatabaseName;
        }
        else
        {
            var bySize = candidates.Where(d => d.SizeBytesNow is long s && s >= 0).OrderBy(d => d.SizeBytesNow).ThenBy(d => d.DatabaseName, StringComparer.Ordinal).ToList();
            var byGrowth = candidates.Where(d => d.GrowthBytesPerDay is double g && double.IsFinite(g)).OrderBy(d => d.GrowthBytesPerDay).ThenBy(d => d.DatabaseName, StringComparer.Ordinal).ToList();
            var sizeTenant = bySize.Count == 0 ? null : bySize[NearestRank(bySize.Count, TenantFraction)];
            var sizeUpper = bySize.Count == 0 ? null : bySize[NearestRank(bySize.Count, UpperFraction)];
            var growthTenant = byGrowth.Count == 0 ? null : byGrowth[NearestRank(byGrowth.Count, TenantFraction)];
            var growthUpper = byGrowth.Count == 0 ? null : byGrowth[NearestRank(byGrowth.Count, UpperFraction)];
            size = sizeTenant?.SizeBytesNow;
            upperSize = sizeUpper?.SizeBytesNow;
            sizeLog = sizeTenant?.SizeIncludesLog ?? true;
            upperSizeLog = sizeUpper?.SizeIncludesLog ?? true;
            growth = growthTenant?.GrowthBytesPerDay;
            upperGrowth = growthUpper?.GrowthBytesPerDay;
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
        string who = tenants == 1 ? "1 tenant" : string.Create(CultureInfo.InvariantCulture, $"{tenants} tenants");
        string sizeWho = template is null ? string.Create(CultureInfo.InvariantCulture, $"{sizeName}, the median database by size") : string.Create(CultureInfo.InvariantCulture, $"the template {sizeName}");
        string growthWho = template is null ? string.Create(CultureInfo.InvariantCulture, $"{growthName}, the median database by growth") : string.Create(CultureInfo.InvariantCulture, $"the template {growthName}");
        string upperGrowthWords = template is not null || upperGrowth is not double upperG
            ? ""
            : upperG > 0
                ? string.Create(CultureInfo.InvariantCulture, $" ({upperAddedGrowth!.Value / BytesPerMb:0.##} MB a day like {upperGrowthName}, the database at the 90th percentile by growth)")
                : string.Create(CultureInfo.InvariantCulture, $" ({upperGrowthName}, the database at the 90th percentile by growth, is not growing either)");
        var parts = new List<string>
        {
            addedSize is long added
                ? string.Create(CultureInfo.InvariantCulture, $"{who} add {added / BytesPerMb:0.#} MB now, like {sizeWho}{(template is null ? string.Create(CultureInfo.InvariantCulture, $" ({upperAddedSize!.Value / BytesPerMb:0.#} MB like {upperSizeName}, the database at the 90th percentile by size)") : "")}.")
                : template is not null
                    ? string.Create(CultureInfo.InvariantCulture, $"The template {template.DatabaseName} has no size, so the size the tenants add is not known.")
                    : "No tenant database has a size, so the size the tenants add is not known.",
            growth is not double medianGrowth
                ? template is not null
                    ? string.Create(CultureInfo.InvariantCulture, $"The template {template.DatabaseName} has no growth measured, so the growth the tenants add is not known.")
                    : "No tenant database has a growth measured, so the growth the tenants add is not known."
                : medianGrowth > 0
                    ? string.Create(CultureInfo.InvariantCulture, $"They add {addedGrowth!.Value / BytesPerMb:0.##} MB a day of growth, like {growthWho}{upperGrowthWords}.")
                    : string.Create(CultureInfo.InvariantCulture, $"They add no growth, since {growthWho}{(template is null ? "," : "")} is not growing, at {medianGrowth / BytesPerMb:0.##} MB a day{upperGrowthWords}."),
        };
        if (template is null && withoutSize.Count > 0)
        {
            parts.Add(string.Create(CultureInfo.InvariantCulture, $"Left out of the size, with no size measured: {NamesOf(withoutSize)}."));
        }

        if (template is null && withoutGrowth.Count > 0)
        {
            parts.Add(string.Create(CultureInfo.InvariantCulture, $"Left out of the growth, with no growth measured: {NamesOf(withoutGrowth)}."));
        }

        return new TenantStorageGrowth(addedSize, upperAddedSize, addedGrowth, upperAddedGrowth, withoutSize, withoutGrowth, string.Join(" ", parts))
        {
            SizeIncludesLog = sizeLog,
            UpperSizeIncludesLog = upperSizeLog,
        };
    }

    private static long TenantBytes(long bytes, int tenants) => (long)Math.Min((decimal)bytes * tenants, long.MaxValue);
}
