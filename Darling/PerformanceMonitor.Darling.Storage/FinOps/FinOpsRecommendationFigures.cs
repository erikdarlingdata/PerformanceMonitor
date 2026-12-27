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
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>One FinOps recommendation: category, severity, confidence, the finding and its detail, and the estimated monthly savings when there is one.</summary>
public sealed record FinOpsRecommendation(
    string Category, string Severity, string Confidence, string Finding, string Detail, decimal? EstMonthlySavings)
{
    /// <summary>An empty recommendation, filled in through the initializer.</summary>
    public FinOpsRecommendation() : this("", "", "", "", "", null)
    {
    }
}

/// <summary>One database's collected encryption state.</summary>
public sealed record DatabaseEncryptionFact(string DatabaseName, string StateDesc, bool IsEncrypted);

/// <summary>One maintenance job's recent and historical run durations.</summary>
public sealed record MaintenanceJobRun(
    string JobName, long AvgDurationSeconds, long MaxDurationSeconds, long AvgHistoricalSeconds, int TimesRanLong);

/// <summary>The FinOps recommendation rules, as pure functions of collected figures.</summary>
public static class FinOpsRecommendationFigures
{
    /// <summary>The four system databases (master/model/msdb/tempdb) — Lite's <c>database_id &gt; 4</c> filter by name.</summary>
    public static readonly IReadOnlySet<string> SystemDatabases =
        new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "master", "model", "msdb", "tempdb" };

    /// <summary>The sort key for a severity: High first, then Medium, Low, and anything else last.</summary>
    public static int SeveritySort(string severity) => severity switch
    {
        "High" => 1,
        "Medium" => 2,
        "Low" => 3,
        _ => 4
    };

    /// <summary>The recommendations in severity order. The sort is stable, so the check order holds within a severity.</summary>
    public static List<FinOpsRecommendation> Ordered(IEnumerable<FinOpsRecommendation> recommendations) =>
        recommendations.OrderBy(r => SeveritySort(r.Severity)).ToList();

    /// <summary>Human-readable duration formatting for the maintenance-window finding (Lite's FinOps FormatDuration, verbatim).</summary>
    public static string FormatDuration(long seconds)
    {
        if (seconds >= 3600)
            return $"{seconds / 3600}h {(seconds % 3600) / 60}m {seconds % 60}s";
        if (seconds >= 60)
            return $"{seconds / 60}m {seconds % 60}s";
        return $"{seconds}s";
    }

    /// <summary>
    /// Selects the databases running Transparent Data Encryption from a collected database-config snapshot, the stand-in for Lite's live <c>dm_db_persisted_sku_features</c> probe:
    /// <c>is_encrypted = true</c> marks a TDE database. System databases (<c>database_id &gt; 4</c>) and non-ONLINE databases are excluded, as in Lite. Ordered by name.
    /// </summary>
    public static List<string> SelectTdeDatabaseNames(IEnumerable<DatabaseEncryptionFact> configRows) =>
        configRows
            .Where(r => r.IsEncrypted
                && string.Equals(r.StateDesc, "ONLINE", StringComparison.OrdinalIgnoreCase)
                && !SystemDatabases.Contains(r.DatabaseName))
            .Select(r => r.DatabaseName)
            .OrderBy(n => n, StringComparer.OrdinalIgnoreCase)
            .ToList();

    /// <summary>
    /// The databases the server has now that <paramref name="configRows"/> does not list (#13588), ordered by name. The caller leaves out the rows of a
    /// database created again since that capture (#13610). The names that
    /// collector never lists are left out: the system databases, the <c>PerformanceMonitor</c> database and <paramref name="excluded"/>.
    /// </summary>
    public static List<string> DatabasesNotCaptured(
        IEnumerable<string> currentDatabases, IEnumerable<DatabaseEncryptionFact> configRows, IReadOnlyList<string> excluded)
    {
        var captured = configRows.Select(r => r.DatabaseName).ToHashSet(StringComparer.Ordinal);
        return currentDatabases
            .Where(n => !captured.Contains(n)
                && !SystemDatabases.Contains(n)
                && !string.Equals(n, "PerformanceMonitor", StringComparison.OrdinalIgnoreCase)
                && !DatabaseNamePattern.MatchesAny(excluded, n))
            .OrderBy(n => n, StringComparer.OrdinalIgnoreCase)
            .ToList();
    }

    /// <summary>
    /// Matches database names against Lite's dev/test name patterns (<c>%dev% / %test% / %staging% / %qa%</c>, case-insensitive), excluding the system databases (<c>database_id &gt; 4</c>).
    /// </summary>
    public static List<string> MatchDevTestDatabases(IEnumerable<string> databaseNames)
    {
        static bool IsDevTest(string name) =>
            name.Contains("dev", StringComparison.OrdinalIgnoreCase)
            || name.Contains("test", StringComparison.OrdinalIgnoreCase)
            || name.Contains("staging", StringComparison.OrdinalIgnoreCase)
            || name.Contains("qa", StringComparison.OrdinalIgnoreCase);

        return databaseNames
            .Where(n => !SystemDatabases.Contains(n) && IsDevTest(n))
            .ToList();
    }

    /// <summary>
    /// True for an edition that is paid for as Enterprise, the only editions the licensing advice ("Enterprise may not be required", the downgrade savings) can apply to.
    /// Developer and Evaluation editions (including "Enterprise Developer Edition") have no license fee to save, and Express is never Enterprise. Lite reads the same rule.
    /// </summary>
    public static bool EditionNeedsLicensingAdvice(string? edition) =>
        !string.IsNullOrEmpty(edition)
        && edition.Contains("Enterprise", StringComparison.OrdinalIgnoreCase)
        && !edition.Contains("Developer", StringComparison.OrdinalIgnoreCase)
        && !edition.Contains("Evaluation", StringComparison.OrdinalIgnoreCase)
        && !edition.Contains("Express", StringComparison.OrdinalIgnoreCase);

    /// <summary>How old the oldest CPU sample inside the last 24 hours must be before the 24-hour rule (CPU over-provisioned) may speak.</summary>
    public static readonly TimeSpan Cpu24HourRuleMinOldestAge = TimeSpan.FromHours(23);

    /// <summary>
    /// True when the 24-hour rule's window is watched: its oldest CPU sample inside the last 24 hours is at least 23 hours old. A span of over 7 days from the oldest to the newest sample
    /// is the wrong test for a 24-hour rule: a server with two days of samples last week and 60 minutes since a restart spans days, yet its 24-hour window holds one hour.
    /// </summary>
    public static bool Cpu24HourWindowWatched(DateTime? oldestSampleInWindowUtc, DateTime nowUtc) =>
        oldestSampleInWindowUtc is DateTime oldest && nowUtc - oldest >= Cpu24HourRuleMinOldestAge;

    /// <summary>
    /// True when the prescriptive CPU row (the VM right-sizing one) replaces the compute row (the utilization one) or stands alone: when no compute row exists
    /// (<paramref name="computeTargetCores"/> null) or when it keeps MORE cores. At a tie the compute row ("CPU over-provisioned") stays, so a server gets one CPU right-sizing row.
    /// </summary>
    public static bool PrescriptiveCpuRowWins(int? computeTargetCores, int prescriptiveTargetCores) =>
        computeTargetCores is not int compute || prescriptiveTargetCores > compute;

    /// <summary>
    /// True when the Utilization view's own verdict for this server is OVER_PROVISIONED. Both CPU right-sizing rows start from this verdict, from the same 24-hour window and P95
    /// the view shows, so the recommendations never say "over-provisioned" about a server the view calls RIGHT_SIZED (#5633 item 11, #5644 W18). A window with no CPU sample has no verdict.
    /// </summary>
    public static bool CpuVerdictAllowsDownsizing(UtilizationEfficiencyDto? util) =>
        util != null && FinOpsUtilizationFigures.HasCpuSample(util) && util.ProvisioningStatus == ProvisioningVerdict.OverProvisioned;

    /// <summary>The cores the compute row (<see cref="CpuRightSizing"/>) advises, or null when it advises nothing for this row.</summary>
    public static int? CpuRightSizingTargetCores(UtilizationEfficiencyDto? util)
    {
        if (!CpuVerdictAllowsDownsizing(util) || util!.P95CpuPct >= 30 || util.CpuCount <= 4)
            return null;
        return Math.Max(4, (int)(util.CpuCount * (util.P95CpuPct / 70m)));
    }

    /// <summary>The cores the prescriptive CPU row (<see cref="VmRightSizing"/>) advises, or null when it advises nothing.</summary>
    public static int? VmCpuTargetCores(decimal p95Cpu24h, int cpuCount)
    {
        if (cpuCount < 4) return null;
        int targetCores = 0;
        if (p95Cpu24h < 15)
            targetCores = Math.Max(2, cpuCount / 4);
        else if (p95Cpu24h < 30)
            targetCores = Math.Max(2, cpuCount / 2);
        return targetCores > 0 && targetCores < cpuCount ? targetCores : null;
    }

    /// <summary>
    /// #13662: adds the capture's time to the edition advice that rests on TDE (the "TDE" findings of <see cref="EditionAudit"/>). A database can
    /// be created again since then with another TDE state. Null adds nothing.
    /// </summary>
    public static void NameTdeReadTime(List<FinOpsRecommendation> editionAdvice, DateTime? readAtUtc)
    {
        var index = editionAdvice.FindIndex(r => r.Detail.Contains("Transparent Data Encryption", StringComparison.Ordinal));
        if (readAtUtc is { } at && index >= 0)
        {
            editionAdvice[index] = editionAdvice[index] with
            {
                Detail = editionAdvice[index].Detail + string.Create(CultureInfo.InvariantCulture, $" TDE was read at {at:yyyy-MM-dd HH:mm} UTC."),
            };
        }
    }

    /// <summary>
    /// Edition / license audit recommendations (check 1 plus Lite's check 10 cost math), empty for non-Enterprise editions.
    /// A secondary replica gets no savings estimate (the downgrade is decided on the primary). Lite gates the advanced-AG caveats on
    /// non-basic <c>sys.availability_groups</c>, which Darling does not collect. A hosted Enterprise AG (role <c>Primary</c>) is
    /// effectively advanced, since Basic AGs are Standard-only, so primary role plus HADR stands in.
    /// </summary>
    /// <param name="tdeDbNames">The databases that use TDE. Empty when none does, null when TDE was not read (#13429).</param>
    /// <param name="standardFit">The server against the limits of Standard Edition (#13736). Null: no figure was read, and the advice says so.</param>
    /// <param name="isDistributedAgForwarder">One local primary group is a secondary in a distributed Availability Group, so a server that is also the primary of another group is not called the primary replica.</param>
    /// <param name="notCaptured">With null <paramref name="tdeDbNames"/>: the databases the newest capture does not cover (<see cref="DatabasesNotCaptured"/>).</param>
    public static List<FinOpsRecommendation> EditionAudit(
        string edition,
        int majorVersion,
        int cpuCount,
        IReadOnlyList<string>? tdeDbNames,
        decimal monthlyCost,
        string agReplicaRole,
        bool isHadrEnabled,
        LicensedCores? licensedCores = null,
        IReadOnlyList<string>? notCaptured = null,
        StandardEditionFit? standardFit = null,
        bool isDistributedAgForwarder = false)
    {
        var recommendations = new List<FinOpsRecommendation>();

        if (!EditionNeedsLicensingAdvice(edition))
        {
            return recommendations;
        }

        var fit = standardFit ?? StandardEditionFit.For(majorVersion, 0, null, null, null, null, null);
        var agRole = string.IsNullOrWhiteSpace(agReplicaRole) ? "Standalone" : agReplicaRole.Trim();
        var isSecondary = ProvisioningVerdict.IsSecondaryReplicaRole(agRole);

        /* Lite computes advancedAgCount = GetAdvancedAgCountAsync() (COUNT of sys.availability_groups WHERE
           basic_features = 0) and skips the probe on a secondary. Darling's collected stand-in: an Enterprise
           instance acting as an AG PRIMARY with Always On enabled — a Basic AG is a Standard-Edition-only feature,
           so an Enterprise-hosted AG is effectively always advanced. Secondary gets its own branch below (Lite
           forces advancedAgCount = 0 there); Standalone / feature-off => no caveat, no confidence downgrade. */
        var hasAdvancedAg = !isSecondary
            && string.Equals(agRole, "Primary", StringComparison.OrdinalIgnoreCase)
            && isHadrEnabled;

        /* Standard Edition offers only Basic Availability Groups, so caveat any edition-downgrade guidance when this
           instance hosts an (advanced) AG: a downgrade would force the workload onto Basic AG limitations (#1085).
           Lite names the advanced-AG count; Darling has only the collected role, so it names the primary replica. */
        var agDowngradeCaveat = hasAdvancedAg
            ? (isDistributedAgForwarder
                ? " This server gets data through a distributed Availability Group, and the primary of that group is another server."
                : " This is the primary replica of an Always On Availability Group.") +
              " Standard Edition allows only Basic Availability Groups: two replicas, one database per group, and no readable secondary or backups on the secondary (see https://learn.microsoft.com/en-us/sql/database-engine/availability-groups/windows/basic-availability-groups-always-on-availability-groups#limitations)."
            : "";

        if (isSecondary)
        {
            /* On an Availability Group secondary, a "downgrade to Standard to save money" recommendation is
               misleading: every replica in an AG must run the same SQL Server edition, so the decision belongs to
               the AG as a whole and must be evaluated on the primary. Emit an informational note instead and skip
               the savings estimates (#980). */
            recommendations.Add(new FinOpsRecommendation
            {
                Category = "Licensing",
                Severity = "Low",
                Confidence = "High",
                Finding = "Enterprise Edition: Availability Group secondary replica",
                Detail = agRole == DistributedGroupRole.SecondaryRole
                    ? DistributedGroupRole.EditionDetail
                    : "This is an Availability Group secondary replica, and every replica must run the same SQL Server edition, so decide edition and licensing on the primary. " +
                      "A failover-only secondary may be covered by Software Assurance rather than separately licensed."
            });
        }
        /* #13736: a server over a limit gets that finding in every version. TDE that blocks a downgrade is still named below, without its saving. */
        else if (fit.OverLimit is not null && (majorVersion >= 15 || tdeDbNames is not { Count: > 0 }))
        {
            recommendations.Add(OverStandardLimit(fit, agDowngradeCaveat));
        }
        // SQL Server 2019 (major version 15) moved TDE to Standard Edition, so on 2019+ we give
        // version-appropriate guidance rather than a TDE-specific check.
        else if (majorVersion >= 15)
        {
            recommendations.Add(new FinOpsRecommendation
            {
                Category = "Licensing",
                Severity = "High",
                Confidence = hasAdvancedAg ? "Low" : "Medium",
                Finding = "Enterprise Edition may not be required",
                Detail = "Since SQL Server 2019, TDE, compression, partitioning, columnstore and most other former Enterprise-only features are in Standard Edition. " +
                         "Before downgrading, check whether any other Enterprise-only feature is in use, such as Always On availability groups with multiple secondaries." + fit.Note + agDowngradeCaveat,
                EstMonthlySavings = monthlyCost > 0 ? monthlyCost * 0.40m : null
            });
        }
        else if (tdeDbNames is null)
        {
            recommendations.Add(new FinOpsRecommendation
            {
                Category = "Licensing",
                Severity = "Low",
                Confidence = "Low",
                Finding = "Enterprise Edition: TDE use could not be checked",
                Detail = notCaptured is { Count: > 0 }
                    ? $"Whether every database uses Transparent Data Encryption (TDE) could not be checked, because the newest database configuration does not cover: {string.Join(", ", notCaptured.Take(20))}" +
                      (notCaptured.Count > 20 ? $" and {notCaptured.Count - 20} more" : "") +
                      ". On this version TDE needs Enterprise Edition, so check it before considering a downgrade." + agDowngradeCaveat
                    : "Whether a database uses Transparent Data Encryption (TDE) could not be checked, because no database configuration has been collected for this server. " +
                      "On this version TDE needs Enterprise Edition, so check it before considering a downgrade. Enable the database_config collector to have it checked here." +
                      agDowngradeCaveat
            });
        }
        else if (tdeDbNames.Count == 0)
        {
            // Pre-2019: only TDE is checked, so the other Enterprise-only features keep the confidence down.
            recommendations.Add(new FinOpsRecommendation
            {
                Category = "Licensing",
                Severity = "High",
                Confidence = hasAdvancedAg ? "Low" : "Medium",
                Finding = hasAdvancedAg
                    ? "Enterprise Edition: review Availability Group requirements before downgrading"
                    : "Enterprise Edition: no database uses TDE (no other feature was checked)",
                Detail = "No database uses Transparent Data Encryption (TDE), and no other feature was checked. Resource Governor or online index operations " +
                         "can also need Enterprise on this version, so check your workload against Standard Edition before downgrading to save on licensing." +
                         fit.Note + agDowngradeCaveat,
                EstMonthlySavings = monthlyCost > 0 ? monthlyCost * 0.40m : null
            });
        }
        else
        {
            recommendations.Add(new FinOpsRecommendation
            {
                Category = "Licensing",
                Severity = "Low",
                Confidence = "High",
                Finding = "TDE in use: Enterprise Edition downgrade blocker",
                Detail = $"The following databases use Transparent Data Encryption: {string.Join(", ", tdeDbNames.Take(20))}" +
                         (tdeDbNames.Count > 20 ? $" and {tdeDbNames.Count - 20} more" : "") +
                         ". TDE must be removed before downgrading to Standard Edition."
            });

            // Check 10: license cost impact estimate (only when features ARE in use).
            var cores = licensedCores ?? LicensedCores.For(cpuCount, null, null, null);
            if (fit.OverLimit is not null)
            {
                recommendations.Add(OverStandardLimit(fit, agDowngradeCaveat));
            }
            else if (cores.Count > 0)
            {
                var monthlySavings = cores.Count * 5000m / 12m;
                recommendations.Add(new FinOpsRecommendation
                {
                    Category = "Licensing",
                    Severity = "Low",
                    Confidence = "Low",
                    Finding = $"Enterprise to Standard would save ~${monthlySavings:N0}/mo at list pricing ({cores.Count} {cores.Noun})",
                    Detail = "Based on about $5,000 per core per year between Enterprise and Standard list prices, and your licensing agreement changes the real figure. " +
                         "Check the Enterprise feature audit for downgrade blockers first." + cores.Note,
                    EstMonthlySavings = monthlySavings
                });
            }
        }

        return recommendations;
    }

    private static FinOpsRecommendation OverStandardLimit(StandardEditionFit fit, string agDowngradeCaveat) => new()
    {
        Category = "Licensing",
        Severity = "Low",
        Confidence = "High",
        Finding = StandardEditionFit.OverLimitFinding,
        Detail = fit.OverLimitDetail + agDowngradeCaveat
    };

    /// <summary>
    /// Builds the Compression-candidate recommendation (check 5) from the collected per-index snapshot, the stand-in for Lite's live <c>sys.partitions</c> scan:
    /// uncompressed (<c>data_compression_desc = 'NONE'</c>, which excludes columnstore) rowstore indexes and heaps above a reserved-size floor. Null when none qualify.
    /// </summary>
    public static FinOpsRecommendation? Compression(IEnumerable<IndexCleanupIndexInput> indexes)
    {
        var candidates = indexes
            .Where(i => string.Equals(i.DataCompressionDesc, "NONE", StringComparison.OrdinalIgnoreCase)
                && (i.ReservedMb ?? 0m) >= 1024m)
            .OrderByDescending(i => i.ReservedMb ?? 0m)
            .ToList();

        if (candidates.Count == 0)
        {
            return null;
        }

        var totalGb = candidates.Sum(c => c.ReservedMb ?? 0m) / 1024m;
        var topItems = candidates.Take(5)
            .Select(c => $"{(string.IsNullOrEmpty(c.DatabaseName) ? "" : c.DatabaseName + ".")}{c.SchemaName}.{c.TableName} ({(c.ReservedMb ?? 0m) / 1024m:N1}GB)")
            .ToList();

        return new FinOpsRecommendation
        {
            Category = "Storage",
            Severity = totalGb > 50 ? "High" : totalGb > 10 ? "Medium" : "Low",
            Confidence = "High",
            // #7690: words written out, a space before the unit, and the singular for one object.
            Finding = $"{candidates.Count} uncompressed {(candidates.Count == 1 ? "object" : "objects")} over 1 GB ({totalGb:N1} GB total)",
            Detail = $"Large uncompressed tables/indexes: {string.Join("; ", topItems)}" +
                     (candidates.Count > 5 ? $" and {candidates.Count - 5} more" : "") +
                     ". Consider PAGE or ROW compression to reduce storage and improve I/O."
        };
    }

    /// <summary>
    /// The CPU right-sizing recommendation for one utilization row, or <c>null</c> when it has nothing to say. A window with no CPU sample reads a P95 of 0, "idle" only because
    /// nothing was measured, so the advice follows the utilization row's no-verdict (<c>HasCpuSample</c> is false). The count the text prints is the vCores of the service objective
    /// on an Azure SQL Database, named "vCores" as the utilization card does, and the CPU count ("cores") on every other edition. Lite reads the same rule.
    /// </summary>
    public static FinOpsRecommendation? CpuRightSizing(UtilizationEfficiencyDto? util, decimal monthlyCost)
    {
        if (util == null || CpuRightSizingTargetCores(util) is not int targetCores)
            return null;

        var savingsPct = 1m - ((decimal)targetCores / util.CpuCount);
        var cpuNoun = ServerHardwareScope.CpuCoreNoun(util.EngineEdition);
        return new FinOpsRecommendation
        {
            Category = "Compute",
            Severity = util.P95CpuPct < 15 ? "High" : "Medium",
            Confidence = "Medium",
            Finding = $"CPU over-provisioned ({util.CpuCount} {cpuNoun}, P95 = {util.P95CpuPct:N1}%)",
            Detail = $"P95 CPU utilization is {util.P95CpuPct:N1}% (avg {util.AvgCpuPct:N1}%, max {util.MaxCpuPct}%) across {util.CpuCount} {cpuNoun}. " +
                     $"Consider reducing to ~{targetCores} {cpuNoun}.",
            EstMonthlySavings = monthlyCost > 0 ? monthlyCost * savingsPct * 0.60m : null
        };
    }

    /// <summary>The memory the compute row (<see cref="MemoryRightSizing"/>) advises keeping, and the floor of the prescriptive row.</summary>
    public static int MemoryRightSizingTargetMb(int p95Mb) => Math.Max(8192, p95Mb * 2);

    /// <summary>The memory the prescriptive row (<see cref="VmRightSizing"/>) advises keeping, or null when it advises nothing.</summary>
    public static int? VmMemoryTargetMb(int physMb, int p95MemMb, long memSampleCount)
    {
        if (physMb < 4096 || memSampleCount < 16) return null;
        var memRatio = (decimal)p95MemMb / physMb;
        if (memRatio >= 0.40m) return null;
        var targetMb = Math.Max(memRatio < 0.25m ? physMb / 4 : physMb / 2, MemoryRightSizingTargetMb(p95MemMb));
        return targetMb / 1024 < physMb / 1024 ? targetMb : null;
    }

    /// <summary>
    /// The memory twin of <see cref="PrescriptiveCpuRowWins"/>: the prescriptive row stands alone or replaces the compute row when it keeps
    /// MORE memory. At a tie the compute row stays.
    /// </summary>
    public static bool PrescriptiveMemoryRowWins(int? computeTargetMb, int prescriptiveTargetMb) =>
        computeTargetMb is not int compute || prescriptiveTargetMb > compute;

    /// <summary>The memory right-sizing advice: the 7-day P95 SQL Server memory against the physical RAM, or null when there are too few samples or the memory is already close to its use. The caller gates out an Azure SQL Database and a host of 8 GB or less.</summary>
    public static FinOpsRecommendation? MemoryRightSizing(UtilizationEfficiencyDto util, int p95Mb, long sampleCount, string window, decimal monthlyCost)
    {
        // Need ~16 samples to smooth a single-point anomaly without delaying the recommendation for hours.
        if (sampleCount >= 16)
        {
            var memRatio = (decimal)p95Mb / util.PhysicalMemoryMb;
            var targetMb = MemoryRightSizingTargetMb(p95Mb);
            // Compared in the whole GB the text prints, so the advice never reads "of 8GB RAM ... reducing to ~8GB".
            if (memRatio < 0.50m && targetMb / 1024 < util.PhysicalMemoryMb / 1024)
            {
                return new FinOpsRecommendation
                {
                    Category = "Memory",
                    Severity = memRatio < 0.30m ? "High" : "Medium",
                    Confidence = "Medium",
                    Finding = $"Memory over-provisioned (P95 SQL memory uses {PercentText.Of(memRatio)} of {util.PhysicalMemoryMb / 1024}GB RAM)",
                    Detail = $"P95 SQL Server memory from {window} is {p95Mb:N0} MB out of {util.PhysicalMemoryMb:N0} MB physical RAM ({PercentText.Of(memRatio)} utilization). " +
                             $"Consider reducing to ~{targetMb / 1024}GB.",
                    EstMonthlySavings = monthlyCost > 0 ? monthlyCost * (1m - (decimal)targetMb / util.PhysicalMemoryMb) * 0.30m : null
                };
            }
        }
        return null;
    }

    /// <summary>#7705: the one informational row an Availability Group secondary gets where the CPU and memory right-sizing rows would be. No savings figure.</summary>
    public static FinOpsRecommendation SecondaryReplicaSizing() => new()
    {
        Category = "Hardware",
        Severity = "Low",
        Confidence = "High",
        Finding = ProvisioningVerdict.NotJudgedSecondaryFinding,
        Detail = ProvisioningVerdict.NotJudgedSecondaryExplanation
    };

    /// <summary>#13432: the same one row for a server that was a secondary for only a part of the last 24 hours.</summary>
    public static FinOpsRecommendation RoleChangedSizing() => new()
    {
        Category = "Hardware",
        Severity = "Low",
        Confidence = "High",
        Finding = ProvisioningVerdict.NotJudgedRoleChangedFinding,
        Detail = ProvisioningVerdict.NotJudgedRoleChanged24HoursExplanation
    };

    /// <summary>The VM right-sizing advice: up to two rows, one for the cores and one for the memory, each only when its own prescription qualifies.
    /// On an Availability Group secondary (<paramref name="isAgSecondary"/>, #7705) neither row is given and one informational row stands in: the
    /// replica's load is only its work as a secondary, not the load it must carry after a failover.</summary>
    public static List<FinOpsRecommendation> VmRightSizing(decimal p95Cpu24h, string cpuWindow, int cpuCount, int physMb,
        int p95MemMb, long memSampleCount, string memWindow, decimal monthlyCost, bool includeCpuRow = true, bool isAgSecondary = false,
        bool includeMemoryRow = true)
    {
        if (isAgSecondary)
            return new List<FinOpsRecommendation> { SecondaryReplicaSizing() };

        var recommendations = new List<FinOpsRecommendation>();
        // CPU prescription: only if >= 4 cores. includeCpuRow is false when the compute row (or too short a window) already settled the CPU advice.
        if (includeCpuRow && VmCpuTargetCores(p95Cpu24h, cpuCount) is int targetCores)
        {
            recommendations.Add(new FinOpsRecommendation
            {
                Category = "Hardware",
                Severity = "Medium",
                Confidence = "Medium",
                Finding = $"CPU: reduce from {cpuCount} to {targetCores} logical CPUs (P95 CPU {p95Cpu24h:N1}%)",
                Detail = $"From {cpuWindow}, P95 CPU utilization was {p95Cpu24h:N1}%. " +
                         $"Current allocation of {cpuCount} logical CPUs can safely be reduced to {targetCores} logical CPUs.",
                EstMonthlySavings = monthlyCost > 0
                    ? monthlyCost * (1m - (decimal)targetCores / cpuCount) * 0.50m
                    : null
            });
        }

        // Memory prescription. includeMemoryRow is false when the compute row already settled the memory advice.
        if (includeMemoryRow && VmMemoryTargetMb(physMb, p95MemMb, memSampleCount) is int targetMb)
        {
            var memRatio = (decimal)p95MemMb / physMb;
            recommendations.Add(new FinOpsRecommendation
            {
                Category = "Hardware",
                Severity = "Medium",
                Confidence = "Medium",
                Finding = $"Memory: reduce from {physMb / 1024}GB to {targetMb / 1024}GB (P95 SQL memory uses {PercentText.Of(memRatio)})",
                Detail = $"P95 SQL Server memory from {memWindow} is {p95MemMb:N0} MB of {physMb:N0} MB physical RAM ({PercentText.Of(memRatio)}). " +
                         $"Reducing to {targetMb / 1024}GB would still leave headroom.",
                EstMonthlySavings = monthlyCost > 0
                    ? monthlyCost * (1m - (decimal)targetMb / physMb) * 0.30m
                    : null
            });
        }
        return recommendations;
    }

    /// <summary>The reserved-capacity advice for a stable CPU: an average above 20 with a variation under 0.3, or null.</summary>
    public static FinOpsRecommendation? ReservedCapacity(decimal avgCpu, decimal stddevCpu)
    {
        if (avgCpu > 20 && stddevCpu > 0)
        {
            var cv = stddevCpu / avgCpu;
            if (cv < 0.3m)
            {
                var confidence = cv < 0.15m ? "High" : "Medium";
                return new FinOpsRecommendation
                {
                    Category = "Cloud",
                    Severity = "Low",
                    Confidence = confidence,
                    Finding = $"Stable CPU utilization (avg {avgCpu:N1}%, CV {cv:N2}): reserved capacity candidate",
                    Detail = $"CPU utilization is consistently {avgCpu:N1}% with low variance (±{stddevCpu:N1}%). " +
                             "Reserved pricing typically saves 30-40% over pay-as-you-go for predictable workloads."
                };
            }
        }
        return null;
    }

    /// <summary>The dormant-database advice: the idle databases with their combined size, and the share of the monthly cost when the allocated total is known (0 means no share), or null when none is idle.</summary>
    public static FinOpsRecommendation? Dormant(IReadOnlyList<(string DatabaseName, decimal TotalSizeMb)> idleDbs, decimal allocatedTotalMb, decimal monthlyCost)
    {
        if (idleDbs.Count > 0)
        {
            var totalSizeGb = idleDbs.Sum(d => d.TotalSizeMb) / 1024m;
            var dbNames = string.Join(", ", idleDbs.Take(5).Select(d => d.DatabaseName));
            var costShare = 0m;
            if (monthlyCost > 0)
            {
                var totalMb = allocatedTotalMb;
                if (totalMb > 0)
                    costShare = (idleDbs.Sum(d => d.TotalSizeMb) / totalMb) * monthlyCost;
            }

            return new FinOpsRecommendation
            {
                Category = "Databases",
                Severity = idleDbs.Count >= 3 ? "High" : "Medium",
                Confidence = "High",
                Finding = string.Create(CultureInfo.InvariantCulture, $"{CountText.Plural(idleDbs.Count, "idle database")} consuming {totalSizeGb:N1}GB"),
                Detail = $"No query activity in 7 days: {dbNames}" +
                         (idleDbs.Count > 5 ? $" and {idleDbs.Count - 5} more" : "") +
                         ". Consider archiving or removing these databases.",
                EstMonthlySavings = costShare > 0 ? costShare : null
            };
        }
        return null;
    }

    /// <summary>The dev/test advice for the database names that match a dev or test pattern, or null when none do.</summary>
    public static FinOpsRecommendation? DevTest(IReadOnlyList<string> devDbs)
    {
        if (devDbs.Count > 0)
        {
            return new FinOpsRecommendation
            {
                Category = "Environment",
                Severity = "Medium",
                Confidence = "Low",
                Finding = $"{CountText.Plural(devDbs.Count, "possible dev/test database")} on production server",
                Detail = $"Databases matching dev/test patterns: {string.Join(", ", devDbs.Take(10))}" +
                         (devDbs.Count > 10 ? $" and {devDbs.Count - 10} more" : "") +
                         ". If these are non-production workloads, consider moving to a lower-cost tier or separate server."
            };
        }
        return null;
    }

    /// <summary>The maintenance-window advice for one job that ran long.</summary>
    public static FinOpsRecommendation MaintenanceJob(MaintenanceJobRun run)
    {
        var jobName = run.JobName;
        var avgDuration = run.AvgDurationSeconds;
        var maxDuration = run.MaxDurationSeconds;
        var avgHistorical = run.AvgHistoricalSeconds;
        var timesLong = run.TimesRanLong;
        return new FinOpsRecommendation
        {
            Category = "Maintenance",
            Severity = timesLong >= 5 ? "Medium" : "Low",
            Confidence = "High",
            Finding = $"{jobName} ran long {timesLong} times in 7 days",
            Detail = $"Average duration: {FormatDuration(avgDuration)}, max: {FormatDuration(maxDuration)}, " +
                     $"historical average: {FormatDuration(avgHistorical)}. " +
                     "Review whether this job's schedule or operations need tuning."
        };
    }

    /// <summary>The storage-tier advice for the databases whose average read latency is under 5 ms and write latency under 3 ms, or null when none qualify. The window and sample totals cover the qualifying databases only.</summary>
    public static FinOpsRecommendation? StorageTier(IEnumerable<StorageTierIo> rows) =>
        StorageTierFigures.Evaluate(rows) is { } text
            ? new FinOpsRecommendation { Category = "Storage", Severity = "Low", Confidence = "Medium", Finding = text.Finding, Detail = text.Detail }
            : null;
}
