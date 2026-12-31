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
using System.Text;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Advice for the kernel-time family (#3691). Value-stated from the facts, with the counter-objective named on every
/// recommendation. Every block says the reading is <c>pg_stat_kcache</c>'s (per top-level statement, so background,
/// nested and untracked work are outside it) and that no core count is known, so cores busy is never a host CPU
/// percent. No <c>CREATE INDEX</c> text, and durability settings are not a lever. The <c>unavailable</c> card says
/// the extension is not measurable here, which must never read as "no CPU".
/// </summary>
public static partial class PgTargetAdvice
{
    /// <summary>The levers and their costs, stated once for the proxy, the anomaly and the compute-bound
    /// decomposition alike. The statement first — CPU is burned by statements, and <c>pg_stat_kcache</c> names them.</summary>
    private const string CpuBurnLevers =
        "Start with the statement: get_pg_kernel_stats ranks this window's statements by the CPU they burned (user and system " +
        "time from the kernel, not elapsed time), and get_pg_top_queries has the same query_id's text, calls and mean time, a " +
        "query that BURNS tops the first list and one that WAITS tops the second, so the two orderings differ on purpose. " +
        "Then the engine's CPU levers, each with its cost: max_parallel_workers_per_gather decides how many cores one query may " +
        "take, raising it makes that query faster and leaves fewer cores for everything else, lowering it does the reverse; " +
        "jit spends compile CPU on every eligible plan and pays it back only on long analytic statements, on a short-statement " +
        "OLTP workload it is CPU spent for nothing, on a reporting one turning it off costs the speedup; and a high plan-CPU " +
        "share means planning itself is the burn, prepared statements and plan_cache_mode are the levers there, at the cost " +
        "of the generic plan not fitting every parameter. No host CPU percent is known here: pg_stat_kcache counts CPU " +
        "seconds, not cores installed, so read the host's own metrics for the ceiling before adding cores.";

    private static partial AdviceBlock? ComposeKernel(string key, IReadOnlyDictionary<string, Fact> factsByKey) =>
        key switch
        {
            PgTargetFactKeys.CpuBurnCores => ComposeCpuBurnCores(factsByKey),
            PgTargetFactKeys.CpuDecomposition => ComposeCpuDecomposition(factsByKey),
            PgTargetFactKeys.HostDiskLow => ComposeHostDiskLow(factsByKey),
            PgTargetFactKeys.TlsCertificateExpiry => ComposeTlsCertificateExpiry(factsByKey),
            PgTargetFactKeys.HostMountLow => ComposeHostMountLow(factsByKey),
            PgTargetFactKeys.DiskFullForecast => ComposeDiskFullForecast(factsByKey),
            _ => null,
        };

    /// <summary>
    /// Advice for <c>PG_TLS_CERT_EXPIRY</c> (#12189): days left on the TLS certificate. Past <c>NotAfter</c> every
    /// client that verifies it fails to connect. PostgreSQL 10 and later re-reads the ssl files on SIGHUP, so the fix
    /// is a renewed certificate and a reload, with no restart.
    /// </summary>
    private static AdviceBlock ComposeTlsCertificateExpiry(IReadOnlyDictionary<string, Fact> facts)
    {
        var fact = KnobFact(facts, PgTargetFactKeys.TlsCertificateExpiry);

        const string Fix =
            "Install a renewed certificate and key where ssl_cert_file and ssl_key_file point, then reload the server: pg_ctl reload, or " +
            "SELECT pg_reload_conf() from a superuser session. PostgreSQL 10 and later re-reads the ssl files on SIGHUP, so no restart and no dropped " +
            "connection is needed (a session already open keeps the certificate it started with). If the certificate comes from a CA, renew it there first; " +
            "if it is self-signed, generate a new one with the same subject and give clients the new file when they pin it.";

        if (fact is null)
        {
            return new AdviceBlock(
                Headline: "The server's TLS certificate is close to expiry or expired",
                Investigation: "The certificate the server presents to the collector is within the warning window or past its end date. The date was not frozen into this finding: get_pg_server_config carries the newest certificate with the time it was seen.",
                Remediation: Fix);
        }

        if ((KnobMeta(fact, PgTargetScorer.TlsCertNotYetValidKey) ?? 0) > 0)
        {
            var starts = KnobMeta(fact, PgTargetScorer.TlsCertNotBeforeUnixKey) is { } beforeUnix
                ? System.DateTimeOffset.FromUnixTimeSeconds((long)beforeUnix).UtcDateTime.ToString("u", System.Globalization.CultureInfo.InvariantCulture)
                : "a later date";
            return new AdviceBlock(
                Headline: $"The server's TLS certificate is not valid yet (it starts {starts})",
                Investigation: $"The certificate the server presents to the collector has a start date of {starts}, which is still ahead. Every client that verifies the certificate refuses it until then, so those connections fail now, which is why this grades critical whatever the end date says. The usual causes are a server or CA clock that is behind, or a certificate issued with a future start.",
                Remediation: "Check the clock on the PostgreSQL host and on the certificate authority, and correct it if it is behind. If the clocks are right, issue a certificate whose start date has passed, install it where ssl_cert_file points, and reload the server (pg_ctl reload, or SELECT pg_reload_conf()).");
        }

        var days = fact.Value;
        var when = KnobMeta(fact, PgTargetScorer.TlsCertNotAfterUnixKey) is { } unix
            ? System.DateTimeOffset.FromUnixTimeSeconds((long)unix).UtcDateTime.ToString("u", System.Globalization.CultureInfo.InvariantCulture)
            : "an unknown date";
        var span = days <= 0
            ? $"expired on {when} ({System.Math.Max(0, (int)System.Math.Floor(-days))} day(s) ago)"
            : $"expires on {when}, in {System.Math.Max(0, (int)System.Math.Ceiling(days))} day(s)";
        var bars = $"The grade is a warning at {PgTargetScorer.TlsCertWarnDays:0} days or fewer and critical at {PgTargetScorer.TlsCertCriticalDays:0} or fewer and once expired, the bars Darling's own listener certificate uses (chosen, not measured, threshold_lineage = 0).";

        return new AdviceBlock(
            Headline: days <= 0
                ? $"The server's TLS certificate has expired ({when})"
                : $"The server's TLS certificate expires in {System.Math.Max(0, (int)System.Math.Ceiling(days))} day(s) ({when})",
            Investigation: $"The certificate the server presents to the collector {span}. Past that date every client that verifies the certificate fails to connect. {bars}",
            Remediation: Fix);
    }

    /// <summary>
    /// Advice for <c>PG_HOST_DISK_LOW</c> (#12100): free space on the mount that holds the data directory, read through system_stats. Names the
    /// get_pg_* tools that find what fills the volume, states the bar it was graded on and that the bar is chosen, not measured.
    /// </summary>
    private static AdviceBlock ComposeHostDiskLow(IReadOnlyDictionary<string, Fact> facts)
    {
        var fact = KnobFact(facts, PgTargetFactKeys.HostDiskLow);

        const string Where =
            "The mount that holds the data directory is running out of room, and PostgreSQL stops accepting writes when its volume is full. " +
            "Three things fill it: table and index growth (get_pg_table_bloat and get_pg_index_bloat show what a rebuild gives back), WAL kept for a " +
            "replication slot that is not consuming it (get_pg_replication_slots shows retained WAL per slot), and temp files from large sorts " +
            "(get_pg_log_events with family temp_file). get_pg_host_stats lists every mount with its free bytes. ";

        const string Fix =
            "Remove the cause before adding space: drop an inactive replication slot you do not need, or fix the standby that stopped " +
            "reading it, then look at the largest relations for bloat that a vacuum or a rebuild gives back. Growing the volume is the fast " +
            "lever and it keeps whatever is filling it in place. " + PgWalFileText.NeverDelete;

        if (fact is null)
        {
            return new AdviceBlock(
                Headline: "Free space on the data directory mount is low",
                Investigation: Where + "The reading was not frozen into this finding. get_pg_host_stats carries the newest free bytes with the time they were read.",
                Remediation: Fix);
        }

        var free = KnobBytes(fact.Value);
        var hasTotal = fact.Metadata.TryGetValue(PgTargetScorer.LocalStorageTotalBytesKey, out var total) && total > 0;
        var bar = hasTotal
            ? $"{PercentText.Of(PgTargetScorer.LocalStorageLowFreeShare)} of the {KnobBytes(total)} mount"
            : $"the {KnobBytes(PgTargetScorer.LocalStorageLowFreeBytes)} floor used when the total is not known";

        return new AdviceBlock(
            Headline: $"Free space on the data directory mount is low: {free} free",
            Investigation: Where + $"The newest reading is {free} free, under {bar}. Both bars are chosen, not measured (threshold_lineage = 0).",
            Remediation: Fix);
    }

    /// <summary>The metadata keys for the forecast's date (a <see cref="DateOnly.DayNumber"/>) and growth per day (#12770).</summary>
    public const string DiskForecastDayKey = "full_day_number";

    /// <summary>See <see cref="DiskForecastDayKey"/>.</summary>
    public const string DiskForecastGrowthKey = "growth_bytes_per_day";

    /// <summary>The start of the forecast's volume name for an RDS instance.</summary>
    public const string RdsStorageName = "RDS storage";

    /// <summary>The start of the forecast's volume name for an Azure server, whose limit is the point where it goes read-only.</summary>
    public const string AzureStorageName = "Azure storage";

    /// <summary>The start of the forecast's volume name for a Cloud SQL server.</summary>
    public const string GoogleStorageName = "Google Cloud storage";

    private static AdviceBlock ComposeDiskFullForecast(IReadOnlyDictionary<string, Fact> facts)
    {
        var fact = KnobFact(facts, PgTargetFactKeys.DiskFullForecast);
        const string Where =
            "PostgreSQL stops accepting writes when a volume it writes to is full. get_pg_capacity_forecast shows every volume's date and " +
            "the fastest growing databases, and get_pg_host_stats lists the mounts. ";
        const string Fix =
            "Find what is growing before the date: a replication slot that is not consuming WAL, table and index growth or bloat, or " +
            "temp files. Remove that cause, or add space to the volume while there is still time to plan it. " + PgWalFileText.NeverDelete;

        if (fact is null
            || !fact.Metadata.TryGetValue(DiskForecastDayKey, out var day)
            || !fact.Metadata.TryGetValue(DiskForecastGrowthKey, out var growth))
        {
            if (fact is not null && fact.Metadata.TryGetValue(PgTargetScorer.DiskForecastLowFreeBytesKey, out var left))
                return ComposeLowVolume(fact, left);
            return new AdviceBlock(Headline: "A volume is forecast to fill up", Investigation: Where, Remediation: Fix);
        }

        var date = DateOnly.FromDayNumber((int)day).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
        var volume = string.IsNullOrEmpty(fact.ObjectName) ? "A volume" : fact.ObjectName;
        if (volume.StartsWith(AzureStorageName, StringComparison.Ordinal))
        {
            return new AdviceBlock(
                Headline: $"{volume} is forecast to go read-only on {date}",
                Investigation: "An Azure server goes read-only at 95 percent used or under 5 GiB free, whichever comes first. get_pg_capacity_forecast shows the date and " +
                    $"the fastest growing databases. {volume} grows about {KnobBytes(growth)} a day, which reaches that point on {date}. " +
                    "The 30 day and 7 day bars are chosen, not measured (threshold_lineage = 0).",
                Remediation: Fix);
        }

        if (volume.StartsWith(GoogleStorageName, StringComparison.Ordinal))
        {
            return new AdviceBlock(
                Headline: $"{volume} is forecast to be full on {date}",
                Investigation: "Cloud SQL adds disk by itself when automatic storage increase is on, and Darling does not read that setting. When it is off, " +
                    $"an instance that runs out of storage is stopped and goes offline. {volume} grows about {KnobBytes(growth)} a day, which reaches the present size on {date}. " +
                    "The 30 day and 7 day bars are chosen, not measured (threshold_lineage = 0).",
                Remediation: "Check that automatic storage increase is on for the instance, and that its limit leaves room. " + Fix);
        }

        return new AdviceBlock(
            Headline: $"Volume {volume} is forecast to be full on {date}",
            Investigation: Where + $"{volume} grows about {KnobBytes(growth)} a day, which fills it on {date}. " +
                "The 30 day and 7 day bars are chosen, not measured (threshold_lineage = 0).",
            Remediation: Fix);
    }

    /// <summary>The forecast finding for a volume that is low or at its limit and has no date or growth to state (#13469).</summary>
    private static AdviceBlock ComposeLowVolume(Fact fact, double left)
    {
        var volume = string.IsNullOrEmpty(fact.ObjectName) ? "A volume" : fact.ObjectName;
        var azure = volume.StartsWith(AzureStorageName, StringComparison.Ordinal);
        var google = volume.StartsWith(GoogleStorageName, StringComparison.Ordinal);
        var limit = KnobBytes(fact.Metadata.GetValueOrDefault(PgTargetScorer.LocalStorageTotalBytesKey));
        var state = left <= 0
            ? azure ? "has reached its read-only point" : "is full"
            : azure ? $"is low: {KnobBytes(left)} left before it goes read-only" : $"is low: {KnobBytes(left)} free";
        var platform = azure ? "An Azure server goes read-only at 95 percent used or under 5 GiB free, whichever comes first. "
            : google ? "Cloud SQL adds disk by itself when automatic storage increase is on, and Darling does not read that setting. When it is off, " +
                "an instance that runs out of storage is stopped and goes offline. "
            : "An RDS instance that runs out of storage stops accepting connections and writes. ";

        return new AdviceBlock(
            Headline: $"{volume} {state}",
            Investigation: platform + $"The newest reading is {KnobBytes(left)} left of the {limit} limit. " +
                "get_pg_capacity_forecast shows the volume and the fastest growing databases. The bar is chosen, not measured (threshold_lineage = 0).",
            Remediation: (google ? "Check that automatic storage increase is on for the instance, and that its limit leaves room. " : string.Empty) +
                "Add storage first. Then find what uses the space: a replication slot that is not consuming WAL, table and index growth or bloat, or temp files.");
    }

    /// <summary>The metadata key that says how many tablespaces are known to live on the fact's subject mount (#12186).</summary>
    public const string HostMountHoldersKey = "holders";

    /// <summary>The metadata key for how many mounts of the host were graded, and how many of them are low (#12186).</summary>
    public const string HostMountsGradedKey = "mounts_graded";

    /// <summary>See <see cref="HostMountsGradedKey"/>.</summary>
    public const string HostMountsLowKey = "mounts_low";

    /// <summary>
    /// Advice for <c>PG_HOST_MOUNT_LOW</c> (#12186): a mount that is not the data directory's is running out of room.
    /// When no tablespace is known on it, the advice names a pg_wal or tablespace volume as the usual cause. The bars
    /// are the data directory fact's and are chosen, not measured.
    /// </summary>
    private static AdviceBlock ComposeHostMountLow(IReadOnlyDictionary<string, Fact> facts)
    {
        var fact = KnobFact(facts, PgTargetFactKeys.HostMountLow);

        const string Where =
            "A volume of this server's host other than the data directory's is running out of room. The usual cause is a separate pg_wal volume (a full pg_wal " +
            "volume ends in a PANIC and a server that will not start) or a tablespace volume. get_pg_disk_usage sizes pg_wal and the tablespaces, " +
            "get_pg_replication_slots shows WAL retained for a slot that is not consuming it, and get_pg_host_stats lists every mount with its free bytes. ";

        const string Fix =
            "For a pg_wal volume, remove what holds WAL back before adding space: drop an inactive replication slot you do not need, fix the standby or the " +
            "archive_command that stopped consuming it, and only then grow the volume. " + PgWalFileText.NeverDelete + " For a tablespace volume, look at the largest relations in it for bloat that " +
            "a vacuum or a rebuild gives back, or move a relation with ALTER TABLE ... SET TABLESPACE, which rewrites it under an ACCESS EXCLUSIVE lock.";

        if (fact is null)
        {
            return new AdviceBlock(
                Headline: "Free space on a mount of this server's host is low",
                Investigation: Where + "The reading was not frozen into this finding. get_pg_host_stats carries the newest free bytes of every mount with the time they were read.",
                Remediation: Fix);
        }

        var free = KnobBytes(fact.Value);
        var holders = KnobMeta(fact, HostMountHoldersKey) ?? 0;
        var subject = string.IsNullOrEmpty(fact.ObjectName) ? "a mount on this server's host" : holders > 0 ? fact.ObjectName : $"a mount on this server's host ({fact.ObjectName})";
        var hasTotal = fact.Metadata.TryGetValue(PgTargetScorer.LocalStorageTotalBytesKey, out var total) && total > 0;
        var bar = hasTotal
            ? $"{PercentText.Of(PgTargetScorer.LocalStorageLowFreeShare)} of the {KnobBytes(total)} mount"
            : $"the {KnobBytes(PgTargetScorer.LocalStorageLowFreeBytes)} floor used when the total is not known";

        var others = new StringBuilder();
        for (var i = 1; i < fact.Ranked.Count; i++)
            others.Append(i == 1 ? " Also low: " : ", ").Append(fact.Ranked[i].ObjectName).Append(" (").Append(KnobBytes(fact.Ranked[i].Value)).Append(" free)");
        if ((KnobMeta(fact, HostMountsLowKey) ?? 0) > fact.Ranked.Count)
            others.Append(", and more (get_pg_host_stats lists them)");
        if (others.Length > 0) others.Append('.');

        var graded = KnobMeta(fact, HostMountsGradedKey);
        var scope = graded is > 0 ? $" {graded:0} real file system mounts other than the data directory's were graded." : string.Empty;

        return new AdviceBlock(
            Headline: $"Free space on {subject} is low: {free} free",
            Investigation: Where + $"The newest reading of {subject} is {free} free, under {bar}. Both bars are chosen, not measured (threshold_lineage = 0)." + others + scope,
            Remediation: Fix);
    }

    /// <summary>
    /// <c>PG_CPU_BURN_CORES</c>: cores busy (peak, mean), the user/system and plan-CPU shares and the top statement,
    /// read off the fact. The <c>unavailable</c> shape says which reason. Base 0, so it roots no card and is reached
    /// by key through <c>get_analysis_facts</c> and <see cref="Static"/>.
    /// </summary>
    private static AdviceBlock ComposeCpuBurnCores(IReadOnlyDictionary<string, Fact> facts)
    {
        var burn = KnobFact(facts, PgTargetFactKeys.CpuBurnCores);

        if (burn is not null && (KnobMeta(burn, "unavailable") ?? 0) > 0)
        {
            var offered = (KnobMeta(burn, "reason_pg_stat_kcache_available") ?? 0) > 0;
            var reason = offered
                ? "the server offers pg_stat_kcache but it is created in no database the collector connected to: one CREATE EXTENSION pg_stat_kcache away, in the database whose statements should be measured"
                : "this server does not offer pg_stat_kcache at all (Aurora PostgreSQL does not ship it; a managed or self-hosted PostgreSQL without the package installed reads the same way)";
            return new AdviceBlock(
                Headline: "Kernel CPU per statement is not measurable on this server",
                Investigation:
                    $"pg_stat_kcache is not installed here, so no per-statement CPU time exists to sum: {reason}. No cores-busy figure is " +
                    "stated and nothing is graded: an absent instrument is not an idle server. The reading comes from pg_extension_availability, " +
                    "the daily capture of what this server has, could have and cannot have; it is read, not inferred from an empty table.",
                Remediation: offered
                    ? "CREATE EXTENSION pg_stat_kcache (it rides on pg_stat_statements, which must be in shared_preload_libraries) in the " +
                      "database whose statements should be measured; the collector picks the rows up on its next run and this family fills in. " +
                      "Until then: elapsed time per statement from get_pg_top_queries, which cannot separate burning from waiting."
                    : "Where the engine reports it, read CPU from the platform's own metrics (on Aurora, get_pg_cpu_utilization is the " +
                      "percent of the configured capacity ceiling); per-statement elapsed time is get_pg_top_queries, which cannot separate " +
                      "burning from waiting.");
        }

        if (burn is null || KnobMeta(burn, PgTargetScorer.KernelCoresBusyKey) is not { } cores)
        {
            return new AdviceBlock(
                Headline: "CPU burned by statements this window, in cores busy",
                Investigation:
                    "The window's user-plus-system-plus-plan CPU seconds per wall second across every statement pg_stat_kcache tracks " +
                    "(pg_kernel_stats, differenced per statement with stats_since honoured): cores busy. Context, not a finding: no core " +
                    "count is collected, so there is no percentage and no absolute bar, it is graded only by ANOMALY_PG_CPU_BURN against " +
                    "this server's own hour-of-week routine. Per top-level statement only: background processes, autovacuum and nested " +
                    "statements are outside the sum, so it is a floor on the host's CPU, never a host CPU percent.",
                Remediation: CpuBurnLevers);
        }

        var peak = KnobMeta(burn, PgTargetScorer.KernelCoresBusyPeakKey) ?? cores;
        var mean = KnobMeta(burn, PgTargetScorer.KernelCoresBusyMeanKey) ?? cores;
        var userShare = KnobMeta(burn, PgTargetScorer.KernelUserShareKey) ?? 0;
        var planShare = KnobMeta(burn, PgTargetScorer.KernelPlanCpuShareKey) ?? 0;
        var resets = KnobMeta(burn, "reset_count") ?? 0;
        var sb = new StringBuilder(640);
        sb.Append("Over the observed window this server's statements burned ").Append(Cores(cores))
          .Append(" busy on average (peaking at ").Append(Cores(peak)).Append(" in one collection interval, a per-collection mean of ")
          .Append(Cores(mean)).Append("), with ").Append(KnobPct(userShare)).Append(" of the execution CPU in user time and the rest in the kernel");
        if (planShare > 0)
            sb.Append("; planning was ").Append(KnobPct(planShare)).Append(" of all CPU counted");
        sb.Append(". ");
        AppendTopStatement(sb, burn);
        if (resets > 0)
            sb.Append("Statistics were reset ").Append(CountText.Plural((long)resets, "time")).Append(" inside the window, so the sums are a floor. ");
        sb.Append("Context, not a finding: no core count is collected for this server, so ").Append(Cores(peak))
          .Append(" busy is not a percentage of anything: it is graded only by ANOMALY_PG_CPU_BURN against this server's own hour-of-week " +
                  "routine. The figure is pg_stat_kcache's, per top-level statement: background processes, autovacuum and nested statements " +
                  "are outside it, so it is a floor on the host's CPU and never a host CPU percent.");

        return new AdviceBlock(
            Headline: $"CPU burn: {Cores(cores)} busy across the window, {Cores(peak)} at peak",
            Investigation: sb.ToString(),
            Remediation: CpuBurnLevers);
    }

    /// <summary>The top-statement sentence, shared by the proxy's block and the anomaly's.</summary>
    private static void AppendTopStatement(StringBuilder sb, Fact burn)
    {
        if (burn.QueryId is not { } topId) return;
        var share = KnobMeta(burn, PgTargetScorer.KernelTopQueryShareKey) ?? 0;
        sb.Append("Statement ").Append(topId.ToString(CultureInfo.InvariantCulture));
        if (!string.IsNullOrEmpty(burn.ObjectName))
            sb.Append(" in ").Append(burn.ObjectName);
        sb.Append(" burned ").Append(KnobPct(share)).Append(" of it: the CPU bad actor, ranked by kernel time, which is not the same " +
                  "ordering as the elapsed-time top statements. ");
    }

    /// <summary>
    /// <c>PG_CPU_DECOMPOSITION</c>: burning versus waiting as shares of observed backend time, which side dominates and
    /// whether the wait side rests on measured deltas or a sampling estimate. The informational base roots no card, and
    /// the co-fire that lifts it to 0.6 is read upstream from the fact's amplifier results.
    /// </summary>
    private static AdviceBlock ComposeCpuDecomposition(IReadOnlyDictionary<string, Fact> facts)
    {
        var split = KnobFact(facts, PgTargetFactKeys.CpuDecomposition);

        if (split is null || KnobMeta(split, PgTargetScorer.KernelBurnShareKey) is not { } burnShare)
        {
            return new AdviceBlock(
                Headline: "Burning versus waiting: how this window's backend time was spent",
                Investigation:
                    "CPU seconds the kernel charged to statements (pg_stat_kcache, per top-level statement) against the wait time the wait " +
                    "profile measured or estimated over the same window, each as a rate over its own source's observed time and then as " +
                    "shares of the two together: burn_share, wait_share and the IO wait's slice. Context, not a finding: a split is " +
                    "always worth reading and never alone a problem. It becomes a finding when one side holds at least four fifths and " +
                    "that side's own instrument fired: the CPU-burn anomaly for compute-bound, a named wait crossing its bar for wait-bound.",
                Remediation:
                    "Compute-bound: the statements (get_pg_kernel_stats, get_pg_top_queries) and the CPU levers on the PG_CPU_BURN_CORES card. " +
                    "Wait-bound: the wait cards and get_pg_wait_stats, the CPU is not the constraint, whatever the backends are queued on is.");
        }

        var waitShare = KnobMeta(split, PgTargetScorer.KernelWaitShareKey) ?? (1 - burnShare);
        var ioShare = KnobMeta(split, PgTargetScorer.KernelIoWaitShareKey) ?? 0;
        var cores = KnobMeta(split, PgTargetScorer.KernelCoresBusyKey) ?? 0;
        var waiting = KnobMeta(split, PgTargetScorer.KernelBackendsWaitingKey) ?? 0;
        var sampled = (KnobMeta(split, PgTargetScorer.KernelWaitIsSampledKey) ?? 0) >= 1.0;
        var computeBound = burnShare >= PgTargetScorer.CpuDecompositionDominantShare;
        var waitBound = waitShare >= PgTargetScorer.CpuDecompositionDominantShare;

        var sb = new StringBuilder(640);
        sb.Append("Of this window's backend time, ").Append(KnobPct(burnShare)).Append(" was burning CPU (").Append(Cores(cores))
          .Append(" busy, from pg_stat_kcache) and ").Append(KnobPct(waitShare)).Append(" was waiting (")
          .Append(waiting.ToString("0.##", CultureInfo.InvariantCulture)).Append(" backend-equivalents parked");
        if (ioShare > 0)
            sb.Append(", ").Append(KnobPct(ioShare)).Append(" of the whole on IO waits");
        sb.Append("). ");
        sb.Append(sampled
            ? "The wait side is estimated from sampling (pg_wait_sampling: backend-samples times the sampling period), so it cannot see a " +
              "wait shorter than the period and counts per backend-sample; the CPU side is the kernel's measured time. "
            : "The wait side is the engine's measured wait time (pg_wait_stats deltas); the CPU side is the kernel's measured time. ");
        sb.Append(computeBound
            ? "Compute-bound: the backends were running, not queued, adding wait tuning here would move nothing; the statements burning " +
              "the cores are the lever, and whether the host has more cores to give is not known from this reading. "
            : waitBound
                ? "Wait-bound: the backends were parked, not running, the CPU is not the constraint, and the wait cards name what is. "
                : "Mixed: neither side holds four fifths, so both the statements and the waits are worth a look before either is blamed. ");
        sb.Append("Context, not a finding on its own: the split becomes a finding only when the dominant side's own instrument fired in the same window.");

        var headline = computeBound
            ? $"Compute-bound: {KnobPct(burnShare)} of backend time was burning CPU ({Cores(cores)} busy)"
            : waitBound
                ? $"Wait-bound: {KnobPct(waitShare)} of backend time was waiting ({waiting.ToString("0.##", CultureInfo.InvariantCulture)} backends parked)"
                : $"Burning {KnobPct(burnShare)} versus waiting {KnobPct(waitShare)} of backend time this window";

        return new AdviceBlock(
            Headline: headline,
            Investigation: sb.ToString(),
            Remediation: computeBound
                ? CpuBurnLevers
                : "Read the wait side first: get_pg_wait_stats for the profile and the PG_WAIT_* cards for the named waits that fired, each " +
                  "names PostgreSQL's own lever for that wait with its cost. CPU levers (parallelism, jit) would change nothing here: the " +
                  "backends were not running. If the IO slice is the bulk of the waiting, the buffer-cache and checkpoint cards carry the " +
                  "sizing arithmetic.");
    }

    /// <summary>The static block for <c>ANOMALY_PG_CPU_BURN</c> — the source sentence the composed block keeps. Built on
    /// first use, not as a <c>static readonly</c> initializer: it concatenates <c>s_anomalyHedge</c> from another partial
    /// file, and C# leaves cross-file static initialization order unspecified (the write family's note records the
    /// trap). One instance, so <c>ReferenceEquals</c> still tells "fell back" from "composed".</summary>
    private static AdviceBlock CpuBurnStatic => s_cpuBurnStatic ??= new(
        Headline: "CPU burned by statements ran well above this server's normal for this time of week",
        Investigation:
            "The window's peak cores busy: user-plus-system-plus-plan CPU seconds per wall second across every statement pg_stat_kcache " +
            "tracks, from pg_kernel_stats differenced per statement with stats_since honoured, was judged against this server's " +
            "hour-of-week baseline of the same rate over the last 30 days, and the window's MEAN had to clear the same gate, so this is " +
            "cores busy for much of the window, not one hot minute. No core count is known here: this is a deviation from the server's " +
            "own routine, not a percentage of its capacity." + s_anomalyHedge,
        Remediation: CpuBurnLevers);

    private static AdviceBlock? s_cpuBurnStatic;

    /* The ANOMALY_PG_CPU_BURN arm of ComposeAnomaly delegates here (PgTargetAdvice.Anomaly.cs), so
       the anomaly's prose lives with its family and the shared prefix routing never reaches a SQL Server composer. */
    private static partial AdviceBlock? ComposeCpuBurnAnomaly(IReadOnlyDictionary<string, Fact> factsByKey)
    {
        var fallback = CpuBurnStatic;
        if (!factsByKey.TryGetValue(PgTargetFactKeys.AnomalyCpuBurn, out var fact))
            return fallback;

        var block = ComposeDeviation(fact, fallback, "CPU burn", "peak_cores_busy", v => Cores(v) + " busy");
        if (ReferenceEquals(block, fallback)) return block;

        /* The centre the detector divided by: the robust median when the bucket had one, else the mean — the same
           choice ComposeDeviation's prose makes, so the two numbers in one paragraph are one number. */
        var sb = new StringBuilder(320);
        var ratio = KnobMeta(fact, "baseline_ratio");
        var median = KnobMeta(fact, "baseline_median");
        var centre = median is > 0 ? median : KnobMeta(fact, "baseline_mean");
        if (ratio is > 0 && centre is > 0)
            sb.Append(" That is ").Append(KnobNum(ratio.Value)).Append("× the ").Append(Cores(centre.Value))
              .Append(" this server routinely keeps busy at this hour of the week");
        var mean = KnobMeta(fact, "mean_cores_busy");
        if (mean is > 0)
            sb.Append(ratio is > 0 ? ", and the window's mean was " : " The window's mean was ").Append(Cores(mean.Value)).Append(" busy.");
        else if (ratio is > 0)
            sb.Append('.');

        var burn = KnobFact(factsByKey, PgTargetFactKeys.CpuBurnCores);
        if (burn is not null && (KnobMeta(burn, "unavailable") ?? 0) == 0)
        {
            var userShare = KnobMeta(burn, PgTargetScorer.KernelUserShareKey);
            if (userShare is not null)
                sb.Append(' ').Append(KnobPct(userShare.Value)).Append(" of the execution CPU was user time. ");
            else
                sb.Append(' ');
            AppendTopStatement(sb, burn);
        }
        sb.Append(" How many cores this server has is not known from this reading: ").Append(Cores(KnobMeta(fact, "peak_cores_busy") ?? 0))
          .Append(" busy may be a fraction of a large host or all of a small one; the host's own metrics answer that.");

        return block with { Investigation = block.Investigation + sb.ToString().TrimEnd() };
    }

    private static string Cores(double cores) =>
        cores.ToString("0.##", CultureInfo.InvariantCulture) + (cores == 1 ? " core" : " cores");
}
