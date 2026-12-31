/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Common;

/// <summary>
/// The FinOps provisioning verdict for one server, one predicate both apps call.
/// <para>Never test total over target server memory on its own: it converges at 1.0 on a warm instance, so every server would read
/// under-provisioned (#2246). The thresholds come from fleet distributions with no grant pressure in them, so only the tests
/// show the memory term can fire.</para>
/// <para>Pressure outranks idleness: <see cref="Evaluate"/> tests under-provisioning first, since a CPU-quiet server can still
/// queue for workspace memory.</para>
/// </summary>
public static class ProvisioningVerdict
{
    /// <summary>Sustained CPU at or above this p95 is under-provisioned. Fleet max p95 is 51.0.</summary>
    public const decimal HighCpuP95Percent = 85m;

    /// <summary>Below this average CPU, with <see cref="IdleMaxCpuPercent"/> also satisfied, a server is a
    /// downsizing candidate.</summary>
    public const decimal IdleAvgCpuPercent = 15m;

    /// <summary>An idle server must also never have spiked past this. Guards against averaging away a
    /// short daily peak that the smaller instance would not survive.</summary>
    public const decimal IdleMaxCpuPercent = 40m;

    /// <summary>Worker-thread saturation. The Full Dashboard's view has always carried this term and the
    /// app copies dropped it, so a genuinely worker-starved server was invisible to them (#2246).</summary>
    public const double HighWorkerRatio = 0.8;

    /// <summary>A server using more than this share of its workspace-memory grant target is not idle, no
    /// matter how quiet its CPU looks. Fleet max is 18.8%.</summary>
    public const decimal IdleGrantUtilizationPercent = 50m;

    /// <summary>The fewest CPU samples a window must hold before it gets any verdict (#6139). Twelve is an hour of the
    /// collector's five-minute cadence: a server that came back from a long gap with six samples is not called anything yet.
    /// The one place the number lives; every verdict site passes its sample count to <see cref="Evaluate"/>.</summary>
    public const long MinSamples = 12;

    /// <summary>Stolen memory (total server memory not in the buffer pool) at or above this share is memory pressure, not spare
    /// memory (#6139): a buffer pool that is a small share of physical RAM because the rest is stolen has nothing to give back.
    /// The one place the number lives. It is also where the Stolen Mem % figure starts to read amber.</summary>
    public const decimal HighStolenMemoryPercent = 60m;

    /// <summary>A chosen value, not a measured one (#6646): the share of the memory basis the buffer pool must hold for a RIGHT_SIZED
    /// sentence to call memory "well-utilized". It decides wording only, never the verdict.</summary>
    public const double WellUtilizedBufferPoolPercent = 50.0;

    /// <summary>Too few CPU samples in the window to say (<see cref="MinSamples"/>).</summary>
    public const string NotEnoughData = "NOT_ENOUGH_DATA";

    /// <summary>What a grid cell shows for <see cref="NotEnoughData"/>, where the row carries no sample count.</summary>
    public const string NotEnoughDataShortLabel = "not enough data yet";

    /// <summary>What a Server Inventory Status cell shows for a server with no verdict at all: the last 24 hours hold no CPU sample
    /// to judge it by. The Viewer and Lite both show it, so the cell is never empty.</summary>
    public const string NotCollectedLabel = "Not collected";

    /// <summary>The tooltip on a Status cell that reads <see cref="NotCollectedLabel"/>: what was not collected, and over what window.</summary>
    public const string NoStatusNote = "No CPU sample in the last 24 hours";

    /// <summary>What a Server Inventory Health cell shows in place of a score for a server whose Status holds a verdict. A score needs
    /// a CPU sample and a memory sample in the last 24 hours; a verdict needs only the CPU sample, so this server lacks the memory
    /// sample.</summary>
    public const string NoMemorySampleLabel = "No memory sample";

    /// <summary>The tooltip on a Health cell that reads <see cref="NoMemorySampleLabel"/>.</summary>
    public const string NoMemorySampleNote = "No health score: the last 24 hours hold no memory sample";

    /// <summary>The tooltip on a Health cell that reads <see cref="NotCollectedLabel"/>: the server has no verdict either, so the
    /// last 24 hours hold no CPU sample.</summary>
    public const string NoCpuSampleHealthNote = "No health score: the last 24 hours hold no CPU sample";

    /// <summary>The words a Server Inventory Health cell shows in place of a score, for the Viewer and Lite alike: which input the
    /// score lacks. With no verdict that is the CPU sample (<see cref="NotCollectedLabel"/>, the Status cell's words); beside a
    /// verdict it is the memory sample (<see cref="NoMemorySampleLabel"/>).</summary>
    public static string NoHealthScoreLabel(string? provisioningStatus) =>
        string.IsNullOrEmpty(provisioningStatus) ? NotCollectedLabel : NoMemorySampleLabel;

    /// <summary>The tooltip on the words <see cref="NoHealthScoreLabel"/> returns: the one cause that applies to the server.</summary>
    public static string NoHealthScoreNote(string? provisioningStatus) =>
        string.IsNullOrEmpty(provisioningStatus) ? NoCpuSampleHealthNote : NoMemorySampleNote;

    /// <summary>What a Server Inventory Status or Health cell shows for a server with no value when the read of the collected
    /// metrics failed: the store may hold a value, and this read could not say. Never <see cref="NotCollectedLabel"/>, which is
    /// a statement about the server.</summary>
    public const string CouldNotReadLabel = "Could not read";

    /// <summary>The tooltip on a cell that reads <see cref="CouldNotReadLabel"/>.</summary>
    public const string CouldNotReadNote = "The collected metrics could not be read from the store. The log has the reason, and the next read tries again";

    /// <summary>What the verdict badge shows for <see cref="NotEnoughData"/>: "not enough data yet (6 samples)".</summary>
    public static string NotEnoughDataLabel(long samples) =>
        string.Create(System.Globalization.CultureInfo.CurrentCulture, $"{NotEnoughDataShortLabel} ({samples:N0} {(samples == 1 ? "sample" : "samples")})");

    /// <summary>The words a screen shows for a verdict token: "No Data" for none, "N/A" for a logical server's master, "not enough data yet
    /// (6 samples)" for <see cref="NotEnoughData"/> (the short form when <paramref name="samples"/> is null), else the token in sentence case.
    /// One place, so the Viewer, Lite and the web page read alike (#6139).</summary>
    public static string StatusLabel(string? status, long? samples = null) =>
        string.IsNullOrEmpty(status) ? "No Data"
        : status == NotApplicable ? NotApplicableLabel
        : status == NotJudgedSecondary ? NotJudgedSecondaryLabel
        : status == NotJudgedRoleChanged ? NotJudgedRoleChangedLabel
        : status == NotEnoughData ? (samples is long n ? NotEnoughDataLabel(n) : NotEnoughDataShortLabel)
        : SentenceCase(status);

    /* RIGHT_SIZED reads "Right sized". */
    private static string SentenceCase(string token) =>
        string.Concat(token[..1].ToUpperInvariant(), token[1..].Replace('_', ' ').ToLowerInvariant());

    /// <summary>The sentence shown beside <see cref="NotEnoughData"/>.</summary>
    public static string NotEnoughDataExplanation(long samples) =>
        string.Create(System.Globalization.CultureInfo.CurrentCulture,
            $"The last 24 hours hold {samples:N0} CPU {(samples == 1 ? "sample" : "samples")}; a verdict needs at least {MinSamples:N0}.");

    /// <summary>Stolen memory: (total server memory - buffer pool) / total server memory, in percent; 0 when there is no total.</summary>
    public static decimal StolenMemoryPercent(double totalServerMemoryMb, double bufferPoolMb) =>
        totalServerMemoryMb > 0 ? (decimal)((totalServerMemoryMb - bufferPoolMb) / totalServerMemoryMb * 100.0) : 0m;

    /// <summary>The tooltip for a Stolen Mem % figure that reads amber or red, so a coloured figure says why; empty when it is not.</summary>
    /// <param name="stolen">The memory sample the Stolen Mem % figure comes from.</param>
    /// <param name="engineEdition">The target's engine edition, when known.</param>
    /// <param name="culture">The culture the figures are written in: the current culture for a desktop tooltip (so it matches the tile beside it), the invariant culture for MCP text.</param>
    public static string StolenMemoryNote(StolenMemory stolen, int? engineEdition, IFormatProvider culture) =>
        !StolenMemoryIsHigh(stolen, engineEdition)
            ? ""
            : string.Create(culture,
                $"{stolen.Percent:0.#}% of the memory SQL Server holds is outside the buffer pool (plans, grants, other caches). Amber from {HighStolenMemoryPercent:N0}%, red above 85%.");

    /// <summary>#13443: puts the age of an old memory reading before <paramref name="reason"/>, the verdict's sentence. An empty reason is a window
    /// with no verdict: the age still shows. <paramref name="oldReadingUtc"/> is null when the window holds a memory reading.</summary>
    public static string WithStaleMemoryNote(string reason, DateTime? oldReadingUtc)
    {
        if (oldReadingUtc is not DateTime at) return reason;
        var note = string.Create(System.Globalization.CultureInfo.InvariantCulture,
            $"No memory was collected in the last 24 hours: the memory figures are from {at:yyyy-MM-dd HH:mm} UTC");
        return reason.Length == 0 ? note + "." : note + " and did not decide this verdict. " + reason;
    }

    /// <summary>Over-provisioned: a downsizing candidate.</summary>
    public const string OverProvisioned = "OVER_PROVISIONED";

    /// <summary>Neither idle enough to shrink nor under pressure.</summary>
    public const string RightSized = "RIGHT_SIZED";

    /// <summary>Under pressure on CPU, workspace memory, or worker threads.</summary>
    public const string UnderProvisioned = "UNDER_PROVISIONED";

    /// <summary>No service objective to resize: a logical server's <c>master</c> database.</summary>
    public const string NotApplicable = "NOT_APPLICABLE";

    /// <summary>What the verdict badge shows for <see cref="NotApplicable"/>.</summary>
    public const string NotApplicableLabel = "N/A";

    /// <summary>The sentence shown beside <see cref="NotApplicable"/>.</summary>
    public const string NotApplicableExplanation = "A logical server's master database has no service objective to resize.";

    /// <summary>An Availability Group secondary replica (#7705): its own load shows only its work as a secondary, so it is not judged from it.</summary>
    public const string NotJudgedSecondary = "NOT_JUDGED_SECONDARY";

    /// <summary>What the verdict badge and grid cell show for <see cref="NotJudgedSecondary"/>.</summary>
    public const string NotJudgedSecondaryLabel = "Not judged (secondary replica)";

    /// <summary>The sentence shown beside <see cref="NotJudgedSecondary"/>.</summary>
    public const string NotJudgedSecondaryExplanation =
        "This server is a secondary replica, so its load shows only its work as a secondary. Size it with the primary, for the load it must carry after a failover.";

    /// <summary>The headline of the one informational recommendation row a secondary replica gets in place of the CPU and memory right-sizing rows.</summary>
    public const string NotJudgedSecondaryFinding = "Availability Group secondary replica: not right-sized from its own load";

    /// <summary>A trend day, or the last 24 hours, with the secondary role and another one (#13432): part of the load is a secondary's, so it sizes nothing.</summary>
    public const string NotJudgedRoleChanged = "NOT_JUDGED_ROLE_CHANGED";

    /// <summary>What a grid cell shows for <see cref="NotJudgedRoleChanged"/>.</summary>
    public const string NotJudgedRoleChangedLabel = "Not judged (replica role changed)";

    /// <summary>The sentence shown beside <see cref="NotJudgedRoleChanged"/> on a trend day.</summary>
    public const string NotJudgedRoleChangedExplanation =
        "This server was a secondary replica for only a part of this day, so the day's load does not size it.";

    /// <summary>The sentence shown beside <see cref="NotJudgedRoleChanged"/> for the last 24 hours.</summary>
    public const string NotJudgedRoleChanged24HoursExplanation =
        "This server was a secondary replica for only a part of the last 24 hours, so their load does not size it.";

    /// <summary>The headline of the one informational recommendation row such a server gets in place of the CPU and memory right-sizing rows.</summary>
    public const string NotJudgedRoleChangedFinding = "Availability Group replica role changed in the last 24 hours: not right-sized from its load";

    /// <summary>What separates the roles in a read's roles column.</summary>
    public const char RoleSeparator = '|';

    /// <summary>The replica roles a trend day or the last 24 hours hold, joined by <see cref="RoleSeparator"/>, as the verdict reads them. No stored role is neither.</summary>
    public static (bool IsSecondary, bool RoleChanged) DayRole(string? roles)
    {
        var all = (roles ?? "").Split(RoleSeparator, StringSplitOptions.RemoveEmptyEntries);
        var secondary = Array.Exists(all, IsSecondaryReplicaRole);
        var changed = secondary && !Array.TrueForAll(all, IsSecondaryReplicaRole);
        return (secondary && !changed, changed);
    }

    /// <summary>The Availability Group replica role the collector stores for a secondary replica, or the one of a server that is a secondary
    /// through a distributed group (<see cref="DistributedGroupRole.SecondaryRole"/>, #13748).</summary>
    public static bool IsSecondaryReplicaRole(string? agReplicaRole) =>
        string.Equals(agReplicaRole?.Trim(), "Secondary", StringComparison.OrdinalIgnoreCase)
        || string.Equals(agReplicaRole?.Trim(), DistributedGroupRole.SecondaryRole, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// The verdict for one server over one window. A logical server's <c>master</c>
    /// (<see cref="ServerHardwareScope.IsLogicalServerMaster"/>) is <see cref="NotApplicable"/> whatever it measured.
    /// </summary>
    /// <param name="avgCpuPercent">Mean SQL Server CPU over the window.</param>
    /// <param name="maxCpuPercent">Peak SQL Server CPU over the window.</param>
    /// <param name="p95CpuPercent">95th-percentile SQL Server CPU over the window.</param>
    /// <param name="maxGrantWaiters">Peak resource semaphore <c>waiter_count</c>.</param>
    /// <param name="grantTimeouts">Grant timeouts over the window (delta).</param>
    /// <param name="forcedGrants">Forced grants over the window (delta).</param>
    /// <param name="grantUtilizationPercent">Peak granted-over-target workspace memory, percent.</param>
    /// <param name="maxWorkers">Worker-thread ceiling. 0 or negative is unknown and cannot imply saturation.</param>
    /// <param name="currentWorkers">Latest workers in use. Null (Azure SQL Database) is unknown, never zero, and cannot imply
    /// saturation.</param>
    /// <param name="engineEdition">The target's engine edition, when known.</param>
    /// <param name="edition">The target's stored edition, when known.</param>
    /// <param name="isAgSecondary">An Availability Group secondary (#7705) gets <see cref="NotJudgedSecondary"/>.</param>
    /// <param name="replicaRoleChanged">A window with the secondary role and another one (#13432) gets <see cref="NotJudgedRoleChanged"/>.</param>
    public static string Evaluate(
        decimal avgCpuPercent,
        decimal maxCpuPercent,
        decimal p95CpuPercent,
        long maxGrantWaiters,
        long grantTimeouts,
        long forcedGrants,
        decimal grantUtilizationPercent,
        int maxWorkers,
        int? currentWorkers,
        int? engineEdition = null,
        string? edition = null,
        long? cpuSamples = null,
        StolenMemory? stolenMemory = null,
        bool isAgSecondary = false,
        bool replicaRoleChanged = false)
    {
        if (ServerHardwareScope.IsLogicalServerMaster(engineEdition, edition))
        {
            return NotApplicable;
        }

        if (replicaRoleChanged)
        {
            return NotJudgedRoleChanged;
        }

        /* #7705: a secondary replica's load is only what it does as a secondary, not what it must carry after a failover, so neither
           OVER_PROVISIONED nor UNDER_PROVISIONED from that load is true. The same role rule as the edition advice (#980). */
        if (isAgSecondary)
        {
            return NotJudgedSecondary;
        }

        /* #6139: a window with too few samples says nothing. Null is a caller that does not count samples (a unit test of the
           other rules); every production site passes its count. */
        if (cpuSamples is long counted && counted < MinSamples)
        {
            return NotEnoughData;
        }

        /* Any of these three is a query that asked for workspace memory and did not simply get it. They are
           counts of events, not levels, so there is no threshold to tune — and on a fleet with no memory
           pressure they are all zero, which is the point. */
        var memoryPressure = maxGrantWaiters > 0 || grantTimeouts > 0 || forcedGrants > 0;

        /* maxWorkers <= 0 means the sample never reported a ceiling. Unknown is not saturation: the same
           rule the collector gates follow, where an unclassified target must never be gated off by
           assumption. */
        var workerPressure = maxWorkers > 0
            && currentWorkers is int inUse
            && inUse / (double)maxWorkers > HighWorkerRatio;

        if (p95CpuPercent > HighCpuP95Percent || memoryPressure || workerPressure || StolenMemoryIsHigh(stolenMemory, engineEdition))
        {
            return UnderProvisioned;
        }

        if (avgCpuPercent < IdleAvgCpuPercent
            && maxCpuPercent < IdleMaxCpuPercent
            && grantUtilizationPercent < IdleGrantUtilizationPercent)
        {
            return OverProvisioned;
        }

        return RightSized;
    }

    /// <summary>Total server memory, as a percent of target, from which a high stolen share is memory pressure (#13260). Below it the
    /// server has memory it has not asked for yet.</summary>
    public const double MemoryInUsePercent = 90;

    /// <summary>Stolen memory is memory pressure: at or above <see cref="HighStolenMemoryPercent"/> (#6139), with total server memory at or
    /// above <see cref="MemoryInUsePercent"/> of target, or no known target. Never on an Azure SQL Database, whose memory figures
    /// describe the database's own limit and not a host's RAM.</summary>
    public static bool StolenMemoryIsHigh(StolenMemory? stolenMemory, int? engineEdition) =>
        stolenMemory is StolenMemory stolen
        && stolen.Percent >= HighStolenMemoryPercent
        && !(stolen.TargetMb > 0 && stolen.TotalMb * 100.0 < stolen.TargetMb * MemoryInUsePercent)
        && !ServerHardwareScope.HardwareIsTheHosts(engineEdition);

    /// <summary>
    /// Why <see cref="Evaluate"/> returned <see cref="UnderProvisioned"/>, in the operator's words. Derived beside the decision
    /// so the UI cannot explain a grant-pressure or worker verdict as a memory ratio the code does not check. Checked in the
    /// same order as <see cref="Evaluate"/>, so the reason names the condition that fired first.
    /// </summary>
    public static string UnderProvisionedReason(
        decimal p95CpuPercent,
        long maxGrantWaiters,
        long grantTimeouts,
        long forcedGrants,
        int maxWorkers,
        int? currentWorkers,
        StolenMemory? stolenMemory = null,
        int? engineEdition = null)
    {
        if (p95CpuPercent > HighCpuP95Percent)
        {
            return $"CPU p95 is {p95CpuPercent:N1}% (threshold: {HighCpuP95Percent:N0}%). "
                + "This server may need more CPU capacity.";
        }

        if (maxGrantWaiters > 0 || grantTimeouts > 0 || forcedGrants > 0)
        {
            static string Counted(long n, string noun) => $"{n} {noun}{(n == 1 ? "" : "s")}";
            return "Queries could not get the workspace memory they asked for: peak "
                + $"{Counted(maxGrantWaiters, "grant waiter")}, {Counted(grantTimeouts, "grant timeout")}, "
                + $"{Counted(forcedGrants, "forced grant")}. This server may need more memory.";
        }

        if (maxWorkers > 0 && currentWorkers is int inUse && inUse / (double)maxWorkers > HighWorkerRatio)
        {
            return $"Worker threads are near the limit: {inUse} of {maxWorkers} in use "
                + $"(threshold: {PercentText.Of(HighWorkerRatio)}). This server may need more CPU capacity.";
        }

        if (StolenMemoryIsHigh(stolenMemory, engineEdition))
        {
            return $"Memory is under pressure: stolen memory is {stolenMemory?.Percent:N0}% of total server memory (threshold: {HighStolenMemoryPercent:N0}%), "
                + "so the buffer pool's small share of RAM is not spare memory. This server may need more memory.";
        }

        /* Reachable only if a caller asks for a reason on inputs that are not under-provisioned. Say so
           rather than inventing a cause, which is the failure this method exists to end. */
        return "No under-provisioning condition is currently met.";
    }
}

/// <summary>One memory sample, or one day's averages, as the stolen-memory rule reads it.</summary>
/// <param name="TotalMb">Total server memory.</param>
/// <param name="TargetMb">Target server memory from the same sample or average; null or 0 is unknown.</param>
/// <param name="BufferPoolMb">The buffer pool.</param>
public readonly record struct StolenMemory(double TotalMb, double? TargetMb, double BufferPoolMb)
{
    /// <summary>The Stolen Mem % figure.</summary>
    public decimal Percent => ProvisioningVerdict.StolenMemoryPercent(TotalMb, BufferPoolMb);
}
