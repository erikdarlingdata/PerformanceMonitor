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

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Pure fact-shaping helpers shared by Dashboard's SqlServerFactCollector and Lite's DuckDbFactCollector, so both
/// emit and group facts identically. They operate only on the collected <see cref="Fact"/> list and
/// <see cref="AnalysisContext"/>.
/// </summary>
public static class FactCollectorHelpers
{
    /// <summary>
    /// Builds the SERVER_HARDWARE fact from the newest <c>server_properties</c> row, or null when there is no CPU count.
    /// Readers take the fact by key and treat an absent fact as not collected.
    ///
    /// <para>On an Azure SQL Database (<paramref name="hardwareIsTheHosts"/>) the stored <c>hyperthread_ratio</c>,
    /// <c>physical_memory_mb</c>, <c>socket_count</c> and <c>cores_per_socket</c> describe the host, not the database,
    /// so the fact carries none of them. It carries vCores instead: <paramref name="cpuCount"/> is the
    /// <c>vcore_count</c> parsed from the service objective, not the stored <c>cpu_count</c> (schedulers the database can
    /// see, which can be higher). It is 0 for an objective that names none (DTU model, elastic pool), which leaves no
    /// fact. The vCores ride as <c>cpu_count</c> and as <c>vcore_count</c>, the figure the recommended MAXDOP uses when
    /// there is no <c>cores_per_socket</c> (see <c>FactRemediation.MaxdopBasisFrom</c>).</para>
    /// </summary>
    public static Fact? BuildServerHardwareFact(
        AnalysisContext context, bool hardwareIsTheHosts, int cpuCount, int hyperthreadRatio, long physicalMemoryMb,
        int socketCount, int coresPerSocket, bool hadrEnabled)
    {
        if (cpuCount == 0)
            return null;

        var metadata = new Dictionary<string, double> { ["cpu_count"] = cpuCount };
        if (hardwareIsTheHosts)
        {
            metadata["vcore_count"] = cpuCount;
        }
        else
        {
            metadata["hyperthread_ratio"] = hyperthreadRatio;
            metadata["physical_memory_mb"] = physicalMemoryMb;
            metadata["socket_count"] = socketCount;
            metadata["cores_per_socket"] = coresPerSocket;
        }
        metadata["hadr_enabled"] = hadrEnabled ? 1 : 0;

        return new Fact
        {
            Source = "config",
            Key = "SERVER_HARDWARE",
            Value = cpuCount,
            ServerId = context.ServerId,
            Metadata = metadata
        };
    }

    /// <summary>
    /// RAM floor below which LPIM-off is not worth flagging — on a small buffer pool the OS paging
    /// SQL out is not the practical risk it is on a large dedicated host.
    /// </summary>
    public const long LpimAdvisoryMinPhysicalMemoryMb = 32 * 1024;

    /// <summary>
    /// Emits the advise-only server-health facts (IFI off, LPIM off, memory dumps) from the latest server_properties
    /// values. IFI emits whenever the value is known. LPIM emits only on non-Express editions with meaningful RAM, and
    /// scores 0 when on. <paramref name="hardwareIsTheHosts"/> leaves LPIM out on an Azure SQL Database, where
    /// <c>physical_memory_mb</c> is the host's. Dumps emit whenever the count is known.
    /// </summary>
    public static void EmitServerHealthFacts(
        AnalysisContext context, List<Fact> facts, string edition, long physicalMemMb,
        bool? lockPagesInMemory, bool? instantFileInit, int? memoryDumpCount,
        bool hardwareIsTheHosts = false)
    {
        var isExpress = edition.Contains("Express", StringComparison.OrdinalIgnoreCase);

        if (instantFileInit.HasValue)
        {
            facts.Add(new Fact
            {
                Source = "config",
                Key = "CONFIG_IFI_DISABLED",
                Value = instantFileInit.Value ? 1 : 0,
                ServerId = context.ServerId,
                Metadata = new Dictionary<string, double>
                {
                    ["instant_file_initialization_enabled"] = instantFileInit.Value ? 1 : 0
                }
            });
        }

        if (lockPagesInMemory.HasValue && !isExpress && !hardwareIsTheHosts && physicalMemMb >= LpimAdvisoryMinPhysicalMemoryMb)
        {
            facts.Add(new Fact
            {
                Source = "config",
                Key = "CONFIG_LPIM_DISABLED",
                Value = lockPagesInMemory.Value ? 1 : 0,
                ServerId = context.ServerId,
                Metadata = new Dictionary<string, double>
                {
                    ["lock_pages_in_memory"] = lockPagesInMemory.Value ? 1 : 0,
                    ["physical_memory_mb"] = physicalMemMb
                }
            });
        }

        if (memoryDumpCount.HasValue)
        {
            facts.Add(new Fact
            {
                Source = "config",
                Key = "SERVER_MEMORY_DUMPS",
                Value = memoryDumpCount.Value,
                ServerId = context.ServerId,
                Metadata = new Dictionary<string, double>
                {
                    ["memory_dump_count"] = memoryDumpCount.Value
                }
            });
        }
    }

    /// <summary>
    /// Groups general lock waits (X, U, IX, SIX, BU, IU, UIX, etc.) into one "LCK" fact. Individual facts stay for
    /// LCK_M_S and LCK_M_IS (RCSI signal), LCK_M_RS_*, LCK_M_RIn_*, LCK_M_RX_* (serializable signal), and LCK_M_SCH_M,
    /// keyed SCH_M by <see cref="WaitFactKey"/> before this runs (#7178). Constituent wait times stay in metadata as
    /// "{type}_ms" keys.
    ///
    /// <para>The grouped Value is the sum of the constituents' Values (#3538). Every wait fact in a pass is a fraction
    /// of the same denominator, so the sum is the grouped fraction whichever denominator the collector chose.</para>
    /// </summary>
    public static void GroupGeneralLockWaits(List<Fact> facts, AnalysisContext context)
    {
        var generalLocks = facts.Where(f => f.Source == "waits" && IsGeneralLockWait(f.Key)).ToList();
        if (generalLocks.Count == 0) return;

        var totalWaitTimeMs = generalLocks.Sum(f => f.Metadata.GetValueOrDefault("wait_time_ms"));
        var totalWaitingTasks = generalLocks.Sum(f => f.Metadata.GetValueOrDefault("waiting_tasks_count"));
        var totalSignalMs = generalLocks.Sum(f => f.Metadata.GetValueOrDefault("signal_wait_time_ms"));
        var avgMsPerWait = totalWaitingTasks > 0 ? totalWaitTimeMs / totalWaitingTasks : 0;
        var fractionOfPeriod = generalLocks.Sum(f => f.Value);

        var metadata = new Dictionary<string, double>
        {
            ["wait_time_ms"] = totalWaitTimeMs,
            ["waiting_tasks_count"] = totalWaitingTasks,
            ["signal_wait_time_ms"] = totalSignalMs,
            ["resource_wait_time_ms"] = totalWaitTimeMs - totalSignalMs,
            ["avg_ms_per_wait"] = avgMsPerWait,
            ["period_duration_ms"] = context.PeriodDurationMs,
            ["lock_type_count"] = generalLocks.Count
        };
        AddCoverageFraction(metadata, context);

        // Preserve individual constituent wait times for detailed analysis
        foreach (var lck in generalLocks)
            metadata[$"{lck.Key}_ms"] = lck.Metadata.GetValueOrDefault("wait_time_ms");

        // Remove individual facts, add grouped fact
        foreach (var lck in generalLocks)
            facts.Remove(lck);

        facts.Add(new Fact
        {
            Source = "waits",
            Key = "LCK",
            Value = fractionOfPeriod,
            ServerId = context.ServerId,
            Metadata = metadata
        });
    }

    /// <summary>
    /// Groups all CX* parallelism waits (CXPACKET, CXCONSUMER, CXSYNC_PORT, etc.) into one "CXPACKET" fact. Individual
    /// wait times stay in metadata.
    /// </summary>
    public static void GroupParallelismWaits(List<Fact> facts, AnalysisContext context)
    {
        var cxWaits = facts.Where(f => f.Source == "waits" && f.Key.StartsWith("CX", StringComparison.Ordinal)).ToList();
        if (cxWaits.Count <= 1) return;

        var totalWaitTimeMs = cxWaits.Sum(f => f.Metadata.GetValueOrDefault("wait_time_ms"));
        var totalWaitingTasks = cxWaits.Sum(f => f.Metadata.GetValueOrDefault("waiting_tasks_count"));
        var totalSignalMs = cxWaits.Sum(f => f.Metadata.GetValueOrDefault("signal_wait_time_ms"));
        var avgMsPerWait = totalWaitingTasks > 0 ? totalWaitTimeMs / totalWaitingTasks : 0;
        // Sum of the constituents' fractions — same denominator, see GroupGeneralLockWaits (#3538 A2).
        var fractionOfPeriod = cxWaits.Sum(f => f.Value);

        var metadata = new Dictionary<string, double>
        {
            ["wait_time_ms"] = totalWaitTimeMs,
            ["waiting_tasks_count"] = totalWaitingTasks,
            ["signal_wait_time_ms"] = totalSignalMs,
            ["resource_wait_time_ms"] = totalWaitTimeMs - totalSignalMs,
            ["avg_ms_per_wait"] = avgMsPerWait,
            ["period_duration_ms"] = context.PeriodDurationMs
        };
        AddCoverageFraction(metadata, context);

        // Preserve individual constituent wait times for detailed analysis
        foreach (var cx in cxWaits)
            metadata[$"{cx.Key}_ms"] = cx.Metadata.GetValueOrDefault("wait_time_ms");

        foreach (var cx in cxWaits)
            facts.Remove(cx);

        facts.Add(new Fact
        {
            Source = "waits",
            Key = "CXPACKET",
            Value = fractionOfPeriod,
            ServerId = cxWaits[0].ServerId,
            Metadata = metadata
        });
    }

    /// <summary>
    /// Stamps <c>coverage_fraction</c>, the observed share of the nominal window the fact's Value was divided over, when
    /// the collector stamped one (#3538). It is not named <c>observed_duration_ms</c> because
    /// <c>FactAdvice.DominantLockMode</c> reads every non-standard <c>*_ms</c> key on the LCK fact as a lock mode. The
    /// divisor is <c>period_duration_ms × coverage_fraction</c>. Omitted for a collector that never stamped coverage.
    /// </summary>
    public static void AddCoverageFraction(Dictionary<string, double> metadata, AnalysisContext context)
    {
        if (context.Coverage is { } coverage)
            metadata["coverage_fraction"] = coverage.Fraction;
    }

    /// <summary>The width of the blocking peak bucket in hours, the grain the BLOCKING_EVENTS (10, 50) pair was
    /// measured on (#3871). Both collectors bucket with the same literal interval in their SQL.</summary>
    public const double PeakBucketHours = 4.0;

    /// <summary>
    /// #7895: the hours a bucket divides its events by: its own span clipped to the window end, at most the hours the
    /// collector observed in the window (<see cref="AnalysisContext.ObservedDurationMs"/>), and at least one, so a sliver
    /// of a tail bucket cannot turn one event into a storm. A collector gap caps a bucket's hours but never shrinks a
    /// bucket the collector saw end to end. A gap inside the peak bucket needs observed time per bucket (#8001).
    /// </summary>
    public static double CoveredHours(double spanHours, AnalysisContext context) =>
        Math.Max(1.0, Math.Min(spanHours, context.ObservedDurationMs / 3_600_000.0));

    /// <summary>
    /// #7895: the busiest blocking bucket by rate, from the two shapes a window-start origin produces: full buckets of
    /// <see cref="PeakBucketHours"/> (only the biggest count can win) and one clipped tail bucket of
    /// <paramref name="tailBucketHours"/>. Each count divides by the <see cref="CoveredHours"/> of its span. The higher
    /// rate wins, the bigger count breaks a tie. A count of 0 means no such bucket. Returns the rate, the winning
    /// bucket's count and the hours it divided by.
    /// </summary>
    public static (double EventsPerHour, long EventCount, double CoveredHours) PeakBucketRate(
        long peakFullBucketCount, long tailBucketCount, double tailBucketHours, AnalysisContext context)
    {
        var fullHours = CoveredHours(PeakBucketHours, context);
        var tailHours = CoveredHours(tailBucketHours, context);
        var fullRate = peakFullBucketCount / fullHours;
        var tailRate = tailBucketCount > 0 ? tailBucketCount / tailHours : 0.0;
        return tailRate > fullRate || (tailRate == fullRate && tailBucketCount > peakFullBucketCount)
            ? (tailRate, tailBucketCount, tailHours)
            : (fullRate, peakFullBucketCount, fullHours);
    }

    /// <summary>
    /// Maps a raw wait type to the family key its fact is grouped under, mirroring <see cref="GroupParallelismWaits"/>
    /// (CX* to CXPACKET), <see cref="GroupGeneralLockWaits"/> and <see cref="IsGeneralLockWait"/> (general lock modes to
    /// LCK) and <see cref="WaitFactKey"/> (LCK_M_SCH_M to SCH_M, #7178). Other wait types map to themselves.
    /// <see cref="AnomalyIncidentReconciler"/> uses it to fold an ANOMALY_WAIT_PROFILE into the wait finding of its
    /// dominant driver's family.
    /// </summary>
    public static string WaitFamilyKey(string waitType)
    {
        if (string.IsNullOrEmpty(waitType))
            return waitType ?? string.Empty;
        if (waitType.StartsWith("CX", StringComparison.Ordinal))
            return "CXPACKET";
        var factKey = WaitFactKey(waitType);
        if (IsGeneralLockWait(factKey))
            return "LCK";
        return factKey;
    }

    /// <summary>
    /// The key a raw <c>wait_type</c> is stored under on its wait fact (#7178). The engine names the schema-modification
    /// lock <c>LCK_M_SCH_M</c> but the scorer, the SCH_M advice card, the SCH_M to RUNNING_JOBS edge and the reconciler
    /// key on <c>SCH_M</c>, so the raw name must not reach <see cref="GroupGeneralLockWaits"/> and fold into LCK.
    /// </summary>
    public static string WaitFactKey(string waitType) =>
        string.Equals(waitType, "LCK_M_SCH_M", StringComparison.OrdinalIgnoreCase) ? "SCH_M" : waitType;

    /// <summary>
    /// True for general lock waits grouped into "LCK". Excludes reader locks (S, IS) and range locks (RS_*, RIn_*,
    /// RX_*). Schema-modification waits arrive keyed SCH_M (<see cref="WaitFactKey"/>), which is not a LCK_M_ name.
    /// </summary>
    public static bool IsGeneralLockWait(string waitType)
    {
        if (!waitType.StartsWith("LCK_M_", StringComparison.OrdinalIgnoreCase)) return false;

        // Keep individual: reader/writer locks
        if (waitType is "LCK_M_S" or "LCK_M_IS") return false;

        // Keep individual: range locks (serializable/repeatable read)
        if (waitType.StartsWith("LCK_M_RS_", StringComparison.OrdinalIgnoreCase) ||
            waitType.StartsWith("LCK_M_RIn_", StringComparison.OrdinalIgnoreCase) ||
            waitType.StartsWith("LCK_M_RX_", StringComparison.OrdinalIgnoreCase)) return false;

        // Everything else (X, U, IX, SIX, BU, IU, UIX, etc.) -> group
        return true;
    }
}
