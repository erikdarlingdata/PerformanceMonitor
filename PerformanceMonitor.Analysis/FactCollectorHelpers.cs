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

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Pure fact-shaping helpers shared by Dashboard's SqlServerFactCollector and Lite's DuckDbFactCollector, so both
/// emit and group facts identically. They operate only on the collected <see cref="Fact"/> list and
/// <see cref="AnalysisContext"/>.
/// </summary>
public static class FactCollectorHelpers
{
    /// <summary>
    /// The SERVER_HARDWARE fact from the newest <c>server_properties</c> row, or null with no CPU count. Readers treat an
    /// absent fact as not collected.
    /// <para>On Azure SQL DB (<paramref name="hardwareIsTheHosts"/>) the stored ratio, memory, socket and core columns
    /// describe the host, so none are carried. <paramref name="cpuCount"/> is the service objective's
    /// <c>vcore_count</c>, not stored <c>cpu_count</c> (visible schedulers, can be higher). It is 0, so no fact, for DTU
    /// and elastic pool objectives. It rides as <c>cpu_count</c> and <c>vcore_count</c>, and the presence of
    /// <c>vcore_count</c> tells MAXDOP advice it is on an Azure SQL Database (<c>FactRemediation.MaxdopBasisFrom</c>).</para>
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
    /// Aggregates over query_snapshots that place the captured PAGELATCH_UP waits by database: wait_resource is
    /// <c>database_id:file_id:page_id</c>, and 2 is tempdb. The ids stay text, so a malformed resource cannot fail a cast.
    /// </summary>
    public const string PageLatchUpDatabaseColumns = @"COUNT(CASE WHEN wait_type = 'PAGELATCH_UP' AND wait_resource LIKE '2:%:%' THEN 1 END) AS pagelatch_up_tempdb_count,
    COUNT(CASE WHEN wait_type = 'PAGELATCH_UP' AND wait_resource LIKE '%:%:%' AND wait_resource NOT LIKE '2:%' THEN 1 END) AS pagelatch_up_other_count,
    MIN(CASE WHEN wait_type = 'PAGELATCH_UP' AND wait_resource LIKE '%:%:%' AND wait_resource NOT LIKE '2:%' THEN split_part(wait_resource, ':', 1) END) AS pagelatch_up_other_min_id,
    MAX(CASE WHEN wait_type = 'PAGELATCH_UP' AND wait_resource LIKE '%:%:%' AND wait_resource NOT LIKE '2:%' THEN split_part(wait_resource, ':', 1) END) AS pagelatch_up_other_max_id";

    /// <summary>
    /// Reads <see cref="PageLatchUpDatabaseColumns"/> from <paramref name="firstOrdinal"/> on. Adds nothing when no capture named a page.
    /// The database id is set only when the waits outside tempdb are all in one database.
    /// </summary>
    public static void AddPageLatchUpDatabases(Dictionary<string, double> metadata, System.Data.Common.DbDataReader reader, int firstOrdinal)
    {
        var tempdb = Convert.ToInt64(reader.GetValue(firstOrdinal), CultureInfo.InvariantCulture);
        var other = Convert.ToInt64(reader.GetValue(firstOrdinal + 1), CultureInfo.InvariantCulture);
        if (tempdb + other == 0) return;

        metadata["pagelatch_up_tempdb_count"] = tempdb;
        metadata["pagelatch_up_other_count"] = other;
        if (other > 0
            && reader.GetString(firstOrdinal + 2) is var id
            && id == reader.GetString(firstOrdinal + 3)
            && int.TryParse(id, NumberStyles.None, CultureInfo.InvariantCulture, out var databaseId))
            metadata["pagelatch_up_other_database_id"] = databaseId;
    }

    /// <summary>
    /// Groups general lock waits (X, U, IX, SIX, BU, IU, UIX and so on) into one "LCK" fact, keeping LCK_M_S and LCK_M_IS
    /// (RCSI signal), LCK_M_RS_*, RIn_* and RX_* (serializable) and SCH_M (keyed by <see cref="WaitFactKey"/>, #7178)
    /// separate. Constituent times stay in metadata as "{type}_ms". The grouped Value is the sum (#3538): all wait facts
    /// of a pass share one denominator.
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
    /// #7895: the busiest blocking bucket by rate, between the largest full <see cref="PeakBucketHours"/> bucket and the
    /// clipped tail of <paramref name="tailBucketHours"/>, each divided by its <see cref="CoveredHours"/>. Higher rate
    /// wins, bigger count breaks a tie, a count of 0 means no bucket. Returns rate, that count and its hours.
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
    /// Maps a wait type to its fact family key, mirroring <see cref="GroupParallelismWaits"/>,
    /// <see cref="GroupGeneralLockWaits"/>, <see cref="IsGeneralLockWait"/> and <see cref="WaitFactKey"/> (#7178). Others
    /// map to themselves. <see cref="AnomalyIncidentReconciler"/> folds ANOMALY_WAIT_PROFILE into its driver's family.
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
