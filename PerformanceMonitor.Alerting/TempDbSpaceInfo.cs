/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// The latest tempdb space snapshot for a server, used by the tempdb-space alert.
/// </summary>
public class TempDbSpaceInfo
{
    public double TotalReservedMb { get; set; }
    public double UnallocatedMb { get; set; }
    public double UserObjectReservedMb { get; set; }
    public double InternalObjectReservedMb { get; set; }
    public double VersionStoreReservedMb { get; set; }
    public int TopConsumerSessionId { get; set; }
    public double TopConsumerMb { get; set; }

    /// <summary>
    /// The tempdb ROWS files' growth CEILING in MB, <c>SUM(max_size)</c> over the data files (#2515).
    /// A positive value is a real cap. <c>-1</c> means at least one data file grows without limit. <c>0</c> means
    /// the snapshot predates the column. The last two take the same denominator, so <see cref="CapacityMb"/>
    /// tests for a positive value rather than for -1.
    /// </summary>
    public double MaxSizeMb { get; set; }

    /// <summary>
    /// The <c>collection_time</c> of the <c>tempdb_stats</c> row this snapshot was read from, or null when the host
    /// has none. This is the tempdb Space alert's persistence-gate observation identity (#3653), the twin of
    /// <c>AlertServerSnapshot.CpuSampleTimeUtc</c>. The gate counts consecutive breaching SAMPLES, but the sweep runs
    /// every 30 s and the collector lands a row about once a minute, so without it a re-read row counts as two
    /// observations and <c>AlertEngine.TempDbSpaceBreachSamples</c> is reached inside 90 s on one sample.
    /// <para>Null (the deprecated Dashboard's read, test fixtures) degrades the gate to counting SWEEPS, which is
    /// weaker persistence but still fires. Silence is the failure a monitoring product cannot tell from health.</para>
    /// </summary>
    public DateTime? CollectionTimeUtc { get; set; }

    /* ---- The tempdb LOG (#8881). Every member is nullable: NULL means the snapshot has no measurement of it (a row
       stored before the log columns existed, an engine whose view or function is missing or refused). It never means
       zero, and the TempDB Log Space alert treats a null used percent as "nothing to judge". ---- */

    /// <summary>The log file's total size in MB (<c>tempdb.sys.dm_db_log_space_usage</c>).</summary>
    public double? LogTotalMb { get; set; }

    /// <summary>The log space in use, in MB.</summary>
    public double? LogUsedMb { get; set; }

    /// <summary>The log space in use, as a percent of the log file (0 to 100). The figure the TempDB Log Space alert judges.</summary>
    public double? LogUsedPercent { get; set; }

    /// <summary><c>log_reuse_wait_desc</c> for tempdb: what the log is waiting on before it can reuse space.</summary>
    public string? LogReuseWaitDesc { get; set; }

    /// <summary><c>log_truncation_holdup_reason</c> from <c>sys.dm_db_log_stats(2)</c>; NULL where the function is missing or refused.</summary>
    public string? LogTruncationHoldupReason { get; set; }

    /// <summary>The session of the oldest active tempdb transaction. Captured only while the log is 50 percent used or more.</summary>
    public int? HolderSessionId { get; set; }

    public string? HolderLoginName { get; set; }

    public string? HolderProgramName { get; set; }

    /// <summary>When the holder's transaction began, UTC.</summary>
    public DateTime? HolderBeginTimeUtc { get; set; }

    public long? HolderLogBytesUsed { get; set; }

    public long? HolderLogBytesReserved { get; set; }

    /// <summary>How much tempdb the files hold RIGHT NOW — reserved plus unallocated, both from
    /// <c>dm_db_file_space_usage</c>, which reports the files as currently allocated.</summary>
    public double AllocatedMb => TotalReservedMb + UnallocatedMb;

    /// <summary>
    /// The denominator <see cref="ReservedPercent"/> divides by: the ceiling where there is one, the current
    /// allocation where there is not.
    /// <para>The ceiling and not the allocation (#2515): against the allocation the percentage measures distance
    /// to the next autogrow. On Azure SQL Database tempdb starts small, so one <c>#temp</c> table takes the ratio from
    /// 3% to 96% with a 16 GB per-file cap untouched. Against the ceiling it means distance to where tempdb cannot
    /// grow, on every engine. A size floor was rejected: it would silence a genuinely full large tempdb and redefine
    /// "small" for on-prem and RDS targets.</para>
    /// <para>The larger of the two wins, since a cap edited below the current file size would report over 100%.</para>
    /// </summary>
    public double CapacityMb => MaxSizeMb > 0 ? Math.Max(MaxSizeMb, AllocatedMb) : AllocatedMb;

    /// <summary>
    /// <see cref="TotalReservedMb"/> as a share of <see cref="CapacityMb"/>. RESERVED space is what the collector's
    /// numerator measures, so the name says so (#3144).
    /// <para>Reserved is the right basis for an exhaustion alarm: a reserved page is committed and cannot be handed
    /// to anything else, and a sort or hash spill reserves more than it fills and reserves it first. A used figure is
    /// not cheaply available: <c>dm_db_file_space_usage</c> has no used-pages column, and
    /// <c>dm_db_partition_stats.used_page_count</c> covers user objects only, missing internal objects and the version store.</para>
    /// <para>The name is a label that must keep agreeing with the numerator. Every rendered label says "reserved",
    /// and <c>TempDbReservedLabelProvenanceTests</c> fails when a label and the numerator disagree in either direction.</para>
    /// </summary>
    public double ReservedPercent => CapacityMb > 0
        ? TotalReservedMb / CapacityMb * 100
        : 0;
}
