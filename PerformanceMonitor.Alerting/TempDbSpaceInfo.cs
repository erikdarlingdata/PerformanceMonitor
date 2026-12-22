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
    /// The <c>collection_time</c> of the <c>tempdb_stats</c> row read, the persistence gate's observation identity (#3653). The sweep is
    /// faster than
    /// the collector, so without it a re-read row counts as two samples. Null makes the gate count sweeps, which still fires.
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
    /// The <see cref="ReservedPercent"/> denominator: the ceiling where there is one, else the allocation (#2515). Against the allocation
    /// the
    /// percentage measures distance to the next autogrow, not to where tempdb cannot grow. The larger wins, since a cap below the file size
    /// would report over 100%. No size floor, which would silence a full large tempdb.
    /// </summary>
    public double CapacityMb => MaxSizeMb > 0 ? Math.Max(MaxSizeMb, AllocatedMb) : AllocatedMb;

    /// <summary>
    /// <see cref="TotalReservedMb"/> as a share of <see cref="CapacityMb"/> (#3144). Reserved, not used, is the right basis: a reserved
    /// page is
    /// committed and a spill reserves before it fills, and no cheap used figure covers internal objects and the version store. Every
    /// rendered label
    /// says "reserved" (<c>TempDbReservedLabelProvenanceTests</c>).
    /// </summary>
    public double ReservedPercent => CapacityMb > 0
        ? TotalReservedMb / CapacityMb * 100
        : 0;
}
