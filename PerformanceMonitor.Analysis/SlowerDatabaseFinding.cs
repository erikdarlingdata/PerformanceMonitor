/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The names behind <see cref="PgTargetFactKeys.ConfigSlowerDatabase"/> (#12050): one database of a server runs a statement much slower than the
/// fleet's other databases run the same statement. The decision is not here: the PostgreSQL arm of <c>get_query_fleet_summary</c> already makes it
/// (<c>PgFingerprintSignal</c> in the store project, which this shared project cannot reference), and the collector reads it through that arm's reader,
/// so the tool's <c>slower_than_median_x</c> and this fact agree by construction. What is here is the metadata the collector writes and the advice reads.
///
/// <para>Same statement in several databases is what a database-per-tenant server looks like, and one of them being slow while the others are not is
/// not the workload (the statement is the same) and not the server (the engine is shared), which leaves that database's own state: its statistics, its
/// bloat or its plan. The bars (2 times the median mean, 50 calls) are chosen, not measured. unmeasured: calibrate against the fired rate of the fact
/// before relying on them.</para>
/// </summary>
public static class SlowerDatabaseFinding
{
    /// <summary>The metadata key carrying how many fingerprints have a flagged database on the server.</summary>
    public const string StatementsKey = "statements";

    /// <summary>The metadata key carrying how many server and database entries are flagged across those fingerprints.</summary>
    public const string DatabasesKey = "databases";

    /// <summary>The metadata key carrying the worst entry's mean execution time in milliseconds.</summary>
    public const string MeanExecMsKey = "mean_exec_ms";

    /// <summary>The metadata key carrying the median mean execution time its fingerprint's entries have, in milliseconds.</summary>
    public const string MedianMeanExecMsKey = "median_mean_exec_ms";

    /// <summary>The metadata key carrying the worst entry's calls in the window.</summary>
    public const string CallsKey = "calls";

    /// <summary>The metadata key carrying how many entries the median was taken over.</summary>
    public const string ComparedEntriesKey = "compared_entries";

    /// <summary>The metadata key carrying the calls an entry needs to be flagged or to count towards the median.</summary>
    public const string MinCallsKey = "min_calls";

    /// <summary>The metadata key carrying the multiple of the median an entry's mean must reach.</summary>
    public const string MinRatioKey = "min_ratio";
}
