/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>
/// The horizon analysis findings are kept for, named once so no edition carries it as a literal.
///
/// <para>This is not the parquet archive horizon. Lite's <c>RetentionService</c> owns the archive's rolling window. This
/// bounds <c>analysis_findings</c> in the hot store, and the two are independent: the findings sweep is gated on the
/// DuckDB handle the cleanup needs, not on the archive being configured.</para>
///
/// <para><c>analysis_findings</c> is not in <c>ArchiveService.ArchivableTables</c>, so without a scheduled cleanup a
/// size-triggered <c>ArchiveAllAndResetAsync</c> wipes the whole DuckDB, losing every finding rather than only aged ones.</para>
///
/// <para>It lives in Common because findings are not a collector, so <c>CollectorScheduleDefaults</c> has no entry for them.
/// Common is the one assembly both SKUs' consumers and both test projects reference and grant internals to, so the
/// cross-edition identity is a compile-time assertion.</para>
/// </summary>
internal static class AnalysisRetentionDefaults
{
    /// <summary>
    /// 30 days, and cross-edition: the Darling service's daily purge uses the same horizon
    /// (<c>DarlingRetention.DataRetentionBaseDays</c>). Darling.Tests sees both symbols and pins them equal.
    ///
    /// <para>A finding is kept as long as the metric data it was drawn from. One that outlives its evidence cannot be
    /// re-examined, and one that expires first leaves the evidence unexplained.</para>
    /// </summary>
    internal const int FindingsRetentionDays = 30;
}
