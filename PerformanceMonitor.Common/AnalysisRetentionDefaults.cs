/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>
/// The horizon analysis findings are kept for, named once so no edition carries a literal. It bounds <c>analysis_findings</c>
/// in the hot store, independent of Lite's parquet archive window (<c>RetentionService</c>).
/// <para>In Lite, <c>analysis_findings</c> is not archived and a size-triggered <c>ArchiveAllAndResetAsync</c> puts back the newest up
/// to a limit, so the scheduled cleanup is the only thing that removes a finding by age.</para>
/// <para>In Common because both SKUs and both test projects reference it, so cross-edition identity is a compile-time check.</para>
/// </summary>
internal static class AnalysisRetentionDefaults
{
    /// <summary>
    /// Cross-edition: the Darling service's daily purge uses the same horizon (<c>DarlingRetention.DataRetentionBaseDays</c>),
    /// and Darling.Tests pins them equal. A finding is kept as long as its metric data: one that outlives its
    /// evidence cannot be re-examined, and one that expires first leaves the evidence unexplained.
    /// </summary>
    internal const int FindingsRetentionDays = 30;
}
