/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// The anomaly-detection seam the analysis service composes per engine (#3542). One method, the signature
/// <see cref="PgAnomalyDetector.DetectAnomaliesAsync"/> had, so the shared baseline MODEL (<c>SharedBaselineModelPinTests</c>) is untouched.
/// </summary>
public interface IAnomalyDetector
{
    /// <summary>Anomaly facts for the context's window against the server's own baselines, to be merged
    /// into the pass's fact list. Empty when the server has no baseline history yet.</summary>
    Task<List<Fact>> DetectAnomaliesAsync(AnalysisContext context);
}
