/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitorLite.Services;

/// <summary>#12908: a plan read cut by the budget. <see cref="Found"/> holds the plans that had arrived.</summary>
internal sealed class CutPlanReadException(IReadOnlyDictionary<long, string> found, Exception? inner = null)
    : OperationCanceledException("the plan read was cut", inner)
{
    internal IReadOnlyDictionary<long, string> Found { get; } = found;
}
