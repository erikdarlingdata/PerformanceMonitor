/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The viewer's read of the identity-epoch markers a window holds (#3653), through the Storage-side
/// <see cref="BaselineDiscontinuityReader"/> the service's trend tools also run, so the Performance Trends charts mark the
/// instants <c>get_query_duration_trend</c> lists under <c>discontinuities[]</c>. Lite's twin is
/// <c>LocalDataService.GetBaselineDiscontinuitiesAsync</c>.
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>
    /// The baseline discontinuities for <paramref name="serverId"/> inside [<paramref name="startUtc"/>,
    /// <paramref name="endUtc"/>] (naive UTC), oldest first, empty when none. One read per Performance Trends load serves the
    /// four charts, because the markers belong to the window and not to one series.
    /// </summary>
    public Task<IReadOnlyList<BaselineDiscontinuity>> GetBaselineDiscontinuitiesAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
        => BaselineDiscontinuityReader.ReadAsync(
            _dataSource, serverId, startUtc, endUtc, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
}
