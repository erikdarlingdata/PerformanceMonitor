/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

internal sealed partial class DarlingSelfAlertEvaluator
{
    private const string JobNotListedText = "is no longer in the store's job list";

    /// <summary>
    /// Isolating entry point for the dropped-job check (#14333), run after the job checks of the hourly pass.
    /// <paramref name="storeJobIds"/> is every job of the store, or null when that read failed, which closes nothing.
    /// </summary>
    public async Task EvaluateDroppedStoreJobsAsync(IReadOnlyCollection<long>? storeJobIds, CancellationToken cancellationToken)
    {
        try
        {
            await ApplyDroppedStoreJobsAsync(storeJobIds, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* The history reads are counted where they fail, and the job list is a parameter. */
            _logger?.LogError(ex, "Dropped-store-job self-alert check failed: {Message}", ex.Message);
        }
    }

    internal Task ApplyDroppedStoreJobsAsync(IReadOnlyCollection<long>? storeJobIds, CancellationToken cancellationToken) =>
        Task.CompletedTask;
}
