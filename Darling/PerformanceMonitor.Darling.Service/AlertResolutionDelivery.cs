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
using PerformanceMonitor.Alerting;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// How one alert resolution is delivered (#5825), beside <see cref="AlertResolution"/>.
/// </summary>
/// <param name="ExternalSource">The external source the clear came from (#5654), so a mute rule scoped to it applies, else null.</param>
/// <param name="ClosePagerDuty">False when the caller closes the PagerDuty incident itself (the external alert drain).</param>
/// <param name="ContextJson">The history row's context to keep, or null.</param>
public sealed record AlertResolutionSendOptions(
    string? ExternalSource = null, bool ClosePagerDuty = true, string? ContextJson = null)
{
    /// <summary>An engine, PostgreSQL, custom or self-monitor clear: no source, PagerDuty closed here, no context.</summary>
    public static AlertResolutionSendOptions Default { get; } = new();
}

/// <summary>
/// Writes an alert resolution's history row and, when the store sends resolutions, posts the clear to the destinations
/// its delivered fire reached (#5825). A producer holding an <see cref="IAlertDeliverer"/> asks for this interface and
/// keeps the history-only row when it is absent.
/// </summary>
public interface IAlertResolutionSender
{
    /// <summary>Sends the clear where the setting says, then writes its history row. Never throws except for the
    /// caller's own cancellation: a failed send is recorded on the row, and the row write is failure-isolated.</summary>
    Task DeliverResolutionAsync(
        AlertResolution resolution, AlertResolutionSendOptions? options = null, CancellationToken cancellationToken = default);
}
