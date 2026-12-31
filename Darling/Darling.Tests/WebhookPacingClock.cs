/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using PerformanceMonitor.Notifications;

namespace Darling.Tests;

/// <summary>Runs a webhook service's pacing on a clock that each wait moves on at once, so spaced posts keep their slots and nothing really waits.</summary>
internal static class WebhookPacingClock
{
    public static WebhookAlertService OnAPacingClock(this WebhookAlertService service)
    {
        var gate = new object();
        var now = DateTime.UtcNow;
        service.PacingClock = () => { lock (gate) return now; };
        service.Delay = (wait, _) =>
        {
            lock (gate) now += wait;
            return Task.CompletedTask;
        };
        return service;
    }
}
