/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Alerting;

/// <summary>Decides which investigation requests are resolved, for both stores (#14635).</summary>
public static class InvestigationResolution
{
    /// <summary>A linked alert. <paramref name="ServerName"/> is set only where the server id alone names no server (id 0).</summary>
    public readonly record struct Fire(
        Guid RequestId, int ServerId, string? ServerName, string Metric, DateTime AlertTime, string? ContextJson);

    /// <summary>A resolution row of the alert log. <paramref name="ServerName"/> follows the rule of <see cref="Fire"/>.</summary>
    public readonly record struct Clear(int ServerId, string? ServerName, DateTime AlertTime, string? ContextJson);

    /// <summary>
    /// The requests whose every fire has a later clear of the same server, metric and subject. A fire or a clear that names no
    /// subject matches on the metric alone.
    /// </summary>
    public static Guid[] Resolved(IEnumerable<Fire> fires, IEnumerable<Clear> clears)
    {
        var bySubject = new Dictionary<(int, string?, string Metric, string Subject), DateTime>();
        var wholeMetric = new Dictionary<(int, string?, string Metric), DateTime>();
        var anySubject = new Dictionary<(int, string?, string Metric), DateTime>();
        foreach (var clear in clears)
        {
            if (AlertResolutionRecords.ReadResolves(clear.ContextJson) is not { } metric)
            {
                continue;
            }

            var key = (clear.ServerId, clear.ServerName, metric);
            KeepLatest(anySubject, key, clear.AlertTime);
            if (AlertResolutionRecords.ReadResolvesSubject(clear.ContextJson) is { } subject)
            {
                KeepLatest(bySubject, (clear.ServerId, clear.ServerName, metric, subject), clear.AlertTime);
            }
            else
            {
                KeepLatest(wholeMetric, key, clear.AlertTime);
            }
        }

        return fires.GroupBy(fire => fire.RequestId).Where(request => request.All(IsCleared)).Select(request => request.Key).ToArray();

        bool IsCleared(Fire fire)
        {
            var key = (fire.ServerId, fire.ServerName, fire.Metric);
            return AlertResolutionRecords.ReadFiredSubject(fire.ContextJson) is { } subject
                ? IsLater(wholeMetric, key, fire.AlertTime)
                    || IsLater(bySubject, (fire.ServerId, fire.ServerName, fire.Metric, subject), fire.AlertTime)
                : IsLater(anySubject, key, fire.AlertTime);
        }
    }

    private static void KeepLatest<TKey>(Dictionary<TKey, DateTime> latest, TKey key, DateTime time)
        where TKey : notnull
    {
        if (!latest.TryGetValue(key, out var kept) || time > kept)
        {
            latest[key] = time;
        }
    }

    private static bool IsLater<TKey>(Dictionary<TKey, DateTime> latest, TKey key, DateTime time)
        where TKey : notnull =>
        latest.TryGetValue(key, out var cleared) && cleared > time;
}
