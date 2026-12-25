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
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Google.Apis.Auth.OAuth2;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// CPU and memory of a Cloud SQL instance, or CPU of an AlloyDB one, from Google Cloud Monitoring (#13213), one row per minute on
/// <c>collect.pg_cpu_utilization</c>. Google gives no memory percentage for AlloyDB, so its <c>memory_percent</c> is NULL.
/// The window rules are those of <see cref="AzureMonitorCpuIngestor"/>.
/// </summary>
internal sealed class GoogleMonitorCpuIngestor
{
    /// <summary>How long a minute waits for its other figure. CPU and memory come from two requests, and either can be published later.</summary>
    internal static readonly TimeSpan HoldBack = TimeSpan.FromMinutes(10);

    private readonly NpgsqlDataSource _postgres;
    private readonly HttpClient _http;
    private readonly Func<Task<ITokenAccess>> _credential;
    private readonly ILogger? _logger;

    /// <summary>The clock, replaced by a test. Nothing in the service sets it.</summary>
    internal Func<DateTime> UtcNow { get; init; } = () => DateTime.UtcNow;

    public GoogleMonitorCpuIngestor(NpgsqlDataSource postgres, HttpClient http, Func<Task<ITokenAccess>> credential, ILogger? logger = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _http = http ?? throw new ArgumentNullException(nameof(http));
        _credential = credential ?? throw new ArgumentNullException(nameof(credential));
        _logger = logger;
    }

    public async Task<RdsIngestOutcome> IngestAsync(
        int serverId, string storageName, string? resourceName, bool isAlloyDb, CancellationToken cancellationToken)
    {
        if (GoogleCloudClient.Recheck(resourceName, isAlloyDb) is { } refusal)
        {
            throw new GoogleCloudPreconditionException(refusal);
        }

        var name = GoogleResourceSettings.Parse(resourceName)!;
        var now = UtcNow();
        var store = new RdsStorePhase(null);
        var watermark = await store.TimeAsync(() => AzureMonitorCpuIngestor.GetWatermarkAsync(_postgres, serverId, cancellationToken));
        var from = watermark ?? now - AzureMonitorCpuIngestor.FirstReadWindow;
        if (from < now - AzureMonitorCpuIngestor.MaxReadWindow)
        {
            from = now - AzureMonitorCpuIngestor.MaxReadWindow;
        }

        var client = new GoogleCloudClient(_http, _credential, GoogleCloudClient.RequestTimeout);
        var token = await client.GetTokenAsync(cancellationToken);

        async Task<Dictionary<DateTime, double>> ValuesAsync(string metric, Func<double, double> valueOf)
        {
            var series = await client.GetSeriesAsync(token, name.Project, GoogleCloudClient.FilterOf(name, metric), from, now, cancellationToken);
            var values = new Dictionary<DateTime, double>();
            foreach (var point in series.SelectMany(points => points).Where(p => p.Time > from && p.Value >= 0))
            {
                values[point.Time] = valueOf(point.Value);
            }

            return values;
        }

        Task<Dictionary<DateTime, double>> PercentsAsync(string metric) => ValuesAsync(metric, GoogleMonitorMetricsIngestor.Percent);

        List<PgCpuUtilizationCollector.Row> rows;
        if (isAlloyDb)
        {
            rows = Rows(await PercentsAsync("alloydb.googleapis.com/instance/cpu/average_utilization"), null, now);
        }
        else
        {
            var cpu = await PercentsAsync("cloudsql.googleapis.com/database/cpu/utilization");
            var memory = await PercentsAsync("cloudsql.googleapis.com/database/memory/utilization");
            var size = await ValuesAsync("cloudsql.googleapis.com/database/memory/quota", static bytes => bytes);
            rows = [.. Rows(cpu, memory, now).Select(row => size.TryGetValue(row.SampleTime, out var bytes) && bytes is > 0 and < long.MaxValue
                ? row with { MemoryTotalBytes = (long)bytes } : row)];
        }

        if (rows.Count == 0)
        {
            return RdsIngestOutcome.Read(0) with { StoreMs = store.ElapsedMs };
        }

        var written = await store.TimeAsync(() => RdsCopyWriter.WriteAsync(
            PgCpuUtilizationCollector.Instance, _postgres, _logger, serverId, storageName, rows, "CPU reading(s)", "Google Cloud Monitoring", cancellationToken,
            trailingDoubleColumn: "memory_percent", trailingDouble: row => row.MemoryPercent));
        return RdsIngestOutcome.Read(written) with { StoreMs = store.ElapsedMs };
    }

    /// <summary>One row per minute, oldest first. The next read starts at the newest stored minute, so a minute newer than the newest point of
    /// either figure waits for it, for at most <see cref="HoldBack"/>. A null <paramref name="memory"/> means the service has no such figure.</summary>
    internal static List<PgCpuUtilizationCollector.Row> Rows(
        IReadOnlyDictionary<DateTime, double> cpu, IReadOnlyDictionary<DateTime, double>? memory, DateTime now)
    {
        static DateTime NewestOf(IReadOnlyDictionary<DateTime, double> points) => points.Count == 0 ? DateTime.MinValue : points.Keys.Max();

        var minutes = new SortedSet<DateTime>(cpu.Keys);
        var complete = DateTime.MaxValue;
        if (memory is not null)
        {
            minutes.UnionWith(memory.Keys);
            complete = new[] { NewestOf(cpu), NewestOf(memory) }.Min();
        }

        return minutes.Where(minute => minute <= complete || minute < now - HoldBack)
            .Select(minute => new PgCpuUtilizationCollector.Row(
                minute, cpu.TryGetValue(minute, out var c) ? c : null, null, null, null,
                MemoryPercent: memory is not null && memory.TryGetValue(minute, out var m) ? m : null))
            .ToList();
    }
}
