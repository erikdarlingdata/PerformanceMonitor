/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Net.Http;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Azure.Core;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// Storage, IOPS, connection, credit and replication lag figures of an Azure Database for PostgreSQL flexible server, or the like of
/// an Azure HorizonDB cluster and its read-write node, from Azure Monitor into <c>collect.pg_instance_metrics</c>. Each run stores the newest one-minute average of each metric under Azure's own name.
/// </summary>
internal sealed class AzureMonitorMetricsIngestor
{
    /// <summary>How far back each read looks. Azure can publish some of these metrics minutes late.</summary>
    internal static readonly TimeSpan ReadWindow = TimeSpan.FromMinutes(15);

    /// <summary>The metrics asked for, and their units. For one that a server lacks (CPU credits outside the Burstable tier, replica lag
    /// without a replica) Azure answers 200 with points that have no average, so one request asks for all of them.</summary>
    internal static readonly IReadOnlyList<(string Name, string Unit)> Metrics =
    [
        ("storage_free", "bytes"),
        ("storage_used", "bytes"),
        ("txlogs_storage_used", "bytes"),
        ("storage_percent", "percent"),
        ("disk_iops_consumed_percentage", "percent"),
        ("disk_bandwidth_consumed_percentage", "percent"),
        ("iops", "count"),
        ("read_iops", "count"),
        ("write_iops", "count"),
        ("disk_queue_depth", "count"),
        ("active_connections", "count"),
        ("cpu_credits_remaining", "count"),
        ("cpu_credits_consumed", "count"),
        ("physical_replication_delay_in_seconds", "seconds"),
    ];

    /// <summary>The HorizonDB metrics that Azure splits by node. A metric with no one-minute grain (MaximumConnections, DatabaseSize) fails
    /// the whole request, so neither list has one.</summary>
    internal static readonly IReadOnlyList<(string Name, string Unit)> HorizonDbNodeMetrics =
    [
        ("ActiveConnections", "count"),
        ("PageReadIops", "count"),
        ("PageReadThroughput", "bytes_per_second"),
        ("BufferPoolCacheHitRatio", "percent"),
        ("SsdCacheHitRatio", "percent"),
    ];

    /// <summary>The HorizonDB metrics of the whole cluster, which refuse a role filter.</summary>
    internal static readonly IReadOnlyList<(string Name, string Unit)> HorizonDbClusterMetrics =
    [
        ("StorageUsed", "bytes"),
        ("BackupStorageUsed", "bytes"),
        ("WALWriteIops", "count"),
        ("WALWriteThroughput", "bytes_per_second"),
        ("CommitLatency", "microseconds"),
        ("WriteLatency", "microseconds"),
        ("MaxLogicalReplicationDelay", "bytes"),
    ];

    private static readonly IReadOnlyList<(string Name, string Unit)> KnownMetrics = [.. Metrics, .. HorizonDbNodeMetrics, .. HorizonDbClusterMetrics];

    private static string NamesOf(IReadOnlyList<(string Name, string Unit)> metrics) => string.Join(",", metrics.Select(m => m.Name));

    private readonly NpgsqlDataSource _postgres;
    private readonly HttpClient _http;
    private readonly Func<TokenCredential> _credential;
    private readonly ILogger? _logger;

    /// <summary>The clock, replaced by a test. Nothing in the service sets it.</summary>
    internal Func<DateTime> UtcNow { get; init; } = () => DateTime.UtcNow;

    public AzureMonitorMetricsIngestor(NpgsqlDataSource postgres, HttpClient http, Func<TokenCredential> credential, ILogger? logger = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _http = http ?? throw new ArgumentNullException(nameof(http));
        _credential = credential ?? throw new ArgumentNullException(nameof(credential));
        _logger = logger;
    }

    public async Task<RdsIngestOutcome> IngestAsync(
        int serverId, string storageName, string host, string? resourceId, CancellationToken cancellationToken)
    {
        if (AzureMonitorClient.Recheck(resourceId, host) is { } refusal)
        {
            throw new AzureMonitorPreconditionException(refusal);
        }

        var id = AzureResourceSettings.Normalize(resourceId)!;
        var sourceId = id[(id.LastIndexOf('/') + 1)..].ToLowerInvariant();
        var now = UtcNow();
        var from = now - ReadWindow;
        var client = new AzureMonitorClient(_http, _credential, AzureMonitorClient.RequestTimeout);
        var token = await client.GetTokenAsync(cancellationToken);
        var horizonDb = AzureResourceSettings.IsHorizonDbId(id);
        var rows = Parse(await client.GetMetricsAsync(
            token, id, NamesOf(horizonDb ? HorizonDbClusterMetrics : Metrics), from, now, cancellationToken), sourceId, now);
        if (horizonDb)
        {
            rows.AddRange(Parse(await client.GetMetricsAsync(
                token, id, NamesOf(HorizonDbNodeMetrics), from, now, cancellationToken, AzureMonitorClient.HorizonDbPrimaryFilter), sourceId, now));
        }

        var store = new RdsStorePhase(null);
        var stored = await store.TimeAsync(() => RdsInstanceMetricsIngestor.GetNewestStoredAsync(_postgres, PgInstanceMetricsCollector.Instance, serverId, cancellationToken));
        rows.RemoveAll(r => stored.TryGetValue((r.SourceId, r.MetricName), out var at) && r.MetricTime <= at);
        if (rows.Count == 0)
        {
            return RdsIngestOutcome.Read(0) with { StoreMs = store.ElapsedMs };
        }

        var written = await store.TimeAsync(() => RdsCopyWriter.WriteAsync(
            PgInstanceMetricsCollector.Instance, _postgres, _logger, serverId, storageName, rows, "instance signal(s)", "Azure Monitor", cancellationToken));
        return RdsIngestOutcome.Read(written) with { StoreMs = store.ElapsedMs };
    }

    /// <summary>The newest usable point of each asked metric, not after <paramref name="until"/>. A metric with an error code or no
    /// usable point has no row. A malformed answer throws without quoting it.</summary>
    internal static List<PgInstanceMetricsCollector.Row> Parse(
        string json, string sourceId, DateTime until)
    {
        var newest = new Dictionary<string, (DateTime Minute, double Value)>(StringComparer.Ordinal);
        try
        {
            using var document = JsonDocument.Parse(json);
            foreach (var metric in Items(document.RootElement, "value"))
            {
                var name = metric.TryGetProperty("name", out var n) && n.TryGetProperty("value", out var v) ? v.GetString() : null;
                /* Azure sends errorCode "Success" on a metric that was read. */
                if (name is null || (metric.TryGetProperty("errorCode", out var code) && code.ValueKind != JsonValueKind.Null && code.GetString() != "Success"))
                {
                    continue;
                }

                var unit = UnitOf(name);
                if (unit is null)
                {
                    continue;
                }

                foreach (var series in Items(metric, "timeseries"))
                {
                    foreach (var point in Items(series, "data"))
                    {
                        if (point.TryGetProperty("timeStamp", out var ts)
                            && DateTime.TryParse(ts.GetString(), CultureInfo.InvariantCulture,
                                DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var minute)
                            && minute <= until
                            && point.TryGetProperty("average", out var avg) && avg.ValueKind == JsonValueKind.Number
                            && avg.TryGetDouble(out var value) && double.IsFinite(value) && value >= 0 && (unit != "percent" || value <= 100)
                            && (!newest.TryGetValue(name, out var kept) || minute > kept.Minute))
                        {
                            newest[name] = (minute, value);
                        }
                    }
                }
            }
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException)
        {
            /* No inner exception: its text can hold a piece of the answer. */
            throw new InvalidOperationException("Azure Monitor sent an answer that is not a metrics list. The next run retries.");
        }

        var rows = new List<PgInstanceMetricsCollector.Row>(newest.Count);
        foreach (var (name, unit) in KnownMetrics)
        {
            if (newest.TryGetValue(name, out var point))
            {
                rows.Add(new PgInstanceMetricsCollector.Row(point.Minute, sourceId, name, point.Value, unit));
            }
        }

        return rows;
    }

    private static string? UnitOf(string name)
    {
        foreach (var metric in KnownMetrics)
        {
            if (metric.Name == name)
            {
                return metric.Unit;
            }
        }

        return null;
    }

    private static IEnumerable<JsonElement> Items(JsonElement parent, string property)
        => parent.TryGetProperty(property, out var list) && list.ValueKind == JsonValueKind.Array ? list.EnumerateArray() : Array.Empty<JsonElement>();
}
