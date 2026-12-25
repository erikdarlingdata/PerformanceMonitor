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
/// Storage, IOPS, connection, credit and replication lag figures of an Azure Database for PostgreSQL flexible server, from Azure
/// Monitor into <c>collect.pg_instance_metrics</c>. Each run stores the newest one-minute average of each metric under Azure's own name.
/// </summary>
internal sealed class AzureMonitorMetricsIngestor
{
    /// <summary>How far back each read looks. Azure can publish some of these metrics minutes late.</summary>
    internal static readonly TimeSpan ReadWindow = TimeSpan.FromMinutes(15);

    /// <summary>The metrics every flexible server has, and their units.</summary>
    internal static readonly IReadOnlyList<(string Name, string Unit)> CommonMetrics =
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
    ];

    /// <summary>The metrics only some servers have: Burstable tier credits, and read replica lag. Each group is a call of its own,
    /// so a failure costs only that group.</summary>
    internal static readonly IReadOnlyList<(string Label, IReadOnlyList<(string Name, string Unit)> Metrics)> OptionalGroups =
    [
        ("CPU credit", [("cpu_credits_remaining", "count"), ("cpu_credits_consumed", "count")]),
        ("replication lag", [("physical_replication_delay_in_seconds", "seconds")]),
    ];

    private readonly NpgsqlDataSource _postgres;
    private readonly HttpClient _http;
    private readonly Func<TokenCredential> _credential;
    private readonly ILogger? _logger;

    /// <summary>The clock, replaced by a test. Nothing in the service sets it.</summary>
    internal Func<DateTime> UtcNow { get; init; } = () => DateTime.UtcNow;

    /// <summary>The time limit of one run's requests, replaced by a test with a short one.</summary>
    internal TimeSpan Timeout { get; init; } = AzureMonitorClient.RequestTimeout;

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
        var sourceId = id[(id.LastIndexOf('/') + 1)..];
        var now = UtcNow();
        var from = now - ReadWindow;
        var client = new AzureMonitorClient(_http, _credential, Timeout);
        var token = await client.GetTokenAsync(cancellationToken);

        async Task<string?> ReadAsync(IReadOnlyList<(string Name, string Unit)> metrics, bool nullOnBadRequest)
        {
            var names = new List<string>(metrics.Count);
            foreach (var (name, _) in metrics)
            {
                names.Add(name);
            }

            return await client.GetMetricsAsync(token, id, string.Join(",", names), from, now, nullOnBadRequest, cancellationToken);
        }

        var rows = Parse((await ReadAsync(CommonMetrics, nullOnBadRequest: false))!, CommonMetrics, sourceId, now);
        var gaps = new List<string>();
        foreach (var (label, metrics) in OptionalGroups)
        {
            try
            {
                if (await ReadAsync(metrics, nullOnBadRequest: true) is { } answer)
                {
                    rows.AddRange(Parse(answer, metrics, sourceId, now));
                }
                else
                {
                    gaps.Add($"Azure Monitor does not offer the {label} metrics for this server");
                }
            }
            catch (Exception ex) when (ex is InvalidOperationException or AzureMonitorTimeoutException or AzureMonitorPreconditionException)
            {
                /* The storage figures are already read, and the low storage alert needs them. */
                gaps.Add($"the {label} metrics were not read: {ex.Message}");
            }
        }

        var note = gaps.Count == 0 ? null : string.Join("; ", gaps);
        var store = new RdsStorePhase(null);
        var stored = await store.TimeAsync(() => RdsInstanceMetricsIngestor.GetNewestStoredAsync(_postgres, serverId, cancellationToken));
        rows.RemoveAll(r => stored.TryGetValue((r.SourceId, r.MetricName), out var at) && r.MetricTime <= at);
        if (rows.Count == 0)
        {
            return RdsIngestOutcome.Read(0) with { StoreMs = store.ElapsedMs, ReadGapNote = note };
        }

        var written = await store.TimeAsync(() => RdsCopyWriter.WriteAsync(
            PgInstanceMetricsCollector.Instance, _postgres, _logger, serverId, storageName, rows, "instance signal(s)", "Azure Monitor", cancellationToken));
        return RdsIngestOutcome.Read(written) with { StoreMs = store.ElapsedMs, ReadGapNote = note };
    }

    /// <summary>The newest usable point of each asked metric, not after <paramref name="until"/>. A metric with an error code or no
    /// usable point has no row. A malformed answer throws without quoting it.</summary>
    internal static List<PgInstanceMetricsCollector.Row> Parse(
        string json, IReadOnlyList<(string Name, string Unit)> asked, string sourceId, DateTime until)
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

                var unit = UnitOf(asked, name);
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
        foreach (var (name, unit) in asked)
        {
            if (newest.TryGetValue(name, out var point))
            {
                rows.Add(new PgInstanceMetricsCollector.Row(point.Minute, sourceId, name, point.Value, unit));
            }
        }

        return rows;
    }

    private static string? UnitOf(IReadOnlyList<(string Name, string Unit)> asked, string name)
    {
        foreach (var metric in asked)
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
