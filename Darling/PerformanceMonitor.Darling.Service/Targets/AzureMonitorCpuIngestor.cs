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
/// CPU and memory of an Azure Database for PostgreSQL flexible server, or of an Azure HorizonDB cluster's read-write node,
/// from Azure Monitor (#12299 part B), one row per minute on <c>collect.pg_cpu_utilization</c>. <c>cpu_percent</c> and <c>memory_percent</c> are the minute's averages, and every other column is NULL.
/// Before any token or HTTP call the resource id must still pass <see cref="AzureResourceSettings.Validate"/> against the target's host
/// and its subscription must be on <see cref="AzureSubscriptionAllowlist.Current"/>. A read starts at the newest stored
/// <c>sample_time</c>, never more than <see cref="MaxReadWindow"/> back (#12337). Only minutes not after now with a finite average
/// from 0 to 100 are stored, and a minute waits for its other figure (<see cref="CloudCpuMinutes"/>).
/// </summary>
internal sealed class AzureMonitorCpuIngestor
{
    /// <summary>How far back the first read of a server looks. Later reads start at the newest stored minute.</summary>
    internal static readonly TimeSpan FirstReadWindow = TimeSpan.FromMinutes(15);

    /// <summary>The longest span one read asks for. An older stored watermark is ignored and the read starts at now minus this.</summary>
    internal static readonly TimeSpan MaxReadWindow = PerformanceMonitor.Darling.Storage.DarlingPgCpuUtilizationReader.LongestCatchup;

    private readonly NpgsqlDataSource _postgres;
    private readonly HttpClient _http;
    private readonly Func<TokenCredential> _credential;
    private readonly ILogger? _logger;

    /// <summary>The clock, replaced by a test. Nothing in the service sets it.</summary>
    internal Func<DateTime> UtcNow { get; init; } = () => DateTime.UtcNow;

    /// <summary>The time limit of one run's token and metrics request together, replaced by a test with a short one.</summary>
    internal TimeSpan Timeout { get; init; } = AzureMonitorClient.RequestTimeout;

    public AzureMonitorCpuIngestor(NpgsqlDataSource postgres, HttpClient http, Func<TokenCredential> credential, ILogger? logger = null)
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
        var now = UtcNow();
        var store = new RdsStorePhase(null);
        var watermark = await store.TimeAsync(() => GetWatermarkAsync(_postgres, serverId, cancellationToken));
        var from = watermark ?? now - FirstReadWindow;
        if (from < now - MaxReadWindow)
        {
            from = now - MaxReadWindow;
        }

        var client = new AzureMonitorClient(_http, _credential, Timeout);
        var token = await client.GetTokenAsync(cancellationToken);
        var body = AzureResourceSettings.IsHorizonDbId(id)
            ? await client.GetMetricsAsync(token, id, "CpuUtilization,MemoryUtilization", from, now, cancellationToken, AzureMonitorClient.HorizonDbPrimaryFilter)
            : await client.GetMetricsAsync(token, id, "cpu_percent,memory_percent", from, now, cancellationToken);

        var rows = CloudCpuMinutes.Ready(Parse(body, from, now), watermark == from ? watermark : null, now, hasMemory: true);
        if (rows.Count == 0)
        {
            return RdsIngestOutcome.Read(0) with { StoreMs = store.ElapsedMs };
        }

        var written = await store.TimeAsync(() => RdsCopyWriter.WriteAsync(
            PgCpuUtilizationCollector.Instance, _postgres, _logger, serverId, storageName, rows, "CPU reading(s)", "Azure Monitor", cancellationToken,
            trailingDoubleColumn: "memory_percent", trailingDouble: row => row.MemoryPercent));
        return RdsIngestOutcome.Read(written) with { StoreMs = store.ElapsedMs };
    }

    /// <summary>
    /// One row per minute that has an average of either metric, in (<paramref name="after"/>, <paramref name="until"/>]. A point whose value is not
    /// finite or is outside 0 to 100 is skipped, so a malformed answer cannot store a percentage that is not one. An answer that is not a
    /// metrics list throws without quoting it.
    /// </summary>
    internal static List<PgCpuUtilizationCollector.Row> Parse(string json, DateTime after, DateTime until)
    {
        try
        {
            return ParseAnswer(json, after, until);
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException)
        {
            /* No inner exception: its text can hold a piece of the answer. */
            throw new InvalidOperationException("Azure Monitor sent an answer that is not a metrics list. The next run retries.");
        }
    }

    private static List<PgCpuUtilizationCollector.Row> ParseAnswer(string json, DateTime after, DateTime until)
    {
        var byMinute = new SortedDictionary<DateTime, (double? Cpu, double? Memory)>();
        using var document = JsonDocument.Parse(json);
        if (document.RootElement.TryGetProperty("value", out var metrics) && metrics.ValueKind == JsonValueKind.Array)
        {
            foreach (var metric in metrics.EnumerateArray())
            {
                var name = metric.TryGetProperty("name", out var n) && n.TryGetProperty("value", out var v) ? v.GetString() : null;
                bool? isCpu = name switch
                {
                    "cpu_percent" or "CpuUtilization" => true,
                    "memory_percent" or "MemoryUtilization" => false,
                    _ => null,
                };
                if (isCpu is null || !metric.TryGetProperty("timeseries", out var series))
                {
                    continue;
                }

                foreach (var one in series.EnumerateArray())
                {
                    if (!one.TryGetProperty("data", out var data))
                    {
                        continue;
                    }

                    foreach (var point in data.EnumerateArray())
                    {
                        if (!point.TryGetProperty("timeStamp", out var ts)
                            || !point.TryGetProperty("average", out var avg) || avg.ValueKind != JsonValueKind.Number)
                        {
                            continue;
                        }

                        if (!DateTime.TryParse(ts.GetString(), CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var minute)
                            || minute <= after || minute > until)
                        {
                            continue;
                        }

                        /* TryGetDouble: a number token such as 1e999 does not fit a double, and IsFinite also drops an infinity. */
                        if (!avg.TryGetDouble(out var value) || !double.IsFinite(value) || value < 0 || value > 100)
                        {
                            continue;
                        }

                        byMinute.TryGetValue(minute, out var current);
                        byMinute[minute] = isCpu.Value ? (value, current.Memory) : (current.Cpu, value);
                    }
                }
            }
        }

        var rows = new List<PgCpuUtilizationCollector.Row>(byMinute.Count);
        foreach (var (minute, value) in byMinute)
        {
            rows.Add(new PgCpuUtilizationCollector.Row(minute, value.Cpu, null, null, null, MemoryPercent: value.Memory));
        }

        return rows;
    }

    /// <summary>The newest stored minute of a server, where its next read starts.</summary>
    internal static async Task<DateTime?> GetWatermarkAsync(NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RdsIntake, cancellationToken);
        await using var command = new NpgsqlCommand("SELECT MAX(sample_time) FROM collect.pg_cpu_utilization WHERE server_id = $1", connection);
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        command.Parameters.AddWithValue(serverId);
        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result is DateTime dt ? DateTime.SpecifyKind(dt, DateTimeKind.Utc) : null;
    }
}
