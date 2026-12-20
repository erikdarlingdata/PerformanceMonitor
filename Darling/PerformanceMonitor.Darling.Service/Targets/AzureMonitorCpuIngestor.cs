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
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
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
/// CPU and memory of an Azure Database for PostgreSQL flexible server, read from Azure Monitor (#12299 part B) and stored on the same
/// <c>collect.pg_cpu_utilization</c> table the Aurora path writes. One row per minute: <c>cpu_percent</c> and <c>memory_percent</c> from the
/// minute's averages, every other column NULL (Azure Monitor reports no host memory in bytes and no capacity units). The resource id is
/// checked again here, before any token or HTTP call: the stored id must still pass <see cref="AzureResourceSettings.Validate"/> against the
/// target's host and its subscription must still be on <see cref="AzureSubscriptionAllowlist.Current"/>, so an id saved before the list
/// changed reads nothing. A re-read never writes a minute twice: the read starts at the newest stored <c>sample_time</c> and keeps only
/// minutes after it. The read never starts more than <see cref="MaxReadWindow"/> before now: a target idle longer than that starts its series
/// again at now minus 24 hours, so a stale watermark cannot ask Azure Monitor for an unbounded span (#12337 security review). Only minutes after the
/// read's start and not after now, with a finite average from 0 to 100, are stored.
/// </summary>
internal sealed class AzureMonitorCpuIngestor
{
    /// <summary>The management endpoint, and the scope its token is requested for.</summary>
    internal const string ManagementHost = "https://management.azure.com";

    internal const string Scope = "https://management.azure.com/.default";

    /// <summary>How far back the first read of a server looks. Later reads start at the newest stored minute.</summary>
    internal static readonly TimeSpan FirstReadWindow = TimeSpan.FromMinutes(15);

    /// <summary>The longest span one read asks for. An older stored watermark is ignored and the read starts at now minus this.</summary>
    internal static readonly TimeSpan MaxReadWindow = TimeSpan.FromHours(24);

    /// <summary>Per-request time limit.</summary>
    internal static readonly TimeSpan RequestTimeout = TimeSpan.FromSeconds(20);

    /// <summary>The largest metrics answer read. 24 hours of two one-minute series is a few hundred kilobytes.</summary>
    internal const int MaxResponseBytes = 4 * 1024 * 1024;

    private const string MonitoringReaderNote =
        "Azure Monitor refused the read. The credential needs the Monitoring Reader role on the server or its resource group.";

    private readonly NpgsqlDataSource _postgres;
    private readonly HttpClient _http;
    private readonly Func<TokenCredential> _credential;
    private readonly ILogger? _logger;

    /// <summary>The clock, replaced by a test. Nothing in the service sets it.</summary>
    internal Func<DateTime> UtcNow { get; init; } = () => DateTime.UtcNow;

    /// <summary>The time limit of the token request and of the metrics request, replaced by a test with a short one.</summary>
    internal TimeSpan Timeout { get; init; } = RequestTimeout;

    public AzureMonitorCpuIngestor(NpgsqlDataSource postgres, HttpClient http, Func<TokenCredential> credential, ILogger? logger = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _http = http ?? throw new ArgumentNullException(nameof(http));
        _credential = credential ?? throw new ArgumentNullException(nameof(credential));
        _logger = logger;
    }

    /// <summary>The checks that run before any token or HTTP call. Null when the stored id may be read, else the sentence that names the failed check.</summary>
    internal static string? Recheck(string? resourceId, string host)
    {
        var id = AzureResourceSettings.Normalize(resourceId);
        if (AzureResourceSettings.Validate(id, isPostgres: true, host) is { } problem)
        {
            return "The stored Azure resource id no longer passes its checks, so Azure Monitor was not read: " + problem;
        }

        if (!AzureSubscriptionAllowlist.Current.IsAllowed(id))
        {
            return "The subscription of the stored Azure resource id is not in azureMonitor.allowedAzureSubscriptions, so Azure Monitor was not read.";
        }

        return null;
    }

    public async Task<RdsIngestOutcome> IngestAsync(
        int serverId, string storageName, string host, string? resourceId, CancellationToken cancellationToken)
    {
        if (Recheck(resourceId, host) is { } refusal)
        {
            throw new AzureMonitorPreconditionException(refusal);
        }

        var id = AzureResourceSettings.Normalize(resourceId)!;
        var now = UtcNow();
        var store = new RdsStorePhase(null);
        var watermark = await store.TimeAsync(() => GetWatermarkAsync(serverId, cancellationToken));
        var from = watermark ?? now - FirstReadWindow;
        if (from < now - MaxReadWindow)
        {
            from = now - MaxReadWindow;
        }

        var token = await GetTokenAsync(cancellationToken);
        var url = ManagementHost + id + "/providers/Microsoft.Insights/metrics?api-version=2023-10-01&metricnames=cpu_percent,memory_percent"
            + "&interval=PT1M&aggregation=Average&timespan=" + Iso(from) + "/" + Iso(now);

        string body;
        using (var request = new HttpRequestMessage(HttpMethod.Get, url))
        {
            request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
            using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            limit.CancelAfter(Timeout);
            try
            {
                using var response = await _http.SendAsync(request, limit.Token);
                if (response.StatusCode is HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden)
                {
                    throw new AzureMonitorPreconditionException(MonitoringReaderNote);
                }

                if (response.StatusCode == HttpStatusCode.NotFound)
                {
                    throw new AzureMonitorPreconditionException(
                        "Azure Monitor found no server for the stored Azure resource id. Check the id on the server's settings.");
                }

                if (!response.IsSuccessStatusCode)
                {
                    /* 429 and 5xx: this run's error, the next run retries. The body is not quoted. */
                    throw new InvalidOperationException(
                        $"Azure Monitor answered {(int)response.StatusCode} {response.ReasonPhrase}. The next run retries.");
                }

                body = await response.Content.ReadAsStringAsync(limit.Token);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                throw new TimeoutException($"Azure Monitor did not answer within {Timeout.TotalSeconds:0} seconds. The next run retries.");
            }
            catch (HttpRequestException ex)
            {
                /* The exception text can name the request URL, which is the resource id: no secret. No header is in it. */
                throw new InvalidOperationException("Azure Monitor could not be reached: " + ex.Message, ex);
            }
        }

        var rows = Parse(body, from, now);
        if (rows.Count == 0)
        {
            return RdsIngestOutcome.Read(0) with { StoreMs = store.ElapsedMs };
        }

        var written = await store.TimeAsync(() => RdsCopyWriter.WriteAsync(
            PgCpuUtilizationCollector.Instance, _postgres, _logger, serverId, storageName, rows, "CPU reading(s)", "Azure Monitor", cancellationToken,
            trailingDoubleColumn: "memory_percent", trailingDouble: row => row.MemoryPercent));
        return RdsIngestOutcome.Read(written) with { StoreMs = store.ElapsedMs };
    }

    private async Task<string> GetTokenAsync(CancellationToken cancellationToken)
    {
        /* WaitAsync bounds the wait even for a credential that ignores its cancellation token. */
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        limit.CancelAfter(Timeout);
        try
        {
            var token = await _credential().GetTokenAsync(new TokenRequestContext(new[] { Scope }), limit.Token).AsTask().WaitAsync(limit.Token);
            return token.Token;
        }
        catch (AzureMonitorPreconditionException)
        {
            throw;
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new InvalidOperationException($"the credential did not return a token within {Timeout.TotalSeconds:0} s");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Only the type is carried: the credential's text can quote the response of the identity service. */
            throw new InvalidOperationException(
                $"The Azure Monitor credential could not get a token ({ex.GetType().Name}). Check azureMonitor.credential and the identity it uses.");
        }
    }

    /// <summary>
    /// One row per minute that has an average of either metric, in (<paramref name="after"/>, <paramref name="until"/>]. A point whose value is not
    /// finite or is outside 0 to 100 is skipped, so a malformed answer cannot store a percentage that is not one.
    /// </summary>
    internal static List<PgCpuUtilizationCollector.Row> Parse(string json, DateTime after, DateTime until)
    {
        var byMinute = new SortedDictionary<DateTime, (double? Cpu, double? Memory)>();
        using var document = JsonDocument.Parse(json);
        if (document.RootElement.TryGetProperty("value", out var metrics) && metrics.ValueKind == JsonValueKind.Array)
        {
            foreach (var metric in metrics.EnumerateArray())
            {
                var name = metric.TryGetProperty("name", out var n) && n.TryGetProperty("value", out var v) ? v.GetString() : null;
                if (name is not ("cpu_percent" or "memory_percent") || !metric.TryGetProperty("timeseries", out var series))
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

                        var minute = DateTime.Parse(ts.GetString()!, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal);
                        if (minute <= after || minute > until)
                        {
                            continue;
                        }

                        /* TryGetDouble: a number token such as 1e999 does not fit a double, and IsFinite also drops an infinity. */
                        if (!avg.TryGetDouble(out var value) || !double.IsFinite(value) || value < 0 || value > 100)
                        {
                            continue;
                        }

                        byMinute.TryGetValue(minute, out var current);
                        byMinute[minute] = name == "cpu_percent" ? (value, current.Memory) : (current.Cpu, value);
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

    private static string Iso(DateTime utc) => utc.ToUniversalTime().ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);

    private async Task<DateTime?> GetWatermarkAsync(int serverId, CancellationToken cancellationToken)
    {
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.RdsIntake, cancellationToken);
        await using var command = new NpgsqlCommand("SELECT MAX(sample_time) FROM collect.pg_cpu_utilization WHERE server_id = $1", connection);
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        command.Parameters.AddWithValue(serverId);
        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result is DateTime dt ? DateTime.SpecifyKind(dt, DateTimeKind.Utc) : null;
    }
}
