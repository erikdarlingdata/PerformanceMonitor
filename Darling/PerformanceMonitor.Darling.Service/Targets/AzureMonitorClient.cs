/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Azure.Core;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// The token request and the metrics GET of the Azure Monitor readers, with their limits and refusals (#12299).
/// A caller asks <see cref="Recheck"/> before any token or HTTP call.
/// One client serves one run: the time limit covers the run's token and its request, because a run holds a sweep slot that
/// the other servers need.
/// </summary>
internal sealed class AzureMonitorClient(HttpClient http, Func<TokenCredential> credential, TimeSpan timeout)
{
    /// <summary>The management endpoint, and the scope its token is requested for.</summary>
    internal const string ManagementHost = "https://management.azure.com";

    internal const string Scope = "https://management.azure.com/.default";

    /// <summary>The time limit of one run's token request and reads together.</summary>
    internal static readonly TimeSpan RequestTimeout = TimeSpan.FromSeconds(20);

    /// <summary>Selects the read-write node of a HorizonDB cluster in the metrics that Azure splits by pool, node and role.</summary>
    internal const string HorizonDbPrimaryFilter = "Role eq 'ReadWrite'";

    /// <summary>The largest metrics answer read. 24 hours of two one-minute series is a few hundred kilobytes.</summary>
    internal const int MaxResponseBytes = 4 * 1024 * 1024;

    /// <summary>The most activity log pages one run reads.</summary>
    internal const int MaxActivityLogPages = 10;

    /// <summary>The most database list pages one run reads.</summary>
    internal const int MaxDatabasePages = 50;

    private const string SqlApiVersion = "2023-08-01";

    private const string MonitoringReaderNote =
        "Azure Monitor refused the read. The credential needs the Monitoring Reader role on the server or its resource group.";

    private readonly HttpClient _http = http ?? throw new ArgumentNullException(nameof(http));
    private readonly Func<TokenCredential> _credential = credential ?? throw new ArgumentNullException(nameof(credential));

    private readonly long _started = Stopwatch.GetTimestamp();

    private TimeSpan Timeout { get; } = timeout;

    private TimeSpan Remaining
    {
        get
        {
            var left = Timeout - Stopwatch.GetElapsedTime(_started);
            return left > TimeSpan.Zero ? left : TimeSpan.Zero;
        }
    }

    /// <summary>The checks that run before any token or HTTP call. Null when the stored id may be read, else the sentence that names the failed check.</summary>
    internal static string? Recheck(string? resourceId, string host, bool isPostgres = true)
    {
        var id = AzureResourceSettings.Normalize(resourceId);
        if (AzureResourceSettings.Validate(id, isPostgres, host) is { } problem)
        {
            return "The stored Azure resource id no longer passes its checks, so Azure Monitor was not read: " + problem;
        }

        if (!AzureSubscriptionAllowlist.Current.IsAllowed(id))
        {
            return "The subscription of the stored Azure resource id is not in azureMonitor.allowedAzureSubscriptions, so Azure Monitor was not read.";
        }

        return null;
    }

    /// <summary>The body of one metrics answer: the one-minute <paramref name="aggregation"/> of <paramref name="metricNames"/> over the span, of the series that
    /// <paramref name="filter"/> selects. Azure refuses a filter when one of the metrics lacks its dimension. Every failure throws and quotes no body.</summary>
    internal Task<string> GetMetricsAsync(
        string token, string resourceId, string metricNames, DateTime from, DateTime until, CancellationToken cancellationToken, string? filter = null,
        string aggregation = "Average")
    {
        var url = ManagementHost + resourceId + "/providers/Microsoft.Insights/metrics?api-version=2023-10-01&metricnames=" + metricNames
            + "&interval=PT1M&aggregation=" + aggregation + "&timespan=" + Iso(from) + "/" + Iso(until)
            + (filter is null ? "" : "&$filter=" + Uri.EscapeDataString(filter));
        return GetAsync(token, url, cancellationToken);
    }

    /// <summary>The activity log pages of one server over the span, and a note when more pages were left unread. The answer is asked
    /// for named fields only, because the full event carries the caller's name, address and claims. The filter also returns the events of
    /// the resource's children, such as a HorizonDB cluster's pools (#13196).</summary>
    internal async Task<(IReadOnlyList<string> Pages, string? Note)> GetActivityLogAsync(
        string token, string resourceId, DateTime from, DateTime until, CancellationToken cancellationToken)
    {
        var filter = $"eventTimestamp ge '{Iso(from)}' and eventTimestamp le '{Iso(until)}' and resourceUri eq '{resourceId}'";
        /* A checked id starts with /subscriptions/{id}/. */
        string? url = ManagementHost + "/subscriptions/" + resourceId.Split('/')[2]
            + "/providers/Microsoft.Insights/eventtypes/management/values?api-version=2015-04-01&$filter=" + Uri.EscapeDataString(filter)
            + "&$select=eventTimestamp,category,operationName,status,resourceId";
        var pages = new List<string>();
        while (url is not null && pages.Count < MaxActivityLogPages)
        {
            string body;
            try
            {
                body = await GetAsync(token, url, cancellationToken);
            }
            catch (AzureMonitorTimeoutException) when (pages.Count > 0)
            {
                /* The next run would ask for the same window and run out of time again, so what was read counts. */
                return (pages, "the Azure Activity Log did not send every page in time, so events of this window can be missing");
            }

            pages.Add(body);
            url = NextLinkOf(body);
        }

        return (pages, url is null
            ? null
            : $"the Azure Activity Log held more than {MaxActivityLogPages} pages, so events of this window can be missing");
    }

    /// <summary>The pages of the server's log file list (#13238). Each file in it has a signed link, so a page is never logged or quoted.</summary>
    internal async Task<IReadOnlyList<string>> GetLogFilesAsync(string token, string resourceId, CancellationToken cancellationToken)
    {
        string? url = ManagementHost + resourceId + "/logFiles?api-version=2025-08-01";
        var pages = new List<string>();
        while (url is not null && pages.Count < MaxActivityLogPages)
        {
            var body = await GetAsync(token, url, cancellationToken);
            pages.Add(body);
            url = NextLinkOf(body);
        }

        return pages;
    }

    /// <summary>The metrics that Azure offers for a resource (#13243). A metrics request that names any other one is refused as a whole.</summary>
    internal Task<string> GetMetricDefinitionsAsync(string token, string resourceId, CancellationToken cancellationToken)
        => GetAsync(token, ManagementHost + resourceId + "/providers/Microsoft.Insights/metricDefinitions?api-version=2018-01-01", cancellationToken);

    /// <summary>Every page of an Azure SQL logical server's database list, or a fault: half a list would show databases as gone.</summary>
    internal async Task<IReadOnlyList<string>> GetSqlDatabasesAsync(string token, string serverId, CancellationToken cancellationToken)
    {
        string? url = ManagementHost + serverId + "/databases?api-version=" + SqlApiVersion;
        var pages = new List<string>();
        while (url is not null)
        {
            if (pages.Count == MaxDatabasePages)
            {
                throw new InvalidOperationException($"Azure's database list has more than {MaxDatabasePages} pages, so it was not stored.");
            }

            var body = await GetAsync(token, url, cancellationToken);
            pages.Add(body);
            url = NextLinkOf(body);
        }

        return pages;
    }

    internal Task<string> GetSqlManagedInstanceAsync(string token, string instanceId, CancellationToken cancellationToken)
        => GetAsync(token, ManagementHost + instanceId + "?api-version=" + SqlApiVersion, cancellationToken);

    /// <summary>The next page's address, or null. The token goes with it, so any other host than the management one is refused.</summary>
    private static string? NextLinkOf(string body)
    {
        string? next;
        try
        {
            using var document = JsonDocument.Parse(body);
            next = document.RootElement.TryGetProperty("nextLink", out var link) ? link.GetString() : null;
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException)
        {
            throw new InvalidOperationException("Azure sent an answer that is not a list. The next run retries.");
        }

        if (string.IsNullOrEmpty(next))
        {
            return null;
        }

        return next.StartsWith(ManagementHost + "/", StringComparison.OrdinalIgnoreCase)
            ? next
            : throw new InvalidOperationException("Azure sent a next page address outside the management endpoint, so it was not read.");
    }

    /// <summary>One authorized GET with the run's time limit. Every failure throws and quotes no body.</summary>
    private async Task<string> GetAsync(string token, string url, CancellationToken cancellationToken)
    {
        using (var request = new HttpRequestMessage(HttpMethod.Get, url))
        {
            request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
            using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            limit.CancelAfter(Remaining);
            try
            {
                using var response = await _http.SendAsync(request, limit.Token);
                if (response.StatusCode == HttpStatusCode.Unauthorized)
                {
                    /* Azure answers 401, not 403, to a valid token of a tenant other than the subscription's. */
                    throw new AzureMonitorPreconditionException(
                        "Azure did not accept the sign-in of the azureMonitor credential. The identity must be enabled, and in the same tenant as the server's subscription.");
                }

                if (response.StatusCode == HttpStatusCode.Forbidden)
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
                        $"Azure Monitor answered HTTP {(int)response.StatusCode}. The next run retries.");
                }

                return await response.Content.ReadAsStringAsync(limit.Token);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                throw new AzureMonitorTimeoutException($"Azure Monitor did not answer within {Timeout.TotalSeconds:0} seconds. The next run retries.");
            }
            catch (HttpRequestException ex)
            {
                /* The exception text can name the request URL, which is the resource id: no secret. No header is in it. */
                throw new InvalidOperationException("Azure Monitor could not be reached: " + ex.Message, ex);
            }
        }
    }

    internal async Task<string> GetTokenAsync(CancellationToken cancellationToken)
    {
        /* WaitAsync bounds the wait even for a credential that ignores its cancellation token. */
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        limit.CancelAfter(Remaining);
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
            throw new AzureMonitorTimeoutException($"the credential did not return a token within {Timeout.TotalSeconds:0} s");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Only the type is carried: the credential's text can quote the response of the identity service. */
            throw new InvalidOperationException(
                $"The Azure Monitor credential could not get a token ({ex.GetType().Name}). Check azureMonitor.credential and the identity it uses.");
        }
    }

    private static string Iso(DateTime utc) => utc.ToUniversalTime().ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
}
