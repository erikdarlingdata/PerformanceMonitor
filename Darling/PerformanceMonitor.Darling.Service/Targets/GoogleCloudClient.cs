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
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Google.Apis.Auth.OAuth2;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// The token request and the authorized requests of the Google Cloud readers, with their limits and refusals (#13213).
/// A caller asks <see cref="Recheck"/> before any token or HTTP call.
/// One client serves one run: the time limit covers the run's token and all its requests, because a run holds a sweep slot that
/// the other servers need.
/// </summary>
internal sealed class GoogleCloudClient(HttpClient http, Func<Task<ITokenAccess>> credential, TimeSpan timeout)
{
    internal const string MonitoringHost = "https://monitoring.googleapis.com";
    internal const string CloudSqlHost = "https://sqladmin.googleapis.com";
    internal const string AlloyDbHost = "https://alloydb.googleapis.com";
    internal const string LoggingHost = "https://logging.googleapis.com";

    /// <summary>The role that a metrics read needs.</summary>
    internal const string MonitoringRole = "roles/monitoring.viewer";

    /// <summary>The role that a log read needs.</summary>
    internal const string LoggingRole = "roles/logging.viewer";

    /// <summary>The time limit of one run's token request and reads together.</summary>
    internal static readonly TimeSpan RequestTimeout = AzureMonitorClient.RequestTimeout;

    /// <summary>The most pages one read follows.</summary>
    internal const int MaxPages = 10;

    private readonly HttpClient _http = http ?? throw new ArgumentNullException(nameof(http));
    private readonly Func<Task<ITokenAccess>> _credential = credential ?? throw new ArgumentNullException(nameof(credential));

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

    /// <summary>The checks that run before any token or HTTP call. Null when the stored name may be read, else the sentence that names the failed check.</summary>
    internal static string? Recheck(string? resourceName, bool isAlloyDb)
    {
        var value = GoogleResourceSettings.Normalize(resourceName);
        var problem = GoogleResourceSettings.Validate(value, isPostgres: true)
            ?? (GoogleResourceSettings.Parse(value) is { } name
                ? GoogleResourceSettings.ValidateEngineKind(name, isAlloyDb)
                : GoogleResourceSettings.InvalidResourceNameMessage);
        if (problem is not null)
        {
            return "The stored Google resource name does not pass its checks, so Google Cloud was not read: " + problem;
        }

        return GoogleProjectAllowlist.Current.IsAllowed(value)
            ? null
            : "The project of the stored Google resource name is not in googleCloud.allowedProjects, so Google Cloud was not read.";
    }

    /// <summary>The Cloud Monitoring filter of one metric of one Cloud SQL or AlloyDB instance, or of the AlloyDB cluster it is in.</summary>
    internal static string FilterOf(GoogleResourceName name, string metricType, bool ofCluster = false)
    {
        var metric = $"metric.type=\"{metricType}\" AND resource.type=";
        if (!name.IsAlloyDb)
        {
            return metric + $"\"cloudsql_database\" AND resource.labels.database_id=\"{name.Project}:{name.Instance}\"";
        }

        /* A metrics scope can show other projects too, and they can use the same names (#13382). */
        var cluster = $" AND resource.labels.project_id=\"{name.Project}\" AND resource.labels.cluster_id=\"{name.Cluster}\" AND resource.labels.location=\"{name.Location}\"";
        return ofCluster
            ? metric + "\"alloydb.googleapis.com/Cluster\"" + cluster
            : metric + $"\"alloydb.googleapis.com/Instance\" AND resource.labels.instance_id=\"{name.Instance}\"" + cluster;
    }

    /// <summary>The series of the one metric that <paramref name="filter"/> names, after <paramref name="from"/> and up to
    /// <paramref name="until"/>. Google refuses a filter with two metrics, and answers an unknown instance with no series.
    /// <paramref name="perSecond"/> turns a counter into a rate over each minute, counted back from <paramref name="until"/>.</summary>
    internal async Task<IReadOnlyList<IReadOnlyList<GooglePoint>>> GetSeriesAsync(
        string token, string project, string filter, DateTime from, DateTime until, CancellationToken cancellationToken, bool perSecond = false)
    {
        var url = MonitoringHost + "/v3/projects/" + Uri.EscapeDataString(project) + "/timeSeries?filter=" + Uri.EscapeDataString(filter)
            + "&interval.startTime=" + Uri.EscapeDataString(Iso(from)) + "&interval.endTime=" + Uri.EscapeDataString(Iso(until))
            + (perSecond ? "&aggregation.alignmentPeriod=60s&aggregation.perSeriesAligner=ALIGN_RATE" : "");
        var (pages, note) = await GetPagesAsync(token, url, "Google Cloud Monitoring", MonitoringRole, cancellationToken);
        /* A page holds far more points than a day has minutes, so a second one that did not come is a fault and not a normal gap. */
        return note is null ? pages.SelectMany(page => ParseSeries(page, until)).ToList() : throw new InvalidOperationException(note);
    }

    /// <summary>
    /// The pages of one list answer, and a note when some were left unread: a page past <see cref="MaxPages"/>, or one that did not come in
    /// time. <paramref name="url"/> has a query part and starts with one of this class's hosts, since the token goes with it.
    /// <paramref name="service"/> and <paramref name="role"/> name the API and the missing role in a refusal.
    /// </summary>
    internal Task<(IReadOnlyList<string> Pages, string? Note)> GetPagesAsync(
        string token, string url, string service, string role, CancellationToken cancellationToken)
        => FollowPagesAsync(
            next => SendAsync(HttpMethod.Get, token, next is null ? url : url + "&pageToken=" + Uri.EscapeDataString(next), null, service, role, cancellationToken),
            service, MaxPages);

    /// <summary><see cref="GetPagesAsync"/> for a list that is asked for with a POST: the page size and the page token go into <paramref name="body"/>.</summary>
    internal Task<(IReadOnlyList<string> Pages, string? Note)> PostPagesAsync(
        string token, string url, JsonObject body, int pageSize, int maxPages, string service, string role, CancellationToken cancellationToken)
    {
        body["pageSize"] = pageSize;
        return FollowPagesAsync(
            next =>
            {
                if (next is not null)
                {
                    body["pageToken"] = next;
                }

                return SendAsync(HttpMethod.Post, token, url, body.ToJsonString(), service, role, cancellationToken);
            },
            service, maxPages);
    }

    private static async Task<(IReadOnlyList<string> Pages, string? Note)> FollowPagesAsync(Func<string?, Task<string>> read, string service, int maxPages)
    {
        var pages = new List<string>();
        string? next = null;
        do
        {
            string body;
            try
            {
                body = await read(next);
            }
            catch (GoogleCloudTimeoutException) when (pages.Count > 0)
            {
                return (pages, $"{service} did not send every page in time, so part of this window can be missing");
            }

            pages.Add(body);
            next = NextPageOf(body, service);
        }
        while (next is not null && pages.Count < maxPages);

        return (pages, next is null ? null : $"{service} held more than {maxPages} pages, so part of this window can be missing");
    }

    private static string? NextPageOf(string body, string service)
    {
        try
        {
            using var document = JsonDocument.Parse(body);
            var next = document.RootElement.TryGetProperty("nextPageToken", out var token) ? token.GetString() : null;
            return string.IsNullOrEmpty(next) ? null : next;
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException)
        {
            /* No inner exception: its text can hold a piece of the answer. */
            throw new InvalidOperationException($"{service} sent an answer that is not a list. The next run retries.");
        }
    }

    /// <summary>The points of each series of one answer, not after <paramref name="until"/> and with a finite value. A malformed answer throws without quoting it.</summary>
    internal static IReadOnlyList<IReadOnlyList<GooglePoint>> ParseSeries(string json, DateTime until)
    {
        try
        {
            using var document = JsonDocument.Parse(json);
            var all = new List<IReadOnlyList<GooglePoint>>();
            foreach (var series in Items(document.RootElement, "timeSeries"))
            {
                var points = new List<GooglePoint>();
                foreach (var point in Items(series, "points"))
                {
                    if (point.TryGetProperty("interval", out var interval) && interval.TryGetProperty("endTime", out var end)
                        && DateTime.TryParse(end.GetString(), CultureInfo.InvariantCulture,
                            DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var time)
                        && time <= until
                        && point.TryGetProperty("value", out var value) && ValueOf(value) is { } number)
                    {
                        points.Add(new GooglePoint(time, number));
                    }
                }

                all.Add(points);
            }

            return all;
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException)
        {
            throw new InvalidOperationException("Google Cloud Monitoring sent an answer that is not a metrics list. The next run retries.");
        }
    }

    /// <summary>Google writes an int64 as a JSON string and a double as a number.</summary>
    private static double? ValueOf(JsonElement value)
    {
        if (value.TryGetProperty("int64Value", out var whole))
        {
            return long.TryParse(whole.GetString(), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var number) ? number : null;
        }

        return value.TryGetProperty("doubleValue", out var real) && real.ValueKind == JsonValueKind.Number
            && real.TryGetDouble(out var fraction) && double.IsFinite(fraction) ? fraction : null;
    }

    private static IEnumerable<JsonElement> Items(JsonElement parent, string property)
        => parent.TryGetProperty(property, out var list) && list.ValueKind == JsonValueKind.Array ? list.EnumerateArray() : Array.Empty<JsonElement>();

    /// <summary>One authorized request with the run's time limit. Every failure throws and quotes no body.</summary>
    private async Task<string> SendAsync(
        HttpMethod method, string token, string url, string? json, string service, string role, CancellationToken cancellationToken)
    {
        using var request = new HttpRequestMessage(method, url);
        if (json is not null)
        {
            request.Content = new StringContent(json, Encoding.UTF8, "application/json");
        }

        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        limit.CancelAfter(Remaining);
        try
        {
            using var response = await _http.SendAsync(request, limit.Token);
            if (response.StatusCode == HttpStatusCode.Unauthorized)
            {
                throw new GoogleCloudPreconditionException(
                    $"{service} did not accept the sign-in of the Google credential. Check googleCloud.credentialFile, and that the identity it uses exists and is enabled.");
            }

            if (response.StatusCode == HttpStatusCode.Forbidden)
            {
                throw new GoogleCloudPreconditionException(
                    $"{service} refused the read. The credential needs the role {role} on the project, and the project needs that API enabled.");
            }

            if (response.StatusCode == HttpStatusCode.NotFound)
            {
                throw new GoogleCloudPreconditionException(
                    $"{service} found nothing for the stored Google resource name. Check the name on the server's settings.");
            }

            if (!response.IsSuccessStatusCode)
            {
                /* 429 and 5xx: this run's error, the next run retries. The body is not quoted. */
                throw new InvalidOperationException($"{service} answered HTTP {(int)response.StatusCode}. The next run retries.");
            }

            return await response.Content.ReadAsStringAsync(limit.Token);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new GoogleCloudTimeoutException($"{service} did not answer within {Timeout.TotalSeconds:0} seconds. The next run retries.");
        }
        catch (HttpRequestException ex)
        {
            /* The exception text can name the host. No header is in it. */
            throw new InvalidOperationException($"{service} could not be reached: " + ex.Message, ex);
        }
    }

    internal async Task<string> GetTokenAsync(CancellationToken cancellationToken)
    {
        /* WaitAsync bounds the wait even for a credential that ignores its cancellation token, as the search for a default one does. */
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        limit.CancelAfter(Remaining);
        try
        {
            var source = await _credential().WaitAsync(limit.Token);
            var token = await source.GetAccessTokenForRequestAsync(cancellationToken: limit.Token).WaitAsync(limit.Token);
            return string.IsNullOrEmpty(token) ? throw new InvalidOperationException("no token") : token;
        }
        catch (GoogleCloudPreconditionException)
        {
            throw;
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new GoogleCloudTimeoutException($"the credential did not return a token within {Timeout.TotalSeconds:0} s");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Only the type is carried: the credential's text can quote the response of the identity service. */
            throw new InvalidOperationException(
                $"The Google credential could not get a token ({ex.GetType().Name}). Check googleCloud.credentialFile and the identity it uses.");
        }
    }

    /// <summary>A time as Google's APIs take it, whole seconds of UTC.</summary>
    internal static string Iso(DateTime utc) => utc.ToUniversalTime().ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
}

/// <summary>One point of a Google metric: the end of its interval in UTC, and its value.</summary>
internal readonly record struct GooglePoint(DateTime Time, double Value);
