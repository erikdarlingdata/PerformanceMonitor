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
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Google.Apis.Auth.OAuth2;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>#13213: the credential and the authorized reads that the Google Cloud ingestors share, over a fake handler and a fake token.</summary>
// The checks read the project allow list, a process-wide static other tests also set (#5602).
[Collection("timing")]
public sealed class GoogleCloudClientTests : IDisposable
{
    internal const string Project = "orders-project";
    internal const string CloudSql = "projects/" + Project + "/instances/orders-db";
    internal const string AlloyDb = "projects/" + Project + "/locations/us-east1/clusters/orders-cluster/instances/orders-primary";
    internal const string TokenText = "ya29.token-text-that-must-never-be-logged";
    internal static readonly DateTime Now = new(2026, 12, 20, 10, 5, 30, DateTimeKind.Utc);

    private readonly GoogleProjectAllowlist _saved = GoogleProjectAllowlist.Current;

    public GoogleCloudClientTests() => Allow();

    public void Dispose() => GoogleProjectAllowlist.Current = _saved;

    internal static void Allow(string project = Project) => GoogleProjectAllowlist.Current = GoogleProjectAllowlist.From([project]);

    internal sealed class FakeToken : ITokenAccess
    {
        public int Requests;

        public Task<string> GetAccessTokenForRequestAsync(string? authUri = null, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref Requests);
            return Task.FromResult(TokenText);
        }

        public Task<ITokenAccess> Get() => Task.FromResult<ITokenAccess>(this);
    }

    internal sealed class FakeHandler(Func<string, HttpResponseMessage> answer) : HttpMessageHandler
    {
        /// <summary>The address of every request, unescaped.</summary>
        public readonly List<string> Urls = [];

        /// <summary>The body of every request, empty for a GET.</summary>
        public readonly List<string> Bodies = [];

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Assert.Equal("Bearer " + TokenText, request.Headers.Authorization!.ToString());
            var url = Uri.UnescapeDataString(request.RequestUri!.AbsoluteUri);
            Urls.Add(url);
            Bodies.Add(request.Content is null ? "" : await request.Content.ReadAsStringAsync(cancellationToken));
            return answer(url);
        }
    }

    internal static HttpResponseMessage Json(string body) => new(HttpStatusCode.OK) { Content = new StringContent(body) };

    /// <summary>One answer in Google's shape, newest point first, one series for each argument. A value in quotes is an int64, else a double.</summary>
    internal static string Series(params (DateTime Time, string Value)[][] series)
        => "{\"unit\":\"1\",\"timeSeries\":[" + string.Join(",", series.Select(points => "{\"metric\":{\"type\":\"m\"},\"points\":["
            + string.Join(",", points.OrderByDescending(p => p.Time).Select(Point)) + "]}")) + "]}";

    private static string Point((DateTime Time, string Value) p)
    {
        var time = p.Time.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture);
        var kind = p.Value.StartsWith('"') ? "int64Value" : "doubleValue";
        return "{\"interval\":{\"startTime\":\"" + time + "\",\"endTime\":\"" + time + "\"},\"value\":{\"" + kind + "\":" + p.Value + "}}";
    }

    private static GoogleCloudClient Client(HttpMessageHandler handler, Func<Task<ITokenAccess>>? credential = null, TimeSpan? timeout = null)
        => new(new HttpClient(handler), credential ?? new FakeToken().Get, timeout ?? GoogleCloudClient.RequestTimeout);

    [Fact]
    public async Task ALongList_IsFollowedByItsPageToken_AndStopsAtTheLimitWithANote()
    {
        var ct = TestContext.Current.CancellationToken;
        const string url = GoogleCloudClient.CloudSqlHost + "/v1/projects/p/operations?instance=orders-db";
        var two = new FakeHandler(asked => Json(asked.Contains("pageToken", StringComparison.Ordinal) ? "{}" : "{\"nextPageToken\":\"a+b&c\"}"));

        var (pages, note) = await Client(two).GetPagesAsync(TokenText, url, "The API", "roles/some.viewer", ct);

        Assert.Equal(2, pages.Count);
        Assert.Null(note);
        Assert.Equal(url + "&pageToken=a+b&c", two.Urls[1]);

        var endless = new FakeHandler(_ => Json("{\"nextPageToken\":\"more\"}"));
        (pages, note) = await Client(endless).GetPagesAsync(TokenText, url, "The API", "roles/some.viewer", ct);
        Assert.Equal(GoogleCloudClient.MaxPages, pages.Count);
        Assert.Equal(GoogleCloudClient.MaxPages, endless.Urls.Count);
        Assert.NotNull(note);
    }

    [Theory]
    [InlineData(HttpStatusCode.Unauthorized, true)]
    [InlineData(HttpStatusCode.Forbidden, true)]
    [InlineData(HttpStatusCode.NotFound, true)]
    [InlineData(HttpStatusCode.TooManyRequests, false)]
    [InlineData(HttpStatusCode.BadGateway, false)]
    [InlineData(HttpStatusCode.OK, false)]
    public async Task ARefusalOrABadAnswer_NeverQuotesTheBodyOrTheToken(HttpStatusCode status, bool precondition)
    {
        var handler = new FakeHandler(_ => new HttpResponseMessage(status) { Content = new StringContent("answer-marker " + TokenText) });

        var fault = await Assert.ThrowsAnyAsync<Exception>(() => Client(handler).GetSeriesAsync(
            TokenText, Project, "filter", Now.AddMinutes(-15), Now, TestContext.Current.CancellationToken));

        Assert.Equal(precondition ? typeof(GoogleCloudPreconditionException) : typeof(InvalidOperationException), fault.GetType());
        Assert.DoesNotContain(TokenText, fault.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain("answer-marker", fault.ToString(), StringComparison.Ordinal);
        if (status == HttpStatusCode.Forbidden)
        {
            Assert.Contains(GoogleCloudClient.MonitoringRole, fault.Message, StringComparison.Ordinal);
        }
        else if (status == HttpStatusCode.Unauthorized)
        {
            Assert.DoesNotContain(GoogleCloudClient.MonitoringRole, fault.Message, StringComparison.Ordinal);
            Assert.Contains("credentialFile", fault.Message, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task ACredentialThatNeverAnswers_EndsAtTheTimeLimit()
    {
        var handler = new FakeHandler(_ => Json("{}"));
        var client = Client(handler, () => new TaskCompletionSource<ITokenAccess>().Task, TimeSpan.FromMilliseconds(200));

        var fault = await Assert.ThrowsAsync<GoogleCloudTimeoutException>(() => client.GetTokenAsync(TestContext.Current.CancellationToken));

        Assert.True(DarlingWorker.IsBackoffTimeout(fault, dropped: false));
        Assert.Empty(handler.Urls);
    }

    [Fact]
    public void TheStoredName_IsCheckedForItsServiceAndItsProject()
    {
        Assert.Null(GoogleCloudClient.Recheck(CloudSql, isAlloyDb: false));
        Assert.Null(GoogleCloudClient.Recheck(AlloyDb, isAlloyDb: true));
        Assert.NotNull(GoogleCloudClient.Recheck(CloudSql, isAlloyDb: true));
        Assert.NotNull(GoogleCloudClient.Recheck(AlloyDb, isAlloyDb: false));
        Assert.NotNull(GoogleCloudClient.Recheck(null, isAlloyDb: false));
        Assert.NotNull(GoogleCloudClient.Recheck("projects/x", isAlloyDb: false));
        Allow("another-project");
        Assert.Contains("allowedProjects", GoogleCloudClient.Recheck(CloudSql, isAlloyDb: false)!, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ACredentialFile_IsLoadedByItsKind_AndABadOneIsAPreconditionThatNeverQuotesIt()
    {
        var ct = TestContext.Current.CancellationToken;
        var path = Path.Combine(Path.GetTempPath(), "darling-google-" + Guid.NewGuid().ToString("N") + ".json");
        var config = new GoogleCloudConfig { CredentialFile = path };
        var missing = await Assert.ThrowsAsync<GoogleCloudPreconditionException>(() => GoogleCloudCredentials.BuildAsync(config));
        Assert.Contains("googleCloud.credentialFile", missing.Message, StringComparison.Ordinal);
        try
        {
            foreach (var bad in new[] { "key-marker", "[]", "{\"type\":\"key-marker\"}", "{\"type\":\"service_account\",\"private_key\":\"key-marker\"}" })
            {
                await File.WriteAllTextAsync(path, bad, ct);
                var fault = await Assert.ThrowsAsync<GoogleCloudPreconditionException>(() => GoogleCloudCredentials.BuildAsync(config));
                Assert.Contains("googleCloud.credentialFile", fault.Message, StringComparison.Ordinal);
                Assert.DoesNotContain("key-marker", fault.ToString(), StringComparison.Ordinal);
            }

            using var key = System.Security.Cryptography.RSA.Create(2048);
            await File.WriteAllTextAsync(path, System.Text.Json.JsonSerializer.Serialize(new Dictionary<string, string>
            {
                ["type"] = "service_account",
                ["project_id"] = Project,
                ["client_email"] = "reader@orders-project.iam.gserviceaccount.com",
                ["private_key"] = key.ExportPkcs8PrivateKeyPem(),
            }), ct);
            var loaded = Assert.IsType<GoogleCredential>(await GoogleCloudCredentials.BuildAsync(config));
            Assert.Equal(GoogleCloudCredentials.Scopes, Assert.IsType<ServiceAccountCredential>(loaded.UnderlyingCredential).Scopes);
        }
        finally
        {
            File.Delete(path);
        }
    }
}
