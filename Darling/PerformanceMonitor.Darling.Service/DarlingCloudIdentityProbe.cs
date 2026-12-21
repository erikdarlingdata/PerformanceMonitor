/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Net.Http;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Darling.Service;

/// <summary>The store host's cloud instance identity (#4214 part 2b): the EC2 instance type or Azure VM size.
/// <see cref="Provider"/> is <c>"aws"</c> or <c>"azure"</c>, or null when nothing was found. A failed probe is an
/// empty answer, never an error.</summary>
internal readonly record struct CloudIdentity(string? Provider, string? InstanceType)
{
    /// <summary>Nothing found — a timeout, a non-2xx response, a redirect, an oversized body, or a value that
    /// fails <see cref="DarlingCloudIdentityProbe.ValuePattern"/> all collapse to this one result (ruling 2/4).</summary>
    internal static readonly CloudIdentity None = new(null, null);
}

/// <summary>
/// Probes the link-local instance metadata endpoint for the cloud instance type or VM size (#4214 part 2b). Called only
/// from <see cref="DarlingStoreHostProfile.GatherAsync"/>, never from startup, so a host with no metadata endpoint never
/// pays the probe on each collection cycle.
///
/// <para><b>Safety.</b> <see cref="CreateHandler"/> builds a handler used for nothing else: no proxy and no redirects,
/// so a request cannot leave the link-local address. Every request targets the IP literal <see cref="MetadataHost"/>,
/// so no DNS name is resolved. The whole probe shares ONE <see cref="ProbeBudget"/> from a single cancellation source,
/// so a slow first hop cannot spend it twice. A body is read only up to <see cref="MaxResponseBytes"/>, and the final
/// value must match <see cref="ValuePattern"/>. Any failure the probe causes itself returns <see cref="CloudIdentity.None"/>
/// rather than throwing. The caller's own cancellation still throws <see cref="OperationCanceledException"/>, so
/// <see cref="StoreHostProfileCache"/>'s single-flight gather never caches a wrong "not found".</para>
/// </summary>
internal static class DarlingCloudIdentityProbe
{
    /// <summary>The link-local instance metadata address both clouds use. Referenced from doc comments only —
    /// every request URL below is written out as its own literal so nothing here risks a runtime string-concat
    /// mistake landing on a different host.</summary>
    internal const string MetadataHost = "169.254.169.254";

    private const string Ec2TokenUrl = "http://169.254.169.254/latest/api/token";
    private const string Ec2InstanceTypeUrl = "http://169.254.169.254/latest/meta-data/instance-type";
    private const string AzureVmSizeUrl =
        "http://169.254.169.254/metadata/instance/compute/vmSize?api-version=2021-02-01&format=text";

    private const string Ec2TokenTtlHeader = "X-aws-ec2-metadata-token-ttl-seconds";
    private const string Ec2TokenHeader = "X-aws-ec2-metadata-token";

    /// <summary>The TTL this probe asks for on its IMDSv2 token. The token is used once, for the very next
    /// request, and never persisted — the value only needs to outlive the round trip within
    /// <see cref="ProbeBudget"/>. IMDSv2 accepts 1 to 21,600 seconds here; 60 is comfortably enough for a round
    /// trip bounded by a 200 ms budget, not the minimum IMDSv2 allows.</summary>
    private const string Ec2TokenTtlSeconds = "60";

    /// <summary>The total budget for the whole probe, shared by the EC2 and Azure attempts. Also the handler's
    /// <c>ConnectTimeout</c>, so a cancelled connect cannot keep retrying after disposal. Internal so
    /// <see cref="DarlingCloudIdentityProbeTests"/> can assert the handler uses it.</summary>
    internal static readonly TimeSpan ProbeBudget = TimeSpan.FromMilliseconds(200);

    /// <summary>The response cap (ruling 2): a body is read only up to this many bytes, then rejected as
    /// oversized. Every real value here — an EC2 instance type, an EC2 IMDSv2 token, an Azure VM size — is
    /// well under this.</summary>
    private const int MaxResponseBytes = 256;

    /// <summary>The only values accepted as the reported instance type or VM size. Not applied to the intermediate EC2 token,
    /// which legitimately carries <c>+</c>, <c>/</c> and <c>=</c>. Anchored with <c>\z</c>, not <c>$</c>: <c>$</c> also
    /// matches before a trailing <c>\n</c>, which would let a smuggled newline pass.</summary>
    internal static readonly Regex ValuePattern = new(@"^[A-Za-z0-9._-]{1,64}\z", RegexOptions.Compiled);

    /// <summary>The production entry point: builds this probe's own handler (ruling 2) and runs it.</summary>
    internal static async Task<CloudIdentity> ProbeAsync(CancellationToken cancellationToken)
    {
        /* The two-argument overload never disposes the handler it is given (tests pass their own fake), so
           the production path owns and disposes the handler it creates. */
        using var handler = CreateHandler();
        return await ProbeAsync(handler, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>This probe's own handler, never shared with another outbound call. <c>ConnectTimeout</c> bounds a stuck
    /// handshake to the probe budget. <c>MaxResponseDrainSize = 0</c> keeps disposal from draining up to the 1 MiB default.
    /// <c>ActivityHeadersPropagator = null</c> keeps a diagnostic listener from adding <c>traceparent</c> or <c>baggage</c>
    /// to a request bound for a metadata endpoint.</summary>
    internal static HttpMessageHandler CreateHandler() => new SocketsHttpHandler
    {
        UseProxy = false,
        AllowAutoRedirect = false,
        ConnectTimeout = ProbeBudget,
        MaxResponseDrainSize = 0,
        ActivityHeadersPropagator = null,
    };

    /// <summary>The handler-injectable core a fake <see cref="HttpMessageHandler"/> drives in tests.</summary>
    internal static async Task<CloudIdentity> ProbeAsync(HttpMessageHandler handler, CancellationToken cancellationToken)
    {
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(ProbeBudget);

        /* MaxResponseContentBufferSize caps even a buffered read at MaxResponseBytes + 1 — one byte past the
           cap is enough to tell "oversized" from "exactly at the cap" without ever buffering a large body. */
        using var client = new HttpClient(handler, disposeHandler: false)
        {
            Timeout = Timeout.InfiniteTimeSpan,
            MaxResponseContentBufferSize = MaxResponseBytes + 1,
        };

        try
        {
            var ec2 = await TryEc2Async(client, budget.Token).ConfigureAwait(false);
            if (ec2 is not null)
            {
                return new CloudIdentity("aws", ec2);
            }

            var azure = await TryAzureAsync(client, budget.Token).ConfigureAwait(false);
            return azure is not null ? new CloudIdentity("azure", azure) : CloudIdentity.None;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            /* The CALLER's own token was cancelled — not the probe's 200 ms budget expiring. That must
               propagate rather than collapse to CloudIdentity.None, so StoreHostProfileCache's single-flight
               gather (which only caches a gather that returns normally) never caches a wrong "not found" for a
               caller that gave up mid-probe. */
            throw;
        }
        catch
        {
            /* Ruling 4: a failure here is never an error. A timeout (OperationCanceledException off the budget
               token), a connection failure, a malformed response header — all the same "not found" answer. */
            return CloudIdentity.None;
        }
    }

    /// <summary>EC2's IMDSv2 round trip: a PUT for a short-lived token, then a GET carrying it. No IMDSv1
    /// fallback — the issue's ruling names IMDSv2 only, and an unauthenticated v1 GET would be a second way to
    /// reach the same data that this probe deliberately does not add.</summary>
    private static async Task<string?> TryEc2Async(HttpClient client, CancellationToken cancellationToken)
    {
        using var tokenRequest = new HttpRequestMessage(HttpMethod.Put, Ec2TokenUrl);
        tokenRequest.Headers.Add(Ec2TokenTtlHeader, Ec2TokenTtlSeconds);

        using var tokenResponse = await client
            .SendAsync(tokenRequest, HttpCompletionOption.ResponseHeadersRead, cancellationToken)
            .ConfigureAwait(false);
        var token = await ReadCappedValueAsync(tokenResponse, cancellationToken).ConfigureAwait(false);
        if (token is null)
        {
            return null;
        }

        using var metadataRequest = new HttpRequestMessage(HttpMethod.Get, Ec2InstanceTypeUrl);
        metadataRequest.Headers.Add(Ec2TokenHeader, token);

        using var metadataResponse = await client
            .SendAsync(metadataRequest, HttpCompletionOption.ResponseHeadersRead, cancellationToken)
            .ConfigureAwait(false);
        var value = await ReadCappedValueAsync(metadataResponse, cancellationToken).ConfigureAwait(false);
        return value is not null && ValuePattern.IsMatch(value) ? value : null;
    }

    /// <summary>Azure's single unauthenticated GET, gated on the <c>Metadata: true</c> header every Azure
    /// metadata endpoint requires.</summary>
    private static async Task<string?> TryAzureAsync(HttpClient client, CancellationToken cancellationToken)
    {
        using var request = new HttpRequestMessage(HttpMethod.Get, AzureVmSizeUrl);
        request.Headers.Add("Metadata", "true");

        using var response = await client
            .SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken)
            .ConfigureAwait(false);
        var value = await ReadCappedValueAsync(response, cancellationToken).ConfigureAwait(false);
        return value is not null && ValuePattern.IsMatch(value) ? value : null;
    }

    /// <summary>Reads a body capped at <see cref="MaxResponseBytes"/>. A non-2xx status (a redirect included, since
    /// auto-redirect is off) or an oversized body returns null. The text is not pattern-checked here: the EC2 token is
    /// never checked and the final value always is, and both share this read.</summary>
    private static async Task<string?> ReadCappedValueAsync(HttpResponseMessage response, CancellationToken cancellationToken)
    {
        if (!response.IsSuccessStatusCode)
        {
            return null;
        }

        var stream = await response.Content.ReadAsStreamAsync(cancellationToken).ConfigureAwait(false);
        await using (stream.ConfigureAwait(false))
        {
            var buffer = new byte[MaxResponseBytes + 1];
            var total = 0;
            int read;
            while (total < buffer.Length
                   && (read = await stream.ReadAsync(buffer.AsMemory(total, buffer.Length - total), cancellationToken).ConfigureAwait(false)) > 0)
            {
                total += read;
            }

            if (total > MaxResponseBytes)
            {
                return null;
            }

            var text = Encoding.UTF8.GetString(buffer, 0, total).Trim();
            return text.Length == 0 ? null : text;
        }
    }
}
