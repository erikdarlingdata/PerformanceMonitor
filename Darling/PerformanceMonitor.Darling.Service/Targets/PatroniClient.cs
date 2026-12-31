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
using System.Net;
using System.Net.Http;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>Where one server's Patroni REST API is: 1 to 5 base addresses, tried in order.</summary>
internal sealed record PatroniOptions
{
    internal const int MaxAddresses = PatroniUrlsSetting.MaxAddresses;

    public PatroniOptions(IReadOnlyList<Uri> addresses, bool trustServerCertificate)
    {
        ArgumentNullException.ThrowIfNull(addresses);
        if (addresses.Count is < 1 or > MaxAddresses || addresses.Any(a => a is null || !a.IsAbsoluteUri))
        {
            throw new ArgumentException("Patroni needs 1 to 5 absolute addresses.", nameof(addresses));
        }

        Addresses = addresses;
        TrustServerCertificate = trustServerCertificate;
    }

    public IReadOnlyList<Uri> Addresses { get; }

    public bool TrustServerCertificate { get; }
}

internal enum PatroniStatus
{
    Ok,
    Unreachable,
    NotPatroni,
    OtherCluster,
}

/// <summary>One member of <c>/cluster</c>. A field Patroni did not send, or sent with the wrong type, is null.</summary>
internal sealed record PatroniMember(
    string? Name, string? Role, string? State, long? Timeline, long? LagBytes, long? ReceiveLagBytes, long? ReplayLagBytes);

/// <summary>One row of <c>/history</c>: the timeline that ended, where, why, when (UTC) and who led next.</summary>
internal sealed record PatroniHistoryRow(long? Timeline, long? Lsn, string? Reason, DateTime? EventTimeUtc, string? NewLeader);

/// <summary>What every read says. <see cref="Message"/> is null when <see cref="Status"/> is Ok and never quotes a body.</summary>
internal abstract record PatroniResult
{
    public PatroniStatus Status { get; init; }

    public string? Message { get; init; }

    /// <summary>The address that answered, or that is not Patroni or belongs to another cluster.</summary>
    public string? Address { get; init; }

    public string? Scope { get; init; }

    /// <summary>Text, because it does not fit a signed 64-bit integer safely.</summary>
    public string? SystemIdentifier { get; init; }

    public string? Version { get; init; }

    /// <summary>False when either side had no system identifier, so the cluster was not compared.</summary>
    public bool IdentifierChecked { get; init; }
}

internal sealed record PatroniClusterResult : PatroniResult
{
    public bool? Paused { get; init; }

    /// <summary>Null when the answer had no member list.</summary>
    public IReadOnlyList<PatroniMember>? Members { get; init; }

    public bool MembersCut { get; init; }
}

internal sealed record PatroniHistoryResult : PatroniResult
{
    public IReadOnlyList<PatroniHistoryRow> Rows { get; init; } = [];

    public bool RowsCut { get; init; }
}

/// <summary>
/// Reads Patroni's REST API. It sends GET to <c>/patroni</c>, <c>/cluster</c> and <c>/history</c> only, follows no
/// redirect, and never calls an address an answer returns. A read throws only when the caller cancels it.
/// </summary>
internal sealed class PatroniClient
{
    /// <summary>The time limit of one address, both of its requests together.</summary>
    internal static readonly TimeSpan AddressTimeout = TimeSpan.FromSeconds(5);

    /// <summary>The largest answer read.</summary>
    internal const int MaxResponseBytes = 1024 * 1024;

    private const int MaxJsonDepth = 16;

    private static readonly HttpClient s_verified = CreateHttpClient(trustServerCertificate: false);
    private static readonly HttpClient s_unverified = CreateHttpClient(trustServerCertificate: true);

    private readonly HttpClient _verified;
    private readonly HttpClient _unverified;

    /// <summary>The per-address limit, replaced by a test with a short one.</summary>
    internal TimeSpan Timeout { get; init; } = AddressTimeout;

    public PatroniClient()
        : this(s_verified, s_unverified)
    {
    }

    /// <param name="verified">Used when certificates are checked.</param>
    /// <param name="unverified">Used only when the options say to trust the server certificate.</param>
    internal PatroniClient(HttpClient verified, HttpClient unverified)
    {
        _verified = verified ?? throw new ArgumentNullException(nameof(verified));
        _unverified = unverified ?? throw new ArgumentNullException(nameof(unverified));
    }

    private static HttpClient CreateHttpClient(bool trustServerCertificate)
    {
        var handler = WebhookConnectGuard.NewHandler(allowAutoRedirect: false);
        handler.UseProxy = false;
        handler.UseCookies = false;
        if (trustServerCertificate)
        {
#pragma warning disable CA5359 // The server entry's trustServerCertificate asks for this. No password or token is ever sent.
            handler.SslOptions = new SslClientAuthenticationOptions { RemoteCertificateValidationCallback = (_, _, _, _) => true };
#pragma warning restore CA5359
        }

        return new HttpClient(handler) { MaxResponseContentBufferSize = MaxResponseBytes, Timeout = System.Threading.Timeout.InfiniteTimeSpan };
    }

    public Task<PatroniClusterResult> ReadClusterAsync(PatroniOptions options, string? expectedSystemIdentifier, CancellationToken cancellationToken) =>
        ReadAsync(options, expectedSystemIdentifier, "/cluster", JsonValueKind.Object, PatroniParsing.Cluster, cancellationToken);

    public Task<PatroniHistoryResult> ReadHistoryAsync(PatroniOptions options, string? expectedSystemIdentifier, CancellationToken cancellationToken) =>
        ReadAsync(options, expectedSystemIdentifier, "/history", JsonValueKind.Array, PatroniParsing.History, cancellationToken);

    private async Task<T> ReadAsync<T>(
        PatroniOptions options, string? expected, string path, JsonValueKind shape, Func<JsonElement, T> parse, CancellationToken cancellationToken)
        where T : PatroniResult, new()
    {
        ArgumentNullException.ThrowIfNull(options);
        var http = options.TrustServerCertificate ? _unverified : _verified;
        var failures = new List<string>();
        T? otherCluster = null;
        T? notPatroni = null;

        foreach (var address in options.Addresses)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var name = address.Scheme + "://" + address.Authority;
            if (address.UserInfo.Length > 0)
            {
                failures.Add(name + ": not read, because the address has a user name in it");
                continue;
            }

            using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            limit.CancelAfter(Timeout);
            try
            {
                var (status, body) = await GetAsync(http, name + "/patroni", limit.Token).ConfigureAwait(false);
                if (status != HttpStatusCode.OK)
                {
                    failures.Add($"{name}: HTTP {(int)status}");
                    continue;
                }

                var node = PatroniParsing.Node(body, MaxJsonDepth);
                if (node is null)
                {
                    notPatroni ??= new T
                    {
                        Status = PatroniStatus.NotPatroni,
                        Address = name,
                        Message = name + " is not a Patroni address. The default port is 8008.",
                    };
                    continue;
                }

                var checkedIdentifier = !string.IsNullOrEmpty(expected) && node.SystemIdentifier is not null;
                if (checkedIdentifier && !string.Equals(expected, node.SystemIdentifier, StringComparison.Ordinal))
                {
                    otherCluster ??= new T
                    {
                        Status = PatroniStatus.OtherCluster,
                        Address = name,
                        Message = name + " belongs to a different cluster than this server.",
                        Scope = node.Scope,
                        SystemIdentifier = node.SystemIdentifier,
                        Version = node.Version,
                        IdentifierChecked = true,
                    };
                    continue;
                }

                (status, body) = await GetAsync(http, name + path, limit.Token).ConfigureAwait(false);
                if (status != HttpStatusCode.OK)
                {
                    failures.Add($"{name}: HTTP {(int)status}");
                    continue;
                }

                using var document = PatroniParsing.TryParse(body, MaxJsonDepth);
                if (document is null || document.RootElement.ValueKind != shape)
                {
                    failures.Add(name + ": unreadable answer");
                    continue;
                }

                return parse(document.RootElement) with
                {
                    Status = PatroniStatus.Ok,
                    Address = name,
                    Scope = node.Scope,
                    SystemIdentifier = node.SystemIdentifier,
                    Version = node.Version,
                    IdentifierChecked = checkedIdentifier,
                };
            }
            catch (Exception ex)
            {
                cancellationToken.ThrowIfCancellationRequested();
                failures.Add(name + ": " + Reason(ex));
            }
        }

        /* An address that answered says more than one that did not. */
        return otherCluster ?? notPatroni ?? new T
        {
            Status = PatroniStatus.Unreachable,
            Message = "Patroni did not answer. " + string.Join("; ", failures) + ".",
        };
    }

    private static async Task<(HttpStatusCode Status, byte[] Body)> GetAsync(HttpClient http, string url, CancellationToken cancellationToken)
    {
        using var response = await http.GetAsync(new Uri(url), cancellationToken).ConfigureAwait(false);
        return (response.StatusCode, await response.Content.ReadAsByteArrayAsync(cancellationToken).ConfigureAwait(false));
    }

    /// <summary>Why one address failed, in fixed words.</summary>
    private static string Reason(Exception failure)
    {
        if (failure is OperationCanceledException)
        {
            return "timeout";
        }

        for (var ex = failure; ex is not null; ex = ex.InnerException)
        {
            if (ex.Message == WebhookConnectGuard.RefusalText)
            {
                return "not read, because the host resolves to a link-local address or a cloud instance address";
            }

            if (ex is AuthenticationException)
            {
                return "TLS failed (or it wants a client certificate, not supported)";
            }

            if (ex is SocketException { SocketErrorCode: SocketError.HostNotFound })
            {
                return "the host name did not resolve";
            }

            if (ex is SocketException { SocketErrorCode: SocketError.ConnectionRefused })
            {
                return "refused";
            }
        }

        return failure is HttpRequestException { HttpRequestError: HttpRequestError.ConfigurationLimitExceeded }
            ? "unreadable answer"
            : "the connection failed";
    }
}
