/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using Amazon;
using Amazon.Runtime;
using Amazon.Runtime.Credentials;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// The SDK's default credential chain for a server with no AWS role (#13283). The SDK repeats a search that found nothing on every call, about
/// 16 seconds each on a host outside AWS, and it takes no cancellation, so a run's time limit cannot end it. A failed first search is kept for
/// <see cref="NoneLifetime"/>. Once credentials were found, every call asks the SDK, which refreshes them.
/// </summary>
[SuppressMessage("Design", "CA1001:Types that own disposable fields should be disposable",
    Justification = "The gate lives as long as the process, and its wait handle is never taken.")]
internal sealed class AwsDefaultChainCredentials(Func<Task<ImmutableCredentials>> read, Func<DateTime>? clock = null) : AWSCredentials
{
    internal static readonly TimeSpan NoneLifetime = AwsHostCredentials.UnreachableLifetime;

    private static readonly ConcurrentDictionary<string, AwsDefaultChainCredentials> s_byRegion = new(StringComparer.Ordinal);

    private readonly Func<DateTime> _clock = clock ?? (() => DateTime.UtcNow);
    private readonly SemaphoreSlim _gate = new(1, 1);
    private volatile bool _found;
    private (string Failure, DateTime AtUtc)? _none;

    /// <summary>The process's one search for a region. The region configures the calls some sources make.</summary>
    public static AwsDefaultChainCredentials For(string region) => s_byRegion.GetOrAdd(region, static r => new AwsDefaultChainCredentials(() => ReadAsync(r)));

    public override ImmutableCredentials GetCredentials() => GetCredentialsAsync().GetAwaiter().GetResult();

    public override async Task<ImmutableCredentials> GetCredentialsAsync()
    {
        if (_found)
        {
            return await read().ConfigureAwait(false);
        }

        await _gate.WaitAsync().ConfigureAwait(false);

        try
        {
            if (_none is { } none && _clock() - none.AtUtc < NoneLifetime)
            {
                throw new AmazonClientException(none.Failure);
            }

            return await SearchAsync().ConfigureAwait(false);
        }
        finally
        {
            _gate.Release();
        }
    }

    private async Task<ImmutableCredentials> SearchAsync()
    {
        try
        {
            var credentials = await read().ConfigureAwait(false);
            _found = true;
            return credentials;
        }
        catch (AmazonClientException ex)
        {
            var failure = "No AWS credentials were found on the monitoring host. Give the service AWS credentials (an instance profile, a task role, "
                + $"environment variables or a shared profile) and restart it, or wait up to {NoneLifetime.TotalMinutes:0} minutes. "
                + $"Or set an AWS role on this server. The AWS SDK said: {ex.Message}";
            _none = (failure, _clock());
            throw new AmazonClientException(failure, ex);
        }
    }

    /// <summary>On the pool, because parts of the chain block before their first await.</summary>
    private static Task<ImmutableCredentials> ReadAsync(string region) => Task.Run(async () =>
    {
        var source = await DefaultAWSCredentialsIdentityResolver.GetCredentialsAsync(
            AwsAssumedRoleCredentials.CreateStsConfig(RegionEndpoint.GetBySystemName(region))).ConfigureAwait(false);
        return await source.GetCredentialsAsync().ConfigureAwait(false);
    });
}
