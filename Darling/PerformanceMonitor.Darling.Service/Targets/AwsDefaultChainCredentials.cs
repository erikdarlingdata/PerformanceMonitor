/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Amazon;
using Amazon.Runtime;
using Amazon.Runtime.Credentials;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// The SDK's default credential chain for a server with no AWS role (#13283). The SDK repeats a search that found nothing on every call, about
/// 16 seconds each on a host outside AWS, and it takes no cancellation. A failed first search is kept for <see cref="NoneLifetime"/>. Once
/// credentials were found, every call asks the SDK, which refreshes them.
/// <para>At most one search runs. A run leaves it at its own time limit (<see cref="RdsRunLimit.Current"/>), the search goes on, and later
/// calls wait for that same search (#13405).</para>
/// </summary>
internal sealed class AwsDefaultChainCredentials(Func<Task<ImmutableCredentials>> read, Func<DateTime>? clock = null) : AWSCredentials
{
    internal static readonly TimeSpan NoneLifetime = AwsHostCredentials.UnreachableLifetime;

    private static readonly ConcurrentDictionary<string, AwsDefaultChainCredentials> s_byRegion = new(StringComparer.Ordinal);

    private readonly Func<DateTime> _clock = clock ?? (() => DateTime.UtcNow);
    private readonly object _lock = new();
    private Task<ImmutableCredentials>? _search;
    private bool _found;
    private (string Failure, DateTime AtUtc)? _none;

    /// <summary>The process's one search for a region. The region configures the calls some sources make.</summary>
    public static AwsDefaultChainCredentials For(string region) => s_byRegion.GetOrAdd(region, static r => new AwsDefaultChainCredentials(() => ReadAsync(r)));

    public override ImmutableCredentials GetCredentials() => GetCredentialsAsync().GetAwaiter().GetResult();

    public override async Task<ImmutableCredentials> GetCredentialsAsync() =>
        await RunningSearch().WaitAsync(RdsRunLimit.Current).ConfigureAwait(false);

    private Task<ImmutableCredentials> RunningSearch()
    {
        lock (_lock)
        {
            if (_search is { IsCompleted: false } running)
            {
                return running;
            }

            if (!_found && _none is { } none && _clock() - none.AtUtc < NoneLifetime)
            {
                throw new AmazonClientException(none.Failure);
            }

            /* On the pool, because parts of the chain block before their first await. */
            _search = Task.Run(SearchAsync);
            _ = _search.ContinueWith(t => t.Exception, CancellationToken.None, TaskContinuationOptions.OnlyOnFaulted, TaskScheduler.Default);
            return _search;
        }
    }

    private async Task<ImmutableCredentials> SearchAsync()
    {
        try
        {
            var credentials = await read().ConfigureAwait(false);

            lock (_lock)
            {
                _found = true;
            }

            return credentials;
        }
        catch (Exception ex) when (ex is AmazonClientException or AmazonServiceException)
        {
            lock (_lock)
            {
                if (_found)
                {
                    throw;
                }

                var failure = "No AWS credentials were found on the monitoring host. Give the service AWS credentials (an instance profile, a task role, "
                    + $"environment variables or a shared profile) and restart it, or wait up to {NoneLifetime.TotalMinutes:0} minutes. "
                    + $"Or set an AWS role on this server. The AWS SDK said: {ex.Message}";
                _none = (failure, _clock());
                throw new AmazonClientException(failure, ex);
            }
        }
    }

    private static async Task<ImmutableCredentials> ReadAsync(string region)
    {
        var source = await DefaultAWSCredentialsIdentityResolver.GetCredentialsAsync(
            AwsAssumedRoleCredentials.CreateStsConfig(RegionEndpoint.GetBySystemName(region))).ConfigureAwait(false);
        return await source.GetCredentialsAsync().ConfigureAwait(false);
    }
}
