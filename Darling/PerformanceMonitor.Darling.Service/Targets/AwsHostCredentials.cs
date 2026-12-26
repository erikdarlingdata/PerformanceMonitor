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
using Amazon.Runtime.Credentials;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// Whether the service has AWS credentials of its own (#13242), for the SQL Servers on RDS that name no role. Off AWS the default chain
/// ends in a metadata call that waits for its timeout, so one search answers for every such server, and "none" is kept for
/// <see cref="NoneLifetime"/>, or for <see cref="UnreachableLifetime"/> on a host that has had some.
/// Credentials once found are not searched for again until a read under them gets no answer from AWS.
/// <para>That failure is kept for <see cref="UnreachableLifetime"/>, for all such servers of the region, so they do not each wait for the time limit.</para>
/// </summary>
[SuppressMessage("Design", "CA1001:Types that own disposable fields should be disposable",
    Justification = "The gate lives as long as the runner that owns it, and its wait handle is never taken.")]
internal sealed class AwsHostCredentials(Func<string, Task>? resolve = null, Func<DateTime>? clock = null)
{
    internal static readonly TimeSpan NoneLifetime = TimeSpan.FromHours(1);

    /// <summary>The longest one search may take. A chain that is still waiting then counts as none.</summary>
    internal static readonly TimeSpan SearchLimit = TimeSpan.FromSeconds(10);

    /// <summary>How long a region that gave no answer is not asked again.</summary>
    internal static readonly TimeSpan UnreachableLifetime = TimeSpan.FromMinutes(15);

    /// <summary>The longest one run of a collector that asks AWS may take. A log read has the limits of <see cref="RdsLogSource"/>.</summary>
    internal TimeSpan RunLimit { get; init; } = GoogleCloudClient.RequestTimeout;

    private readonly ConcurrentDictionary<(string Region, bool CloudWatch), (string Failure, DateTime AtUtc)> _unreachable = new();
    private readonly Func<string, Task> _resolve = resolve ?? ResolveAsync;
    private readonly Func<DateTime> _clock = clock ?? (() => DateTime.UtcNow);
    private readonly SemaphoreSlim _gate = new(1, 1);
    private volatile bool _found;
    private bool _foundBefore;
    private DateTime? _noneAtUtc;

    /// <summary>True when the default chain gives credentials. <paramref name="region"/> only configures the search.</summary>
    public async Task<bool> ExistAsync(string region, CancellationToken cancellationToken)
    {
        if (_found)
        {
            return true;
        }

        await _gate.WaitAsync(cancellationToken);

        try
        {
            if (_found || (_noneAtUtc is { } at && _clock() - at < (_foundBefore ? UnreachableLifetime : NoneLifetime)))
            {
                return _found;
            }

            try
            {
                await _resolve(region).WaitAsync(SearchLimit, cancellationToken);
                _found = _foundBefore = true;
            }
            catch (Exception) when (!cancellationToken.IsCancellationRequested)
            {
                _noneAtUtc = _clock();
            }

            return _found;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// The failure held for a region, or null when it can be asked. The metrics read asks RDS and CloudWatch, which can have separate routes, so
    /// its failure does not hold back the reads that ask RDS alone.
    /// </summary>
    public string? HeldFailure(string region, bool readsCloudWatch) => Held(region, false) ?? (readsCloudWatch ? Held(region, true) : null);

    /// <summary>Keeps a failure without an answer from AWS. The credentials can be gone, so they are searched for again.</summary>
    public void Unreachable(string region, bool readsCloudWatch, string failure)
    {
        _unreachable[(region, readsCloudWatch)] = (failure, _clock());
        _found = false;
    }

    private string? Held(string region, bool cloudWatch) =>
        _unreachable.TryGetValue((region, cloudWatch), out var held) && _clock() - held.AtUtc < UnreachableLifetime ? held.Failure : null;

    /// <summary>On the pool, because parts of the chain block before their first await.</summary>
    private static Task ResolveAsync(string region) => Task.Run(async () =>
    {
        var source = await DefaultAWSCredentialsIdentityResolver.GetCredentialsAsync(
            AwsAssumedRoleCredentials.CreateStsConfig(RegionEndpoint.GetBySystemName(region)));
        await source.GetCredentialsAsync();
    });
}
