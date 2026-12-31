/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Data.Common;
using System.Diagnostics;
using System.IO;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Amazon.Runtime;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// The time limit of a read from AWS (#13242, #13272). A server's collectors run one after the other, so a read that waits for an endpoint
/// without an answer holds back that server's own statistics.
/// </summary>
internal static class RdsRunLimit
{
    private static readonly AsyncLocal<CancellationToken> s_current = new();

    /// <summary>The token of the run this call is part of, or none outside a run. The AWS SDK asks for credentials without the token of the
    /// call that needs them, so <see cref="AwsDefaultChainCredentials"/> takes it from here (#13405).</summary>
    public static CancellationToken Current => s_current.Value;

    /// <summary>The read under its time limit, with the role's credentials fetched first when the server has a role.</summary>
    public static Task<T> RunAsync<T>(
        TimeSpan limit, AwsRoleCredentialCache? roles, AwsRoleKey? role, string region, RdsStorePhase? store,
        Func<CancellationToken, Task<T>> read, CancellationToken cancellationToken) =>
        RunAsync(limit, store, async limited =>
        {
            if (roles is not null && role is { } key)
            {
                await AssumeAsync(roles, key, region, limit, limited, cancellationToken);
            }

            return await read(limited);
        }, cancellationToken);

    /// <summary>
    /// The read under its time limit. A cancellation that is not the caller's becomes <see cref="RdsRunTimeoutException"/>, wherever it
    /// came from in the AWS SDK: an <see cref="OperationCanceledException"/> would end the server's whole pass. So does a role that STS gave no
    /// answer for, with its own message, which names the role.
    /// </summary>
    public static async Task<T> RunAsync<T>(TimeSpan limit, RdsStorePhase? store, Func<CancellationToken, Task<T>> read, CancellationToken cancellationToken)
    {
        using var limited = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        limited.CancelAfter(limit);
        s_current.Value = limited.Token;
        var started = Stopwatch.GetTimestamp();

        try
        {
            return await read(limited.Token);
        }
        catch (AwsRoleAssumeException ex) when (!cancellationToken.IsCancellationRequested && ex.IsUnanswered)
        {
            throw new RdsRunTimeoutException(ex.Message, ex);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested
            && (ex is OperationCanceledException || (limited.IsCancellationRequested && IsReadFailure(ex) && !WasAnswered(ex))))
        {
            throw limited.IsCancellationRequested && store?.HeldTheRun(Stopwatch.GetElapsedTime(started)) == true
                ? new RdsRunTimeoutException(
                    $"The monitoring store took most of the {limit.TotalSeconds:0} seconds that this run may take. The next run retries.", ex) { StoreWasSlow = true }
                : new RdsRunTimeoutException($"The AWS read did not finish within {limit.TotalSeconds:0} seconds. The next run retries.", ex);
        }
    }

    /// <summary>
    /// Gets the role's credentials before the ingest, because the AWS SDK asks for them without the run's token (#13242). Nothing is stored yet, so the
    /// wait can be left. The refresh goes on, and the next run of any server with the role uses its answer.
    /// </summary>
    private static async Task AssumeAsync(
        AwsRoleCredentialCache roles, AwsRoleKey role, string region, TimeSpan limit, CancellationToken limited, CancellationToken cancellationToken)
    {
        var credentials = roles.For(role, region);

        /* On the pool, because parts of the default chain block before their first await. */
        var refresh = Task.Run(credentials.GetCredentialsAsync, CancellationToken.None);
        _ = refresh.ContinueWith(t => t.Exception, CancellationToken.None, TaskContinuationOptions.OnlyOnFaulted, TaskScheduler.Default);

        try
        {
            await refresh.WaitAsync(limited);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw AwsRoleAssumeException.ForTimeout(role, region, limit);
        }
    }

    /// <summary>
    /// True when AWS or the monitoring store answered with an error, so the failure is not a missing route or missing credentials. The SDK also
    /// raises an <see cref="AmazonServiceException"/> of its own, without a status and a code, when it finds no credentials.
    /// </summary>
    public static bool WasAnswered(Exception ex)
    {
        for (Exception? current = ex; current is not null; current = current.InnerException)
        {
            if (current is DbException || (current is AmazonServiceException service && (service.StatusCode != 0 || !string.IsNullOrEmpty(service.ErrorCode))))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>A failure to reach AWS, as the SDK raises it or as an ingestor wraps it.</summary>
    private static bool IsReadFailure(Exception ex) =>
        ex is RdsControlPlaneUnavailableException or PiMetricsUnavailableException or AmazonServiceException or AmazonClientException
            or HttpRequestException or IOException or TimeoutException;
}

/// <summary>An AWS read ran out of time, or STS gave no answer for the server's role (#13242). The worker tries such a collector less often.</summary>
internal sealed class RdsRunTimeoutException(string message, Exception innerException) : Exception(message, innerException)
{
    /// <summary>The monitoring store took the time, so the run says nothing about AWS.</summary>
    public bool StoreWasSlow { get; init; }
}
