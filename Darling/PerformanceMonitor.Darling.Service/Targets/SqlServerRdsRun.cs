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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amazon.Runtime;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// Runs an RDS reader for a SQL Server (#13242). The cloud figures of a SQL Server are optional: without an AWS role, a server that
/// AWS cannot be asked about ends as a run that did not look, with a note that says what to set. With a role, a failure
/// travels to the worker as it does for a PostgreSQL server.
/// <para>These runs share one pass with the server's SQL collectors, so a run has one time limit, <see cref="AwsHostCredentials.RunLimit"/>.</para>
/// </summary>
internal static class SqlServerRdsRun
{
    private const string NotLooked = " - " + CollectorHealthClassifier.DidNotLookNoteWords;

    internal const string NoCredentialsNote =
        "No AWS credentials were found on the monitoring host, so AWS was not asked. To read this server's cloud figures, give the service "
        + "AWS credentials (an instance profile, a task role, environment variables or a shared profile) and restart it, or wait up to an hour"
        + NotLooked;

    /// <summary>The host name in a SQL Server connection string's data source, without the protocol, the port and the instance.</summary>
    internal static string HostOf(string connectionString)
    {
        var source = new SqlConnectionStringBuilder(connectionString).DataSource.Trim();
        var colon = source.IndexOf(':', StringComparison.Ordinal);

        if (colon >= 0 && source[..colon].ToLowerInvariant() is "tcp" or "admin" or "np" or "lpc")
        {
            source = source[(colon + 1)..];
        }

        var end = source.IndexOfAny([',', '\\']);
        return (end < 0 ? source : source[..end]).Trim();
    }

    public static async Task<(RdsIngestOutcome Outcome, string? Note)> RunAsync(
        ServerRuntime server, AwsHostCredentials hostCredentials, AwsRoleCredentialCache roles, bool readsCloudWatch,
        Func<string, RdsStorePhase, CancellationToken, Task<RdsIngestOutcome>> ingest, CancellationToken cancellationToken)
    {
        var host = HostOf(server.ConnectionString);

        if (RdsEndpoint.TryParse(host) is not { } endpoint)
        {
            return (RdsIngestOutcome.NotReached,
                $"This server is reached as '{host}', which is not an Amazon RDS endpoint name, so there is no instance identifier to ask AWS for. "
                + "Use the instance's RDS endpoint as the server name to read its cloud figures" + NotLooked);
        }

        var limit = hostCredentials.RunLimit;
        var store = new RdsStorePhase();

        if (server.Config.AwsRoleKey is { } role)
        {
            return (await LimitedAsync(limit, store, async limited =>
            {
                await AssumeAsync(roles, role, endpoint.Region, limit, limited, cancellationToken);
                return await ingest(host, store, limited);
            }, cancellationToken), null);
        }

        if (hostCredentials.HeldFailure(endpoint.Region, readsCloudWatch) is { } held)
        {
            return (RdsIngestOutcome.NotReached, NotReachableNote(endpoint.Region, held));
        }

        if (!await hostCredentials.ExistAsync(endpoint.Region, cancellationToken))
        {
            return (RdsIngestOutcome.NotReached, NoCredentialsNote);
        }

        try
        {
            return (await LimitedAsync(limit, store, limited => ingest(host, store, limited), cancellationToken), null);
        }
        catch (RdsTargetLoginException ex)
        {
            return (RdsIngestOutcome.NotReached, ex.Message.TrimEnd('.') + NotLooked);
        }
        catch (RdsEndpointMismatchException)
        {
            return (RdsIngestOutcome.NotReached,
                $"The AWS account of the service's credentials has no RDS instance with the endpoint '{host}'. "
                + "If the instance is in another account, set an AWS role of that account on the server" + NotLooked);
        }
        catch (RdsControlPlaneUnavailableException ex) when (ex.IsAuthorizationFailure || IsRejectedCredential(ex))
        {
            return (RdsIngestOutcome.NotReached with { Rows = ex.RowsStored },
                $"AWS refused the service's own credentials: they have expired, or they lack {string.Join(", ", ex.RequiredActions)}. "
                + "Grant that to the service's AWS identity, or set an AWS role on the server" + NotLooked);
        }
        catch (Exception ex) when (ex is RdsRunTimeoutException { StoreWasSlow: false } or RdsControlPlaneUnavailableException && !WasAnswered(ex))
        {
            var failure = ex is RdsRunTimeoutException ? "timeout" : ex.InnerException?.GetType().Name ?? ex.GetType().Name;
            hostCredentials.Unreachable(endpoint.Region, store.AskedCloudWatch, failure);

            return (RdsIngestOutcome.NotReached with { Rows = (ex as RdsControlPlaneUnavailableException)?.RowsStored ?? 0 }, NotReachableNote(endpoint.Region, failure));
        }
    }

    private static string NotReachableNote(string region, string failure) =>
        $"AWS gave no answer in {region} ({failure}): the monitoring host has no route to the RDS or CloudWatch endpoint, or the service's AWS credentials are gone. "
        + "Open the route or renew the credentials. It is tried again within "
        + $"{AwsHostCredentials.UnreachableLifetime.TotalMinutes:0} minutes" + NotLooked;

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
    /// The read under its time limit. A cancellation that is not the caller's becomes <see cref="RdsRunTimeoutException"/>, wherever it
    /// came from in the AWS SDK: an <see cref="OperationCanceledException"/> would end the server's whole pass. So does a role that STS gave no
    /// answer for, with its own message, which names the role.
    /// </summary>
    private static async Task<RdsIngestOutcome> LimitedAsync(
        TimeSpan limit, RdsStorePhase store, Func<CancellationToken, Task<RdsIngestOutcome>> read, CancellationToken cancellationToken)
    {
        using var limited = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        limited.CancelAfter(limit);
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
            && (ex is OperationCanceledException || (limited.IsCancellationRequested && ex is RdsControlPlaneUnavailableException && !WasAnswered(ex))))
        {
            throw limited.IsCancellationRequested && store.HeldTheRun(Stopwatch.GetElapsedTime(started))
                ? new RdsRunTimeoutException(
                    $"The monitoring store took most of the {limit.TotalSeconds:0} seconds that this run may take. The next run retries.", ex) { StoreWasSlow = true }
                : new RdsRunTimeoutException($"The AWS read did not finish within {limit.TotalSeconds:0} seconds. The next run retries.", ex);
        }
    }

    /// <summary>
    /// True when AWS or the monitoring store answered with an error, so the failure is not a missing route or missing credentials. The SDK also
    /// raises an <see cref="AmazonServiceException"/> of its own, without a status and a code, when it finds no credentials.
    /// </summary>
    private static bool WasAnswered(Exception ex)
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

    /// <summary>AWS does not accept the credentials themselves. Some services answer this with HTTP 400, so it is read from the code.</summary>
    private static bool IsRejectedCredential(Exception ex)
    {
        for (Exception? current = ex; current is not null; current = current.InnerException)
        {
            if (current is AmazonServiceException { ErrorCode: { } code }
                && new[] { "ExpiredToken", "InvalidClientTokenId", "UnrecognizedClient", "SignatureDoesNotMatch", "InvalidSignature", "MissingAuthenticationToken" }
                    .Any(known => code.StartsWith(known, StringComparison.OrdinalIgnoreCase)))
            {
                return true;
            }
        }

        return false;
    }
}

/// <summary>The AWS read of a SQL Server on RDS ran out of time, or STS gave no answer for its role (#13242). The worker tries such a collector less often.</summary>
internal sealed class RdsRunTimeoutException(string message, Exception innerException) : Exception(message, innerException)
{
    /// <summary>The monitoring store took the time, so the run says nothing about AWS.</summary>
    public bool StoreWasSlow { get; init; }
}
