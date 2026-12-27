/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Amazon;
using Amazon.RDS;
using Amazon.RDS.Model;
using Amazon.Runtime;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>#13283: the default credential chain is searched once while a host has no AWS credentials, and is never held back once it has some.</summary>
public sealed class AwsDefaultChainCredentialsTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AHostWithoutCredentials_IsSearchedOnceUntilTheLifetimeEnds_AndFoundCredentialsAreNeverHeldBack(bool asServiceException)
    {
        var now = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        var searches = 0;
        var present = false;
        var chain = new AwsDefaultChainCredentials(
            async () =>
            {
                searches++;
                await Task.Yield();
                return present ? new ImmutableCredentials("a", "b", null) : throw (asServiceException ? new AmazonServiceException("nothing found") : new AmazonClientException("nothing found"));
            },
            () => now);

        await Task.WhenAll(Fails(), Fails(), Fails());
        Assert.Equal(1, searches);

        now += AwsDefaultChainCredentials.NoneLifetime;
        await Fails();
        Assert.Equal(2, searches);

        present = true;
        await Fails();
        Assert.Equal(2, searches);

        now += AwsDefaultChainCredentials.NoneLifetime;
        Assert.Equal("a", (await chain.GetCredentialsAsync()).AccessKey);

        present = false;
        await Fails();
        present = true;
        Assert.Equal("a", (await chain.GetCredentialsAsync()).AccessKey);
        Assert.Equal(5, searches);

        async Task Fails()
        {
            var failure = await Record.ExceptionAsync(chain.GetCredentialsAsync);
            Assert.True(failure is AmazonClientException or AmazonServiceException, failure?.ToString());
        }
    }

    /// <summary>#13405: through a real SDK client, which asks for the credentials before it sends anything.</summary>
    [Fact]
    public async Task ASearchThatHangs_IsLeftAtTheRunsLimit_AndTheNextRunWaitsForTheSameSearch()
    {
        var ct = TestContext.Current.CancellationToken;
        var answer = new TaskCompletionSource<ImmutableCredentials>(TaskCreationOptions.RunContinuationsAsynchronously);
        var searches = 0;
        var chain = new AwsDefaultChainCredentials(() =>
        {
            Interlocked.Increment(ref searches);
            return answer.Task;
        });
        using var client = new AmazonRDSClient(chain, RegionEndpoint.USEast1);

        for (var run = 0; run < 2; run++)
        {
            await Assert.ThrowsAsync<RdsRunTimeoutException>(() => RdsRunLimit.RunAsync(
                    TimeSpan.FromSeconds(1), store: null, limited => client.DescribeDBInstancesAsync(new DescribeDBInstancesRequest(), limited), ct)
                .WaitAsync(TimeSpan.FromSeconds(30), ct));
        }

        Assert.Equal(1, searches);

        answer.SetResult(new ImmutableCredentials("a", "b", null));
        Assert.Equal("a", (await chain.GetCredentialsAsync()).AccessKey);
    }
}
