/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using Amazon.Runtime;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>#13283: the default credential chain is searched once while a host has no AWS credentials, and is never held back once it has some.</summary>
public sealed class AwsDefaultChainCredentialsTests
{
    [Fact]
    public async Task AHostWithoutCredentials_IsSearchedOnceUntilTheLifetimeEnds_AndFoundCredentialsAreNeverHeldBack()
    {
        var now = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        var searches = 0;
        var present = false;
        var chain = new AwsDefaultChainCredentials(
            async () =>
            {
                searches++;
                await Task.Yield();
                return present ? new ImmutableCredentials("a", "b", null) : throw new AmazonClientException("nothing found");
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

        async Task Fails() => await Assert.ThrowsAsync<AmazonClientException>(chain.GetCredentialsAsync);
    }
}
