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
using System.Threading;
using System.Threading.Tasks;
using Amazon.RDS;
using Amazon.RDS.Model;
using Amazon.Runtime;
using Npgsql;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12056: a role whose credentials expire and cannot be refreshed fails inside an AWS call, and the reader wraps every fault as
/// <see cref="RdsControlPlaneUnavailableException"/>. The signals and cluster ingestors must still raise the role fault, or the worker records a
/// missing grant on the monitoring host's own role. The events ingestor has the same arm, covered in <c>PgInstanceEventsLiveTests</c>.
/// </summary>
public class RdsControlPlaneRoleFailureTests
{
    private const string InstanceHost = "solo.abc123.us-east-1.rds.amazonaws.com";
    private const string ConnectionString = $"Host={InstanceHost};Port=1;Username=none;Password=none;Database=none;Timeout=3";

    private static readonly AwsRoleKey Key = new("arn:aws:iam::123456789012:role/monitoring-reader", null);

    /* The ingestor is given no role: the fake client raises the role fault itself, as a refresh that fails inside the call does. */

    private static AwsRoleAssumeException RefreshFailure() => AwsRoleAssumeException.ForNotAllowed(Key, "us-east-1");

    private static NpgsqlDataSource Unused() => NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=none;Password=none;Database=none;Timeout=1");

    [Fact]
    public async Task ARoleThatCannotBeRefreshedDuringTheCloudWatchCall_ReachesTheWorkerAsTheRoleFault()
    {
        var cloudWatch = new RdsCloudWatchReaderTests.FakeCloudWatch { Throw = RefreshFailure() };
        await using var postgres = Unused();
        var ingestor = new RdsInstanceMetricsIngestor(
            postgres, cloudWatchClientFactory: _ => cloudWatch, rdsClientFactory: _ => PgInstanceMetricsLiveTests.UncalledRds(), verifier: RdsEndpointVerifier.ForTests(enforce: false));

        var thrown = await Record.ExceptionAsync(() => ingestor.IngestAsync(1, "s", InstanceHost, ConnectionString, null, cancellationToken: CancellationToken.None));

        Assert.IsType<AwsRoleAssumeException>(thrown);
    }

    [Fact]
    public async Task ARoleThatCannotBeRefreshedDuringThePendingMaintenanceCall_ReachesTheWorkerAsTheRoleFault()
    {
        var rds = new PendingFailsRds(RefreshFailure());
        await using var postgres = Unused();
        var ingestor = new RdsInstanceClusterIngestor(
            postgres, rdsClientFactory: _ => rds, verifier: RdsEndpointVerifier.ForTests(enforce: false));

        var thrown = await Record.ExceptionAsync(() => ingestor.IngestAsync(1, "s", InstanceHost, ConnectionString, null, cancellationToken: CancellationToken.None));

        Assert.IsType<AwsRoleAssumeException>(thrown);
    }

    /// <summary>A bad credential is no missing grant (#14314), also when AWS answers 400 or the fault is wrapped, and its text is not repeated.</summary>
    [Theory]
    [InlineData("ExpiredToken", 403, false)]
    [InlineData("SignatureDoesNotMatch", 403, true)]
    [InlineData("InvalidClientTokenId", 403, false)]
    [InlineData("RequestTimeTooSkewed", 400, true)]
    public async Task ARefusedCredential_IsNotAMissingGrant_AndItsTextIsNotStored(string code, int status, bool wrapped)
    {
        Exception fault = new AmazonServiceException("signed with TOKEN-TEXT", null, ErrorType.Sender, code, "r", (System.Net.HttpStatusCode)status);
        fault = wrapped ? new InvalidOperationException("outer TOKEN-TEXT", fault) : fault;
        await using var postgres = Unused();
        var ingestor = new RdsInstanceClusterIngestor(
            postgres, rdsClientFactory: _ => new PendingFailsRds(fault), verifier: RdsEndpointVerifier.ForTests(enforce: false));

        var thrown = await Assert.ThrowsAsync<RdsControlPlaneUnavailableException>(
            () => ingestor.IngestAsync(1, "s", InstanceHost, ConnectionString, null, cancellationToken: CancellationToken.None));

        Assert.False(thrown.IsAuthorizationFailure);
        Assert.Contains(code, thrown.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("TOKEN-TEXT", thrown.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("rds:", thrown.Message, StringComparison.Ordinal);
    }

    private sealed class PendingFailsRds : AmazonRDSClient
    {
        private readonly Exception _fault;

        public PendingFailsRds(Exception fault) : base(new BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1) => _fault = fault;

        public override Task<DescribePendingMaintenanceActionsResponse> DescribePendingMaintenanceActionsAsync(
            DescribePendingMaintenanceActionsRequest request, CancellationToken cancellationToken = default)
            => throw _fault;
    }
}
