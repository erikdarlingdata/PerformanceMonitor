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
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>#12056: the pending maintenance read against a fake client. No AWS account is touched.</summary>
public class RdsPendingMaintenanceReaderTests
{
    [Fact]
    public async Task A_cluster_read_also_asks_each_member_instance_and_tags_each_action_with_the_id_it_was_asked_for()
    {
        var fake = new FakeRds();
        fake.Actions["db-cluster-id:cluster-a"] = ["engine-update"];
        fake.Actions["db-instance-id:member-2"] = ["system-update"];

        var found = await RdsPendingMaintenanceReader.ReadAsync(fake, true, "cluster-a", CancellationToken.None, ["member-1", "member-2"]);

        Assert.Equal(
            ["db-cluster-id:cluster-a", "db-instance-id:member-1", "db-instance-id:member-2"],
            fake.Requests.Select(r => r.Filters.Single().Name + ":" + r.Filters.Single().Values.Single()).ToArray());
        Assert.Equal(["cluster-a:engine-update", "member-2:system-update"], found.Select(m => m.SourceId + ":" + m.Action).ToArray());
    }

    [Fact]
    public async Task An_instance_read_asks_only_itself()
    {
        var fake = new FakeRds();
        fake.Actions["db-instance-id:solo"] = ["system-update"];

        var found = await RdsPendingMaintenanceReader.ReadAsync(fake, false, "solo", CancellationToken.None, ["ignored"]);

        Assert.Single(fake.Requests);
        Assert.Equal(["solo:system-update"], found.Select(m => m.SourceId + ":" + m.Action).ToArray());
    }

    private sealed class FakeRds : AmazonRDSClient
    {
        public FakeRds() : base(new BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1) { }

        public Dictionary<string, List<string>> Actions { get; } = new(StringComparer.Ordinal);

        public List<DescribePendingMaintenanceActionsRequest> Requests { get; } = [];

        public override Task<DescribePendingMaintenanceActionsResponse> DescribePendingMaintenanceActionsAsync(
            DescribePendingMaintenanceActionsRequest request, CancellationToken cancellationToken = default)
        {
            Requests.Add(request);

            var filter = request.Filters.Single();
            var actions = Actions.GetValueOrDefault(filter.Name + ":" + filter.Values.Single()) ?? [];

            return Task.FromResult(new DescribePendingMaintenanceActionsResponse
            {
                PendingMaintenanceActions = actions.Count == 0
                    ? []
                    : [new ResourcePendingMaintenanceActions
                    {
                        ResourceIdentifier = "arn:aws:rds:us-east-1:111111111111:resource:ignored",
                        PendingMaintenanceActionDetails = actions.Select(a => new PendingMaintenanceAction { Action = a }).ToList(),
                    }],
            });
        }
    }
}
