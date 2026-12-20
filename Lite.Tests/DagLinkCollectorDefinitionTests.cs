/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Lite.Tests.Helpers;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #12342: the two distributed availability group link collectors. Behaviour only: the gate by version and engine, the read of a
/// two-group link as the global primary sees it and as the forwarder sees it, the NULL tolerance of every column, the zero rows of a
/// server with no distributed group, and the payload the writer receives matching the declared columns.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class DagLinkCollectorDefinitionTests
{
    private static readonly ICollectorSchemaInfo[] DagCollectors =
    {
        DagLinkStatesCollector.Instance,
        DagLinkDatabaseStatesCollector.Instance,
    };

    [Fact]
    public void Gate_FollowsTheEngineAndTheSql2016Floor_AsTheOrdinaryAgCollectorsDo()
    {
        foreach (var collector in DagCollectors)
        {
            Assert.False(collector.AppliesTo(new CollectorTargetInfo { IsAzureSqlDb = true }));
            Assert.True(collector.AppliesTo(new CollectorTargetInfo { IsAzureManagedInstance = true, SqlMajorVersion = 12 }));
            Assert.True(collector.AppliesTo(new CollectorTargetInfo { IsAwsRds = true, SqlMajorVersion = 16 }));

            /* is_distributed does not exist before SQL Server 2016, so 2014 is off and 2016 is on (#9099). An unprobed version runs. */
            Assert.False(collector.AppliesTo(new CollectorTargetInfo { SqlMajorVersion = 12 }));
            Assert.True(collector.AppliesTo(new CollectorTargetInfo { SqlMajorVersion = 13 }));
            Assert.True(collector.AppliesTo(new CollectorTargetInfo { SqlMajorVersion = 17 }));
            Assert.True(collector.AppliesTo(new CollectorTargetInfo()));
            Assert.False(collector.RunsPerDatabase(new CollectorTargetInfo { SqlMajorVersion = 16 }));
        }

        var azure = new CollectorTargetInfo { IsAzureSqlDb = true };
        var old = new CollectorTargetInfo { SqlMajorVersion = 12 };
        foreach (var name in new[] { "dag_link_states", "dag_link_database_states" })
        {
            Assert.False(CollectorCatalog.AppliesTo(name, azure));
            Assert.False(CollectorCatalog.AppliesTo(name, old));
            Assert.True(CollectorCatalog.AppliesTo(name, new CollectorTargetInfo { SqlMajorVersion = 16 }));
        }
    }

    [Fact]
    public void BothCollectors_AreInTheCatalogAndTheDefaultSchedules_AndTheOrdinaryAgOnesAreUntouched()
    {
        foreach (var name in new[] { "dag_link_states", "dag_link_database_states" })
        {
            Assert.Contains(CollectorCatalog.All, c => c.Name == name);
            Assert.True(CollectorScheduleDefaults.All.TryGetValue(name, out var entry));
            Assert.Equal(1, entry!.FrequencyMinutes);
            Assert.Equal(30, entry.RetentionDays);
            Assert.True(entry.DefaultEnabled);
            Assert.True(ServerHealthBandsAlwaysOn(name));
        }

        /* The ordinary AG collectors keep their own tables, so no existing reader changes its answer. */
        Assert.Equal("ag_replica_states", AgReplicaStatesCollector.Instance.TargetTable);
        Assert.Equal("ag_database_replica_states", AgDatabaseReplicaStatesCollector.Instance.TargetTable);
        Assert.Equal(15, DagLinkStatesCollector.Instance.PayloadColumns.Count);
        Assert.Equal(16, DagLinkDatabaseStatesCollector.Instance.PayloadColumns.Count);
    }

    private static bool ServerHealthBandsAlwaysOn(string name) => PerformanceMonitor.Common.CollectorHealthClassifier.IsAlwaysOnCollector(name);

    [Fact]
    public async Task LinkStates_ReadATwoGroupDistributedAg_FromBothSidesOfTheLink()
    {
        var context = CollectorTestContext.Make(new RecordingCollectorDeltaCalculator());
        var errorTime = new DateTime(2026, 12, 20, 9, 30, 0);

        /* The global primary: its own group's row (local) and the forwarder's row (remote), the member group's name in the second column. */
        using var globalPrimary = new FakeCollectorDataReader(
            new object[]
            {
                "DAG1", "AGEAST", "PRIMARY", "ONLINE", "CONNECTED", "HEALTHY", "ASYNCHRONOUS_COMMIT", "MANUAL", "AUTOMATIC",
                "TCP://east:5022", true, DBNull.Value, DBNull.Value, DBNull.Value, "33333333-3333-3333-3333-333333333333",
            },
            new object[]
            {
                "DAG1", "AGWEST", "SECONDARY", DBNull.Value, "DISCONNECTED", "NOT_HEALTHY", "ASYNCHRONOUS_COMMIT", "MANUAL", "AUTOMATIC",
                "TCP://west:5022", false, 10060, "A connection attempt failed", errorTime, "33333333-3333-3333-3333-333333333333",
            });

        var rows = await DagLinkStatesCollector.Instance.ReadAsync(globalPrimary, context, CancellationToken.None);

        Assert.Equal(2, rows.Count);
        Assert.Equal("DAG1", rows[0].DagName);
        Assert.Equal("AGEAST", rows[0].MemberAgName);
        Assert.True(rows[0].IsLocal);
        Assert.Equal("CONNECTED", rows[0].ConnectedStateDesc);
        Assert.Null(rows[0].LastConnectErrorNumber);
        Assert.Equal("AGWEST", rows[1].MemberAgName);
        Assert.False(rows[1].IsLocal);
        Assert.Equal("DISCONNECTED", rows[1].ConnectedStateDesc);
        Assert.Equal("NOT_HEALTHY", rows[1].SynchronizationHealthDesc);
        Assert.Equal(10060, rows[1].LastConnectErrorNumber);
        Assert.Equal("A connection attempt failed", rows[1].LastConnectErrorDescription);
        Assert.Equal(errorTime, rows[1].LastConnectErrorTime);
        Assert.Equal("33333333-3333-3333-3333-333333333333", rows[1].GroupId);

        /* The forwarder sees only its own side of the link, and a NULL in every nullable column reads as NULL, never as a default. */
        using var forwarder = new FakeCollectorDataReader(
            new object[]
            {
                "DAG1", "AGWEST", DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value,
                DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value,
            });

        var forwarderRows = await DagLinkStatesCollector.Instance.ReadAsync(forwarder, context, CancellationToken.None);

        var row = Assert.Single(forwarderRows);
        Assert.Equal("AGWEST", row.MemberAgName);
        Assert.Null(row.RoleDesc);
        Assert.Null(row.ConnectedStateDesc);
        Assert.Null(row.IsLocal);
        Assert.Null(row.LastConnectErrorTime);
        Assert.Null(row.GroupId);
    }

    [Fact]
    public async Task LinkDatabaseStates_ReadTheForwardersCopyOfEachDatabase_WithSuspendedAndNullGauges()
    {
        var context = CollectorTestContext.Make(new RecordingCollectorDeltaCalculator());
        var commit = new DateTime(2026, 12, 20, 9, 0, 0);
        var hardened = new DateTime(2026, 12, 20, 9, 0, 1);

        using var reader = new FakeCollectorDataReader(
            new object[]
            {
                "DAG1", "AGWEST", "Orders", false, "SYNCHRONIZING", "HEALTHY", false, DBNull.Value,
                4096L, 512L, 2048L, 256L, 12L, commit, hardened, "33333333-3333-3333-3333-333333333333",
            },
            /* A suspended database: the send queue reads NULL while suspended, and the row still stores the lag. */
            new object[]
            {
                "DAG1", "AGWEST", "Billing", false, "NOT SYNCHRONIZING", "NOT_HEALTHY", true, "SUSPEND_FROM_USER",
                DBNull.Value, DBNull.Value, 1024L, 0L, 62L, DBNull.Value, DBNull.Value, DBNull.Value,
            });

        var rows = await DagLinkDatabaseStatesCollector.Instance.ReadAsync(reader, context, CancellationToken.None);

        Assert.Equal(2, rows.Count);
        Assert.Equal("Orders", rows[0].DatabaseName);
        Assert.Equal(4096L, rows[0].LogSendQueueSize);
        Assert.Equal(512L, rows[0].LogSendRate);
        Assert.Equal(2048L, rows[0].RedoQueueSize);
        Assert.Equal(256L, rows[0].RedoRate);
        Assert.Equal(12L, rows[0].SecondaryLagSeconds);
        Assert.Equal(commit, rows[0].LastCommitTime);
        Assert.Equal(hardened, rows[0].LastHardenedTime);
        Assert.False(rows[0].IsSuspended);
        Assert.Equal("Billing", rows[1].DatabaseName);
        Assert.True(rows[1].IsSuspended);
        Assert.Equal("SUSPEND_FROM_USER", rows[1].SuspendReasonDesc);
        Assert.Null(rows[1].LogSendQueueSize);
        Assert.Null(rows[1].LogSendRate);
        Assert.Equal(0L, rows[1].RedoRate);
        Assert.Equal(62L, rows[1].SecondaryLagSeconds);
        Assert.Null(rows[1].LastCommitTime);
        Assert.Null(rows[1].GroupId);
    }

    [Fact]
    public async Task AServerWithNoDistributedAg_ReadsZeroRows_NotAnError()
    {
        var context = CollectorTestContext.Make(new RecordingCollectorDeltaCalculator());

        using var statesReader = new FakeCollectorDataReader();
        Assert.Empty(await DagLinkStatesCollector.Instance.ReadAsync(statesReader, context, CancellationToken.None));

        using var databasesReader = new FakeCollectorDataReader();
        Assert.Empty(await DagLinkDatabaseStatesCollector.Instance.ReadAsync(databasesReader, context, CancellationToken.None));
    }

    [Fact]
    public void WritePayload_EmitsOneValuePerDeclaredColumn_InOrder_AndTakesNoDeltas()
    {
        var deltas = new RecordingCollectorDeltaCalculator();
        var context = CollectorTestContext.Make(deltas);
        var errorTime = new DateTime(2026, 12, 20, 9, 30, 0);

        var statesWriter = new RecordingCollectorRowWriter();
        DagLinkStatesCollector.Instance.WritePayload(
            new DagLinkStatesCollector.Row(
                "DAG1", "AGWEST", "SECONDARY", null, "DISCONNECTED", "NOT_HEALTHY", "ASYNCHRONOUS_COMMIT", "MANUAL", "AUTOMATIC",
                "TCP://west:5022", false, 10060, "A connection attempt failed", errorTime, "33333333-3333-3333-3333-333333333333"),
            statesWriter,
            context);
        Assert.Equal(DagLinkStatesCollector.Instance.PayloadColumns.Count, statesWriter.Values.Count);
        Assert.Equal("DAG1", statesWriter.Values[0]);
        Assert.Equal("AGWEST", statesWriter.Values[1]);
        Assert.Null(statesWriter.Values[3]);
        Assert.Equal(false, statesWriter.Values[10]);
        Assert.Equal(10060, statesWriter.Values[11]);
        Assert.Equal(errorTime, statesWriter.Values[13]);

        var databasesWriter = new RecordingCollectorRowWriter();
        DagLinkDatabaseStatesCollector.Instance.WritePayload(
            new DagLinkDatabaseStatesCollector.Row(
                "DAG1", "AGWEST", "Orders", false, "SYNCHRONIZING", "HEALTHY", false, null, 4096L, 512L, 2048L, 256L, 12L,
                new DateTime(2026, 12, 20, 9, 0, 0), new DateTime(2026, 12, 20, 9, 0, 1), "33333333-3333-3333-3333-333333333333"),
            databasesWriter,
            context);
        Assert.Equal(DagLinkDatabaseStatesCollector.Instance.PayloadColumns.Count, databasesWriter.Values.Count);
        Assert.Equal("Orders", databasesWriter.Values[2]);
        Assert.Equal(4096L, databasesWriter.Values[8]);
        Assert.Equal(12L, databasesWriter.Values[12]);

        /* The queues, rates and lag are gauges: no delta is taken. */
        Assert.Empty(deltas.Calls);
    }
}
