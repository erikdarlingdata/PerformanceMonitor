/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Lite.Tests.Helpers;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #4200: blocked_process_report and deadlocks read a DEDICATED single-event XE session and cast+shred its
/// ring buffer on every cycle, even on the ~99.98% / ~98.7% of runs (measured on a production fleet) that
/// find nothing new. <see cref="XeShredGate"/> is the pure decision (unit-testable without a server); these
/// tests also pin that both collectors consult it -- read <c>execution_count</c> BEFORE the cast, in the
/// same batch -- and that <c>ReadAsync</c> carries the observed count forward into
/// <see cref="CollectorContext.PendingState"/> regardless of whether the shred ran.
/// </summary>
public sealed class XeShredGateTests
{
    /* ── the pure decision: XeShredGate.ShouldShred ── */

    [Theory]
    [InlineData(null, null, true, "first run: no current, no prior")]
    [InlineData(100L, null, true, "no prior stored (first run, restarted host, lost row)")]
    [InlineData(null, 100L, true, "current count unavailable (session/target missing this cycle)")]
    [InlineData(100L, 100L, false, "unchanged: skip the cast+shred")]
    [InlineData(105L, 100L, true, "grew: shred")]
    [InlineData(95L, 100L, true, "went down: session restarted/recreated, shred")]
    [InlineData(0L, 0L, true, "#6868: both zero shreds, because a Managed Instance never moves the count off 0 even with events buffered")]
    [InlineData(0L, null, true, "#6868: a current count of 0 with no prior shreds")]
    [InlineData(0L, 100L, true, "#6868: a current count of 0 against a non-zero prior shreds (session recreated)")]
    [InlineData(5L, 5L, false, "a non-zero count that has not moved still skips the cast+shred")]
    public void ShouldShred_CountShapes_InTheSameSession(long? current, long? last, bool expected, string because)
    {
        Assert.True(expected == XeShredGate.ShouldShred(current, last, Created, Created), because);
    }

    private static readonly DateTime Created = new(2026, 9, 1, 8, 30, 0, DateTimeKind.Unspecified);

    [Theory]
    [InlineData(0, 900, false, "within a second of the stored create time: the same session")]
    [InlineData(0, -900, false, "the create time moves a few milliseconds either way")]
    [InlineData(0, 1100, true, "#12812: the same count in a session created at another time")]
    [InlineData(1, 0, true, "no stored create time")]
    [InlineData(2, 0, true, "the server gave no create time")]
    public void ShouldShred_SameCount_SkipsOnlyInTheSameSession(int missing, int offsetMs, bool expected, string because)
    {
        DateTime? current = missing == 2 ? null : Created.AddMilliseconds(offsetMs);
        DateTime? stored = missing == 1 ? null : Created;
        Assert.True(expected == XeShredGate.ShouldShred(7, 7, current, stored), because);
    }

    /* The gate row: execution_count, gated, three truncation columns, then the six position columns. */
    private static object[] GateRow(object count, object created)
        => new object[] { count, false, false, 0L, 0L, 10L, 10L, created, 0L, 1000L, new DateTime(2026, 9, 24, 12, 0, 0) };

    private static async Task<CollectorContext> ReadBlockedAsync(object count, object created)
    {
        var context = MakeContext();
        using var reader = FakeCollectorDataReader.WithResultSets(Array.Empty<object[]>(), new[] { GateRow(count, created) });
        await BlockedProcessReportCollector.Instance.ReadAsync(reader, context, CancellationToken.None);
        return context;
    }

    private static async Task<CollectorContext> ReadDeadlocksAsync(object count, object created, bool logicalServer = false)
    {
        var context = new CollectorContext
        {
            ServerId = 42,
            ServerName = "test-server",
            CollectionTime = new DateTime(2026, 9, 24, 12, 0, 0, DateTimeKind.Utc),
            Deltas = null!,
            Target = new CollectorTargetInfo { IsAzureSqlDb = logicalServer },
            State = CollectorContext.NoState,
            AzureRegistrationIsLogicalServer = logicalServer,
            CurrentDatabaseName = logicalServer ? "ringdb" : null,
        };
        using var reader = FakeCollectorDataReader.WithResultSets(Array.Empty<object[]>(), new[] { GateRow(count, created) });
        await DeadlocksCollector.Instance.ReadAsync(reader, context, CancellationToken.None);
        return context;
    }

    private static void AssertPasses(CollectorQuery plan, long? count, DateTime? created)
    {
        Assert.Equal(count, plan.Parameters.Single(p => p.Name == "@last_execution_count").Value);
        var lastCreated = plan.Parameters.Single(p => p.Name == "@last_created");
        Assert.Equal(CollectorParameterType.DateTime2, lastCreated.Type);
        Assert.Equal(created, lastCreated.Value);
    }

    [Fact]
    public async Task TheNextRun_PassesTheCountAndCreateTimeThisRunStored()
    {
        var blocked = await ReadBlockedAsync(31L, Created);
        AssertPasses(BlockedProcessReportCollector.Instance.BuildQuery(MakeContext(state: blocked.StagedItemState)), 31L, Created);

        var deadlocks = await ReadDeadlocksAsync(32L, Created);
        AssertPasses(DeadlocksCollector.Instance.BuildQuery(MakeContext(state: deadlocks.StagedItemState)), 32L, Created);
    }

    [Fact]
    public async Task LogicalServerDeadlocks_KeepTheCreateTimeUnderItsOwnKey()
    {
        var context = await ReadDeadlocksAsync(33L, Created, logicalServer: true);

        Assert.DoesNotContain(RingBufferLossAccounting.KeyFor("ringdb"), context.StagedItemState.Keys);
        var next = DeadlocksCollector.Instance.BuildQuery(new CollectorContext
        {
            ServerId = 42,
            ServerName = "test-server",
            CollectionTime = new DateTime(2026, 9, 24, 12, 1, 0, DateTimeKind.Utc),
            Deltas = null!,
            Target = new CollectorTargetInfo { IsAzureSqlDb = true },
            State = context.StagedItemState,
            AzureRegistrationIsLogicalServer = true,
            CurrentDatabaseName = "ringdb",
        });
        AssertPasses(next, 33L, Created);
    }

    [Fact]
    public async Task ARunThatStoresACreateTimeButNoCount_BlanksTheStoredCount()
    {
        /* A read the target gave no text for: the next run must not compare an older count beside this create time. */
        foreach (var context in new[] { await ReadBlockedAsync(DBNull.Value, Created), await ReadDeadlocksAsync(DBNull.Value, Created) })
        {
            Assert.Null(XeShredGate.ReadLast(context.StagedItemState, null));
            Assert.True(context.StagedItemState.ContainsKey(XeShredGate.StateKey));
        }
    }

    /* ── KeyFor / ReadLast ── */

    [Fact]
    public void KeyFor_NullDatabase_IsThePlainServerKey_NamedDatabase_IsCompound()
    {
        Assert.Equal("xe_execution_count", XeShredGate.KeyFor(null));
        Assert.Equal("xe_execution_count:ringdb", XeShredGate.KeyFor("ringdb"));
    }

    [Fact]
    public void ReadLast_AbsentBlankOrMalformed_AllReadAsNoPrior()
    {
        var empty = new Dictionary<string, string>();
        Assert.Null(XeShredGate.ReadLast(empty, null));

        var blank = new Dictionary<string, string> { ["xe_execution_count"] = "" };
        Assert.Null(XeShredGate.ReadLast(blank, null));

        var malformed = new Dictionary<string, string> { ["xe_execution_count"] = "not-a-number" };
        Assert.Null(XeShredGate.ReadLast(malformed, null));

        var valid = new Dictionary<string, string> { ["xe_execution_count"] = "12345" };
        Assert.Equal(12345L, XeShredGate.ReadLast(valid, null));
    }

    [Fact]
    public void ReadLast_PerDatabase_DoesNotCollideWithTheServerKey()
    {
        var state = new Dictionary<string, string>
        {
            ["xe_execution_count"] = "1",
            ["xe_execution_count:dbone"] = "10",
            ["xe_execution_count:dbtwo"] = "20",
        };

        Assert.Equal(1L, XeShredGate.ReadLast(state, null));
        Assert.Equal(10L, XeShredGate.ReadLast(state, "dbone"));
        Assert.Equal(20L, XeShredGate.ReadLast(state, "dbtwo"));
        Assert.Null(XeShredGate.ReadLast(state, "dbthree"));
    }

    /* ── BuildQuery: StateKeys, the parameter wiring, and the SQL-order pin ── */

    private static CollectorContext MakeContext(
        bool isAzureSqlDb = false, IReadOnlyDictionary<string, string>? state = null, string? currentDatabaseName = null)
        => new()
        {
            ServerId = 42,
            ServerName = "test-server",
            CollectionTime = new DateTime(2026, 9, 24, 12, 0, 0, DateTimeKind.Utc),
            Deltas = null!,
            Target = new CollectorTargetInfo { IsAzureSqlDb = isAzureSqlDb },
            State = state ?? CollectorContext.NoState,
            CurrentDatabaseName = currentDatabaseName,
        };

    [Fact]
    public void BothCollectors_DeclareTheStateKey_SoTheHostLoadsItAtAll()
    {
        Assert.Contains(XeShredGate.StateKey, BlockedProcessReportCollector.Instance.StateKeys);
        Assert.Contains(XeShredGate.StateKey, DeadlocksCollector.Instance.StateKeys);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void BlockedProcessReport_BuildQuery_ReadsExecutionCountBeforeTheCast(bool azure)
    {
        var plan = BlockedProcessReportCollector.Instance.BuildQuery(MakeContext(isAzureSqlDb: azure));

        var gateRead = plan.Text.IndexOf("@execution_count = xet.execution_count", StringComparison.Ordinal);
        var gateIf = plan.Text.IndexOf("IF @shred_needed = 1", StringComparison.Ordinal);
        var cast = plan.Text.IndexOf("@ring_text = CONVERT(nvarchar(max), xet.target_data)", StringComparison.Ordinal);

        Assert.True(gateRead >= 0, "no execution_count read");
        Assert.True(gateIf >= 0, "no shred_needed gate");
        Assert.True(cast >= 0, "no cast at all");
        Assert.True(gateRead < gateIf && gateIf < cast, "the gate must read execution_count and branch BEFORE the cast");

        var lastParam = Assert.Single(plan.Parameters, p => p.Name == "@last_execution_count");
        Assert.Equal(CollectorParameterType.BigInt, lastParam.Type);
        Assert.Null(lastParam.Value);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Deadlocks_BuildQuery_ReadsExecutionCountBeforeTheCast(bool azure)
    {
        var plan = DeadlocksCollector.Instance.BuildQuery(MakeContext(isAzureSqlDb: azure));

        var gateRead = plan.Text.IndexOf("@execution_count = xet.execution_count", StringComparison.Ordinal);
        var gateIf = plan.Text.IndexOf("IF @shred_needed = 1", StringComparison.Ordinal);
        var cast = plan.Text.IndexOf("@ring_text = CONVERT(nvarchar(max), xet.target_data)", StringComparison.Ordinal);

        Assert.True(gateRead >= 0, "no execution_count read");
        Assert.True(gateIf >= 0, "no shred_needed gate");
        Assert.True(cast >= 0, "no cast at all");
        Assert.True(gateRead < gateIf && gateIf < cast, "the gate must read execution_count and branch BEFORE the cast");

        var lastParam = Assert.Single(plan.Parameters, p => p.Name == "@last_execution_count");
        Assert.Equal(CollectorParameterType.BigInt, lastParam.Type);
    }

    [Fact]
    public void Deadlocks_Azure_TelemetryBlobBranch_IsNotGated()
    {
        /* The durable telemetry-blob UNION branch has no execution_count of its own and must keep running
           unconditionally -- only the ring-buffer branch's cast is behind the IF. */
        var plan = DeadlocksCollector.Instance.BuildQuery(MakeContext(isAzureSqlDb: true));

        var gateIf = plan.Text.IndexOf("IF @shred_needed = 1", StringComparison.Ordinal);
        var endIf = plan.Text.IndexOf("END;", gateIf, StringComparison.Ordinal);
        var telemetry = plan.Text.IndexOf("fn_xe_telemetry_blob_target_read_file", StringComparison.Ordinal);

        Assert.True(telemetry > endIf, "the telemetry-blob read must sit OUTSIDE the gate's IF block");
    }

    [Fact]
    public void BuildQuery_PassesTheStoredPrior_PerServer_AndPerDatabase()
    {
        var serverState = new Dictionary<string, string> { ["xe_execution_count"] = "777" };
        var serverPlan = BlockedProcessReportCollector.Instance.BuildQuery(MakeContext(state: serverState));
        Assert.Equal(777L, Assert.Single(serverPlan.Parameters, p => p.Name == "@last_execution_count").Value);

        var dbState = new Dictionary<string, string> { ["xe_execution_count:ringdb"] = "42" };
        var dbPlan = DeadlocksCollector.Instance.BuildQuery(
            MakeContext(isAzureSqlDb: true, state: dbState, currentDatabaseName: "ringdb"));
        Assert.Equal(42L, Assert.Single(dbPlan.Parameters, p => p.Name == "@last_execution_count").Value);
    }

    /* ── ReadAsync: the trailing result set round-trips into PendingState / Measure ── */

    [Fact]
    public async Task BlockedProcessReport_ReadAsync_PersistsExecutionCount_AndMeasuresGated()
    {
        var context = MakeContext();

        using var reader = FakeCollectorDataReader.WithResultSets(
            Array.Empty<object[]>(),
            new[] { new object[] { 999L, true } });

        var rows = await BlockedProcessReportCollector.Instance.ReadAsync(reader, context, CancellationToken.None);

        Assert.Empty(rows);
        Assert.Equal("999", context.StagedItemState[XeShredGate.StateKey]);
        Assert.Contains(context.Measurements, m => m.Label == BlockedProcessReportCollector.ShredGatedMeasurement && m.Value == 1);
    }

    [Fact]
    public async Task BlockedProcessReport_ReadAsync_PerDatabase_PersistsUnderTheCompoundKey()
    {
        var context = MakeContext(isAzureSqlDb: true, currentDatabaseName: "ringdb");

        using var reader = FakeCollectorDataReader.WithResultSets(
            Array.Empty<object[]>(),
            new[] { new object[] { 55L, false } });

        await BlockedProcessReportCollector.Instance.ReadAsync(reader, context, CancellationToken.None);

        Assert.Equal("55", context.StagedItemState["xe_execution_count:ringdb"]);
    }

    [Fact]
    public async Task BlockedProcessReport_ReadAsync_ExecutionCountUnavailable_WritesNothing()
    {
        var context = MakeContext();

        using var reader = FakeCollectorDataReader.WithResultSets(
            Array.Empty<object[]>(),
            new[] { new object[] { DBNull.Value, true } });

        await BlockedProcessReportCollector.Instance.ReadAsync(reader, context, CancellationToken.None);

        /* A NULL execution_count this cycle must not overwrite (or fabricate) a stored prior -- next
           cycle sees the same absence a first run would and takes the conservative full-shred path. */
        Assert.False(context.StagedItemState.ContainsKey(XeShredGate.StateKey));
    }

    [Fact]
    public async Task Deadlocks_ReadAsync_PersistsExecutionCount()
    {
        var context = MakeContext();

        using var reader = FakeCollectorDataReader.WithResultSets(
            Array.Empty<object[]>(),
            new[] { new object[] { 321L, false } });

        var rows = await DeadlocksCollector.Instance.ReadAsync(reader, context, CancellationToken.None);

        Assert.Empty(rows);
        Assert.Equal("321", context.StagedItemState[XeShredGate.StateKey]);
    }
}
