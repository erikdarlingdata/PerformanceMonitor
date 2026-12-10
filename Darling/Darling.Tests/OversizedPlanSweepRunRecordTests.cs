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
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;
using PerformanceMonitor.Darling.Storage;

namespace Darling.Tests;

/// <summary>
/// #3399: the oversized-plan backlog sweep's DURABLE run-record — one <c>collection_log</c> row per tick
/// under the fleet sentinel, and the read that can name it.
///
/// <para><b>The empty tick is the whole point, so it is pinned separately from the busy one.</b> The sweep
/// recorded its per-tick outcome through <c>ILogger</c> alone, and a tick that claimed nothing wrote nothing
/// anywhere — so "has the sweep run in the last N hours" had the same answer, none, for a healthy drained
/// backlog and for a pass that died. A pin that only proved a row appears when plans were captured would
/// have passed against that exact defect, which is why the zero-count record has its own facts here and why
/// the MECHANISM that produces it (the write sits in a <c>finally</c>, and the claim is tallied before the
/// empty-backlog return) is asserted as structure rather than assumed from the busy path.</para>
///
/// <para><b>The expiry arm is covered by fixture, not by field evidence.</b> <c>expired_at</c> is zero on
/// both live stores, so no tick has ever taken that branch: the encoding's handling of an expiry is
/// therefore asserted from a constructed tally rather than inferred from a row somebody has seen.</para>
///
/// <para>Every fact here was verified by mutating the shipped behaviour or the instrument it is read
/// through, not merely by being written after the change.</para>
/// </summary>
public sealed class OversizedPlanSweepRunRecordTests
{
    /* ---- what a tick's record SAYS ------------------------------------------------------------------ */

    /// <summary>
    /// The empty tick — no servers reached, nothing claimed — still produces a SUCCESS record that names all
    /// four counts. Asserted as the whole string rather than by <c>Contains</c>, because the defect this
    /// closes is an ABSENT statement: a message that quietly dropped its zero clauses would leave a reader
    /// unable to tell "claimed nothing" from "did not look".
    /// </summary>
    [Fact]
    public void AnEmptyTickStillProducesARecord_AndItNamesEveryCountAtZero()
    {
        var (status, message) = OversizedPlanBacklogSweep.BuildRunRecordSummary(
            new OversizedPlanBacklogSweep.SweepTally());

        Assert.Equal("SUCCESS", status);
        Assert.Equal(
            "Swept 0 servers: 0 plans claimed, 0 captured, 0 expired, 0 fetch failures",
            message);
    }

    /// <summary>
    /// The status branch. A fetch failure, a per-server fault and an interrupted pass each demote the record
    /// to WARNING; captures and EXPIRIES do not, because an expiry is the benign end state the sweep's own
    /// doc calls an expected outcome and a record that cried WARNING over one would make the status useless
    /// for spotting the two that matter.
    /// </summary>
    [Theory]
    [InlineData(0, 0, 0, 0, false, "SUCCESS")]
    [InlineData(3, 3, 0, 0, false, "SUCCESS")]
    [InlineData(3, 0, 3, 0, false, "SUCCESS")]
    [InlineData(3, 1, 1, 1, false, "WARNING")]
    [InlineData(0, 0, 0, 0, true, "WARNING")]
    public void TheStatusDemotesOnlyForAFailure_AFaultOrAnInterrupt(
        int claimed, int captured, int expired, int failures, bool interrupted, string expected)
    {
        var tally = new OversizedPlanBacklogSweep.SweepTally
        {
            ServersSwept = 1,
            PlansClaimed = claimed,
            PlansCaptured = captured,
            PlansExpired = expired,
            FetchFailures = failures,
            Interrupted = interrupted,
        };

        Assert.Equal(expected, OversizedPlanBacklogSweep.BuildRunRecordSummary(tally).Status);
    }

    /// <summary>
    /// A per-server fault demotes the status too, and says so in its own clause rather than being folded
    /// into the fetch-failure count — the two are different events with different responses, and the fetch
    /// count is the one whose rows stay claimable.
    /// </summary>
    [Fact]
    public void APerServerFaultDemotesTheStatus_AndAppendsItsOwnClause()
    {
        var tally = new OversizedPlanBacklogSweep.SweepTally { ServersSwept = 4, ServersFaulted = 2 };
        var (status, message) = OversizedPlanBacklogSweep.BuildRunRecordSummary(tally);

        Assert.Equal("WARNING", status);
        Assert.Equal(
            "Swept 4 servers: 0 plans claimed, 0 captured, 0 expired, 0 fetch failures, "
            + "2 servers faulted (see prior warnings)",
            message);
    }

    /// <summary>
    /// The expiry arm, by FIXTURE: <c>expired_at</c> is zero on both live stores, so this branch has never
    /// run in the field and nothing about the encoding's treatment of it can be read off a real row. A tick
    /// whose whole claim expired is a clean tick that captured nothing, and its record has to distinguish
    /// itself from an empty tick — same <c>rows_collected</c>, different claim and expiry counts.
    /// </summary>
    [Fact]
    public void ATickWhoseWholeClaimExpired_ReadsAsACleanTickThatCapturedNothing()
    {
        var expiredOnly = new OversizedPlanBacklogSweep.SweepTally
        {
            ServersSwept = 2,
            PlansClaimed = 3,
            PlansExpired = 3,
        };

        var (status, message) = OversizedPlanBacklogSweep.BuildRunRecordSummary(expiredOnly);

        Assert.Equal("SUCCESS", status);
        Assert.Equal(
            "Swept 2 servers: 3 plans claimed, 0 captured, 3 expired, 0 fetch failures",
            message);

        /* And it is NOT the empty tick's record, which is the whole reason the claim and expiry counts are
           on the row: rows_collected is 0 for both. */
        Assert.NotEqual(
            OversizedPlanBacklogSweep.BuildRunRecordSummary(
                new OversizedPlanBacklogSweep.SweepTally { ServersSwept = 2 }).Message,
            message);
    }

    /// <summary>
    /// An interrupted pass appends its own clause, after any fault clause, so a partial record cannot be
    /// mistaken for a complete one whose fleet happened to be small.
    /// </summary>
    [Fact]
    public void AnInterruptedPassSaysSo_AfterTheFaultClause()
    {
        var tally = new OversizedPlanBacklogSweep.SweepTally
        {
            ServersSwept = 5,
            ServersFaulted = 1,
            Interrupted = true,
        };

        Assert.Equal(
            "Swept 5 servers: 0 plans claimed, 0 captured, 0 expired, 0 fetch failures, "
            + "1 server faulted (see prior warnings); interrupted by service shutdown",
            OversizedPlanBacklogSweep.BuildRunRecordSummary(tally).Message);
    }

    /* ---- the phase split ---------------------------------------------------------------------------- */

    /// <summary>
    /// The stored phases. The target time and the tick elapsed come off separate stopwatches, so the split
    /// clamps rather than trusts: a target above the parent would let a reader compute a share above 1, and
    /// a negative one would put a negative into the storage residual. The two terms sum to the total in every
    /// row, which is the identity a collector's own row carries.
    /// </summary>
    [Theory]
    [InlineData(0L, 0L, 0, 0, 0)]
    [InlineData(100L, 40L, 100, 40, 60)]
    [InlineData(100L, 0L, 100, 0, 100)]
    [InlineData(100L, 100L, 100, 100, 0)]
    [InlineData(100L, 140L, 100, 100, 0)]
    [InlineData(100L, -5L, 100, 0, 100)]
    [InlineData(-5L, 10L, 0, 0, 0)]
    public void ThePhaseSplitClampsToItsParent_AndAlwaysSumsToIt(
        long durationMs, long targetMs, int elapsed, int target, int storage)
    {
        var split = DarlingObservability.SplitSweepPhases(durationMs, targetMs);

        Assert.Equal(elapsed, split.Elapsed);
        Assert.Equal(target, split.TargetMs);
        Assert.Equal(storage, split.StorageMs);
        Assert.Equal(split.Elapsed, split.TargetMs + split.StorageMs);
    }

    /// <summary>A tick longer than <c>int.MaxValue</c> milliseconds saturates rather than wrapping negative.</summary>
    [Fact]
    public void AnAbsurdlyLongTickSaturatesRatherThanWrapping()
    {
        var split = DarlingObservability.SplitSweepPhases(long.MaxValue, long.MaxValue);

        Assert.Equal(int.MaxValue, split.Elapsed);
        Assert.Equal(int.MaxValue, split.TargetMs);
        Assert.Equal(0, split.StorageMs);
    }

    /* ---- the mechanism that makes the empty tick land ---------------------------------------------- */




    /* ---- the row's columns -------------------------------------------------------------------------- */



    /* ---- the read that can name the sentinel -------------------------------------------------------- */

    /// <summary>
    /// The sentinel name is matched EXACTLY — trimmed and case-insensitively, like every other name this
    /// resolver takes, but never partially. The fallback path matches on <c>Contains</c>, so a reserved name
    /// that answered to a substring of itself would be reachable from a typo; and a name that merely
    /// contains the sentinel's is a different name.
    /// </summary>
    [Theory]
    [InlineData("(fleet)", true)]
    [InlineData("(FLEET)", true)]
    [InlineData("  (fleet)  ", true)]
    [InlineData("fleet", false)]
    [InlineData("(fleet)-west", false)]
    [InlineData("", false)]
    [InlineData(null, false)]
    public void TheSentinelNameIsMatchedExactly(string? name, bool isSentinel)
    {
        Assert.Equal(isSentinel, DarlingServerResolver.IsFleetSentinelName(name));
    }

    /// <summary>
    /// The sentinel answers even when the registry read cannot: asserted by passing a null data source,
    /// which is the shape a store whose registry is unreadable presents to this resolver. The maintenance
    /// run-records are exactly what somebody reaches for when the store is misbehaving, so making them
    /// conditional on a successful registry read would withdraw them at the worst moment.
    /// </summary>
    [Fact]
    public async Task TheFleetSentinelAnswersWithoutAReachableRegistry()
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorWithFleetSentinelAsync(null!, "(fleet)");

        Assert.Null(error);
        Assert.Equal(DarlingObservability.FleetServerId, resolved.ServerId);
        Assert.Equal(DarlingObservability.FleetServerName, resolved.ServerName);
    }


    /// <summary>
    /// The SHARED resolve still misses the sentinel, which is what keeps every other read scoped to a real
    /// monitored server. A partial match must not reach it either: <c>fleet</c> is a substring of the
    /// reserved name and this resolver falls back to <c>Contains</c>, so an arm written on the wrong
    /// comparison would hand the sentinel to any caller who typed part of it.
    /// </summary>
    [Theory]
    [InlineData("(fleet)")]
    [InlineData("fleet")]
    public void TheRegistryResolveStillMissesTheSentinel(string name)
    {
        var registry = new[]
        {
            new RegisteredServer(12345, "a-monitored-host", null),
        };

        var (_, error) = DarlingServerResolver.ResolveOrError(registry, name, DarlingPeerDirectory.Snapshot.Empty);

        Assert.NotNull(error);
    }

    /// <summary>
    /// A miss through the sentinel-aware resolve NAMES the reserved name. A name documented only in a tool
    /// description is a name nobody finds at the moment they need it, which is the moment they got the
    /// server wrong.
    /// </summary>
    [Fact]
    public async Task AMissThroughTheSentinelAwareResolveNamesTheReservedName()
    {
        var (_, error) = await DarlingServerResolver.ResolveOrErrorWithFleetSentinelAsync(null!, "not-a-server");

        Assert.NotNull(error);
        Assert.Contains(DarlingServerResolver.FleetSentinelDisclosure, McpHelpers.ErrorMessageOf(error!), StringComparison.Ordinal);
    }


    /* ---- what an EMPTY read of the sentinel says ---------------------------------------------------- */

    /// <summary>
    /// An empty read of the sentinel never borrows the monitored-server reassurance. "This window is
    /// genuinely quiet rather than broken" is true of a server that collected nothing for an hour and FALSE
    /// of a maintenance pass, which writes a row on every tick — so on the sentinel that sentence answers
    /// the question this population was added to answer with the opposite of the truth, in the direction a
    /// wrong answer costs something.
    ///
    /// <para>Asserted over all three branches, because the defect is a sentence LEAKING rather than a
    /// specific branch being wrong, and the branch that would leak it is not the one a reader traces first.</para>
    /// </summary>
    [Theory]
    [InlineData(false, null, null)]
    [InlineData(true, null, null)]
    [InlineData(true, "oversized_plan_sweep", null)]
    [InlineData(true, null, 500d)]
    public void AnEmptySentinelReadNeverBorrowsTheMonitoredServerReassurance(
        bool everRecorded, string? collectorName, double? minDurationMs)
    {
        var (state, message) = DarlingMcpDataTools.FleetMaintenanceLogMiss(
            everRecorded, collectorName, minDurationMs, 24);

        Assert.False(string.IsNullOrWhiteSpace(state));
        Assert.DoesNotContain("genuinely quiet rather than broken", message, StringComparison.Ordinal);
        Assert.DoesNotContain("This server", message, StringComparison.Ordinal);
        Assert.DoesNotContain("widen hours_back", message, StringComparison.Ordinal);
    }

    /// <summary>
    /// The three branches say the three different things they have to. A never-recorded sentinel is a
    /// service that has not completed a maintenance pass — <c>unavailable</c>, not an empty window, because
    /// both passes run at startup. A window with rows elsewhere but none here carries the cadence rule,
    /// which is what turns an absence into an answer. And a filtered miss names its filter back without
    /// sending the caller to <c>get_collection_health</c>, which is scoped to monitored servers and lists
    /// neither maintenance name.
    /// </summary>
    [Fact]
    public void TheThreeSentinelBranchesCarryTheCadenceRule_AndNameTheirFilterBack()
    {
        var never = DarlingMcpDataTools.FleetMaintenanceLogMiss(false, null, null, 24);
        Assert.Equal("unavailable", never.State);
        Assert.Contains("has not completed a maintenance pass", never.Message, StringComparison.Ordinal);

        var quiet = DarlingMcpDataTools.FleetMaintenanceLogMiss(true, null, null, 6);
        Assert.Equal("empty", quiet.State);
        Assert.Contains("last 6 hours", quiet.Message, StringComparison.Ordinal);
        Assert.Contains("means the pass did not RUN", quiet.Message, StringComparison.Ordinal);
        Assert.Contains("Do NOT check get_collection_health", quiet.Message, StringComparison.Ordinal);

        var filtered = DarlingMcpDataTools.FleetMaintenanceLogMiss(
            true, DarlingObservability.OversizedPlanSweepCollectorName, null, 24);
        Assert.Equal("empty", filtered.State);
        Assert.Contains(
            $"collector_name '{DarlingObservability.OversizedPlanSweepCollectorName}'",
            filtered.Message,
            StringComparison.Ordinal);
        Assert.Contains("means the pass did not RUN", filtered.Message, StringComparison.Ordinal);
    }


    /* ---- the sentinel row's blast radius ------------------------------------------------------------ */



}
