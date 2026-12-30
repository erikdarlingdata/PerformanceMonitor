/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#14086: whole agent activity runs, from a real SQL Server to the store. #1776 own-store: each test uses its own scratch database.</summary>
[Trait("LiveSql", "leg")]
public sealed class AgentActivityRunnerLiveSqlTests
{
    private const int Lower = 140871;
    private const int Higher = 140872;
    private const int Third = 140873;

    [Fact]
    public async Task TwoRegistrationsOfOneInstance_ShareTheSession_AndStoreAStatementOnce()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        await live.RegisterAsync(Lower, "SAME");
        await live.RegisterAsync(Higher, "SAME");
        var other = await live.MarkAsync(Higher, live.Login);

        await live.RunAsync(Higher);
        await live.RunAsync(Lower);
        Assert.True(await live.SessionExistsAsync(), "The registration with no mark dropped the session of the other one.");

        await live.MarkAsync(Lower, live.Login);
        await live.RunAsync(Lower);
        /* The mark moves while the higher registration still has unread files, so either can store this one. */
        await live.AgentBatchAsync(live.Login, "moved");
        await live.MarkAsync(Higher, "no_such_agent_" + live.Suffix);
        await live.RunAsync(Higher);
        await live.RunAsync(Lower);
        Assert.Equal(1L, await live.StoredAsync("moved"));

        /* With both marks known, the lower server_id stores it. */
        await live.AgentBatchAsync(live.Login, "shared");
        await live.MarkAsync(Higher, "no_such_agent_too_" + live.Suffix);
        await live.RunAsync(Higher);
        await live.RunAsync(Lower);
        Assert.Equal(1L, await live.StoredAsync("shared"));
        Assert.Equal(1L, await live.StoredAsync("shared", $"server_id = {Lower}"));

        /* The other registration's own mark keeps the session, and the last mark that goes takes it along. */
        await live.StoreAsync($"DELETE FROM config.agent_identities WHERE server_id = {Lower} OR identity_id = {other}");
        await live.RunAsync(Lower);
        Assert.True(await live.SessionExistsAsync());
        await live.StoreAsync("DELETE FROM config.agent_identities");
        await live.RunAsync(Lower);
        Assert.False(await live.SessionExistsAsync());
    }

    [Theory]
    [InlineData("SAME", null)]
    [InlineData(null, "SAME")]
    public async Task ARunWithNoMark_KeepsTheSession_WhileAnInstanceNameIsNotKnown(string? unmarked, string? marked)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        await live.RegisterAsync(Lower, unmarked);
        await live.RegisterAsync(Higher, marked);
        await live.MarkAsync(Higher, live.Login);
        await live.RunAsync(Higher);

        await live.RunAsync(Lower);

        Assert.True(await live.SessionExistsAsync(), "The registration with no mark dropped the session of the marked one.");
    }

    /// <summary>#14115: a registration that no other collector stamped has the stamp of its own agent activity run.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AlternatingRuns_KeepOneSessionWithBothLogins_WhenARegistrationHasNoStampFromAnotherCollector(bool higherIsStamped)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        await live.RegisterAsync(Lower, null);
        await live.RegisterAsync(Higher, higherIsStamped ? await live.InstanceAsync() : null);
        await live.RegisterAsync(Third, "ANOTHER_INSTANCE");
        var second = "no_such_agent_" + live.Suffix;
        await live.MarkAsync(Lower, live.Login);
        await live.MarkAsync(Higher, second);
        await live.MarkAsync(Third, "no_such_agent_elsewhere_" + live.Suffix);

        await live.RunAsync(Lower);
        if (!higherIsStamped)
        {
            /* A registration that has never run is not known until its first run. */
            await live.RunAsync(Higher);
        }

        var (id, logins) = await live.SessionAsync();
        Assert.Equal([live.Login, second], logins);
        foreach (var serverId in new[] { Higher, Lower, Higher, Lower })
        {
            await live.RunAsync(serverId);
            Assert.Equal(id, (await live.SessionAsync()).Id);
        }
    }

    /// <summary>#14115: through a listener, the stored name can be another replica than the one this run reached.</summary>
    [Fact]
    public async Task ARunWithNoMark_KeepsTheSessionOfTheReplicaItReached_UntilNoRegistrationThereHasAMark()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        await live.RegisterAsync(Lower, "ANOTHER_REPLICA");
        await live.RegisterAsync(Higher, await live.InstanceAsync());
        await live.RegisterAsync(Third, "ANOTHER_REPLICA");
        await live.MarkAsync(Higher, live.Login);
        await live.RunAsync(Higher);
        var before = await live.SessionAsync();

        await live.RunAsync(Lower);
        Assert.True(await live.SessionExistsAsync(), "The listener registration dropped the session of the replica's own registration.");
        Assert.Equal(before.Id, (await live.SessionAsync()).Id);

        await live.StoreAsync("DELETE FROM config.agent_identities");
        await live.MarkAsync(Third, live.Login);
        await live.RunAsync(Lower);
        Assert.False(await live.SessionExistsAsync(), "A mark on another instance kept the session.");
    }

    /// <summary>#14115: a listener run leaves its stamp on the replica its file read reaches, so the replica's own registration stores the rest.</summary>
    [Fact]
    public async Task ASharedLogin_IsStoredOnce_WhenTheListenerRoutesItsFileReadToAnotherReplica()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        await live.RegisterAsync(Lower, await live.InstanceAsync());
        await live.RegisterAsync(Higher, await live.InstanceAsync());
        await live.MarkAsync(Lower, live.Login);
        await live.MarkAsync(Higher, live.Login);
        await live.RunAsync(Higher);
        await live.RunAsync(Lower);
        await live.RunAsync(Higher);

        await live.AgentBatchAsync(live.Login, "split");
        live.Runner.TargetProviderOverrideForTests = static _ => new OtherReplica();
        await live.RunAsync(Lower);
        live.Runner.TargetProviderOverrideForTests = null;
        await live.RunAsync(Higher);
        Assert.Equal(1L, await live.StoredAsync("split", $"server_id = {Higher}"));

        /* The listener comes back to the replica and finds the statement in its files. */
        await live.RunAsync(Lower);
        await live.RunAsync(Higher);
        Assert.Equal(1L, await live.StoredAsync("split"));
    }

    /// <summary>#14134: a listener that alternates between two replicas leaves a shared login to the registration of the replica it reached.</summary>
    [Theory]
    [InlineData(Lower, Higher)]
    [InlineData(Higher, Lower)]
    public async Task ASharedLogin_IsStoredOnce_WhenAListenerAlternatesBetweenReplicas(int listener, int direct)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        await live.RegisterAsync(listener, null, isReadOnlyIntent: true);
        await live.RegisterAsync(direct, null);
        await live.MarkAsync(listener, live.Login);
        var other = new OtherReplica();
        async Task RunListenerAsync(bool onOther)
        {
            live.Runner.TargetProviderOverrideForTests = onOther ? _ => other : null;
            await live.RunAsync(listener);
            live.Runner.TargetProviderOverrideForTests = null;
        }

        /* The listener stores this one while it has the only mark, and is gone when the direct registration first reads the file. */
        await RunListenerAsync(onOther: false);
        await live.AgentBatchAsync(live.Login, "before_mark");
        await TestWait.UntilAsync(
            async () =>
            {
                await RunListenerAsync(onOther: false);
                return await live.StoredAsync("before_mark") == 1;
            },
            "the listener stores the statement from before the direct registration's mark", TimeSpan.FromSeconds(60), ct);
        await RunListenerAsync(onOther: true);
        await live.MarkAsync(direct, live.Login);
        await live.RunAsync(direct);
        await RunListenerAsync(onOther: false);
        await live.RunAsync(direct);
        var onDirect = new List<string>();
        var onOtherReplica = new List<string>();
        for (var round = 0; round < 3; round++)
        {
            onDirect.Add($"after_a{round}");
            await live.AgentBatchAsync(live.Login, onDirect[^1]);
            await live.RunAsync(direct);
            onOtherReplica.Add($"other{round}");
            other.AddBatch(live.Login, $"{onOtherReplica[^1]}_{live.Suffix}", await live.UtcNowAsync());
            await RunListenerAsync(onOther: true);

            /* The listener reads this one's file and leaves again before the direct registration runs. */
            onDirect.Add($"after_b{round}");
            await live.AgentBatchAsync(live.Login, onDirect[^1]);
            await RunListenerAsync(onOther: false);
            await RunListenerAsync(onOther: true);
            await live.RunAsync(direct);
            await RunListenerAsync(onOther: false);
        }

        foreach (var marker in onDirect.Concat(onOtherReplica).Append("before_mark"))
        {
            Assert.True(await live.StoredAsync(marker) == 1, $"{marker} is stored {await live.StoredAsync(marker)} times.");
        }

        foreach (var marker in onOtherReplica)
        {
            Assert.Equal(1L, await live.StoredAsync(marker, $"server_id = {listener}"));
        }
    }

    /// <summary>#14134: what a listener recorded about the logins of one replica does not hold for the files of another.</summary>
    [Fact]
    public async Task AListener_StoresALoginOnAnotherReplica_ThatADirectRegistrationStoresOnTheFirst()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        await live.RegisterAsync(Lower, null, isReadOnlyIntent: true);
        await live.RegisterAsync(Higher, null);
        await live.MarkAsync(Lower, live.Login);
        await live.MarkAsync(Higher, live.Login);
        await live.RunAsync(Higher);
        await live.RunAsync(Lower);

        var other = new OtherReplica();
        other.AddBatch(live.Login, "elsewhere_" + live.Suffix, await live.UtcNowAsync());
        live.Runner.TargetProviderOverrideForTests = _ => other;
        await live.RunAsync(Lower);

        Assert.Equal(1L, await live.StoredAsync("elsewhere", $"server_id = {Lower}"));
    }

    /// <summary>#14144: the first run on another replica saves its stamp and fails, and the session starts another file before the next run.</summary>
    [Fact]
    public async Task AListener_StoresABufferedEvent_WhenItsFirstRunOnAnotherReplicaFailed()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        await live.RegisterAsync(Lower, null, isReadOnlyIntent: true);
        await live.RegisterAsync(Higher, null);
        await live.MarkAsync(Lower, live.Login);
        await live.MarkAsync(Higher, live.Login);
        await live.RunAsync(Higher);
        await live.RunAsync(Lower);

        var other = new OtherReplica { CurrentFile = "other_0_1.xel", PositionFault = new InvalidOperationException("No position.") };
        live.Runner.TargetProviderOverrideForTests = _ => other;
        Assert.NotNull(await Record.ExceptionAsync(() => live.RunAsync(Lower)));

        other.AddBatch(live.Login, "buffered_" + live.Suffix, await live.UtcNowAsync());
        (other.CurrentFile, other.PositionFault) = ("other_0_2.xel", null);
        await live.RunAsync(Lower);
        await live.RunAsync(Lower);

        Assert.Equal(1L, await live.StoredAsync("buffered", $"server_id = {Lower}"));
    }

    /// <summary>
    /// #14144: a listener comes back to a replica whose direct registration stopped. The statement is stored once, whether the direct
    /// registration stored it or not, and whether the session still writes to the statement's file or not.
    /// </summary>
    [Theory]
    [InlineData(false, "other_0_2.xel", "UPDATE config.config_monitored_servers SET is_enabled = false")]
    [InlineData(true, "other_0_1.xel", "UPDATE config.config_monitored_servers SET is_enabled = false")]
    [InlineData(true, "other_0_2.xel", "UPDATE config.config_monitored_servers SET is_enabled = false")]
    [InlineData(true, "other_0_1.xel", "DELETE FROM config.config_monitored_servers")]
    public async Task AListener_StoresAStatementOnce_WhenItReturnsAfterTheDirectRegistrationStopped(bool isStoredByDirect, string fileOnReturn, string stop)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        await live.RegisterAsync(Lower, null, isReadOnlyIntent: true);
        await live.RegisterAsync(Higher, null);
        await live.MarkAsync(Lower, live.Login);
        await live.MarkAsync(Higher, live.Login);
        var first = new OtherReplica { Name = "REPLICA_A", CurrentFile = "other_0_1.xel" };
        await live.RunOnAsync(Higher, first);
        await live.RunOnAsync(Lower, first);
        await live.RunOnAsync(Lower, new OtherReplica { Name = "REPLICA_B", CurrentFile = "other_0_1.xel" });

        first.AddBatch(live.Login, "stopped_" + live.Suffix, await live.UtcNowAsync());
        if (isStoredByDirect)
        {
            await live.RunOnAsync(Higher, first);
        }

        Assert.Equal(isStoredByDirect ? 1L : 0L, await live.StoredAsync("stopped"));
        await live.StoreAsync($"{stop} WHERE server_id = {Higher}");
        first.CurrentFile = fileOnReturn;
        await live.RunOnAsync(Lower, first);
        await live.RunOnAsync(Lower, first);

        Assert.Equal(1L, await live.StoredAsync("stopped"));
        Assert.Equal(1L, await live.StoredAsync("stopped", $"server_id = {(isStoredByDirect ? Higher : Lower)}"));
    }

    /// <summary>#14164: read-only routing sends the second listener to the replica where the first one stored the statement before it moved on.</summary>
    [Fact]
    public async Task TwoListeners_StoreAStatementOnce_WhenTheSecondReachesTheReplicaTheFirstLeft()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        await live.RegisterAsync(Lower, null, isReadOnlyIntent: true);
        await live.RegisterAsync(Higher, null, isReadOnlyIntent: true);
        await live.MarkAsync(Lower, live.Login);
        await live.MarkAsync(Higher, live.Login);
        var first = new OtherReplica { Name = "REPLICA_A", CurrentFile = "other_0_1.xel" };
        first.AddBatch(live.Login, "listeners_" + live.Suffix, await live.UtcNowAsync());

        await live.RunOnAsync(Lower, first);
        await live.RunOnAsync(Lower, new OtherReplica { Name = "REPLICA_B", CurrentFile = "other_0_1.xel" });
        Assert.Equal(1L, await live.StoredAsync("listeners"));
        await live.RunOnAsync(Higher, first);

        Assert.Equal(1L, await live.StoredAsync("listeners"));
    }

    /// <summary>#14164: a listener reads a statement and leaves it to its owner, which is disabled or routed to another replica afterwards.</summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task AStatementLeftToAnotherRegistration_IsStoredOnce_WhenThatOneStopsReading(bool isStoredByOwner, bool ownerMovesOn)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        await live.RegisterAsync(Lower, null, isReadOnlyIntent: ownerMovesOn);
        await live.RegisterAsync(Higher, null, isReadOnlyIntent: true);
        await live.MarkAsync(Lower, live.Login);
        await live.MarkAsync(Higher, live.Login);
        var own = "listener_agent_" + live.Suffix;
        await live.MarkAsync(Higher, own);
        var first = new OtherReplica { Name = "REPLICA_A", CurrentFile = "other_0_1.xel" };
        await live.RunOnAsync(Lower, first);
        await live.RunOnAsync(Higher, first);
        await live.RunOnAsync(Lower, first);

        first.AddBatch(live.Login, "left_" + live.Suffix, await live.UtcNowAsync());
        first.AddBatch(own, "own_" + live.Suffix, await live.UtcNowAsync());
        await live.RunOnAsync(Higher, first);
        Assert.Equal((0L, 1L), (await live.StoredAsync("left"), await live.StoredAsync("own")));
        if (isStoredByOwner)
        {
            await live.RunOnAsync(Lower, first);
        }

        if (ownerMovesOn)
        {
            await live.RunOnAsync(Lower, new OtherReplica { Name = "REPLICA_B", CurrentFile = "other_0_1.xel" });
        }
        else
        {
            await live.StoreAsync($"UPDATE config.config_monitored_servers SET is_enabled = false WHERE server_id = {Lower}");
        }

        await live.RunOnAsync(Higher, first);
        await live.RunOnAsync(Higher, first);
        Assert.Equal((1L, 1L), (await live.StoredAsync("left"), await live.StoredAsync("own")));
        Assert.Equal(1L, await live.StoredAsync("left", $"server_id = {(isStoredByOwner ? Lower : Higher)}"));

        /* The owner comes back and reads on from its own position. */
        await live.StoreAsync("UPDATE config.config_monitored_servers SET is_enabled = true");
        await live.RunOnAsync(Lower, first);
        Assert.Equal(1L, await live.StoredAsync("left"));
    }

    /// <summary>#14164: after an interruption the files hold more events than one run reads, and the last one is the only one of its identity.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnEmptyRead_IsNoAllClear_UntilTheRunsHaveReadTheWholeBacklog(bool isOtherMarked)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        var (late, replica, _) = await StartCappedAsync(live);
        if (isOtherMarked)
        {
            await live.RegisterAsync(Higher, "ELSEWHERE");
            await live.MarkAsync(Higher, "elsewhere_agent_" + live.Suffix);
        }

        await live.RunAndLogAsync(Lower, replica);
        var behind = await ReadToolAsync(live, late, null);
        Assert.Equal(0L, await live.StoredAsync("late"));
        Assert.Equal("unavailable", (string?)behind["status"]);
        Assert.Contains("was not read", (string?)behind["message"], StringComparison.Ordinal);

        /* #14167: a run with no login to read reads no file, so it is no catch-up. */
        await live.StoreAsync($"DELETE FROM config.agent_identities WHERE server_id = {Lower}");
        await live.RunAndLogAsync(Lower, replica);
        await live.MarkAsync(Lower, live.Login);
        await live.MarkAsync(Lower, "late_agent_" + live.Suffix);
        Assert.Equal("unavailable", (string?)(await ReadToolAsync(live, late, null))["status"]);

        await live.RunAndLogAsync(Lower, replica);
        Assert.Equal(1, (int?)(await ReadToolAsync(live, late, null))["count"]);
        Assert.Equal("empty", (string?)(await ReadToolAsync(live, late, "43"))["status"]);
    }

    /// <summary>#14167: the file at the saved position is gone, and the next one holds unread events that are no newer than the newest stored one.</summary>
    [Fact]
    public async Task AReadAfterARollover_StoresWhatIsNotStored_AndNothingTwice()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        var (late, replica, time) = await StartCappedAsync(live);
        await live.RunAndLogAsync(Lower, replica);
        Assert.Equal((1L, 0L), (await live.StoredAsync("early0"), await live.StoredAsync("late")));

        replica.RollOver("other_0_2.xel");
        replica.AddBatch(live.Login, "early0_" + live.Suffix, time);
        replica.AddBatch("late_agent_" + live.Suffix, "late_" + live.Suffix, time);
        replica.AddBatch("late_agent_" + live.Suffix, "older_" + live.Suffix, time.AddMinutes(-1));
        Assert.Equal("unavailable", (string?)(await ReadToolAsync(live, late, null))["status"]);

        await live.RunAndLogAsync(Lower, replica);
        Assert.Equal((1L, 1L, 1L), (await live.StoredAsync("early0"), await live.StoredAsync("late"), await live.StoredAsync("older")));
        Assert.Equal("empty", (string?)(await ReadToolAsync(live, late, "43"))["status"]);

        await live.RunAndLogAsync(Lower, replica);
        Assert.Equal((1L, 1L, 1L), (await live.StoredAsync("early0"), await live.StoredAsync("late"), await live.StoredAsync("older")));
    }

    private static async Task<JsonNode> ReadToolAsync(Live live, long? identity, string? tag) => JsonNode.Parse(await DarlingMcpAgentActivityTools.GetAgentActivity(
        live.Store, $"agent-activity-{Lower}", identity, null, 24, null, tag, 50, null, TestContext.Current.CancellationToken))!;

    /// <summary>A server watched until three hours ago, whose files hold one event more than a run reads. The last one is the only one of its identity.</summary>
    private static async Task<(long Late, OtherReplica Replica, DateTime Time)> StartCappedAsync(Live live)
    {
        await live.StoreAsync($@"
INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, engine_kind, sql_engine_edition)
VALUES ({Lower}, 'agent-activity-{Lower}', 'agent-activity-{Lower}', true, 'sqlserver', 3);
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT row_number() OVER (), {Lower}, 'agent-activity-{Lower}', '{AgentActivityCollector.Instance.Name}', t, 10, 'SUCCESS', 0
FROM generate_series((now() AT TIME ZONE 'UTC') - interval '26 hours', (now() AT TIME ZONE 'UTC') - interval '3 hours', interval '5 minutes') AS t;");
        await live.MarkAsync(Lower, live.Login);
        var late = await live.MarkAsync(Lower, "late_agent_" + live.Suffix);
        var replica = new OtherReplica { CurrentFile = "other_0_1.xel" };
        var time = (await live.UtcNowAsync()).AddHours(-1);
        for (var i = 0; i < AgentActivityCollector.MaxEventsPerRun; i++)
        {
            replica.AddBatch(live.Login, $"early{i}_{live.Suffix}", time);
        }

        replica.AddBatch("late_agent_" + live.Suffix, "late_" + live.Suffix, time);
        return (late, replica, time);
    }

    /// <summary>#14144: the logins are the same on both replicas, and the other one's files still need their record after the mark goes.</summary>
    [Fact]
    public async Task AListener_KeepsTheLoginsOfAnotherReplica_WhenTheyAreTheSameAsOnTheFirst()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        await live.RegisterAsync(Lower, null, isReadOnlyIntent: true);
        var identity = await live.MarkAsync(Lower, live.Login);
        await live.RunAsync(Lower);

        var other = new OtherReplica { CurrentFile = "other_0_1.xel" };
        live.Runner.TargetProviderOverrideForTests = _ => other;
        await live.RunAsync(Lower);

        other.AddBatch(live.Login, "marked_" + live.Suffix, await live.UtcNowAsync());
        await live.StoreAsync($"DELETE FROM config.agent_identities WHERE identity_id = {identity}");
        await live.MarkAsync(Lower, "no_such_agent_" + live.Suffix);
        other.CurrentFile = "other_0_2.xel";
        await live.RunAsync(Lower);

        Assert.Equal(1L, await live.StoredAsync("marked", $"identity_id = {identity}"));
    }

    /// <summary>#14144: a listener comes back to a replica, and the store refuses the state its run starts with.</summary>
    [Fact]
    public async Task AListener_StoresABufferedEvent_WhenTheStateOfItsRunOnAnotherReplicaWasRefused()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        await live.RegisterAsync(Lower, null, isReadOnlyIntent: true);
        var identity = await live.MarkAsync(Lower, live.Login);
        var other = new OtherReplica { CurrentFile = "other_0_1.xel" };
        await live.RunOnAsync(Lower, null);
        await live.RunOnAsync(Lower, other);
        await live.RunOnAsync(Lower, null);

        await live.StoreAsync($@"
CREATE FUNCTION collect.refuse_stamp() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$;
CREATE TRIGGER refuse_stamp BEFORE INSERT OR UPDATE ON collect.collector_state FOR EACH ROW
WHEN (NEW.state_key = '{AgentActivityCollector.StampStateKey}') EXECUTE FUNCTION collect.refuse_stamp();");
        var refused = await Record.ExceptionAsync(() => live.RunOnAsync(Lower, other));
        await live.StoreAsync("DROP TRIGGER refuse_stamp ON collect.collector_state");

        other.AddBatch(live.Login, "refused_" + live.Suffix, await live.UtcNowAsync());
        await live.StoreAsync($"DELETE FROM config.agent_identities WHERE identity_id = {identity}");
        await live.MarkAsync(Lower, "no_such_agent_" + live.Suffix);
        other.CurrentFile = "other_0_2.xel";
        await live.RunOnAsync(Lower, other);
        await live.RunOnAsync(Lower, other);

        Assert.Equal(1L, await live.StoredAsync("refused", $"identity_id = {identity}"));
        Assert.NotNull(refused);
    }

    /// <summary>#14144: the event was in a buffer of the other replica while the listener stored a newer one of the first.</summary>
    [Fact]
    public async Task AListener_StoresAnEventOfAnotherReplica_ThatIsOlderThanItsNewestOnTheFirst()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        await live.RegisterAsync(Lower, null, isReadOnlyIntent: true);
        await live.MarkAsync(Lower, live.Login);
        await live.RunOnAsync(Lower, null);
        await live.StoreBatchOnFirstAsync(Lower, "newer");

        var other = new OtherReplica();
        other.AddBatch(live.Login, "older_" + live.Suffix, (await live.UtcNowAsync()).AddMinutes(-5));
        await live.RunOnAsync(Lower, other);
        await live.RunOnAsync(Lower, other);

        Assert.Equal(1L, await live.StoredAsync("older"));
    }

    /// <summary>#14144: read-only routing sends a listener to each replica in turn, and each has an event the listener has not read.</summary>
    [Fact]
    public async Task AListener_StoresEachEventOnce_WhenItAlternatesBetweenReplicas()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        await live.RegisterAsync(Lower, null, isReadOnlyIntent: true);
        await live.MarkAsync(Lower, live.Login);
        var other = new OtherReplica();
        await live.RunOnAsync(Lower, null);
        for (var turn = 0; turn < 2; turn++)
        {
            await live.StoreBatchOnFirstAsync(Lower, $"first{turn}");
            other.AddBatch(live.Login, $"other{turn}_{live.Suffix}", (await live.UtcNowAsync()).AddMinutes(-5));
            await live.RunOnAsync(Lower, other);
        }

        await live.RunOnAsync(Lower, null);
        await live.RunOnAsync(Lower, other);

        var stored = new List<string>();
        foreach (var marker in new[] { "first0", "other0", "first1", "other1" })
        {
            stored.Add($"{marker}: {await live.StoredAsync(marker)}");
        }

        Assert.Equal(["first0: 1", "other0: 1", "first1: 1", "other1: 1"], stored);
    }

    /// <summary>#14144: the entry that goes is the one whose last run is the oldest, and the statements it stood for are not stored again.</summary>
    [Fact]
    public async Task ANinthReplica_DropsTheOneReadLongestAgo_AndItsStatementIsStoredOnce()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        await live.RegisterAsync(Lower, null, isReadOnlyIntent: true);
        await live.MarkAsync(Lower, live.Login);
        var replicas = Enumerable.Range(1, AgentActivityReplicas.MaxKept + 1).Select(static n => new OtherReplica { Name = $"REPLICA_{n}" }).ToList();
        foreach (var replica in replicas)
        {
            replica.AddBatch(live.Login, $"{replica.Name}_{live.Suffix}", await live.UtcNowAsync());
        }

        foreach (var replica in replicas.SkipLast(1).Append(replicas[0]).Append(replicas[^1]))
        {
            await live.RunOnAsync(Lower, replica);
        }

        Assert.NotNull((await live.ReplicasAsync(Lower)).Reach("REPLICA_1").Current.NewestEvent);
        Assert.NotNull((await live.ReplicasAsync(Lower)).Reach("REPLICA_3").Current.NewestEvent);
        Assert.Null((await live.ReplicasAsync(Lower)).Reach("REPLICA_2").Current.NewestEvent);

        await live.RunOnAsync(Lower, replicas[1]);
        await live.RunOnAsync(Lower, replicas[1]);
        Assert.Equal(1L, await live.StoredAsync("REPLICA_2"));
    }

    /// <summary>#14169: a renamed instance whose files hold more stored events than one run reads, behind one whose row retention removed.</summary>
    [Fact]
    public async Task ARenamedInstance_StoresEachEventOnce_WhenItsFirstReadStopsAtTheCap()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        await live.RegisterAsync(Lower, null, isReadOnlyIntent: true);
        await live.MarkAsync(Lower, live.Login);
        OtherReplica[] names = [new() { Name = "EARLIER_NAME" }, new() { Name = "LATER_NAME" }];
        var kept = AgentActivityCollector.MaxEventsPerRun + 5;
        var time = (await live.UtcNowAsync()).AddHours(-1);
        foreach (var name in names)
        {
            name.AddBatch(live.Login, "purged_" + live.Suffix, time);
            for (var i = 0; i < kept; i++)
            {
                name.AddBatch(live.Login, $"kept{i}_{live.Suffix}", time.AddMilliseconds(i));
            }
        }

        await live.RunOnAsync(Lower, names[0]);
        await live.RunOnAsync(Lower, names[0]);
        await live.StoreAsync($"DELETE FROM collect.agent_activity WHERE statement_text = 'purged_{live.Suffix}'");
        Assert.Equal((0L, (long)kept), (await live.StoredAsync("purged"), await live.StoredAsync("kept%")));

        await live.RunOnAsync(Lower, names[1]);
        Assert.Equal((1L, (long)kept), (await live.StoredAsync("purged"), await live.StoredAsync("kept%")));
        await live.RunOnAsync(Lower, names[1]);
        Assert.Equal((1L, (long)kept), (await live.StoredAsync("purged"), await live.StoredAsync("kept%")));
    }

    /// <summary>#14144: the listener's write has not committed when the direct registration, marked meanwhile, reads the same statement.</summary>
    [Fact]
    public async Task ASharedLogin_IsStoredOnce_WhenTheRunsOfBothRegistrationsWriteAtTheSameTime()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        await live.RegisterAsync(Lower, await live.InstanceAsync(), isReadOnlyIntent: true);
        await live.RegisterAsync(Higher, await live.InstanceAsync());
        await live.MarkAsync(Lower, live.Login);
        await live.RunAsync(Lower);
        await live.RunAsync(Higher);
        await live.AgentBatchAsync(live.Login, "overlap");
        await TestWait.UntilAsync(() => live.IsInSessionFilesAsync("overlap"), "the session to write the event to its file", TimeSpan.FromSeconds(90), ct);

        live.Store.Clear();
        await using var blocker = await live.Store.OpenConnectionAsync(ct);
        await using var transaction = await blocker.BeginTransactionAsync(ct);
        await using (var block = new NpgsqlCommand("LOCK TABLE collect.agent_activity IN SHARE MODE", blocker, transaction))
        {
            await block.ExecuteNonQueryAsync(ct);
        }

        /* The lock lets a run look for stored copies and holds its write. */
        var listener = live.RunAsync(Lower);
        await TestWait.UntilAsync(async () => (await live.WritersAsync()).Blocked == 1, "the listener's write to wait", TimeSpan.FromSeconds(60), ct);
        await live.MarkAsync(Higher, live.Login);
        var direct = live.RunAsync(Higher);
        await TestWait.UntilAsync(
            async () => await live.WritersAsync() is { Blocked: 2 } or { Blocked: 1, Idle: > 0 }, "the direct registration's write to wait", TimeSpan.FromSeconds(60), ct);
        await transaction.CommitAsync(ct);
        await Task.WhenAll(listener, direct);

        Assert.Equal(1L, await live.StoredAsync("overlap"));
    }

    /// <summary>#14144: a direct registration that is new to the instance runs from start to end while the listener reads.</summary>
    [Fact]
    public async Task ASharedLogin_IsStoredOnce_WhenANewRegistrationStoresItDuringTheListenersRead()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        await live.RegisterAsync(Lower, null, isReadOnlyIntent: true);
        await live.MarkAsync(Lower, live.Login);
        var other = new OtherReplica();
        other.AddBatch(live.Login, "new_registration_" + live.Suffix, await live.UtcNowAsync());
        live.Runner.TargetProviderOverrideForTests = _ => other;
        other.DuringNextFileRead = async () =>
        {
            await live.RegisterAsync(Higher, null);
            await live.MarkAsync(Higher, live.Login);
            await live.RunAsync(Higher);
            Assert.Equal(1L, await live.StoredAsync("new_registration", $"server_id = {Higher}"));
        };

        await live.RunAsync(Lower);

        Assert.Equal(1L, await live.StoredAsync("new_registration"));
    }

    /// <summary>#14134: two registrations of one instance. The read-only intent one stores only the login that the other does not mark.</summary>
    [Fact]
    public async Task ASharedLogin_IsStoredByTheDirectRegistration_AndAListenersOwnLoginByTheListener()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        await live.RegisterAsync(Lower, await live.InstanceAsync(), isReadOnlyIntent: true);
        await live.RegisterAsync(Higher, await live.InstanceAsync());
        await live.MarkAsync(Lower, live.Login);
        var direct = await live.MarkAsync(Higher, live.Login);
        await live.RunAsync(Lower);
        await live.RunAsync(Higher);
        await live.RunAsync(Lower);

        await live.AgentBatchAsync(live.Login, "both");
        await live.RunAsync(Lower);
        await live.RunAsync(Higher);
        Assert.Equal(1L, await live.StoredAsync("both"));
        Assert.Equal(1L, await live.StoredAsync("both", $"server_id = {Higher}"));

        await live.StoreAsync($"DELETE FROM config.agent_identities WHERE identity_id = {direct}");
        await live.RunAsync(Higher);
        await live.RunAsync(Lower);
        await live.AgentBatchAsync(live.Login, "listener_only");
        await live.RunAsync(Higher);
        await live.RunAsync(Lower);
        Assert.Equal(1L, await live.StoredAsync("listener_only"));
        Assert.Equal(1L, await live.StoredAsync("listener_only", $"server_id = {Lower}"));
    }

    /// <summary>#14134: after a rename the other collectors still name the old instance, and the session's own record names the new one.</summary>
    [Fact]
    public async Task ARunWithNoMark_KeepsTheSession_OfAMarkedRegistrationWhoseSessionRecordNamesTheInstance()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        await live.RegisterAsync(Lower, await live.InstanceAsync());
        await live.RegisterAsync(Higher, "OLD_NAME");
        await live.MarkAsync(Higher, live.Login);
        await live.RunAsync(Higher);
        await live.StoreAsync($"DELETE FROM collect.collector_state WHERE server_id = {Higher} AND state_key = '{AgentActivityCollector.StampStateKey}'");

        await live.RunAsync(Lower);

        Assert.True(await live.SessionExistsAsync(), "The registration with no mark dropped the session of the marked one.");
    }

    [Fact]
    public async Task ANewSidOnAnAbsentMark_IsCaptured_BeforeTheNextPermissionCapture()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        byte[] oldSid = [.. Guid.NewGuid().ToByteArray()];
        var identity = await live.MarkAsync(Lower, live.Login, oldSid);
        await live.CaptureAsync(Lower, identity, oldSid, name: null, day: 1);
        await live.RunAsync(Lower);
        Assert.False(await live.SessionExistsAsync(), "The login of the marked name is not the marked sid's.");

        Assert.Equal(identity, await live.MarkAsync(Lower, live.Login, await live.SidAsync()));
        await live.RunAsync(Lower);
        await live.AgentBatchAsync(live.Login, "new_sid");
        await live.MarkAsync(Lower, "no_such_agent_" + live.Suffix);
        await live.RunAsync(Lower);

        Assert.Equal(1L, await live.StoredAsync("new_sid", $"identity_id = {identity}"));
    }

    [Fact]
    public async Task AMarkThatTakesOverALogin_LeavesTheEarlierStatementsToTheEarlierMark()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        var fleet = await live.MarkAsync(null, live.Login);
        await live.RunAsync(Lower);
        await live.AgentBatchAsync(live.Login, "fleet_only");

        var own = await live.MarkAsync(Lower, live.Login);
        await live.RunAsync(Lower);
        await live.AgentBatchAsync(live.Login, "own_mark");
        await live.MarkAsync(Lower, "no_such_agent_" + live.Suffix);
        await live.RunAsync(Lower);

        Assert.Equal((1L, 1L), (await live.StoredAsync("fleet_only"), await live.StoredAsync("own_mark")));
        Assert.Equal(1L, await live.StoredAsync("fleet_only", $"identity_id = {fleet}"));
        Assert.Equal(1L, await live.StoredAsync("own_mark", $"identity_id = {own}"));
    }

    [Fact]
    public async Task ABookmarkThatCannotBeSaved_StoresNoRowTwice()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        await live.MarkAsync(Lower, live.Login);
        await live.RunAsync(Lower);
        /* A read that resumes from a stored bookmark has nothing else that tells it an event is stored. */
        await live.AgentBatchAsync(live.Login, "before");
        await live.MarkAsync(Lower, "no_such_agent_" + live.Suffix);
        await live.RunAsync(Lower);
        Assert.Equal(1L, await live.StoredAsync("before"));
        await live.AgentBatchAsync(live.Login, "once");
        await live.MarkAsync(Lower, "no_such_agent_too_" + live.Suffix);
        await live.StoreAsync($@"
CREATE FUNCTION collect.refuse_bookmark() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$;
CREATE TRIGGER refuse_bookmark BEFORE UPDATE ON collect.collector_state FOR EACH ROW
WHEN (NEW.state_key = '{AgentActivityCollector.ReplicasStateKey}'
      AND NEW.state_value::jsonb -> 0 ->> '{nameof(AgentActivityReplica.Bookmark)}' IS DISTINCT FROM OLD.state_value::jsonb -> 0 ->> '{nameof(AgentActivityReplica.Bookmark)}') EXECUTE FUNCTION collect.refuse_bookmark();");

        await Record.ExceptionAsync(() => live.RunAsync(Lower));
        await live.StoreAsync("DROP TRIGGER refuse_bookmark ON collect.collector_state");
        await live.RunAsync(Lower);
        await live.RunAsync(Lower);

        Assert.Equal(1L, await live.StoredAsync("once"));
    }

    [Fact]
    public async Task ARename_KeepsTheUnreadStatementsOfBothNames_ForOneIdentity()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        var sid = await live.SidAsync();
        var renamed = await live.MarkAsync(Lower, live.Login, sid);
        /* A fleet mark by name takes over the old name once the login has left it. */
        await live.MarkAsync(null, live.Login);
        await live.CaptureAsync(Lower, renamed, sid, live.Login, day: 1);
        await live.RunAsync(Lower);
        await live.AgentBatchAsync(live.Login, "under_old");

        var newName = live.Login + "_new";
        await live.AdminAsync($"ALTER LOGIN [{live.Login}] WITH NAME = [{newName}];");
        await live.CaptureAsync(Lower, renamed, sid, newName, day: 2);
        await live.RunAsync(Lower);
        await live.AgentBatchAsync(newName, "under_new");
        await live.MarkAsync(Lower, "no_such_agent_" + live.Suffix);
        await live.RunAsync(Lower);
        await live.RunAsync(Lower);

        foreach (var text in new[] { "under_old", "under_new" })
        {
            Assert.Equal((text, 1L), (text, await live.StoredAsync(text)));
            Assert.Equal((text, 1L), (text, await live.StoredAsync(text, $"identity_id = {renamed}")));
        }
    }

    [Fact]
    public async Task ASessionThatWritesToAnotherFile_IsReplaced_AndIsAFinding()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        await live.MarkAsync(Lower, live.Login);
        await live.RunAsync(Lower);
        var create = AgentActivityXeSession.BuildCreateSql(live.Session, [live.Login], isAwsRds: false);
        await live.AdminAsync(AgentActivityXeSession.BuildDropIfExistsSql(live.Session));
        await live.AdminAsync(create.Replace($"N'{live.Session}.xel'", $"N'{live.Session}_other.xel'", StringComparison.Ordinal));
        await live.AdminAsync(AgentActivityXeSession.BuildStartSql(live.Session));

        Assert.Contains("Darling repaired it", await live.RunAsync(Lower), StringComparison.Ordinal);
        Assert.DoesNotContain("repaired", await live.RunAsync(Lower), StringComparison.Ordinal);
    }

    [Fact]
    public async Task AFailedRepair_IsForgotten_WhenTheLastMarkGoes()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        var found = DateTime.UtcNow.AddDays(-3);
        await live.Runner.SaveCollectorStateAsync(
            Lower, AgentActivityCollector.Instance.Name, new System.Collections.Generic.Dictionary<string, string>
            {
                [AgentActivityCollector.FindingStateKey] = new AgentActivityFinding(found, true, "No session.").ToString(),
                [AgentActivityCollector.FilterStateKey] = AgentActivityXeSession.BuildPredicate([live.Login]),
            }, ct);
        await live.RunAsync(Lower);

        await live.MarkAsync(Lower, live.Login);
        var harness = new DarlingSelfAlertTests.Harness { Now = DateTime.UtcNow };
        await harness.Build().CheckAgentActivityAsync(live.Store, Lower, "s", ct);
        Assert.Empty(harness.Deliverer.Outcomes);
    }

    [Fact]
    public async Task SwitchingTheCollectorOff_DropsTheSessionOnTheServer_AndTurningItOnAgainIsNoFinding()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var live = await Live.StartAsync(ct);
        var server = live.ServerFor(Lower);
        server.Config.StoredServerId = Lower;
        await live.MarkAsync(Lower, live.Login);
        await live.RunAsync(Lower);
        Assert.True(await live.SessionExistsAsync());
        async Task<string> InstanceAsync() =>
            (await live.Runner.GetCollectorStateAsync(Lower, AgentActivityCollector.Instance.Name, ct))[AgentActivityCollector.InstanceStateKey];
        Assert.NotEmpty(await InstanceAsync());
        var registry = new MonitoredServerRegistryState();
        registry.Publish([server.Config]);
        var worker = AgentActivityReadLiveTests.WorkerFor(registry, live.Store);
        var state = new DarlingWorker.ServerLoopState { Config = server.Config, Runtime = server };
        await worker.DropAgentActivitySessionWhenOffAsync(state, live.Runner, DateTime.UtcNow, ct);
        Assert.True(await live.SessionExistsAsync());

        worker.ScheduleOverridesForTest = [new(Lower, AgentActivityCollector.Instance.Name, null, null, Enabled: false)];
        await worker.DropAgentActivitySessionWhenOffAsync(state, live.Runner, DateTime.UtcNow, ct);
        Assert.False(await live.SessionExistsAsync());
        Assert.Empty(await InstanceAsync());

        Assert.DoesNotContain("repaired", await live.RunAsync(Lower), StringComparison.Ordinal);
        Assert.True(await live.SessionExistsAsync());
    }

    /// <summary>A scratch store, a runner with its own install id, and a login on the SQL Server. Disposing removes all of them.</summary>
    /// <summary>The other replica of a listener: it reports its own name, and has no session and no files but the batches a test adds.</summary>
    private sealed class OtherReplica : ITargetProvider
    {
        private readonly List<(string Data, string File, long Offset)> _events = [];
        private string _eventFile = "other_0_1.xel";

        public string Name { get; init; } = "OTHER_REPLICA";

        /// <summary>The file its session writes to, null while the session does not run.</summary>
        public string? CurrentFile { get; set; }

        /// <summary>What the read of the session's current file throws.</summary>
        public Exception? PositionFault { get; set; }

        /// <summary>Runs once, inside the next read of the session's files.</summary>
        public Func<Task>? DuringNextFileRead { get; set; }

        /// <summary>Removes every file with its events, and starts <paramref name="file"/>.</summary>
        public void RollOver(string file)
        {
            _events.Clear();
            (_eventFile, CurrentFile) = (file, file);
        }

        public void AddBatch(string login, string text, DateTime timeUtc) => _events.Add(($@"
<event name=""{AgentActivityXeSession.BatchEvent}"" timestamp=""{timeUtc.ToString("yyyy-MM-ddTHH:mm:ss.fff", CultureInfo.InvariantCulture)}Z"">
<data name=""batch_text""><value>{text}</value></data>
<action name=""session_server_principal_name""><value>{login}</value></action>
<action name=""session_id""><value>50</value></action>
</event>", _eventFile, _events.Count));

        public CollectorTargetEngine Engine => CollectorTargetEngine.SqlServer;

        public DbConnection CreateConnection(string connectionString) => new Connection(this);

        public DbCommand CreateCommand(CollectorQuery query, DbConnection connection, int commandTimeoutSeconds) => new Command(this) { CommandText = query.Text, Query = query };

        public CollectorTargetFault Classify(Exception exception, bool yieldsOnLockTimeout) => CollectorTargetFault.Unclassified;

        public string WithDatabase(string connectionString, string databaseName) =>
            SqlServerTargetProvider.Instance.WithDatabase(connectionString, databaseName);

        public (string ConnectionString, CollectorQuery Query) BuildDatabaseListPlan(
            string connectionString, IReadOnlyList<string>? excludedDatabases, IReadOnlyList<string>? databaseScope) =>
            throw new NotSupportedException();

        private sealed class Connection(OtherReplica replica) : DbConnection
        {
            [AllowNull]
            public override string ConnectionString { get; set; } = string.Empty;
            public override string Database => string.Empty;
            public override string DataSource => string.Empty;
            public override string ServerVersion => string.Empty;
            public override ConnectionState State => ConnectionState.Open;
            public override void ChangeDatabase(string databaseName) { }
            public override void Close() { }
            public override void Open() { }
            protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => throw new NotSupportedException();
            protected override DbCommand CreateDbCommand() => new Command(replica);
        }

        private sealed class Command(OtherReplica replica) : DbCommand
        {
            private readonly SqlCommand _parameters = new();

            public CollectorQuery? Query { get; init; }

            [AllowNull]
            public override string CommandText { get; set; } = string.Empty;
            public override int CommandTimeout { get; set; }
            public override CommandType CommandType { get; set; }
            public override bool DesignTimeVisible { get; set; }
            public override UpdateRowSource UpdatedRowSource { get; set; }
            protected override DbConnection? DbConnection { get; set; }
            protected override DbParameterCollection DbParameterCollection => _parameters.Parameters;
            protected override DbTransaction? DbTransaction { get; set; }
            public override void Cancel() { }
            public override int ExecuteNonQuery() => 0;
            public override object? ExecuteScalar() => null;
            public override void Prepare() { }
            protected override DbParameter CreateDbParameter() => new SqlParameter();

            protected override async Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken)
            {
                if (IsFileRead && replica.DuringNextFileRead is { } during)
                {
                    replica.DuringNextFileRead = null;
                    await during();
                }

                return ExecuteDbDataReader(behavior);
            }

            private bool IsFileRead => CommandText.Contains("fn_xe_file_target_read_file", StringComparison.Ordinal);

            protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior)
            {
                var rows = new DataTable();
                if (CommandText == AgentActivityXeSession.InstanceStampSql)
                {
                    rows.Columns.Add("instance_name", typeof(string));
                    rows.Columns.Add("server_start_time", typeof(DateTime));
                    rows.Rows.Add(replica.Name, new DateTime(2030, 1, 1));
                }
                else if (CommandText == AgentActivityXeSession.CurrentPositionSql)
                {
                    if (replica.PositionFault is { } fault)
                    {
                        throw fault;
                    }

                    rows.Columns.Add("file_name", typeof(string));
                    rows.Columns.Add("server_time_utc", typeof(DateTime));
                    if (replica.CurrentFile is { } file)
                    {
                        rows.Rows.Add(file, DateTime.UtcNow);
                    }
                }
                else if (IsFileRead)
                {
                    rows.Columns.Add("file_name", typeof(string));
                    rows.Columns.Add("file_offset", typeof(long));
                    rows.Columns.Add("event_data", typeof(string));
                    rows.Columns.Add("is_resumed", typeof(bool));
                    object? Value(string name) => Query!.Parameters.Single(p => p.Name == name).Value;
                    var isResumed = Value("@bookmark_file") is string bookmarkFile && bookmarkFile == replica._eventFile;
                    var bookmark = isResumed ? Value("@bookmark_offset") as long? : null;
                    var unread = replica._events.Where(e => bookmark is null || e.Offset > bookmark);
                    foreach (var (data, eventFile, offset) in unread.Take(Convert.ToInt32(Value("@max_events"), CultureInfo.InvariantCulture)))
                    {
                        rows.Rows.Add(eventFile, offset, data, isResumed);
                    }
                }

                return rows.CreateDataReader();
            }

            protected override void Dispose(bool disposing)
            {
                if (disposing)
                {
                    _parameters.Dispose();
                }

                base.Dispose(disposing);
            }
        }
    }

    private sealed class Live : IAsyncDisposable
    {
        private readonly string _connectionString;
        private readonly string _password = $"{Guid.NewGuid():N}aA1!";
        private readonly ScratchPostgres _scratch;
        private readonly SqlConnection _admin;
        private readonly CancellationToken _ct;

        private Live(string connectionString, ScratchPostgres scratch, SqlConnection admin, CancellationToken ct)
        {
            (_connectionString, _scratch, _admin, _ct) = (connectionString, scratch, admin, ct);
            Login = "agent_login_" + Suffix;
            Session = AlwaysOnXeSessions.OwnNameFor(LongQueryCompletionsCollector.DarlingProduct, Suffix, AlwaysOnXeSessionKind.AgentActivity);
            Store = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = "collect,config,public", ApplicationName = StoreSessionNames.ServicePrefix }.ConnectionString);
            Runner = new DarlingCollectorRunner(Store, new CollectorDeltaCalculator(), installId: () => Suffix);
        }

        public string Suffix { get; } = Guid.NewGuid().ToString("N")[..8];

        public string Login { get; }

        public string Session { get; }

        public NpgsqlDataSource Store { get; }

        public DarlingCollectorRunner Runner { get; }

        public static async Task<Live> StartAsync(CancellationToken ct)
        {
            var connectionString = AgentActivityLiveSqlTests.ConnectionString();
            var pg = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
            Assert.SkipWhen(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("DARLING_TEST_SQL")) || connectionString is null || string.IsNullOrEmpty(pg), "DARLING_TEST_SQL and DARLING_TEST_PG are both needed");
            var admin = new SqlConnection(AgentActivityLiveSqlTests.ConnectionString(admin: true));
            await admin.OpenAsync(ct);
            var live = new Live(connectionString!, await ScratchPostgres.CreateAsync(pg!, ct), admin, ct);
            await live.AdminAsync($"CREATE LOGIN [{live.Login}] WITH PASSWORD = N'{live._password}';");
            return live;
        }

        public async Task AdminAsync(string sql)
        {
            await using var command = new SqlCommand(sql, _admin);
            await command.ExecuteNonQueryAsync(CancellationToken.None);
        }

        public async Task StoreAsync(string sql)
        {
            await using var command = Store.CreateCommand(sql);
            await command.ExecuteNonQueryAsync(_ct);
        }

        public async Task<long> MarkAsync(int? serverId, string name, byte[]? sid = null) =>
            (await AgentIdentityStore.MarkAsync(Store, serverId, name, AgentIdentity.Login, sid, "test", null, 30, _ct)).IdentityId;

        /// <summary>A registration, with the instance name its runs reported or null when none has.</summary>
        public Task RegisterAsync(int serverId, string? instance, bool isReadOnlyIntent = false) => StoreAsync($@"
INSERT INTO config.config_monitored_servers (server_id, name, host, read_only_intent)
VALUES ({serverId}, 'agent-activity-{serverId}', 'agent-activity-{serverId}', {(isReadOnlyIntent ? "true" : "false")});" + (instance is null ? string.Empty : $@"
INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at)
VALUES ({serverId}, '{ServerEpoch.IdentityCarrierCollectors[0]}', '{ServerEpoch.IdentityStateKey}', '{ServerEpoch.Serialize(new(new DateTime(2030, 1, 1), instance))}', now() AT TIME ZONE 'UTC');"));

        public ServerRuntime ServerFor(int serverId)
        {
            var name = "agent-activity-" + serverId.ToString(CultureInfo.InvariantCulture);
            return new ServerRuntime
            {
                Config = new MonitoredServer { Name = name, Host = name }, ConnectionString = _connectionString,
                Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.SqlServer, SqlMajorVersion = 16 }, StorageName = name, ServerId = serverId,
            };
        }

        public async Task<string> RunAsync(int serverId) =>
            (await Runner.RunAsync(AgentActivityCollector.Instance, ServerFor(serverId), _ct)).Note ?? string.Empty;

        public async Task<AgentActivityReplicas> ReplicasAsync(int serverId) => AgentActivityReplicas.Parse(
            (await Runner.ReadCollectorStateAsync(serverId, AgentActivityCollector.Instance.Name, _ct)).GetValueOrDefault(AgentActivityCollector.ReplicasStateKey));

        /// <summary>A run that reaches another replica, or the SQL Server itself when it is null.</summary>
        public async Task RunOnAsync(int serverId, OtherReplica? replica)
        {
            Runner.TargetProviderOverrideForTests = replica is null ? null : _ => replica;
            await RunAsync(serverId);
        }

        /// <summary>A run that reaches another replica, with the row the service logs for it.</summary>
        public async Task RunAndLogAsync(int serverId, OtherReplica replica)
        {
            Runner.TargetProviderOverrideForTests = _ => replica;
            var run = await Runner.RunAsync(AgentActivityCollector.Instance, ServerFor(serverId), _ct);
            Assert.True(await DarlingObservability.LogCollectionAsync(
                Store, ServerFor(serverId), AgentActivityCollector.Instance.Name, "SUCCESS", run.Rows, run.SqlMs, run.StorageMs, run.Note,
                null, null, null, null, null, null, _ct));
        }

        /// <summary>A statement on the SQL Server itself, and runs until it is stored. The session buffers an event for up to its dispatch latency.</summary>
        public async Task StoreBatchOnFirstAsync(int serverId, string marker)
        {
            await AgentBatchAsync(Login, marker);
            await TestWait.UntilAsync(
                async () =>
                {
                    await RunOnAsync(serverId, null);
                    return await StoredAsync(marker) > 0;
                },
                $"the statement {marker} is stored", TimeSpan.FromSeconds(60), _ct);
        }

        public async Task AgentBatchAsync(string login, string marker)
        {
            var builder = new SqlConnectionStringBuilder(_connectionString) { IntegratedSecurity = false, UserID = login, Password = _password, Pooling = false };
            await using var agent = new SqlConnection(builder.ConnectionString);
            await agent.OpenAsync(_ct);
            await using var command = new SqlCommand($"SELECT marker = N'{marker}_{Suffix}';", agent);
            await command.ExecuteNonQueryAsync(_ct);
        }

        public async Task<byte[]> SidAsync()
        {
            await using var command = new SqlCommand($"SELECT SUSER_SID(N'{Login}');", _admin);
            return (byte[])(await command.ExecuteScalarAsync(_ct))!;
        }

        /// <summary>A capture of the permission snapshots that found the marked sid under a name, or did not find it when the name is null.</summary>
        public Task CaptureAsync(int serverId, long identityId, byte[] sid, string? name, int day) => StoreAsync($@"
INSERT INTO collect.agent_permission_snapshots
    (collection_id, collection_time, server_id, server_name, identity_id, principal_name, identity_kind, grant_set_hash, row_type, database_name,
     permission_name, permission_state, class_desc, schema_name, object_name, column_name, major_id, minor_id)
SELECT {day}, make_date(2030, 1, {day}), {serverId}, 's', {identityId}, '{Login}', 'login', 'h', r.row_type, '', '', '', '', '', r.object_name, '', 0, 0
FROM (VALUES {(name is null ? $"('{AgentGrant.Absent}', '')" : $"('{AgentGrant.Principal}', '0x{Convert.ToHexString(sid)}'), ('{AgentGrant.LoginName}', '{name}')")}) AS r(row_type, object_name)");

        public async Task<bool> SessionExistsAsync()
        {
            await using var command = new SqlCommand($"SELECT COUNT_BIG(*) FROM sys.server_event_sessions AS ses WHERE ses.name = N'{Session}';", _admin);
            return (long)(await command.ExecuteScalarAsync(_ct))! == 1;
        }

        /// <summary>True when the session has written the marker's event to a file. It buffers an event for up to its dispatch latency.</summary>
        public async Task<bool> IsInSessionFilesAsync(string marker)
        {
            await using var command = new SqlCommand($@"
SELECT
    COUNT_BIG(*)
FROM sys.fn_xe_file_target_read_file(N'{Session}*.xel', NULL, NULL, NULL) AS fx
WHERE fx.event_data LIKE N'%{marker}[_]{Suffix}%';", _admin);
            return (long)(await command.ExecuteScalarAsync(_ct))! > 0;
        }

        public async Task<DateTime> UtcNowAsync()
        {
            await using var command = new SqlCommand("SELECT SYSUTCDATETIME();", _admin);
            return (DateTime)(await command.ExecuteScalarAsync(_ct))!;
        }

        public async Task<string> InstanceAsync()
        {
            await using var command = new SqlCommand("SELECT @@SERVERNAME;", _admin);
            return (string)(await command.ExecuteScalarAsync(_ct))!;
        }

        /// <summary>The catalog id of the running session, which a replaced session does not keep, and the logins it captures.</summary>
        public async Task<(int Id, IReadOnlyList<string> Logins)> SessionAsync()
        {
            await using var command = new SqlCommand($@"
SELECT
    ses.event_session_id,
    sese.predicate
FROM sys.dm_xe_sessions AS dxs
JOIN sys.server_event_sessions AS ses
  ON ses.name = dxs.name
JOIN sys.server_event_session_events AS sese
  ON sese.event_session_id = ses.event_session_id
WHERE dxs.name = N'{Session}'
AND   sese.name = N'{AgentActivityXeSession.BatchEvent}';", _admin);
            await using var reader = await command.ExecuteReaderAsync(_ct);
            Assert.True(await reader.ReadAsync(_ct), "The session does not run.");
            return (reader.GetInt32(0), AgentActivityXeSession.LoginNamesIn(reader.GetString(1)));
        }

        /// <summary>The agent activity writes that wait for a table lock, and the collector's store connections that ran nothing for a second.</summary>
        public async Task<(long Blocked, long Idle)> WritersAsync()
        {
            await using var command = Store.CreateCommand(@"
SELECT count(*) FILTER (WHERE a.wait_event_type = 'Lock'),
       count(*) FILTER (WHERE a.state = 'idle' AND a.state_change < clock_timestamp() - interval '1 second')
FROM pg_stat_activity AS a
WHERE a.datname = current_database()
AND   a.application_name = $1");
            command.Parameters.AddWithValue(StoreSessionNames.ForCollector(AgentActivityCollector.Instance.Name));
            await using var reader = await command.ExecuteReaderAsync(_ct);
            await reader.ReadAsync(_ct);
            return (reader.GetInt64(0), reader.GetInt64(1));
        }

        public async Task<long> StoredAsync(string marker, string filter = "true")
        {
            await using var command = Store.CreateCommand($"SELECT count(*) FROM collect.agent_activity WHERE statement_text LIKE '%{marker}\\_{Suffix}%' AND {filter}");
            return (long)(await command.ExecuteScalarAsync(_ct))!;
        }

        public async ValueTask DisposeAsync()
        {
            await AdminAsync(AgentActivityXeSession.BuildDropIfExistsSql(Session));
            await AdminAsync($"IF SUSER_ID(N'{Login}') IS NOT NULL DROP LOGIN [{Login}]; IF SUSER_ID(N'{Login}_new') IS NOT NULL DROP LOGIN [{Login}_new];");
            if (int.Parse(_admin.ServerVersion.Split('.')[0], CultureInfo.InvariantCulture) >= 15)
            {
                await AdminAsync($@"
DECLARE @files nvarchar(520) = CONVERT(nvarchar(260), SERVERPROPERTY('ErrorLogFileName'));
SET @files = LEFT(@files, LEN(@files) - LEN(N'ERRORLOG')) + N'{Session}*.xel';
EXECUTE sys.xp_delete_files @files;");
            }

            await _admin.DisposeAsync();
            await Store.DisposeAsync();
            await _scratch.DisposeAsync();
        }
    }
}
