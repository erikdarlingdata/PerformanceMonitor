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
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>#7643: what the pass does for each database, from the stored cursor, the server's state and the events read.</summary>
[Trait("Stage", "Guard")]
public class SchemaWorkPlannerTests
{
    private const int ServerId = 7;
    private static readonly DateTime Session1 = new(2026, 11, 1, 8, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime Pass = new(2026, 11, 1, 9, 0, 0, DateTimeKind.Utc);
    private static readonly Guid Fork = Guid.Parse("11111111-1111-1111-1111-111111111111");
    private static readonly Guid Group = Guid.Parse("22222222-2222-2222-2222-222222222222");
    private static readonly string[] SalesAndOps = ["SalesDb", "OpsDb"];

    private const int UserTable = 8277;
    private const int View = 8278;
    private const int Trigger = 21076;
    private const int Index = 22601;
    private const int SchemaObject = 17235;

    private static SchemaCaptureStateRow Db(string name, Func<SchemaCaptureStateRow, SchemaCaptureStateRow>? change = null)
    {
        var row = new SchemaCaptureStateRow
        {
            ServerId = ServerId, DatabaseName = name, RecoveryForkGuid = Fork, HistoryServerId = ServerId,
            WasPrimary = false, BaselineAt = Pass.AddDays(-1), LastSeenInScopeAt = Pass,
        };
        return change is null ? row : change(row);
    }

    private static SchemaCaptureStateRow Server()
    {
        var row = new SchemaCaptureStateRow
        {
            ServerId = ServerId, DatabaseName = string.Empty, SessionCreateTime = Session1, LastEventSequence = 10,
            LastEventTime = Pass.AddMinutes(-5), TotalEventsProcessed = 10, LastSeenInScopeAt = Pass,
        };
        return row;
    }

    private static SchemaDatabaseProbe Probe(string name) =>
        new(name, 5, "ONLINE", false, false, null, true, Fork, null, null, null);

    private static SchemaEvent Event(
        long sequence, string database, string name = "object_altered", int type = UserTable, int? objectId = 100,
        int? relatedId = null, string objectName = "Orders", DateTime? time = null) =>
        new(name, sequence, time ?? Pass, database, objectId, type, null, objectName, "login1", "app1", "host1", relatedId);

    private static SchemaEventBatch Batch(long total, params SchemaEvent[] events) =>
        new(Session1, total, false, events);

    private static readonly SchemaSessionState Running = new(true, Session1, null, false);

    private static IReadOnlyList<SchemaDatabasePlan> Plan(
        IReadOnlyList<SchemaDatabaseProbe> probes, IReadOnlyDictionary<string, SchemaCaptureStateRow> states,
        SchemaEventBatch? batch, SchemaCaptureStateRow? server = null, bool runNow = false,
        SchemaSessionState? session = null, IReadOnlyCollection<string>? inScope = null, int fullReadDays = 0) =>
        SchemaWorkPlanner.Plan(
            ServerId, server ?? Server(), states, session ?? Running, batch, probes, inScope ?? SalesAndOps, runNow, fullReadDays, Pass);

    private static Dictionary<string, SchemaCaptureStateRow> States(params SchemaCaptureStateRow[] rows) =>
        rows.ToDictionary(r => r.DatabaseName, StringComparer.Ordinal);

    private static SchemaDatabasePlan For(IReadOnlyList<SchemaDatabasePlan> plans, string database) =>
        plans.Single(p => p.DatabaseName == database);

    [Fact]
    public void Planner_NoState_Baselines()
    {
        var plans = Plan([Probe("SalesDb")], States(), Batch(10), server: null);

        var plan = For(plans, "SalesDb");
        Assert.Equal(SchemaDatabaseWork.Baseline, plan.Work);
        Assert.Equal(new SchemaHistoryKey(ServerId, null, null), plan.Key);
    }

    [Fact]
    public void Planner_RunNow_ReconcilesWithReasonRunNow()
    {
        var plan = For(Plan([Probe("SalesDb")], States(Db("SalesDb")), Batch(10), runNow: true), "SalesDb");

        Assert.Equal(SchemaDatabaseWork.Reconcile, plan.Work);
        Assert.Equal("run_now", plan.Reason);
    }

    [Theory]
    [InlineData("secondary")]
    [InlineData("standby")]
    [InlineData("readonly")]
    [InlineData("restoring")]
    [InlineData("snapshot")]
    [InlineData("noaccess")]
    public void Planner_SecondaryDatabase_IsSkippedWithReason(string kind)
    {
        var probe = kind switch
        {
            "secondary" => Probe("SalesDb") with { AgGroupId = Group, AgName = "Ag1", IsPrimaryReplica = false },
            "standby" => Probe("SalesDb") with { IsInStandby = true },
            "readonly" => Probe("SalesDb") with { IsReadOnly = true },
            "restoring" => Probe("SalesDb") with { StateDesc = "RESTORING" },
            "snapshot" => Probe("SalesDb") with { SourceDatabaseId = 9 },
            _ => Probe("SalesDb") with { HasAccess = false },
        };

        var plan = For(Plan([probe], States(Db("SalesDb")), Batch(10), runNow: true), "SalesDb");

        Assert.Equal(SchemaDatabaseWork.Skip, plan.Work);
        Assert.False(string.IsNullOrEmpty(plan.Reason));
        Assert.Empty(plan.ObjectIds);
    }

    [Fact]
    public void Planner_SessionCreateTimeChanged_ReconcilesEveryInScopeDatabase()
    {
        var restarted = new SchemaEventBatch(Session1.AddHours(1), 0, false, []);
        var session = new SchemaSessionState(true, Session1.AddHours(1), null, false);

        var plans = Plan(
            [Probe("SalesDb"), Probe("OpsDb"), Probe("OtherDb")],
            States(Db("SalesDb"), Db("OpsDb"), Db("OtherDb")), restarted, session: session);

        Assert.All(plans, p => Assert.Equal("session_restarted", p.Reason));
        Assert.Equal(["OpsDb", "SalesDb"], plans.Select(p => p.DatabaseName).Order(StringComparer.Ordinal));
    }

    [Fact]
    public void Planner_SessionStartedAfterRunningWithout_ReconcilesEveryInScopeDatabase()
    {
        /* The stored server row holds no create time: the baseline ran with the session down. */
        var server = Server() with { SessionCreateTime = null, LastEventSequence = null, LastEventTime = null, TotalEventsProcessed = null };

        var plans = Plan(
            [Probe("SalesDb"), Probe("OpsDb")], States(Db("SalesDb"), Db("OpsDb")), Batch(0), server: server);

        Assert.All(plans, p => Assert.Equal("session_started", p.Reason));
        Assert.All(plans, p => Assert.Equal(SchemaDatabaseWork.Reconcile, p.Work));
        Assert.Equal(2, plans.Count);
    }

    [Fact]
    public void Planner_SessionCreateTimeReportedMinutesEarlier_IsNotARestart()
    {
        /* A server whose tick clock outruns the wall clock reports a create time that moves earlier with every read of one session. A
           restart starts a session later than the one it replaces, so an earlier create time is never one. */
        var session = new SchemaSessionState(true, Session1.AddMinutes(-3), null, false);

        var plan = For(Plan([Probe("SalesDb")], States(Db("SalesDb")), Batch(10), session: session), "SalesDb");

        Assert.Equal(SchemaDatabaseWork.Skip, plan.Work);
        Assert.Null(plan.Reason);
    }

    [Fact]
    public void Planner_SessionCreateTimeJitterOfAFewMilliseconds_IsNotARestart()
    {
        var session = new SchemaSessionState(true, Session1.AddMilliseconds(3), null, false);

        var plan = For(Plan([Probe("SalesDb")], States(Db("SalesDb")), Batch(10), session: session), "SalesDb");

        Assert.Equal(SchemaDatabaseWork.Skip, plan.Work);
        Assert.Null(plan.Reason);
    }

    [Fact]
    public void Planner_SessionNotRunning_Skips()
    {
        var plan = For(
            Plan([Probe("SalesDb")], States(Db("SalesDb")), null, session: new SchemaSessionState(false, null, null, false)),
            "SalesDb");

        Assert.Equal(SchemaDatabaseWork.Skip, plan.Work);
        Assert.Contains("change tracking", plan.Reason, StringComparison.Ordinal);
    }

    [Fact]
    public void Planner_SequenceGapWithSameSession_ReconcilesEveryInScopeDatabase()
    {
        var plans = Plan(
            [Probe("SalesDb"), Probe("OpsDb")], States(Db("SalesDb"), Db("OpsDb")),
            Batch(11, Event(12, "SalesDb")));

        Assert.All(plans, p => Assert.Equal("events_lost", p.Reason));
        Assert.Equal(2, plans.Count);
    }

    [Fact]
    public void Planner_TotalEventsProcessedAheadOfWhatWasRead_Reconciles()
    {
        var plan = For(
            Plan([Probe("SalesDb")], States(Db("SalesDb")), Batch(15, Event(11, "SalesDb"), Event(12, "SalesDb"))),
            "SalesDb");

        Assert.Equal("events_lost", plan.Reason);
    }

    [Fact]
    public void Planner_TruncatedXml_Reconciles()
    {
        var batch = new SchemaEventBatch(Session1, 11, true, [Event(11, "SalesDb")]);

        Assert.Equal("events_lost", For(Plan([Probe("SalesDb")], States(Db("SalesDb")), batch), "SalesDb").Reason);
    }

    [Fact]
    public void Planner_NoStoredEventPosition_IsNotAGap()
    {
        var server = Server() with { LastEventSequence = null, LastEventTime = null, TotalEventsProcessed = null };
        var plan = For(Plan([Probe("SalesDb")], States(Db("SalesDb")), Batch(40, Event(30, "SalesDb")), server: server), "SalesDb");

        Assert.Equal(SchemaDatabaseWork.Targeted, plan.Work);
    }

    /// <summary>A server row with no session position and no pass stamp is the mark a pass leaves when it finds the session running: that pass
    /// wrote database rows and failed before it stored the position, so what changed meanwhile was recorded by nothing.</summary>
    [Fact]
    public void Planner_OnlyTheSessionMark_ReadsTheDatabaseInFull()
    {
        var plan = For(
            Plan([Probe("SalesDb")], States(Db("SalesDb")), Batch(40, Event(30, "SalesDb")), server: new SchemaCaptureStateRow { ServerId = ServerId }),
            "SalesDb");

        Assert.Equal(SchemaDatabaseWork.Reconcile, plan.Work);
        Assert.Equal("session_started", plan.Reason);
    }

    [Fact]
    public void Planner_EventsAlreadySeen_AreIgnoredAndRaiseNoGap()
    {
        var seen = Pass.AddMinutes(-5);
        var batch = Batch(11, Event(9, "SalesDb", objectId: 90, time: seen), Event(10, "SalesDb", objectId: 91, time: seen), Event(11, "SalesDb", objectId: 92));

        var plan = For(Plan([Probe("SalesDb")], States(Db("SalesDb")), batch), "SalesDb");

        Assert.Equal(SchemaDatabaseWork.Targeted, plan.Work);
        Assert.Equal([92], plan.ObjectIds.ToArray());
        Assert.Equal([11L], plan.Attribution.Select(e => e.Sequence).ToArray());
    }

    [Fact]
    public void Planner_OnlyEventsAlreadySeen_Skips()
    {
        var plan = For(Plan([Probe("SalesDb")], States(Db("SalesDb")), Batch(10, Event(10, "SalesDb", time: Pass.AddMinutes(-5)))), "SalesDb");

        Assert.Equal(SchemaDatabaseWork.Skip, plan.Work);
        Assert.Null(plan.Reason);
    }

    [Fact]
    public void Planner_ForkGuidChanged_ReconcilesThatDatabaseOnly()
    {
        var plans = Plan(
            [Probe("SalesDb") with { RecoveryForkGuid = Guid.NewGuid() }, Probe("OpsDb")],
            States(Db("SalesDb"), Db("OpsDb")), Batch(10));

        Assert.Equal("restored", For(plans, "SalesDb").Reason);
        Assert.Equal(SchemaDatabaseWork.Skip, For(plans, "OpsDb").Work);
    }

    [Fact]
    public void Planner_BecamePrimary_Reconciles()
    {
        var primary = Probe("SalesDb") with { AgGroupId = Group, AgName = "Ag1", IsPrimaryReplica = true };

        var plan = For(
            Plan([primary], States(Db("SalesDb", r => r with { WasPrimary = false, HistoryServerId = null, HistoryAgGroupId = Group })), Batch(10)),
            "SalesDb");

        Assert.Equal("became_primary", plan.Reason);
        Assert.Equal(new SchemaHistoryKey(null, Group, "Ag1"), plan.Key);
    }

    [Fact]
    public void Planner_StillPrimary_DoesNotReconcile()
    {
        var primary = Probe("SalesDb") with { AgGroupId = Group, AgName = "Ag1", IsPrimaryReplica = true };

        var plan = For(
            Plan([primary], States(Db("SalesDb", r => r with { WasPrimary = true, HistoryServerId = null, HistoryAgGroupId = Group })), Batch(10)),
            "SalesDb");

        Assert.Equal(SchemaDatabaseWork.Skip, plan.Work);
    }

    [Fact]
    public void Planner_DatabaseReturnsToScope_ReconcilesIt()
    {
        var states = States(Db("SalesDb", r => r with { LastSeenInScopeAt = Pass.AddMinutes(-15) }), Db("OpsDb"));

        var plans = Plan([Probe("SalesDb"), Probe("OpsDb")], states, Batch(10));

        Assert.Equal("returned_to_scope", For(plans, "SalesDb").Reason);
        Assert.Equal(SchemaDatabaseWork.Skip, For(plans, "OpsDb").Work);
    }

    [Fact]
    public void Planner_SchemaTransfer_Reconciles()
    {
        var plan = For(
            Plan([Probe("SalesDb")], States(Db("SalesDb")), Batch(11, Event(11, "SalesDb", type: SchemaObject, objectId: 3))),
            "SalesDb");

        Assert.Equal("schema_transfer", plan.Reason);
    }

    [Fact]
    public void Planner_TableAndIndexEvents_TargetTheTable()
    {
        var batch = Batch(
            14,
            Event(11, "SalesDb", "object_created", UserTable, 100),
            Event(12, "SalesDb", "object_altered", Index, 200),
            Event(13, "SalesDb", "object_deleted", View, 300),
            Event(14, "SalesDb", "object_created", Trigger, 400, relatedId: 500));

        var plan = For(Plan([Probe("SalesDb")], States(Db("SalesDb")), batch), "SalesDb");

        Assert.Equal(SchemaDatabaseWork.Targeted, plan.Work);
        Assert.Equal([100, 200, 300, 500], plan.ObjectIds.Order().ToArray());
        Assert.Equal(4, plan.Attribution.Count);
    }

    [Fact]
    public void Planner_TriggerEventWithoutParentTable_ReconcilesItsDatabase()
    {
        var plan = For(
            Plan([Probe("SalesDb")], States(Db("SalesDb")), Batch(11, Event(11, "SalesDb", "object_deleted", Trigger, 400))),
            "SalesDb");

        Assert.Equal(SchemaDatabaseWork.Reconcile, plan.Work);
        Assert.Equal("trigger_changed", plan.Reason);
    }

    [Fact]
    public void Planner_RenameEvent_ReconcilesItsDatabase()
    {
        var rename = Event(11, "SalesDb", "module_end", type: 0, objectId: 77);

        var plans = Plan([Probe("SalesDb"), Probe("OpsDb")], States(Db("SalesDb"), Db("OpsDb")), Batch(11, rename));

        Assert.Equal("renamed", For(plans, "SalesDb").Reason);
        Assert.Equal(SchemaDatabaseWork.Skip, For(plans, "OpsDb").Work);
    }

    [Fact]
    public void Planner_OutOfScopeDatabaseEvents_AreIgnored()
    {
        var batch = Batch(12, Event(11, "OtherDb"), Event(12, "OtherDb", "module_end", 0, 77));

        var plans = Plan([Probe("SalesDb"), Probe("OtherDb")], States(Db("SalesDb"), Db("OtherDb")), batch);

        Assert.Equal(["SalesDb"], plans.Select(p => p.DatabaseName).ToArray());
        Assert.Equal(SchemaDatabaseWork.Skip, plans[0].Work);
    }

    [Fact]
    public void Planner_OutOfScopeEvents_StillCountForSequenceContinuity()
    {
        var batch = Batch(12, Event(11, "OtherDb"), Event(12, "SalesDb"));

        var plan = For(Plan([Probe("SalesDb"), Probe("OtherDb")], States(Db("SalesDb")), batch), "SalesDb");

        Assert.Equal(SchemaDatabaseWork.Targeted, plan.Work);
    }

    [Fact]
    public void Planner_NoEvents_Skips()
    {
        var plan = For(Plan([Probe("SalesDb")], States(Db("SalesDb")), Batch(10)), "SalesDb");

        Assert.Equal(SchemaDatabaseWork.Skip, plan.Work);
        Assert.Null(plan.Reason);
    }

    [Theory]
    [InlineData("sp_refreshview")]
    [InlineData("sp_refreshsqlmodule")]
    public void Planner_ViewRefreshEvent_ReconcilesItsDatabase(string procedure)
    {
        var refresh = Event(11, "SalesDb", "module_end", type: 0, objectId: -77, objectName: procedure);

        var plans = Plan([Probe("SalesDb"), Probe("OpsDb")], States(Db("SalesDb"), Db("OpsDb")), Batch(11, refresh));

        Assert.Equal(SchemaDatabaseWork.Reconcile, For(plans, "SalesDb").Work);
        Assert.Equal("module_refreshed", For(plans, "SalesDb").Reason);
        Assert.Equal(SchemaDatabaseWork.Skip, For(plans, "OpsDb").Work);
    }

    [Fact]
    public void Planner_RenameAndRefreshInOneBatch_ReasonIsRenamed()
    {
        var batch = Batch(
            12,
            Event(11, "SalesDb", "module_end", type: 0, objectId: -77, objectName: "sp_refreshview"),
            Event(12, "SalesDb", "module_end", type: 0, objectId: -78, objectName: "sp_rename"));

        Assert.Equal("renamed", For(Plan([Probe("SalesDb")], States(Db("SalesDb")), batch), "SalesDb").Reason);
    }

    [Fact]
    public void Planner_EarlierCreateTimeWithAReusedSequence_IsARestart()
    {
        /* The create time reads earlier (a drifting tick clock) but the session was restarted: its sequence starts again, so an event
           numbered at or below the stored one is newer than the stored event. Nothing of the new session is dropped as already seen. */
        var session = new SchemaSessionState(true, Session1.AddMinutes(-3), null, false);
        var batch = new SchemaEventBatch(Session1.AddMinutes(-3), 12, false, [Event(5, "SalesDb", objectId: 55, time: Pass.AddMinutes(-1))]);

        var plan = For(Plan([Probe("SalesDb")], States(Db("SalesDb")), batch, session: session), "SalesDb");

        Assert.Equal("session_restarted", plan.Reason);
        Assert.Equal([5L], plan.Attribution.Select(e => e.Sequence).ToArray());
    }

    [Fact]
    public void Planner_EarlierCreateTimeWithALowerTotal_IsARestart()
    {
        var session = new SchemaSessionState(true, Session1.AddMinutes(-3), null, false);
        var batch = new SchemaEventBatch(Session1.AddMinutes(-3), 3, false, []);

        var plan = For(Plan([Probe("SalesDb")], States(Db("SalesDb")), batch, session: session), "SalesDb");

        Assert.Equal("session_restarted", plan.Reason);
    }

    [Fact]
    public void Planner_SequenceAtOrBelowTheStoredOneWithTheStoredTime_IsTheSameSession()
    {
        /* The read starts a second before the stored event, so the stored event itself comes back: it is not a restart. */
        var batch = Batch(11, Event(10, "SalesDb", time: Pass.AddMinutes(-5)), Event(11, "SalesDb", objectId: 101));

        var plan = For(Plan([Probe("SalesDb")], States(Db("SalesDb")), batch), "SalesDb");

        Assert.Equal(SchemaDatabaseWork.Targeted, plan.Work);
        Assert.Equal([101], plan.ObjectIds.ToArray());
    }

    [Fact]
    public void Planner_NoServerRowButDatabaseRows_ReconcilesWithSessionStarted()
    {
        /* A first pass that wrote database rows and then failed before it stored the server row: the session position is unknown. */
        var plans = SchemaWorkPlanner.Plan(
            ServerId, null, States(Db("SalesDb"), Db("OpsDb")), Running, Batch(4, Event(4, "SalesDb")), [Probe("SalesDb"), Probe("OpsDb")], SalesAndOps, false);

        Assert.All(plans, p => Assert.Equal("session_started", p.Reason));
        Assert.All(plans, p => Assert.Equal(SchemaDatabaseWork.Reconcile, p.Work));
    }

    [Fact]
    public void Planner_DroppedEventCountRose_ReconcilesWithEventsLost()
    {
        var server = Server() with { DroppedEventCount = 0 };
        var batch = new SchemaEventBatch(Session1, 11, false, [Event(11, "SalesDb")], DroppedEventCount: 2);

        var plans = Plan([Probe("SalesDb"), Probe("OpsDb")], States(Db("SalesDb"), Db("OpsDb")), batch, server: server);

        Assert.All(plans, p => Assert.Equal("events_lost", p.Reason));
    }

    [Fact]
    public void Planner_HoleBetweenFreshSequences_ReconcilesWithEventsLost()
    {
        /* 11 and 13: the first follows the stored 10 and the total moved by two, so only the step between them shows the lost 12. */
        var plan = For(Plan([Probe("SalesDb")], States(Db("SalesDb")), Batch(12, Event(11, "SalesDb"), Event(13, "SalesDb"))), "SalesDb");

        Assert.Equal("events_lost", plan.Reason);
    }

    [Fact]
    public void Planner_DatabaseJoinedAnAvailabilityGroup_BaselinesUnderTheGroupKey()
    {
        var primary = Probe("SalesDb") with { AgGroupId = Group, AgName = "Ag1", IsPrimaryReplica = true };

        var plan = For(Plan([primary], States(Db("SalesDb")), Batch(10)), "SalesDb");

        Assert.Equal(SchemaDatabaseWork.Baseline, plan.Work);
        Assert.Equal("history_key_changed", plan.Reason);
        Assert.Equal(new SchemaHistoryKey(null, Group, "Ag1"), plan.Key);
    }

    /// <summary>#13907: without a cluster the group's id is only a hash of its name, so the database's own id in the group keeps two unrelated
    /// groups apart. The values are of a real group.</summary>
    [Fact]
    public void Planner_GroupWhoseIdIsOnlyItsName_KeysTheHistoryByTheDatabase()
    {
        var hash = Guid.Parse("E4C24E50-B99A-4E5B-2E43-5AE8604A0E56");
        var inTheGroup = Guid.Parse("A530FAAB-BF9B-42CB-B49F-F90408D0B000");
        var probe = Probe("SalesDb") with { AgGroupId = hash, AgName = "AGX", IsPrimaryReplica = true, AgDatabaseId = inTheGroup };

        SchemaHistoryKey KeyOf(SchemaDatabaseProbe p) => For(Plan([p], States(), Batch(10)), "SalesDb").Key;

        Assert.Equal(new SchemaHistoryKey(null, inTheGroup, "AGX"), KeyOf(probe));
        Assert.Equal(new SchemaHistoryKey(null, hash, "AGX"), KeyOf(probe with { AgDatabaseId = null }));
        Assert.Equal(new SchemaHistoryKey(null, Group, "AGX"), KeyOf(probe with { AgGroupId = Group }));
    }

    [Fact]
    public void Planner_DatabaseLeftItsAvailabilityGroup_BaselinesUnderTheServerKey()
    {
        var state = Db("SalesDb", r => r with { HistoryServerId = null, HistoryAgGroupId = Group, WasPrimary = true });

        var plan = For(Plan([Probe("SalesDb")], States(state), Batch(10)), "SalesDb");

        Assert.Equal(SchemaDatabaseWork.Baseline, plan.Work);
        Assert.Equal("history_key_changed", plan.Reason);
        Assert.Equal(new SchemaHistoryKey(ServerId, null, null), plan.Key);
    }

    /* Precedence: each test below fails if the two rules it names swap places. */

    [Fact]
    public void Guard_NotWritableOutranksHistoryKeyChanged()
    {
        var secondary = Probe("SalesDb") with { AgGroupId = Group, AgName = "Ag1", IsPrimaryReplica = false };

        var plan = For(Plan([secondary], States(Db("SalesDb")), Batch(10)), "SalesDb");

        Assert.Equal(SchemaDatabaseWork.Skip, plan.Work);
        Assert.Equal("The database is a secondary replica.", plan.Reason);
    }

    [Fact]
    public void Guard_HistoryKeyChangedOutranksRunNow()
    {
        var primary = Probe("SalesDb") with { AgGroupId = Group, AgName = "Ag1", IsPrimaryReplica = true };

        var plan = For(Plan([primary], States(Db("SalesDb")), Batch(10), runNow: true), "SalesDb");

        Assert.Equal(SchemaDatabaseWork.Baseline, plan.Work);
        Assert.Equal("history_key_changed", plan.Reason);
    }

    [Fact]
    public void Guard_HistoryKeyChangedOutranksTheSessionBeingDown()
    {
        var state = Db("SalesDb", r => r with { HistoryServerId = null, HistoryAgGroupId = Group });

        var plan = For(Plan([Probe("SalesDb")], States(state), null, session: new SchemaSessionState(false, null, null, false)), "SalesDb");

        Assert.Equal("history_key_changed", plan.Reason);
    }

    [Fact]
    public void Guard_RestoredOutranksTheSessionBeingDown()
    {
        var plan = For(
            Plan([Probe("SalesDb") with { RecoveryForkGuid = Guid.NewGuid() }], States(Db("SalesDb")), null, session: new SchemaSessionState(false, null, null, false)),
            "SalesDb");

        Assert.Equal(SchemaDatabaseWork.Reconcile, plan.Work);
        Assert.Equal("restored", plan.Reason);
    }

    [Fact]
    public void Guard_ReturnedToScopeOutranksTheSessionBeingDown()
    {
        var plan = For(
            Plan([Probe("SalesDb")], States(Db("SalesDb", r => r with { LastSeenInScopeAt = Pass.AddMinutes(-15) })), null, session: new SchemaSessionState(false, null, null, false)),
            "SalesDb");

        Assert.Equal(SchemaDatabaseWork.Reconcile, plan.Work);
        Assert.Equal("returned_to_scope", plan.Reason);
    }

    [Fact]
    public void Guard_SessionStartedOutranksReturnedToScope()
    {
        var server = Server() with { SessionCreateTime = null, LastEventSequence = null, LastEventTime = null, TotalEventsProcessed = null };

        var plan = For(
            Plan([Probe("SalesDb")], States(Db("SalesDb", r => r with { LastSeenInScopeAt = Pass.AddMinutes(-15) })), Batch(0), server: server),
            "SalesDb");

        Assert.Equal("session_started", plan.Reason);
    }

    [Fact]
    public void Guard_SessionRestartedOutranksEventsLost()
    {
        var session = new SchemaSessionState(true, Session1.AddHours(1), null, false);
        var batch = new SchemaEventBatch(Session1.AddHours(1), 40, false, [Event(30, "SalesDb")]);

        var plan = For(Plan([Probe("SalesDb")], States(Db("SalesDb")), batch, session: session), "SalesDb");

        Assert.Equal("session_restarted", plan.Reason);
    }

    [Fact]
    public void Guard_EventsLostOutranksRestored()
    {
        var plan = For(
            Plan([Probe("SalesDb") with { RecoveryForkGuid = Guid.NewGuid() }], States(Db("SalesDb")), Batch(11, Event(12, "SalesDb"))),
            "SalesDb");

        Assert.Equal("events_lost", plan.Reason);
    }

    [Fact]
    public void Guard_ReturnedToScopeOutranksARenameEvent()
    {
        var plan = For(
            Plan(
                [Probe("SalesDb")], States(Db("SalesDb", r => r with { LastSeenInScopeAt = Pass.AddMinutes(-15) })),
                Batch(11, Event(11, "SalesDb", "module_end", type: 0, objectId: -78, objectName: "sp_rename"))),
            "SalesDb");

        Assert.Equal("returned_to_scope", plan.Reason);
    }

    /* #11788: the optional periodic full read. The state times below are set against Pass, the planner's clock. */
    private static SchemaCaptureStateRow Read(DateTime? baseline, DateTime? reconcile, DateTime? complete) =>
        Db("SalesDb", r => r with { BaselineAt = baseline, LastReconcileAt = reconcile, LastCompleteReadAt = complete });

    private static readonly SchemaSessionState NotRunning = new(false, null, null, false);

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void Periodic_SettingOffByDefault_NeverPlansAPeriodicRead(int days)
    {
        var old = Read(Pass.AddDays(-400), null, null);

        var plan = For(Plan([Probe("SalesDb")], States(old), Batch(10), fullReadDays: days), "SalesDb");

        Assert.Equal(SchemaDatabaseWork.Skip, plan.Work);
        Assert.NotEqual("periodic", plan.Reason);
    }

    /* Each of the three times, as the latest one, sets the due date; the other two are older and would make it due earlier. */
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    public void Periodic_DueAtNDaysFromTheLatestOfTheThreeTimes_AndNotBefore(int latest)
    {
        DateTime?[] Times(DateTime when) =>
            [latest == 0 ? when : Pass.AddDays(-30), latest == 1 ? when : Pass.AddDays(-20), latest == 2 ? when : Pass.AddDays(-10)];

        SchemaDatabasePlan PlanAt(DateTime when)
        {
            var t = Times(when);
            return For(Plan([Probe("SalesDb")], States(Read(t[0], t[1], t[2])), Batch(10), fullReadDays: 7), "SalesDb");
        }

        var notYet = PlanAt(Pass.AddDays(-7).AddSeconds(1));
        Assert.Equal(SchemaDatabaseWork.Skip, notYet.Work);

        var due = PlanAt(Pass.AddDays(-7));
        Assert.Equal(SchemaDatabaseWork.Reconcile, due.Work);
        Assert.Equal("periodic", due.Reason);
        Assert.Empty(due.ObjectIds);
    }

    [Fact]
    public void Periodic_DatabaseOverTheCap_IsNotReadOnEveryPass()
    {
        /* Over the object cap the read never completes, so last_complete_read_at stays null. The periodic read that ran an hour ago
           moved last_reconcile_at, and that alone must hold the next one off. */
        var overCap = Read(Pass.AddDays(-30), Pass.AddHours(-1), null);

        var plan = For(Plan([Probe("SalesDb")], States(overCap), Batch(10), fullReadDays: 7), "SalesDb");

        Assert.Equal(SchemaDatabaseWork.Skip, plan.Work);
    }

    [Fact]
    public void Periodic_SessionNotRunning_StillReadsADueDatabase()
    {
        var due = Read(Pass.AddDays(-8), null, null);
        var fresh = Read(Pass.AddDays(-1), null, null);

        var plans = Plan([Probe("SalesDb"), Probe("OpsDb")], States(due, fresh with { DatabaseName = "OpsDb" }), null, session: NotRunning, fullReadDays: 7);

        Assert.Equal("periodic", For(plans, "SalesDb").Reason);
        Assert.Equal(SchemaDatabaseWork.Reconcile, For(plans, "SalesDb").Work);
        Assert.Equal(SchemaDatabaseWork.Skip, For(plans, "OpsDb").Work);
        Assert.StartsWith(SchemaWorkPlanner.NoChangeTrackingPrefix, For(plans, "OpsDb").Reason);
    }

    [Fact]
    public void Guard_ReturnedToScopeOutranksPeriodic()
    {
        var due = Read(Pass.AddDays(-8), null, null) with { LastSeenInScopeAt = Pass.AddMinutes(-15) };

        var plan = For(Plan([Probe("SalesDb")], States(due), Batch(10), fullReadDays: 7), "SalesDb");

        Assert.Equal("returned_to_scope", plan.Reason);
    }

    [Fact]
    public void Guard_PeriodicOutranksARenameEvent()
    {
        var due = Read(Pass.AddDays(-8), null, null);

        var plan = For(
            Plan([Probe("SalesDb")], States(due), Batch(11, Event(11, "SalesDb", "module_end", type: 0, objectId: -78, objectName: "sp_rename")), fullReadDays: 7),
            "SalesDb");

        Assert.Equal("periodic", plan.Reason);
    }
}
