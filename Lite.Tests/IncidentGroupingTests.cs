using System;
using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Notifications;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// Guards the shared incident groupers (#1140 / #1141): blocking rows that are one chain collapse to a
/// single incident with the true count + wait range (gotqn's "shown 3x" report), and deadlocks group by
/// involved-object set. Both apps' live builders call these, so this is the canonical grouping coverage.
/// </summary>
public class IncidentGroupingTests
{
    private const string Server = "SQL2022";

    private static BlockingIncidentGrouper.BlockedEvent Blocked(
        string? db, string? obj, string? blocked, string? blocking, long waitMs) =>
        new(db, obj, blocked, blocking, waitMs);

    [Fact]
    public void Blocking_SameChainAcrossSamples_CollapsesToOneIncidentWithCountAndWaitRange()
    {
        // gotqn: one card showed the same chain 3x differing only by wait time (90.8 / 85.8 / 80.8 s).
        var events = new[]
        {
            Blocked("SalesDB", null, "UPDATE SurveyInstances SET x = 1", "SELECT * FROM A CROSS JOIN B", 90800),
            Blocked("SalesDB", null, "UPDATE SurveyInstances SET x = 1", "SELECT * FROM A CROSS JOIN B", 85800),
            Blocked("SalesDB", null, "UPDATE SurveyInstances SET x = 1", "SELECT * FROM A CROSS JOIN B", 80800),
        };

        var groups = BlockingIncidentGrouper.Group(Server, events);

        Assert.Single(groups);
        Assert.Equal(3, groups[0].OccurrenceCount);
        Assert.Equal(80800, groups[0].MinWaitMs);
        Assert.Equal(90800, groups[0].MaxWaitMs);
        Assert.Equal("80.8s-90.8s", groups[0].Incident.WaitRange);
        Assert.Equal(3, groups[0].Incident.OccurrenceCount);
        Assert.False(string.IsNullOrEmpty(groups[0].Incident.DedupKey));
    }

    [Fact]
    public void Blocking_LiteralVaryingQueries_StillGroupTogether()
    {
        var events = new[]
        {
            Blocked("DB", null, "UPDATE T SET c = 1 WHERE id = 5", "SELECT * FROM T WHERE id = 5", 1000),
            Blocked("DB", null, "UPDATE T SET c = 1 WHERE id = 99", "SELECT * FROM T WHERE id = 99", 2000),
        };

        var groups = BlockingIncidentGrouper.Group(Server, events);
        Assert.Single(groups);
        Assert.Equal(2, groups[0].OccurrenceCount);
    }

    [Fact]
    public void Blocking_DistinctChains_ProduceDistinctIncidents()
    {
        var events = new[]
        {
            Blocked("DB", null, "UPDATE A SET c = 1", "SELECT * FROM A", 1000),
            Blocked("DB", null, "UPDATE B SET c = 1", "SELECT * FROM B", 1000),
        };

        var groups = BlockingIncidentGrouper.Group(Server, events);
        Assert.Equal(2, groups.Count);
        Assert.NotEqual(groups[0].Incident.DedupKey, groups[1].Incident.DedupKey);
    }

    [Fact]
    public void Blocking_ContentiousObject_DrivesIdentityAndInvolvedObjects()
    {
        // When the object is resolved, two different query pairs on the SAME object are one incident.
        var events = new[]
        {
            Blocked("DB", "DB.dbo.Orders", "UPDATE Orders SET a = 1", "SELECT * FROM Orders WHERE x = 1", 1000),
            Blocked("DB", "DB.dbo.Orders", "DELETE Orders WHERE z = 2", "SELECT TOP 1 * FROM Orders", 3000),
        };

        var groups = BlockingIncidentGrouper.Group(Server, events);
        Assert.Single(groups);
        Assert.Equal(2, groups[0].OccurrenceCount);
        Assert.Equal(new[] { "DB.dbo.Orders" }, groups[0].Incident.InvolvedObjects);
    }

    private const string Rebuild = "ALTER INDEX ALL ON dbo.Orders REBUILD";
    private const string WaitingRead = "SELECT COUNT(*) FROM dbo.Orders";
    private static readonly DateTime SampleTime = new(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc);

    /// <summary>87 blocks 101, and 101 blocks 102. The second sample is a few milliseconds newer, and its object and database differ in
    /// letter case.</summary>
    private static (BlockingIncidentGrouper.BlockedEvent Head, BlockingIncidentGrouper.BlockedEvent Middle) Chain(
        string? headQuery = Rebuild, string headStatus = "running") =>
        (Blocked("SalesDB", "SalesDB.dbo.Orders", WaitingRead, headQuery, 9000) with
        {
            LockMode = "Sch-S",
            Blocker = new(SampleTime, 101, 87, headStatus, 1, null, headQuery),
        },
        Blocked("salesdb", "salesdb.dbo.orders", "SELECT 1 FROM dbo.Orders", WaitingRead, 4000) with
        {
            LockMode = "IS",
            Blocker = new(SampleTime.AddMilliseconds(10), 102, 101, "suspended", 1, null, WaitingRead),
        });

    private static string? Field(BlockingIncidentGrouper.BlockingGroup group, string label) =>
        group.Incident.DetailFields!.SingleOrDefault(f => f.Label == label)?.Value;

    [Fact]
    public void Blocking_ChainOfThree_MiddleSessionFirst_ShowsTheHeadsSample()
    {
        var (head, middle) = Chain();

        var group = Assert.Single(BlockingIncidentGrouper.Group(Server, new[] { middle, head }));

        Assert.Equal(Rebuild, group.BlockingQuery);
        Assert.Equal(WaitingRead, group.BlockedQuery);
        Assert.Equal("SalesDB", group.Database);
        Assert.Equal(Rebuild, Field(group, "Blocking Query"));
        Assert.Equal(WaitingRead, Field(group, "Blocked Query"));
        Assert.Equal("SalesDB.dbo.Orders", Field(group, "Contentious Object"));
        Assert.Equal("Sch-S", Field(group, "Lock Mode"));
    }

    [Fact]
    public void Blocking_RowsWithoutBlockerFacts_ShowTheFirstSample()
    {
        var (head, middle) = Chain();

        var group = Assert.Single(BlockingIncidentGrouper.Group(
            Server, new[] { middle with { Blocker = null }, head with { Blocker = null } }));

        Assert.Equal(WaitingRead, group.BlockingQuery);
        Assert.Equal(WaitingRead, Field(group, "Blocking Query"));
    }

    /// <summary>The identity is the one the same rows get without blocker facts, in both orders.</summary>
    [Fact]
    public void Blocking_TheSampleShown_DoesNotChangeTheIdentity()
    {
        var (head, middle) = Chain();
        var keys = new List<string>();

        foreach (var rows in new[] { new[] { middle, head }, new[] { head, middle } })
        {
            var group = Assert.Single(BlockingIncidentGrouper.Group(Server, rows));
            var bare = Assert.Single(BlockingIncidentGrouper.Group(Server, rows.Select(r => r with { Blocker = null })));

            Assert.Equal(bare.Incident.DedupKey, group.Incident.DedupKey);
            Assert.Equal(bare.Incident.InvolvedObjects, group.Incident.InvolvedObjects);
            Assert.Equal(bare.Incident.WaitRange, group.Incident.WaitRange);
            Assert.Equal(bare.OccurrenceCount, group.OccurrenceCount);
            keys.Add(group.Incident.DedupKey);
        }

        Assert.Equal(keys[0], keys[1]);
    }

    /// <summary>A head with no text leaves the readable statement, which is then not called the asleep head's own. A withheld head
    /// stays withheld.</summary>
    [Fact]
    public void Blocking_HeadWithoutText_KeepsTheReadableStatement_AndAWithheldHeadStaysWithheld()
    {
        var empty = Chain(headQuery: "", headStatus: "sleeping");
        var withheld = Chain(headQuery: WithheldStatementMarker.Text);

        var readable = Assert.Single(BlockingIncidentGrouper.Group(Server, new[] { empty.Middle, empty.Head }));
        var marked = Assert.Single(BlockingIncidentGrouper.Group(Server, new[] { withheld.Middle, withheld.Head }));

        Assert.Equal(WaitingRead, readable.BlockingQuery);
        Assert.Contains("session 87", readable.BlockerState!, StringComparison.Ordinal);
        Assert.DoesNotContain(BlockingIncidentGrouper.QueryIsFromItsLastBatch, readable.BlockerState!, StringComparison.Ordinal);
        Assert.Equal(WithheldStatementMarker.Text, marked.BlockingQuery);
    }

    /// <summary>The report is the shown sample's own. A head without one leaves the group's other report.</summary>
    [Fact]
    public void Blocking_TheReportAttached_IsTheShownSamples()
    {
        var (head, middle) = Chain();
        var headReport = new AlertIncidentAttachment("<head/>", AlertIncidentAttachment.BlockedProcessReportFileName);
        var middleReport = new AlertIncidentAttachment("<middle/>", AlertIncidentAttachment.BlockedProcessReportFileName);
        middle = middle with { Attachment = middleReport };

        var own = Assert.Single(BlockingIncidentGrouper.Group(Server, new[] { middle, head with { Attachment = headReport } }));
        var other = Assert.Single(BlockingIncidentGrouper.Group(Server, new[] { middle, head }));

        Assert.Equal(headReport, own.Incident.Attachment);
        Assert.Equal(Rebuild, other.BlockingQuery);
        Assert.Equal(middleReport, other.Incident.Attachment);
    }

    [Fact]
    public void Blocking_EmptyInput_ReturnsEmpty()
    {
        Assert.Empty(BlockingIncidentGrouper.Group(Server, Array.Empty<BlockingIncidentGrouper.BlockedEvent>()));
    }

    [Fact]
    public void Deadlock_SameObjectSet_CollapsesAndCounts()
    {
        var events = new[]
        {
            new DeadlockIncidentGrouper.DeadlockEvent(new[] { "SalesDB.dbo.Orders", "SalesDB.dbo.LineItems" }),
            new DeadlockIncidentGrouper.DeadlockEvent(new[] { "SalesDB.dbo.LineItems", "SalesDB.dbo.Orders" }), // order swapped
        };

        var groups = DeadlockIncidentGrouper.Group(Server, events);
        Assert.Single(groups);
        Assert.Equal(2, groups[0].OccurrenceCount);
        Assert.Equal(2, groups[0].Incident.OccurrenceCount);
        Assert.Equal(new[] { "SalesDB.dbo.LineItems", "SalesDB.dbo.Orders" }, groups[0].Incident.InvolvedObjects);
    }

    [Fact]
    public void Deadlock_DistinctObjectSets_ProduceDistinctIncidents()
    {
        var events = new[]
        {
            new DeadlockIncidentGrouper.DeadlockEvent(new[] { "DB.dbo.A" }),
            new DeadlockIncidentGrouper.DeadlockEvent(new[] { "DB.dbo.B" }),
        };

        var groups = DeadlockIncidentGrouper.Group(Server, events);
        Assert.Equal(2, groups.Count);
        Assert.NotEqual(groups[0].Incident.DedupKey, groups[1].Incident.DedupKey);
    }

    [Fact]
    public void Deadlock_NoParseableObjects_AreSkipped()
    {
        var events = new[] { new DeadlockIncidentGrouper.DeadlockEvent(Array.Empty<string>()) };
        Assert.Empty(DeadlockIncidentGrouper.Group(Server, events));
    }

    [Fact]
    public void DeadlockObjectExtractor_PullsObjectNamesFromResourceList()
    {
        const string xml = @"<deadlock>
  <resource-list>
    <keylock dbid='5' objectname='SalesDB.dbo.Orders'><owner-list/><waiter-list/></keylock>
    <keylock dbid='5' objectname='SalesDB.dbo.LineItems'><owner-list/><waiter-list/></keylock>
    <pagelock dbid='5' objectname='SalesDB.dbo.Orders'><owner-list/></pagelock>
  </resource-list>
</deadlock>";

        var objects = DeadlockObjectExtractor.FromGraphXml(xml);
        Assert.Equal(new[] { "SalesDB.dbo.LineItems", "SalesDB.dbo.Orders" }, objects); // distinct + sorted
    }

    [Fact]
    public void DeadlockObjectExtractor_MalformedOrEmpty_ReturnsEmpty()
    {
        Assert.Empty(DeadlockObjectExtractor.FromGraphXml(null));
        Assert.Empty(DeadlockObjectExtractor.FromGraphXml("not xml <<<"));
        Assert.Empty(DeadlockObjectExtractor.FromGraphXml("<deadlock><process-list/></deadlock>"));
    }

    [Fact]
    public void DeadlockObjectExtractor_PullsDatabasesFromProcessCurrentDbName()
    {
        /* #2109: the Database fact's source — the processes' currentdbname, distinct + sorted,
           case-insensitively deduped. A cross-database deadlock lists every database a process ran
           in, which is the "where did this happen" answer, not the lock list's "what was locked". */
        const string xml = @"<deadlock>
  <process-list>
    <process id='p1' currentdbname='SalesDB'/>
    <process id='p2' currentdbname='salesdb'/>
    <process id='p3' currentdbname='Archive'/>
  </process-list>
  <resource-list/>
</deadlock>";

        var databases = DeadlockObjectExtractor.DatabasesFromGraphXml(xml);
        Assert.Equal(new[] { "Archive", "SalesDB" }, databases); // distinct (case-insensitive) + sorted
    }

    [Fact]
    public void DeadlockObjectExtractor_Databases_MalformedOrDatabaseless_ReturnsEmpty()
    {
        Assert.Empty(DeadlockObjectExtractor.DatabasesFromGraphXml(null));
        Assert.Empty(DeadlockObjectExtractor.DatabasesFromGraphXml("not xml <<<"));
        Assert.Empty(DeadlockObjectExtractor.DatabasesFromGraphXml("<deadlock><process-list><process id='p1'/></process-list></deadlock>"));
    }
}
