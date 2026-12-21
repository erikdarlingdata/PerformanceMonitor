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
using System.Text.Json;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12342: the <c>distributed_ags</c> section of the AG health answer, shaped from fixture rows: a distributed AG seen from the global
/// primary and from the forwarder, a disconnected link, a store with no distributed AG, and the MCP byte budget.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class DarlingDagReaderTests
{
    private static readonly DateTime Now = new(2026, 12, 1, 12, 0, 0, DateTimeKind.Unspecified);

    private static DarlingDagLinkReader.LinkStateRow Link(
        int serverId, string server, string dag, string member, string role, bool local, string connected, string health,
        DateTime? at = null, string mode = "ASYNCHRONOUS_COMMIT") =>
        new(serverId, server, at ?? Now.AddMinutes(-1), dag, member, role, "ONLINE", connected, health, mode, "MANUAL", "AUTOMATIC",
            "TCP://" + member + ":5022", local, null, null, null, "dag-guid");

    private static DarlingDagLinkReader.LinkDatabaseStateRow Db(
        int serverId, string server, string dag, string member, string database, long? lag, DateTime? commit, string state = "SYNCHRONIZING",
        bool suspended = false, DateTime? at = null) =>
        new(serverId, server, at ?? Now.AddMinutes(-1), dag, member, database, member == "AG_EAST", state, "HEALTHY", suspended,
            suspended ? "SUSPEND_FROM_USER" : null, 10, 100, 20, 200, lag, commit, commit, "dag-guid");

    /* #12342, shapes read from a real DAG: the forwarder reads one fully populated row of its own side, no database rows, and error number 0
       (not NULL) while its endpoint is stopped. The section carries no error fields for 0 and no remote group for the forwarder. */
    [Fact]
    public void ARealForwarderView_WithErrorNumberZero_ReportsNoErrorAndNoRemoteGroup()
    {
        var row = Link(2, "west-sql", "DAG1", "AG_WEST", "SECONDARY", true, "DISCONNECTED", "HEALTHY") with { LastConnectErrorNumber = 0, LastConnectErrorDescription = "", LastConnectErrorTime = Now };

        var section = DarlingDagReader.Build(new[] { row }, Array.Empty<DarlingDagLinkReader.LinkDatabaseStateRow>(), Now, null);

        var view = Assert.Single(section.Views);
        Assert.Equal("DAG1", view.DagName);
        Assert.Equal("AG_WEST", view.LocalGroup);
        Assert.Null(view.RemoteGroup);
        Assert.Equal("DISCONNECTED", view.LinkConnectedState);
        var member = Assert.Single(view.Members);
        Assert.Null(member.LastConnectErrorNumber);
        Assert.Null(member.LastConnectErrorDescription);
        Assert.Null(member.LastConnectErrorTime);
        Assert.Equal(0, view.DatabaseCount);
    }

    [Fact]
    public void ARealErrorNumber_IsStillReported()
    {
        var row = Link(2, "west-sql", "DAG1", "AG_WEST", "SECONDARY", true, "DISCONNECTED", "NOT_HEALTHY") with { LastConnectErrorNumber = 10061, LastConnectErrorDescription = "refused" };

        var member = Assert.Single(Assert.Single(DarlingDagReader.Build(new[] { row }, Array.Empty<DarlingDagLinkReader.LinkDatabaseStateRow>(), Now, null).Views).Members);

        Assert.Equal(10061, member.LastConnectErrorNumber);
    }

    [Fact]
    public void ADagSeenFromTheGlobalPrimaryAndFromTheForwarder_IsOneViewPerReportingServer()
    {
        var commit = new DateTime(2026, 12, 1, 11, 59, 0, DateTimeKind.Unspecified);
        var links = new[]
        {
            Link(1, "east-sql", "DAG1", "AG_EAST", "PRIMARY", true, "CONNECTED", "HEALTHY"),
            Link(1, "east-sql", "DAG1", "AG_WEST", "SECONDARY", false, "CONNECTED", "HEALTHY"),
            Link(2, "west-sql", "DAG1", "AG_WEST", "SECONDARY", true, "CONNECTED", "HEALTHY"),
        };
        var dbs = new[]
        {
            Db(1, "east-sql", "DAG1", "AG_WEST", "Sales", 4, commit),
            Db(1, "east-sql", "DAG1", "AG_WEST", "Orders", 90, commit.AddSeconds(-30)),
            Db(2, "west-sql", "DAG1", "AG_WEST", "Sales", 4, commit),
        };

        var section = DarlingDagReader.Build(links, dbs, Now, null);

        Assert.Equal(2, section.Total);
        var fromPrimary = section.Views.Single(v => v.ServerName == "east-sql");
        Assert.Equal("AG_EAST", fromPrimary.LocalGroup);
        Assert.Equal("AG_WEST", fromPrimary.RemoteGroup);
        Assert.Equal(2, fromPrimary.Members.Count);
        Assert.Equal("CONNECTED", fromPrimary.LinkConnectedState);
        Assert.Equal(90, fromPrimary.WorstSecondaryLagSeconds);
        Assert.Equal(commit, fromPrimary.LatestCommitTime);
        Assert.Equal(2, fromPrimary.DatabaseCount);
        Assert.Equal("Orders", fromPrimary.Databases[0].DatabaseName);

        var fromForwarder = section.Views.Single(v => v.ServerName == "west-sql");
        Assert.Equal("AG_WEST", fromForwarder.LocalGroup);
        Assert.Null(fromForwarder.RemoteGroup);
        Assert.Single(fromForwarder.Members);
        Assert.Equal(4, fromForwarder.WorstSecondaryLagSeconds);
    }

    [Fact]
    public void ADisconnectedLink_IsCritical_AndNamesTheLinkRowNotThePrimarysOwn()
    {
        var links = new[]
        {
            Link(1, "east-sql", "DAG1", "AG_EAST", "PRIMARY", true, "CONNECTED", "HEALTHY"),
            Link(1, "east-sql", "DAG1", "AG_WEST", "SECONDARY", false, "DISCONNECTED", "NOT_HEALTHY"),
        };

        var view = Assert.Single(DarlingDagReader.Build(links, Array.Empty<DarlingDagLinkReader.LinkDatabaseStateRow>(), Now, null).Views);

        Assert.Equal("DISCONNECTED", view.LinkConnectedState);
        Assert.Equal(HealthSeverity.Critical, view.LinkConnectedStateSeverity);
        Assert.Equal("NOT_HEALTHY", view.LinkSynchronizationHealth);
        Assert.Equal(HealthSeverity.Critical, view.Severity);
        Assert.Equal("Critical", view.SeverityLabel);
        Assert.Null(view.WorstSecondaryLagSeconds);
        Assert.Null(view.LatestCommitTime);
        Assert.Empty(view.Databases);
    }

    /* #12377 review: the link fields and the band come from one row. With a healthy local primary and a NULL-side DISCONNECTED row, the
       reader took the SECONDARY row for the fields while the shared rule judged the local row, so the answer read Critical link fields
       beside a Healthy band. */
    [Fact]
    public void ANullSideDisconnectedRow_BandsTheViewCriticalAndTheLinkFieldsDescribeThatSameRow()
    {
        var links = new[]
        {
            Link(1, "east-sql", "DAG1", "AG_EAST", "PRIMARY", true, "CONNECTED", "HEALTHY"),
            Link(1, "east-sql", "DAG1", "AG_WEST", "SECONDARY", false, "DISCONNECTED", "NOT_HEALTHY") with { IsLocal = null },
        };

        var view = Assert.Single(DarlingDagReader.Build(links, Array.Empty<DarlingDagLinkReader.LinkDatabaseStateRow>(), Now, null).Views);

        Assert.Equal("DISCONNECTED", view.LinkConnectedState);
        Assert.Equal(HealthSeverity.Critical, view.LinkConnectedStateSeverity);
        Assert.Equal(HealthSeverity.Critical, view.LinkSynchronizationHealthSeverity);
        Assert.Equal(view.LinkConnectedStateSeverity, view.Severity);
        Assert.Equal("Critical", view.SeverityLabel);
    }

    [Fact]
    public void ASuspendedDatabase_OutranksAHealthyOneInTheList_AndAnAsyncSynchronizingOneIsHealthy()
    {
        var links = new[]
        {
            Link(1, "east-sql", "DAG1", "AG_EAST", "PRIMARY", true, "CONNECTED", "HEALTHY"),
            Link(1, "east-sql", "DAG1", "AG_WEST", "SECONDARY", false, "CONNECTED", "HEALTHY"),
        };
        var dbs = new[]
        {
            Db(1, "east-sql", "DAG1", "AG_WEST", "Healthy", 2, null),
            Db(1, "east-sql", "DAG1", "AG_WEST", "Stuck", 0, null, suspended: true),
            Db(1, "east-sql", "DAG1", "AG_WEST", "NoLag", null, null),
        };

        var view = Assert.Single(DarlingDagReader.Build(links, dbs, Now, null).Views);

        Assert.Equal("Stuck", view.Databases[0].DatabaseName);
        Assert.Equal(HealthSeverity.Critical, view.Databases[0].SynchronizationStateSeverity);
        Assert.Equal(HealthSeverity.Healthy, view.Databases.Single(d => d.DatabaseName == "Healthy").SynchronizationStateSeverity);
        Assert.Equal("NoLag", view.Databases[^1].DatabaseName);
        Assert.Equal(2, view.WorstSecondaryLagSeconds);
        Assert.Equal(HealthSeverity.Critical, view.Severity);
    }

    [Fact]
    public void AViewOlderThanTheOfflineMark_ReadsStaleAndWarning()
    {
        var old = Now.AddHours(-3);
        var links = new[] { Link(1, "east-sql", "DAG1", "AG_EAST", "PRIMARY", true, "CONNECTED", "HEALTHY", old) };

        var view = Assert.Single(DarlingDagReader.Build(links, Array.Empty<DarlingDagLinkReader.LinkDatabaseStateRow>(), Now, null).Views);

        Assert.True(view.IsStale);
        Assert.Equal("Stale", view.SeverityLabel);
        Assert.Equal(HealthSeverity.Warning, view.Severity);
    }

    /* #12377: the reader applies DagLinkTopology's rule, the one the Viewer and Lite use: a stale view that reads Critical stays Critical
       (the ordinary AG card rule drops it to Warning), and a suspended database is left out of the worst lag (it reads as suspended, not lag). */
    [Fact]
    public void AStaleCriticalLinkWithASuspendedLaggingDatabase_MatchesTheSharedDagLinkRule()
    {
        var old = Now.AddHours(-3);
        var links = new[]
        {
            Link(1, "east-sql", "DAG1", "AG_EAST", "PRIMARY", true, "CONNECTED", "HEALTHY", old),
            Link(1, "east-sql", "DAG1", "AG_WEST", "SECONDARY", false, "DISCONNECTED", "NOT_HEALTHY", old),
        };
        var dbs = new[]
        {
            Db(1, "east-sql", "DAG1", "AG_WEST", "Moving", 5, null, at: old),
            Db(1, "east-sql", "DAG1", "AG_WEST", "Stuck", 900, null, suspended: true, at: old),
        };

        var view = Assert.Single(DarlingDagReader.Build(links, dbs, Now, null).Views);

        var shared = Assert.Single(DagLinkTopology.BuildLinks(
            links.Select(l => new DagLinkRow
            {
                ServerId = l.ServerId, ServerName = l.ServerName, CollectionTime = l.CollectionTime, DagName = l.DagName,
                MemberAgName = l.MemberAgName, RoleDesc = l.RoleDesc, OperationalStateDesc = l.OperationalStateDesc,
                ConnectedStateDesc = l.ConnectedStateDesc, SynchronizationHealthDesc = l.SynchronizationHealthDesc,
                AvailabilityModeDesc = l.AvailabilityModeDesc, IsLocal = l.IsLocal,
            }).ToList(),
            dbs.Select(d => new DagLinkDatabaseRow
            {
                ServerId = d.ServerId, ServerName = d.ServerName, CollectionTime = d.CollectionTime, DagName = d.DagName,
                MemberAgName = d.MemberAgName, DatabaseName = d.DatabaseName, IsLocal = d.IsLocal,
                SynchronizationStateDesc = d.SynchronizationStateDesc, SynchronizationHealthDesc = d.SynchronizationHealthDesc,
                IsSuspended = d.IsSuspended, SecondaryLagSeconds = d.SecondaryLagSeconds,
            }).ToList(),
            Now));

        Assert.True(view.IsStale);
        Assert.Equal("Stale", view.SeverityLabel);
        Assert.Equal(HealthSeverity.Critical, view.Severity);
        Assert.Equal(5, view.WorstSecondaryLagSeconds);
        Assert.Equal(shared.Severity, view.Severity);
        Assert.Equal(shared.WorstLagSeconds, view.WorstSecondaryLagSeconds);
        Assert.Equal(2, view.DatabaseCount);
    }

    [Fact]
    public void NoDagRows_IsAnEmptySectionAndTheAnswerCarriesAnEmptyArray()
    {
        var section = DarlingDagReader.Build(
            Array.Empty<DarlingDagLinkReader.LinkStateRow>(), Array.Empty<DarlingDagLinkReader.LinkDatabaseStateRow>(), Now, DarlingDagReader.SectionByteBudget);
        Assert.Empty(section.Views);
        Assert.Equal(0, section.Total);
        Assert.False(section.Truncated);

        var result = DarlingAgReader.Build(
            Array.Empty<DarlingAgReader.ReplicaRow>(), Array.Empty<DarlingAgReader.DatabaseRow>(), Now, null, McpResponseBudget.DefaultBytes, null, section);
        using var doc = JsonDocument.Parse(JsonSerializer.Serialize(result, DarlingAgReader.JsonOptions));
        Assert.Equal(0, doc.RootElement.GetProperty("distributed_ags").GetArrayLength());
        Assert.Equal(0, doc.RootElement.GetProperty("distributed_ags_total").GetInt32());
    }

    [Fact]
    public void TheByteBudget_CapsTheDatabaseListAndTheViews_ButKeepsTheWorstLagOverEveryDatabase()
    {
        var links = new List<DarlingDagLinkReader.LinkStateRow>();
        var dbs = new List<DarlingDagLinkReader.LinkDatabaseStateRow>();
        for (var server = 1; server <= 40; server++)
        {
            var name = "srv" + server;
            links.Add(Link(server, name, "DAG" + server, "AG_EAST", "PRIMARY", true, "CONNECTED", "HEALTHY"));
            links.Add(Link(server, name, "DAG" + server, "AG_WEST", "SECONDARY", false, "CONNECTED", "HEALTHY"));
            for (var d = 0; d < 20; d++)
            {
                dbs.Add(Db(server, name, "DAG" + server, "AG_WEST", "db" + d, d, Now));
            }
        }

        var section = DarlingDagReader.Build(links, dbs, Now, DarlingDagReader.SectionByteBudget);

        Assert.Equal(40, section.Total);
        Assert.True(section.Truncated);
        Assert.InRange(section.Views.Count, 1, 39);
        Assert.All(section.Views, v =>
        {
            Assert.Equal(20, v.DatabaseCount);
            Assert.Equal(19, v.WorstSecondaryLagSeconds);
            Assert.Equal(DarlingDagReader.BudgetedDatabasesPerView, v.Databases.Count);
            Assert.True(v.DatabasesTruncated);
        });
        var bytes = System.Text.Encoding.UTF8.GetByteCount(JsonSerializer.Serialize(section.Views, DarlingAgReader.JsonOptions));
        Assert.True(bytes <= DarlingDagReader.SectionByteBudget, $"section {bytes} bytes");

        var web = DarlingDagReader.Build(links, dbs, Now, null);
        Assert.Equal(40, web.Views.Count);
        Assert.All(web.Views, v => Assert.Equal(20, v.Databases.Count));
    }
}
