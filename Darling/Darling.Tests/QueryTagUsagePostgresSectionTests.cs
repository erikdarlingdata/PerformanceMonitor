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
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12363 part C: the Viewer's "Resource use by query tag" model maps the <c>pg_active_sessions</c> section (stored session samples per tag,
/// the section <c>get_resource_use_by_tag</c> answers for a PostgreSQL target) into a table of its own, in its own unit. A scope with no
/// PostgreSQL target builds exactly the six SQL Server tables.
/// </summary>
public sealed class QueryTagUsagePostgresSectionTests
{
    private static readonly string Pg = QueryTagRollupSection.PgActiveSessions.Name;

    private static DarlingServer Sql(int id, string name) => new(id, name, name, true, 15);

    private static DarlingServer Postgres(int id, string name) => new(id, name, name, true, null, engineKind: "postgres");

    private static readonly QueryTagNode[] Tags = [new(7, "Web", null)];

    private static QueryTagRollupData Data(
        Dictionary<string, List<QueryTagRollupFact>> sections, IReadOnlyCollection<int>? pgIds, Dictionary<string, string>? unavailable = null) =>
        new(Tags, sections, [], false, unavailable ?? new Dictionary<string, string>(), new Dictionary<int, string>(), new Dictionary<string, string>(), pgIds);

    private static QueryTagRollupFact PgFact(int serverId, int? tagId, double active, double waiting) => new(serverId, tagId, [active, waiting]);

    private static List<(int Id, string Name)> Scope(IEnumerable<DarlingServer> servers) => servers.Select(s => (Id: s.ServerId, Name: s.DisplayName)).ToList();

    [Fact]
    public void AMixedFleet_ShowsAPostgresTablePerPostgresServer_WithItsUnit_AndTheUntaggedRow()
    {
        var servers = new[] { Sql(1, "sql-one"), Postgres(2, "pg-one") };
        var data = Data(
            new Dictionary<string, List<QueryTagRollupFact>> { [Pg] = [PgFact(2, 7, 30, 4), PgFact(2, null, 12, 1)] }, new HashSet<int> { 2 });

        var result = QueryTagUsageView.Build(data, Scope(servers), allServers: true, tagFilter: null, notCollected: QueryTagUsageView.NotCollectedReasons(servers, data));

        var pgTables = result.Tables.Where(t => t.Section == Pg).ToList();
        Assert.Equal(["PostgreSQL - pg-one", "PostgreSQL - Fleet"], pgTables.Select(t => t.Title));
        var one = pgTables[0];
        Assert.Equal(["Tag", "Sampled active sessions", "Of which waiting"], one.Columns);
        Assert.Equal(["Web", "untagged", "Total"], one.Rows.Select(r => r.Label));
        Assert.Equal(["30", "4"], one.Rows[0].Cells);
        Assert.Equal(["12", "1"], one.Rows[1].Cells);
        Assert.Equal(["42", "5"], one.Rows[2].Cells);
        Assert.Equal("Counts of session samples in the window, not CPU or time.", one.Note);
        Assert.Equal("ok", one.Status);

        // The six SQL Server tables stay, and the PostgreSQL server still reads not_collected in them: its session samples are not a SQL Server row.
        Assert.All(result.Tables.Where(t => t.Section != Pg && t.Title.EndsWith(" - pg-one", StringComparison.Ordinal)), t => Assert.Equal("not_collected", t.Status));
        Assert.Equal(6, result.Tables.Count(t => t.Section != Pg && t.Title.EndsWith(" - sql-one", StringComparison.Ordinal)));
    }

    [Fact]
    public void AScopeWithNoPostgresTarget_BuildsNoPostgresTable()
    {
        var servers = new[] { Sql(1, "sql-one") };
        var data = Data(new Dictionary<string, List<QueryTagRollupFact>>(), pgIds: null);

        var result = QueryTagUsageView.Build(data, Scope(servers), allServers: false, tagFilter: null);

        Assert.DoesNotContain(result.Tables, t => t.Section == Pg);
        Assert.Equal(6, result.Tables.Count);
    }

    /// <summary>#12805: an empty section says the range as the web page does, and only a tag row opens a tag.</summary>
    [Fact]
    public void EmptySections_SayTheRange_AndOnlyATagRowOpensItsTag()
    {
        var servers = new[] { Sql(1, "sql-one") };
        var data = Data(new Dictionary<string, List<QueryTagRollupFact>>(), pgIds: null);

        var result = QueryTagUsageView.Build(data, Scope(servers), allServers: false, tagFilter: null, rangeHours: 720);

        Assert.All(result.Tables, t => Assert.Equal("None in the last 30 days.", t.Message));
        Assert.Equal("Web", QueryTagUsageWindow.TagToOpen(new QueryTagUsageRow("tag", "Web", [])));
        Assert.Null(QueryTagUsageWindow.TagToOpen(new QueryTagUsageRow("untagged", "untagged", [])));
    }

    /// <summary>#12805: a parent tag's row holds its busy child's figure, as the web page shows it, not only its own.</summary>
    [Fact]
    public void AParentTagRow_HoldsItsChildsFigure()
    {
        var servers = new[] { Sql(1, "sql-one") };
        QueryTagNode[] tags = [new(1, "A", null), new(2, "B", 1)];
        var data = new QueryTagRollupData(
            tags, new Dictionary<string, List<QueryTagRollupFact>> { [Pg] = [PgFact(1, 2, 30, 4)] }, [], false,
            new Dictionary<string, string>(), new Dictionary<int, string>(), new Dictionary<string, string>(), new HashSet<int> { 1 });

        var result = QueryTagUsageView.Build(data, Scope(servers), allServers: false, tagFilter: null);

        var parent = result.Tables.Single(t => t.Section == Pg).Rows.Single(r => r.Label == "A");
        Assert.Equal(["30", "4"], parent.Cells);
    }

    [Fact]
    public void OnePostgresServer_ShowsOnlyThePostgresTable_AndAnEmptyWindowSaysWhy()
    {
        var servers = new[] { Postgres(2, "pg-one") };
        var data = Data(new Dictionary<string, List<QueryTagRollupFact>> { [Pg] = [] }, new HashSet<int> { 2 });

        var result = QueryTagUsageView.Build(data, Scope(servers), allServers: false, tagFilter: null);

        var table = Assert.Single(result.Tables);
        Assert.Equal(Pg, table.Section);
        Assert.Equal("empty", table.Status);
        Assert.Equal("No active session samples in the window.", table.Message);
    }

    [Fact]
    public void AMissingSessionSamplesTable_ReadsUnavailable_AndIsNamedAsNotServed()
    {
        var servers = new[] { Postgres(2, "pg-one") };
        var data = Data(
            new Dictionary<string, List<QueryTagRollupFact>> { [Pg] = [] }, new HashSet<int> { 2 },
            new Dictionary<string, string> { [Pg] = "This store has no PostgreSQL session sample data yet." });

        var result = QueryTagUsageView.Build(data, Scope(servers), allServers: false, tagFilter: null);

        Assert.Equal("unavailable", Assert.Single(result.Tables).Status);
        Assert.Contains("PostgreSQL is unavailable: This store has no PostgreSQL session sample data yet.", result.Message, StringComparison.Ordinal);
    }
}
