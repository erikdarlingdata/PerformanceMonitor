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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10154: an Identity Capacity exclusion leaves one column (on one server or every server, the database by <c>LIKE</c>) out of what bands the
/// server: the alert does not judge it, the card and the fleet tile do not count it, and the tab and the tool show it as excluded with its reason.
/// The pure parts: the <c>LIKE</c> match, which exclusion covers a column, the tool's name check, the write policy, the Viewer's words and the alert.
/// </summary>
public sealed class IdentityCapacityExclusionTests
{
    private const int ServerId = 424244;
    private const int OtherServerId = 424245;
    private const string Name = "IDENTITY-EXCL-SRV";
    private static readonly DateTime T0 = new(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static IdentityCapacityExclusion Exclusion(
        long id, int? serverId, string database, string table = "Lookup", string column = "Id", string schema = "dbo", string reason = "IDs reused") =>
        new(id, serverId, serverId is null ? null : Name, database, schema, table, column, reason, "mcp", T0);

    private static IdentityColumnFact Column(string database, string table, double percent, IdentityCapacityExclusion? exclusion = null) =>
        new(database, "dbo", table, "Id", "int", 10, null, null, null, percent, T0, null, null) { Exclusion = exclusion };

    [Theory]
    [InlineData("Client001", "Client%", true)]
    [InlineData("client001", "CLIENT%", true)]
    [InlineData("Client001", "Client___", true)]
    [InlineData("Client001", "Client__", false)]
    [InlineData("Client_A", "Client_A", true)]
    [InlineData("ClientXA", "Client_A", true)]
    [InlineData("Sales", "Sales", true)]
    [InlineData("Sales2", "Sales", false)]
    [InlineData("MySales", "%Sales", true)]
    [InlineData("A1B2C3", "A%B%C%", true)]
    [InlineData("A1B2", "A%B%C", false)]
    [InlineData("", "%", true)]
    [InlineData("x", "", false)]
    [InlineData("abcabd", "%abd", true)]
    public void Like_IsSqlLike_WithoutCase(string value, string pattern, bool expected) =>
        Assert.Equal(expected, IdentityCapacityExclusionStore.Like(value, pattern));

    [Fact]
    public void Find_MatchesTheFourNamesWithoutCase_TheServerScope_AndPrefersTheServersOwnRow()
    {
        var everyServer = Exclusion(1, null, "Client%");
        var ownServer = Exclusion(2, ServerId, "Client001", reason: "own");
        var other = Exclusion(3, OtherServerId, "%");
        var list = new[] { everyServer, ownServer, other };

        Assert.Same(ownServer, IdentityCapacityExclusionStore.Find(list, ServerId, "Client001", "DBO", "lookup", "ID"));
        Assert.Same(everyServer, IdentityCapacityExclusionStore.Find(list, ServerId, "Client002", "dbo", "Lookup", "Id"));
        /* Another server's row never covers this one; the every-server row does. */
        Assert.Same(everyServer, IdentityCapacityExclusionStore.Find(new[] { other, everyServer }, ServerId, "Client002", "dbo", "Lookup", "Id"));
        Assert.Null(IdentityCapacityExclusionStore.Find(new[] { other }, ServerId, "Client002", "dbo", "Lookup", "Id"));
        Assert.Same(other, IdentityCapacityExclusionStore.Find(list, OtherServerId, "Anything", "dbo", "Lookup", "Id"));
        /* Each of the other three names must match. */
        Assert.Null(IdentityCapacityExclusionStore.Find(list, ServerId, "Sales", "dbo", "Lookup", "Id"));
        Assert.Null(IdentityCapacityExclusionStore.Find(list, ServerId, "Client002", "app", "Lookup", "Id"));
        Assert.Null(IdentityCapacityExclusionStore.Find(list, ServerId, "Client002", "dbo", "Orders", "Id"));
        Assert.Null(IdentityCapacityExclusionStore.Find(list, ServerId, "Client002", "dbo", "Lookup", "OtherId"));
        Assert.Null(IdentityCapacityExclusionStore.Find(list, ServerId, "Client002", "dbo", "Lookup", null));
        Assert.Null(IdentityCapacityExclusionStore.Find(Array.Empty<IdentityCapacityExclusion>(), ServerId, "Client002", "dbo", "Lookup", "Id"));
    }

    [Fact]
    public void AnExcludedColumn_KeepsItsTrueBand_ButCountsNoBand()
    {
        var excluded = Column("Client001", "Lookup", 91.0, Exclusion(1, null, "Client%"));
        Assert.True(excluded.IsExcluded);
        Assert.Equal(IdentityCapacityMath.BandCritical, excluded.Band);
        Assert.Null(excluded.CountedBand);

        var judged = Column("Sales", "Orders", 91.0);
        Assert.False(judged.IsExcluded);
        Assert.Equal(IdentityCapacityMath.BandCritical, judged.CountedBand);
    }

    [Theory]
    [InlineData("[dbo]", "dbo")]
    [InlineData("  Lookup ", "Lookup")]
    [InlineData("[ Client% ]", "Client%")]
    public void TheToolsNameCheck_TrimsAndDropsOnePairOfBrackets(string given, string expected)
    {
        Assert.Null(DarlingMcpIdentityCapacityExclusionTools.Name("table_name", given, out var name));
        Assert.Equal(expected, name);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("  ")]
    [InlineData("[]")]
    public void TheToolsNameCheck_RefusesAMissingName(string? given) =>
        Assert.Equal("schema_name is required.", DarlingMcpIdentityCapacityExclusionTools.Name("schema_name", given, out _));

    [Fact]
    public void TheToolsNameCheck_RefusesANameLongerThanASysname() =>
        Assert.NotNull(DarlingMcpIdentityCapacityExclusionTools.Name("column_name", new string('x', IdentityCapacityExclusionStore.MaxNameLength + 1), out _));

    [Fact]
    public void TheTwoWrites_AreWriteTools_NeverAgentTools_AndTheListIsARead()
    {
        foreach (var tool in new[] { "set_identity_capacity_exclusion", "remove_identity_capacity_exclusion" })
        {
            Assert.True(DarlingMcpWritePolicy.IsWrite(tool));
            Assert.Contains(tool, DarlingMcpWritePolicy.NeverAgentTools);
        }

        Assert.False(DarlingMcpWritePolicy.IsWrite("get_identity_capacity_exclusions"));
    }

    [Fact]
    public void TheViewerTab_ShowsAnExcludedColumnAsExcluded_WithItsReason_AndCountsItApart()
    {
        var read = new ViewerIdentityCapacityRead(ViewerIdentityCapacityRead.Data, null, new IdentityCapacityRead(
            new[]
            {
                Column("Client001", "Lookup", 93.0, Exclusion(1, null, "Client%", reason: "IDs assigned with IDENTITY_INSERT, gaps reused")),
                Column("Sales", "Orders", 74.5),
            },
            new[] { new IdentityScannedDatabase("Client001", T0), new IdentityScannedDatabase("Sales", T0) }));

        var rows = ViewerIdentityCapacityText.ColumnRows(read);
        Assert.Equal(ViewerIdentityCapacityText.ExcludedBand, rows[0].Band);
        Assert.Equal("IDs assigned with IDENTITY_INSERT, gaps reused", rows[0].Excluded);
        Assert.Equal("Warning", rows[1].Band);
        Assert.Equal("", rows[1].Excluded);
        Assert.StartsWith("Critical: 0   Warning: 1   Excluded: 1   Columns above 10 percent: 2   ", ViewerIdentityCapacityText.StatusLine(read), StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheAlert_DoesNotJudgeAnExcludedColumn_AndClearsWhenOnlyExcludedColumnsAreLeft()
    {
        var h = new DarlingSelfAlertTests.Harness { IdentityCapacityEnabled = true };
        var e = h.Build();
        var excluded = Column("Client001", "Lookup", 99.0, Exclusion(1, null, "Client%"));
        IdentityCapacityRead Read(params IdentityColumnFact[] columns) => new(columns, new[] { new IdentityScannedDatabase("Client001", T0), new IdentityScannedDatabase("Sales", T0) });

        /* Only the excluded column is at a bar: nothing fires. */
        await e.ApplyIdentityCapacityAsync(ServerId, Name, Read(excluded), Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        /* A judged column fires, and the detail never names the excluded one. */
        await e.ApplyIdentityCapacityAsync(ServerId, Name, Read(excluded, Column("Sales", "Orders", 74.5)), Ct);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(AlertSeverityLevel.Warning, fired.Severity);
        Assert.Contains("1 identity column", fired.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("Lookup", fired.DetailText, StringComparison.Ordinal);

        /* The judged column is excluded too: the alert clears with one row. */
        var nowExcluded = Column("Sales", "Orders", 74.5, Exclusion(2, ServerId, "Sales", table: "Orders"));
        await e.ApplyIdentityCapacityAsync(ServerId, Name, Read(excluded, nowExcluded), Ct);
        var cleared = Assert.Single(h.History.Records);
        Assert.Equal("Identity Capacity Cleared", cleared.MetricName);
    }
}

/// <summary>
/// #10154 over a real store: the V336 table, the three MCP tools, and every read that bands identity columns (the reader, <c>get_identity_capacity</c>,
/// the fleet tile and the Viewer card) applying the exclusions.
/// </summary>
[Collection("live-postgres")]
public sealed class IdentityCapacityExclusionLiveTests
{
    private const string DataServer = "darling-identity-excl-data";
    private const string OtherServer = "darling-identity-excl-other";
    private static readonly int DataId = ServerIdHelper.GetDeterministicHashCode(DataServer);
    private static readonly int OtherId = ServerIdHelper.GetDeterministicHashCode(OtherServer);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");
    private string _storeConnectionString = "";

    private async Task WithStoreAsync(Func<NpgsqlConnection, CancellationToken, Task> seed, Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the identity capacity exclusion live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        _storeConnectionString = scratch.ConnectionString;
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, DataId, DataServer, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, OtherId, OtherServer, ct);
        /* A server-scoped exclusion references the control plane's server row, as a threshold override does. */
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ($1, $2, 'h1'), ($3, $4, 'h2')", DataId, DataServer, OtherId, OtherServer);

        var bodySucceeded = false;
        try
        {
            await seed(connection, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static Task Marker(NpgsqlConnection c, CancellationToken ct, int serverId, string server, string database, DateTime at) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO collect.identity_capacity (collection_id, collection_time, server_id, server_name, database_name) VALUES ($1,$2,$3,$4,$5)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), serverId, server, database);

    private static Task Column(
        NpgsqlConnection c, CancellationToken ct, int serverId, string server, string database, string table, string type, int precision, string last, double percent, DateTime at) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.identity_capacity
(collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, column_name, data_type, type_precision, last_value, seed_value, increment_value, percent_used)
VALUES ($1,$2,$3,$4,$5,'dbo',$6,'Id',$7,$8,$9::numeric,1,1,$10)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), serverId, server, database, table, type, precision, last, percent);

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement;

    /// <summary>The FR's case: one smallint lookup column at 91 percent in every client database, beside real columns that still band.</summary>
    private static async Task SeedAsync(NpgsqlConnection c, CancellationToken ct, DateTime at)
    {
        foreach (var (id, server) in new[] { (DataId, DataServer), (OtherId, OtherServer) })
        {
            foreach (var database in new[] { "Client001", "Client002" })
            {
                await Marker(c, ct, id, server, database, at);
                await Column(c, ct, id, server, database, "Lookup", "smallint", 5, "29900", 91.2, at);
            }
        }

        await Marker(c, ct, DataId, DataServer, "Sales", at);
        await Column(c, ct, DataId, DataServer, "Sales", "Audit", "int", 10, "2000000000", 93.1, at);
        await Column(c, ct, DataId, DataServer, "Sales", "Warm", "int", 10, "1600000000", 74.5, at);
    }

    [Fact]
    public async Task AnEveryServerExclusionByLike_LeavesTheColumnOutOfTheCardTheTileAndTheSummary_AndTheToolShowsItExcluded()
    {
        var now = DateTime.UtcNow;
        await WithStoreAsync((c, ct) => SeedAsync(c, ct, now.AddHours(-1)), async (postgres, ct) =>
        {
            /* Before: the lookup column bands both servers critical. */
            var before = await DarlingFleetReader.ReadIdentityCapacityAsync(postgres, now, ct);
            Assert.Equal(4, before[DataId].ColumnsAtBar);
            Assert.Equal("critical", before[OtherId].WorstBand);

            var set = Parse(await DarlingMcpIdentityCapacityExclusionTools.SetIdentityCapacityExclusion(
                postgres, "client%", "[dbo]", "lookup", "ID", "IDs assigned with IDENTITY_INSERT, gaps reused", cancellationToken: ct));
            Assert.Equal("set", set.GetProperty("status").GetString());
            var exclusion = set.GetProperty("exclusion");
            Assert.Equal("all_servers", exclusion.GetProperty("scope").GetString());
            Assert.Equal("dbo", exclusion.GetProperty("schema").GetString());
            var id = exclusion.GetProperty("id").GetInt64();
            Assert.Equal("remove_identity_capacity_exclusion", set.GetProperty("undo").GetProperty("tool").GetString());

            /* The fleet tile: the other server has nothing left at a bar, the data server keeps Audit and Warm. */
            var after = await DarlingFleetReader.ReadIdentityCapacityAsync(postgres, now, ct);
            Assert.DoesNotContain(OtherId, after.Keys);
            Assert.Equal(2, after[DataId].ColumnsAtBar);
            Assert.Equal("critical", after[DataId].WorstBand);

            /* The Viewer card counts the same. */
            await using var viewer = new ViewerDataService(_storeConnectionString);
            var card = await viewer.GetIdentityCapacityCardAsync(DataId, now, ct);
            Assert.Equal(2, card!.ColumnsAtBar);
            Assert.Null(await viewer.GetIdentityCapacityCardAsync(OtherId, now, ct));

            /* The tool lists the excluded columns with their true band and the reason, and the summary leaves them out. */
            var root = Parse(await DarlingMcpIdentityCapacityTools.GetIdentityCapacity(postgres, DataServer, 168, null, null, 200, null, ct));
            var summary = root.GetProperty("summary");
            Assert.Equal(1, summary.GetProperty("critical").GetInt32());
            Assert.Equal(1, summary.GetProperty("warning").GetInt32());
            Assert.Equal(2, summary.GetProperty("excluded").GetInt32());
            Assert.Equal(4, summary.GetProperty("columns_above_10_percent").GetInt32());
            Assert.Equal(93.1, summary.GetProperty("worst_percent_used").GetDouble(), 1);
            var lookups = root.GetProperty("columns").EnumerateArray().Where(x => x.GetProperty("table").GetString() == "Lookup").ToList();
            Assert.Equal(2, lookups.Count);
            Assert.All(lookups, x =>
            {
                Assert.True(x.GetProperty("excluded").GetBoolean());
                Assert.Equal("critical", x.GetProperty("band").GetString());
                Assert.Equal(id, x.GetProperty("exclusion_id").GetInt64());
                Assert.Equal("IDs assigned with IDENTITY_INSERT, gaps reused", x.GetProperty("exclusion_reason").GetString());
            });
            Assert.False(root.GetProperty("columns").EnumerateArray().Single(x => x.GetProperty("table").GetString() == "Audit").GetProperty("excluded").GetBoolean());

            /* The other server is all excluded: the summary has no band left, but the columns are still listed. */
            var other = Parse(await DarlingMcpIdentityCapacityTools.GetIdentityCapacity(postgres, OtherServer, 168, null, null, 200, null, ct));
            Assert.Equal("ok", other.GetProperty("summary").GetProperty("worst_band").GetString());
            Assert.Equal(2, other.GetProperty("columns").GetArrayLength());
        });
    }

    [Fact]
    public async Task TheScopeIsOneRow_SetAgainIsUnchangedOrUpdated_AServerRowCoversOnlyItsServer_AndRemoveUndoes()
    {
        var now = DateTime.UtcNow;
        await WithStoreAsync((c, ct) => SeedAsync(c, ct, now.AddHours(-1)), async (postgres, ct) =>
        {
            var first = Parse(await DarlingMcpIdentityCapacityExclusionTools.SetIdentityCapacityExclusion(
                postgres, "Client%", "dbo", "Lookup", "Id", "reused", cancellationToken: ct));
            var id = first.GetProperty("exclusion").GetProperty("id").GetInt64();
            Assert.Equal("unchanged", Parse(await DarlingMcpIdentityCapacityExclusionTools.SetIdentityCapacityExclusion(
                postgres, "Client%", "dbo", "Lookup", "Id", "reused", cancellationToken: ct)).GetProperty("status").GetString());

            /* The same scope in another case is the same row: the reason is replaced, the undo puts the old one back. */
            var updated = Parse(await DarlingMcpIdentityCapacityExclusionTools.SetIdentityCapacityExclusion(
                postgres, "CLIENT%", "DBO", "LOOKUP", "ID", "reused, negative side too", set_by: "ops.oncall", cancellationToken: ct));
            Assert.Equal("updated", updated.GetProperty("status").GetString());
            Assert.Equal(id, updated.GetProperty("exclusion").GetProperty("id").GetInt64());
            Assert.Equal("ops.oncall", updated.GetProperty("exclusion").GetProperty("set_by").GetString());
            Assert.Equal("reused", updated.GetProperty("previous").GetProperty("reason").GetString());
            Assert.Equal("reused", updated.GetProperty("undo").GetProperty("arguments").GetProperty("reason").GetString());

            /* A row for one server covers only that server. */
            var audit = Parse(await DarlingMcpIdentityCapacityExclusionTools.SetIdentityCapacityExclusion(
                postgres, "Sales", "dbo", "Audit", "Id", "archive table, frozen", server_name: DataServer, cancellationToken: ct));
            Assert.Equal("server", audit.GetProperty("exclusion").GetProperty("scope").GetString());
            Assert.Equal(DataServer, audit.GetProperty("exclusion").GetProperty("server").GetString());
            var auditId = audit.GetProperty("exclusion").GetProperty("id").GetInt64();

            var forData = Parse(await DarlingMcpIdentityCapacityExclusionTools.GetIdentityCapacityExclusions(postgres, DataServer, ct));
            Assert.Equal(2, forData.GetProperty("count").GetInt32());
            var forOther = Parse(await DarlingMcpIdentityCapacityExclusionTools.GetIdentityCapacityExclusions(postgres, OtherServer, ct));
            Assert.Equal(id, Assert.Single(forOther.GetProperty("exclusions").EnumerateArray()).GetProperty("id").GetInt64());

            var read = await DarlingIdentityCapacityReader.ReadNewestScansAsync(postgres, DataId, DatabaseFilter.All, now.AddHours(-168), now, 30, cancellationToken: ct);
            Assert.Equal(new[] { "Warm" }, read.Columns.Where(x => !x.IsExcluded).Select(x => x.TableName).ToArray());
            Assert.Equal(auditId, read.Columns.Single(x => x.TableName == "Audit").Exclusion!.Id);

            /* Remove: the column is judged again, the undo sets it back, and a second remove changes nothing. */
            var removed = Parse(await DarlingMcpIdentityCapacityExclusionTools.RemoveIdentityCapacityExclusion(postgres, auditId, cancellationToken: ct));
            Assert.Equal("removed", removed.GetProperty("status").GetString());
            var undo = removed.GetProperty("undo");
            Assert.Equal("set_identity_capacity_exclusion", undo.GetProperty("tool").GetString());
            Assert.Equal(DataServer, undo.GetProperty("arguments").GetProperty("server_name").GetString());
            Assert.Equal("archive table, frozen", undo.GetProperty("arguments").GetProperty("reason").GetString());
            Assert.Equal("unchanged", Parse(await DarlingMcpIdentityCapacityExclusionTools.RemoveIdentityCapacityExclusion(postgres, auditId, cancellationToken: ct)).GetProperty("status").GetString());
            var again = await DarlingIdentityCapacityReader.ReadNewestScansAsync(postgres, DataId, DatabaseFilter.All, now.AddHours(-168), now, 30, cancellationToken: ct);
            Assert.False(again.Columns.Single(x => x.TableName == "Audit").IsExcluded);

            /* Refusals change nothing. */
            Assert.Equal("invalid", Parse(await DarlingMcpIdentityCapacityExclusionTools.SetIdentityCapacityExclusion(
                postgres, "Client%", "dbo", "Lookup", "Id", "  ", cancellationToken: ct)).GetProperty("status").GetString());
            Assert.Equal("invalid", Parse(await DarlingMcpIdentityCapacityExclusionTools.SetIdentityCapacityExclusion(
                postgres, "Client%", "dbo", "Lookup", "Id", "why", set_by: "bad name!", cancellationToken: ct)).GetProperty("status").GetString());
            Assert.Equal(1, Parse(await DarlingMcpIdentityCapacityExclusionTools.GetIdentityCapacityExclusions(postgres, null, ct)).GetProperty("count").GetInt32());
        });
    }

    [Fact]
    public async Task AServerRow_GoesWithItsServer()
    {
        var now = DateTime.UtcNow;
        await WithStoreAsync((c, ct) => SeedAsync(c, ct, now.AddHours(-1)), async (postgres, ct) =>
        {
            await IdentityCapacityExclusionStore.SetAsync(postgres, OtherId, "Client%", "dbo", "Lookup", "Id", "reused", "test", 30, ct);
            await IdentityCapacityExclusionStore.SetAsync(postgres, null, "Sales", "dbo", "Audit", "Id", "frozen", "test", 30, ct);
            await using (var command = postgres.CreateCommand("DELETE FROM config.config_monitored_servers WHERE server_id = $1"))
            {
                command.Parameters.AddWithValue(OtherId);
                await command.ExecuteNonQueryAsync(ct);
            }

            var left = Assert.Single(await IdentityCapacityExclusionStore.ReadAsync(postgres, null, 30, ct));
            Assert.Null(left.ServerId);
        });
    }
}
