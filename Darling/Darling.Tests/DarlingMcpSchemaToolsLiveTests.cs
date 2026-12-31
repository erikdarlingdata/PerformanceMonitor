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
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #7643 on a live store: the three schema history reads over versions written through <see cref="SchemaVersionStore.ApplyAsync"/>.
/// The current definition with its columns, indexes, constraints and triggers; the version that held at an instant and the oldest one with
/// a note before the history; a wide table paged under the response budget; the group's history read through a secondary; the change list
/// with its diff, login, paging and baseline switch; the searches over current rows only; the expression text under the masked keys; and a
/// server the collector never ran for.
/// </summary>
/* #1776 own-store: each test mints its own scratch database through ScratchPostgres. */
public sealed class DarlingMcpSchemaToolsLiveTests
{
    private const string Db = "SalesDb";
    private const string ServerName = "schema-srv";
    private static readonly DateTime s_t0 = TruncateToSeconds(DateTime.UtcNow.AddHours(-12));
    private static readonly int s_serverId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static readonly SchemaHistoryKey s_key = new(s_serverId, null, null);

    private static DateTime TruncateToSeconds(DateTime value) => new(value.Ticks - (value.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Utc);

    private static string Iso(DateTime value) => value.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture);

    private sealed record Store(NpgsqlConnection Connection, NpgsqlDataSource Source, string ConnectionString);

    private static async Task WithStoreAsync(Func<Store, CancellationToken, Task> body)
    {
        var ct = TestContext.Current.CancellationToken;
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the schema history MCP live tests.");
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            await DarlingMcpTestData.RegisterServerAsync(connection, s_serverId, ServerName, ct);
            await body(new Store(connection, source, scratch.ConnectionString), ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static SchemaObjectDefinition Table(
        int id, string name, string[] columns, string? schema = null, IReadOnlyList<SchemaConstraint>? constraints = null,
        IReadOnlyList<SchemaIndex>? indexes = null, IReadOnlyList<SchemaTrigger>? triggers = null, Func<int, string, SchemaColumn, SchemaColumn>? shape = null, string? pk = null)
    {
        return new SchemaObjectDefinition(
            id, schema ?? "dbo", name, 'U', s_t0,
            new SchemaTableProperties(null, null, false, null, null, null, "TABLE"), null,
            columns.Select((n, i) =>
            {
                var column = new SchemaColumn(i + 1, n, "int", 4, 10, 0, false, i == 0 ? 1m : null, i == 0 ? 1m : null, null, null, null, null, null, null, null);
                return shape is null ? column : shape(i, n, column);
            }).ToList(),
            indexes ?? new List<SchemaIndex> { new(1, "PK_" + (pk ?? name), "CLUSTERED", true, true, false, new[] { columns[0] }, Array.Empty<string>(), null, "NONE", false) },
            constraints ?? new List<SchemaConstraint> { new('P', "PK_" + (pk ?? name), null, Array.Empty<string>(), null, null, Array.Empty<string>(), null, null, false, false, false) },
            triggers ?? new List<SchemaTrigger>());
    }

    private static SchemaObjectDefinition View(int id, string name, string text)
    {
        return new SchemaObjectDefinition(
            id, "dbo", name, 'V', s_t0, null, new SchemaViewProperties(false, false, text),
            new List<SchemaColumn> { new(1, "Id", "int", 4, 10, 0, false, null, null, null, null, null, null, null, null, null) },
            new List<SchemaIndex>(), new List<SchemaConstraint>(), new List<SchemaTrigger>());
    }

    private static SchemaDatabaseWrite Write(
        IReadOnlyList<SchemaObjectDefinition> read, DateTime at, bool baseline = false, string by = "reconcile",
        IReadOnlyList<SchemaEvent>? attribution = null, SchemaHistoryKey? key = null, int server = 0)
    {
        var serverId = server == 0 ? s_serverId : server;
        var historyKey = key ?? s_key;
        return new SchemaDatabaseWrite(
            historyKey, serverId, Db, at, by, baseline, true, read, attribution ?? Array.Empty<SchemaEvent>(),
            new SchemaCaptureStateRow
            {
                ServerId = serverId,
                DatabaseName = Db,
                HistoryServerId = historyKey.ServerId,
                HistoryAgGroupId = historyKey.AgGroupId,
                LastCompleteReadAt = at,
                BaselineAt = baseline ? at : null
            })
        {
            OtherServerStampedSince = at.AddDays(-30)
        };
    }

    private static Task Baseline(Store s, CancellationToken ct, params SchemaObjectDefinition[] read) =>
        SchemaVersionStore.ApplyAsync(s.Connection, Write(read, s_t0, baseline: true, by: "baseline"), ct);

    private static async Task<JsonElement> Parse(Task<string> call)
    {
        var json = await call;
        Assert.False(McpHelpers.IsErrorEnvelope(json), json);
        using var doc = JsonDocument.Parse(json);
        return doc.RootElement.Clone();
    }

    private static Task<string> Definition(Store s, CancellationToken ct, string name, string? asOf = null, int offset = 0, int limit = 200, string? server = null, string database = Db) =>
        DarlingMcpSchemaTools.ReadObjectDefinition(s.Source, server ?? ServerName, database, name, asOf, offset, limit, ct);

    private static Task<string> Changes(
        Store s, CancellationToken ct, int hoursBack = 24, int limit = 50, int offset = 0, bool baseline = false, string? name = null, string? database = null, string? asOf = null) =>
        DarlingMcpSchemaTools.ReadSchemaChanges(s.Source, ServerName, database, name, hoursBack, asOf, baseline, limit, offset, ct);

    private static Task<string> Find(
        Store s, CancellationToken ct, string? database = Db, string? prefix = null, string? contains = null, string? column = null, string? references = null,
        string? text = null, int limit = 50, McpDataDetail detail = McpDataDetail.Full) =>
        DarlingMcpSchemaTools.FindSchemaObjects(
            s.Source, ServerName, database, prefix, contains, column, references, text, limit, detail, DarlingMcpSchemaTools.BudgetMilliseconds, DateTime.UtcNow, ct);

    private static Task<string> FindWithBudget(Store s, CancellationToken ct, int budgetMilliseconds, string text) =>
        DarlingMcpSchemaTools.FindSchemaObjects(
            s.Source, ServerName, Db, null, null, null, null, text, 50, McpDataDetail.Full, budgetMilliseconds, DateTime.UtcNow, ct);

    private static string[] Names(JsonElement array, string property) =>
        array.EnumerateArray().Select(e => e.GetProperty(property).GetString()!).ToArray();

    [Fact]
    public async Task GetObjectDefinition_Current_ReturnsColumnsIndexesConstraintsTriggers()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            var orders = Table(
                10, "Orders", new[] { "Id", "CustomerId", "Total" },
                constraints: new List<SchemaConstraint>
                {
                    new('P', "PK_Orders", null, Array.Empty<string>(), null, null, Array.Empty<string>(), null, null, false, false, false),
                    new('F', "FK_Orders_Customers", null, new[] { "CustomerId" }, "dbo", "Customers", new[] { "Id" }, "NO_ACTION", "CASCADE", false, true, false),
                    new('C', "CK_Orders_Total", "([Total]>(0))", Array.Empty<string>(), null, null, Array.Empty<string>(), null, null, false, false, false),
                },
                indexes: new List<SchemaIndex>
                {
                    new(1, "PK_Orders", "CLUSTERED", true, true, false, new[] { "Id" }, Array.Empty<string>(), null, "NONE", false),
                    new(2, "IX_Orders_Customer", "NONCLUSTERED", false, false, false, new[] { "CustomerId", "Total DESC" }, new[] { "Id" }, "([Total]>(0))", "PAGE", false),
                },
                triggers: new List<SchemaTrigger> { new("trg_Orders_Audit", false, "INSERT,UPDATE") },
                shape: (i, n, c) => n == "Total" ? c with { TypeName = "decimal", Precision = 18, Scale = 2, DefaultName = "DF_Orders_Total", DefaultDefinition = "((0))" } : c);
            await Baseline(s, ct, orders);

            var answer = await Parse(Definition(s, ct, "dbo.Orders"));

            Assert.Equal(ServerName, answer.GetProperty("server").GetString());
            Assert.Equal(Db, answer.GetProperty("database_name").GetString());
            Assert.False(answer.GetProperty("resolved_from_ag").GetBoolean());
            Assert.Equal("current", answer.GetProperty("state").GetString());
            Assert.Equal("Orders", answer.GetProperty("object").GetProperty("name").GetString());
            Assert.Equal("table", answer.GetProperty("object").GetProperty("type").GetString());
            Assert.Equal("baseline", answer.GetProperty("version").GetProperty("change_kind").GetString());
            Assert.Equal(1, answer.GetProperty("versions_kept").GetInt32());
            Assert.NotNull(answer.GetProperty("history_starts_at").GetString());
            Assert.Equal(3, answer.GetProperty("columns_returned").GetInt32());
            Assert.False(answer.GetProperty("columns_has_more").GetBoolean());
            var columns = answer.GetProperty("columns");
            Assert.Equal(new[] { "Id", "CustomerId", "Total" }, Names(columns, "name"));
            Assert.Equal("1", columns[0].GetProperty("identity_seed").GetString());
            Assert.Equal("decimal", columns[2].GetProperty("type_name").GetString());
            Assert.Equal("((0))", columns[2].GetProperty("default_definition").GetString());
            var indexes = answer.GetProperty("indexes");
            Assert.Equal(new[] { "PK_Orders", "IX_Orders_Customer" }, Names(indexes, "name"));
            Assert.Equal(new[] { "CustomerId", "Total DESC" }, indexes[1].GetProperty("key_columns").EnumerateArray().Select(e => e.GetString()).ToArray());
            Assert.Equal("Id", indexes[1].GetProperty("included_columns")[0].GetString());
            Assert.Equal("([Total]>(0))", indexes[1].GetProperty("filter_definition").GetString());
            var constraints = answer.GetProperty("constraints");
            Assert.Equal(new[] { "check", "foreign_key", "primary_key" }, Names(constraints, "kind"));
            Assert.Equal("([Total]>(0))", constraints[0].GetProperty("check_definition").GetString());
            Assert.Equal("Customers", constraints[1].GetProperty("referenced_table").GetString());
            Assert.Equal("CASCADE", constraints[1].GetProperty("update_action").GetString());
            Assert.True(constraints[1].GetProperty("is_not_trusted").GetBoolean());
            Assert.Equal("trg_Orders_Audit", answer.GetProperty("triggers")[0].GetProperty("name").GetString());
            Assert.Equal("INSERT,UPDATE", answer.GetProperty("triggers")[0].GetProperty("events").GetString());

            var bare = await Parse(Definition(s, ct, "orders"));
            Assert.Equal("Orders", bare.GetProperty("object").GetProperty("name").GetString());
        });
    }

    [Fact]
    public async Task GetObjectDefinition_AsOf_ReturnsThatVersion()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id", "Total" }));
            await SchemaVersionStore.ApplyAsync(s.Connection, Write(new[] { Table(10, "Orders", new[] { "Id", "Total", "Note" }) }, s_t0.AddHours(2), by: "xe_event"), ct);

            var early = await Parse(Definition(s, ct, "dbo.Orders", asOf: Iso(s_t0.AddHours(1))));
            var late = await Parse(Definition(s, ct, "dbo.Orders", asOf: Iso(s_t0.AddHours(3))));
            var now = await Parse(Definition(s, ct, "dbo.Orders"));

            Assert.Equal(new[] { "Id", "Total" }, Names(early.GetProperty("columns"), "name"));
            Assert.Equal("as_of", early.GetProperty("state").GetString());
            Assert.Equal("baseline", early.GetProperty("version").GetProperty("change_kind").GetString());
            Assert.Equal(new[] { "Id", "Total", "Note" }, Names(late.GetProperty("columns"), "name"));
            Assert.Equal("altered", late.GetProperty("version").GetProperty("change_kind").GetString());
            Assert.Equal(new[] { "Id", "Total", "Note" }, Names(now.GetProperty("columns"), "name"));
            Assert.Equal(2, now.GetProperty("versions_kept").GetInt32());
        });
    }

    [Fact]
    public async Task GetObjectDefinition_AsOfBeforeHistory_ReturnsOldestWithNote()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id", "Total" }));
            await SchemaVersionStore.ApplyAsync(s.Connection, Write(new[] { Table(10, "Orders", new[] { "Id", "Total", "Note" }) }, s_t0.AddHours(2), by: "xe_event"), ct);

            var answer = await Parse(Definition(s, ct, "dbo.Orders", asOf: Iso(s_t0.AddDays(-30))));

            Assert.Equal(new[] { "Id", "Total" }, Names(answer.GetProperty("columns"), "name"));
            Assert.Equal("baseline", answer.GetProperty("version").GetProperty("change_kind").GetString());
            Assert.Contains("before the history", answer.GetProperty("note").GetString(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task GetObjectDefinition_AsOfBeforeTheObjectWasCreated_IsEmpty()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id" }));
            await SchemaVersionStore.ApplyAsync(
                s.Connection, Write(new[] { Table(10, "Orders", new[] { "Id" }), Table(12, "Returns", new[] { "Id" }) }, s_t0.AddHours(2), by: "xe_event"), ct);

            using var answer = JsonDocument.Parse(await Definition(s, ct, "dbo.Returns", asOf: Iso(s_t0.AddHours(1))));

            /* Retention may have removed an older line of the same name, so the answer says what is kept, not that nothing existed. */
            Assert.Equal("empty", answer.RootElement.GetProperty("status").GetString());
            var message = answer.RootElement.GetProperty("message").GetString();
            Assert.Contains("No kept version holds at as_of", message, StringComparison.Ordinal);
            Assert.Contains("its creation at", message, StringComparison.Ordinal);
            Assert.DoesNotContain("did not exist", message, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task GetObjectDefinition_NonAsciiViewText_IsCutOnATextElementWithinTheBudget()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            /* A surrogate pair, then a letter with a combining accent: text elements of two UTF-16 units each, every one JSON-escaped. */
            var body = string.Concat(Enumerable.Repeat("\U0001F600é", 200_000));
            await Baseline(s, ct, View(21, "WideView", body));

            var json = await Definition(s, ct, "dbo.WideView");
            var properties = (await Parse(Task.FromResult(json))).GetProperty("properties");
            var cut = properties.GetProperty("view_definition").GetString()!;

            Assert.True(json.Length < McpResponseBudget.DefaultBytes, json.Length.ToString(System.Globalization.CultureInfo.InvariantCulture));
            Assert.True(properties.GetProperty("view_definition_truncated").GetBoolean());
            Assert.Equal(body.Length, properties.GetProperty("view_definition_length").GetInt32());
            Assert.NotEmpty(cut);
            Assert.StartsWith(cut, body, StringComparison.Ordinal);
            Assert.Contains(cut.Length, System.Globalization.StringInfo.ParseCombiningCharacters(body[..(cut.Length + 4)]));
            Assert.True(
                System.Text.Encoding.UTF8.GetByteCount(JsonSerializer.Serialize(cut, McpHelpers.JsonOptions)) <= DarlingMcpSchemaTools.MaxViewDefinitionJsonBytes);
        });
    }

    [Fact]
    public async Task GetObjectDefinition_HugeViewText_IsCutToTheBudgetAndSaysSo()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            var body = "SELECT 1 AS Id /*" + new string('x', 2_000_000) + "*/";
            await Baseline(s, ct, View(20, "BigView", body));

            var json = await Definition(s, ct, "dbo.BigView");
            var answer = await Parse(Task.FromResult(json));

            Assert.True(json.Length < McpResponseBudget.DefaultBytes, json.Length.ToString(System.Globalization.CultureInfo.InvariantCulture));
            var properties = answer.GetProperty("properties");
            Assert.True(properties.GetProperty("view_definition_truncated").GetBoolean());
            Assert.Equal(body.Length, properties.GetProperty("view_definition_length").GetInt32());
            Assert.StartsWith("SELECT 1 AS Id", properties.GetProperty("view_definition").GetString(), StringComparison.Ordinal);
            Assert.Equal(new[] { "Id" }, Names(answer.GetProperty("columns"), "name"));
        });
    }

    [Fact]
    public async Task GetObjectDefinition_DroppedObject_AnswersItsLastDefinitionWithDroppedAt()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id", "Total" }), Table(11, "Customers", new[] { "Id" }));
            await SchemaVersionStore.ApplyAsync(s.Connection, Write(new[] { Table(11, "Customers", new[] { "Id" }) }, s_t0.AddHours(2)), ct);

            var answer = await Parse(Definition(s, ct, "dbo.Orders"));

            Assert.Equal("dropped", answer.GetProperty("state").GetString());
            Assert.NotNull(answer.GetProperty("dropped_at").GetString());
            Assert.Equal(new[] { "Id", "Total" }, Names(answer.GetProperty("columns"), "name"));
        });
    }

    [Fact]
    public async Task GetObjectDefinition_AmbiguousBareName_IsRefused()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id" }), Table(12, "Orders", new[] { "Id" }, schema: "sales"));

            using var refused = JsonDocument.Parse(await Definition(s, ct, "Orders"));
            Assert.Equal("invalid", refused.RootElement.GetProperty("status").GetString());
            Assert.Equal("object_name", refused.RootElement.GetProperty("hints").GetProperty("parameter").GetString());
            Assert.Contains("dbo.Orders, sales.Orders", refused.RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);

            var qualified = await Parse(Definition(s, ct, "sales.Orders"));
            Assert.Equal("sales", qualified.GetProperty("object").GetProperty("schema").GetString());
        });
    }

    [Fact]
    public async Task GetObjectDefinition_WideTable_PagesColumnsUnderBudget()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            var names = Enumerable.Range(1, 600).Select(i => "Column_" + i.ToString("D4") + "_" + new string('x', 60)).ToArray();
            await Baseline(s, ct, Table(10, "Wide", names));

            var seen = new List<string>();
            var offset = 0;
            var pages = 0;
            while (true)
            {
                var json = await Definition(s, ct, "dbo.Wide", offset: offset, limit: 600);
                Assert.True(Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes, "a page is under the response budget");
                using var doc = JsonDocument.Parse(json);
                var page = doc.RootElement;
                seen.AddRange(Names(page.GetProperty("columns"), "name"));
                Assert.Equal(600, page.GetProperty("column_count").GetInt32());
                Assert.Equal(page.GetProperty("columns").GetArrayLength(), page.GetProperty("columns_returned").GetInt32());
                pages++;
                if (!page.GetProperty("columns_has_more").GetBoolean())
                {
                    Assert.Equal(JsonValueKind.Null, page.GetProperty("next_column_offset").ValueKind);
                    break;
                }

                Assert.True(page.GetProperty("truncated").GetBoolean());
                Assert.Contains("response budget", page.GetProperty("budget_note").GetString(), StringComparison.Ordinal);
                offset = page.GetProperty("next_column_offset").GetInt32();
                Assert.Equal(seen.Count, offset);
            }

            Assert.True(pages > 1, "600 wide columns do not fit one page");
            Assert.Equal(names, seen.ToArray());
        });
    }

    /// <summary>#13456: the indexes alone fill an answer, and paging still reads every column, with the indexes left out counted.</summary>
    [Fact]
    public async Task GetObjectDefinition_IndexesFillTheAnswer_EveryColumnIsStillPagedTo()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            var names = Enumerable.Range(1, 60).Select(i => "Column_" + i.ToString("D2", System.Globalization.CultureInfo.InvariantCulture)).ToArray();
            var indexes = Enumerable.Range(1, 150)
                .Select(i => new SchemaIndex(i, "IX_" + i.ToString("D3", System.Globalization.CultureInfo.InvariantCulture), "NONCLUSTERED", false, false, false, names.Take(4).ToArray(), Array.Empty<string>(), null, "NONE", false))
                .ToList();
            await Baseline(s, ct, Table(10, "Indexed", names, indexes: indexes));

            var seen = new List<string>();
            int? offset = 0;
            while (offset is int from)
            {
                var json = await Definition(s, ct, "dbo.Indexed", offset: from);
                Assert.True(Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes, "a page is under the response budget");
                var page = await Parse(Task.FromResult(json));
                Assert.NotEqual(0, page.GetProperty("columns_returned").GetInt32());
                seen.AddRange(Names(page.GetProperty("columns"), "name"));
                Assert.True(page.GetProperty("truncated").GetBoolean());
                Assert.Equal(150, page.GetProperty("index_count").GetInt32());
                Assert.Equal(150, page.GetProperty("indexes").GetArrayLength() + page.GetProperty("indexes_left_out").GetInt32());
                Assert.Equal(1, page.GetProperty("constraints_left_out").GetInt32());
                offset = page.GetProperty("next_column_offset") is { ValueKind: JsonValueKind.Number } next ? next.GetInt32() : null;
            }

            Assert.Equal(names, seen.ToArray());

            /* The note names the call that lists every index and constraint. */
            var last = await Parse(Definition(s, ct, "dbo.Indexed", offset: 40));
            var named = System.Text.RegularExpressions.Regex.Matches(last.GetProperty("budget_note").GetString()!, @"column_offset (\d+)");
            var without = await Parse(Definition(s, ct, "dbo.Indexed", offset: int.Parse(named[^1].Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture)));
            Assert.Equal(indexes.Select(i => i.Name).ToArray(), Names(without.GetProperty("indexes"), "name").ToArray());
            Assert.Equal(1, without.GetProperty("constraints").GetArrayLength());
            Assert.False(without.GetProperty("truncated").GetBoolean());
        });
    }

    [Fact]
    public async Task GetObjectDefinition_FromSecondary_ResolvesToAgHistory()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            var secondary = ServerIdHelper.GetDeterministicHashCode("schema-secondary");
            await DarlingMcpTestData.RegisterServerAsync(s.Connection, secondary, "schema-secondary", ct);
            var group = Guid.NewGuid();
            var agKey = new SchemaHistoryKey(null, group, "SalesAg");
            await SchemaVersionStore.ApplyAsync(s.Connection, Write(new[] { Table(10, "Orders", new[] { "Id", "Total" }) }, s_t0, baseline: true, by: "baseline", key: agKey), ct);
            /* The secondary has only its server row (it is never tracked) and the group the AG collector saw its database in. */
            await SchemaCaptureStateStore.SaveAsync(s.Connection, new SchemaCaptureStateRow { ServerId = secondary, DatabaseName = string.Empty, LastSeenInScopeAt = s_t0 }, ct);
            await DarlingMcpTestData.ExecAsync(
                s.Connection, ct,
                "INSERT INTO ag_database_replica_states (collection_id, collection_time, server_id, server_name, ag_name, database_name, group_id) VALUES ($1,$2,$3,$4,$5,$6,$7)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-5)), secondary, "schema-secondary", "SalesAg", Db, group.ToString("D"));

            var viaSecondary = await Parse(Definition(s, ct, "dbo.Orders", server: "schema-secondary", database: Db.ToLowerInvariant()));
            var viaPrimary = await Parse(Definition(s, ct, "dbo.Orders"));

            Assert.True(viaSecondary.GetProperty("resolved_from_ag").GetBoolean());
            Assert.Equal("SalesAg", viaSecondary.GetProperty("ag_name").GetString());
            Assert.Equal(Db, viaSecondary.GetProperty("database_name").GetString());
            Assert.Equal(new[] { "Id", "Total" }, Names(viaSecondary.GetProperty("columns"), "name"));
            Assert.True(viaPrimary.GetProperty("resolved_from_ag").GetBoolean());

            var changes = await Parse(DarlingMcpSchemaTools.ReadSchemaChanges(s.Source, "schema-secondary", null, null, 24, null, true, 50, 0, ct));
            Assert.True(changes.GetProperty("resolved_from_ag").GetBoolean());
            Assert.Equal(1, changes.GetProperty("changes_returned").GetInt32());
        });
    }

    /// <summary>#13444: of two databases that differ by case alone, the exact spelling answers, in the state rows and in the group sightings.</summary>
    [Fact]
    public async Task GetObjectDefinition_NamesThatDifferByCase_TheExactOneAnswers()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            var lower = Db.ToLowerInvariant();
            var upper = Db.ToUpperInvariant();
            foreach (var name in new[] { Db, lower })
            {
                var write = Write(new[] { Table(10, "Orders", new[] { "Id", "In_" + name }) }, s_t0, baseline: true, by: "baseline");
                await SchemaVersionStore.ApplyAsync(s.Connection, write with { DatabaseName = name, NewState = write.NewState with { DatabaseName = name } }, ct);
            }

            /* The third spelling is only a group's: it is exact there, so the state rows that match ignoring case do not answer. */
            var agKey = new SchemaHistoryKey(null, Guid.NewGuid(), "SalesAg");
            var other = ServerIdHelper.GetDeterministicHashCode("schema-primary");
            var group = Write(new[] { Table(10, "Orders", new[] { "Id", "In_" + upper }) }, s_t0, baseline: true, by: "baseline", key: agKey, server: other);
            await SchemaVersionStore.ApplyAsync(s.Connection, group with { DatabaseName = upper, NewState = group.NewState with { DatabaseName = upper } }, ct);
            await DarlingMcpTestData.ExecAsync(
                s.Connection, ct,
                "INSERT INTO ag_database_replica_states (collection_id, collection_time, server_id, server_name, ag_name, database_name, group_id) VALUES ($1,$2,$3,$4,$5,$6,$7)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-5)), s_serverId, ServerName, "SalesAg", upper, agKey.AgGroupId!.Value.ToString("D"));

            foreach (var name in new[] { Db, lower, upper })
            {
                var answer = await Parse(Definition(s, ct, "dbo.Orders", database: name));
                Assert.Equal(name, answer.GetProperty("database_name").GetString());
                Assert.Contains("In_" + name, Names(answer.GetProperty("columns"), "name"));
            }
        });
    }

    /// <summary>#13907: a server of a group without a cluster finds the history under the database's id in the group once the primary writes it
    /// there, also a former primary whose own state still names the group's id. Until then the history under the group's id answers.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Resolve_GroupWhoseIdIsOnlyItsName_FollowsTheHistoryToTheDatabasesId(bool wasPrimary)
    {
        await WithStoreAsync(async (s, ct) =>
        {
            var secondary = ServerIdHelper.GetDeterministicHashCode("schema-secondary");
            var hash = Guid.Parse("E4C24E50-B99A-4E5B-2E43-5AE8604A0E56");
            var (older, current) = (Guid.NewGuid(), Guid.NewGuid());
            await DarlingMcpTestData.ExecAsync(
                s.Connection, ct,
                "INSERT INTO ag_database_replica_states (collection_id, collection_time, server_id, server_name, ag_name, database_name, group_id) VALUES ($1,$2,$3,$4,$5,$6,$7)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-5)), secondary, "schema-secondary", "AGX", Db, hash.ToString("D"));

            await SchemaCaptureStateStore.SaveAsync(s.Connection, new SchemaCaptureStateRow { ServerId = secondary, DatabaseName = string.Empty, LastSeenInScopeAt = s_t0 }, ct);
            if (wasPrimary)
            {
                await SchemaCaptureStateStore.SaveAsync(
                    s.Connection, new SchemaCaptureStateRow { ServerId = secondary, DatabaseName = Db, HistoryAgGroupId = hash, WasPrimary = true, LastSeenInScopeAt = s_t0 }, ct);
            }

            async Task<Guid?> GroupAsync() =>
                Assert.Single((await SchemaHistoryKeyResolver.ResolveAsync(s.Connection, secondary, Db, DateTime.UtcNow, ct)).Keys).AgGroupId;

            Task WriteAsync(Guid group) => SchemaVersionStore.ApplyAsync(
                s.Connection, Write(new[] { Table(10, "Orders", new[] { "Id" }) }, s_t0, baseline: true, by: "baseline", key: new SchemaHistoryKey(null, group, "AGX")), ct);

            await WriteAsync(hash);
            Assert.Equal(hash, await GroupAsync());

            foreach (var (id, hoursAgo) in new[] { (older, 30), (current, 1) })
            {
                await DarlingMcpTestData.ExecAsync(
                    s.Connection, ct,
                    "INSERT INTO collect.database_protection (collection_id, collection_time, server_id, server_name, database_name, group_database_id) VALUES ($1,$2,$3,$4,$5,$6)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DateTime.UtcNow.AddHours(-hoursAgo)), secondary, "schema-secondary", Db, id);
            }

            Assert.Equal(hash, await GroupAsync());

            await WriteAsync(current);
            Assert.Equal(current, await GroupAsync());
            var all = await SchemaHistoryKeyResolver.ResolveAsync(s.Connection, secondary, null, DateTime.UtcNow, ct);
            Assert.Equal(new Guid?[] { null, current }, all.Keys.Select(k => k.AgGroupId));

            /* A database with no history at all, such as an empty one, does not bring the group's id back. */
            await DarlingMcpTestData.ExecAsync(s.Connection, ct, "UPDATE collect.schema_objects SET database_name = 'Another'");
            Assert.Equal(current, await GroupAsync());
        });
    }

    /// <summary>An availability group dropped and recreated within the week leaves two group ids for one database: the newest sighting wins.</summary>
    [Fact]
    public async Task AgMemberships_NewestSightingFirst()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            var secondary = ServerIdHelper.GetDeterministicHashCode("schema-secondary");
            var oldGroup = Guid.NewGuid();
            var newGroup = Guid.NewGuid();
            foreach (var (group, ago) in new[] { (oldGroup, TimeSpan.FromDays(3)), (newGroup, TimeSpan.FromMinutes(5)), (oldGroup, TimeSpan.FromDays(4)) })
            {
                await DarlingMcpTestData.ExecAsync(
                    s.Connection, ct,
                    "INSERT INTO ag_database_replica_states (collection_id, collection_time, server_id, server_name, ag_name, database_name, group_id) VALUES ($1,$2,$3,$4,$5,$6,$7)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DateTime.UtcNow - ago), secondary, "schema-secondary", "SalesAg", Db, group.ToString("D"));
            }

            for (var i = 0; i < 5; i++)
            {
                var memberships = await SchemaHistoryReader.ReadAgMembershipsAsync(s.Connection, secondary, Db, DateTime.UtcNow, ct);
                Assert.Equal(new[] { newGroup, oldGroup }, memberships.Select(m => m.GroupId).ToArray());
            }
        });
    }

    /// <summary>In a case-sensitive database dbo.Orders and dbo.orders are two tables: the name as typed picks its own, and a spelling that
    /// matches neither exactly is refused as ambiguous.</summary>
    [Fact]
    public async Task GetObjectDefinition_NamesDifferingOnlyByCase_PrefersTheExactCase()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id", "Total" }), Table(11, "orders", new[] { "Id" }, pk: "orders_lower"));

            Assert.Equal(10, (await Parse(Definition(s, ct, "dbo.Orders"))).GetProperty("object").GetProperty("object_id").GetInt32());
            Assert.Equal(11, (await Parse(Definition(s, ct, "dbo.orders"))).GetProperty("object").GetProperty("object_id").GetInt32());
            Assert.Equal(11, (await Parse(Definition(s, ct, "orders"))).GetProperty("object").GetProperty("object_id").GetInt32());

            using var ambiguous = JsonDocument.Parse(await Definition(s, ct, "dbo.ORDERS"));
            Assert.Contains("more than one object", ambiguous.RootElement.ToString(), StringComparison.Ordinal);
        });
    }

    /// <summary>#13608: two databases that differ by case alone. The exact name wins, also when only the group's rows hold it, and a name that
    /// matches neither exactly still finds the tracked one.</summary>
    [Fact]
    public async Task GetObjectDefinition_DatabasesDifferingOnlyByCase_PrefersTheExactName()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await SchemaCaptureStateStore.SaveAsync(s.Connection, new SchemaCaptureStateRow { ServerId = s_serverId, DatabaseName = "SALESDB", HistoryServerId = s_serverId, LastSeenInScopeAt = s_t0 }, ct);

            var group = Guid.NewGuid();
            await DarlingMcpTestData.ExecAsync(
                s.Connection, ct,
                "INSERT INTO ag_database_replica_states (collection_id, collection_time, server_id, server_name, ag_name, database_name, group_id) VALUES ($1,$2,$3,$4,$5,$6,$7)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-5)), s_serverId, ServerName, "SalesAg", "salesdb", group.ToString("D"));
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id" }));

            async Task<(string? Database, Guid? Group)> ResolveAsync(string name)
            {
                var found = await SchemaHistoryKeyResolver.ResolveAsync(s.Connection, s_serverId, name, DateTime.UtcNow, ct);
                return (found.Database, found.Keys[0].AgGroupId);
            }

            Assert.Equal((Db, null), await ResolveAsync(Db));
            Assert.Equal(("SALESDB", null), await ResolveAsync("SALESDB"));
            Assert.Equal(("salesdb", group), await ResolveAsync("salesdb"));
            Assert.Null((await ResolveAsync("SalesDB")).Group);
        });
    }

    /// <summary>One object renamed only by case, then dropped, is one history line: asking for it by any case answers it, not "ambiguous".</summary>
    [Fact]
    public async Task GetObjectDefinition_ObjectRenamedByCaseThenDropped_AnswersItsOwnHistory()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id", "Total" }));
            var renamed = new[] { new SchemaEvent("module_end", 1, s_t0.AddHours(1), Db, null, null, null, "sp_rename", "renamer", "RenameApp", "rename-host", null) };
            await SchemaVersionStore.ApplyAsync(
                s.Connection, Write(new[] { Table(10, "ORDERS", new[] { "Id", "Total" }, pk: "Orders") }, s_t0.AddHours(1), attribution: renamed), ct);
            var dropped = new[] { new SchemaEvent("object_deleted", 2, s_t0.AddHours(2), Db, 10, 8277, null, null, "dropper", "DropApp", "drop-host", null) };
            await SchemaVersionStore.ApplyAsync(s.Connection, Write(Array.Empty<SchemaObjectDefinition>(), s_t0.AddHours(2), attribution: dropped), ct);

            var answer = await Parse(Definition(s, ct, "dbo.orders"));

            Assert.Equal(10, answer.GetProperty("object").GetProperty("object_id").GetInt32());
            Assert.Equal("dropped", answer.GetProperty("state").GetString());
            Assert.Equal("ORDERS", answer.GetProperty("object").GetProperty("name").GetString());
        });
    }

    [Fact]
    public async Task GetSchemaChanges_ListsAlteredRenamedDroppedWithDiffAndLogin()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id", "Total" }), Table(11, "Customers", new[] { "Id" }), Table(12, "Archive", new[] { "Id" }));
            var altered = new[] { new SchemaEvent("object_altered", 1, s_t0.AddHours(1), Db, 10, 8277, null, null, "dev_login", "DevApp", "dev-host", null) };
            await SchemaVersionStore.ApplyAsync(
                s.Connection,
                Write(new[] { Table(10, "Orders", new[] { "Id", "Total", "Note" }), Table(11, "Customers", new[] { "Id" }), Table(12, "Archive", new[] { "Id" }) }, s_t0.AddHours(1), by: "xe_event", attribution: altered),
                ct);
            var renamed = new[] { new SchemaEvent("module_end", 2, s_t0.AddHours(2), Db, null, null, null, "sp_rename", "renamer", "RenameApp", "rename-host", null) };
            await SchemaVersionStore.ApplyAsync(
                s.Connection,
                Write(new[] { Table(10, "Orders", new[] { "Id", "Total", "Note" }), Table(11, "Clients", new[] { "Id" }, pk: "Customers"), Table(12, "Archive", new[] { "Id" }) }, s_t0.AddHours(2), attribution: renamed),
                ct);
            var dropped = new[] { new SchemaEvent("object_deleted", 3, s_t0.AddHours(3), Db, 12, 8277, null, null, "dropper", "DropApp", "drop-host", null) };
            await SchemaVersionStore.ApplyAsync(
                s.Connection,
                Write(new[] { Table(10, "Orders", new[] { "Id", "Total", "Note" }), Table(11, "Clients", new[] { "Id" }, pk: "Customers") }, s_t0.AddHours(3), attribution: dropped),
                ct);

            var answer = await Parse(Changes(s, ct));

            Assert.Equal(3, answer.GetProperty("changes_returned").GetInt32());
            Assert.False(answer.GetProperty("has_more").GetBoolean());
            var rows = answer.GetProperty("changes");
            Assert.Equal(new[] { "dropped", "renamed", "altered" }, Names(rows, "change_kind"));

            var drop = rows[0];
            Assert.Equal("Archive", drop.GetProperty("name").GetString());
            Assert.Equal("dropper", drop.GetProperty("login").GetString());
            Assert.Equal("drop-host", drop.GetProperty("host_name").GetString());
            Assert.Equal("Id", drop.GetProperty("diff").GetProperty("columns_removed")[0].GetString());
            Assert.Contains("PK_Archive", drop.GetProperty("diff").GetProperty("constraints_removed").EnumerateArray().Select(e => e.GetString()), StringComparer.Ordinal);

            var rename = rows[1];
            Assert.Equal("Clients", rename.GetProperty("name").GetString());
            Assert.Equal("renamer", rename.GetProperty("login").GetString());
            Assert.Equal("dbo.Customers", rename.GetProperty("diff").GetProperty("renamed").GetProperty("from").GetString());
            Assert.Equal("dbo.Clients", rename.GetProperty("diff").GetProperty("renamed").GetProperty("to").GetString());

            var alter = rows[2];
            Assert.Equal("Orders", alter.GetProperty("name").GetString());
            Assert.Equal("xe_event", alter.GetProperty("detected_by").GetString());
            Assert.Equal("dev_login", alter.GetProperty("login").GetString());
            Assert.Equal("DevApp", alter.GetProperty("application").GetString());
            Assert.Equal("Note", alter.GetProperty("diff").GetProperty("columns_added")[0].GetString());
            Assert.False(alter.GetProperty("diff").TryGetProperty("columns_removed", out _));

            var one = await Parse(Changes(s, ct, name: "dbo.orders"));
            Assert.Equal(new[] { "altered" }, Names(one.GetProperty("changes"), "change_kind"));
        });
    }

    /// <summary>
    /// sp_rename T, T_old and CREATE TABLE T inside one pass: the new T is created, and its change is not diffed against the old table
    /// that held the name. The rename keeps its own line by object id.
    /// </summary>
    [Fact]
    public async Task GetSchemaChanges_ANewTableTakingARenamedTablesName_IsNotDiffedAgainstIt()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id", "Total" }));
            await SchemaVersionStore.ApplyAsync(
                s.Connection,
                Write(new[] { Table(10, "Orders_old", new[] { "Id", "Total" }, pk: "Orders"), Table(11, "Orders", new[] { "OrderId" }, pk: "Orders2") }, s_t0.AddHours(1)),
                ct);

            var rows = await SchemaHistoryReader.ReadChangesAsync(
                s.Connection, [s_key], Db, null, null, s_t0.AddMinutes(30), s_t0.AddHours(2), false, 10, 0, ct);

            var created = Assert.Single(rows, r => r.ChangeKind == "created");
            Assert.Equal(11, created.ObjectId);
            Assert.Null(created.PreviousVersionId);
            var renamed = Assert.Single(rows, r => r.ChangeKind == "renamed");
            Assert.NotNull(renamed.PreviousVersionId);
        });
    }

    [Fact]
    public async Task GetSchemaChanges_ExcludesBaselineByDefault()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id" }));

            using var none = JsonDocument.Parse(await Changes(s, ct));
            Assert.Equal("unavailable", none.RootElement.GetProperty("status").GetString());
            Assert.Contains("nothing was watched", none.RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);

            var withBaseline = await Parse(Changes(s, ct, baseline: true));
            Assert.Equal(new[] { "baseline" }, Names(withBaseline.GetProperty("changes"), "change_kind"));
            Assert.Equal(JsonValueKind.Null, withBaseline.GetProperty("changes")[0].GetProperty("diff").ValueKind);
        });
    }

    /// <summary>#12948: the plain sentence is for a range the collector watched to the end. Else the message says what was watched.</summary>
    [Theory]
    [InlineData(0, "SUCCESS", null)]
    [InlineData(12, "SUCCESS", "was watched, and nothing was found in it.")]
    [InlineData(0, "ERROR", "no run succeeded")]
    public async Task GetSchemaChanges_EmptyAnswer_SaysWhatWasWatched(int stoppedHoursAgo, string status, string? says)
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id" }));
            await DarlingMcpTestData.ExecAsync(s.Connection, ct, "UPDATE servers SET created_date = $2 WHERE server_id = $1",
                s_serverId, DarlingMcpTestData.Naive(DateTime.UtcNow.AddDays(-30)));
            for (var minutes = stoppedHoursAgo * 60 + 1; minutes <= 25 * 60; minutes += 30)
            {
                await DarlingMcpTestData.ExecAsync(s.Connection, ct,
                    "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected) VALUES ($1, $2, $3, $4, $5, 10, $6, 0)",
                    CollectionIdGenerator.Next(), s_serverId, ServerName, SchemaObjectsCollector.Instance.Name,
                    DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-minutes)), status);
            }

            using var answer = JsonDocument.Parse(await Changes(s, ct));
            Assert.Equal(status == "ERROR" ? "unavailable" : "empty", answer.RootElement.GetProperty("status").GetString());
            var message = answer.RootElement.GetProperty("message").GetString()!;
            if (says is null)
            {
                Assert.EndsWith(", apart from baseline versions (include_baseline lists them).", message, StringComparison.Ordinal);
            }
            else
            {
                Assert.Contains(says, message, StringComparison.Ordinal);
            }
        });
    }

    [Fact]
    public async Task GetSchemaChanges_RefusesHoursBackOver168()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            using var refused = JsonDocument.Parse(await Changes(s, ct, hoursBack: 169));
            Assert.Equal("invalid", refused.RootElement.GetProperty("status").GetString());
            Assert.Equal("hours_back", refused.RootElement.GetProperty("hints").GetProperty("parameter").GetString());

            var accepted = await Changes(s, ct, hoursBack: 168, baseline: true);
            Assert.NotEqual("invalid", JsonDocument.Parse(accepted).RootElement.GetProperty("status").GetString());
        });
    }

    [Fact]
    public async Task GetSchemaChanges_AsOfInThePast_EndsTheWindowThere()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id" }), Table(11, "Customers", new[] { "Id" }));
            await SchemaVersionStore.ApplyAsync(s.Connection, Write(new[] { Table(10, "Orders", new[] { "Id", "A" }), Table(11, "Customers", new[] { "Id" }) }, s_t0.AddHours(1)), ct);
            await SchemaVersionStore.ApplyAsync(s.Connection, Write(new[] { Table(10, "Orders", new[] { "Id", "A" }), Table(11, "Customers", new[] { "Id", "B" }) }, s_t0.AddHours(5)), ct);

            var everything = await Parse(Changes(s, ct));
            Assert.Equal(new[] { "Customers", "Orders" }, Names(everything.GetProperty("changes"), "name"));

            var anchored = await Parse(Changes(s, ct, hoursBack: 6, asOf: Iso(s_t0.AddHours(2))));
            Assert.Equal(new[] { "Orders" }, Names(anchored.GetProperty("changes"), "name"));
            Assert.Equal(Iso(s_t0.AddHours(2)), Iso(DateTime.Parse(anchored.GetProperty("window_end").GetString()!, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.AdjustToUniversal)));

            using var before = JsonDocument.Parse(await Changes(s, ct, hoursBack: 1, asOf: Iso(s_t0.AddMinutes(30))));
            Assert.Equal("unavailable", before.RootElement.GetProperty("status").GetString());
        });
    }

    [Fact]
    public async Task GetSchemaChanges_PagesWithLimitPlusOne()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id" }), Table(11, "Customers", new[] { "Id" }), Table(12, "Archive", new[] { "Id" }));
            await SchemaVersionStore.ApplyAsync(
                s.Connection,
                Write(new[] { Table(10, "Orders", new[] { "Id", "A" }), Table(11, "Customers", new[] { "Id", "B" }), Table(12, "Archive", new[] { "Id", "C" }) }, s_t0.AddHours(1)),
                ct);

            var first = await Parse(Changes(s, ct, limit: 2));
            Assert.Equal(2, first.GetProperty("changes_returned").GetInt32());
            Assert.True(first.GetProperty("has_more").GetBoolean());
            Assert.Equal(2, first.GetProperty("next_offset").GetInt32());

            var second = await Parse(Changes(s, ct, limit: 2, offset: 2));
            Assert.Equal(1, second.GetProperty("changes_returned").GetInt32());
            Assert.False(second.GetProperty("has_more").GetBoolean());
            Assert.Equal(JsonValueKind.Null, second.GetProperty("next_offset").ValueKind);

            var exact = await Parse(Changes(s, ct, limit: 3));
            Assert.Equal(3, exact.GetProperty("changes_returned").GetInt32());
            Assert.False(exact.GetProperty("has_more").GetBoolean());
        });
    }

    [Fact]
    public async Task FindSchemaObjects_ByColumnName_ReadsCurrentOnly()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id", "Note" }), Table(11, "Customers", new[] { "Id", "NOTE" }));
            await SchemaVersionStore.ApplyAsync(
                s.Connection, Write(new[] { Table(10, "Orders", new[] { "Id" }), Table(11, "Customers", new[] { "Id", "NOTE" }) }, s_t0.AddHours(1)), ct);

            var found = await Parse(Find(s, ct, column: "note"));

            Assert.Equal(1, found.GetProperty("objects_returned").GetInt32());
            Assert.Equal("Customers", found.GetProperty("objects")[0].GetProperty("name").GetString());
            Assert.False(found.GetProperty("has_more").GetBoolean());

            using var none = JsonDocument.Parse(await Find(s, ct, column: "Nothing"));
            Assert.Equal("empty", none.RootElement.GetProperty("status").GetString());

            var byName = await Parse(Find(s, ct, prefix: "ord"));
            Assert.Equal(new[] { "Orders" }, Names(byName.GetProperty("objects"), "name"));
            var contains = await Parse(Find(s, ct, contains: "STOM", database: null));
            Assert.Equal(new[] { "Customers" }, Names(contains.GetProperty("objects"), "name"));
        });
    }

    [Fact]
    public async Task FindSchemaObjects_ReferencesTable_FindsForeignKeys()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            var fk = new List<SchemaConstraint>
            {
                new('P', "PK_Orders", null, Array.Empty<string>(), null, null, Array.Empty<string>(), null, null, false, false, false),
                new('F', "FK_Orders_Customers", null, new[] { "CustomerId" }, "dbo", "Customers", new[] { "Id" }, "NO_ACTION", "NO_ACTION", false, false, false),
            };
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id", "CustomerId" }, constraints: fk), Table(11, "Customers", new[] { "Id" }));

            var qualified = await Parse(Find(s, ct, references: "dbo.customers"));
            var bare = await Parse(Find(s, ct, references: "Customers"));
            Assert.Equal(new[] { "Orders" }, Names(qualified.GetProperty("objects"), "name"));
            Assert.Equal(new[] { "Orders" }, Names(bare.GetProperty("objects"), "name"));

            using var otherSchema = JsonDocument.Parse(await Find(s, ct, references: "sales.Customers"));
            Assert.Equal("empty", otherSchema.RootElement.GetProperty("status").GetString());
        });
    }

    [Fact]
    public async Task FindSchemaObjects_DefinitionContains_FindsTextInEachExpressionKind()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            var orders = Table(
                10, "Orders", new[] { "Id", "Status" },
                constraints: new List<SchemaConstraint> { new('C', "CK_Orders_Status", "([Status]<>'needle-check')", Array.Empty<string>(), null, null, Array.Empty<string>(), null, null, false, false, false) },
                shape: (i, n, c) => n == "Status" ? c with { DefaultDefinition = "('needle-default')" } : c);
            await Baseline(s, ct, orders, View(20, "AuditView", "select Id from dbo.Orders -- needle-view"));

            var found = await Parse(Find(s, ct, text: "NEEDLE"));

            Assert.Equal(new[] { "AuditView", "Orders" }, Names(found.GetProperty("objects"), "name"));
            Assert.Equal(new[] { "view_definition" }, found.GetProperty("objects")[0].GetProperty("matched_in").EnumerateArray().Select(e => e.GetString()).ToArray());
            Assert.Equal(new[] { "default_definition", "check_definition" }, found.GetProperty("objects")[1].GetProperty("matched_in").EnumerateArray().Select(e => e.GetString()).ToArray());

            using var none = JsonDocument.Parse(await Find(s, ct, text: "absent-text"));
            Assert.Equal("empty", none.RootElement.GetProperty("status").GetString());
        });
    }

    [Fact]
    public async Task FindSchemaObjects_DefinitionContains_RefusedUnderMaskLiterals()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, View(20, "OrderView", "select 'needle-view' as Id"));

            using var masked = JsonDocument.Parse(await Find(s, ct, text: "needle", detail: McpDataDetail.MaskLiterals));
            Assert.Equal("invalid", masked.RootElement.GetProperty("status").GetString());
            Assert.Equal("definition_contains", masked.RootElement.GetProperty("hints").GetProperty("parameter").GetString());
            using var hidden = JsonDocument.Parse(await Find(s, ct, text: "needle", detail: McpDataDetail.MetadataOnly));
            Assert.Equal("invalid", hidden.RootElement.GetProperty("status").GetString());

            var byName = await Parse(Find(s, ct, prefix: "Order", detail: McpDataDetail.MaskLiterals));
            Assert.Equal(new[] { "OrderView" }, Names(byName.GetProperty("objects"), "name"));
        });
    }

    [Fact]
    public async Task FindSchemaObjects_DefinitionContains_StatementTimeout_ReturnsStopped()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            /* Eight 2 MB view bodies that never hold the needle: the ILIKE has to read all 16 MB, which no 1 ms statement_timeout survives. */
            var body = new string('x', 2_000_000);
            await Baseline(s, ct, Enumerable.Range(1, 8).Select(i => View(100 + i, "BigView" + i, body)).ToArray());

            using var stopped = JsonDocument.Parse(await FindWithBudget(s, ct, budgetMilliseconds: 1, text: "needle"));
            Assert.Equal("stopped", stopped.RootElement.GetProperty("status").GetString());
            Assert.Contains("budget", stopped.RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);

            using var answered = JsonDocument.Parse(await Find(s, ct, text: "needle"));
            Assert.Equal("empty", answered.RootElement.GetProperty("status").GetString());
        });
    }

    [Fact]
    public async Task FindSchemaObjects_NamePatterns_AreLiteral_NotLikeWildcards()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(
                s, ct,
                Table(10, "Orders", new[] { "Id" }), Table(11, "Ord_Archive", new[] { "Id" }), Table(12, "Ord%Rate", new[] { "Id" }),
                Table(13, "Plain", new[] { "Id" }),
                View(20, "Discount50", "select 1 as Id -- 50 percent"), View(21, "Discount", "select 1 as Id -- 50% off"));

            var prefix = await Parse(Find(s, ct, prefix: "Ord_"));
            Assert.Equal(new[] { "Ord_Archive" }, Names(prefix.GetProperty("objects"), "name"));

            var percentPrefix = await Parse(Find(s, ct, prefix: "Ord%"));
            Assert.Equal(new[] { "Ord%Rate" }, Names(percentPrefix.GetProperty("objects"), "name"));

            var contains = await Parse(Find(s, ct, contains: "%"));
            Assert.Equal(new[] { "Ord%Rate" }, Names(contains.GetProperty("objects"), "name"));

            var underscore = await Parse(Find(s, ct, contains: "d_A"));
            Assert.Equal(new[] { "Ord_Archive" }, Names(underscore.GetProperty("objects"), "name"));

            var text = await Parse(Find(s, ct, text: "50%"));
            Assert.Equal(new[] { "Discount" }, Names(text.GetProperty("objects"), "name"));
        });
    }

    [Fact]
    public async Task FindSchemaObjects_DefinitionContains_RequiresDatabase()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, View(20, "OrderView", "select 1 as Id"));

            using var refused = JsonDocument.Parse(await Find(s, ct, database: null, text: "select"));
            Assert.Equal("invalid", refused.RootElement.GetProperty("status").GetString());
            Assert.Equal("database_name", refused.RootElement.GetProperty("hints").GetProperty("parameter").GetString());
        });
    }

    [Fact]
    public async Task DataDetail_MaskLiterals_MasksDefaultsChecksFiltersAndViewText()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            var orders = Table(
                10, "Orders", new[] { "Id", "Status", "Doubled" },
                constraints: new List<SchemaConstraint> { new('C', "CK_Orders_Status", "([Status]<>'SECRET-CHECK')", Array.Empty<string>(), null, null, Array.Empty<string>(), null, null, false, false, false) },
                indexes: new List<SchemaIndex> { new(2, "IX_Orders_Status", "NONCLUSTERED", false, false, false, new[] { "Status" }, Array.Empty<string>(), "([Status]='SECRET-FILTER')", "NONE", false) },
                shape: (i, n, c) => n switch
                {
                    "Status" => c with { DefaultName = "DF_Status", DefaultDefinition = "('SECRET-DEFAULT')" },
                    "Doubled" => c with { ComputedDefinition = "(case when [Id]=(7) then 'SECRET-COMPUTED' end)" },
                    _ => c,
                });
            await Baseline(s, ct, orders, View(20, "OrderView", "select Id from dbo.Orders where Status = 'SECRET-VIEW'"));
            var secrets = new[] { "SECRET-CHECK", "SECRET-FILTER", "SECRET-DEFAULT", "SECRET-COMPUTED", "SECRET-VIEW" };

            var table = await Definition(s, ct, "dbo.Orders");
            var view = await Definition(s, ct, "dbo.OrderView");
            Assert.All(secrets.Take(4), secret => Assert.Contains(secret, table, StringComparison.Ordinal));
            Assert.Contains(secrets[4], view, StringComparison.Ordinal);

            foreach (var mode in new[] { McpDataDetail.MaskLiterals, McpDataDetail.MetadataOnly })
            {
                foreach (var json in new[] { table, view })
                {
                    var masked = McpDataDetailMasker.MaskJson(json, mode);
                    Assert.All(secrets, secret => Assert.DoesNotContain(secret, masked, StringComparison.Ordinal));
                    /* Names, types and structure are kept at every level. */
                    using var doc = JsonDocument.Parse(masked);
                    Assert.Equal(ServerName, doc.RootElement.GetProperty("server").GetString());
                    Assert.Equal(1, doc.RootElement.GetProperty("columns")[0].GetProperty("ordinal").GetInt32());
                    Assert.Equal("int", doc.RootElement.GetProperty("columns")[0].GetProperty("type_name").GetString());
                }

                var maskedTable = JsonDocument.Parse(McpDataDetailMasker.MaskJson(table, mode)).RootElement;
                Assert.Equal("IX_Orders_Status", maskedTable.GetProperty("indexes")[0].GetProperty("name").GetString());
                Assert.Equal("CK_Orders_Status", maskedTable.GetProperty("constraints")[0].GetProperty("name").GetString());
                Assert.Equal("DF_Status", maskedTable.GetProperty("columns")[1].GetProperty("default_name").GetString());
            }
        });
    }

    [Fact]
    public async Task OnAPostgreSqlTarget_TheDefinitionReadsAnswerNotCollected_WithoutSendingAnyoneToEnableTheCollector()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(s.Connection, ct, "UPDATE collect.servers SET engine_kind = 'postgres' WHERE server_id = $1", s_serverId);
            foreach (var json in new[]
            {
                await Definition(s, ct, "dbo.Orders"),
                await Find(s, ct, prefix: "Ord"),
            })
            {
                using var doc = JsonDocument.Parse(json);
                Assert.Equal("not_collected", doc.RootElement.GetProperty("status").GetString());
                Assert.DoesNotContain("enable_collector", doc.RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);
            }
        });
    }

    private static async Task SetScheduleEnabledAsync(Store s, bool enabled, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "INSERT INTO config.config_collector_schedules (server_id, collector_name, enabled) VALUES ($1, 'schema_objects', $2)", s.Connection);
        command.Parameters.AddWithValue(s_serverId);
        command.Parameters.AddWithValue(enabled);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>The collector was turned off on purpose: its session record is cleared by the disabled-collector drop, and an empty change list answers as a collector that is off, not as a missing grant.</summary>
    [Fact]
    public async Task GetSchemaChanges_AfterTheCollectorWasTurnedOff_AnswersNotCollectedAsOff()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id" }));
            await SetScheduleEnabledAsync(s, false, ct);
            await SchemaCaptureStateStore.SaveAsync(
                s.Connection, new SchemaCaptureStateRow { ServerId = s_serverId, LastSeenInScopeAt = DateTime.UtcNow, SessionCreateTime = s_t0 }, ct);
            await SchemaCaptureStateStore.ClearSessionAsync(s.Connection, s_serverId, DateTime.UtcNow, ct);

            using var doc = JsonDocument.Parse(await Changes(s, ct));

            Assert.Equal("not_collected", doc.RootElement.GetProperty("status").GetString());
            var message = doc.RootElement.GetProperty("message").GetString();
            Assert.Contains("switched off", message, StringComparison.Ordinal);
            Assert.DoesNotContain("grant", message, StringComparison.OrdinalIgnoreCase);
        });
    }

    /// <summary>A database no pass ever stored a state row for (read-only, excluded, out of scope) is not a true negative: nothing is collected for it.</summary>
    [Fact]
    public async Task ADatabaseWithNoStateRow_AnswersNotCollected_NotEmpty()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id" }));
            foreach (var json in new[]
            {
                await Definition(s, ct, "dbo.Orders", database: "ArchiveDb"),
                await Changes(s, ct, database: "ArchiveDb"),
                await Find(s, ct, database: "ArchiveDb", prefix: "Ord"),
            })
            {
                using var doc = JsonDocument.Parse(json);
                Assert.Equal("not_collected", doc.RootElement.GetProperty("status").GetString());
                Assert.Contains("ArchiveDb", doc.RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);
            }

            /* The tracked database still answers empty for an object it does not hold. */
            using var tracked = JsonDocument.Parse(await Definition(s, ct, "dbo.Missing"));
            Assert.Equal("empty", tracked.RootElement.GetProperty("status").GetString());
        });
    }

    /// <summary>The server row of a finished pass shows no running session (a refused permission): an empty change list is a precondition, not a true negative.</summary>
    [Fact]
    public async Task GetSchemaChanges_WithNoRunningSession_AnswersPrecondition()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id" }));
            await SetScheduleEnabledAsync(s, true, ct);
            await SchemaCaptureStateStore.SaveAsync(s.Connection, new SchemaCaptureStateRow { ServerId = s_serverId, LastSeenInScopeAt = DateTime.UtcNow }, ct);

            using (var doc = JsonDocument.Parse(await Changes(s, ct)))
            {
                Assert.Equal("precondition", doc.RootElement.GetProperty("status").GetString());
            }

            /* With the session's position stored, the same empty window is a true negative. */
            await SchemaCaptureStateStore.SaveAsync(
                s.Connection, new SchemaCaptureStateRow { ServerId = s_serverId, LastSeenInScopeAt = DateTime.UtcNow, SessionCreateTime = s_t0 }, ct);
            using (var doc = JsonDocument.Parse(await Changes(s, ct)))
            {
                Assert.Equal("unavailable", doc.RootElement.GetProperty("status").GetString());
            }
        });
    }

    [Fact]
    public async Task NeverCollected_ReturnsNotCollected()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            foreach (var json in new[]
            {
                await Definition(s, ct, "dbo.Orders"),
                await Changes(s, ct),
                await Find(s, ct, prefix: "Ord"),
            })
            {
                using var doc = JsonDocument.Parse(json);
                Assert.Equal("not_collected", doc.RootElement.GetProperty("status").GetString());
                Assert.Contains("schema_objects", doc.RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);
            }
        });
    }

    /* #8798: column selectivity beside the definition, over rows the column_stats collector's own store writers produced. */

    private static readonly DateTime s_statsRead = DateTime.UtcNow.AddHours(-1);

    /// <summary>#13139: the reads after the history read never wait for its connection. On a pool of one that wait would lose the schedule (the
    /// collector then reads as a missing grant) and the column selectivity.</summary>
    [Fact]
    public async Task OnAPoolOfOneConnection_AMissSaysWhy_AndADefinitionKeepsItsSelectivity()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id" }));
            await EnableSelectivityAsync(s, ct);
            await ColumnStatsStore.ReplaceStatisticsAsync(
                s.Connection, s_serverId, K(s_key), Db, new[] { StatEntry(10, 1, "Orders", "PK_Orders", new[] { "Id" }, new[] { 0.001 }) }, s_statsRead, ct);
            await SeedRunAsync(s, ct, s_key, null);
            await ColumnStatsStore.SaveStateAsync(s.Connection, new ColumnStatsStateRow(s_serverId, Db, K(s_key), null, s_statsRead.AddMinutes(1), s_statsRead.AddMinutes(1)), ct);
            await using var source = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(s.ConnectionString) { Pooling = true, MaxPoolSize = 1, Timeout = 15 }.ConnectionString);
            var one = s with { Source = source };

            var definition = await Parse(Definition(one, ct, "dbo.Orders"));
            Assert.Equal("current", definition.GetProperty("selectivity_status").GetString());

            var listed = await Parse(Changes(one, ct, baseline: true));
            Assert.Equal(1, listed.GetProperty("changes_returned").GetInt32());

            await DarlingMcpTestData.ExecAsync(s.Connection, ct, "UPDATE config.config_collector_schedules SET enabled = false WHERE collector_name = 'schema_objects'");
            await SchemaCaptureStateStore.SaveAsync(
                s.Connection, new SchemaCaptureStateRow { ServerId = s_serverId, LastSeenInScopeAt = DateTime.UtcNow, SessionCreateTime = s_t0 }, ct);
            await SchemaCaptureStateStore.ClearSessionAsync(s.Connection, s_serverId, DateTime.UtcNow, ct);

            using var miss = JsonDocument.Parse(await Changes(one, ct));
            Assert.Equal("not_collected", miss.RootElement.GetProperty("status").GetString());
        });
    }

    private static string K(SchemaHistoryKey key) => PerformanceMonitor.Darling.Service.DarlingSchemaCapture.KeyText(key);

    private static async Task EnableSelectivityAsync(Store s, CancellationToken ct, int serverId = 0, string[]? ownList = null)
    {
        var id = serverId == 0 ? s_serverId : serverId;
        foreach (var collector in new[] { "schema_objects", "column_stats" })
        {
            await DarlingMcpTestData.ExecAsync(
                s.Connection, ct,
                "INSERT INTO config.config_collector_schedules (server_id, collector_name, enabled, databases) VALUES ($1, $2, true, $3)",
                id, collector, collector == "column_stats" && ownList is not null ? ownList : (object)DBNull.Value);
        }
    }

    private static (StatCandidate Stat, StatHeader Header, IReadOnlyList<StatPrefix> Prefixes) StatEntry(
        int objectId, int statsId, string table, string name, string[] columns, double[] densities, long rows = 1000, bool clusteringTail = false)
    {
        var stat = new StatCandidate(objectId, "dbo", table, statsId, name, "index", s_statsRead.AddDays(-1), s_statsRead.AddDays(-1).AddHours(5), columns, Array.Empty<string>(), rows);
        var prefixes = densities
            .Select((d, i) => new StatPrefix(objectId, statsId, i + 1, columns.Take(i + 1).ToList(), clusteringTail && i == densities.Length - 1, d))
            .ToList();
        return (stat, new StatHeader(rows, rows, null), prefixes);
    }

    private static Task SeedRunAsync(Store s, CancellationToken ct, SchemaHistoryKey key, string? refused, int serverId = 0, DateTime? at = null) =>
        DarlingMcpTestData.ExecAsync(
            s.Connection, ct,
            "INSERT INTO collect.column_stats_runs (collection_id, collection_time, server_id, server_name, database_name, history_key, kind, refused, complete) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at ?? s_statsRead.AddMinutes(1)), serverId == 0 ? s_serverId : serverId, ServerName, Db,
            K(key), "baseline", refused is null ? (object)DBNull.Value : refused, refused is null);

    [Fact]
    public async Task Selectivity_OnColumns_AndCombinations_FromTheStore()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id", "CustomerId", "Status" }));
            await EnableSelectivityAsync(s, ct);
            await ColumnStatsStore.ReplaceStatisticsAsync(
                s.Connection, s_serverId, K(s_key), Db,
                new[]
                {
                    StatEntry(10, 1, "Orders", "PK_Orders", new[] { "Id" }, new[] { 0.001 }),
                    StatEntry(10, 2, "Orders", "IX_Orders_Customer", new[] { "CustomerId", "Status" }, new[] { 0.01, 0.002 }),
                },
                s_statsRead, ct);
            await SeedRunAsync(s, ct, s_key, null);
            await ColumnStatsStore.SaveStateAsync(s.Connection, new ColumnStatsStateRow(s_serverId, Db, K(s_key), null, s_statsRead.AddMinutes(1), s_statsRead.AddMinutes(1)), ct);

            var answer = await Parse(Definition(s, ct, "dbo.Orders"));

            Assert.Equal("current", answer.GetProperty("selectivity_status").GetString());
            Assert.NotNull(answer.GetProperty("selectivity_checked_at").GetString());
            var columns = answer.GetProperty("columns");
            Assert.Equal("unique", columns[0].GetProperty("selectivity").GetProperty("label").GetString());
            Assert.Equal(1.0, columns[0].GetProperty("selectivity").GetProperty("selectivity").GetDouble());
            Assert.Equal("PK_Orders", columns[0].GetProperty("selectivity").GetProperty("statistic").GetString());
            /* stats_updated_at is the UTC column; the entries' server-local STATS_DATE is five hours behind it. */
            Assert.Equal(
                DateTime.SpecifyKind(s_statsRead.AddDays(-1).AddHours(5), DateTimeKind.Utc),
                columns[0].GetProperty("selectivity").GetProperty("stats_updated_at").GetDateTime().ToUniversalTime(),
                TimeSpan.FromMilliseconds(1));
            Assert.Equal(100.0, columns[1].GetProperty("selectivity").GetProperty("distinct_estimate").GetDouble(), 6);
            Assert.Equal(JsonValueKind.Null, columns[2].GetProperty("selectivity").ValueKind);
            Assert.Equal("no statistic leads with this column", columns[2].GetProperty("selectivity_note").GetString());
            Assert.Equal(1, answer.GetProperty("column_combinations_returned").GetInt32());
            var combination = answer.GetProperty("column_combinations")[0];
            Assert.Equal(new[] { "CustomerId", "Status" }, combination.GetProperty("columns").EnumerateArray().Select(e => e.GetString()).ToArray());
            Assert.Equal(500.0, combination.GetProperty("distinct_estimate").GetDouble(), 6);

            var past = await Parse(Definition(s, ct, "dbo.Orders", asOf: Iso(s_t0.AddHours(1))));
            Assert.Equal("current_only", past.GetProperty("selectivity_status").GetString());
            Assert.Equal(JsonValueKind.Null, past.GetProperty("columns")[0].GetProperty("selectivity").ValueKind);
            Assert.Equal(JsonValueKind.Null, past.GetProperty("column_combinations").ValueKind);
        });
    }

    [Fact]
    public async Task Selectivity_ReadThroughASecondary_AnswersFromTheGroupsRows()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            var secondary = ServerIdHelper.GetDeterministicHashCode("schema-secondary");
            await DarlingMcpTestData.RegisterServerAsync(s.Connection, secondary, "schema-secondary", ct);
            var group = Guid.NewGuid();
            var agKey = new SchemaHistoryKey(null, group, "SalesAg");
            await SchemaVersionStore.ApplyAsync(s.Connection, Write(new[] { Table(10, "Orders", new[] { "Id", "Total" }) }, s_t0, baseline: true, by: "baseline", key: agKey), ct);
            await SchemaCaptureStateStore.SaveAsync(s.Connection, new SchemaCaptureStateRow { ServerId = secondary, DatabaseName = string.Empty, LastSeenInScopeAt = s_t0 }, ct);
            await DarlingMcpTestData.ExecAsync(
                s.Connection, ct,
                "INSERT INTO ag_database_replica_states (collection_id, collection_time, server_id, server_name, ag_name, database_name, group_id) VALUES ($1,$2,$3,$4,$5,$6,$7)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-5)), secondary, "schema-secondary", "SalesAg", Db, group.ToString("D"));
            await EnableSelectivityAsync(s, ct, secondary);
            await EnableSelectivityAsync(s, ct);
            await ColumnStatsStore.ReplaceStatisticsAsync(
                s.Connection, s_serverId, K(agKey), Db, new[] { StatEntry(10, 1, "Orders", "PK_Orders", new[] { "Id" }, new[] { 0.001 }) }, s_statsRead, ct);
            await SeedRunAsync(s, ct, agKey, null);
            await ColumnStatsStore.SaveStateAsync(s.Connection, new ColumnStatsStateRow(s_serverId, Db, K(agKey), null, s_statsRead.AddMinutes(1), s_statsRead.AddMinutes(1)), ct);

            var viaSecondary = await Parse(Definition(s, ct, "dbo.Orders", server: "schema-secondary"));

            Assert.True(viaSecondary.GetProperty("resolved_from_ag").GetBoolean());
            Assert.Equal("current", viaSecondary.GetProperty("selectivity_status").GetString());
            Assert.Equal("unique", viaSecondary.GetProperty("columns")[0].GetProperty("selectivity").GetProperty("label").GetString());
        });
    }

    [Fact]
    public async Task SelectivityReadFails_StatusUnavailable_DefinitionStillReturned()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id", "Total" }));
            await EnableSelectivityAsync(s, ct);
            /* The current rows' table is gone, so the selectivity read fails part way. */
            await DarlingMcpTestData.ExecAsync(s.Connection, ct, "DROP TABLE collect.column_stats");

            var answer = await Parse(Definition(s, ct, "dbo.Orders"));

            Assert.Equal("unavailable", answer.GetProperty("selectivity_status").GetString());
            /* The fixed note: the store's own message (here 'relation ... does not exist') stays in the log. */
            Assert.Equal(ColumnSelectivity.UnavailableNote, answer.GetProperty("selectivity_note").GetString());
            Assert.DoesNotContain("relation", answer.GetRawText(), StringComparison.OrdinalIgnoreCase);
            Assert.Equal(new[] { "Id", "Total" }, Names(answer.GetProperty("columns"), "name"));
            Assert.Equal(JsonValueKind.Null, answer.GetProperty("column_combinations").ValueKind);
        });
    }

    [Fact]
    public async Task CollectorOff_StatusNotCollected_DefinitionStillReturned()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id", "Total" }));
            await ColumnStatsStore.ReplaceStatisticsAsync(
                s.Connection, s_serverId, K(s_key), Db, new[] { StatEntry(10, 1, "Orders", "PK_Orders", new[] { "Id" }, new[] { 0.001 }) }, s_statsRead, ct);

            var answer = await Parse(Definition(s, ct, "dbo.Orders"));

            /* Not opted in: the answer is the one get_object_definition gave before column selectivity existed, plus selectivity_status
               only. No per-column field and no combinations, not even as nulls. */
            Assert.Equal("not_collected", answer.GetProperty("selectivity_status").GetString());
            Assert.Equal(
                new[]
                {
                    "server", "database_name", "ag_name", "resolved_from_ag", "as_of", "state", "dropped_at", "note", "object", "version", "versions_kept",
                    "history_starts_at", "properties", "column_count", "column_offset", "columns_returned", "columns_has_more", "next_column_offset", "truncated",
                    "budget_note", "selectivity_status", "columns", "index_count", "indexes", "constraint_count", "constraints", "trigger_count", "triggers",
                },
                answer.EnumerateObject().Select(p => p.Name).ToArray());
            var columnKeys = new[]
            {
                "ordinal", "name", "type_name", "max_length", "precision", "scale", "is_nullable", "identity_seed", "identity_increment",
                "computed_definition", "is_persisted", "default_name", "default_definition", "collation_name", "is_sparse", "is_rowguidcol",
            };
            Assert.All(answer.GetProperty("columns").EnumerateArray(), c => Assert.Equal(columnKeys, c.EnumerateObject().Select(p => p.Name).ToArray()));
            Assert.Equal(new[] { "Id", "Total" }, Names(answer.GetProperty("columns"), "name"));
        });
    }

    [Fact]
    public async Task SchemaObjectsOff_ColumnStatsOn_KeepsTheSelectivityFields()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id", "Total" }));
            await DarlingMcpTestData.ExecAsync(
                s.Connection, ct, "INSERT INTO config.config_collector_schedules (server_id, collector_name, enabled) VALUES ($1, 'column_stats', true)", s_serverId);

            var answer = await Parse(Definition(s, ct, "dbo.Orders"));

            /* Opted in, but schema_objects is off: the full shape, with the note that says why there are no numbers. */
            Assert.Equal("not_collected", answer.GetProperty("selectivity_status").GetString());
            Assert.Contains("schema_objects", answer.GetProperty("selectivity_note").GetString(), StringComparison.Ordinal);
            Assert.Equal(JsonValueKind.Null, answer.GetProperty("columns")[0].GetProperty("selectivity").ValueKind);
            Assert.Equal(JsonValueKind.Null, answer.GetProperty("column_combinations").ValueKind);
        });
    }

    [Fact]
    public async Task OutOfScopeDatabase_StatusNotCollected()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id" }));
            await EnableSelectivityAsync(s, ct, ownList: new[] { "OtherDb" });

            var answer = await Parse(Definition(s, ct, "dbo.Orders"));

            Assert.Equal("not_collected", answer.GetProperty("selectivity_status").GetString());
            Assert.Contains("outside", answer.GetProperty("selectivity_note").GetString(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task NotReadYet_WhenInScopeWithNoRowsAndNoRun()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id" }));
            await EnableSelectivityAsync(s, ct);

            var answer = await Parse(Definition(s, ct, "dbo.Orders"));

            Assert.Equal("not_read_yet", answer.GetProperty("selectivity_status").GetString());
        });
    }

    [Fact]
    public async Task PreconditionStatus_CarriesGrant_FromTheNewestRun()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id" }));
            await EnableSelectivityAsync(s, ct, ownList: new[] { Db });
            await SeedRunAsync(s, ct, s_key, "no_select");
            await DarlingMcpTestData.ExecAsync(
                s.Connection, ct,
                "INSERT INTO trace_flags (config_id, capture_time, server_id, server_name, trace_flag, status, is_global, is_session) VALUES (1, $1, $2, $3, $4, true, true, false)",
                DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-5)), s_serverId, ServerName, 9485);

            var named = await Parse(Definition(s, ct, "dbo.Orders"));

            Assert.Equal("precondition", named.GetProperty("selectivity_status").GetString());
            Assert.Contains("GRANT SELECT", named.GetProperty("selectivity_note").GetString(), StringComparison.Ordinal);
            Assert.Contains("[SalesDb]", named.GetProperty("selectivity_note").GetString(), StringComparison.Ordinal);
            Assert.Contains("9485", named.GetProperty("selectivity_note").GetString(), StringComparison.Ordinal);
        });
    }

    /// <summary>#13442: after a run that did not finish, the stored numbers stay, but they are not called current and the time is the last full read's.</summary>
    [Fact]
    public async Task AnUnfinishedRefresh_IsNotCurrent_AndGivesTheLastFullRead()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            await Baseline(s, ct, Table(10, "Orders", new[] { "Id" }));
            await EnableSelectivityAsync(s, ct);
            await ColumnStatsStore.ReplaceStatisticsAsync(
                s.Connection, s_serverId, K(s_key), Db, new[] { StatEntry(10, 1, "Orders", "PK_Orders", new[] { "Id" }, new[] { 0.001 }) }, s_statsRead, ct);
            var fullRead = s_statsRead.AddMinutes(1);
            await SeedRunAsync(s, ct, s_key, null);
            await SeedRunAsync(s, ct, s_key, null, at: fullRead.AddHours(1));
            await DarlingMcpTestData.ExecAsync(
                s.Connection, ct, "UPDATE collect.column_stats_runs SET complete = false WHERE collection_time = $1", DarlingMcpTestData.Naive(fullRead.AddHours(1)));
            await ColumnStatsStore.SaveStateAsync(s.Connection, new ColumnStatsStateRow(s_serverId, Db, K(s_key), null, fullRead.AddHours(1), fullRead), ct);

            var answer = await Parse(Definition(s, ct, "dbo.Orders"));

            Assert.Equal("unfinished", answer.GetProperty("selectivity_status").GetString());
            Assert.Equal(fullRead, answer.GetProperty("selectivity_checked_at").GetDateTime().ToUniversalTime(), TimeSpan.FromMilliseconds(1));
            Assert.Equal(JsonValueKind.Object, answer.GetProperty("columns")[0].GetProperty("selectivity").ValueKind);
        });
    }

    [Fact]
    public async Task Budget_CutsCombinationsBeforeColumns()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            var columnNames = Enumerable.Range(1, 40).Select(i => "Column" + i.ToString("D2", System.Globalization.CultureInfo.InvariantCulture) + "_" + new string('x', 40)).ToArray();
            await Baseline(s, ct, Table(10, "Wide", columnNames));
            await EnableSelectivityAsync(s, ct);
            /* Forty statistics, each leading with a different column and running eight deep: 280 combinations, far over the response budget. */
            var entries = Enumerable.Range(0, 40)
                .Select(i => StatEntry(10, i + 1, "Wide", "IX_Wide_" + i, columnNames.Skip(i).Concat(columnNames.Take(i)).Take(8).ToArray(), Enumerable.Range(1, 8).Select(d => 0.5 / (d * 10)).ToArray()))
                .ToArray();
            await ColumnStatsStore.ReplaceStatisticsAsync(s.Connection, s_serverId, K(s_key), Db, entries, s_statsRead, ct);
            await SeedRunAsync(s, ct, s_key, null);
            await ColumnStatsStore.SaveStateAsync(s.Connection, new ColumnStatsStateRow(s_serverId, Db, K(s_key), null, s_statsRead.AddMinutes(1), s_statsRead.AddMinutes(1)), ct);

            var json = await Definition(s, ct, "dbo.Wide");
            var answer = await Parse(Task.FromResult(json));

            Assert.True(Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes, "the answer fits the response budget");
            Assert.Equal(40, answer.GetProperty("columns_returned").GetInt32());
            Assert.True(answer.GetProperty("column_combinations_has_more").GetBoolean());
            Assert.True(answer.GetProperty("column_combinations_returned").GetInt32() < 280);
            Assert.True(answer.GetProperty("truncated").GetBoolean());
            Assert.Contains("column combinations", answer.GetProperty("budget_note").GetString(), StringComparison.Ordinal);
            Assert.Equal(answer.GetProperty("column_combinations_returned").GetInt32(), answer.GetProperty("column_combinations").GetArrayLength());
        });
    }

    private static async Task<SchemaHistoryKey> SeedAgDefinitionAsync(Store s, CancellationToken ct)
    {
        var secondary = ServerIdHelper.GetDeterministicHashCode("schema-secondary");
        await DarlingMcpTestData.RegisterServerAsync(s.Connection, secondary, "schema-secondary", ct);
        var group = Guid.NewGuid();
        var agKey = new SchemaHistoryKey(null, group, "SalesAg");
        await SchemaVersionStore.ApplyAsync(s.Connection, Write(new[] { Table(10, "Orders", new[] { "Id", "Total" }) }, s_t0, baseline: true, by: "baseline", key: agKey), ct);
        await SchemaCaptureStateStore.SaveAsync(s.Connection, new SchemaCaptureStateRow { ServerId = secondary, DatabaseName = string.Empty, LastSeenInScopeAt = s_t0 }, ct);
        await DarlingMcpTestData.ExecAsync(
            s.Connection, ct,
            "INSERT INTO ag_database_replica_states (collection_id, collection_time, server_id, server_name, ag_name, database_name, group_id) VALUES ($1,$2,$3,$4,$5,$6,$7)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-5)), secondary, "schema-secondary", "SalesAg", Db, group.ToString("D"));
        return agKey;
    }

    [Fact]
    public async Task Selectivity_ThroughASecondary_UsesTheWritingServersSwitches()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            var agKey = await SeedAgDefinitionAsync(s, ct);
            /* Only the primary, which wrote the rows, has the collectors on; the secondary has no schedule row at all. */
            await EnableSelectivityAsync(s, ct);
            await ColumnStatsStore.ReplaceStatisticsAsync(
                s.Connection, s_serverId, K(agKey), Db, new[] { StatEntry(10, 1, "Orders", "PK_Orders", new[] { "Id" }, new[] { 0.001 }) }, s_statsRead, ct);
            await SeedRunAsync(s, ct, agKey, null);
            await ColumnStatsStore.SaveStateAsync(s.Connection, new ColumnStatsStateRow(s_serverId, Db, K(agKey), null, s_statsRead.AddMinutes(1), s_statsRead.AddMinutes(1)), ct);

            var viaSecondary = await Parse(Definition(s, ct, "dbo.Orders", server: "schema-secondary"));

            Assert.Equal("current", viaSecondary.GetProperty("selectivity_status").GetString());
            Assert.Equal("unique", viaSecondary.GetProperty("columns")[0].GetProperty("selectivity").GetProperty("label").GetString());
        });
    }

    [Fact]
    public async Task AfterAFailover_TheNewPrimarysUnfinishedBaseline_IsNotReadYet_NotTheOldPrimarysFullRead()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            var agKey = await SeedAgDefinitionAsync(s, ct);
            var newPrimary = ServerIdHelper.GetDeterministicHashCode("schema-secondary");
            await EnableSelectivityAsync(s, ct);
            await EnableSelectivityAsync(s, ct, newPrimary);

            /* The old primary finished its read and keeps stamping its state; the new primary's baseline ran last and has not reached the table. */
            await SeedRunAsync(s, ct, agKey, null, at: s_statsRead);
            await ColumnStatsStore.SaveStateAsync(s.Connection, new ColumnStatsStateRow(s_serverId, Db, K(agKey), null, s_statsRead.AddMinutes(30), s_statsRead), ct);
            await SeedRunAsync(s, ct, agKey, null, serverId: newPrimary, at: s_statsRead.AddMinutes(20));
            await ColumnStatsStore.SaveStateAsync(s.Connection, new ColumnStatsStateRow(newPrimary, Db, K(agKey), null, s_statsRead.AddMinutes(20), null), ct);

            var answer = await Parse(Definition(s, ct, "dbo.Orders", server: "schema-secondary"));

            Assert.Equal("not_read_yet", answer.GetProperty("selectivity_status").GetString());
        });
    }

    [Fact]
    public async Task PreconditionStatus_ThroughASecondary_UsesThePrimarysOwnList()
    {
        await WithStoreAsync(async (s, ct) =>
        {
            var agKey = await SeedAgDefinitionAsync(s, ct);
            await EnableSelectivityAsync(s, ct, ownList: new[] { Db });
            await SeedRunAsync(s, ct, agKey, "no_select");

            var viaSecondary = await Parse(Definition(s, ct, "dbo.Orders", server: "schema-secondary"));

            Assert.Equal("precondition", viaSecondary.GetProperty("selectivity_status").GetString());
            Assert.Contains("GRANT SELECT", viaSecondary.GetProperty("selectivity_note").GetString(), StringComparison.Ordinal);
        });
    }
}
