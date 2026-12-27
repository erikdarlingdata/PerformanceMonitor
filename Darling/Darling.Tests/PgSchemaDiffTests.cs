/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>#12809: what differs between the stored PostgreSQL objects and a new read.</summary>
[Trait("Stage", "Guard")]
[Collection("timing")]
public class PgSchemaDiffTests
{
    private static string Col(int num, string name, string type = "integer", bool notNull = false, string? def = null, string? generated = null) =>
        JsonSerializer.Serialize(new { num, name, type, not_null = notNull, @default = def, identity = (string?)null, generated, collation = (string?)null });

    private static string Table(string? bound = null, string owner = "app", string[]? options = null, params string[] columns) =>
        "{\"relkind\":\"r\",\"owner\":\"" + owner + "\",\"reloptions\":" + JsonSerializer.Serialize(options)
        + ",\"partition_bound\":" + JsonSerializer.Serialize(bound)
        + ",\"columns\":[" + string.Join(",", columns.Length == 0 ? [Col(1, "id")] : columns) + "]}";

    private static string Index(string definition, bool valid = true) => JsonSerializer.Serialize(new { valid, definition });

    private static PgSchemaObject Obj(
        string kind, long oid, string name, string definition, PgSchemaObject? parent = null, string schema = "public") =>
        new(kind, oid, schema, name, parent?.Oid, parent == null ? null : parent.Schema + "." + parent.Name, definition, definition);

    private static PgSchemaObject T(long oid, string name, string? definition = null, PgSchemaObject? parent = null) =>
        Obj("table", oid, name, definition ?? Table(), parent);

    private static PgSchemaObject Part(long oid, string name, PgSchemaObject parent, params string[] columns) =>
        T(oid, name, Table("FOR VALUES IN (" + oid + ")", columns: columns), parent);

    /// <summary>Runs the two calls as the pass does: only the objects <c>DefinitionsNeeded</c> names carry a definition.</summary>
    private static PgSchemaDiffResult Run(PgSchemaObject[] stored, PgSchemaObject[] current)
    {
        var (fromStore, fromServer) = PgSchemaDiff.DefinitionsNeeded(Bare(stored, []), Bare(current, []));
        return PgSchemaDiff.Compare("db", Bare(stored, fromStore), Bare(current, fromServer));
    }

    private static PgSchemaObject[] Bare(PgSchemaObject[] objects, IReadOnlyList<PgSchemaObjectKey> keep)
    {
        var named = keep.ToHashSet();
        return objects.Select(o => named.Contains(new PgSchemaObjectKey(o.Kind, o.Oid)) ? o : o with { Definition = null }).ToArray();
    }

    private static string Summary(PgSchemaDiffResult result) =>
        string.Join("; ", result.Changes.Select(c => c.ChangeKind + " " + c.Name));

    private static JsonElement Detail(PgSchemaDiffResult result, string name, string changeKind) =>
        JsonDocument.Parse(result.Changes.Single(c => c.Name == name && c.ChangeKind == changeKind).Detail!).RootElement;

    [Fact]
    public void Unchanged_NeedsNoDefinitionAndWritesNothing()
    {
        var objects = new[] { T(1, "a"), T(2, "b") };
        var (fromStore, fromServer) = PgSchemaDiff.DefinitionsNeeded(objects, objects);
        var result = Run(objects, objects);

        Assert.Empty(fromStore);
        Assert.Empty(fromServer);
        Assert.Empty(result.Changes);
        Assert.Empty(result.Upserts);
        Assert.Empty(result.Deletes);
    }

    [Fact]
    public void NewObject_IsCreatedAndKeepsItsDefinition_DroppedIsDeleted()
    {
        var result = Run([T(1, "gone")], [T(2, "new")]);

        Assert.Equal("dropped gone; created new", Summary(result));
        Assert.NotNull(Assert.Single(result.Upserts).Definition);
        Assert.Equal(new PgSchemaObjectKey("table", 1), Assert.Single(result.Deletes));
    }

    [Theory]
    [InlineData("b", "public", "renamed", "public.a")]
    [InlineData("a", "other", "renamed", "public.a")]
    public void NameOrSchemaChange_IsRenamed_AndUpsertKeepsTheStoredDefinition(string name, string schema, string kind, string previous)
    {
        var result = Run([T(1, "a")], [T(1, name) with { Schema = schema }]);

        var change = Assert.Single(result.Changes);
        Assert.Equal((kind, previous, null), (change.ChangeKind, change.PreviousName, change.Detail));
        Assert.Equal(Table(), Assert.Single(result.Upserts).Definition);
    }

    [Fact]
    public void RenameWithOtherChanges_CarriesThemOnOneRow()
    {
        var result = Run([T(1, "a")], [T(1, "b", Table(owner: "dba"))]);

        Assert.Equal("renamed b", Summary(result));
        Assert.Equal("dba", Detail(result, "b", "renamed").GetProperty("properties_changed")[0].GetProperty("to").GetString());
    }

    [Fact]
    public void ParentNameChangeAlone_WritesTheStateWithTheStoredDefinition()
    {
        var table = T(1, "t");
        var index = Obj("index", 5, "ix", Index("same"), table);
        var result = Run([index], [index with { ParentName = "public.u" }]);

        Assert.Empty(result.Changes);
        Assert.Equal(Index("same"), Assert.Single(result.Upserts).Definition);
    }

    [Fact]
    public void Recreated_SameHash_TakesTheNewOidWithoutARow()
    {
        var result = Run([T(1, "a")], [T(9, "a")]);

        Assert.Empty(result.Changes);
        Assert.Equal(new PgSchemaObjectKey("table", 1), Assert.Single(result.Deletes));
        var upsert = Assert.Single(result.Upserts);
        Assert.Equal((9L, Table()), (upsert.Oid, upsert.Definition));
    }

    [Fact]
    public void Recreated_DifferentHash_IsOneAlteredRowMarkedRecreated()
    {
        var result = Run([T(1, "a")], [T(9, "a", Table(owner: "dba"))]);

        Assert.Equal("altered a", Summary(result));
        Assert.True(Detail(result, "a", "altered").GetProperty("recreated").GetBoolean());
    }

    [Theory]
    [InlineData(1, "a", "")]
    [InlineData(9, "a", "")]
    [InlineData(1, "b", "renamed b")]
    public void DifferentHashWithEqualDefinitions_IsNoChange(long oid, string name, string expected)
    {
        var now = T(oid, name, "{ \"owner\": \"app\", \"relkind\": \"r\" }");
        var result = Run([T(1, "a", "{\"relkind\":\"r\",\"owner\":\"app\"}")], [now]);

        Assert.Equal(expected, Summary(result));
        Assert.All(result.Changes, c => Assert.Null(c.Detail));
        Assert.Equal(now.Hash, Assert.Single(result.Upserts).Hash);
    }

    [Fact]
    public void Columns_MatchByNumber_SoARenameIsNotARemoveAndAdd()
    {
        var before = T(1, "a", Table(columns: [Col(1, "id"), Col(2, "note"), Col(3, "old")]));
        var after = T(1, "a", Table(columns: [Col(1, "id", "bigint", notNull: true, def: "0"), Col(2, "memo"), Col(4, "extra")]));
        var detail = Detail(Run([before], [after]), "a", "altered");

        Assert.Equal("extra", detail.GetProperty("columns_added")[0].GetString());
        Assert.Equal("old", detail.GetProperty("columns_removed")[0].GetString());
        Assert.Equal(
            ["id type integer>bigint", "id nullable true>false", "id default >0", "memo name note>memo"],
            detail.GetProperty("columns_changed").EnumerateArray().Select(c =>
                c.GetProperty("name").GetString() + " " + c.GetProperty("field").GetString() + " "
                + (c.TryGetProperty("from", out var f) ? f.GetString() : "") + ">" + c.GetProperty("to").GetString()));
        Assert.False(detail.TryGetProperty("properties_changed", out _));
        Assert.False(detail.TryGetProperty("recreated", out _));
    }

    [Fact]
    public void GeneratedColumnDefault_NeverShowsTheHash()
    {
        var before = T(1, "a", Table(columns: [Col(1, "g", def: "aaa111", generated: "s")]));
        var after = T(1, "a", Table(columns: [Col(1, "g", def: "bbb222", generated: "s")]));
        var result = Run([before], [after]);

        Assert.Equal("""{"columns_changed":[{"name":"g","field":"default"}]}""", result.Changes.Single().Detail);
    }

    [Fact]
    public void Properties_JoinArrays_AndABodyOnlyFlags()
    {
        var table = Detail(
            Run([T(1, "a")], [T(1, "a", Table(options: ["fillfactor=70", "autovacuum_enabled=off"]))]), "a", "altered");
        var property = table.GetProperty("properties_changed")[0];
        Assert.Equal("reloptions", property.GetProperty("name").GetString());
        Assert.False(property.TryGetProperty("from", out _));
        Assert.Equal("fillfactor=70, autovacuum_enabled=off", property.GetProperty("to").GetString());

        var function = Run(
            [Obj("function", 2, "f()", """{"volatility":"v","body":"aaa111"}""")],
            [Obj("function", 2, "f()", """{"volatility":"v","body":"bbb222"}""")]);
        Assert.Equal("""{"body_changed":true}""", function.Changes.Single().Detail);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("not json")]
    [InlineData("[1]")]
    public void UnreadableDefinition_IsAlteredWithoutDetail(string? definition)
    {
        var result = PgSchemaDiff.Compare("db", [T(1, "a")], [T(1, "a") with { Hash = "x", Definition = definition }]);

        var change = Assert.Single(result.Changes);
        Assert.Equal(("altered", null), (change.ChangeKind, change.Detail));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ChildrenOfACreatedOrDroppedTable_AreCountedOnItsRow(bool created)
    {
        var table = T(1, "t", Table());
        PgSchemaObject[] objects =
        [
            table, Obj("index", 2, "ix", Index("i"), table), Obj("index", 3, "ix2", Index("j"), table),
            Obj("constraint", 4, "ck", "{}", table), Obj("trigger", 5, "tr", "{}", table),
        ];
        var result = created ? Run([], objects) : Run(objects, []);
        var change = Assert.Single(result.Changes);

        Assert.Equal("""{"indexes":2,"constraints":1,"triggers":1}""", change.Detail);
        Assert.Equal(5, created ? result.Upserts.Count : result.Deletes.Count);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void PartitionsOfACreatedOrDroppedTable_AreCountedOnItsRow_SubPartitionsIncluded(bool created)
    {
        var root = T(1, "t");
        var mid = Part(2, "t_mid", root);
        PgSchemaObject[] objects = [root, mid, Part(3, "t_leaf", mid)];
        var result = created ? Run([], objects) : Run(objects, []);
        var change = Assert.Single(result.Changes);

        var field = created ? "partitions_added" : "partitions_dropped";
        Assert.Equal("{\"" + field + "\":2,\"partition_names\":[\"public.t_leaf\",\"public.t_mid\"]}", change.Detail);
    }

    [Fact]
    public void PartitionsUnderAStayingTable_AreOnePartitionsChangedRow_OnTheDirectParent()
    {
        var root = T(1, "t");
        var mid = Part(2, "t_mid", root);
        var result = Run([root, mid, Part(3, "gone", root)], [root, mid, Part(4, "added", root), Part(5, "leaf", mid)]);

        Assert.Equal("partitions_changed t; partitions_changed t_mid", Summary(result));
        Assert.Equal(
            """{"partitions_added":1,"partitions_dropped":1,"partition_names":["public.added","public.gone"]}""",
            result.Changes[0].Detail);
    }

    [Fact]
    public void ARecreatedTablesLostPartitions_AreOnePartitionsChangedRow()
    {
        var root = T(1, "t");
        var again = T(10, "t");
        var result = Run([root, Part(2, "gone_a", root), Part(3, "gone_b", root)], [again]);

        Assert.Equal("partitions_changed t", Summary(result));
    }

    [Fact]
    public void PartitionNames_StopAtTwenty()
    {
        var root = T(1, "t");
        var parts = Enumerable.Range(10, 25).Select(i => Part(i, "p" + i, root));
        var detail = Detail(Run([root], [root, .. parts]), "t", "partitions_changed");

        Assert.Equal(25, detail.GetProperty("partitions_added").GetInt32());
        Assert.Equal(20, detail.GetProperty("partition_names").GetArrayLength());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void DetachedOrAttachedPartition_IsOneAlteredRowOnIt(bool detach)
    {
        var root = T(1, "t");
        var part = Part(2, "p", root);
        var alone = T(2, "p");
        var result = detach ? Run([root, part], [root, alone]) : Run([root, alone], [root, part]);

        Assert.Equal("altered p", Summary(result));
    }

    [Theory]
    [InlineData("t2", "a", true, "renamed t2")]
    [InlineData("t", "b", true, "altered t")]
    [InlineData("t2", "a", false, "renamed t2; altered ix")]
    [InlineData("t", "a", true, "altered ix")]
    public void ChildChangedByATableOrColumnRename_IsFolded(string tableName, string column, bool valid, string expected)
    {
        var before = T(1, "t", Table(columns: [Col(1, "a")]));
        var after = T(1, tableName, Table(columns: [Col(1, column)]));
        // The hash is of catalog columns that hold no table or column name, so only a change of the index itself changes it.
        var hash = valid && expected != "altered ix" ? Index("on t (a)") : "changed";
        var result = Run(
            [before, Obj("index", 2, "ix", Index("on t (a)"), before)],
            [after, Obj("index", 2, "ix", Index("on " + tableName + " (" + column + ") x", valid), after) with { Hash = hash }]);

        Assert.Equal(expected, Summary(result));
        Assert.Equal(column == "a", result.Upserts.Any(o => o.Name == "ix"));
    }

    [Theory]
    [InlineData(false, "altered p; renamed a_old")]
    [InlineData(true, "")]
    public void PartitionUnderAnotherParentOfTheSameName_IsARow_UnlessTheParentWasCreatedAgain(bool recreated, string expected)
    {
        var a = T(1, "a");
        var b = T(3, "b");
        var part = Part(2, "p", a);
        var newA = T(recreated ? 4 : 3, "a");
        var after = Part(2, "p", newA);
        var result = recreated
            ? Run([a, part], [newA, after])
            : Run([a, b, part], [a with { Name = "a_old" }, newA, after]);

        var rows = Summary(result).Split("; ").Where(r => r != "renamed a").Order(StringComparer.Ordinal);
        Assert.Equal(expected, string.Join("; ", rows));
        if (!recreated)
        {
            var parent = Assert.Single(Detail(result, "p", "altered").GetProperty("properties_changed").EnumerateArray());
            Assert.Equal("public.a_old", parent.GetProperty("from").GetString());
            Assert.Equal("public.a", parent.GetProperty("to").GetString());
        }
    }

    [Fact]
    public void ChildFollowingItsTableToAnotherSchema_IsFolded()
    {
        var before = T(1, "t");
        var after = before with { Schema = "other" };
        var index = Obj("index", 2, "ix", Index("public"), before);
        var result = Run(
            [before, index], [after, Obj("index", 2, "ix", Index("other"), after, "other") with { Hash = index.Hash }]);

        Assert.Equal("renamed t", Summary(result));
    }

    [Theory]
    [InlineData("b", "app", "altered t")]
    [InlineData("b", "dba", "altered p; altered t")]
    [InlineData("c", "app", "altered p; altered t")]
    public void PartitionWithTheSameColumnChangesAsItsParent_IsFolded(string partitionColumn, string partitionOwner, string expected)
    {
        var rootBefore = T(1, "t", Table(columns: [Col(1, "a")]));
        var rootAfter = T(1, "t", Table(columns: [Col(1, "b")]));
        var before = T(2, "p", Table("FOR VALUES IN (1)", columns: [Col(1, "a")]), rootBefore);
        var after = T(2, "p", Table("FOR VALUES IN (1)", partitionOwner, columns: [Col(1, partitionColumn)]), rootAfter);

        Assert.Equal(expected, Summary(Run([rootBefore, before], [rootAfter, after])));
    }

    [Fact]
    public void OverFiveHundredRows_KeepsDroppedThenAlteredThenCreated_AndCountsTheRest()
    {
        var table = T(1, "t");
        var old = Enumerable.Range(100, 300).Select(i => T(i, "d" + i)).Append(T(2, "x"))
            .Append(Obj("index", 3, "a_ix", Index("1"), table)).Append(table).ToArray();
        var now = Enumerable.Range(1000, 300).Select(i => T(i, "c" + i)).Append(T(2, "x", Table(owner: "dba")))
            .Append(Obj("index", 3, "a_ix", Index("2"), table)).Append(table).ToArray();
        var result = Run(old, now);

        Assert.Equal(501, result.Changes.Count);
        Assert.Equal(300, result.Changes.Take(300).Count(c => c.ChangeKind == "dropped"));
        Assert.Equal(["x", "a_ix"], result.Changes.Skip(300).Take(2).Select(c => c.Name));
        Assert.Equal(198, result.Changes.Count(c => c.ChangeKind == "created"));
        var last = result.Changes[^1];
        Assert.Equal(("truncated_list", """{"not_listed":102}"""), (last.ChangeKind, last.Detail));
        Assert.Equal(301, result.Upserts.Count - 1);
    }

    [Fact]
    public void InputOrder_DoesNotChangeTheResult()
    {
        var root = T(1, "t");
        PgSchemaObject[] old = [root, T(2, "a"), T(3, "b"), Part(4, "p", root), Part(5, "q", root)];
        PgSchemaObject[] now = [root, T(2, "a2"), T(9, "b", Table(owner: "dba")), Part(6, "r", root), Part(7, "s", root), T(8, "z")];

        var first = Run(old, now);
        var second = Run(old.Reverse().ToArray(), now.Reverse().ToArray());

        Assert.Equal(first.Changes, second.Changes);
        Assert.Equal(first.Upserts, second.Upserts);
        Assert.Equal(first.Deletes, second.Deletes);
    }

    [Fact]
    public void LargeDatabase_StaysNearLinear()
    {
        var old = Enumerable.Range(1, 50_000).Select(i => T(i, "t" + i)).ToArray();
        var now = old.Select(o => o.Oid % 50 == 0 ? T(o.Oid, o.Name, Table(owner: "dba")) : o).ToArray();

        var watch = Stopwatch.StartNew();
        var result = PgSchemaDiff.Compare("db", old, now);
        watch.Stop();

        Assert.Equal(1000, result.Upserts.Count);
        Assert.True(watch.Elapsed < TimeSpan.FromSeconds(5), "took " + watch.Elapsed);
    }
}
