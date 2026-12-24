/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#12809: the text and the cap of the desktop viewer's Schema Changes grid.</summary>
public sealed class ViewerPgSchemaChangesTests
{
    private static DarlingPgSchemaChangesReader.PgSchemaChangeRow Row(
        string kind, string schema, string name, string? parent = null, string changeKind = "altered") =>
        new("appdb", kind, schema, name, parent, changeKind, null, null, new DateTime(2026, 9, 1, 0, 0, 0, DateTimeKind.Utc));

    [Theory]
    [InlineData("public.old_name", null, "was public.old_name")]
    [InlineData(null, """{"recreated":true}""", "dropped and created again")]
    [InlineData(null, """{"columns_added":["a","b"],"columns_removed":["c"]}""", "added a, b, removed c")]
    [InlineData(null, """{"columns_changed":[{"name":"amount","field":"type","from":"integer","to":"bigint"}]}""", "amount type integer to bigint")]
    [InlineData(null, """{"columns_changed":[{"name":"b","field":"name","from":"a","to":"b"}]}""", "column a renamed to b")]
    [InlineData(null, """{"columns_changed":[{"name":"c","field":"default","from":null,"to":"0"}]}""", "c default none to 0")]
    [InlineData(null, """{"columns_changed":[{"name":"c","field":"collation","from":"C"}]}""", "c collation C to none")]
    [InlineData(null, """{"columns_changed":[{"name":"g","field":"default","from":null,"to":null}]}""", "g default changed")]
    [InlineData(null, """{"properties_changed":[{"name":"row_security","from":"false","to":"true"},{"name":"owner","from":"app","to":"admin"}]}""",
        "row security false to true, owner app to admin")]
    [InlineData(null, """{"body_changed":true}""", "body changed")]
    [InlineData(null, """{"indexes":2,"constraints":1,"triggers":3}""", "2 indexes, 1 constraint, 3 triggers")]
    [InlineData(null, """{"partitions_added":3,"partition_names":["p1","p2","p3"]}""", "3 partitions added (p1, p2, p3)")]
    [InlineData(null, """{"partitions_dropped":25,"partition_names":["p1","p2"]}""", "25 partitions dropped (p1, p2 and 23 more)")]
    [InlineData(null, """{"partitions_added":1}""", "1 partition added")]
    [InlineData(null, """{"partitions_added":2,"partitions_dropped":1,"partition_names":["p1","p2","p3"]}""", "2 partitions added (p1, p2), 1 partition dropped (p3)")]
    [InlineData(null, """{"bytes_before":1288490189,"bytes_after":3650722202}""", "1.2 GB to 3.4 GB")]
    [InlineData(null, """{"not_listed":120}""", "120 more changes")]
    [InlineData("public.old_name", """{"recreated":true,"columns_added":["a"],"body_changed":true}""",
        "was public.old_name, dropped and created again, added a, body changed")]
    [InlineData(null, null, "")]
    [InlineData("public.old_name", "{not json", "")]
    [InlineData(null, """{"columns_added":"a"}""", "")]
    [InlineData(null, "[1]", "")]
    public void WhatChanged_IsOneLineFromTheDetail(string? previousName, string? detail, string expected) =>
        Assert.Equal(expected, PgDisplay.SchemaWhatChanged(previousName, detail));

    [Theory]
    [InlineData("index", "public", "orders_pkey", "public.orders", "index public.orders_pkey on public.orders")]
    [InlineData("materialized_view", "public", "totals", null, "materialized view public.totals")]
    [InlineData("role", "", "app", null, "role app")]
    [InlineData("", "", "", null, "")]
    public void TheObject_IsTheKindInWordsAndTheName(string kind, string schema, string name, string? parent, string expected) =>
        Assert.Equal(expected, PgDisplay.SchemaChangeObject(Row(kind, schema, name, parent)));

    [Fact]
    public void TheGrid_KeepsTheNewestUpToTheCap_AndNamesEachChange()
    {
        var cap = ViewerDataService.PgSchemaChangesRowCap;
        var fetched = Enumerable.Range(0, cap + 1).Select(i => Row("table", "public", "t" + i)).ToList();

        var (rows, truncated, bannerRowCap) = ViewerServerTab.TrimSchemaChanges(fetched);
        Assert.Equal((cap, true, (int?)cap), (rows.Count, truncated, bannerRowCap));
        Assert.Equal("t0", rows[0].ObjectName);
        Assert.False(ViewerServerTab.TrimSchemaChanges(fetched.Take(cap).ToList()).Truncated);

        Assert.Equal(
            new[] { "Created", "Altered", "Renamed", "Dropped", "Partitions changed", "Size jump", "Not all listed" },
            new[] { "created", "altered", "renamed", "dropped", "partitions_changed", "size_jump", "truncated_list" }
                .Select(PgDisplay.SchemaChangeKind));
        Assert.Contains("srv", ViewerServerTab.SchemaChangesEmptyText(new(false, null, []), "srv").Text);
        Assert.Null(ViewerServerTab.SchemaChangesEmptyText(new(true, null, []), "srv").Detail);
        var unread = ViewerServerTab.SchemaChangesEmptyText(new(true, null, ["db1", "db2", "db3"]), "srv");
        Assert.Contains("db1", unread.Text);
        Assert.DoesNotContain("db3", unread.Text);
        Assert.Contains("db3", unread.Detail);
    }
}
