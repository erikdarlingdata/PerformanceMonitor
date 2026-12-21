/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using PerformanceMonitor.Common.QueryTags;
using Xunit;

namespace Darling.Tests;

/// <summary>The PostgreSQL query-comment parser (#12363): sqlcommenter and marginalia forms, first block only, bounded.</summary>
public sealed class PgQueryCommentTests
{
    [Fact]
    public void Sqlcommenter_ReadsQuotedPairs_LowercasesKeys_AndUrlDecodesValues()
    {
        var pairs = PgQueryComment.Parse("SELECT 1 /*App='billing%20api',Route='%2Fusers%2F%3Aid'*/");

        Assert.Equal(["app", "route"], pairs.Select(p => p.Key));
        Assert.Equal("billing api", pairs[0].Value);
        Assert.Equal("/users/:id", pairs[1].Value);
    }

    [Fact]
    public void Marginalia_ReadsKeyColonValuePairs_AtTheStartOfTheText()
    {
        var pairs = PgQueryComment.Parse("/*application:checkout,controller:orders*/ SELECT * FROM orders");

        Assert.Equal(("application", "checkout"), (pairs[0].Key, pairs[0].Value));
        Assert.Equal(("controller", "orders"), (pairs[1].Key, pairs[1].Value));
    }

    [Fact]
    public void OnlyTheFirstCommentBlockIsRead()
    {
        var pairs = PgQueryComment.Parse("/* svc='first' */ SELECT 1 /* svc='second',other='x' */");

        Assert.Single(pairs);
        Assert.Equal("first", pairs[0].Value);
        Assert.Null(PgQueryComment.ValueOf("/* svc='first' */ SELECT 1 /* other='x' */", "other"));
    }

    [Fact]
    public void ACommaInsideQuotesStaysInTheValue_AndARepeatedKeyKeepsItsFirstValue()
    {
        var pairs = PgQueryComment.Parse("SELECT 1 /* a='x,y',a='z',b='1' */");

        Assert.Equal(2, pairs.Count);
        Assert.Equal("x,y", pairs[0].Value);
        Assert.Equal("b", pairs[1].Key);
    }

    [Fact]
    public void PairsAreCappedAtSixteen_AndValuesAtTwoHundredCharacters()
    {
        var many = string.Join(",", Enumerable.Range(0, 30).Select(i => $"k{i}='v{i}'"));
        var pairs = PgQueryComment.Parse($"SELECT 1 /* {many} */");
        Assert.Equal(PgQueryComment.MaxPairs, pairs.Count);
        Assert.Equal("k15", pairs[^1].Key);

        var longValue = PgQueryComment.Parse($"SELECT 1 /* a='{new string('x', 500)}' */");
        Assert.Equal(PgQueryComment.MaxValueLength, longValue[0].Value.Length);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("SELECT 1")]
    [InlineData("SELECT 1 /* unterminated a='x'")]
    [InlineData("SELECT 1 /*+ SeqScan(t) */")]
    [InlineData("SELECT 1 -- a='x'")]
    public void TextWithNoReadableComment_YieldsNoPairs(string? text) =>
        Assert.Empty(PgQueryComment.Parse(text));

    [Fact]
    public void ABrokenPercentEscape_KeepsTheRawValueAndDoesNotThrow()
    {
        var pairs = PgQueryComment.Parse("SELECT 1 /* a='100%' */");

        Assert.Equal("100%", pairs[0].Value);
    }
}
