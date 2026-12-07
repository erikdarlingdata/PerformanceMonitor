/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using Xunit;
using Xunit.Sdk;

namespace Darling.Tests;

/// <summary>
/// The order the test collections start in (#10674): longest first by the weights table, the default order when the table is
/// not named, and the default order with one line when the table cannot be read.
/// </summary>
public sealed class WeightedCollectionOrdererTests : IDisposable
{
    readonly string _dir = Path.Combine(Path.GetTempPath(), "wco-" + Guid.NewGuid().ToString("N"));

    public WeightedCollectionOrdererTests() => Directory.CreateDirectory(_dir);

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    sealed class FakeCollection(string displayName, string uniqueId) : ITestCollection
    {
        public ITestAssembly TestAssembly => null!;
        public string? TestCollectionClassName => null;
        public string TestCollectionDisplayName { get; } = displayName;
        public IReadOnlyDictionary<string, IReadOnlyCollection<string>> Traits { get; } = new Dictionary<string, IReadOnlyCollection<string>>();
        public string UniqueID { get; } = uniqueId;
    }

    string WriteTable(string json)
    {
        var path = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".json");
        File.WriteAllText(path, json);
        return path;
    }

    static readonly Func<IReadOnlyDictionary<string, List<string>>> Classes = () => new Dictionary<string, List<string>>
    {
        ["small"] = ["N.SmallTests"],
        ["big"] = ["N.BigTests"],
        // A named collection: its weight is the sum of its classes, so it beats the one heavier class below.
        ["shared"] = ["N.SharedATests", "N.SharedBTests", "N.SharedCTests"],
        ["single"] = ["N.SingleTests"],
        ["nested"] = ["N.Outer+InnerTests"],
        ["unknown-live"] = ["N.NewLiveTests"],
        ["unknown-other"] = ["N.NewTests"],
    };

    // Unique ids sort in the order a, b, c ...: the default order the orderer falls back on.
    static List<FakeCollection> Collections(params string[] names) =>
        names.Select((n, i) => new FakeCollection(n, ((char)('a' + i)).ToString())).ToList();

    static string[] Names(IEnumerable<FakeCollection> c) => c.Select(x => x.TestCollectionDisplayName).ToArray();

    const string Table = """
        {"note": "x", "classes": {
          "N.SmallTests": 1.0, "N.BigTests": 50.0,
          "N.SharedATests": 20.0, "N.SharedBTests": 20.0, "N.SharedCTests": 20.0,
          "N.SingleTests": 40.0, "N.Outer+InnerTests": 45.0,
          "N.OtherLiveTests": 10.0, "N.AnotherLiveTests": 30.0, "N.NotNumeric": "x", "N.Negative": -5
        }}
        """;

    [Fact]
    public void Collections_start_longest_first_by_the_sum_of_their_classes()
    {
        var input = Collections("small", "single", "big", "shared", "nested");
        var lines = new List<string>();

        var ordered = WeightedCollectionOrderer.Order(input, WriteTable(Table), c => c.TestCollectionDisplayName, Classes, lines.Add);

        Assert.Equal(["shared", "big", "nested", "single", "small"], Names(ordered));
        Assert.Single(lines);
    }

    [Fact]
    public void A_class_the_table_lacks_weighs_the_mean_of_its_kind()
    {
        // Live kind mean is (10 + 30) / 2 = 20. Other kind mean is the mean of the seven other classes with a usable weight:
        // (1 + 50 + 20 + 20 + 20 + 40 + 45) / 7 = 28.
        var input = Collections("small", "unknown-other", "unknown-live", "big", "single");

        var ordered = WeightedCollectionOrderer.Order(input, WriteTable(Table), c => c.TestCollectionDisplayName, Classes, _ => { });

        Assert.Equal(["big", "single", "unknown-other", "unknown-live", "small"], Names(ordered));
    }

    [Fact]
    public void Equal_weights_keep_the_default_order()
    {
        var input = Collections("a-first", "b-second", "c-third");
        var table = WriteTable("""{"classes": {"N.A": 5, "N.B": 5, "N.C": 5}}""");
        var classes = () => (IReadOnlyDictionary<string, List<string>>)new Dictionary<string, List<string>>
        {
            ["a-first"] = ["N.A"], ["b-second"] = ["N.B"], ["c-third"] = ["N.C"],
        };

        var ordered = WeightedCollectionOrderer.Order(input.AsEnumerable().Reverse().ToList(), table, c => c.TestCollectionDisplayName, classes, _ => { });

        Assert.Equal(["a-first", "b-second", "c-third"], Names(ordered));
    }

    [Fact]
    public void With_no_weights_path_the_order_is_the_default_and_nothing_is_read()
    {
        var input = Collections("zz", "yy", "xx").AsEnumerable().Reverse().ToList();
        var lines = new List<string>();

        foreach (var path in new string?[] { null, "", "  " })
        {
            var ordered = WeightedCollectionOrderer.Order(
                input, path, c => c.TestCollectionDisplayName, () => throw new InvalidOperationException("must not scan"), lines.Add);

            Assert.Equal(["zz", "yy", "xx"], Names(ordered));
        }

        Assert.Empty(lines);
    }

    [Theory]
    [InlineData("missing")]
    [InlineData("{ not json")]
    [InlineData("[]")]
    [InlineData("{\"classes\": []}")]
    [InlineData("{\"classes\": {}}")]
    [InlineData("{\"classes\": {\"N.BigTests\": \"fast\"}}")]
    public void A_table_that_cannot_be_read_keeps_the_default_order_and_says_so_once(string content)
    {
        var input = Collections("small", "single", "big");
        var path = content == "missing" ? Path.Combine(_dir, "nope.json") : WriteTable(content);
        var lines = new List<string>();

        var ordered = WeightedCollectionOrderer.Order(input, path, c => c.TestCollectionDisplayName, Classes, lines.Add);

        Assert.Equal(["small", "single", "big"], Names(ordered));
        var line = Assert.Single(lines);
        Assert.Contains("default order", line);
    }

    [Fact]
    public void A_scan_that_fails_keeps_the_default_order()
    {
        var input = Collections("small", "single", "big");
        var lines = new List<string>();

        var ordered = WeightedCollectionOrderer.Order(
            input, WriteTable(Table), c => c.TestCollectionDisplayName, () => throw new InvalidOperationException("boom"), lines.Add);

        Assert.Equal(["small", "single", "big"], Names(ordered));
        Assert.Single(lines);
    }

    [Fact]
    public void The_scan_finds_a_class_under_the_collection_xunit_gives_it()
    {
        var byName = WeightedCollectionOrderer.ClassesByCollectionName();

        // A class with no collection attribute sits alone in its per-class collection, named as xunit names it.
        var own = CollectionAttribute.GetCollectionNameForType(typeof(WeightedCollectionOrdererTests));
        Assert.Equal([typeof(WeightedCollectionOrdererTests).FullName!], byName[own]);

        // A nested class keeps its '+' name, the key the weights table uses.
        var nested = CollectionAttribute.GetCollectionNameForType(typeof(NestedProbe));
        Assert.Equal(["Darling.Tests.WeightedCollectionOrdererTests+NestedProbe"], byName[nested]);

        // A named collection holds every class that names it.
        Assert.True(byName["live-postgres"].Count > 1);
        Assert.Contains("Darling.Tests.AbandonedRunEraInvariantReadTests", byName["live-postgres"]);
    }

    sealed class NestedProbe;
}
