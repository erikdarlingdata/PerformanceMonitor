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
        // (1 + 50 + 20 + 20 + 20 + 40 + 45) / 7 = 28. Both start before the timed collections (#10748), and the fill still
        // orders them: the other-kind class (28 * 4 s) before the live-kind one (20 * 4 s).
        var input = Collections("small", "unknown-live", "unknown-other", "big", "single");

        var ordered = WeightedCollectionOrderer.Order(input, WriteTable(Table), c => c.TestCollectionDisplayName, Classes, _ => { });

        Assert.Equal(["unknown-other", "unknown-live", "big", "single", "small"], Names(ordered));
    }

    [Fact]
    public void A_collection_with_a_class_the_table_lacks_starts_before_a_heavier_timed_one_and_the_timed_ones_keep_weight_order()
    {
        // #10748: "unknown-live" weighs the live fill (20 * 4 = 80 s), less than big (200 s) and single (160 s) and more than
        // small (4 s). It starts first anyway. "mixed" holds one timed class and one the table lacks, so it is untimed too.
        var input = Collections("small", "single", "big", "unknown-live", "mixed");
        var classes = () => (IReadOnlyDictionary<string, List<string>>)new Dictionary<string, List<string>>
        {
            ["small"] = ["N.SmallTests"], ["single"] = ["N.SingleTests"], ["big"] = ["N.BigTests"],
            ["unknown-live"] = ["N.NewLiveTests"], ["mixed"] = ["N.SingleTests", "N.NewTests"],
        };

        var ordered = WeightedCollectionOrderer.Order(input, WriteTable(Table), c => c.TestCollectionDisplayName, classes, _ => { });

        // mixed: single 40 + other fill 28 = 68 * 4 = 272 s, above unknown-live (80 s). Then the timed ones by weight.
        Assert.Equal(["mixed", "unknown-live", "big", "single", "small"], Names(ordered));
    }

    [Fact]
    public void A_collection_no_class_was_found_for_is_untimed_and_starts_first()
    {
        // The collection the class scan does not know weighs the other-kind fill (28 * 4 = 112 s), so it is untimed as well.
        var input = Collections("small", "big", "ghost");

        var ordered = WeightedCollectionOrderer.Order(input, WriteTable(Table), c => c.TestCollectionDisplayName, Classes, _ => { });

        Assert.Equal(["ghost", "big", "small"], Names(ordered));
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

    // #10693: a run filter limits every collection to the classes it runs. "shared" holds three classes of 20 each (60), and the
    // others weigh big 50, nested 45, single 40, small 1. A filter that runs one shared class has to name the other classes
    // too, as the real command line does, or they weigh nothing.
    static readonly string[] OthersRun = ["-class", "N.SmallTests", "-class", "N.BigTests", "-class", "N.SingleTests", "-class", "N.Outer+InnerTests"];

    static string[] CommandLine(params string[] filter) => ["Darling.Tests.exe", .. OthersRun, .. filter];

    string[] OrderWith(string[] commandLine)
    {
        var input = Collections("small", "single", "big", "shared", "nested");
        var lines = new List<string>();

        var ordered = WeightedCollectionOrderer.Order(
            input, WriteTable(Table), c => c.TestCollectionDisplayName, Classes, lines.Add, commandLine);

        // The table was used: a line that says the order is the default one would mean the weights were not read.
        Assert.DoesNotContain("default order", Assert.Single(lines));
        return Names(ordered);
    }

    static void Same(string[] expected, string[] actual) => Assert.Equal(string.Join(" > ", expected), string.Join(" > ", actual));

    static readonly string[] SharedLast = ["big", "nested", "single", "shared", "small"];
    static readonly string[] SharedFirst = ["shared", "big", "nested", "single", "small"];

    [Fact]
    public void A_filter_that_runs_one_class_of_a_collection_ranks_it_by_that_class_alone()
    {
        // The filter keeps 1 of the 3 classes of "shared": 20, so it ranks below single (40). Summed over all 3 it is 60 and first.
        Same(SharedLast, OrderWith(CommandLine("-class", "N.SharedATests")));
        Same(SharedLast, OrderWith(CommandLine("--filter-class", "N.SharedATests")));
    }

    [Fact]
    public void A_wildcard_filter_weighs_the_classes_it_matches_the_way_xunit_matches_a_class()
    {
        // A leading and trailing * match anywhere in the full name, and the match ignores case: 1 shared class, 20.
        Same(SharedLast, OrderWith(CommandLine("-class", "*sharedB*")));

        // A trailing * matches a prefix: all 3 shared classes run, 60, first.
        Same(SharedFirst, OrderWith(CommandLine("-class", "N.Shared*")));

        // A leading * matches a suffix, and a name with no * matches the whole name: 1 class each.
        Same(SharedLast, OrderWith(CommandLine("-class", "*SharedCTests")));
        Same(SharedLast, OrderWith(CommandLine("-class", "N.SharedCTests")));

        // Each -class value adds its classes: A and B run, 40, which ties single (40) and keeps the default order, single first.
        Same(["big", "nested", "single", "shared", "small"], OrderWith(CommandLine("-class", "N.SharedATests", "-class", "N.SharedBTests")));

        // Only a first or last * is a wildcard: a ? is itself, so no shared class matches and the collection weighs nothing.
        Same(["big", "nested", "single", "small", "shared"], OrderWith(CommandLine("-class", "N.Shared?Tests")));
        Same(["big", "nested", "single", "small", "shared"], OrderWith(CommandLine("-class", "N.NoSuchTests")));
    }

    [Fact]
    public void With_no_class_filter_every_class_of_a_collection_counts()
    {
        Same(SharedFirst, OrderWith([]));
        Same(SharedFirst, OrderWith(["x.exe", "--parallel", "none", "-method", "*Shared*"]));
        // A -class with no value after it is not a filter.
        Same(SharedFirst, OrderWith(["x.exe", "-class"]));
    }

    [Fact]
    public void A_live_postgres_class_ranks_by_its_seconds_not_by_its_larger_table_weight()
    {
        // The packer weighs a live-postgres class x0.8 and a parallel class x0.25: 30 / 0.8 is 37.5 s, and 20 * 4 is 80 s.
        // By table weight the chain collection (30) would start first, by run seconds the parallel one does.
        var input = Collections("live-postgres", "parallel");
        var table = WriteTable("""{"classes": {"N.ChainLiveTests": 30, "N.ParallelTests": 20}}""");
        var classes = () => (IReadOnlyDictionary<string, List<string>>)new Dictionary<string, List<string>>
        {
            ["live-postgres"] = ["N.ChainLiveTests"], ["parallel"] = ["N.ParallelTests"],
        };

        var ordered = WeightedCollectionOrderer.Order(input, table, c => c.TestCollectionDisplayName, classes, _ => { });

        Assert.Equal(["parallel", "live-postgres"], Names(ordered));
    }

    [Fact]
    public void A_collection_that_runs_alone_ranks_by_its_weight_as_seconds()
    {
        // A DisableParallelization class weighs x1, a parallel class x0.25: 10 s against 5 * 4 = 20 s. The parallel one is longer
        // although its weight is lower, and the table weight alone would put the serial collection first.
        var input = Collections("serial", "parallel");
        var table = WriteTable("""{"classes": {"N.SerialTests": 10, "N.ParallelTests": 5}}""");
        var classes = () => (IReadOnlyDictionary<string, List<string>>)new Dictionary<string, List<string>>
        {
            ["serial"] = ["N.SerialTests"], ["parallel"] = ["N.ParallelTests"],
        };

        var ordered = WeightedCollectionOrderer.Order(
            input, table, c => c.TestCollectionDisplayName, classes, _ => { }, null, name => name == "serial");

        Assert.Equal(["parallel", "serial"], Names(ordered));
    }

    [Fact]
    public void A_class_the_table_lacks_converts_its_fill_by_its_collections_kind()
    {
        // The other-kind fill is the mean of the table's other classes: (8 + 12) / 2 = 10, and it is a weight. In a serial collection
        // it is 10 s, in a parallel one 40 s, so "unknown-par" starts before "unknown-serial". Both lack a weight (#10748) and
        // start before "known-serial" (12 s), which is timed.
        var input = Collections("known-serial", "unknown-serial", "unknown-par");
        var table = WriteTable("""{"classes": {"N.KnownSerialTests": 12, "N.OtherTests": 8}}""");
        var classes = () => (IReadOnlyDictionary<string, List<string>>)new Dictionary<string, List<string>>
        {
            ["known-serial"] = ["N.KnownSerialTests"], ["unknown-serial"] = ["N.NewSerialTests"], ["unknown-par"] = ["N.NewParTests"],
        };

        var ordered = WeightedCollectionOrderer.Order(
            input, table, c => c.TestCollectionDisplayName, classes, _ => { }, null, name => name.EndsWith("serial", StringComparison.Ordinal));

        Assert.Equal(["unknown-par", "unknown-serial", "known-serial"], Names(ordered));
    }

    [Fact]
    public void With_no_weights_path_the_serial_lookup_is_never_called()
    {
        var input = Collections("zz", "yy", "xx").AsEnumerable().Reverse().ToList();

        var ordered = WeightedCollectionOrderer.Order(
            input, null, c => c.TestCollectionDisplayName, () => throw new InvalidOperationException("must not scan"), _ => { },
            ["x.exe"], _ => throw new InvalidOperationException("must not look up"));

        Assert.Equal(["zz", "yy", "xx"], Names(ordered));
    }

    [Fact]
    public void A_serial_lookup_that_throws_keeps_the_default_order_and_says_so_once()
    {
        var input = Collections("small", "single", "big");
        var lines = new List<string>();

        var ordered = WeightedCollectionOrderer.Order(
            input, WriteTable(Table), c => c.TestCollectionDisplayName, Classes, lines.Add,
            null, _ => throw new InvalidOperationException("boom"));

        Assert.Equal(["small", "single", "big"], Names(ordered));
        Assert.Contains("default order", Assert.Single(lines));
    }

    [Fact]
    public void The_scan_names_the_collections_that_run_alone_and_not_the_chain_collection()
    {
        var serial = WeightedCollectionOrderer.SerialCollectionNames();

        /* "timing" compiles on every target. "application-theme" needs the WPF theme guard, so the net10.0 (Linux) build leaves
           its collection out and the scan never sees it there. */
        Assert.Contains("timing", serial);
        Assert.DoesNotContain("live-postgres", serial);
    }

    sealed class NestedProbe;
}
