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
using System.Reflection;
using System.Text.Json;
using Xunit;
using Xunit.Sdk;
using Xunit.v3;

/* #10674: the order CI starts the test collections in. */
[assembly: TestCollectionOrderer(typeof(Darling.Tests.WeightedCollectionOrderer))]

namespace Darling.Tests;

/// <summary>
/// Starts the longest test collections first (#10674). xunit starts the collections of one process in the order its orderer
/// returns, up to its parallel limit, and the default orderer sorts by a hash of the collection id, so a long class that sorts
/// late runs alone at the end of the process. In dev run 47735924917 each main process of a leg took its classes' summed
/// time / 4 plus a tail of 5 to 83 s (mean 31 s).
///
/// <para>The order is by run seconds, longest first (#10693). The table in <c>.github/scripts/darling-shard-weights.json</c> holds
/// weights, which <c>darling-shard-pack.py</c> scales by kind: x0.8 in the <c>live-postgres</c> collection, x1 in a collection
/// that sets <c>DisableParallelization</c>, and / 4 in any other. A class's weight is turned back into seconds by its
/// collection's kind, and a collection ranks by the sum of the seconds of the classes this process runs: with a <c>-class</c>
/// or <c>--filter-class</c> value on the command line only the classes that filter matches count, and with none every class
/// does. A class the table lacks weighs the mean of its kind (a name ending in <c>LiveTests</c>, or any other), the fill
/// <c>darling-shard-pack.py</c> gives it, converted the same way, and a collection that holds such a class starts before every collection of timed classes (#10748). The table is read from the file named by
/// <see cref="WeightsVariable"/>. With the variable unset the order is the default one, so a local run does not change. A
/// table that cannot be read leaves the default order too, and one line says why: the orderer must never throw, because
/// xunit answers an orderer that throws by running no collection at all.</para>
/// </summary>
public sealed class WeightedCollectionOrderer : ITestCollectionOrderer
{
    /// <summary>The environment variable naming the weights file. CI sets it. Unset means the default order.</summary>
    public const string WeightsVariable = "DARLING_TEST_COLLECTION_WEIGHTS";

    const string LiveSuffix = "LiveTests";

    // #10693: these mirror darling-shard-pack.py's CHAIN_COLLECTION, CHAIN_WEIGHT and PARALLEL_CONCURRENCY. Its class_weights
    // multiplies a class's seconds by CHAIN_WEIGHT in the chain collection, by 1 in a DisableParallelization collection and by
    // 1 / PARALLEL_CONCURRENCY in any other, so the orderer divides by the same factor to get the seconds back.
    const string ChainCollection = "live-postgres";
    const double ChainWeight = 0.8;
    const double ParallelConcurrency = 4.0;

    /// <inheritdoc/>
    public IReadOnlyCollection<TTestCollection> OrderTestCollections<TTestCollection>(IReadOnlyCollection<TTestCollection> testCollections)
        where TTestCollection : ITestCollection
    {
        // #10693: lazy, so the scan runs only once Order has a table to weigh with, and runs inside Order's catch: a run
        // without the variable scans nothing, and a scan that throws keeps the default order instead of failing the run.
        var serial = new Lazy<HashSet<string>>(SerialCollectionNames);
        return Order(
            testCollections,
            Environment.GetEnvironmentVariable(WeightsVariable),
            c => c.TestCollectionDisplayName,
            ClassesByCollectionName,
            line => Console.Error.WriteLine(line),
            Environment.GetCommandLineArgs(),
            name => serial.Value.Contains(name));
    }

    /// <summary>
    /// The ordering, with every outside input passed in so a test can drive it. Never throws.
    /// </summary>
    /// <param name="collections">The collections to order.</param>
    /// <param name="weightsPath">The weights file, or null or empty for the default order.</param>
    /// <param name="displayName">A collection's display name: the key into <paramref name="classesByCollection"/>.</param>
    /// <param name="classesByCollection">Collection display name to the full names of its test classes. Called only once a table is read.</param>
    /// <param name="log">Receives the one line that says what happened.</param>
    /// <param name="commandLine">This process's arguments: each <c>-class</c> or <c>--filter-class</c> value limits which classes weigh. Null or none counts every class.</param>
    /// <param name="isSerial">Whether the collection of that display name sets <c>DisableParallelization</c>. Null means none does.</param>
    internal static IReadOnlyCollection<T> Order<T>(
        IReadOnlyCollection<T> collections,
        string? weightsPath,
        Func<T, string> displayName,
        Func<IReadOnlyDictionary<string, List<string>>> classesByCollection,
        Action<string> log,
        IReadOnlyList<string>? commandLine = null,
        Func<string, bool>? isSerial = null)
        where T : ITestCollection
    {
        if (string.IsNullOrWhiteSpace(weightsPath))
        {
            return DefaultOrder(collections);
        }

        try
        {
            var table = WeightTable.Load(weightsPath);
            var classes = classesByCollection();
            var filters = ClassFilters(commandLine);
            var weight = new Dictionary<T, double>(collections.Count);
            var untimed = new HashSet<T>();
            foreach (var c in collections)
            {
                var name = displayName(c);
                double weightSum;
                if (classes.TryGetValue(name, out var names))
                {
                    var running = names.Where(n => filters.Count == 0 || filters.Any(f => MatchesClassFilter(f, n))).ToList();
                    weightSum = running.Sum(table.WeightOf);
                    if (running.Any(n => !table.HasWeight(n)))
                    {
                        untimed.Add(c);
                    }
                }
                else
                {
                    // No class was found for the name, so the collection weighs the fill and is untimed too.
                    weightSum = table.WeightOf(string.Empty);
                    untimed.Add(c);
                }

                weight[c] = weightSum / WeightPerSecond(name, isSerial?.Invoke(name) ?? false);
            }

            // #10748: a collection that holds a class the table lacks starts before every collection of timed classes. Its
            // fill weight is only a guess, so a long new class that ranked in the middle started late and ran alone at the
            // end of the process, and a short one costs nothing up front. The fill still counts in the weight above. Within each
            // group the order is by weight, longest first, over the default order so equal weights keep the order they have
            // today. OrderBy and OrderByDescending are stable.
            var ordered = DefaultOrder(collections)
                .OrderBy(c => untimed.Contains(c) ? 0 : 1)
                .ThenByDescending(c => weight[c])
                .ToList();
            log("test collection orderer (#10674): " + ordered.Count + " collections, longest first, from " + weightsPath);
            return ordered;
        }
        catch (Exception ex)
        {
            log("test collection orderer (#10674): keeping the default order, the weights at '" + weightsPath
                + "' were not usable: " + ex.GetType().Name + ": " + ex.Message);
            return DefaultOrder(collections);
        }
    }

    /// <summary>The weight one run second adds to a collection of this kind in the table: the factor <c>class_weights</c> applies.</summary>
    static double WeightPerSecond(string collectionName, bool serial)
    {
        return collectionName == ChainCollection ? ChainWeight : serial ? 1.0 : 1.0 / ParallelConcurrency;
    }

    /// <summary>The value of every <c>-class</c> or <c>--filter-class</c> argument: the filter the runner applies to this process.</summary>
    static List<string> ClassFilters(IReadOnlyList<string>? commandLine)
    {
        var values = new List<string>();
        if (commandLine is null)
        {
            return values;
        }

        for (var i = 0; i < commandLine.Count - 1; i++)
        {
            if (string.Equals(commandLine[i], "-class", StringComparison.OrdinalIgnoreCase)
                || string.Equals(commandLine[i], "--filter-class", StringComparison.OrdinalIgnoreCase))
            {
                values.Add(commandLine[i + 1]);
            }
        }

        return values;
    }

    /// <summary>
    /// Matches a class's full name the way xunit.v3's <c>-class</c> filter does (QueryFilterParser.ToEvaluator): case-insensitive,
    /// a <c>*</c> only as the first and/or last character, and no other wildcard, so a <c>?</c> is a literal. The runner rejects a
    /// pattern with an inner <c>*</c> or no text, and the orderer never throws, so such a pattern matches nothing here.
    /// </summary>
    internal static bool MatchesClassFilter(string pattern, string fullName)
    {
        if (pattern.Length == 0 || pattern == "*")
        {
            return true;
        }

        var text = pattern;
        var endsWith = text.StartsWith('*');
        if (endsWith)
        {
            text = text[1..];
        }

        var startsWith = text.EndsWith('*');
        if (startsWith)
        {
            text = text[..^1];
        }

        if (text.Length == 0 || text.Contains('*', StringComparison.Ordinal))
        {
            return false;
        }

        return (startsWith, endsWith) switch
        {
            (true, true) => fullName.Contains(text, StringComparison.OrdinalIgnoreCase),
            (true, false) => fullName.StartsWith(text, StringComparison.OrdinalIgnoreCase),
            (false, true) => fullName.EndsWith(text, StringComparison.OrdinalIgnoreCase),
            _ => fullName.Equals(text, StringComparison.OrdinalIgnoreCase),
        };
    }

    /// <summary>The names of this assembly's collection definitions that set <c>DisableParallelization</c>.</summary>
    internal static HashSet<string> SerialCollectionNames()
    {
        Type[] types;
        try
        {
            types = typeof(WeightedCollectionOrderer).Assembly.GetTypes();
        }
        catch (ReflectionTypeLoadException ex)
        {
            types = ex.Types.Where(t => t is not null).Select(t => t!).ToArray();
        }

        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var type in types)
        {
            var definition = type.GetCustomAttribute<CollectionDefinitionAttribute>(inherit: false);
            if (definition is { DisableParallelization: true, Name: { } name })
            {
                names.Add(name);
            }
        }

        return names;
    }

    static IReadOnlyCollection<T> DefaultOrder<T>(IReadOnlyCollection<T> collections)
        where T : ITestCollection
    {
        return DefaultTestCollectionOrderer.Instance.OrderTestCollections(collections);
    }

    /// <summary>
    /// Every test class of this assembly under the display name of the collection xunit puts it in: the name on its collection
    /// attribute, or the synthetic per-class name a class with none gets.
    /// </summary>
    internal static Dictionary<string, List<string>> ClassesByCollectionName()
    {
        Type[] types;
        try
        {
            types = typeof(WeightedCollectionOrderer).Assembly.GetTypes();
        }
        catch (ReflectionTypeLoadException ex)
        {
            types = ex.Types.Where(t => t is not null).Select(t => t!).ToArray();
        }

        var result = new Dictionary<string, List<string>>(StringComparer.Ordinal);
        foreach (var type in types)
        {
            if (type.FullName is not { } fullName)
            {
                continue;
            }

            var attribute = type.GetCustomAttributes(inherit: true).OfType<ICollectionAttribute>().FirstOrDefault();
            var key = attribute?.Name ?? CollectionAttribute.GetCollectionNameForType(type);
            if (!result.TryGetValue(key, out var list))
            {
                result[key] = list = new List<string>();
            }

            list.Add(fullName);
        }

        return result;
    }

    /// <summary>The class weights of the table, and the fill for a class it lacks.</summary>
    internal sealed class WeightTable
    {
        readonly Dictionary<string, double> _weights;
        readonly double _liveFill;
        readonly double _otherFill;

        WeightTable(Dictionary<string, double> weights)
        {
            _weights = weights;
            double overall = weights.Values.Average();
            var live = weights.Where(p => IsLive(p.Key)).Select(p => p.Value).ToList();
            var other = weights.Where(p => !IsLive(p.Key)).Select(p => p.Value).ToList();
            _liveFill = live.Count > 0 ? live.Average() : overall;
            _otherFill = other.Count > 0 ? other.Average() : overall;
        }

        /// <summary>Reads <c>{"classes": {"Full.Name": seconds, ...}}</c>. Throws when the file is missing, is not that shape, or holds no usable weight.</summary>
        internal static WeightTable Load(string path)
        {
            using var stream = File.OpenRead(path);
            using var doc = JsonDocument.Parse(stream);
            if (doc.RootElement.ValueKind != JsonValueKind.Object
                || !doc.RootElement.TryGetProperty("classes", out var classes)
                || classes.ValueKind != JsonValueKind.Object)
            {
                throw new InvalidDataException("no \"classes\" object");
            }

            var weights = new Dictionary<string, double>(StringComparer.Ordinal);
            foreach (var p in classes.EnumerateObject())
            {
                if (p.Value.ValueKind == JsonValueKind.Number
                    && p.Value.TryGetDouble(out var seconds)
                    && double.IsFinite(seconds)
                    && seconds >= 0)
                {
                    weights[p.Name] = seconds;
                }
            }

            if (weights.Count == 0)
            {
                throw new InvalidDataException("no usable class weight");
            }

            return new WeightTable(weights);
        }

        /// <summary>A class's weight. The empty name is a collection no class was found for, and weighs the fill of the other kind.</summary>
        internal double WeightOf(string className)
        {
            return _weights.TryGetValue(className, out var w) ? w : IsLive(className) ? _liveFill : _otherFill;
        }

        /// <summary>Whether the table holds a weight for this class (#10748). A class it lacks weighs a fill, which is a guess, not a timing.</summary>
        internal bool HasWeight(string className) => _weights.ContainsKey(className);

        // The kind of a class from its name alone, as lite-shard-pack.py's class_kind: the simple name ends in LiveTests.
        static bool IsLive(string name)
        {
            var simple = name.Split('.', '+', '/')[^1];
            var tick = simple.IndexOf('`', StringComparison.Ordinal);
            if (tick >= 0)
            {
                simple = simple[..tick];
            }

            return simple.EndsWith(LiveSuffix, StringComparison.Ordinal);
        }
    }
}
