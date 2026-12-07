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
/// <para>The order is by weight, longest first: a collection weighs the sum of its classes' seconds in
/// <c>.github/scripts/darling-shard-weights.json</c>. A class the table lacks weighs the mean of its kind (a name ending in
/// <c>LiveTests</c>, or any other), the fill <c>darling-shard-pack.py</c> gives it. The table is read from the file named by
/// <see cref="WeightsVariable"/>. With the variable unset the order is the default one, so a local run does not change. A
/// table that cannot be read leaves the default order too, and one line says why: the orderer must never throw, because
/// xunit answers an orderer that throws by running no collection at all.</para>
/// </summary>
public sealed class WeightedCollectionOrderer : ITestCollectionOrderer
{
    /// <summary>The environment variable naming the weights file. CI sets it. Unset means the default order.</summary>
    public const string WeightsVariable = "DARLING_TEST_COLLECTION_WEIGHTS";

    const string LiveSuffix = "LiveTests";

    /// <inheritdoc/>
    public IReadOnlyCollection<TTestCollection> OrderTestCollections<TTestCollection>(IReadOnlyCollection<TTestCollection> testCollections)
        where TTestCollection : ITestCollection
    {
        return Order(
            testCollections,
            Environment.GetEnvironmentVariable(WeightsVariable),
            c => c.TestCollectionDisplayName,
            ClassesByCollectionName,
            line => Console.Error.WriteLine(line));
    }

    /// <summary>
    /// The ordering, with every outside input passed in so a test can drive it. Never throws.
    /// </summary>
    /// <param name="collections">The collections to order.</param>
    /// <param name="weightsPath">The weights file, or null or empty for the default order.</param>
    /// <param name="displayName">A collection's display name: the key into <paramref name="classesByCollection"/>.</param>
    /// <param name="classesByCollection">Collection display name to the full names of its test classes. Called only once a table is read.</param>
    /// <param name="log">Receives the one line that says what happened.</param>
    internal static IReadOnlyCollection<T> Order<T>(
        IReadOnlyCollection<T> collections,
        string? weightsPath,
        Func<T, string> displayName,
        Func<IReadOnlyDictionary<string, List<string>>> classesByCollection,
        Action<string> log)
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
            var weight = new Dictionary<T, double>(collections.Count);
            foreach (var c in collections)
            {
                weight[c] = classes.TryGetValue(displayName(c), out var names)
                    ? names.Sum(table.WeightOf)
                    : table.WeightOf(string.Empty);
            }

            // The default order first, so equal weights keep the order they have today. OrderByDescending is stable.
            var ordered = DefaultOrder(collections).OrderByDescending(c => weight[c]).ToList();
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
