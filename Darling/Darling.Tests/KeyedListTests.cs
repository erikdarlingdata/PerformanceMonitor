/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Collections.ObjectModel;
using System.Collections.Specialized;
using System.Linq;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>#13958: the helper that brings a bound card list to the wanted one without a reset.</summary>
public sealed class KeyedListTests
{
    private sealed record Item(int Id, string Value);

    [Fact]
    public void Apply_GivesTheWantedObjectsInOrder_ForEveryMixOfRemovesMovesAndInserts()
    {
        foreach (var ids in Arrangements([1, 2, 3, 4, 5]))
        {
            var kept = new Item(2, "kept");
            var shown = new ObservableCollection<Item> { new(1, "old"), kept, new(3, "old"), new(4, "old") };
            var wanted = ids.Select(id => id == 2 ? kept : new Item(id, "new")).ToList();
            var actions = Record(shown);

            KeyedList.Apply(shown, wanted, item => item.Id);

            Assert.True(wanted.SequenceEqual(shown, ReferenceEqualityComparer.Instance), "wrong list for " + string.Join(",", ids));
            Assert.DoesNotContain(NotifyCollectionChangedAction.Reset, actions);
            Assert.Equal(ids.Contains(5) ? 1 : 0, actions.Count(a => a == NotifyCollectionChangedAction.Add));
        }

        /* The first item to the end is one move, and the same list again is nothing. */
        var items = Enumerable.Range(1, 6).Select(id => new Item(id, "x")).ToList();
        var list = new ObservableCollection<Item>(items);
        var seen = Record(list);
        var turned = items.Skip(1).Append(items[0]).ToList();
        KeyedList.Apply(list, turned, item => item.Id);
        KeyedList.Apply(list, turned, item => item.Id);
        Assert.Equal(turned, list);
        Assert.Equal([NotifyCollectionChangedAction.Move], seen);

        /* Several items with one key keep their number and order. */
        Item[] twins = [new(7, "b"), new(1, "a"), new(7, "c")];
        KeyedList.Apply(list, twins, item => item.Id);
        Assert.Equal(twins, list);
        KeyedList.Apply(list, twins[2..], item => item.Id);
        Assert.Equal(twins[2..], list);
    }

    private static List<NotifyCollectionChangedAction> Record(ObservableCollection<Item> list)
    {
        var actions = new List<NotifyCollectionChangedAction>();
        list.CollectionChanged += (_, e) => actions.Add(e.Action);
        return actions;
    }

    /// <summary>Every ordered choice of any number of <paramref name="ids"/>.</summary>
    private static IEnumerable<int[]> Arrangements(int[] ids) =>
        ids.SelectMany(first => Arrangements(ids.Where(id => id != first).ToArray()).Select(rest => rest.Prepend(first).ToArray())).Prepend([]);
}
