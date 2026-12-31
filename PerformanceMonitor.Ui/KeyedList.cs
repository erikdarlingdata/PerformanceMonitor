/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Collections.ObjectModel;
using System.Linq;

namespace PerformanceMonitor.Ui;

/// <summary>#13958: brings a bound list to a wanted list by key, so an ItemsControl keeps each key's container and its built template.</summary>
public static class KeyedList
{
    /// <summary>
    /// Makes <paramref name="shown"/> equal to <paramref name="wanted"/>: items whose key is gone are removed, the others are moved, inserted or
    /// replaced (when the key has another object). Items that share a key are matched in order.
    /// </summary>
    public static void Apply<TItem, TKey>(ObservableCollection<TItem> shown, IReadOnlyList<TItem> wanted, Func<TItem, TKey> keyOf)
        where TItem : class
        where TKey : notnull
    {
        ArgumentNullException.ThrowIfNull(shown);
        ArgumentNullException.ThrowIfNull(wanted);
        ArgumentNullException.ThrowIfNull(keyOf);

        var target = Slots(wanted, keyOf);
        var current = Slots(shown, keyOf);
        var place = new Dictionary<(TKey, int), int>(target.Count);
        for (var i = 0; i < target.Count; i++)
        {
            place[target[i]] = i;
        }

        for (var i = current.Count - 1; i >= 0; i--)
        {
            if (!place.ContainsKey(current[i]))
            {
                shown.RemoveAt(i);
                current.RemoveAt(i);
            }
        }

        var present = current.ToHashSet();
        for (var i = 0; i < target.Count; i++)
        {
            if (!present.Contains(target[i]))
            {
                shown.Insert(i, wanted[i]);
                current.Insert(i, target[i]);
                continue;
            }

            var at = current.IndexOf(target[i], i);
            if (at == i + 1)
            {
                /* The item here belongs further down: one move takes it there, where pulling up each item below it would take many. */
                Move(i, Math.Min(place[current[i]], current.Count - 1));
            }
            else if (at != i)
            {
                Move(at, i);
            }

            if (!ReferenceEquals(shown[i], wanted[i]))
            {
                shown[i] = wanted[i];
            }
        }

        void Move(int from, int to)
        {
            shown.Move(from, to);
            var slot = current[from];
            current.RemoveAt(from);
            current.Insert(to, slot);
        }
    }

    /// <summary>Each item's key with its number among the items of that key.</summary>
    private static List<(TKey Key, int Number)> Slots<TItem, TKey>(IReadOnlyCollection<TItem> items, Func<TItem, TKey> keyOf)
        where TKey : notnull
    {
        var seen = new Dictionary<TKey, int>(items.Count);
        var slots = new List<(TKey, int)>(items.Count);
        foreach (var item in items)
        {
            var key = keyOf(item);
            var number = seen.GetValueOrDefault(key);
            seen[key] = number + 1;
            slots.Add((key, number));
        }

        return slots;
    }
}
