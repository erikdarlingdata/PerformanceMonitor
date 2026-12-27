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
using System.Text.Json;
using System.Text.Json.Nodes;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// #12809: what differs between the stored objects of one database and the ones a complete read found. Objects match by kind and oid,
/// then by kind, schema, name and parent name (a drop and recreate). Everything is dictionary lookups, so the pass stays near linear.
/// </summary>
public static class PgSchemaDiff
{
    private const int MaxChangeRows = 500;
    private const int MaxPartitionNames = 20;

    /// <summary>
    /// The objects whose definitions <see cref="Compare"/> needs: <c>Stored</c> from the store and <c>Current</c> from the monitored server.
    /// Neither input needs a definition. Both are empty when nothing changed.
    /// </summary>
    public static (IReadOnlyList<PgSchemaObjectKey> Stored, IReadOnlyList<PgSchemaObjectKey> Current) DefinitionsNeeded(
        IReadOnlyList<PgSchemaObject> stored, IReadOnlyList<PgSchemaObject> current)
    {
        ArgumentNullException.ThrowIfNull(stored);
        ArgumentNullException.ThrowIfNull(current);
        var match = Matching.Of(stored, current);
        var fromStore = new List<PgSchemaObjectKey>();
        var fromServer = new List<PgSchemaObjectKey>();
        foreach (var pair in match.Pairs)
        {
            if (pair.Old.Hash != pair.New.Hash)
            {
                fromStore.Add(Key(pair.Old));
                fromServer.Add(Key(pair.New));
            }
            else if (Moved(pair.Old, pair.New))
            {
                // The state row is written again and keeps the stored definition.
                fromStore.Add(Key(pair.Old));
            }
        }

        fromServer.AddRange(match.Added.Select(Key));
        // Only the stored definition says whether a dropped table was a partition.
        fromStore.AddRange(match.Removed.Where(o => CanBePartition(o.Kind)).Select(Key));
        return (fromStore, fromServer);
    }

    /// <summary>
    /// The change rows and the store writes. An object <see cref="DefinitionsNeeded"/> named carries its definition. One that was dropped
    /// between the two reads is not in <paramref name="current"/> and counts as dropped.
    /// </summary>
    public static PgSchemaDiffResult Compare(
        string databaseName, IReadOnlyList<PgSchemaObject> stored, IReadOnlyList<PgSchemaObject> current)
    {
        ArgumentNullException.ThrowIfNull(databaseName);
        ArgumentNullException.ThrowIfNull(stored);
        ArgumentNullException.ThrowIfNull(current);
        var pass = new Pass(databaseName, Matching.Of(stored, current));
        return pass.Run();
    }

    private static PgSchemaObjectKey Key(PgSchemaObject o) => new(o.Kind, o.Oid);

    private static bool Renamed(PgSchemaObject a, PgSchemaObject b) => a.Name != b.Name || a.Schema != b.Schema;

    private static bool Moved(PgSchemaObject a, PgSchemaObject b) =>
        a.Oid != b.Oid || Renamed(a, b) || a.ParentName != b.ParentName || a.ParentOid != b.ParentOid;

    private static bool CanBePartition(string kind) => kind is "table" or "partitioned_table" or "foreign_table";

    private static bool IsRelation(string kind) => CanBePartition(kind) || kind is "view" or "materialized_view";

    private static bool IsTableChild(string kind) => kind is "index" or "constraint" or "trigger";

    private static string FullName(PgSchemaObject o) => o.Schema.Length == 0 ? o.Name : o.Schema + "." + o.Name;

    private sealed record Pair(PgSchemaObject Old, PgSchemaObject New, bool Recreated);

    private sealed record Matching(List<Pair> Pairs, List<PgSchemaObject> Added, List<PgSchemaObject> Removed)
    {
        public static Matching Of(IReadOnlyList<PgSchemaObject> stored, IReadOnlyList<PgSchemaObject> current)
        {
            var old = new Dictionary<PgSchemaObjectKey, PgSchemaObject>();
            foreach (var o in stored)
            {
                old.TryAdd(Key(o), o);
            }

            var pairs = new List<Pair>();
            var added = new List<PgSchemaObject>();
            foreach (var o in current.OrderBy(o => o.Kind, StringComparer.Ordinal).ThenBy(o => o.Oid))
            {
                if (old.Remove(Key(o), out var was))
                {
                    pairs.Add(new Pair(was, o, false));
                }
                else
                {
                    added.Add(o);
                }
            }

            var gone = new Dictionary<(string, string, string, string?), Queue<PgSchemaObject>>();
            foreach (var o in old.Values.OrderBy(o => o.Kind, StringComparer.Ordinal).ThenBy(o => o.Oid))
            {
                var name = (o.Kind, o.Schema, o.Name, o.ParentName);
                if (!gone.TryGetValue(name, out var queue))
                {
                    gone[name] = queue = new Queue<PgSchemaObject>();
                }

                queue.Enqueue(o);
            }

            var created = new List<PgSchemaObject>();
            foreach (var o in added)
            {
                if (gone.TryGetValue((o.Kind, o.Schema, o.Name, o.ParentName), out var queue) && queue.Count > 0)
                {
                    pairs.Add(new Pair(queue.Dequeue(), o, true));
                }
                else
                {
                    created.Add(o);
                }
            }

            var removed = gone.Values.SelectMany(q => q).OrderBy(o => o.Kind, StringComparer.Ordinal).ThenBy(o => o.Oid).ToList();
            return new Matching(pairs, created, removed);
        }
    }

    private sealed record Column(long Num, IReadOnlyDictionary<string, JsonElement> Values);

    private sealed record Definition(SortedDictionary<string, JsonElement> Properties, IReadOnlyList<Column> Columns)
    {
        /// <summary>Null when the text is missing or is not a definition, so one bad row never loses the pass.</summary>
        public static Definition? Parse(string? text)
        {
            if (text == null)
            {
                return null;
            }

            try
            {
                using var document = JsonDocument.Parse(text);
                var properties = new SortedDictionary<string, JsonElement>(StringComparer.Ordinal);
                var columns = new List<Column>();
                foreach (var property in document.RootElement.EnumerateObject())
                {
                    if (property.Name != "columns")
                    {
                        properties[property.Name] = property.Value.Clone();
                    }
                    else if (property.Value.ValueKind != JsonValueKind.Null)
                    {
                        foreach (var column in property.Value.EnumerateArray())
                        {
                            var values = column.EnumerateObject().ToDictionary(v => v.Name, v => v.Value.Clone(), StringComparer.Ordinal);
                            columns.Add(new Column(values["num"].GetInt64(), values));
                        }
                    }
                }

                return new Definition(properties, columns);
            }
            catch (Exception e) when (e is JsonException or InvalidOperationException or KeyNotFoundException or FormatException
                or ArgumentException)
            {
                return null;
            }
        }
    }

    private sealed record ColumnChange(string Name, string Field, string? From, string? To);

    private sealed record Difference(
        List<string> Added, List<string> Removed, List<ColumnChange> Changed, List<(string Name, string? From, string? To)> Properties,
        bool Body)
    {
        public bool ColumnRenamed => Changed.Any(c => c.Field == "name");

        public bool SameColumnChanges(Difference other) =>
            Added.SequenceEqual(other.Added) && Removed.SequenceEqual(other.Removed) && Changed.SequenceEqual(other.Changed);

        // What a list of names leaves out, by name. A definition of an older collector has no such property, so its values are unknown.
        public static readonly IReadOnlyDictionary<string, string> ValuesOf = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["settings"] = "setting_hashes",
            ["member_of"] = "member_options"
        };

        private static IReadOnlyDictionary<string, JsonElement> Values(Definition of, string key) =>
            of.Properties.TryGetValue(key, out var values) && values.ValueKind == JsonValueKind.Object
                ? values.EnumerateObject().ToDictionary(v => v.Name, v => v.Value, StringComparer.Ordinal)
                : new Dictionary<string, JsonElement>();

        /// <summary>The names of a list, each name in <paramref name="changed"/> with what is known about its value. A setting's value is never shown.</summary>
        private static string? Named(
            Definition of, string key, IReadOnlyDictionary<string, JsonElement> values, HashSet<string> changed, bool after) =>
            !of.Properties.TryGetValue(key, out var names) || names.ValueKind != JsonValueKind.Array
                ? Text(of.Properties, key)
                : string.Join(", ", names.EnumerateArray().Select(n => Text(n) ?? string.Empty).Select(name =>
                    !changed.Contains(name) ? name
                    : key == "settings" ? (after ? name + " (new value)" : name)
                    : name + " (" + (Text(values, name) is { Length: > 0 } options ? options : "no options") + ")"));

        public static Difference Between(Definition a, Definition b)
        {
            var added = new List<string>();
            var removed = new List<string>();
            var changed = new List<ColumnChange>();
            var old = new Dictionary<long, Column>();
            foreach (var column in a.Columns)
            {
                old.TryAdd(column.Num, column);
            }

            foreach (var column in b.Columns.OrderBy(c => c.Num))
            {
                var name = Text(column.Values, "name") ?? string.Empty;
                if (!old.Remove(column.Num, out var was))
                {
                    added.Add(name);
                    continue;
                }

                Field(changed, name, "name", Text(was.Values, "name"), name);
                Field(changed, name, "type", Text(was.Values, "type"), Text(column.Values, "type"));
                Field(changed, name, "nullable", Nullable(was), Nullable(column));
                // A generated column's default is an md5 of the expression: it says that it changed and nothing a reader can use.
                var generated = Text(was.Values, "generated") is { Length: > 0 } || Text(column.Values, "generated") is { Length: > 0 };
                var before = Text(was.Values, "default");
                var after = Text(column.Values, "default");
                if (before != after)
                {
                    changed.Add(new ColumnChange(name, "default", generated ? null : before, generated ? null : after));
                }

                Field(changed, name, "identity", Text(was.Values, "identity"), Text(column.Values, "identity"));
                Field(changed, name, "generated", Text(was.Values, "generated"), Text(column.Values, "generated"));
                Field(changed, name, "collation", Text(was.Values, "collation"), Text(column.Values, "collation"));
            }

            removed.AddRange(old.Values.OrderBy(c => c.Num).Select(c => Text(c.Values, "name") ?? string.Empty));

            var properties = new List<(string, string?, string?)>();
            var body = false;
            foreach (var key in a.Properties.Keys.Union(b.Properties.Keys).OrderBy(k => k, StringComparer.Ordinal))
            {
                if (ValuesOf.Values.Contains(key))
                {
                    continue;
                }

                var from = Text(a.Properties, key);
                var to = Text(b.Properties, key);
                if (ValuesOf.TryGetValue(key, out var valuesKey))
                {
                    var before = Values(a, valuesKey);
                    var after = Values(b, valuesKey);
                    var other = after.Where(v => before.TryGetValue(v.Key, out var was) && Text(was) != Text(v.Value))
                        .Select(v => v.Key).ToHashSet(StringComparer.Ordinal);
                    from = Named(a, key, before, other, after: false);
                    to = Named(b, key, after, other, after: true);
                }

                if (from == to)
                {
                    continue;
                }

                if (key == "body")
                {
                    body = true;
                }
                else
                {
                    properties.Add((key, from, to));
                }
            }

            return new Difference(added, removed, changed, properties, body);
        }

        private static void Field(List<ColumnChange> into, string column, string field, string? from, string? to)
        {
            if (from != to)
            {
                into.Add(new ColumnChange(column, field, from, to));
            }
        }

        private static string? Nullable(Column column) => Text(column.Values, "not_null") switch
        {
            "true" => "false",
            "false" => "true",
            _ => null
        };

        private static string? Text(IReadOnlyDictionary<string, JsonElement> values, string key) =>
            values.TryGetValue(key, out var value) ? Text(value) : null;

        private static string? Text(JsonElement value) => value.ValueKind switch
        {
            JsonValueKind.Null => null,
            JsonValueKind.String => value.GetString(),
            JsonValueKind.Array => string.Join(", ", value.EnumerateArray().Select(Text)),
            _ => value.GetRawText()
        };
    }

    /// <summary>What a table's row, or a partitions_changed row, counts instead of listing.</summary>
    private sealed class Counted
    {
        public int Indexes;
        public int Constraints;
        public int Triggers;
        public readonly List<string> PartitionsAdded = [];
        public readonly List<string> PartitionsDropped = [];

        public void Child(string kind)
        {
            if (kind == "index")
            {
                Indexes++;
            }
            else if (kind == "constraint")
            {
                Constraints++;
            }
            else
            {
                Triggers++;
            }
        }

        public void Write(JsonObject into)
        {
            Count(into, "indexes", Indexes);
            Count(into, "constraints", Constraints);
            Count(into, "triggers", Triggers);
            Count(into, "partitions_added", PartitionsAdded.Count);
            Count(into, "partitions_dropped", PartitionsDropped.Count);
            var names = PartitionsAdded.Order(StringComparer.Ordinal).Concat(PartitionsDropped.Order(StringComparer.Ordinal))
                .Take(MaxPartitionNames).ToList();
            Names(into, "partition_names", names);
        }

        private static void Count(JsonObject into, string name, int value)
        {
            if (value > 0)
            {
                into[name] = value;
            }
        }
    }

    private static void Names(JsonObject into, string field, List<string> names)
    {
        if (names.Count > 0)
        {
            into[field] = new JsonArray(names.Select(n => (JsonNode?)JsonValue.Create(n)).ToArray());
        }
    }

    private static JsonObject Entry(string name, string? field, string? from, string? to)
    {
        var entry = new JsonObject { ["name"] = name };
        if (field != null)
        {
            entry["field"] = field;
        }

        if (from != null)
        {
            entry["from"] = from;
        }

        if (to != null)
        {
            entry["to"] = to;
        }

        return entry;
    }

    private static string? DetailText(JsonObject detail) => detail.Count == 0 ? null : detail.ToJsonString();

    private sealed class Pass(string databaseName, Matching match)
    {
        private readonly Dictionary<PgSchemaObject, Definition?> _parsed = new(ReferenceEqualityComparer.Instance);
        private readonly Dictionary<PgSchemaObject, Difference?> _differences = new(ReferenceEqualityComparer.Instance);
        private readonly Dictionary<long, Pair> _staying = [];
        private readonly Dictionary<long, long> _replaced = [];
        private readonly Dictionary<long, PgSchemaObject> _created = [];
        private readonly Dictionary<long, PgSchemaObject> _dropped = [];
        private readonly Dictionary<long, Counted> _onCreated = [];
        private readonly Dictionary<long, Counted> _onDropped = [];
        private readonly Dictionary<long, Counted> _onStaying = [];
        private readonly List<PgSchemaChange> _changes = [];

        public PgSchemaDiffResult Run()
        {
            var upserts = new List<PgSchemaObject>();
            var deletes = new List<PgSchemaObjectKey>();
            foreach (var pair in match.Pairs)
            {
                if (IsRelation(pair.New.Kind))
                {
                    _staying[pair.New.Oid] = pair;
                }
            }

            foreach (var o in match.Added.Where(o => IsRelation(o.Kind)))
            {
                _created[o.Oid] = o;
            }

            foreach (var o in match.Removed.Where(o => IsRelation(o.Kind)))
            {
                _dropped[o.Oid] = o;
            }

            // A table dropped and created again has a new oid. What did not come back still names the old one.
            foreach (var pair in match.Pairs.Where(p => p.Recreated && IsRelation(p.New.Kind)))
            {
                _replaced[pair.Old.Oid] = pair.New.Oid;
            }

            // Counting runs first: the rows of created and dropped tables carry the totals.
            var listedAdded = match.Added.Where(o => !Count(o, _created, _onCreated, added: true)).ToList();
            var listedRemoved = match.Removed.Where(o => !Count(o, _dropped, _onDropped, added: false)).ToList();

            foreach (var o in listedRemoved)
            {
                Row(o, "dropped", null, Counts(_onDropped, o));
            }

            foreach (var o in listedAdded)
            {
                Row(o, "created", null, Counts(_onCreated, o));
            }

            upserts.AddRange(match.Added);
            deletes.AddRange(match.Removed.Select(Key));

            foreach (var pair in match.Pairs)
            {
                var (old, now, recreated) = pair;
                var hashDiffers = old.Hash != now.Hash;
                if (recreated)
                {
                    deletes.Add(Key(old));
                }

                if (hashDiffers || Moved(old, now))
                {
                    upserts.Add(hashDiffers || now.Definition != null ? now : now with { Definition = old.Definition });
                }

                var renamed = Renamed(old, now);
                // The hash is made from raw catalog columns, so it can differ when the definition does not.
                var sameDefinition = !hashDiffers || (!renamed && old.ParentName == now.ParentName && SameDefinition(pair));
                var moved = MovedToAnotherParent(pair);
                if ((sameDefinition && !renamed && !moved) || (!moved && Folded(pair)))
                {
                    continue;
                }

                var detail = new JsonObject();
                var properties = new JsonArray();
                if (moved)
                {
                    // The old parent can have been renamed in the same pass, and the new one can have its name.
                    var parent = _staying.TryGetValue(old.ParentOid!.Value, out var staying) ? FullName(staying.New) : old.ParentName;
                    properties.Add(Entry("parent_table", null, parent, now.ParentName));
                }

                if (hashDiffers && DifferenceOf(pair) is { } difference)
                {
                    Names(detail, "columns_added", difference.Added);
                    Names(detail, "columns_removed", difference.Removed);
                    if (difference.Changed.Count > 0)
                    {
                        detail["columns_changed"] = new JsonArray(
                            difference.Changed.Select(c => (JsonNode?)Entry(c.Name, c.Field, c.From, c.To)).ToArray());
                    }

                    foreach (var (name, from, to) in difference.Properties)
                    {
                        properties.Add(Entry(name, null, from, to));
                    }

                    if (difference.Body)
                    {
                        detail["body_changed"] = true;
                    }

                    if (recreated)
                    {
                        detail["recreated"] = true;
                    }
                }

                if (properties.Count > 0)
                {
                    detail["properties_changed"] = properties;
                }

                Row(now, renamed ? "renamed" : "altered", renamed ? FullName(old) : null, DetailText(detail));
            }

            foreach (var (oid, counted) in _onStaying)
            {
                var detail = new JsonObject();
                counted.Write(detail);
                Row(_staying[oid].New, "partitions_changed", null, DetailText(detail));
            }

            return new PgSchemaDiffResult(
                Capped(),
                upserts,
                deletes);
        }

        private void Row(PgSchemaObject o, string changeKind, string? previousName, string? detail) =>
            _changes.Add(new PgSchemaChange(databaseName, o.Kind, o.Oid, o.Schema, o.Name, o.ParentName, changeKind, previousName, detail));

        private static string? Counts(Dictionary<long, Counted> counts, PgSchemaObject o)
        {
            if (!IsRelation(o.Kind) || !counts.TryGetValue(o.Oid, out var counted))
            {
                return null;
            }

            var detail = new JsonObject();
            counted.Write(detail);
            return DetailText(detail);
        }

        private Definition? Parsed(PgSchemaObject o)
        {
            if (!_parsed.TryGetValue(o, out var definition))
            {
                _parsed[o] = definition = Definition.Parse(o.Definition);
            }

            return definition;
        }

        private Difference? DifferenceOf(Pair pair)
        {
            if (!_differences.TryGetValue(pair.New, out var difference))
            {
                var a = Parsed(pair.Old);
                var b = Parsed(pair.New);
                _differences[pair.New] = difference = a == null || b == null ? null : Difference.Between(a, b);
            }

            return difference;
        }

        /// <summary>Two missing or unreadable definitions are not the same one.</summary>
        private bool SameDefinition(Pair pair)
        {
            if (Parsed(pair.Old) == null || Parsed(pair.New) == null)
            {
                return false;
            }

            var old = JsonNode.Parse(pair.Old.Definition!)!.AsObject();
            var now = JsonNode.Parse(pair.New.Definition!)!.AsObject();
            foreach (var key in Difference.ValuesOf.Values.Where(k => old.ContainsKey(k) != now.ContainsKey(k)))
            {
                old.Remove(key);
                now.Remove(key);
            }

            return JsonNode.DeepEquals(old, now);
        }

        /// <summary>A partition detached from one table and attached to another. A parent dropped and created again is still the same one.</summary>
        private bool MovedToAnotherParent(Pair pair) =>
            CanBePartition(pair.New.Kind) && pair.Old.ParentOid is { } from && pair.New.ParentOid is { } to
            && from != to && !(_replaced.TryGetValue(from, out var replacement) && replacement == to);

        private bool IsPartition(PgSchemaObject o) =>
            CanBePartition(o.Kind) && Parsed(o) is { } definition
            && definition.Properties.TryGetValue("partition_bound", out var bound) && bound.ValueKind != JsonValueKind.Null;

        /// <summary>
        /// Whether a created or dropped object is counted on a table's row. <paramref name="tables"/> are the relations created (or
        /// dropped) in this pass.
        /// </summary>
        private bool Count(PgSchemaObject o, Dictionary<long, PgSchemaObject> tables, Dictionary<long, Counted> onTables, bool added)
        {
            if (o.ParentOid is not { } parent)
            {
                return false;
            }

            if (IsTableChild(o.Kind))
            {
                if (!tables.ContainsKey(parent))
                {
                    return false;
                }

                Bucket(onTables, parent).Child(o.Kind);
                return true;
            }

            if (!IsPartition(o))
            {
                return false;
            }

            if (!added && _replaced.TryGetValue(parent, out var replacement))
            {
                parent = replacement;
            }

            // A partition created or dropped with its own parent has no row for its sub-partitions: they go on the nearest one that has.
            while (tables.TryGetValue(parent, out var above) && above.ParentOid is { } higher && IsPartition(above))
            {
                parent = higher;
            }

            Dictionary<long, Counted> bucket;
            if (tables.ContainsKey(parent))
            {
                bucket = onTables;
            }
            else if (_staying.ContainsKey(parent))
            {
                bucket = _onStaying;
            }
            else
            {
                return false;
            }

            var counted = Bucket(bucket, parent);
            (added ? counted.PartitionsAdded : counted.PartitionsDropped).Add(FullName(o));
            return true;
        }

        private static Counted Bucket(Dictionary<long, Counted> counts, long oid)
        {
            if (!counts.TryGetValue(oid, out var counted))
            {
                counts[oid] = counted = new Counted();
            }

            return counted;
        }

        /// <summary>Whether a change is only the echo of its table's change, which the table's row already reports.</summary>
        private bool Folded(Pair pair)
        {
            var (old, now, recreated) = pair;
            if (recreated || old.Name != now.Name || now.ParentOid is not { } parent || !_staying.TryGetValue(parent, out var table))
            {
                return false;
            }

            if (IsTableChild(now.Kind))
            {
                if (!Renamed(table.Old, table.New) && DifferenceOf(table) is not { ColumnRenamed: true })
                {
                    return false;
                }

                // The definition text repeats the names of the table and its columns, and the hash holds none of them.
                return old.Hash == now.Hash;
            }

            return old.Schema == now.Schema && IsPartition(now) && IsPartition(old)
                && DifferenceOf(pair) is { Body: false, Properties.Count: 0 } mine
                && DifferenceOf(table) is { } theirs && mine.SameColumnChanges(theirs);
        }

        /// <summary>Dropped, then altered and renamed, then created, tables ahead of what belongs to them; at most 500 and a count.</summary>
        private List<PgSchemaChange> Capped()
        {
            var ordered = _changes
                .OrderBy(c => c.ChangeKind == "dropped" ? 0 : c.ChangeKind == "created" ? 2 : 1)
                .ThenBy(c => IsRelation(c.Kind) ? 0 : 1)
                .ThenBy(c => c.Kind, StringComparer.Ordinal)
                .ThenBy(c => c.Schema, StringComparer.Ordinal)
                .ThenBy(c => c.Name, StringComparer.Ordinal)
                .ThenBy(c => c.ParentName, StringComparer.Ordinal)
                .ThenBy(c => c.Oid)
                .ThenBy(c => c.ChangeKind, StringComparer.Ordinal)
                .ToList();
            var more = ordered.Count - MaxChangeRows;
            if (more > 0)
            {
                ordered.RemoveRange(MaxChangeRows, more);
                var detail = new JsonObject { ["not_listed"] = more };
                ordered.Add(new PgSchemaChange(
                    databaseName, "database", 0, string.Empty, databaseName, null, "truncated_list", null, detail.ToJsonString()));
            }

            return ordered;
        }
    }
}
