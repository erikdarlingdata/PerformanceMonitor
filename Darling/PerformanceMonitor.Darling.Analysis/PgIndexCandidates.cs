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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// #12277: the ranking and overlap decisions behind <c>get_pg_index_candidates</c>, over rows already read from the store (no SQL here). A candidate is a table and the
/// key columns an index could lead with. Two sources feed it, the sampled single-column predicates of <c>pg_qualstats</c> and the foreign keys that have no supporting index.
/// The same table and columns from both sources are one candidate that names both. Each candidate is compared with the stored btree indexes of its table, and carries the
/// table's write rate. A figure the store does not have is null, never 0, and the statement is a suggestion that is never run.
/// </summary>
public static class PgIndexCandidates
{
    public const string SourceQualstats = "qualstats";

    public const string SourceForeignKey = "fk";

    public const string OverlapNone = "none";
    public const string OverlapSame = "same";
    public const string OverlapCoveredBy = "covered_by";
    public const string OverlapCovers = "covers";
    public const string OverlapUnknown = "unknown";

    public sealed record QueryServed(long QueryId, long SampledExecutions);

    public sealed record Overlap(string Kind, string? Index);

    public sealed record WriteCost(double? InsUpdDelPerDay, double? HotUpdateShare, double SpanSeconds);

    /// <param name="RowsFiltered">Rows the sampled predicates discarded, summed over the statements, null for a candidate no predicate named.</param>
    /// <param name="FilteredPct">Rows discarded as a percentage of rows evaluated, null when no row was evaluated or no predicate named the candidate.</param>
    /// <param name="SampleRate">The lowest sample rate of the predicates behind it (the counts are NOT scaled up by it), null with no predicate.</param>
    /// <param name="TableBytes">The referencing table's size, from the foreign key capture, null for a candidate no foreign key named.</param>
    /// <param name="IsPartitioned">True or false from the foreign key capture of the table, null when the store does not say (a predicate-only candidate).</param>
    public sealed record Candidate(
        string Database, string Schema, string Table, IReadOnlyList<string> Columns, string CreateStatement, IReadOnlyList<string> Sources,
        IReadOnlyList<QueryServed> QueriesServed, long? RowsFiltered, double? FilteredPct, double? SampleRate, long? TableBytes, string? ConstraintName,
        bool? IsPartitioned, Overlap Overlap, WriteCost? WriteCost);

    /// <summary>A btree index parsed from its stored definition: the key columns in order, no INCLUDE columns.</summary>
    internal sealed record ParsedIndex(string Name, IReadOnlyList<string> KeyColumns);

    private static readonly StringComparer Ordinal = StringComparer.Ordinal;

    public static (string, string, string) TableKey(string? database, string? schema, string? table) =>
        (database ?? string.Empty, schema ?? string.Empty, table ?? string.Empty);

    /// <summary>
    /// Builds the ranked candidates. <paramref name="existing"/> are the stored indexes of the candidates' tables, <paramref name="rates"/> the write rate by <see cref="TableKey"/>.
    /// A table with no stored index row reads overlap <c>unknown</c>: the usage collector skips an index under 64 kB, so no row does not mean no index.
    /// </summary>
    public static List<Candidate> Build(
        IEnumerable<DarlingPgIndexCandidateReader.QualstatsRow> qualstats,
        IEnumerable<DarlingPgIndexGapsReader.PgIndexGapRow> foreignKeys,
        IEnumerable<DarlingPgIndexCandidateReader.ExistingIndexRow> existing,
        IReadOnlyDictionary<(string, string, string), PgIndexGapsFinding.TableRate> rates)
    {
        ArgumentNullException.ThrowIfNull(qualstats);
        ArgumentNullException.ThrowIfNull(foreignKeys);
        ArgumentNullException.ThrowIfNull(existing);
        ArgumentNullException.ThrowIfNull(rates);

        var byKey = new Dictionary<(string, string, string, string), Working>();

        foreach (var g in qualstats
            .Where(q => q.DatabaseName is not null && q.SchemaName is not null && q.TableName is not null && !string.IsNullOrEmpty(q.ColumnName))
            .GroupBy(q => (q.DatabaseName!, q.SchemaName!, q.TableName!, q.ColumnName!)))
        {
            var w = Get(byKey, g.Key.Item1, g.Key.Item2, g.Key.Item3, [g.Key.Item4]);
            w.Sources.Add(SourceQualstats);
            w.RowsFiltered = g.Sum(q => q.RowsFiltered);
            var evaluated = g.Sum(q => q.RowsEvaluated);
            w.FilteredPct = evaluated > 0 ? (double)w.RowsFiltered / evaluated * 100.0 : null;
            w.SampleRate = g.Min(q => q.SampleRate);
            w.Queries.AddRange(g.GroupBy(q => q.QueryId).Select(s => new QueryServed(s.Key, s.Sum(q => q.SampleCount))));
        }

        foreach (var fk in foreignKeys.Where(r => r.Kind == PgIndexGapsCollector.KindForeignKey && r.DatabaseName is not null && r.SchemaName is not null && r.TableName is not null))
        {
            var columns = SplitIdentifiers(fk.IndexColumns);
            if (columns.Count == 0)
                continue;
            var w = Get(byKey, fk.DatabaseName!, fk.SchemaName!, fk.TableName!, columns);
            w.Sources.Add(SourceForeignKey);
            w.TableBytes = fk.TableBytes;
            w.ConstraintName = fk.ConstraintName;
            w.IsPartitioned = fk.IsPartitioned;
        }

        var indexesByTable = existing
            .Where(i => i.DatabaseName is not null && i.SchemaName is not null && i.TableName is not null && i.IndexName is not null)
            .GroupBy(i => TableKey(i.DatabaseName, i.SchemaName, i.TableName))
            .ToDictionary(g => g.Key, g => g.ToList());

        var built = new List<(Candidate Candidate, int Sources)>();
        foreach (var w in byKey.Values)
        {
            var key = TableKey(w.Database, w.Schema, w.Table);
            /* A partitioned table may be named by a foreign key capture of its own: the flag carries to a predicate-only candidate on the same table. */
            var partitioned = w.IsPartitioned
                ?? byKey.Values.FirstOrDefault(o => o.IsPartitioned is not null && TableKey(o.Database, o.Schema, o.Table) == key)?.IsPartitioned;
            built.Add((new Candidate(
                w.Database, w.Schema, w.Table, w.Columns,
                CreateStatement(w.Schema, w.Table, w.Columns, partitioned == true),
                w.Sources.OrderBy(s => s, Ordinal).ToList(),
                w.Queries.OrderByDescending(q => q.SampledExecutions).ThenBy(q => q.QueryId).ToList(),
                w.Sources.Contains(SourceQualstats) ? w.RowsFiltered : null,
                w.FilteredPct, w.SampleRate, w.TableBytes, w.ConstraintName, partitioned,
                OverlapOf(w.Columns, indexesByTable.GetValueOrDefault(key)),
                WriteCostOf(rates.GetValueOrDefault(key))), w.Sources.Count));
        }

        /* Rank: a candidate an existing index already serves (same, covered_by) after the rest, then the one more sources agree on, then the heavier read (rows the predicates
           discarded, then the foreign key table's size), then names so a tie is stable. */
        return built
            .OrderBy(b => b.Candidate.Overlap.Kind is OverlapSame or OverlapCoveredBy ? 1 : 0)
            .ThenByDescending(b => b.Sources)
            .ThenByDescending(b => b.Candidate.RowsFiltered ?? 0)
            .ThenByDescending(b => b.Candidate.TableBytes ?? 0)
            .ThenBy(b => b.Candidate.Database, Ordinal)
            .ThenBy(b => b.Candidate.Schema, Ordinal)
            .ThenBy(b => b.Candidate.Table, Ordinal)
            .ThenBy(b => string.Join(",", b.Candidate.Columns), Ordinal)
            .Select(b => b.Candidate)
            .ToList();
    }

    private sealed class Working
    {
        public required string Database { get; init; }
        public required string Schema { get; init; }
        public required string Table { get; init; }
        public required IReadOnlyList<string> Columns { get; init; }
        public HashSet<string> Sources { get; } = new(Ordinal);
        public List<QueryServed> Queries { get; } = [];
        public long RowsFiltered { get; set; }
        public double? FilteredPct { get; set; }
        public double? SampleRate { get; set; }
        public long? TableBytes { get; set; }
        public string? ConstraintName { get; set; }
        public bool? IsPartitioned { get; set; }
    }

    private static Working Get(Dictionary<(string, string, string, string), Working> map, string database, string schema, string table, IReadOnlyList<string> columns)
    {
        var key = (database, schema, table, string.Join("\u001f", columns));
        if (!map.TryGetValue(key, out var w))
            map[key] = w = new Working { Database = database, Schema = schema, Table = table, Columns = columns };
        return w;
    }

    /// <summary>
    /// The statement a DBA could run. CONCURRENTLY builds without blocking writes, but PostgreSQL refuses it for an index on a partitioned table, so a partitioned table prints the plain
    /// statement, which locks the table against writes while it builds. A suggestion only, never run by Darling.
    /// </summary>
    public static string CreateStatement(string schema, string table, IReadOnlyList<string> columns, bool partitioned) =>
        $"CREATE INDEX {(partitioned ? "" : "CONCURRENTLY ")}ON {DarlingPgIndexGapsReader.QuoteIdentifier(schema)}.{DarlingPgIndexGapsReader.QuoteIdentifier(table)} " +
        $"({string.Join(", ", columns.Select(DarlingPgIndexGapsReader.QuoteIdentifier))});";

    /// <summary>The table's write rate, or null when the store holds none (a table under the counter collector's size floor, or one sample only).</summary>
    public static WriteCost? WriteCostOf(PgIndexGapsFinding.TableRate? rate)
    {
        if (rate is null || rate.SpanSeconds <= 0)
            return null;
        var perDay = (rate.Inserts + rate.Updates + rate.Deletes) / rate.SpanSeconds * 86400.0;
        return new WriteCost(perDay, rate.Updates > 0 ? (double)rate.HotUpdates / rate.Updates : null, rate.SpanSeconds);
    }

    /// <summary>
    /// How the candidate's key columns relate to the stored indexes of its table. <c>same</c>: an index with exactly these key columns. <c>covered_by</c>: the candidate is a leading prefix
    /// of a wider index. <c>covers</c>: an existing index is a leading prefix of the candidate. Only valid, non-partial, non-expression btree indexes count. A table with no stored index
    /// row is <c>unknown</c>, since an index under 64 kB is not stored.
    /// </summary>
    internal static Overlap OverlapOf(IReadOnlyList<string> columns, List<DarlingPgIndexCandidateReader.ExistingIndexRow>? indexes)
    {
        if (indexes is null || indexes.Count == 0)
            return new Overlap(OverlapUnknown, null);

        Overlap? covers = null;
        Overlap? coveredBy = null;
        foreach (var row in indexes.OrderBy(i => i.IndexName, Ordinal))
        {
            var parsed = Parse(row);
            if (parsed is null)
                continue;
            var key = parsed.KeyColumns;
            if (key.SequenceEqual(columns, Ordinal))
                return new Overlap(OverlapSame, parsed.Name);
            if (key.Count > columns.Count && key.Take(columns.Count).SequenceEqual(columns, Ordinal))
                coveredBy ??= new Overlap(OverlapCoveredBy, parsed.Name);
            else if (key.Count < columns.Count && columns.Take(key.Count).SequenceEqual(key, Ordinal))
                covers ??= new Overlap(OverlapCovers, parsed.Name);
        }

        return coveredBy ?? covers ?? new Overlap(OverlapNone, null);
    }

    internal static ParsedIndex? Parse(DarlingPgIndexCandidateReader.ExistingIndexRow row)
    {
        if (!row.IsValid || row.IsPartial || row.IsExpression || row.IndexName is null || row.IndexDefinition is null
            || !string.Equals(row.IndexMethod, "btree", StringComparison.OrdinalIgnoreCase))
            return null;
        var columns = KeyColumnsOf(row.IndexDefinition);
        return columns is null ? null : new ParsedIndex(row.IndexName, columns);
    }

    /// <summary>
    /// The key columns of a <c>CREATE INDEX ... USING btree (a, "B" DESC, c text_pattern_ops) INCLUDE (d)</c> definition, in order, or null when the list holds an expression or cannot be read.
    /// Sort order, collation and operator class after a column name are dropped, and so are the INCLUDE columns.
    /// </summary>
    internal static List<string>? KeyColumnsOf(string definition)
    {
        var using_ = definition.IndexOf(" USING ", StringComparison.OrdinalIgnoreCase);
        if (using_ < 0)
            return null;
        var open = definition.IndexOf('(', using_);
        if (open < 0)
            return null;

        var depth = 0;
        var inQuotes = false;
        var close = -1;
        for (var i = open; i < definition.Length; i++)
        {
            var c = definition[i];
            if (c == '"')
                inQuotes = !inQuotes;
            else if (!inQuotes && c == '(')
                depth++;
            else if (!inQuotes && c == ')' && --depth == 0)
            {
                close = i;
                break;
            }
        }

        if (close < 0)
            return null;

        var columns = new List<string>();
        foreach (var item in SplitTopLevel(definition[(open + 1)..close]))
        {
            var name = LeadingIdentifier(item.Trim(), out var restStartsWithCall);
            if (name is null || restStartsWithCall)
                return null;
            columns.Add(name);
        }

        return columns.Count == 0 ? null : columns;
    }

    /// <summary>The identifier a list item starts with (unquoted, "" doubled inside quotes undone), null for an item that is an expression. <paramref name="call"/> is true when a parenthesis follows the name, a function call.</summary>
    private static string? LeadingIdentifier(string item, out bool call)
    {
        call = false;
        if (item.Length == 0 || item[0] == '(')
            return null;

        string name;
        int end;
        if (item[0] == '"')
        {
            var sb = new System.Text.StringBuilder();
            var i = 1;
            while (i < item.Length)
            {
                if (item[i] == '"')
                {
                    if (i + 1 < item.Length && item[i + 1] == '"')
                    {
                        sb.Append('"');
                        i += 2;
                        continue;
                    }

                    break;
                }

                sb.Append(item[i++]);
            }

            if (i >= item.Length)
                return null;
            name = sb.ToString();
            end = i + 1;
        }
        else
        {
            end = 0;
            while (end < item.Length && !char.IsWhiteSpace(item[end]) && item[end] != '(' && item[end] != ',')
                end++;
            name = item[..end];
        }

        var rest = item[end..].TrimStart();
        call = rest.StartsWith('(');
        return name.Length == 0 ? null : name;
    }

    private static IEnumerable<string> SplitTopLevel(string list)
    {
        var depth = 0;
        var inQuotes = false;
        var start = 0;
        for (var i = 0; i < list.Length; i++)
        {
            var c = list[i];
            if (c == '"')
                inQuotes = !inQuotes;
            else if (!inQuotes && c == '(')
                depth++;
            else if (!inQuotes && c == ')')
                depth--;
            else if (!inQuotes && depth == 0 && c == ',')
            {
                yield return list[start..i];
                start = i + 1;
            }
        }

        yield return list[start..];
    }

    /// <summary>The column names of a stored column list such as <c>"a", "b"</c> (the foreign key capture quotes names that need it and keeps key order).</summary>
    internal static List<string> SplitIdentifiers(string? list)
    {
        var names = new List<string>();
        if (string.IsNullOrWhiteSpace(list))
            return names;
        foreach (var item in SplitTopLevel(list))
        {
            var name = LeadingIdentifier(item.Trim(), out _);
            if (name is not null)
                names.Add(name);
        }

        return names;
    }
}
