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
using System.Text.RegularExpressions;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #5245: which databases a database-scoped read covers. An empty set means every database, so <c>default</c> is "all".
/// <para>A null or blank name is no name. Others are kept exactly, never trimmed or case-folded, because the SQL compares with
/// <c>=</c>. MCP callers' names are resolved to the stored spelling by <c>McpDatabaseNameFilter</c> (#9065).</para>
/// <para>A statement carries <see cref="Clause"/> with one <c>$n</c> and always binds <see cref="Parameter"/>, so its text never
/// changes. The names travel as one <c>text[]</c> parameter, never in SQL text. Both match the Viewer's
/// <c>DatabaseFilterClause</c> and <c>DatabaseFilterParameter</c> (a test keeps them equal).</para>
/// <para>The web route caps the names (50, 128 characters each, 4,096 encoded bytes) before it builds a filter.</para>
/// </summary>
public readonly record struct DatabaseFilter
{
    /// <summary>What <see cref="Describe"/> says for a selection of two or more databases.</summary>
    public const string ManyDatabasesDescription = "the chosen databases";

    /// <summary>The kept names: null for "all", otherwise at least one, distinct, never blank.</summary>
    private readonly string[]? _names;

    /// <summary>#5633 review L2 leftover: names a read must NOT cover, set only by <see cref="Excluding"/> on an <see cref="All"/>
    /// filter. Null when nothing is excluded. Only the readers that carry <see cref="ExcludeClause(string, int)"/> apply it.</summary>
    private readonly string[]? _excluded;

    private DatabaseFilter(string[] names) => _names = names;

    private DatabaseFilter(string[]? names, string[]? excluded)
    {
        _names = names;
        _excluded = excluded;
    }

    /// <summary>Every database (the same value as <c>default</c>).</summary>
    public static DatabaseFilter All => default;

    /// <summary>One database by name; a null, empty or whitespace-only name is <see cref="All"/>.</summary>
    public static DatabaseFilter One(string? name) =>
        string.IsNullOrWhiteSpace(name) ? default : new DatabaseFilter([name]);

    /// <summary>
    /// The listed databases: blank names are dropped, repeats are kept once (ordinal, first seen first), and a
    /// list with no name left, or a null list, is <see cref="All"/>.
    /// </summary>
    public static DatabaseFilter Of(IEnumerable<string?>? names)
    {
        if (names is null)
        {
            return default;
        }

        var kept = new List<string>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var name in names)
        {
            if (!string.IsNullOrWhiteSpace(name) && seen.Add(name))
            {
                kept.Add(name);
            }
        }

        return kept.Count == 0 ? default : new DatabaseFilter(kept.ToArray());
    }

    /// <summary>
    /// Every database except <paramref name="excluded"/> (blank names dropped, repeats kept once). It is still <see cref="IsAll"/>,
    /// so a caller that does not apply the exclusion reads every database. A list with no name left is <see cref="All"/>. The
    /// top-procedures ranking and the Query Store regressions apply it (#6654, see <see cref="ExcludeClause(string, int)"/>).
    /// <c>CurrentDatabaseScope.NarrowAsync</c> is its one producer (#5633).
    /// </summary>
    public static DatabaseFilter Excluding(IEnumerable<string?>? excluded)
    {
        var kept = new List<string>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var name in excluded ?? Array.Empty<string?>())
        {
            if (!string.IsNullOrWhiteSpace(name) && seen.Add(name))
            {
                kept.Add(name);
            }
        }

        return kept.Count == 0 ? default : new DatabaseFilter(null, kept.ToArray());
    }

    /// <summary>The names a read leaves out (empty when none): see <see cref="Excluding"/>.</summary>
    public IReadOnlyList<string> ExcludedNames => _excluded is null ? Array.Empty<string>() : Array.AsReadOnly(_excluded);

    /// <summary>
    /// The exclusion's <c>text[]</c> parameter for a statement carrying <see cref="ExcludeClause(string, int)"/>: SQL NULL when nothing is
    /// excluded. A new parameter on every call.
    /// </summary>
    public NpgsqlParameter ExcludeParameter() =>
        new()
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text,
            Value = _excluded is null ? DBNull.Value : _excluded.Clone(),
        };

    /// <summary>
    /// The always-present exclusion predicate, bound at <paramref name="index"/> by <see cref="ExcludeParameter"/>. NULL-safe on the
    /// column: a row with no database name is not a dropped database. Independent of the selection, like <see cref="Clause"/>.
    /// </summary>
    public static string ExcludeClause(string column, int index) => ExcludeClause(column, "$" + index.ToString(System.Globalization.CultureInfo.InvariantCulture));

    /// <summary>
    /// <see cref="ExcludeClause(string, int)"/> with the parameter written as <paramref name="parameter"/> (a <c>$n</c> token or a
    /// placeholder a shared statement binds later, such as <c>QueryStoreRegressionBaseline.ExcludeToken</c>). The one definition of
    /// the predicate (#6654).
    /// </summary>
    public static string ExcludeClause(string column, string parameter) =>
        $" AND ({parameter}::text[] IS NULL OR {column} IS NULL OR {column} <> ALL({parameter}))";

    /// <summary>#13437: this filter without <paramref name="excluded"/>, or null when it names only databases of that list. No excluded name leaves it as it is.</summary>
    public DatabaseFilter? Without(IReadOnlyCollection<string> excluded)
    {
        if (excluded.Count == 0)
        {
            return this;
        }

        if (_names is null)
        {
            return Excluding(excluded.Concat(ExcludedNames));
        }

        var kept = _names.Where(name => !excluded.Contains(name)).ToArray();
        return kept.Length == 0 ? null : new DatabaseFilter(kept);
    }

    /// <summary>#13437: a composed statement with its <see cref="Clause"/> predicates at <paramref name="index"/> turned into the exclusion, for a filter
    /// that has one. <see cref="ExcludeParameter"/> then takes the place of <see cref="Parameter"/>. Any other filter leaves the text as it is.</summary>
    public string Apply(string sql, int index)
    {
        if (_excluded is null)
        {
            return sql;
        }

        var parameter = "\\$" + index.ToString(System.Globalization.CultureInfo.InvariantCulture);
        var applied = Regex.Replace(sql, $@"\({parameter}::text\[\] IS NULL OR ([\w.]+) = ANY\({parameter}\)\)", $"($1 IS NULL OR $1 <> ALL($${index}))");
        return applied != sql ? applied : throw new InvalidOperationException("The statement has no database predicate to turn into an exclusion.");
    }

    /// <summary>True when no database is named, so the read covers every database.</summary>
    public bool IsAll => _names is null;

    /// <summary>The kept names, in the order they were given; empty for <see cref="All"/>.</summary>
    public IReadOnlyList<string> Names => _names is null ? Array.Empty<string>() : Array.AsReadOnly(_names);

    /// <summary>
    /// The <c>text[]</c> parameter a statement carrying <see cref="Clause"/> binds: NULL for <see cref="All"/>, the names otherwise.
    /// New on every call, because a parameter belongs to one command.
    /// </summary>
    public NpgsqlParameter Parameter() =>
        new()
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text,
            Value = _names is null ? DBNull.Value : _names.Clone(),
        };

    /// <summary>
    /// The always-present predicate for a WHERE clause. <paramref name="column"/> is the database-name column and
    /// <paramref name="index"/> the index <see cref="Parameter"/> is bound at. It does not depend on the selection.
    /// </summary>
    public string Clause(string column, int index) =>
        $" AND (${index}::text[] IS NULL OR {column} = ANY(${index}))";

    /// <summary>
    /// How an envelope or a notice names the selection: null for <see cref="All"/>, the name itself for one
    /// database, and <see cref="ManyDatabasesDescription"/> for two or more.
    /// </summary>
    public string? Describe() =>
        _names switch
        {
            null => null,
            { Length: 1 } => _names[0],
            _ => ManyDatabasesDescription,
        };

    /// <summary>Two filters are equal when they name the same set of databases, whatever the order.</summary>
    public bool Equals(DatabaseFilter other)
    {
        if (!SameSet(_excluded, other._excluded))
        {
            return false;
        }

        if (_names is null || other._names is null)
        {
            return _names is null && other._names is null;
        }

        if (_names.Length != other._names.Length)
        {
            return false;
        }

        // The names are distinct, so the same length with every name present is the same set.
        foreach (var name in _names)
        {
            if (Array.IndexOf(other._names, name) < 0)
            {
                return false;
            }
        }

        return true;
    }

    private static bool SameSet(string[]? left, string[]? right)
    {
        if (left is null || right is null)
        {
            return left is null && right is null;
        }

        return left.Length == right.Length && left.All(name => Array.IndexOf(right, name) >= 0);
    }

    /// <summary>The hash of the set: it does not depend on the order, as <see cref="Equals(DatabaseFilter)"/> does not.</summary>
    public override int GetHashCode()
    {
        var hash = 0;
        if (_names is not null)
        {
            foreach (var name in _names)
            {
                hash += StringComparer.Ordinal.GetHashCode(name);
            }
        }

        if (_excluded is not null)
        {
            foreach (var name in _excluded)
            {
                hash += 31 * StringComparer.Ordinal.GetHashCode(name);
            }
        }

        return hash;
    }
}
