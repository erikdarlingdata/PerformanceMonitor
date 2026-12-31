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
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #13236: the rows a web Compare grid asks a second time for: pairs of database and query hash, or of database and procedure name. The
/// filter sits where the statement reads the rows it ranks, on every source, so a pair keeps the figures a list without a cut gives it.
/// A null and an empty part are one key, as the replies write both.
/// </summary>
internal sealed class TopKeyFilter
{
    /// <summary>The query key of the web reads.</summary>
    internal const string QueryKey = "keys";

    /// <summary>The most pairs one request may name: the rows of one Compare list.</summary>
    internal const int MaxKeys = 100;

    /// <summary>Where a statement takes the filter: the text it follows in each arm.</summary>
    internal enum Anchor
    {
        /// <summary>The tag slot of the top-queries ranking arms.</summary>
        QueryRank,

        /// <summary>The tag slot of the top-procedures ranking arms.</summary>
        ProcedureRank,

        /// <summary>The database test of the Query Store arms, which read rows below the ranking step that holds the tag slot.</summary>
        QueryStoreRows,
    }

    private const string DatabasesSlot = "$KEYDATABASES$";
    private const string NamesSlot = "$KEYNAMES$";

    private readonly string[] _databases;
    private readonly string[] _names;

    private TopKeyFilter(IReadOnlyCollection<(string Database, string Name)> pairs)
    {
        _databases = pairs.Select(p => p.Database).ToArray();
        _names = pairs.Select(p => p.Name).ToArray();
    }

    /// <summary>
    /// Reads <c>?keys=</c>, a JSON list with one list per database: its name, then its query hashes or procedure names
    /// (<c>[["db1","0x01","0x02"],[null,"0x03"]]</c>). True with null when the key is absent. A key that names no pair is refused, never
    /// read as every row.
    /// </summary>
    internal static bool TryBind(IReadOnlyList<string?> sent, out TopKeyFilter? keys, out string? refusal)
    {
        keys = null;
        refusal = null;
        if (sent.Count == 0)
        {
            return true;
        }

        var pairs = sent.Count == 1 ? Parse(sent[0]) : null;
        if (pairs is null || pairs.Count == 0)
        {
            refusal = McpHelpers.Refusal(QueryKey,
                "Invalid keys value. Expected one JSON list with a list per database: the database name, then its query hashes or procedure names.");
            return false;
        }

        if (pairs.Count > MaxKeys)
        {
            refusal = McpHelpers.Refusal(QueryKey, $"keys names {pairs.Count} rows, which exceeds the maximum of {MaxKeys}. Name fewer.");
            return false;
        }

        keys = new TopKeyFilter(pairs);
        return true;
    }

    private static HashSet<(string Database, string Name)>? Parse(string? text)
    {
        if (string.IsNullOrWhiteSpace(text))
        {
            return null;
        }

        string?[]?[]? groups;
        try
        {
            groups = JsonSerializer.Deserialize<string?[]?[]>(text);
        }
        catch (JsonException)
        {
            return null;
        }

        var pairs = new HashSet<(string, string)>();
        foreach (var group in groups ?? [])
        {
            /* PostgreSQL takes no text with 0x00 in it. */
            if (group is null || group.Length < 2 || group.Any(part => part?.Contains('\0') == true))
            {
                return null;
            }

            pairs.UnionWith(group.Skip(1).Select(name => (group[0] ?? "", name ?? "")));
        }

        return pairs;
    }

    /// <summary>
    /// <paramref name="sql"/> with the filter after every <paramref name="anchor"/>, or as it came when <paramref name="keys"/> is null. A tag
    /// slot is there only until <see cref="QueryTagReadJoin.Apply"/> fills it. <see cref="Bind"/> follows once the command has its other parameters.
    /// </summary>
    internal static string Mark(string sql, TopKeyFilter? keys, Anchor anchor)
    {
        if (keys is null)
        {
            return sql;
        }

        var after = anchor switch
        {
            Anchor.QueryRank => "/*TAG:hash:query_hash*/",
            Anchor.ProcedureRank => "/*TAG:object:database_name,schema_name,object_name*/",
            _ => "AND   ($5::text[] IS NULL OR database_name = ANY($5))",
        };
        return sql.Contains(after, StringComparison.Ordinal)
            ? sql.Replace(after, after + "\n            " + keys.Predicate(anchor == Anchor.ProcedureRank), StringComparison.Ordinal)
            : throw new InvalidOperationException("Keys were asked for but the statement has no place to filter them.");
    }

    /// <summary>The two plain tests let an index on the name find the rows. The pair test decides.</summary>
    private string Predicate(bool procedures)
    {
        var name = procedures ? DurationTrendRouting.ProcedureFullNameSql : "query_hash";
        var exactName = procedures ? "COALESCE(NULLIF(schema_name, '') || '.', '') || COALESCE(object_name, '')" : "COALESCE(query_hash, '')";
        var nameIsNull = _names.Any(n => n.Length == 0 || (procedures && n.EndsWith('.'))) ? $" OR ({name}) IS NULL" : "";
        var databaseIsNull = _databases.Contains("") ? " OR database_name IS NULL" : "";
        return $"""
            AND   (({name}) = ANY({NamesSlot}::text[]){nameIsNull})
                        AND   (database_name = ANY({DatabasesSlot}::text[]){databaseIsNull})
                        AND   (COALESCE(database_name, ''), {exactName}) IN (SELECT k.d, k.n FROM unnest({DatabasesSlot}::text[], {NamesSlot}::text[]) AS k(d, n))
            """;
    }

    /// <summary>Binds the pairs after the parameters <paramref name="command"/> has, and names them in its text.</summary>
    internal void Bind(NpgsqlCommand command)
    {
        var databases = command.Parameters.Count + 1;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = _databases });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = _names });
        command.CommandText = command.CommandText
            .Replace(DatabasesSlot, $"${databases}", StringComparison.Ordinal)
            .Replace(NamesSlot, $"${databases + 1}", StringComparison.Ordinal);
    }
}
