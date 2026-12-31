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
using System.Text.Json.Serialization;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The subject of a hypothetical-index experiment (#2612): one candidate index and one stored statement to re-plan with and without.
///
/// <para>On demand only, never scheduled, from a <c>pg_predicate_stats</c> row a human is looking at. Only poor selectivity is in
/// scope: an index will not fix a large row estimate error.</para>
///
/// <para>Runs only on the registered server the caller names, whose statistics made the column a candidate. To test a replica,
/// register it.</para>
///
/// <para>Property names are camelCase to match the viewer's serialization (parsed case-insensitively).</para>
/// </summary>
public sealed record HypotheticalIndexRequest(
    [property: JsonPropertyName("queryid")] string? QueryId,
    [property: JsonPropertyName("schemaName")] string? SchemaName,
    [property: JsonPropertyName("tableName")] string? TableName,
    [property: JsonPropertyName("columns")] IReadOnlyList<string>? Columns,
    [property: JsonPropertyName("databaseName")] string? DatabaseName)
{
    /// <summary>
    /// How many columns one candidate may carry. The column list is spliced into DDL text handed to <c>hypopg_create_index</c>,
    /// so an unbounded list is an unbounded statement.
    /// </summary>
    public const int MaxColumns = 8;

    /// <summary>
    /// <c>queryid</c> travels as a string in both directions: it is a signed 64-bit value and a JSON number would round it in a
    /// double-decoding parser, giving an id that resolves to no stored statement.
    /// </summary>
    public bool TryGetQueryId(out long queryId)
        => long.TryParse(QueryId, System.Globalization.NumberStyles.Integer,
            System.Globalization.CultureInfo.InvariantCulture, out queryId);

    /// <summary>
    /// True when the request names both a statement and a candidate. Neither has a sensible default: without the statement there is nothing
    /// to re-plan, and without the candidate it is only an EXPLAIN of somebody's query.
    /// </summary>
    public bool IsComplete =>
        TryGetQueryId(out _)
        && IsSafeIdentifier(SchemaName)
        && IsSafeIdentifier(TableName)
        && Columns is { Count: > 0 and <= MaxColumns }
        && Columns.All(IsSafeIdentifier);

    /// <summary>
    /// Identifier acceptance, deliberately narrow. These names are spliced into the DDL string <c>hypopg_create_index</c> parses, the one place
    /// caller-supplied text reaches SQL text, and the function takes a whole CREATE INDEX statement so they cannot be parameters.
    /// Only letters, digits and underscore are accepted. Any other character is refused, not escaped.
    /// </summary>
    public static bool IsSafeIdentifier(string? value)
        => !string.IsNullOrWhiteSpace(value)
           && value.Length <= 63
           && (char.IsLetter(value[0]) || value[0] == '_')
           && value.All(c => char.IsLetterOrDigit(c) || c == '_');

    private static readonly JsonSerializerOptions s_options = new()
    {
        PropertyNameCaseInsensitive = true,
        ReadCommentHandling = JsonCommentHandling.Skip,
        AllowTrailingCommas = true,
    };

    /// <summary>
    /// Parses <c>args_json</c>, returning false for null, blank, malformed, or incomplete input. Never throws: the dispatch turns a false
    /// into a command failure with a message.
    /// </summary>
    public static bool TryParse(string? argsJson, out HypotheticalIndexRequest request)
    {
        request = new HypotheticalIndexRequest(null, null, null, null, null);

        if (string.IsNullOrWhiteSpace(argsJson))
        {
            return false;
        }

        try
        {
            var parsed = JsonSerializer.Deserialize<HypotheticalIndexRequest>(argsJson, s_options);

            if (parsed is null || !parsed.IsComplete)
            {
                return false;
            }

            request = parsed;
            return true;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    /// <summary>
    /// The <c>CREATE INDEX</c> text handed to <c>hypopg_create_index</c>. Composed only from identifiers that passed <see cref="IsSafeIdentifier"/>,
    /// and checked again so a caller that skips <see cref="TryParse"/> cannot compose one.
    /// </summary>
    public string BuildCreateIndexStatement()
    {
        if (!IsComplete)
        {
            throw new InvalidOperationException("An incomplete hypothetical-index request cannot compose DDL.");
        }

        /* #13643: quoted, or PostgreSQL folds the stored names to lower case. */
        return $"CREATE INDEX ON {PgIdentifier.Quote(SchemaName)}.{PgIdentifier.Quote(TableName)} ({string.Join(", ", Columns!.Select(PgIdentifier.Quote))})";
    }
}
