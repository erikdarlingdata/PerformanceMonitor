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
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #12277 part B: the subject of <c>test_hypothetical_indexes</c>, the batch form of <see cref="HypotheticalIndexRequest"/>. One
/// request names a database and up to <see cref="MaxCandidates"/> candidates, each the <c>CREATE INDEX</c> text of an index
/// candidate (the <c>create_statement</c> of <c>get_pg_index_candidates</c>) and the queryids it serves.
///
/// <para>The candidate text is never sent to the server as it arrived. It is parsed here as exactly
/// <c>CREATE INDEX [CONCURRENTLY] ON schema.table (column, ...)</c> with plain or double-quoted identifiers, and the statement
/// hypopg is given is composed again from the unquoted names by <see cref="PgIdentifier.Quote"/>. Anything else (a method, an
/// expression, a WHERE clause, a second statement) is refused for that candidate, which is the same narrow door the single check
/// keeps for caller text.</para>
/// </summary>
public sealed record HypotheticalIndexBatchRequest(
    [property: JsonPropertyName("databaseName")] string? DatabaseName,
    [property: JsonPropertyName("candidates")] IReadOnlyList<HypotheticalIndexBatchCandidate>? Candidates)
{
    /// <summary>The most candidates one request may carry. Each candidate costs a hypothetical index and an EXPLAIN per statement it
    /// serves, all inside the one command's lease, so the count is bounded.</summary>
    public const int MaxCandidates = 10;

    /// <summary>The count the caller uses when it names no more: the top five candidates of a ranked list.</summary>
    public const int DefaultCandidates = 5;

    /// <summary>The most queryids one candidate may name. The candidate read lists the sampled statements it serves, ranked, and the
    /// check plans the first few.</summary>
    public const int MaxStatementsPerCandidate = 5;

    /// <summary>Why the request cannot run, or null when it can: no candidate, too many candidates, or a candidate with no queryid
    /// or too many. A candidate whose own text is unusable is not a reason to refuse the batch: it is reported for that candidate.</summary>
    public string? Refusal
    {
        get
        {
            if (Candidates is not { Count: > 0 })
            {
                return "test_hypothetical_indexes needs at least one candidate.";
            }

            if (Candidates.Count > MaxCandidates)
            {
                return $"test_hypothetical_indexes checks at most {MaxCandidates} candidates in one request ({Candidates.Count} were sent). "
                    + $"Send the top {DefaultCandidates} and check the next ones in another request.";
            }

            if (Candidates.Any(c => c is null))
            {
                return "test_hypothetical_indexes was sent an empty candidate.";
            }

            if (Candidates.Any(c => c.QueryIds is null || c.QueryIds.Count == 0 || c.QueryIds.Count > MaxStatementsPerCandidate))
            {
                return $"Each candidate needs between 1 and {MaxStatementsPerCandidate} queryids.";
            }

            return null;
        }
    }

    private static readonly JsonSerializerOptions s_options = new()
    {
        PropertyNameCaseInsensitive = true,
        ReadCommentHandling = JsonCommentHandling.Skip,
        AllowTrailingCommas = true,
    };

    /// <summary>Parses <c>args_json</c>. False for null, blank or malformed JSON, with the sentence that says why. A request over the
    /// candidate bound parses (so the worker can answer with the bound) but has a <see cref="Refusal"/>.</summary>
    public static bool TryParse(string? argsJson, out HypotheticalIndexBatchRequest request)
    {
        request = new HypotheticalIndexBatchRequest(null, null);
        if (string.IsNullOrWhiteSpace(argsJson))
        {
            return false;
        }

        try
        {
            var parsed = JsonSerializer.Deserialize<HypotheticalIndexBatchRequest>(argsJson, s_options);
            if (parsed is null)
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
    /// The hypothetical index statement for one candidate's text, or false with the reason. Accepts
    /// <c>CREATE INDEX [CONCURRENTLY] ON schema.table (column, ...)</c> where each name is a plain identifier or a double-quoted one
    /// (a doubled quote inside is one quote), one to <see cref="HypotheticalIndexRequest.MaxColumns"/> columns, no other clause.
    /// </summary>
    public static bool TryComposeStatement(string? createIndex, out string statement, out string? schema, out string? table, out string reason)
    {
        statement = string.Empty;
        schema = null;
        table = null;
        reason = "the candidate's CREATE INDEX text is empty";
        if (string.IsNullOrWhiteSpace(createIndex))
        {
            return false;
        }

        var position = 0;
        var text = createIndex.Trim().TrimEnd(';').TrimEnd();
        if (!TakeWords(text, ref position, "CREATE", "INDEX"))
        {
            reason = "the candidate text does not start with CREATE INDEX";
            return false;
        }

        var afterIndex = position;
        if (TakeWords(text, ref position, "CONCURRENTLY"))
        {
            afterIndex = position;
        }

        position = afterIndex;
        if (!TakeWords(text, ref position, "ON"))
        {
            reason = "only CREATE INDEX [CONCURRENTLY] ON schema.table (columns) is tested (a name, a method or a clause before ON is refused)";
            return false;
        }

        string? tableName = null;
        if (!TakeName(text, ref position, out var schemaName) || position >= text.Length || text[position] != '.'
            || !TakeName(text, ref position, out var parsedTable, skipDot: true))
        {
            reason = "the table must be named as schema.table";
            return false;
        }

        schema = schemaName;
        tableName = parsedTable;
        table = tableName;
        SkipSpace(text, ref position);
        if (position >= text.Length || text[position] != '(')
        {
            reason = "only a plain column list is tested (a method, expression or clause is refused)";
            return false;
        }

        position++;
        var columns = new List<string>();
        while (true)
        {
            SkipSpace(text, ref position);
            if (!TakeName(text, ref position, out var column))
            {
                reason = "only plain column names are tested (an expression, an operator class or an ordering is refused)";
                return false;
            }

            columns.Add(column);
            SkipSpace(text, ref position);
            if (position < text.Length && text[position] == ',')
            {
                position++;
                continue;
            }

            break;
        }

        if (position >= text.Length || text[position] != ')' || text[(position + 1)..].Trim().Length > 0)
        {
            reason = "only a plain column list is tested (a method, expression or clause is refused)";
            return false;
        }

        if (columns.Count > HypotheticalIndexRequest.MaxColumns)
        {
            reason = $"a candidate may carry at most {HypotheticalIndexRequest.MaxColumns} columns";
            return false;
        }

        if (!IsUsableName(schema!) || !IsUsableName(table!) || columns.Any(c => !IsUsableName(c)))
        {
            reason = "a name is empty, longer than 63 bytes or holds a control character";
            return false;
        }

        statement = $"CREATE INDEX ON {PgIdentifier.Quote(schema!)}.{PgIdentifier.Quote(table!)} ({string.Join(", ", columns.Select(PgIdentifier.Quote))})";
        reason = string.Empty;
        return true;
    }

    private static bool IsUsableName(string name)
        => name.Length > 0 && Encoding.UTF8.GetByteCount(name) <= 63 && !name.Any(char.IsControl);

    private static void SkipSpace(string text, ref int position)
    {
        while (position < text.Length && char.IsWhiteSpace(text[position]))
        {
            position++;
        }
    }

    private static bool TakeWords(string text, ref int position, params string[] words)
    {
        var at = position;
        foreach (var word in words)
        {
            SkipSpace(text, ref at);
            if (at + word.Length > text.Length
                || !text.AsSpan(at, word.Length).Equals(word, StringComparison.OrdinalIgnoreCase)
                || (at + word.Length < text.Length && !char.IsWhiteSpace(text[at + word.Length])))
            {
                return false;
            }

            at += word.Length;
        }

        position = at;
        return true;
    }

    private static bool TakeName(string text, ref int position, out string name, bool skipDot = false)
    {
        name = string.Empty;
        if (skipDot)
        {
            position++;
        }

        SkipSpace(text, ref position);
        if (position >= text.Length)
        {
            return false;
        }

        if (text[position] == '"')
        {
            var builder = new StringBuilder();
            var at = position + 1;
            while (at < text.Length)
            {
                if (text[at] == '"')
                {
                    if (at + 1 < text.Length && text[at + 1] == '"')
                    {
                        builder.Append('"');
                        at += 2;
                        continue;
                    }

                    name = builder.ToString();
                    position = at + 1;
                    return name.Length > 0;
                }

                builder.Append(text[at++]);
            }

            return false;
        }

        var start = position;
        if (!(char.IsLetter(text[position]) || text[position] == '_'))
        {
            return false;
        }

        while (position < text.Length && (char.IsLetterOrDigit(text[position]) || text[position] == '_'))
        {
            position++;
        }

        /* An unquoted name folds to lower case in PostgreSQL, so it is quoted in the lower-case form. */
        name = text[start..position].ToLowerInvariant();
        return true;
    }
}

/// <summary>One candidate of a <see cref="HypotheticalIndexBatchRequest"/>: the <c>CREATE INDEX</c> text and the queryids it serves.
/// The queryid travels as a STRING, like every queryid on this surface.</summary>
public sealed record HypotheticalIndexBatchCandidate(
    [property: JsonPropertyName("createStatement")] string? CreateStatement,
    [property: JsonPropertyName("queryIds")] IReadOnlyList<string>? QueryIds);
