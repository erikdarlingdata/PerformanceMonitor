/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>The database and object a <c>Proc [Database Id = N Object Id = M]</c> placeholder names.</summary>
public readonly record struct ProcPlaceholderId(int DatabaseId, int ObjectId);

/// <summary>
/// Resolves SQL Server's <c>Proc [Database Id = N Object Id = M]</c> placeholder to <c>database.schema.object</c> (#3307).
/// <para>It appears in <c>&lt;inputbuf&gt;</c> for an RPC procedure call. Parsed client-side here
/// (<c>DeadlocksCollector.ExtractVictimFields</c>, <c>BlockedProcessReportCollector.ParseReportXml</c>), and only the
/// id-to-name lookup goes to the target, batched per cycle.</para>
/// <para>Ported from <c>sp_HumanEventsBlockViewer</c> and <c>sp_BlitzLock</c> with departures: the name is three-part
/// (the rest of the alert is, per <c>AlertIncidentRenderTests</c>), and <see cref="Resolve"/> keeps the raw
/// placeholder unless schema and name both came back, where server-side concatenation would blank the field. Their
/// <c>LIKE</c> needs <c>ESCAPE</c> for <c>[</c>, while the ordinal comparison here keeps the bracket as a literal
/// (pinned by <c>ProcPlaceholderResolutionTests</c>).</para>
/// </summary>
public static class ProcPlaceholder
{
    /// <summary>
    /// The placeholder's literal opening, matched ordinally. Exactly the references' <c>LIKE</c> pattern
    /// with the <c>ESCAPE</c> removed, because nothing here treats <c>[</c> as a metacharacter.
    /// </summary>
    private const string Prefix = "Proc [Database Id = ";

    /// <summary>What separates the two ids. The references' <c>CHARINDEX(N'Object Id = ', …) + 12</c>.</summary>
    private const string ObjectIdMarker = " Object Id = ";

    /// <summary>
    /// Distinct pairs one cycle will ask the target to resolve. Beyond this the rest keep their object ids, the same as a failed
    /// lookup, and one pathological sweep cannot build an unbounded <c>VALUES</c> list. blocked_process_report can produce
    /// hundreds of events in a cycle, but the DISTINCT procedures behind them are normally a handful.
    /// </summary>
    public const int MaxLookupsPerCycle = 500;

    /// <summary>
    /// One batched lookup for every pair in a cycle. The text is one literal so the convention guard sees it whole.
    /// <para>Ids are literals: they are already <c>int</c> (<see cref="TryParse"/>), and parameters would cap the batch.
    /// <c>OPTION(RECOMPILE)</c> avoids a cached plan per pair count.</para>
    /// <para><c>OBJECT_SCHEMA_NAME</c> and <c>OBJECT_NAME</c> return NULL, not errors, without access or object.</para>
    /// </summary>
    private const string ResolutionQueryText = @"
SELECT
    database_id = ids.database_id,
    object_id = ids.object_id,
    database_name = DB_NAME(ids.database_id),
    schema_name = OBJECT_SCHEMA_NAME(ids.object_id, ids.database_id),
    object_name = OBJECT_NAME(ids.object_id, ids.database_id)
FROM
(
    VALUES
        /*PROC_ID_PAIRS*/
) AS ids
(
    database_id,
    object_id
)
OPTION(RECOMPILE);";

    /// <summary>
    /// True when <paramref name="text"/> is the unresolved placeholder, yielding its ids.
    /// <para>The leading-noise skip is load-bearing and fails silently: SQL Server puts a line feed before
    /// <c>&lt;inputbuf&gt;</c> text, and a U+FEFF can lead it that <c>string.Trim()</c> does not remove.</para>
    /// <para>The object id may be negative (system objects), the database id never. Anything after the closing bracket
    /// returns false.</para>
    /// </summary>
    public static bool TryParse(string? text, out ProcPlaceholderId id)
    {
        id = default;

        if (string.IsNullOrEmpty(text))
        {
            return false;
        }

        var rest = text.AsSpan();
        var lead = 0;
        while (lead < rest.Length && IsIgnorablePadding(rest[lead]))
        {
            lead++;
        }

        rest = rest[lead..];

        if (!rest.StartsWith(Prefix, StringComparison.Ordinal))
        {
            return false;
        }

        rest = rest[Prefix.Length..];

        if (!TakeInteger(ref rest, allowSign: false, out var databaseId))
        {
            return false;
        }

        if (!rest.StartsWith(ObjectIdMarker, StringComparison.Ordinal))
        {
            return false;
        }

        rest = rest[ObjectIdMarker.Length..];

        if (!TakeInteger(ref rest, allowSign: true, out var objectId))
        {
            return false;
        }

        /* The closing bracket AND nothing but padding after it, which is what the doc comment's "full
           shape" claim needs to be true. Without this the parse returns true for any text that merely
           OPENS with the placeholder — and Resolve replaces the WHOLE input, so whatever followed would
           be silently discarded rather than declined. SQL Server writes the placeholder as the entire
           inputbuf value (space-padded: "]   "), so requiring it costs no coverage. A value truncated
           before the bracket is still accepted: the ids are the thing being read, and declining would
           throw away the only answer available. */
        if (!rest.IsEmpty)
        {
            if (rest[0] != ']')
            {
                return false;
            }

            rest = rest[1..];

            for (var i = 0; i < rest.Length; i++)
            {
                if (!IsIgnorablePadding(rest[i]))
                {
                    return false;
                }
            }
        }

        id = new ProcPlaceholderId(databaseId, objectId);
        return true;
    }

    /// <summary>
    /// Records the pair <paramref name="text"/> names, if it is a placeholder at all, for the cycle's one
    /// batched lookup. Distinct, capped, and order-preserving so the query text is deterministic.
    /// </summary>
    public static void Register(string? text, IList<ProcPlaceholderId> ids)
    {
        ArgumentNullException.ThrowIfNull(ids);

        if (!TryParse(text, out var id) || ids.Contains(id) || ids.Count >= MaxLookupsPerCycle)
        {
            return;
        }

        ids.Add(id);
    }

    /// <summary>
    /// The cycle's lookup, or null when nothing needs resolving — which is the common case, so a server
    /// whose deadlocks never sit inside a procedure pays no extra round trip at all.
    /// </summary>
    public static CollectorQuery? BuildResolutionQuery(IReadOnlyList<ProcPlaceholderId> ids)
    {
        ArgumentNullException.ThrowIfNull(ids);

        if (ids.Count == 0)
        {
            return null;
        }

        /* One line, separator spelled out rather than Environment.NewLine: the query text a definition
           builds has to be identical on the Linux build and the Windows test job, and a platform newline
           spliced into it is exactly the kind of difference a text pin cannot see but a diff of two runs
           can. */
        var pairs = new StringBuilder();
        for (var i = 0; i < ids.Count; i++)
        {
            if (i > 0)
            {
                pairs.Append(", ");
            }

            pairs.Append(CultureInfo.InvariantCulture, $"({ids[i].DatabaseId}, {ids[i].ObjectId})");
        }

        return new CollectorQuery(
            ResolutionQueryText.Replace("/*PROC_ID_PAIRS*/", pairs.ToString(), StringComparison.Ordinal));
    }

    /// <summary>
    /// Reads the lookup's result set into a pair-to-<c>database.schema.object</c> map, positionally: the reader contract on
    /// this seam is by ordinal, and the collectors' test fake throws from <c>GetName</c> deliberately.
    /// <para>A pair missing ANY of the three parts is ABSENT from the map, so <see cref="Resolve"/> never sees a partial name.
    /// All three fail together in practice (they need the same access), so the rule costs no coverage.</para>
    /// </summary>
    public static async ValueTask<Dictionary<ProcPlaceholderId, string>> ReadResolutionsAsync(
        DbDataReader reader,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(reader);

        var resolved = new Dictionary<ProcPlaceholderId, string>();

        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.IsDBNull(0) || reader.IsDBNull(1)
                || reader.IsDBNull(2) || reader.IsDBNull(3) || reader.IsDBNull(4))
            {
                continue;
            }

            var databaseName = reader.GetString(2);
            var schemaName = reader.GetString(3);
            var objectName = reader.GetString(4);

            if (databaseName.Length == 0 || schemaName.Length == 0 || objectName.Length == 0)
            {
                continue;
            }

            resolved[new ProcPlaceholderId(reader.GetInt32(0), reader.GetInt32(1))] =
                databaseName + "." + schemaName + "." + objectName;
        }

        return resolved;
    }

    /// <summary>
    /// The resolved <c>database.schema.object</c> when <paramref name="text"/> is a placeholder the lookup answered for, and
    /// <paramref name="text"/> UNCHANGED otherwise, not blank and never "unknown". Three-part to match the other object names in
    /// the same alert (see the class remarks).
    /// </summary>
    public static string? Resolve(string? text, IReadOnlyDictionary<ProcPlaceholderId, string> resolved)
    {
        ArgumentNullException.ThrowIfNull(resolved);

        return TryParse(text, out var id) && resolved.TryGetValue(id, out var name)
            ? name
            : text;
    }

    /// <summary>
    /// What may surround the placeholder: the references' line feed, other whitespace, and a real byte-order mark, which
    /// trimming leaves behind. Used on both ends, since SQL Server leads the value with a newline and pads it with spaces.
    /// </summary>
    private static bool IsIgnorablePadding(char c) => c == '\uFEFF' || char.IsWhiteSpace(c);

    /// <summary>Consumes the digits (and optional sign) at the head of <paramref name="rest"/>.</summary>
    private static bool TakeInteger(ref ReadOnlySpan<char> rest, bool allowSign, out int value)
    {
        value = 0;

        var length = 0;
        if (allowSign && rest.Length > 0 && rest[0] == '-')
        {
            length++;
        }

        var digits = 0;
        while (length < rest.Length && char.IsAsciiDigit(rest[length]))
        {
            length++;
            digits++;
        }

        if (digits == 0 || !int.TryParse(rest[..length], NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out value))
        {
            return false;
        }

        rest = rest[length..];
        return true;
    }
}
