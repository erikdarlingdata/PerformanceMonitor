/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Gives rows their missing liveness rows a keyset slice at a time, for <see cref="QueryStoreTextSeen.AdoptSlice"/> and
/// <see cref="PayloadDimensionSeen.AdoptSlice"/>. A row lacks one only when written with the insert trigger off (restore, replica
/// mode), and a prune reading only the liveness table would keep it for good. Key columns compare as a row in primary key order.
/// </summary>
public sealed class LivenessAdoptSlice
{
    private readonly string _sourceTable;
    private readonly IReadOnlyList<string> _keyColumns;
    private readonly string _lastSeenColumn;

    /// <param name="sourceTable">The table whose rows need a liveness row, schema-qualified.</param>
    /// <param name="livenessTable">The liveness table, schema-qualified.</param>
    /// <param name="keyColumns">The primary key columns of both tables, in primary key order.</param>
    /// <param name="lastSeenColumn">The stamp column, of the same name in both tables.</param>
    public LivenessAdoptSlice(string sourceTable, string livenessTable, IReadOnlyList<string> keyColumns, string lastSeenColumn)
    {
        ArgumentException.ThrowIfNullOrEmpty(sourceTable);
        ArgumentException.ThrowIfNullOrEmpty(livenessTable);
        ArgumentNullException.ThrowIfNull(keyColumns);
        ArgumentException.ThrowIfNullOrEmpty(lastSeenColumn);
        if (keyColumns.Count == 0)
        {
            throw new ArgumentException("A liveness table has at least one key column.", nameof(keyColumns));
        }

        _sourceTable = sourceTable;
        LivenessTable = livenessTable;
        _keyColumns = keyColumns;
        _lastSeenColumn = lastSeenColumn;
    }

    /// <summary>The liveness table, schema-qualified.</summary>
    public string LivenessTable { get; }

    /// <summary>How many columns the key has, which is how many values a cursor and an upper key hold.</summary>
    public int KeyColumnCount => _keyColumns.Count;

    /// <summary>
    /// Finds where the next slice ends: one row with the last of the next <c>N</c> keys after the cursor and how many keys that was.
    /// No row when no key is left. Reads the source primary key only.
    ///
    /// <para>Binds: the cursor's key values when <paramref name="hasCursor"/>, then <c>N</c>.</para>
    /// </summary>
    public string UpperKeySql(bool hasCursor)
    {
        var limit = "$" + ((hasCursor ? KeyColumnCount : 0) + 1).ToString(CultureInfo.InvariantCulture);
        var after = hasCursor ? $"\n        WHERE {KeyRow("d")} > {BindRow(1)}" : string.Empty;
        return $@"
SELECT {KeyList("s")}, s.keys
FROM (
    SELECT {KeyList("k")}, count(*) OVER () AS keys
    FROM (
        SELECT {KeyList("d")}
        FROM {_sourceTable} AS d{after}
        ORDER BY {KeyList("d")}
        LIMIT {limit}
    ) AS k
) AS s
ORDER BY {string.Join(", ", _keyColumns.Select(column => "s." + column + " DESC"))}
LIMIT 1";
    }

    /// <summary>
    /// Adds a liveness row for each source row in the slice that has none. <c>EXCEPT</c>, not an anti join: PostgreSQL estimates a
    /// row comparison from its leading column alone, and the anti join then rereads the range per key. <c>ON CONFLICT DO NOTHING</c>
    /// keeps a concurrent trigger's row. <c>LATERAL ... OFFSET 0</c> keeps the source read a primary key probe per missing key.
    /// <para>Binds: <c>$1</c> retention cutoff (only so the bind matches), the cursor if <paramref name="hasCursor"/>, the upper
    /// key.</para>
    /// </summary>
    public string InsertSql(bool hasCursor)
    {
        var upper = BindRow((hasCursor ? KeyColumnCount : 0) + 2);
        string Range(string alias) =>
            (hasCursor ? $"{KeyRow(alias)} > {BindRow(2)} AND " : string.Empty) + $"{KeyRow(alias)} <= {upper}";

        return $@"
INSERT INTO {LivenessTable} ({string.Join(", ", _keyColumns)}, {_lastSeenColumn})
SELECT {KeyList("x")}, x.{_lastSeenColumn}
FROM (
    SELECT {KeyList("k")}
    FROM {_sourceTable} AS k
    WHERE $1::timestamp IS NOT NULL
    AND   {Range("k")}
    EXCEPT
    SELECT {KeyList("s")}
    FROM {LivenessTable} AS s
    WHERE {Range("s")}
) AS missing
CROSS JOIN LATERAL (
    SELECT {KeyList("t")}, t.{_lastSeenColumn}
    FROM {_sourceTable} AS t
    WHERE {KeyMatch("t", "missing")}
    OFFSET 0
) AS x
ORDER BY {KeyList("x")}
ON CONFLICT ({string.Join(", ", _keyColumns)}) DO NOTHING";
    }

    private string KeyList(string alias) => string.Join(", ", _keyColumns.Select(column => alias + "." + column));

    private string KeyRow(string alias) => "(" + KeyList(alias) + ")";

    private string KeyMatch(string left, string right) =>
        string.Join(" AND ", _keyColumns.Select(column => $"{left}.{column} = {right}.{column}"));

    private string BindRow(int firstOrdinal) =>
        "(" + string.Join(", ", Enumerable.Range(firstOrdinal, KeyColumnCount).Select(ordinal => "$" + ordinal.ToString(CultureInfo.InvariantCulture))) + ")";
}
