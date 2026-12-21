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
/// The two statements that give a table's rows their missing liveness rows one keyset slice at a time, for the Query Store text's seen table
/// (<see cref="QueryStoreTextSeen.AdoptSlice"/>) and the payload dimensions' stamp tables (<see cref="PayloadDimensionSeen.AdoptSlice"/>).
/// A source row lacks a liveness row only when it was written with the insert trigger off (a restore that disables triggers, replica mode),
/// and a prune that reads the liveness table alone would keep it for good.
///
/// <para>Slices bound the work: comparing both primary keys whole reads both indexes end to end. <see cref="UpperKeySql"/> finds the Nth key
/// from the source primary key alone, and <see cref="InsertSql"/> compares the two ranges with <c>EXCEPT</c>. A liveness key with no source row
/// (possible in a dimension's stamp table until the dimension GC, <see cref="PayloadDimensionSeenForeignKeyDrop"/>) changes neither statement.</para>
///
/// <para>The key columns compare as a row in primary key order. The caller carries one slice's upper key as the next cursor.</para>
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
    /// Writes the liveness row, stamped with the source row's own stamp, of every source row in the slice that has none.
    /// <c>EXCEPT</c> and not an anti join on purpose: PostgreSQL estimates a multi-column row comparison from its leading column alone
    /// (about one row), and an anti join planned from that rereads the liveness range per source key. A set operation reads each range once.
    /// <c>LATERAL ... OFFSET 0</c> keeps the source read a primary key probe per missing key. <c>ON CONFLICT DO NOTHING</c> keeps a row a
    /// concurrent insert's trigger wrote first.
    ///
    /// <para>Binds: <c>$1</c> the retention pass's cutoff (named only so the bind matches), then the cursor's key values when
    /// <paramref name="hasCursor"/>, then the upper key's values.</para>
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
