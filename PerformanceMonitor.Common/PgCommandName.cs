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

namespace PerformanceMonitor.Common;

/// <summary>Names as they are printed into a PostgreSQL command that a person runs (#13475).</summary>
public static class PgCommandName
{
    /// <summary>
    /// The words <c>quote_ident</c> quotes: every keyword of PostgreSQL 11 to 18 that is not in the unreserved class. A word that only
    /// some versions reserve is quoted for all, because quotes around a lower case name change nothing.
    /// </summary>
    private static readonly HashSet<string> s_quotedWords = new((
        "all analyse analyze and any array as asc asymmetric authorization between bigint binary bit boolean both case cast char character check coalesce " +
        "collate collation column concurrently constraint create cross current_catalog current_date current_role current_schema current_time current_timestamp " +
        "current_user dec decimal default deferrable desc distinct do else end except exists extract false fetch float for foreign freeze from full grant " +
        "greatest group grouping having ilike in initially inner inout int integer intersect interval into is isnull join json json_array json_arrayagg " +
        "json_exists json_object json_objectagg json_query json_scalar json_serialize json_table json_value lateral leading least left like limit localtime " +
        "localtimestamp merge_action national natural nchar none normalize not notnull null nullif numeric offset on only or order out outer overlaps overlay " +
        "placing position precision primary real references returning right row select session_user setof similar smallint some substring symmetric " +
        "system_user table tablesample then time timestamp to trailing treat trim true union unique user using values varchar variadic verbose when where " +
        "window with xmlattributes xmlconcat xmlelement xmlexists xmlforest xmlnamespaces xmlparse xmlpi xmlroot xmlserialize xmltable").Split(' '),
        StringComparer.Ordinal);

    /// <summary>One name: a plain lower case name stays as it is, any other name and every reserved word is quoted.</summary>
    public static string Quote(string? name)
    {
        var n = name ?? string.Empty;
        var plain = n.Length > 0
            && (char.IsAsciiLetterLower(n[0]) || n[0] == '_')
            && n.All(c => char.IsAsciiLetterLower(c) || char.IsAsciiDigit(c) || c == '_')
            && !s_quotedWords.Contains(n);
        return plain ? n : "\"" + n.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";
    }

    /// <summary><c>schema.name</c> from its two parts, the name alone when the schema is not known.</summary>
    public static string Qualify(string? schema, string? name) =>
        string.IsNullOrEmpty(schema) ? Quote(name) : Quote(schema) + "." + Quote(name);
}
