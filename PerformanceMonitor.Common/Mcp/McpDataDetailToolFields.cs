/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Text.RegularExpressions;

namespace PerformanceMonitor.Common;

/// <summary>Which part of a tool field's value is collected text.</summary>
internal enum McpToolFieldPart
{
    /// <summary>The whole value.</summary>
    Whole = 0,

    /// <summary>The whole value, when it is an IP address.</summary>
    WhenAddress,

    /// <summary>The role after <c>owner=</c> in a prepared transaction's detail.</summary>
    Owner,

    /// <summary>The whole value, a PostgreSQL log text that can quote a row's values without quotation marks.</summary>
    RowValues,
}

/// <summary>One tool's field. With a <paramref name="Selector"/>, the rule holds only where the nearest enclosing object with
/// that key gives it <paramref name="SelectorValue"/>.</summary>
internal sealed record McpToolField(
    string Key, McpDataDetailClass Class, McpToolFieldPart Part = McpToolFieldPart.Whole, string? Selector = null, string? SelectorValue = null);

/// <summary>
/// The tool-scoped part of the <c>mcp.dataDetail</c> field table (#13141): fields whose name is harmless in other tools, so
/// <see cref="McpDataDetailKeys"/> cannot list them. A name that means the same in every tool goes in that table.
/// </summary>
internal static class McpDataDetailToolFields
{
    private static readonly McpToolField[] s_matchedValue =
    {
        new("matched_value", McpDataDetailClass.Login, Selector: "matched_field", SelectorValue: "login"),
        new("matched_value", McpDataDetailClass.Host, Selector: "matched_field", SelectorValue: "host"),
        new("matched_value", McpDataDetailClass.Statement, Selector: "matched_field", SelectorValue: "text"),
    };

    private static readonly FrozenDictionary<string, McpToolField[]> s_byTool = new Dictionary<string, McpToolField[]>(StringComparer.Ordinal)
    {
        ["get_pg_log_events"] = new McpToolField[]
        {
            new("detail", McpDataDetailClass.Statement, McpToolFieldPart.RowValues),
            new("context", McpDataDetailClass.Statement),
            new("sample", McpDataDetailClass.Statement),
        },
        ["get_store_log"] = new McpToolField[] { new("sample_line", McpDataDetailClass.Statement, McpToolFieldPart.RowValues) },
        ["get_pg_connections"] = new McpToolField[]
        {
            new("name", McpDataDetailClass.Login, Selector: "group_by", SelectorValue: "user"),
            new("name", McpDataDetailClass.Host, Selector: "group_by", SelectorValue: "client"),
        },
        /* A standby with no application name is named by its client address. */
        ["get_pg_xmin_horizon"] = new McpToolField[]
        {
            new("detail", McpDataDetailClass.Login, McpToolFieldPart.Owner),
            new("last_detail", McpDataDetailClass.Login, McpToolFieldPart.Owner),
            new("holder", McpDataDetailClass.Host, McpToolFieldPart.WhenAddress),
            new("last_holder", McpDataDetailClass.Host, McpToolFieldPart.WhenAddress),
            new("winning_holder", McpDataDetailClass.Host, McpToolFieldPart.WhenAddress),
        },
        /* A hint change's sentence quotes the hint text, whose OPTIMIZE FOR holds literals. */
        ["get_change_watches"] = new McpToolField[]
        {
            new("what", McpDataDetailClass.Statement, Selector: "kind", SelectorValue: "query_store_hint"),
        },
        ["test_query_tag_rule"] = s_matchedValue,
        ["get_personal_tokens"] = new McpToolField[] { new("subject", McpDataDetailClass.Login) },
        ["mint_personal_token"] = new McpToolField[] { new("subject", McpDataDetailClass.Login), new("person", McpDataDetailClass.Login) },
    }.ToFrozenDictionary(StringComparer.Ordinal);

    /// <summary>What <c>get_pg_connections</c> names a group that has no login or address.</summary>
    private static readonly FrozenSet<string> s_noName =
        new[] { "(others)", "(none)", "(hidden)", "(local socket)" }.ToFrozenSet(StringComparer.Ordinal);

    private static readonly Regex s_owner = new(
        @"(?<= owner=)(?!\(none\) database=).+(?= database=)", RegexOptions.Singleline | RegexOptions.CultureInvariant);

    /* The tool can cut the text inside a value, so what follows the lead is kept only from PostgreSQL's own closing words. */
    private static readonly Regex s_keyValues = new(
        @"(?<lead>\bKey \(.*?\)=\()(?:.*(?=\) (?:already exists|is not present|is still referenced|conflicts with|is duplicated))|.*)",
        RegexOptions.Singleline | RegexOptions.CultureInvariant);

    private static readonly Regex s_failingRow = new(
        @"(?<lead>\b(?:Failing row contains|failing row contains \(.*?\) =) \().*", RegexOptions.Singleline | RegexOptions.CultureInvariant);

    /// <summary>The fields of <paramref name="tool"/>, or null when it has none.</summary>
    internal static McpToolField[]? For(string? tool) => tool is not null && s_byTool.TryGetValue(tool, out var fields) ? fields : null;

    /// <summary><paramref name="value"/> with the part <paramref name="field"/> names masked by <paramref name="masked"/>.</summary>
    internal static string Apply(McpToolField field, string value, Func<McpDataDetailClass, string, string> masked) => field.Part switch
    {
        McpToolFieldPart.WhenAddress => IsAddress(value) ? masked(field.Class, value) : value,
        McpToolFieldPart.Owner => s_owner.Replace(value, m => masked(field.Class, m.Value)),
        McpToolFieldPart.RowValues => masked(field.Class, s_failingRow.Replace(s_keyValues.Replace(value, "${lead}?"), "${lead}?)")),
        _ => s_noName.Contains(value) ? value : masked(field.Class, value),
    };

    /// <summary>True for an address as <c>inet::text</c> writes it. A bare number is a process id.</summary>
    private static bool IsAddress(string value) =>
        (value.Contains('.', StringComparison.Ordinal) || value.Contains(':', StringComparison.Ordinal))
        && IPAddress.TryParse(value.Split('/')[0], out _);
}
