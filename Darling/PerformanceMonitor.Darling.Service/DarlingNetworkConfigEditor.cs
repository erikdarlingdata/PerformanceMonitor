/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.Json;
using PerformanceMonitor.Darling.Service.Hosting;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Comment-preserving text surgery on darling.json for the <c>--configure-network</c> wizard (#1561). Pure: no I/O or DPAPI.
/// Splices the <c>postgres.network</c>, <c>mcp.network</c> and <c>web.network</c> blocks instead of re-serializing, which drops every comment.
/// <see cref="Classify"/> labels code, string and comment characters so the commented-out template blocks in the sample are never matched.
/// The wizard re-parses (<see cref="DarlingConfig.Parse"/>) and re-runs the resolvers before it writes.
/// </summary>
internal static class DarlingNetworkConfigEditor
{
    /// <summary>Indents of the spliced-in <c>network</c> block, matching the sample's two-space style. Cosmetic.</summary>
    private const string ChildIndent = "    ";
    private const string FieldIndent = "      ";

    /// <summary>How <see cref="Classify"/> labels each character of the JSON text.</summary>
    internal enum RegionKind
    {
        /// <summary>Structural JSON (braces, commas, colons, whitespace, primitive tokens).</summary>
        Code,

        /// <summary>Inside a <c>"..."</c> string token, including its opening/closing quotes and escapes.</summary>
        StringLiteral,

        /// <summary>Inside a <c>// ...</c> line comment (the two slashes through the char before the newline).</summary>
        LineComment,

        /// <summary>Inside a <c>/* ... */</c> block comment, including the opening and closing delimiters.</summary>
        BlockComment,
    }

    /// <summary>
    /// Labels every character of <paramref name="json"/> as code, string, line-comment or block-comment, so braces and keys
    /// inside strings or comments are ignored. String escapes are honored. Pure.
    /// </summary>
    internal static RegionKind[] Classify(string json)
    {
        if (json is null)
        {
            throw new ArgumentNullException(nameof(json));
        }

        var regions = new RegionKind[json.Length];
        var state = RegionKind.Code;
        var i = 0;
        while (i < json.Length)
        {
            var c = json[i];
            switch (state)
            {
                case RegionKind.Code:
                    if (c == '"')
                    {
                        regions[i] = RegionKind.StringLiteral;
                        state = RegionKind.StringLiteral;
                        i++;
                    }
                    else if (c == '/' && i + 1 < json.Length && json[i + 1] == '/')
                    {
                        regions[i] = RegionKind.LineComment;
                        regions[i + 1] = RegionKind.LineComment;
                        state = RegionKind.LineComment;
                        i += 2;
                    }
                    else if (c == '/' && i + 1 < json.Length && json[i + 1] == '*')
                    {
                        regions[i] = RegionKind.BlockComment;
                        regions[i + 1] = RegionKind.BlockComment;
                        state = RegionKind.BlockComment;
                        i += 2;
                    }
                    else
                    {
                        regions[i] = RegionKind.Code;
                        i++;
                    }

                    break;

                case RegionKind.StringLiteral:
                    regions[i] = RegionKind.StringLiteral;
                    if (c == '\\' && i + 1 < json.Length)
                    {
                        /* An escaped char (\" or \\ etc.) — consume it as part of the string so a \" never
                           reads as the closing quote. */
                        regions[i + 1] = RegionKind.StringLiteral;
                        i += 2;
                    }
                    else if (c == '"')
                    {
                        state = RegionKind.Code;
                        i++;
                    }
                    else
                    {
                        i++;
                    }

                    break;

                case RegionKind.LineComment:
                    if (c == '\n')
                    {
                        /* The newline TERMINATES the line comment; label it Code so line-start scans and
                           "last code char" scans see a clean structural boundary. */
                        regions[i] = RegionKind.Code;
                        state = RegionKind.Code;
                    }
                    else
                    {
                        regions[i] = RegionKind.LineComment;
                    }

                    i++;
                    break;

                case RegionKind.BlockComment:
                    regions[i] = RegionKind.BlockComment;
                    if (c == '*' && i + 1 < json.Length && json[i + 1] == '/')
                    {
                        regions[i + 1] = RegionKind.BlockComment;
                        state = RegionKind.Code;
                        i += 2;
                    }
                    else
                    {
                        i++;
                    }

                    break;
            }
        }

        return regions;
    }

    /// <summary>Index of the first code <c>{</c> (the root object open), or -1 if there is none.</summary>
    internal static int FindRootObjectOpen(string json, RegionKind[] regions)
    {
        for (var i = 0; i < json.Length; i++)
        {
            if (regions[i] == RegionKind.Code && json[i] == '{')
            {
                return i;
            }
        }

        return -1;
    }

    /// <summary>
    /// Index of the code brace or bracket that closes the one at <paramref name="openIndex"/>, or -1 if unbalanced.
    /// Counts only code-region characters. Pure.
    /// </summary>
    internal static int FindMatchingClose(string json, RegionKind[] regions, int openIndex)
    {
        var depth = 0;
        for (var i = openIndex; i < json.Length; i++)
        {
            if (regions[i] != RegionKind.Code)
            {
                continue;
            }

            var c = json[i];
            if (c == '{' || c == '[')
            {
                depth++;
            }
            else if (c == '}' || c == ']')
            {
                depth--;
                if (depth == 0)
                {
                    return i;
                }
            }
        }

        return -1;
    }

    /// <summary>The span of a direct-child key inside an object.</summary>
    /// <param name="KeyStart">Index of the opening quote of the key's name.</param>
    /// <param name="ValueStart">Index of the first character of the value (after the colon).</param>
    /// <param name="ValueEnd">Index one past the last character of the value.</param>
    internal readonly record struct ObjectMemberSpan(int KeyStart, int ValueStart, int ValueEnd);

    /// <summary>
    /// Finds a direct-child member named <paramref name="key"/> inside the object at
    /// <paramref name="objectOpen"/>/<paramref name="objectClose"/>. Returns the key start and value extent, or null when no LIVE
    /// key matches (a key in a comment or nested deeper does not). Pure.
    /// </summary>
    internal static ObjectMemberSpan? FindObjectValueSpan(
        string json, RegionKind[] regions, int objectOpen, int objectClose, string key)
    {
        var depth = 0;
        var i = objectOpen;
        while (i < objectClose)
        {
            if (regions[i] != RegionKind.Code)
            {
                /* A string/comment token — skip its whole span. For a string, that also skips any braces
                   or colons it contains so they cannot perturb the depth or be read as a key delimiter. */
                if (regions[i] == RegionKind.StringLiteral)
                {
                    var token = ReadStringToken(json, regions, i);
                    if (depth == 1 && string.Equals(token.Content, key, StringComparison.Ordinal)
                        && NextCodeChar(json, regions, token.End, objectClose) == ':')
                    {
                        var colon = NextCodeIndex(json, regions, token.End, objectClose);
                        var valueStart = NextValueIndex(json, regions, colon + 1, objectClose);
                        if (valueStart < 0)
                        {
                            return null;
                        }

                        var valueEnd = ValueEndFrom(json, regions, valueStart, objectClose);
                        return new ObjectMemberSpan(token.Start, valueStart, valueEnd);
                    }

                    i = token.End;
                    continue;
                }

                i++;
                continue;
            }

            var c = json[i];
            if (c == '{' || c == '[')
            {
                depth++;
            }
            else if (c == '}' || c == ']')
            {
                depth--;
            }

            i++;
        }

        return null;
    }

    /// <summary>
    /// Insert or replace <c>parentKey.network</c> with <paramref name="networkBlock"/> (text starting at <c>"network":</c>,
    /// no leading indent). A LIVE block is replaced in place, otherwise the block is appended as the parent's last member,
    /// and a missing parent is created at the root.
    ///
    /// <para>Replacing keeps members the wizard does not own (#4743), such as <c>web.network.tls</c> and
    /// <c>web.network.oidc</c>. Every old member not in <paramref name="ownedKeys"/> is copied verbatim with its same-line
    /// comment. Names compare case-insensitively like the config parser. The insert path ignores
    /// <paramref name="ownedKeys"/>. Pure.</para>
    /// </summary>
    internal static string UpsertNetworkBlock(
        string json, string parentKey, string networkBlock, IReadOnlyCollection<string> ownedKeys) =>
        UpsertNetworkBlock(json, parentKey, networkBlock, ownedKeys, out _);

    /// <summary>
    /// <see cref="UpsertNetworkBlock(string, string, string, IReadOnlyCollection{string})"/> that also reports
    /// the names of the old members it kept, in document order. Pure.
    /// </summary>
    internal static string UpsertNetworkBlock(
        string json, string parentKey, string networkBlock, IReadOnlyCollection<string> ownedKeys,
        out IReadOnlyList<string> carriedKeys)
    {
        carriedKeys = [];
        var regions = Classify(json);
        var rootOpen = FindRootObjectOpen(json, regions);
        if (rootOpen < 0)
        {
            throw new InvalidOperationException("darling.json has no root JSON object.");
        }

        var rootClose = FindMatchingClose(json, regions, rootOpen);
        if (rootClose < 0)
        {
            throw new InvalidOperationException("darling.json root object is not brace-balanced.");
        }

        var parent = FindObjectValueSpan(json, regions, rootOpen, rootClose, parentKey);
        if (parent is null)
        {
            /* No parent section at all (e.g. a minimal darling.json with no "mcp"): create it at root,
               wrapping the block one level deeper so its four-space child indent stays correct. */
            var section =
                $"\"{parentKey}\": {{\n" +
                ChildIndent + networkBlock + "\n" +
                "  }";
            return InsertAsLastMember(json, regions, rootOpen, rootClose, section, "  ");
        }

        if (json[parent.Value.ValueStart] != '{')
        {
            throw new InvalidOperationException($"darling.json '{parentKey}' is not a JSON object.");
        }

        var parentOpen = parent.Value.ValueStart;
        var parentClose = parent.Value.ValueEnd - 1;
        var existing = FindObjectValueSpan(json, regions, parentOpen, parentClose, "network");
        if (existing is not null)
        {
            /* Replace the existing LIVE block in place. KeyStart already sits after the four-space indent,
               so the block goes in without a leading indent. #4743: members the wizard does not own ride
               along into the replacement rather than vanishing with the old block. */
            var replacement = CarryUnownedMembers(json, regions, existing.Value, networkBlock, ownedKeys, out carriedKeys);
            return json[..existing.Value.KeyStart] + replacement + json[existing.Value.ValueEnd..];
        }

        return InsertAsLastMember(json, regions, parentOpen, parentClose, networkBlock, ChildIndent);
    }

    /// <summary>
    /// Removes a LIVE <c>parentKey.network</c> block with one adjacent comma (trailing preferred, else leading).
    /// No-op when the parent or block is missing. Pure.
    /// </summary>
    internal static string RemoveNetworkBlock(string json, string parentKey)
    {
        var regions = Classify(json);
        var rootOpen = FindRootObjectOpen(json, regions);
        if (rootOpen < 0)
        {
            return json;
        }

        var rootClose = FindMatchingClose(json, regions, rootOpen);
        if (rootClose < 0)
        {
            return json;
        }

        var parent = FindObjectValueSpan(json, regions, rootOpen, rootClose, parentKey);
        if (parent is null || json[parent.Value.ValueStart] != '{')
        {
            return json;
        }

        var parentOpen = parent.Value.ValueStart;
        var parentClose = parent.Value.ValueEnd - 1;
        var existing = FindObjectValueSpan(json, regions, parentOpen, parentClose, "network");
        if (existing is null)
        {
            return json;
        }

        var removeStart = existing.Value.KeyStart;
        var removeEnd = existing.Value.ValueEnd;

        /* Take a trailing comma if there is one (the block was not last), else a leading comma (the block
           was last). Comments between the block and the comma are whitespace to the parser, so removing
           the comma keeps the sibling separation correct either way. */
        var afterIdx = NextCodeIndex(json, regions, removeEnd, parentClose);
        if (afterIdx >= 0 && json[afterIdx] == ',')
        {
            removeEnd = afterIdx + 1;
        }
        else
        {
            var beforeIdx = PreviousCodeIndex(json, regions, removeStart, parentOpen);
            if (beforeIdx >= 0 && json[beforeIdx] == ',')
            {
                removeStart = beforeIdx;
            }
        }

        /* Also swallow the run of trailing horizontal whitespace + the block's line break so a removed
           block does not leave a widening blank gap behind (cosmetic; the parse is fine either way). */
        var trimmedTail = removeEnd;
        while (trimmedTail < json.Length && (json[trimmedTail] == ' ' || json[trimmedTail] == '\t' || json[trimmedTail] == '\r'))
        {
            trimmedTail++;
        }

        if (trimmedTail < json.Length && json[trimmedTail] == '\n')
        {
            removeEnd = trimmedTail + 1;
        }

        return json[..removeStart] + json[removeEnd..];
    }

    /// <summary>
    /// The keys <see cref="BuildStoreNetworkBlock"/> writes (#4743). Other members of an old block are the operator's
    /// and are kept. A test pins that every key the builder writes is listed.
    /// </summary>
    internal static readonly IReadOnlyList<string> StoreNetworkOwnedKeys = ["listen", "allowFrom", "role"];

    /// <summary>The keys of an <c>mcp.network</c> or <c>web.network</c> block that serve the endpoint beyond loopback
    /// (<see cref="RemoveEndpointExposure"/>). The token keys are not among them: a token gates the loopback listener too.</summary>
    internal static readonly IReadOnlyList<string> EndpointExposureKeys = ["listen", "allowFrom", "tls", "hostName", "trustedProxies", "oidc"];

    /// <summary>
    /// Removes the <see cref="EndpointExposureKeys"/> from a LIVE <c>parentKey.network</c> block and keeps every other
    /// member with its same-line comment. A block left with no member is removed whole (<see cref="RemoveNetworkBlock"/>).
    /// No-op without an exposure key or a live block. Pure.
    /// </summary>
    internal static string RemoveEndpointExposure(string json, string parentKey)
    {
        var regions = Classify(json);
        var rootOpen = FindRootObjectOpen(json, regions);
        var rootClose = rootOpen < 0 ? -1 : FindMatchingClose(json, regions, rootOpen);
        if (rootClose < 0)
        {
            return json;
        }

        var parent = FindObjectValueSpan(json, regions, rootOpen, rootClose, parentKey);
        if (parent is null || json[parent.Value.ValueStart] != '{')
        {
            return json;
        }

        var existing = FindObjectValueSpan(json, regions, parent.Value.ValueStart, parent.Value.ValueEnd - 1, "network");
        if (existing is null || json[existing.Value.ValueStart] != '{')
        {
            return existing is null ? json : RemoveNetworkBlock(json, parentKey);
        }

        var open = existing.Value.ValueStart;
        var close = existing.Value.ValueEnd - 1;
        var members = EnumerateObjectMembers(json, regions, open, close);
        var kept = new List<(string Core, string Comment)>();
        foreach (var member in members)
        {
            if (!IsOwned(EndpointExposureKeys, member.Name))
            {
                kept.Add((json[member.KeyStart..member.ValueEnd], SameLineComment(json, regions, member.ValueEnd, close)));
            }
        }

        if (kept.Count == members.Count)
        {
            return json;
        }

        if (kept.Count == 0)
        {
            return RemoveNetworkBlock(json, parentKey);
        }

        var lines = new List<string>(kept.Count);
        for (var i = 0; i < kept.Count; i++)
        {
            lines.Add(kept[i].Core + (i < kept.Count - 1 ? "," : "") + kept[i].Comment);
        }

        var block = "{\n" + FieldIndent + string.Join("\n" + FieldIndent, lines) + "\n" + ChildIndent + "}";
        return json[..open] + block + json[existing.Value.ValueEnd..];
    }

    /// <summary>
    /// The active <c>postgres.network</c> block the wizard writes. Values are JSON-encoded. Pure.
    /// </summary>
    internal static string BuildStoreNetworkBlock(string listen, string allowFrom, string role) =>
        "\"network\": {\n" +
        FieldIndent + $"\"listen\": {JsonString(listen)},  // bind IP; 0.0.0.0 = all interfaces (connect by a cert SAN name).\n" +
        FieldIndent + $"\"allowFrom\": {JsonString(allowFrom)},  // pg_hba + firewall CIDR (address family must match listen).\n" +
        FieldIndent + $"\"role\": {JsonString(role)}  // remote pg_hba role(s): viewer (read-only, default), admin (remote writes), sources (alert source logins), or several (\"admin,viewer\").\n" +
        ChildIndent + "}";

    /// <summary>
    /// #5288: the text written as <c>mcp.network.allowFrom</c> / <c>web.network.allowFrom</c>. One entry comes back as typed.
    /// A list (two or more entries, or a comma list that de-duplicates to one) comes back as
    /// <c>CidrAllowList.ToString()</c>: masked, de-duplicated, joined by <c>,</c> with no spaces.
    ///
    /// <para>Always ONE JSON string, never an array. The settings converter still reads an array, but a service older
    /// than #5288 cannot deserialize one and fails to start, collection included.</para>
    ///
    /// <para>Text <see cref="CidrAllowList.TryParse"/> refuses comes back as typed. Pure.</para>
    /// </summary>
    internal static string AllowFromText(string allowFrom)
        => CidrAllowList.TryParse(allowFrom, out var list)
           && (list.Count > 1 || allowFrom.Contains(',', StringComparison.Ordinal))
            ? list.ToString()
            : allowFrom;

    /// <summary>
    /// The keys <see cref="BuildMcpNetworkBlock"/> writes (#4743). Both token keys are owned so switching a plaintext
    /// <c>token</c> to an <c>encryptedToken</c> leaves no stale one. A test pins that every key the builder writes is listed.
    /// </summary>
    internal static readonly IReadOnlyList<string> McpNetworkOwnedKeys = ["listen", "allowFrom", "token", "encryptedToken"];

    /// <summary>
    /// The active <c>mcp.network</c> block the wizard writes. Exactly one of <paramref name="encryptedToken"/> /
    /// <paramref name="plaintextToken"/> is non-null. #5288: <paramref name="allowFrom"/> is written as ONE JSON string
    /// (<see cref="AllowFromText"/>). Pure.
    /// </summary>
    internal static string BuildMcpNetworkBlock(
        string listen, string allowFrom, string? encryptedToken, string? plaintextToken)
    {
        var tokenLine = encryptedToken is not null
            ? FieldIndent + $"\"encryptedToken\": {JsonString(encryptedToken)}  // DPAPI bearer token (from --encrypt-password); required to expose.\n"
            : FieldIndent + $"\"token\": {JsonString(plaintextToken)}  // plaintext bearer token (dev only; prefer encryptedToken).\n";

        return
            "\"network\": {\n" +
            FieldIndent + $"\"listen\": {JsonString(listen)},  // bind IP; 0.0.0.0 = all interfaces.\n" +
            FieldIndent + $"\"allowFrom\": {JsonString(AllowFromText(allowFrom))},  // in-app RemoteIpAddress check + firewall CIDR (loopback always allowed).\n" +
            tokenLine +
            ChildIndent + "}";
    }

    /// <summary>
    /// The keys <see cref="BuildWebNetworkBlock"/> writes (#4743). Both token keys are owned, as in
    /// <see cref="McpNetworkOwnedKeys"/>. <c>tls</c>, <c>oidc</c> and later keys are deliberately not listed, so
    /// they are kept.
    /// </summary>
    internal static readonly IReadOnlyList<string> WebNetworkOwnedKeys = ["listen", "allowFrom", "token", "encryptedToken"];

    /// <summary>
    /// The active <c>web.network</c> block the wizard writes (#1617). Same token contract as
    /// <see cref="BuildMcpNetworkBlock"/>. #5288: <paramref name="allowFrom"/> is written as ONE JSON string
    /// (<see cref="AllowFromText"/>). Pure.
    /// </summary>
    internal static string BuildWebNetworkBlock(
        string listen, string allowFrom, string? encryptedToken, string? plaintextToken)
    {
        var tokenLine = encryptedToken is not null
            ? FieldIndent + $"\"encryptedToken\": {JsonString(encryptedToken)}  // DPAPI access token (from --encrypt-password); the browser login secret.\n"
            : FieldIndent + $"\"token\": {JsonString(plaintextToken)}  // plaintext access token (dev only; prefer encryptedToken).\n";

        return
            "\"network\": {\n" +
            FieldIndent + $"\"listen\": {JsonString(listen)},  // bind IP; 0.0.0.0 = all interfaces.\n" +
            FieldIndent + $"\"allowFrom\": {JsonString(AllowFromText(allowFrom))},  // in-app RemoteIpAddress check + firewall CIDR (loopback always allowed).\n" +
            tokenLine +
            ChildIndent + "}";
    }

    /// <summary>
    /// The line the wizard prints after
    /// <see cref="UpsertNetworkBlock(string, string, string, IReadOnlyCollection{string}, out IReadOnlyList{string})"/>
    /// kept old members (#4743), or null when nothing was kept. A repeated path is named once. Pure.
    /// </summary>
    internal static string? FormatKeptLine(IReadOnlyList<string> keptPaths)
    {
        var distinct = new List<string>(keptPaths.Count);
        foreach (var path in keptPaths)
        {
            if (!distinct.Contains(path))
            {
                distinct.Add(path);
            }
        }

        if (distinct.Count == 0)
        {
            return null;
        }

        var names = distinct.Count == 1
            ? distinct[0]
            : string.Join(", ", distinct.GetRange(0, distinct.Count - 1)) + " and " + distinct[^1];
        return $"Kept {names} from the existing darling.json.";
    }

    /// <summary>
    /// A numbered menu of the local IPv4 addresses (the caller appends the two always-available choices
    /// outside this list). Pure — the caller does the (impure) NIC enumeration and passes the result in.
    /// </summary>
    internal static string FormatAdapterMenu(IReadOnlyList<(string Name, string Address)> adapters)
    {
        if (adapters.Count == 0)
        {
            return "  (no non-loopback IPv4 addresses were found on this machine)";
        }

        var lines = new List<string>(adapters.Count);
        for (var i = 0; i < adapters.Count; i++)
        {
            lines.Add($"  [{i + 1}] {adapters[i].Address}  ({adapters[i].Name})");
        }

        return string.Join("\n", lines);
    }

    /// <summary>
    /// Formats one surface's exposure verdict for the wizard's status display. The caller derives the fields from the
    /// real resolvers, so this never decides. <paramref name="role"/> is null for MCP. Pure.
    /// </summary>
    internal static string FormatExposureState(
        string surfaceLabel, bool exposed, string? listen, string? cidr, string? role, string? degradeReason)
    {
        if (exposed)
        {
            var roleSuffix = string.IsNullOrEmpty(role) ? "" : $", role {role}";
            return $"  {surfaceLabel}: EXPOSED — listen {listen}, allowFrom {cidr}{roleSuffix}";
        }

        if (!string.IsNullOrEmpty(degradeReason))
        {
            return $"  {surfaceLabel}: loopback-only (DEGRADED — {degradeReason})";
        }

        return $"  {surfaceLabel}: loopback-only (secure default)";
    }

    /// <summary>
    /// The replacement for an old LIVE <c>network</c> object (#4743): <paramref name="newBlock"/> plus every old member the
    /// wizard does not own, verbatim with its same-line comment. Commas are added here. An old value that is not an object
    /// (<c>"network": null</c>) keeps nothing. Pure.
    /// </summary>
    private static string CarryUnownedMembers(
        string json, RegionKind[] regions, ObjectMemberSpan oldNetwork, string newBlock,
        IReadOnlyCollection<string> ownedKeys, out IReadOnlyList<string> carriedKeys)
    {
        carriedKeys = [];
        var open = oldNetwork.ValueStart;
        var close = oldNetwork.ValueEnd - 1;
        if (json[open] != '{' || close <= open || json[close] != '}')
        {
            return newBlock;
        }

        var names = new List<string>();
        var entries = new List<(string Core, string Comment)>();
        foreach (var member in EnumerateObjectMembers(json, regions, open, close))
        {
            if (IsOwned(ownedKeys, member.Name))
            {
                continue;
            }

            names.Add(member.Name);
            entries.Add((json[member.KeyStart..member.ValueEnd], SameLineComment(json, regions, member.ValueEnd, close)));
        }

        if (entries.Count == 0)
        {
            return newBlock;
        }

        var blockRegions = Classify(newBlock);
        var blockOpen = FindRootObjectOpen(newBlock, blockRegions);
        var blockClose = blockOpen < 0 ? -1 : FindMatchingClose(newBlock, blockRegions, blockOpen);
        if (blockClose < 0 || newBlock[LineStartOf(newBlock, blockClose)..blockClose].Trim().Length != 0)
        {
            throw new InvalidOperationException("The replacement network block must be an object whose closing brace starts its own line.");
        }

        var lines = new List<string>(entries.Count);
        for (var i = 0; i < entries.Count; i++)
        {
            lines.Add(entries[i].Core + (i < entries.Count - 1 ? "," : "") + entries[i].Comment);
        }

        carriedKeys = names;
        return InsertAsLastMember(newBlock, blockRegions, blockOpen, blockClose, string.Join("\n" + FieldIndent, lines), FieldIndent);
    }

    /// <summary>True when <paramref name="name"/> is one of <paramref name="ownedKeys"/>, ignoring case (the config parser does).</summary>
    private static bool IsOwned(IReadOnlyCollection<string> ownedKeys, string name)
    {
        foreach (var owned in ownedKeys)
        {
            if (string.Equals(owned, name, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Every direct-child member of the object at <paramref name="objectOpen"/>/<paramref name="objectClose"/>, in document
    /// order, with the unescaped key name and its extent. Sibling of <see cref="FindObjectValueSpan"/>. Pure.
    /// </summary>
    private static List<(string Name, int KeyStart, int ValueEnd)> EnumerateObjectMembers(
        string json, RegionKind[] regions, int objectOpen, int objectClose)
    {
        var members = new List<(string Name, int KeyStart, int ValueEnd)>();
        var i = objectOpen + 1;
        while (i < objectClose)
        {
            if (regions[i] != RegionKind.StringLiteral)
            {
                i++;
                continue;
            }

            var token = ReadStringToken(json, regions, i);
            var colon = NextCodeIndex(json, regions, token.End, objectClose);
            if (colon < 0 || json[colon] != ':')
            {
                i = token.End;
                continue;
            }

            var valueStart = NextValueIndex(json, regions, colon + 1, objectClose);
            if (valueStart < 0)
            {
                break;
            }

            var valueEnd = ValueEndFrom(json, regions, valueStart, objectClose);
            members.Add((KeyName(json, token), token.Start, valueEnd));
            i = Math.Max(valueEnd, token.End);
        }

        return members;
    }

    /// <summary>The key's name with JSON escapes resolved (a <c>l</c> spelling of <c>listen</c> is still <c>listen</c> to the parser); the raw text if it does not decode.</summary>
    private static string KeyName(string json, StringToken token)
    {
        try
        {
            return JsonSerializer.Deserialize<string>(json.AsSpan(token.Start, token.End - token.Start)) ?? token.Content;
        }
        catch (JsonException)
        {
            return token.Content;
        }
    }

    /// <summary>
    /// The comment trailing a member's value on the same line, with the whitespace before it and without the member's comma.
    /// Empty when none. A block comment counts only when it ends the line, since otherwise it may belong to the next member. Pure.
    /// </summary>
    private static string SameLineComment(string json, RegionKind[] regions, int valueEnd, int limit)
    {
        var i = SkipHorizontalSpace(json, valueEnd, limit);
        var comma = -1;
        if (i < limit && regions[i] == RegionKind.Code && json[i] == ',')
        {
            comma = i;
            i = SkipHorizontalSpace(json, i + 1, limit);
        }

        if (i >= limit)
        {
            return "";
        }

        var end = i;
        if (regions[i] == RegionKind.LineComment)
        {
            while (end < limit && regions[end] == RegionKind.LineComment)
            {
                end++;
            }

            while (end > i && json[end - 1] == '\r')
            {
                end--;
            }
        }
        else if (regions[i] == RegionKind.BlockComment)
        {
            while (end < limit && regions[end] == RegionKind.BlockComment)
            {
                end++;
            }

            var after = SkipHorizontalSpace(json, end, limit);
            if (json.IndexOf('\n', i, end - i) >= 0 || (after < limit && json[after] != '\r' && json[after] != '\n'))
            {
                return "";
            }
        }
        else
        {
            return "";
        }

        return comma < 0 ? json[valueEnd..end] : json[valueEnd..comma] + json[(comma + 1)..end];
    }

    /// <summary>Index of the first character at or after <paramref name="from"/> (before <paramref name="limit"/>) that is not a space or tab.</summary>
    private static int SkipHorizontalSpace(string json, int from, int limit)
    {
        while (from < limit && (json[from] == ' ' || json[from] == '\t'))
        {
            from++;
        }

        return from;
    }

    /* ------------------------------------------------------------------------------------------------
       Internal scan helpers — all pure, all code-region-aware via the Classify labels.
       ------------------------------------------------------------------------------------------------ */

    private readonly record struct StringToken(int Start, int End, string Content);

    /// <summary>
    /// Reads the string token starting at <paramref name="quoteIndex"/>: its extent (End is one past the closing quote)
    /// and raw inner content. Target keys have no escapes, so the raw slice is the name.
    /// </summary>
    private static StringToken ReadStringToken(string json, RegionKind[] regions, int quoteIndex)
    {
        var start = quoteIndex;
        var i = quoteIndex + 1;
        while (i < json.Length && regions[i] == RegionKind.StringLiteral)
        {
            i++;
        }

        /* i now points one past the closing quote (the first non-string index). */
        var innerStart = start + 1;
        var innerEnd = i - 1;
        var content = innerEnd > innerStart ? json[innerStart..innerEnd] : "";
        return new StringToken(start, i, content);
    }

    /// <summary>Index of the next code character in [<paramref name="from"/>, <paramref name="limit"/>), skipping whitespace + comments; -1 if none.</summary>
    private static int NextCodeIndex(string json, RegionKind[] regions, int from, int limit)
    {
        for (var i = from; i < limit && i < json.Length; i++)
        {
            if (regions[i] == RegionKind.Code && !char.IsWhiteSpace(json[i]))
            {
                return i;
            }
        }

        return -1;
    }

    /// <summary>
    /// Index where the value after a colon starts. Like <see cref="NextCodeIndex"/> but a string value counts, since a
    /// string is entirely <see cref="RegionKind.StringLiteral"/> and a code-only walk would skip it (#4743).
    /// </summary>
    private static int NextValueIndex(string json, RegionKind[] regions, int from, int limit)
    {
        for (var i = from; i < limit && i < json.Length; i++)
        {
            if (regions[i] == RegionKind.StringLiteral
                || (regions[i] == RegionKind.Code && !char.IsWhiteSpace(json[i])))
            {
                return i;
            }
        }

        return -1;
    }

    /// <summary>The next code character (skipping ws + comments), or '\0' if none.</summary>
    private static char NextCodeChar(string json, RegionKind[] regions, int from, int limit)
    {
        var idx = NextCodeIndex(json, regions, from, limit);
        return idx < 0 ? '\0' : json[idx];
    }

    /// <summary>Index of the previous code character before <paramref name="before"/> (down to <paramref name="floor"/>), skipping ws + comments; -1 if none.</summary>
    private static int PreviousCodeIndex(string json, RegionKind[] regions, int before, int floor)
    {
        for (var i = before - 1; i >= floor && i >= 0; i--)
        {
            if (regions[i] == RegionKind.Code && !char.IsWhiteSpace(json[i]))
            {
                return i;
            }
        }

        return -1;
    }

    /// <summary>
    /// Index of the end of the previous member before <paramref name="before"/>, counting code and string-literal
    /// characters, or -1. A code-only walk skips a string value and lands on the colon before it, so a synthesized comma
    /// splices in after the colon and breaks the JSON (#2073).
    /// </summary>
    private static int PreviousMemberEndIndex(string json, RegionKind[] regions, int before, int floor)
    {
        for (var i = before - 1; i >= floor && i >= 0; i--)
        {
            if (regions[i] == RegionKind.StringLiteral
                || (regions[i] == RegionKind.Code && !char.IsWhiteSpace(json[i])))
            {
                return i;
            }
        }

        return -1;
    }

    /// <summary>
    /// End (exclusive) of the value at <paramref name="valueStart"/>: the matching brace, the closing quote, or the char
    /// after the last non-whitespace token of a primitive.
    /// </summary>
    private static int ValueEndFrom(string json, RegionKind[] regions, int valueStart, int limit)
    {
        var c = json[valueStart];
        if (c == '{' || c == '[')
        {
            var close = FindMatchingClose(json, regions, valueStart);
            return close < 0 ? limit : close + 1;
        }

        if (c == '"')
        {
            return ReadStringToken(json, regions, valueStart).End;
        }

        /* Primitive (true/false/null/number): runs to the next code comma or closing brace/bracket. */
        var lastNonWs = valueStart;
        for (var i = valueStart; i < limit && i < json.Length; i++)
        {
            if (regions[i] != RegionKind.Code)
            {
                continue;
            }

            var ch = json[i];
            if (ch == ',' || ch == '}' || ch == ']')
            {
                break;
            }

            if (!char.IsWhiteSpace(ch))
            {
                lastNonWs = i;
            }
        }

        return lastNonWs + 1;
    }

    /// <summary>
    /// Inserts <paramref name="member"/> as the last member of the object at
    /// <paramref name="objectOpen"/>/<paramref name="objectClose"/>, on its own line before the closing brace, with
    /// <paramref name="childIndent"/>. A comma is added after the previous member only when it lacks one. Pure.
    /// </summary>
    private static string InsertAsLastMember(
        string json, RegionKind[] regions, int objectOpen, int objectClose, string member, string childIndent)
    {
        var lineStart = LineStartOf(json, objectClose);
        /* Member-end, not code-only (#2073): the previous member's value may be a string, whose every
           character (quotes included) is StringLiteral region — the code-only walk would skip it and put
           the synthesized comma after the member's COLON. */
        var lastCodeIdx = PreviousMemberEndIndex(json, regions, objectClose, objectOpen);

        /* Empty object (only the open brace precedes the close): drop the member in on its own line. */
        if (lastCodeIdx < 0 || lastCodeIdx == objectOpen)
        {
            return json[..lineStart] + childIndent + member + "\n" + json[lineStart..];
        }

        var lastCode = json[lastCodeIdx];
        var needComma = lastCode != ',';

        if (needComma)
        {
            return json[..(lastCodeIdx + 1)] + ","
                + json[(lastCodeIdx + 1)..lineStart]
                + childIndent + member + "\n"
                + json[lineStart..];
        }

        return json[..lineStart] + childIndent + member + "\n" + json[lineStart..];
    }

    /// <summary>Index of the start of the line containing <paramref name="index"/> (just after the previous newline, or 0).</summary>
    private static int LineStartOf(string json, int index)
    {
        for (var i = index - 1; i >= 0; i--)
        {
            if (json[i] == '\n')
            {
                return i + 1;
            }
        }

        return 0;
    }

    /// <summary>JSON-encodes a value as a quoted string (safe for any character). Pure.</summary>
    private static string JsonString(string? value) => JsonSerializer.Serialize(value ?? "");
}
