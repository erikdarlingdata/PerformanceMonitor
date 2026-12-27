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
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using System.Xml;
using System.Xml.Linq;

namespace PerformanceMonitor.Common;

/// <summary>
/// Applies <c>mcp.dataDetail</c> (#5632, field table <see cref="McpDataDetailKeys"/>) to tool answers
/// (<see cref="McpDataDetailFilter"/>), the investigation brief and its earlier reports, never inside a reader.
/// <list type="bullet">
/// <item>JSON is masked by its key's class, or by its context label's class (<c>{"label": "Query", ...}</c>).</item>
/// <item>XML is masked by shape whatever its key: a showplan is withheld under <c>metadataOnly</c>. A deadlock or
/// blocked-process report keeps its shape, with statements, logins and hosts masked.</item>
/// <item>A whole answer that is not JSON is error text.</item>
/// <item>Under <see cref="McpDataDetail.MetadataOnly"/> a login or host becomes <c>login#</c>/<c>host#</c> plus a
/// keyed hash (<see cref="PseudonymKey"/>, #6066), or a per-answer number with no key.</item>
/// <item>It fails closed: any exception returns <see cref="Refusal"/>, never the input.</item>
/// </list>
/// </summary>
public sealed class McpDataDetailMasker
{
    /// <summary>What a replaced literal or value becomes.</summary>
    public const string ReplacedValue = "?";

    /// <summary>What a withheld field becomes.</summary>
    public const string WithheldText = "(withheld by mcp.dataDetail)";

    /// <summary>What a whole answer becomes when the masker could not read it.</summary>
    public const string Refusal = "Output withheld: the mcp.dataDetail masker could not read this result.";

    /// <summary>What <c>undo_note</c> says when an answer's undo call is left out.</summary>
    public const string UndoLeftOut = "The undo is left out because mcp.dataDetail hides a value in it.";

    /// <summary>What the undo of a removed server says in place of the password, which is never read back. The product writes it,
    /// so it is kept at every level.</summary>
    public const string PasswordPlaceholder = "<password>";

    private const string UndoKey = "undo";

    private readonly McpDataDetail _mode;
    private readonly Dictionary<string, string> _logins = new(StringComparer.Ordinal);
    private readonly Dictionary<string, string> _hosts = new(StringComparer.Ordinal);
    private readonly Dictionary<string, string> _loginsTaken = new(StringComparer.Ordinal);
    private readonly Dictionary<string, string> _hostsTaken = new(StringComparer.Ordinal);
    private readonly PseudonymKey? _key;

    private HashSet<string>? _selfMaskedKeys;
    private HashSet<string>? _selfMaskedRoots;
    private McpToolField[]? _toolFields;

    private McpDataDetailMasker(McpDataDetail mode, PseudonymKey? key)
    {
        _mode = mode;
        _key = key;
    }

    /// <summary>Makes this the masker of an answer of <paramref name="toolName"/>, whose own fields (#13141,
    /// <see cref="McpDataDetailToolFields"/>) <see cref="Json(string, bool)"/> masks beside the table's.</summary>
    public McpDataDetailMasker ForTool(string? toolName)
    {
        _toolFields = McpDataDetailToolFields.For(toolName);
        return this;
    }

    /// <summary>
    /// #11269: tells this answer's masker that the tool already masked <paramref name="keys"/> inside the top-level
    /// <paramref name="underTopLevelKeys"/>, and <see cref="Answer(string)"/> keeps them there only. Otherwise a
    /// <c>text</c> already masked as prose would be masked again as SQL (<c>session'?'</c>).
    /// </summary>
    public McpDataDetailMasker KeepingSelfMasked(IEnumerable<string> keys, IEnumerable<string> underTopLevelKeys)
    {
        _selfMaskedKeys = keys.Select(McpDataDetailKeys.Normalize).ToHashSet(StringComparer.Ordinal);
        _selfMaskedRoots = underTopLevelKeys.ToHashSet(StringComparer.Ordinal);
        return this;
    }

    /// <summary>
    /// One answer's masker at <paramref name="mode"/>, with no pseudonym key: under <c>metadataOnly</c> a login or host is
    /// numbered per answer (<c>login#1</c>, #6066). For <c>full</c> and <c>maskLiterals</c>, which keep logins and hosts, this is
    /// the whole API. Every <c>metadataOnly</c> call site passes the store's key through <see cref="ForAnswer(McpDataDetail, PseudonymKey?)"/>.
    /// </summary>
    public static McpDataDetailMasker ForAnswer(McpDataDetail mode) => ForAnswer(mode, null);

    /// <summary>
    /// One answer's masker at <paramref name="mode"/> (#5632, #6066), sharing one set of pseudonyms. With a
    /// <paramref name="key"/>, a login keeps the same hash in every answer from one store, and colliding names get
    /// <c>-2</c>, <c>-3</c>. Without one, numbering is per answer. Make one per answer, never share it.
    /// </summary>
    public static McpDataDetailMasker ForAnswer(McpDataDetail mode, PseudonymKey? key)
    {
        if (mode == McpDataDetail.MetadataOnly && key is null) PseudonymKeyNotice.NoKey();
        return new(mode, key);
    }

    /// <summary>
    /// Masks <paramref name="output"/> (a tool's answer, a brief, or an earlier report) at <paramref name="mode"/>.
    /// Under <see cref="McpDataDetail.Full"/>, and whenever nothing changes, the SAME instance comes back.
    /// <paramref name="freeText"/> is for text a person or an agent wrote (an earlier report composed into a later brief): every
    /// string the table does not list has its literals replaced too, under both masked levels.
    /// </summary>
    public static string MaskJson(string output, McpDataDetail mode, bool freeText = false, PseudonymKey? key = null) =>
        ForAnswer(mode, key).Json(output, freeText);

    /// <summary>Masks one field's text (<paramref name="name"/> is its key or context label) at
    /// <paramref name="mode"/>. Logins and hosts are numbered within this one call only: an answer that masks several
    /// fields uses one <see cref="ForAnswer"/> instance instead.</summary>
    public static string? MaskField(string? name, string? value, McpDataDetail mode, PseudonymKey? key = null) => ForAnswer(mode, key).Field(name, value);

    /// <summary>Error text (an exception's message) at <paramref name="mode"/>.</summary>
    public static string MaskErrorText(string message, McpDataDetail mode, PseudonymKey? key = null) => ForAnswer(mode, key).ErrorText(message);

    /// <summary>This answer's JSON <paramref name="output"/>, as <see cref="MaskJson(string, McpDataDetail, bool)"/>
    /// masks it, numbering logins and hosts with every other field of this answer.</summary>
    public string Json(string output, bool freeText = false)
    {
        if (_mode == McpDataDetail.Full || string.IsNullOrEmpty(output)) return output;
        if (_toolFields is not null) output = ToolFields(output, _toolFields);
        return SensitiveStatements.JsonCore(output, (key, value) => Value(key, value, freeText), Xml, key => key, Refusal);
    }

    /// <summary><paramref name="output"/> with <paramref name="fields"/> masked, and the SAME instance when none is there. Text that
    /// is not JSON comes back as it is, for the walker to judge.</summary>
    private string ToolFields(string output, McpToolField[] fields)
    {
        JsonNode? root;
        try
        {
            root = JsonNode.Parse(output);
        }
        catch (JsonException)
        {
            return output;
        }

        bool changed = false;
        ToolFields(root, new List<JsonObject>(), fields, ref changed);
        return changed ? root!.ToJsonString(McpHelpers.JsonOptions) : output;
    }

    private void ToolFields(JsonNode? node, List<JsonObject> enclosing, McpToolField[] fields, ref bool changed)
    {
        if (node is JsonArray items)
        {
            foreach (JsonNode? item in items) ToolFields(item, enclosing, fields, ref changed);
        }
        else if (node is JsonObject obj)
        {
            enclosing.Add(obj);
            foreach (var (key, value) in obj.ToArray())
            {
                if (value is not JsonValue text || !text.TryGetValue(out string? held))
                {
                    ToolFields(value, enclosing, fields, ref changed);
                    continue;
                }

                if (string.IsNullOrEmpty(held)) continue;
                McpToolField? field = fields.FirstOrDefault(f => string.Equals(f.Key, key, StringComparison.Ordinal) && Selected(f, enclosing));
                if (field is null) continue;
                string masked = McpDataDetailToolFields.Apply(field, held, (cls, part) => Masked(cls, part));
                if (string.Equals(masked, held, StringComparison.Ordinal)) continue;
                obj[key] = masked;
                changed = true;
            }

            enclosing.RemoveAt(enclosing.Count - 1);
        }
    }

    /// <summary>True when the nearest enclosing object that has the field's selector gives it the field's value.</summary>
    private static bool Selected(McpToolField field, List<JsonObject> enclosing)
    {
        if (field.Selector is null) return true;
        JsonNode? selector = enclosing.LastOrDefault(o => o.ContainsKey(field.Selector))?[field.Selector];
        return selector is JsonValue word && word.TryGetValue(out string? held) && string.Equals(held, field.SelectorValue, StringComparison.Ordinal);
    }

    /// <summary>
    /// A tool's whole JSON answer, masked (#5632). The status envelope's top-level <c>message</c> is Darling's own
    /// sentence the operator must read, so it is masked as free text and never withheld, with logins and hosts
    /// numbered under <c>metadataOnly</c> (<see cref="NumberEnvelopeNames"/>). Every other field goes through
    /// <see cref="Json(string, bool)"/>. An undo call that holds a hidden value becomes null, with <see cref="UndoLeftOut"/>
    /// beside it, so a masked value is never sent back as a write. Returns the SAME instance when nothing changed.
    /// </summary>
    public string Answer(string output)
    {
        if (_mode == McpDataDetail.Full || string.IsNullOrEmpty(output)) return output;
        if (!output.Contains("\"" + UndoKey + "\"", StringComparison.Ordinal)) return MaskedAnswer(output);

        try
        {
            JsonNode? original;
            try
            {
                original = JsonNode.Parse(output);
            }
            catch (JsonException)
            {
                return MaskedAnswer(output);
            }

            // The masker judges a string by its key alone, so an undo's JSON arguments are opened first.
            JsonNode? opened = original?.DeepClone();
            if (!OpenUndos(opened)) return MaskedAnswer(output);

            string openedText = opened!.ToJsonString(McpHelpers.JsonOptions);
            string maskedText = MaskedAnswer(openedText);
            if (string.Equals(maskedText, Refusal, StringComparison.Ordinal)) return Refusal;

            JsonNode? masked = JsonNode.Parse(maskedText);
            bool leftOut = CloseUndos(original, opened, masked);
            return !leftOut && ReferenceEquals(maskedText, openedText) ? output : masked!.ToJsonString(McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is JsonException or ArgumentException or InvalidOperationException)
        {
            return Refusal;
        }
    }

    /// <summary>Opens every undo call under <paramref name="node"/> in place. True when there is one.</summary>
    private static bool OpenUndos(JsonNode? node)
    {
        bool any = false;
        if (node is JsonArray items)
        {
            foreach (JsonNode? item in items) any |= OpenUndos(item);
        }
        else if (node is JsonObject obj)
        {
            foreach (var (key, value) in obj.ToArray())
            {
                if (string.Equals(key, UndoKey, StringComparison.Ordinal) && Opened(value, open: true) is { } call and not JsonValue)
                {
                    obj[key] = call;
                    any = true;
                }
                else
                {
                    any |= OpenUndos(value);
                }
            }
        }

        return any;
    }

    /// <summary>A copy of <paramref name="node"/> with the JSON text of each <c>*_json</c> or <c>definition</c> argument replaced by what
    /// it holds, judged key by key as in the answer's <c>previous</c>, and of the node itself when <paramref name="open"/>. Any other
    /// text (a pattern, a message template) is one value, judged by its key.</summary>
    private static JsonNode? Opened(JsonNode? node, bool open)
    {
        switch (node)
        {
            case JsonObject obj:
                var copy = new JsonObject();
                foreach (var (key, value) in obj) copy[key] = Opened(value, key == "definition" || key.EndsWith("_json", StringComparison.Ordinal));
                return copy;
            case JsonArray items:
                return new JsonArray(items.Select(item => Opened(item, open: false)).ToArray());
            case JsonValue text when open && text.TryGetValue(out string? held) && held.AsSpan().TrimStart() is ['{' or '[', ..]:
                try
                {
                    return Opened(JsonNode.Parse(held), open: false);
                }
                catch (JsonException)
                {
                    return node.DeepClone();
                }

            default:
                return node?.DeepClone();
        }
    }

    /// <summary>Puts each undo of <paramref name="original"/> back into <paramref name="masked"/> as it was written, or leaves it
    /// out when masking changed it. True when one is left out.</summary>
    private static bool CloseUndos(JsonNode? original, JsonNode? opened, JsonNode? masked)
    {
        bool leftOut = false;
        if (original is JsonArray items && opened is JsonArray openedItems && masked is JsonArray maskedItems)
        {
            for (int i = 0; i < items.Count; i++) leftOut |= CloseUndos(items[i], openedItems[i], maskedItems[i]);
        }
        else if (original is JsonObject obj && opened is JsonObject openedObj && masked is JsonObject maskedObj)
        {
            foreach (var (key, value) in obj)
            {
                JsonNode? call = openedObj[key];
                if (!string.Equals(key, UndoKey, StringComparison.Ordinal) || call is null or JsonValue)
                {
                    leftOut |= CloseUndos(value, call, maskedObj[key]);
                }
                else if (JsonNode.DeepEquals(call, maskedObj[key]) && !HoldsPlaceholder(call))
                {
                    maskedObj[key] = value!.DeepClone();
                }
                else
                {
                    maskedObj[key] = null;
                    maskedObj["undo_note"] = maskedObj["undo_note"] is JsonValue own && own.TryGetValue(out string? note) && note.Length > 0
                        ? note + " " + UndoLeftOut
                        : UndoLeftOut;
                    leftOut = true;
                }
            }
        }

        return leftOut;
    }

    /// <summary>True when a string under <paramref name="node"/> already is a placeholder or a pseudonym.</summary>
    private static bool HoldsPlaceholder(JsonNode? node) => node switch
    {
        JsonObject obj => obj.Any(pair => HoldsPlaceholder(pair.Value)),
        JsonArray items => items.Any(HoldsPlaceholder),
        JsonValue text => text.TryGetValue(out string? held) && IsOwnPlaceholder(held),
        _ => false,
    };

    /// <summary>The whole of <paramref name="output"/> masked, with an undo treated as any other field.</summary>
    private string MaskedAnswer(string output)
    {
        if (_selfMaskedKeys is not null) return AnswerKeepingSelfMasked(output);
        if (!TryEnvelope(output, out JsonObject? root, out string? message)) return Json(output);

        // Keep the key in its place while the rest is masked: a JSON null passes the walker untouched.
        root!["message"] = null;
        string rest = root.ToJsonString(McpHelpers.JsonOptions);
        string maskedRest = Json(rest);
        if (string.Equals(maskedRest, Refusal, StringComparison.Ordinal)) return Refusal;

        string maskedMessage = IsOwnPlaceholder(message!) ? message! : MaskLiterals(NumberEnvelopeNames(message!));
        if (ReferenceEquals(maskedRest, rest) && string.Equals(maskedMessage, message, StringComparison.Ordinal)) return output;

        JsonObject masked = JsonNode.Parse(maskedRest)!.AsObject();
        masked["message"] = maskedMessage;
        return masked.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>
    /// #11269: <see cref="Answer(string)"/> for a masker told <see cref="KeepingSelfMasked"/>. The subtrees the tool masked itself
    /// are lifted out (a JSON null keeps each key in its place), the rest is masked by the table with no key kept, and each subtree
    /// is masked with its self-masked keys kept and put back. Both passes share this masker's pseudonyms. An answer that is not a
    /// JSON object, or has none of the subtrees, is masked by the table throughout.
    /// </summary>
    private string AnswerKeepingSelfMasked(string output)
    {
        HashSet<string> keys = _selfMaskedKeys!;
        HashSet<string> roots = _selfMaskedRoots ?? new HashSet<string>(StringComparer.Ordinal);
        _selfMaskedKeys = null;
        _selfMaskedRoots = null;
        try
        {
            JsonObject? obj = null;
            try
            {
                obj = JsonNode.Parse(output) as JsonObject;
            }
            catch (JsonException)
            {
                // Not JSON: Answer refuses or judges it whole, with nothing kept.
            }

            var held = new List<(string Name, string Json)>();
            if (obj is not null)
            {
                foreach (string name in roots)
                {
                    if (obj[name] is not { } node) continue;
                    held.Add((name, node.ToJsonString(McpHelpers.JsonOptions)));
                    obj[name] = null;
                }
            }

            if (obj is null || held.Count == 0) return MaskedAnswer(output);

            string rest = MaskedAnswer(obj.ToJsonString(McpHelpers.JsonOptions));
            if (string.Equals(rest, Refusal, StringComparison.Ordinal)) return Refusal;
            if (JsonNode.Parse(rest) is not JsonObject maskedRoot) return Refusal;

            _selfMaskedKeys = keys;
            foreach (var (name, json) in held)
            {
                string maskedSubtree = Json(json);
                if (string.Equals(maskedSubtree, Refusal, StringComparison.Ordinal)) return Refusal;
                maskedRoot[name] = JsonNode.Parse(maskedSubtree);
            }

            return maskedRoot.ToJsonString(McpHelpers.JsonOptions);
        }
        finally
        {
            _selfMaskedKeys = keys;
            _selfMaskedRoots = roots;
        }
    }

    /// <summary>
    /// Under <c>metadataOnly</c>, pseudonymises the logins and hosts a status sentence quotes (#5632, #6066).
    /// <see cref="MaskLiterals"/> keeps double-quoted text as identifiers, and a <c>precondition</c> appends the
    /// server's words (SQL Server 916 <c>The server principal "DOMAIN\login"...</c>), so the quoted name after
    /// principal/user/login/role and a <c>[CLIENT: ...]</c> address are numbered. A <c>pg_</c> predefined role is the
    /// grant named, not a login, and is kept.
    /// </summary>
    private string NumberEnvelopeNames(string message)
    {
        if (_mode != McpDataDetail.MetadataOnly) return message;
        string text = s_envelopeQuotedLogin.Replace(message, m =>
        {
            string name = m.Groups["name"].Value.Replace("\"\"", "\"", StringComparison.Ordinal);
            return name.StartsWith("pg_", StringComparison.Ordinal)
                ? m.Value
                : m.Groups["lead"].Value + "\"" + Pseudonym(Login, name) + "\"";
        });
        return s_envelopeClient.Replace(text, m =>
            m.Groups["lead"].Value + Pseudonym(Host, m.Groups["host"].Value.Trim()) + "]");
    }

    private static readonly Regex s_envelopeQuotedLogin = new(
        @"(?<lead>\b(?:principal|user|login|role)\s+)""(?<name>(?:[^""]|"""")*)""",
        RegexOptions.NonBacktracking | RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    private static readonly Regex s_envelopeClient = new(
        @"(?<lead>\[CLIENT:\s*)(?<host>[^\]]*)\]",
        RegexOptions.NonBacktracking | RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    /// <summary>True when <paramref name="output"/> is a JSON object whose top level carries a string <c>status</c>
    /// and a string <c>message</c>: the status envelope.</summary>
    private static bool TryEnvelope(string output, out JsonObject? root, out string? message)
    {
        root = null;
        message = null;
        if (!output.TrimStart().StartsWith('{')) return false;
        try
        {
            if (JsonNode.Parse(output) is not JsonObject parsed) return false;
            if (parsed["status"] is not JsonValue status || !status.TryGetValue(out string? _)) return false;
            if (parsed["message"] is not JsonValue text || !text.TryGetValue(out message)) return false;
            root = parsed;
            return true;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    /// <summary>One field of this answer, masked by <paramref name="name"/>'s class (a key or a context label); a name
    /// the table does not list is kept.</summary>
    public string? Field(string? name, string? value) =>
        _mode == McpDataDetail.Full || value is null ? value : Value(name ?? string.Empty, value, freeText: false);

    /// <summary>Text a person or an agent wrote, or engine prose that can quote collected text (a note, a report's
    /// root cause, a finding's story): statement text, so its literals are replaced under <c>maskLiterals</c> and it is
    /// withheld under <c>metadataOnly</c>; XML is masked by its shape.</summary>
    public string? FreeText(string? text) =>
        _mode == McpDataDetail.Full || text is null ? text : Value(null, text, freeText: false);

    /// <summary>
    /// #11269: <see cref="FreeText"/> for text written in sentences (a report's root cause, a note, a reason), where an apostrophe
    /// inside a word (<c>session's</c>) does not start a quoted string. The same in every mode except that <c>maskLiterals</c>
    /// masks with <see cref="MaskProse"/>, so a quoted value and a number are still replaced. SQL, JSON or collected text stays on
    /// <see cref="FreeText"/>.
    /// </summary>
    public string? FreeProse(string? text) =>
        _mode == McpDataDetail.Full || text is null ? text : Value(null, text, freeText: false, prose: true);

    /// <summary>Error text of this answer: statement text.</summary>
    public string ErrorText(string message) =>
        _mode == McpDataDetail.Full || string.IsNullOrEmpty(message) ? message : Masked(McpDataDetailClass.Statement, message);

    /// <summary>The value judge: XML by shape, everything else by its key's class. A null key is a whole answer that
    /// is not JSON, which is error text. A comma-joined list of logins or hosts (<c>Excluded Logins</c>,
    /// <see cref="McpDataDetailKeys.IsCommaList"/>) is masked name by name.</summary>
    private string? Value(string? key, string? value, bool freeText, bool prose = false)
    {
        if (string.IsNullOrEmpty(value)) return value;
        if (_selfMaskedKeys is not null && !string.IsNullOrEmpty(key) && _selfMaskedKeys.Contains(McpDataDetailKeys.Normalize(key))) return value;
        if (StartsWithAngle(value)) return Xml(key, value);
        McpDataDetailClass cls = string.IsNullOrEmpty(key) ? McpDataDetailClass.Statement : McpDataDetailKeys.Classify(key);
        if (cls == McpDataDetailClass.Kept && freeText) cls = McpDataDetailClass.Statement;
        if (cls is McpDataDetailClass.Login or McpDataDetailClass.Host
            && _mode == McpDataDetail.MetadataOnly
            && McpDataDetailKeys.IsCommaList(key)
            && !IsOwnPlaceholder(value))
        {
            return string.Join(", ", value
                .Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries)
                .Select(name => Masked(cls, name, prose)));
        }

        return Masked(cls, value, prose);
    }

    private string Masked(McpDataDetailClass cls, string value, bool prose = false) => IsOwnPlaceholder(value) ? value : cls switch
    {
        McpDataDetailClass.Statement => _mode == McpDataDetail.MetadataOnly ? WithheldText : prose ? MaskProse(value) : MaskLiterals(value),
        McpDataDetailClass.ParameterValue => _mode == McpDataDetail.MetadataOnly ? WithheldText : ReplacedValue,
        McpDataDetailClass.Login => _mode == McpDataDetail.MetadataOnly ? Pseudonym(Login, value) : value,
        McpDataDetailClass.Host => _mode == McpDataDetail.MetadataOnly ? Pseudonym(Host, value) : value,
        _ => value,
    };

    /// <summary>The statement filter's own placeholders and this masker's own words hold no collected data, and
    /// masking their issue numbers or comment dashes would only garble them. A pseudonym this masker (or an earlier one on
    /// the same store) made is one too, and is never masked again (#6066): <c>login#</c> or <c>host#</c> plus 8 lowercase
    /// hex with an optional <c>-n</c>, and the per-answer <c>login#1</c> form a stored brief may carry.</summary>
    private static bool IsOwnPlaceholder(string value) =>
        string.Equals(value, SensitiveStatements.PlaceholderText, StringComparison.Ordinal)
        || string.Equals(value, SensitiveStatements.JsonRefusal, StringComparison.Ordinal)
        || string.Equals(value, SensitiveStatements.WithheldPlanSentence, StringComparison.Ordinal)
        || string.Equals(value, WithheldText, StringComparison.Ordinal)
        || string.Equals(value, Refusal, StringComparison.Ordinal)
        || s_pseudonym.IsMatch(value);

    private static readonly Regex s_pseudonym = new(
        @"\A(?:login|host)#(?:[0-9a-f]{8}(?:-[0-9]+)?|[0-9]+)\z",
        RegexOptions.NonBacktracking | RegexOptions.CultureInvariant);

    private const string Login = "login";
    private const string Host = "host";

    /// <summary>
    /// The pseudonym of <paramref name="value"/> as a <paramref name="kind"/> in this answer. With the store's key it is the keyed
    /// hash (<see cref="PseudonymKey.Hex8"/>), the same name in every answer. A different name that lands on a pseudonym this answer
    /// already gave another name takes the next free <c>-n</c> suffix. With no key it is the per-answer number <c>login#1</c> (#6066).
    /// </summary>
    private string Pseudonym(string kind, string value)
    {
        Dictionary<string, string> seen = kind == Login ? _logins : _hosts;
        Dictionary<string, string> taken = kind == Login ? _loginsTaken : _hostsTaken;
        string prefix = kind + "#";
        if (_key is null)
        {
            if (!seen.TryGetValue(value, out string? numbered))
            {
                numbered = prefix + (seen.Count + 1).ToString(CultureInfo.InvariantCulture);
                seen[value] = numbered;
            }

            return numbered;
        }

        string name = value.Trim().ToLowerInvariant();
        if (seen.TryGetValue(name, out string? label)) return label;

        string basis = _key.Pseudonym(kind, name);
        label = basis;
        for (int suffix = 2; taken.ContainsKey(label); suffix++)
            label = basis + "-" + suffix.ToString(CultureInfo.InvariantCulture);
        seen[name] = label;
        taken[label] = name;
        return label;
    }

    /// <summary>
    /// An XML value. A showplan is withheld under <c>metadataOnly</c>. Otherwise attributes and text nodes are masked
    /// by name class (a text node takes its element's name or the <c>name</c> attribute, the XE
    /// <c>&lt;data name="sql_text"&gt;</c> shape). Plan value attributes are parameter values. Unparseable XML is withheld.
    /// </summary>
    private string? Xml(string? key, string? value)
    {
        if (string.IsNullOrEmpty(value) || string.Equals(value, PasswordPlaceholder, StringComparison.Ordinal)) return value;

        XDocument doc;
        try
        {
            using var reader = XmlReader.Create(new StringReader(value), new XmlReaderSettings
            {
                DtdProcessing = DtdProcessing.Prohibit,
                XmlResolver = null,
            });
            doc = XDocument.Load(reader, LoadOptions.PreserveWhitespace);
        }
        catch (XmlException)
        {
            return WithheldText;
        }

        if (doc.Root is null) return value;
        if (_mode == McpDataDetail.MetadataOnly && IsShowplan(doc.Root)) return WithheldText;

        bool changed = false;
        foreach (XElement element in doc.Root.DescendantsAndSelf())
        {
            foreach (XAttribute attribute in element.Attributes())
            {
                if (attribute.IsNamespaceDeclaration) continue;
                string masked = MaskXmlValue(attribute.Name.LocalName, attribute.Value);
                if (string.Equals(masked, attribute.Value, StringComparison.Ordinal)) continue;
                attribute.Value = masked;
                changed = true;
            }

            foreach (XText text in element.Nodes().OfType<XText>())
            {
                if (string.IsNullOrWhiteSpace(text.Value)) continue;
                string masked = MaskXmlValue(TextKey(element), text.Value);
                if (string.Equals(masked, text.Value, StringComparison.Ordinal)) continue;
                text.Value = masked;
                changed = true;
            }
        }

        if (!changed) return value;
        return doc.Declaration is null
            ? doc.Root.ToString(SaveOptions.DisableFormatting)
            : doc.Declaration + doc.Root.ToString(SaveOptions.DisableFormatting);
    }

    private string MaskXmlValue(string name, string value)
    {
        if (SensitiveStatements.IsPlanValueAttribute(name))
        {
            if (name == "EdcShowplanXml") return Xml(name, value) ?? value;
            if (name == "ParameterizedText") return Masked(McpDataDetailClass.Statement, value);
            return Masked(McpDataDetailClass.ParameterValue, value);
        }

        return Masked(McpDataDetailKeys.Classify(name), value);
    }

    private static string TextKey(XElement element)
    {
        string? named = element.Attribute("name")?.Value ?? element.Parent?.Attribute("name")?.Value;
        return McpDataDetailKeys.Classify(element.Name.LocalName) == McpDataDetailClass.Kept && named is not null
            ? named
            : element.Name.LocalName;
    }

    private static bool IsShowplan(XElement root) =>
        string.Equals(root.Name.LocalName, "ShowPlanXML", StringComparison.OrdinalIgnoreCase);

    private static bool StartsWithAngle(string s)
    {
        foreach (char c in s)
        {
            if (char.IsWhiteSpace(c)) continue;
            return c == '<';
        }

        return false;
    }

    /// <summary>
    /// <paramref name="text"/> with every literal replaced: quoted and dollar-quoted strings become <c>'?'</c>,
    /// numbers that start a token become <c>?</c>, comments become empty (they can hold anything). Identifiers and
    /// digits inside names are kept. The SAME instance when nothing changed.
    /// </summary>
    public static string MaskLiterals(string text) => MaskCore(text, prose: false);

    /// <summary>
    /// #7106: <see cref="MaskLiterals"/> for prose. An apostrophe in a contraction or possessive (<c>session's</c>) is
    /// part of a word (#11269). Any other quote is a literal, including after a non-ASCII letter and in
    /// <c>O'Brien</c>. <c>--</c> is not a comment in prose, but <c>/* */</c> is blanked. SQL text uses
    /// <see cref="MaskLiterals"/>, where an apostrophe is always a quote.
    /// </summary>
    public static string MaskProse(string text) => MaskCore(text, prose: true);

    private static string MaskCore(string text, bool prose)
    {
        if (string.IsNullOrEmpty(text)) return text;

        text = MaskUnquotedErrorValues(text);

        StringBuilder? sb = null;
        int copied = 0;
        int i = 0;
        while (i < text.Length)
        {
            char c = text[i];
            int end;
            string? replacement;
            if (c == '\'' && prose && IsWordApostrophe(text, i))
            {
                i++;
                continue;
            }
            else if (c == '\'')
            {
                end = SkipQuoted(text, i, '\'');
                replacement = "'?'";
            }
            else if (c == '"')
            {
                i = SkipQuoted(text, i, '"');
                continue;
            }
            else if (c == '[')
            {
                int close = text.IndexOf(']', i + 1);
                i = close < 0 ? text.Length : close + 1;
                continue;
            }
            else if (!prose && c == '-' && i + 1 < text.Length && text[i + 1] == '-')
            {
                int eol = text.IndexOfAny(['\r', '\n'], i);
                end = eol < 0 ? text.Length : eol;
                replacement = "--";
            }
            else if (c == '/' && i + 1 < text.Length && text[i + 1] == '*')
            {
                int close = text.IndexOf("*/", i + 2, StringComparison.Ordinal);
                end = close < 0 ? text.Length : close + 2;
                replacement = "/**/";
            }
            else if (c == '$' && !PrecededByName(text, i) && DollarTag(text, i) is { } tag)
            {
                int close = text.IndexOf(tag, i + tag.Length, StringComparison.Ordinal);
                end = close < 0 ? text.Length : close + tag.Length;
                replacement = "'?'";
            }
            else if (char.IsAsciiDigit(c) && !PrecededByName(text, i))
            {
                end = i + 1;
                while (end < text.Length && (char.IsAsciiLetterOrDigit(text[end]) || text[end] == '.'))
                {
                    end++;
                }

                replacement = ReplacedValue;
            }
            else
            {
                i++;
                continue;
            }

            sb ??= new StringBuilder(text.Length);
            sb.Append(text, copied, i - copied).Append(replacement);
            copied = end;
            i = end;
        }

        if (sb is null) return text;
        sb.Append(text, copied, text.Length - copied);
        return sb.ToString();
    }

    /// <summary>A PostgreSQL error DETAIL's key, <c>Key (col)=(value) already exists.</c> and its foreign-key and
    /// exclusion-constraint forms: the value is printed UNQUOTED, so the quoted-literal scan below misses a string in it.
    /// Matched by its <c>(cols)=(values)</c> shape, which every message catalogue keeps, and the value list ends at the
    /// first <c>)</c> that is followed by white space, a period, a comma or the end of a line (#5632).</summary>
    private static readonly Regex s_pgKeyValue = new(
        @"(\((?:[^()\r\n]|\([^()\r\n]*\))*\)=\()([^\r\n]*?)(\)(?:[\s.,;]|$))",
        RegexOptions.NonBacktracking | RegexOptions.CultureInvariant | RegexOptions.Multiline);

    /// <summary>A NOT NULL or CHECK failure's DETAIL, <c>Failing row contains (v1, v2, ...).</c>: the whole row,
    /// unquoted, to the last <c>)</c> on its line (#5632).</summary>
    private static readonly Regex s_pgFailingRow = new(
        @"(Failing row contains \()([^\r\n]*)(\))",
        RegexOptions.NonBacktracking | RegexOptions.CultureInvariant);

    /// <summary><paramref name="text"/> with the unquoted values of a PostgreSQL error DETAIL replaced by
    /// <c>?</c>: the <c>Key (col)=(value)</c> of a unique, foreign-key or exclusion violation and the row of a
    /// <c>Failing row contains (...)</c>. The column names are kept. The SAME instance comes back when neither is
    /// present.</summary>
    private static string MaskUnquotedErrorValues(string text)
    {
        if (text.Contains(")=(", StringComparison.Ordinal))
        {
            text = s_pgKeyValue.Replace(text, "$1" + ReplacedValue + "$3");
        }

        if (text.Contains("Failing row contains (", StringComparison.Ordinal))
        {
            text = s_pgFailingRow.Replace(text, "$1" + ReplacedValue + "$3");
        }

        return text;
    }

    /// <summary>The index just past the quote that closes the one at <paramref name="start"/>; a doubled quote is
    /// part of the text. An unclosed quote runs to the end.</summary>
    private static int SkipQuoted(string text, int start, char quote)
    {
        int i = start + 1;
        while (i < text.Length)
        {
            if (text[i] == quote)
            {
                if (i + 1 < text.Length && text[i + 1] == quote)
                {
                    i += 2;
                    continue;
                }

                return i + 1;
            }

            i++;
        }

        return text.Length;
    }

    /// <summary>True when the apostrophe at <paramref name="index"/> is part of an English word (#7106, #11269): it follows an
    /// ASCII letter and what comes next is a contraction or possessive ending (<c>s</c>, <c>t</c>, <c>d</c>, <c>m</c>,
    /// <c>ll</c>, <c>re</c> or <c>ve</c>, then no letter), or it is the <c>s'</c> of a possessive plural before white space or the
    /// end (<c>sessions' locks</c>). Every other apostrophe opens a literal: one after a non-ASCII letter, a digit or
    /// punctuation, one before any other word (<c>THEN'secret'ELSE</c>, <c>O'Brien</c>), and one after a single string-prefix
    /// letter that starts a token (<c>N'abc'</c>, <c>E'abc'</c>, <c>B'101'</c>, <c>X'1F'</c>).</summary>
    private static bool IsWordApostrophe(string text, int index)
    {
        if (index == 0 || !char.IsAsciiLetter(text[index - 1])) return false;
        bool prefixLetter = "NnEeBbXx".Contains(text[index - 1])
            && (index == 1 || !(char.IsLetterOrDigit(text[index - 2]) || text[index - 2] == '_'));
        if (prefixLetter) return false;

        int end = index + 1;
        while (end < text.Length && char.IsLetter(text[end]))
        {
            end++;
        }

        ReadOnlySpan<char> ending = text.AsSpan(index + 1, end - index - 1);
        if (ending.Length > 0)
        {
            return ending.Equals("s", StringComparison.OrdinalIgnoreCase)
                || ending.Equals("t", StringComparison.OrdinalIgnoreCase)
                || ending.Equals("d", StringComparison.OrdinalIgnoreCase)
                || ending.Equals("m", StringComparison.OrdinalIgnoreCase)
                || ending.Equals("ll", StringComparison.OrdinalIgnoreCase)
                || ending.Equals("re", StringComparison.OrdinalIgnoreCase)
                || ending.Equals("ve", StringComparison.OrdinalIgnoreCase);
        }

        return text[index - 1] is 's' or 'S' && (end >= text.Length || char.IsWhiteSpace(text[end]));
    }

    /// <summary>True when the character before <paramref name="index"/> continues a name, so a digit there is part of
    /// the name (<c>t1</c>, <c>@p1</c>, <c>$1</c>, <c>#t2</c>) and a <c>$</c> is not a dollar quote.</summary>
    private static bool PrecededByName(string text, int index)
    {
        if (index == 0) return false;
        char p = text[index - 1];
        return char.IsLetterOrDigit(p) || p == '_' || p == '@' || p == '#' || p == '$';
    }

    /// <summary>The PostgreSQL dollar-quote tag that opens at <paramref name="start"/> (<c>$$</c> or <c>$tag$</c>), or
    /// null when the text there is not one (a positional parameter <c>$1</c> is not).</summary>
    private static string? DollarTag(string text, int start)
    {
        int i = start + 1;
        while (i < text.Length && (char.IsAsciiLetter(text[i]) || text[i] == '_' || (i > start + 1 && char.IsAsciiDigit(text[i]))))
        {
            i++;
        }

        return i < text.Length && text[i] == '$' ? text.Substring(start, i - start + 1) : null;
    }
}
