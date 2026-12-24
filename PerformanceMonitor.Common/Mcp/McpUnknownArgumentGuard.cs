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
using System.Text.Json;
using System.Threading;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

namespace PerformanceMonitor.Common;

/// <summary>
/// The pre-dispatch guard that refuses a tool call carrying an undeclared argument (#3870), shared by both SKUs. The MCP SDK drops an
/// unmatched key silently, so a caller reads a broader answer believing it asked a narrower one. A call-tool filter checks the raw keys
/// against the advertised input schema.
/// <para>Omitted parameters are not unknown keys (required ones are <c>RefuseMissingRequired</c>), and <c>_meta</c> travels outside
/// <c>Arguments</c>. The binder matches names exactly (measured on ModelContextProtocol 2.2.0), so the guard does too and suggests the
/// near match.</para>
/// <para>Values are checked too, because a value the binder cannot hold gets a bare SDK error naming no argument. The schema cannot say
/// the integer type or nullability, so <c>McpSchemaCompat</c> records parameter types (<see cref="McpToolParameterTypes"/>) and
/// <see cref="McpArgumentValueCheck"/> refuses what <c>System.Text.Json</c> throws on. Without a record, only values no integer type
/// reads are refused.</para>
/// <para>The refusal is <see cref="McpHelpers.Refusal"/> (#3739) and lists the accepted parameters.</para>
/// </summary>
public static class McpUnknownArgumentGuard
{
    /// <summary>
    /// The filter: validate the raw argument keys, and only then run the tool. Refusing means never calling
    /// <paramref name="next"/>, so a call with a dropped knob does not reach the database and come back looking authoritative.
    /// Registered per host beside the GCF filter. Order between the two does not matter.
    /// </summary>
    public static McpRequestFilter<CallToolRequestParams, CallToolResult> Instance =>
        next => async (request, cancellationToken) =>
            Refuse(request.Params, FindTool(request), RecordOf(request))
            ?? RefuseMissingRequired(request.Params, FindTool(request))
            ?? await next(request, cancellationToken);

    /// <summary>
    /// The parameter types the host recorded, from the request's services. Null when they do not resolve (a transport with no services,
    /// or tools created some other way). The guard then judges by the schema alone, and says so once in the log.
    /// </summary>
    private static McpToolParameterTypes? RecordOf(RequestContext<CallToolRequestParams> request)
    {
        var record = request.Services?.GetService<McpToolParameterTypes>();
        if (record is null)
        {
            WarnOnceThatTheRecordDidNotResolve(request.Services ?? request.Server?.Services);
        }

        return record;
    }

    private static int s_recordWarned;

    /// <summary>Warns, the first time only, that the tools' parameter types did not resolve. With no logger to ask there
    /// is nothing to say it to, and the warning is kept for a call that has one.</summary>
    private static void WarnOnceThatTheRecordDidNotResolve(IServiceProvider? services)
    {
        if (services?.GetService<ILoggerFactory>() is not { } loggerFactory
            || Interlocked.Exchange(ref s_recordWarned, 1) != 0)
        {
            return;
        }

        loggerFactory.CreateLogger(typeof(McpUnknownArgumentGuard).FullName!).LogWarning(
            "The tools' parameter types did not resolve from the request's services, so the argument guard judges an integer "
            + "parameter by the schema alone: a null for a whole-number parameter reaches the SDK's binder, which answers with "
            + "its own error instead of naming the argument. Register the tools through WithGeminiCompatibleTools on the same "
            + "service collection the transport serves from.");
    }

    /// <summary>The refusal, or null when the call is clean. Split from <see cref="Instance"/> so a test can call it.</summary>
    /// <param name="parameters">The call's parameters. Only <see cref="CallToolRequestParams.Arguments"/> is read.</param>
    /// <param name="tool">The tool being called, for its input schema. Null (unknown name) is left to the SDK.</param>
    /// <param name="types">The parameter types the host recorded, or null. Without them, integer parameters are checked by schema
    /// alone.</param>
    public static CallToolResult? Refuse(
        CallToolRequestParams? parameters, McpServerTool? tool, McpToolParameterTypes? types = null)
    {
        if (parameters?.Arguments is not { Count: > 0 } arguments || tool is null)
        {
            return null;
        }

        /* A schema we cannot READ is a guard bug, not a caller bug, and refusing on one would turn a guard
           into a wall of false refusals across the whole surface — so an unreadable schema declines to
           judge. An EMPTY one is a different thing entirely: a tool that takes no parameters advertises a
           perfectly readable object schema with no properties, and every key sent to it is unknown. The
           census caught seven of those (list_servers, get_alert_settings, describe_custom_view_catalog and
           four more) sailing through an earlier version of this guard that read "no properties" as "cannot
           tell" — and a no-argument read is exactly where a stray filter key does the most damage, because
           the caller believes it narrowed a fleet-wide answer. */
        if (!TryReadParameters(tool, out var parameterSchemas))
        {
            return null;
        }

        var accepted = new HashSet<string>(parameterSchemas.Keys, StringComparer.Ordinal);

        var unknown = arguments.Keys
            .Where(key => !accepted.Contains(key))
            .OrderBy(key => key, StringComparer.Ordinal)
            .ToList();

        if (unknown.Count > 0)
        {
            return Envelope(tool.ProtocolTool.Name, unknown, accepted);
        }

        /* Every key is known; now the values. The binder reads each into its parameter's declared type and
           throws inside the SDK, before the tool runs, on one that type cannot hold (0.5 for an int, a number past
           int range, a null for a non-nullable value, a number for a string, a word for a boolean), which the SDK
           answers with a bare "An error occurred invoking ..." that names neither the argument nor the reason.
           Where the declared type is on record the check is the binder's own; where it is not, an integer
           parameter is judged by the schema alone, as before. */
        var toolName = tool.ProtocolTool.Name;
        IReadOnlyDictionary<string, McpParameterType>? declared = null;
        _ = types?.TryGet(toolName, out declared);

        var problems = arguments
            .OrderBy(argument => argument.Key, StringComparer.Ordinal)
            .Select(argument => (argument.Key, Sentence: declared is not null && declared.TryGetValue(argument.Key, out var type)
                ? McpArgumentValueCheck.Problem(toolName, argument.Key, argument.Value, type)
                : SchemaProblem(toolName, argument.Key, argument.Value, parameterSchemas)))
            .Where(problem => problem.Sentence is not null)
            .Select(problem => (problem.Key, Sentence: problem.Sentence!))
            .ToList();

        return problems.Count == 0 ? null : ValueEnvelope(toolName, problems, accepted);
    }

    /// <summary>
    /// The whole-number sentence for an argument whose parameter the schema advertises as an integer and whose value
    /// no integer type can read, or null. Used for a tool with no recorded parameter types.
    /// </summary>
    private static string? SchemaProblem(
        string toolName, string key, JsonElement value, Dictionary<string, JsonElement> parameterSchemas)
    {
        if (!parameterSchemas.TryGetValue(key, out var schema) || !IsIntegerParameter(schema) || BinderReadsAsInteger(value))
        {
            return null;
        }

        return OutOfRangeWord(value) is string reason
            ? $"Argument '{key}' for tool '{toolName}' takes {WholeNumberOf(key)},"
              + $" and the call sent {Shorten(value.GetRawText())}, which is {reason}."
            : $"Argument '{key}' for tool '{toolName}' takes {WholeNumberOf(key)} with no decimal point,"
              + $" such as 1, and the call sent {Shorten(value.GetRawText())}.";
    }

    /// <summary>
    /// The parameters a tool accepts, read from <c>ProtocolTool.InputSchema</c> (what the caller was told, without DI parameters).
    /// Ordinal, as the binder matches. False only when the schema is not a readable object, and no <c>properties</c> means accepts nothing.
    /// </summary>
    private static bool TryReadParameters(McpServerTool tool, out Dictionary<string, JsonElement> parameterSchemas)
    {
        parameterSchemas = new Dictionary<string, JsonElement>(StringComparer.Ordinal);

        var schema = tool.ProtocolTool.InputSchema;
        if (schema.ValueKind != JsonValueKind.Object)
        {
            return false;
        }

        if (schema.TryGetProperty("properties", out var properties)
            && properties.ValueKind == JsonValueKind.Object)
        {
            foreach (var property in properties.EnumerateObject())
            {
                parameterSchemas[property.Name] = property.Value;
            }
        }

        return true;
    }

    /// <summary>
    /// #6455: the refusal for a call that left out a required argument, or null. The binder throws on a missing required argument
    /// before the tool runs and the SDK answers "An error occurred invoking ..." naming no field. This reads the advertised
    /// <c>required</c> list, and a call with no arguments at all too. It runs after <see cref="Refuse"/>, so an unknown key or an
    /// unreadable value is named first.
    /// </summary>
    public static CallToolResult? RefuseMissingRequired(CallToolRequestParams? parameters, McpServerTool? tool)
    {
        if (tool is null || !TryReadParameters(tool, out var parameterSchemas))
        {
            return null;
        }

        var arguments = parameters?.Arguments;
        var missing = RequiredParameters(tool)
            .Where(name => arguments is null || !arguments.ContainsKey(name))
            .OrderBy(name => name, StringComparer.Ordinal)
            .ToList();

        return missing.Count == 0
            ? null
            : MissingEnvelope(tool.ProtocolTool.Name, missing, new HashSet<string>(parameterSchemas.Keys, StringComparer.Ordinal));
    }

    /// <summary>The parameter names the tool's advertised input schema lists under <c>required</c> (#6455); none when it lists none.</summary>
    private static List<string> RequiredParameters(McpServerTool tool)
    {
        var schema = tool.ProtocolTool.InputSchema;
        if (schema.ValueKind != JsonValueKind.Object
            || !schema.TryGetProperty("required", out var required)
            || required.ValueKind != JsonValueKind.Array)
        {
            return [];
        }

        return required.EnumerateArray()
            .Where(entry => entry.ValueKind == JsonValueKind.String)
            .Select(entry => entry.GetString()!)
            .ToList();
    }

    /// <summary>The refusal for a call that left out required arguments (#6455): names each one and lists the accepted parameters.
    /// <c>hints.parameter</c> is the first missing argument, the one the caller must add.</summary>
    private static CallToolResult MissingEnvelope(string toolName, List<string> missing, HashSet<string> accepted)
    {
        var named = string.Join(", ", missing.Select(name => $"'{name}'"));
        var message = (missing.Count == 1
                ? $"Missing required argument {named} for tool '{toolName}'."
                : $"Missing required arguments {named} for tool '{toolName}'.")
            + $" Accepted parameters: {string.Join(", ", accepted.OrderBy(name => name, StringComparer.Ordinal))}."
            + " The call was refused before it ran, because the tool cannot run without "
            + (missing.Count == 1 ? "it." : "them.");

        return new CallToolResult
        {
            Content = new List<ContentBlock>
            {
                new TextContentBlock { Text = McpHelpers.Refusal(missing[0], message) }
            },
            IsError = true,
        };
    }

    /// <summary>
    /// Whether a parameter is advertised as an integer. The schema says <c>"integer"</c> for every integer type alike. This is the
    /// fallback for a tool whose parameter types were not recorded (<see cref="McpToolParameterTypes"/>).
    /// </summary>
    private static bool IsIntegerParameter(JsonElement parameterSchema)
    {
        if (parameterSchema.ValueKind != JsonValueKind.Object
            || !parameterSchema.TryGetProperty("type", out var type))
        {
            return false;
        }

        if (type.ValueKind == JsonValueKind.String)
        {
            return type.GetString() == "integer";
        }

        /* A type list counts only when "integer" is its one non-null type: with "number" or "string" beside it,
           a fraction or a word could be a value the parameter takes. */
        if (type.ValueKind != JsonValueKind.Array)
        {
            return false;
        }

        var types = type.EnumerateArray()
            .Where(entry => entry.ValueKind == JsonValueKind.String)
            .Select(entry => entry.GetString())
            .Where(name => name != "null")
            .ToList();

        return types.Count == 1 && types[0] == "integer";
    }

    /// <summary>
    /// Whether the binder could read <paramref name="value"/> as an integer: a literal within <see cref="long"/> or a string holding one.
    /// Null passes since the schema does not say which are nullable. This schema-only path errs toward passing.
    /// </summary>
    private static bool BinderReadsAsInteger(JsonElement value) => value.ValueKind switch
    {
        JsonValueKind.Number => value.TryGetInt64(out _),
        JsonValueKind.String => long.TryParse(value.GetString(), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out _),
        JsonValueKind.Null => true,
        _ => false,
    };

    /// <summary>
    /// "too large" or "too small" when <paramref name="value"/> is an integer literal that <see cref="BinderReadsAsInteger"/> refused,
    /// so it is past <see cref="long"/>, otherwise null. Decided by the value's text (a JSON number with no '.', 'e' or 'E', or a string
    /// of digits with an optional sign), because failing to read as a long also happens for 0.5.
    /// </summary>
    private static string? OutOfRangeWord(JsonElement value)
    {
        var text = value.ValueKind switch
        {
            JsonValueKind.Number when value.GetRawText().AsSpan().IndexOfAny('.', 'e', 'E') < 0 => value.GetRawText(),
            JsonValueKind.String => value.GetString() ?? "",
            _ => null,
        };

        if (text is null)
        {
            return null;
        }

        var digits = text.AsSpan(text.StartsWith('-') || text.StartsWith('+') ? 1 : 0);
        if (digits.IsEmpty || digits.ContainsAnyExceptInRange('0', '9'))
        {
            return null;
        }

        return text.StartsWith('-') ? "too small" : "too large";
    }

    /// <summary>
    /// Builds the refusal for arguments whose values their parameters cannot take. One sentence per argument names it, what it takes
    /// (a whole number of hours for <c>hours_back</c>, true or false, text) and the value sent, then the accepted parameters.
    /// <c>hints.parameter</c> is the first argument.
    /// </summary>
    private static CallToolResult ValueEnvelope(
        string toolName, List<(string Key, string Sentence)> problems, HashSet<string> accepted)
    {
        var message = string.Join(" ", problems.Select(problem => problem.Sentence))
            + $" Accepted parameters: {string.Join(", ", accepted.OrderBy(name => name, StringComparer.Ordinal))}."
            + " The call was refused before it ran, because the tool cannot read "
            + (problems.Count == 1 ? "this value." : "these values.");

        return new CallToolResult
        {
            Content = new List<ContentBlock>
            {
                new TextContentBlock { Text = McpHelpers.Refusal(problems[0].Key, message) }
            },
            IsError = true,
        };
    }

    /// <summary>"a whole number of hours" for <c>hours_back</c>, from the unit word in the parameter's name, or
    /// "a whole number" when its name has none (<c>limit</c>, <c>top</c>).</summary>
    internal static string WholeNumberOf(string parameter)
    {
        var unit = parameter
            .Split('_')
            .FirstOrDefault(segment => s_unitWords.Contains(segment));

        return unit is null ? "a whole number" : $"a whole number of {unit.ToLowerInvariant()}";
    }

    private static readonly HashSet<string> s_unitWords = new(StringComparer.OrdinalIgnoreCase)
    {
        "hours", "days", "minutes", "seconds"
    };

    /// <summary>The value as it was sent, cut short so a long string cannot flood the message. The shared
    /// <see cref="McpHelpers.Truncate"/>, so the cut never splits a character.</summary>
    internal static string Shorten(string rawValue) => McpHelpers.Truncate(rawValue, 40)!;

    /// <summary>
    /// Builds the refusal. The unknown key goes in <c>hints.parameter</c> — the house convention is that a
    /// refusal names the knob the caller must change, and here the knob IS the mistake.
    /// </summary>
    private static CallToolResult Envelope(string toolName, List<string> unknown, HashSet<string> accepted)
    {
        var named = string.Join(", ", unknown.Select(key => $"'{key}'"));

        var sentence = unknown.Count == 1
            ? $"Unknown argument {named} for tool '{toolName}'."
            : $"Unknown arguments {named} for tool '{toolName}'.";

        /* The near-miss, when there is one. This is the case the issue was filed over — hours for
           hours_back — and naming the candidate turns a refusal into a correction. */
        var suggestions = unknown
            .Select(key => new { Key = key, Match = NearestMatch(key, accepted) })
            .Where(pair => pair.Match is not null)
            .Select(pair => $"'{pair.Key}' -> '{pair.Match}'")
            .ToList();

        if (suggestions.Count > 0)
        {
            sentence += $" Did you mean {string.Join(", ", suggestions)}?";
        }

        /* A key that differs from a parameter only by letter case looks right to the caller, so say why it is
           unknown: the SDK binds a name only when it matches exactly. */
        if (unknown.Any(key => accepted.Any(name => string.Equals(name, key, StringComparison.OrdinalIgnoreCase))))
        {
            sentence += " Argument names must match exactly, including letter case.";
        }

        /* A no-parameter tool says so, rather than printing "Accepted parameters: ." — it is also the
           clearest possible correction, because the caller's whole argument object was the mistake. */
        sentence += accepted.Count == 0
            ? " This tool accepts no parameters."
            : $" Accepted parameters: {string.Join(", ", accepted.OrderBy(name => name, StringComparer.Ordinal))}.";

        sentence += " The call was refused rather than run without it, because an argument this tool does"
            + " not declare would have been dropped and the answer would have been to a different"
            + " question.";

        return new CallToolResult
        {
            Content = new List<ContentBlock>
            {
                new TextContentBlock { Text = McpHelpers.Refusal(unknown[0], sentence) }
            },
            IsError = true,
        };
    }

    /// <summary>
    /// The accepted parameter within one edit of a rejected key, or null. An edit distance of one catches the real agent typo and a
    /// shared prefix catches the truncation behind the issue (<c>hours</c> for <c>hours_back</c>). A wider net would propose a parameter
    /// the caller never meant. When nothing is close the message lists what is accepted.
    /// </summary>
    private static string? NearestMatch(string key, HashSet<string> accepted)
    {
        /* A key that differs only by letter case (HOURS_BACK) names its parameter outright, before any looser
           match below can name a different one first. */
        var sameLetters = accepted.FirstOrDefault(name => string.Equals(name, key, StringComparison.OrdinalIgnoreCase));
        if (sameLetters is not null)
        {
            return sameLetters;
        }

        foreach (var candidate in accepted.OrderBy(name => name, StringComparer.Ordinal))
        {
            /* The truncation case: the caller sent a real parameter's prefix (hours for hours_back). Bounded
               at three characters so a one-letter key does not "match" half the schema. */
            if (key.Length >= 3 && candidate.StartsWith(key, StringComparison.OrdinalIgnoreCase))
            {
                return candidate;
            }

            if (WithinOneEdit(key, candidate))
            {
                return candidate;
            }
        }

        return null;
    }

    /// <summary>
    /// Whether two names differ by at most one insertion, deletion, substitution, or adjacent transposition. A bounded check is enough:
    /// the only question is "within one", on parameter names, on a refusal path.
    /// </summary>
    private static bool WithinOneEdit(string left, string right)
    {
        if (Math.Abs(left.Length - right.Length) > 1)
        {
            return false;
        }

        if (left.Length == right.Length)
        {
            var differences = 0;
            var firstDifference = -1;

            for (var index = 0; index < left.Length; index++)
            {
                if (char.ToLowerInvariant(left[index]) != char.ToLowerInvariant(right[index]))
                {
                    if (++differences > 2)
                    {
                        return false;
                    }

                    if (firstDifference < 0)
                    {
                        firstDifference = index;
                    }
                }
            }

            if (differences <= 1)
            {
                return true;
            }

            /* Two differences are within one edit only as an adjacent transposition (hours_bcak). */
            return differences == 2
                && firstDifference + 1 < left.Length
                && char.ToLowerInvariant(left[firstDifference]) == char.ToLowerInvariant(right[firstDifference + 1])
                && char.ToLowerInvariant(left[firstDifference + 1]) == char.ToLowerInvariant(right[firstDifference]);
        }

        /* One is longer: walk both, allowing a single skip in the longer one. */
        var shorter = left.Length < right.Length ? left : right;
        var longer = left.Length < right.Length ? right : left;

        var shortIndex = 0;
        var longIndex = 0;
        var skipped = false;

        while (shortIndex < shorter.Length && longIndex < longer.Length)
        {
            if (char.ToLowerInvariant(shorter[shortIndex]) == char.ToLowerInvariant(longer[longIndex]))
            {
                shortIndex++;
                longIndex++;
                continue;
            }

            if (skipped)
            {
                return false;
            }

            skipped = true;
            longIndex++;
        }

        return true;
    }

    /// <summary>
    /// The tool the request names, from the server's registered collection (the list <c>tools/list</c> is built from), so the schema the
    /// guard checks is the one the caller was shown. Null when the server does not know the name: the SDK owns that error.
    /// </summary>
    private static McpServerTool? FindTool(RequestContext<CallToolRequestParams> request)
    {
        var name = request.Params?.Name;
        if (string.IsNullOrEmpty(name))
        {
            return null;
        }

        var tools = request.Server?.ServerOptions?.ToolCollection;
        if (tools is null)
        {
            return null;
        }

        return tools.TryGetPrimitive(name!, out var tool) ? tool : null;
    }
}
