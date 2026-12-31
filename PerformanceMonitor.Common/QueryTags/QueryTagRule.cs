/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Common.QueryTags;

/// <summary>
/// What a rule matches on. <see cref="Application"/>, <see cref="Login"/>, <see cref="Host"/>,
/// <see cref="Database"/> and <see cref="Object"/> match the whole value. <see cref="Text"/> matches anywhere in the
/// first <see cref="QueryTagLimits.TextSampleCap"/> characters of the query text. <see cref="TextTag"/> reads a
/// <c>/* tag:NAME */</c> or <c>-- tag:NAME</c> comment there and uses NAME as the tag.
/// </summary>
public enum QueryTagRuleField
{
    Application = 0,
    Login = 1,
    Host = 2,
    Database = 3,
#pragma warning disable CA1720 // the stored value name is "object"
    Object = 4,
#pragma warning restore CA1720
    Text = 5,
    TextTag = 6,
    /// <summary>A tag a PostgreSQL application wrote into a statement comment (#12363): pattern <c>key=value</c> or <c>key</c> alone. PostgreSQL targets only.</summary>
    Comment = 7,
}

/// <summary>
/// A tag rule. A pattern ignores case and <c>*</c> is its only wildcard, never a regular expression.
/// A <see cref="QueryTagRuleField.TextTag"/> rule carries no <paramref name="TagId"/>.
/// </summary>
/// <param name="Id">The rule id, the tie-break between equal priorities (lower wins).</param>
/// <param name="Field">What the rule matches on.</param>
/// <param name="Pattern">The pattern. Unused by a <see cref="QueryTagRuleField.TextTag"/> rule.</param>
/// <param name="Priority">Lower runs first.</param>
/// <param name="Enabled">A disabled rule never matches.</param>
/// <param name="TagId">The tag the rule applies, or null for a <see cref="QueryTagRuleField.TextTag"/> rule.</param>
/// <param name="ServerId">The one server the rule applies to, or null for every server.</param>
public sealed record QueryTagRule(
    long Id,
    QueryTagRuleField Field,
    string? Pattern,
    int Priority,
    bool Enabled,
    long? TagId,
    int? ServerId = null);

/// <summary>
/// A tag a user put on one query_hash (<paramref name="Key"/>) or object (<paramref name="ObjectRef"/>). Caller keys cannot be assigned by
/// hand.
/// </summary>
/// <param name="TagId">The tag assigned.</param>
/// <param name="KeyKind">Hash or Object.</param>
/// <param name="Key">The query_hash text, for a hash assignment.</param>
/// <param name="ObjectRef">The object, for an object assignment.</param>
/// <param name="ServerId">The one server it applies to, or null for every server.</param>
public sealed record QueryTagHandAssignment(
    long TagId,
    QueryTagKeyKind KeyKind,
    string? Key = null,
    QueryTagObject? ObjectRef = null,
    int? ServerId = null);

/// <summary>Why a rule is refused. Each reason has its own code.</summary>
public enum QueryTagRuleError
{
    None = 0,
    EmptyPattern = 1,
    PatternTooLong = 2,
    TextTagNamesTag = 3,
    TagMissing = 4,
    /// <summary>A <c>comment</c> rule names <c>traceparent</c> or <c>tracestate</c>, which the collector does not keep (#12363).</summary>
    TraceKeyNotKept = 5,
}

/// <summary>Validates a <see cref="QueryTagRule"/> before a store saves it.</summary>
public static class QueryTagRuleValidator
{
    public static QueryTagRuleError Validate(QueryTagRule rule)
    {
        ArgumentNullException.ThrowIfNull(rule);

        if (rule.Field == QueryTagRuleField.TextTag)
        {
            // A tag-comment rule reads its tag from the text, so it must not name one. Its pattern is unused.
            return rule.TagId is not null ? QueryTagRuleError.TextTagNamesTag : QueryTagRuleError.None;
        }

        if (string.IsNullOrWhiteSpace(rule.Pattern))
        {
            return QueryTagRuleError.EmptyPattern;
        }

        if (rule.Pattern.Length > QueryTagLimits.MaxPatternLength)
        {
            return QueryTagRuleError.PatternTooLong;
        }

        if (rule.Field == QueryTagRuleField.Comment)
        {
            var eq = rule.Pattern.IndexOf('=', StringComparison.Ordinal);
            if (PgQueryComment.IsTraceKey(eq < 0 ? rule.Pattern : rule.Pattern[..eq]))
            {
                return QueryTagRuleError.TraceKeyNotKept;
            }
        }

        return rule.TagId is null ? QueryTagRuleError.TagMissing : QueryTagRuleError.None;
    }

    /// <summary>The refusal as the desktop windows show it. The MCP tools word their own, which name parameters.</summary>
    public static string ScreenText(QueryTagRuleError error) => error switch
    {
        QueryTagRuleError.EmptyPattern => "The pattern is empty. Give 1-400 characters; * is the only wildcard.",
        QueryTagRuleError.PatternTooLong => string.Create(System.Globalization.CultureInfo.InvariantCulture, $"The pattern is longer than {QueryTagLimits.MaxPatternLength} characters."),
        QueryTagRuleError.TextTagNamesTag => "A text_tag rule reads its tag from the query text, so it cannot have a tag of its own.",
        QueryTagRuleError.TagMissing => "Pick the tag that this rule applies.",
        QueryTagRuleError.TraceKeyNotKept => "The collector does not keep per-request trace keys (traceparent, tracestate), so a comment rule naming one would never match. Nothing was written.",
        _ => "The rule is not valid.",
    };
}
