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

namespace PerformanceMonitor.Common.QueryTags;

/// <summary>The session fields a PostgreSQL tag rule can match, as <c>collect.pg_session_states</c> stores them (#12363).</summary>
/// <param name="CommentTags">The tags the collector parsed from the statement comment (<see cref="PgQueryComment.TagsJson"/>), lowercased keys, or null when there are none.</param>
public sealed record PgSessionIdentity(
    string? ApplicationName, string? Username, string? ClientAddr, string? DatabaseName, IReadOnlyDictionary<string, string>? CommentTags = null);

/// <summary>
/// How the query tag rules read on a PostgreSQL target (#12363). The rule syntax is the SQL Server one: an <c>application</c> rule
/// matches <c>application_name</c>, <c>login</c> the session user, <c>host</c> the client address and <c>database</c> the database
/// name. A <c>comment</c> rule matches a tag the application wrote into the statement comment, <c>key=value</c> or <c>key</c> alone, as the
/// collector parsed and stored it. A rule field with no PostgreSQL meaning (<c>object</c>, a SQL Server object, and <c>text</c> and <c>text_tag</c>, which read
/// statement text the session samples do not hold) does not apply to a PostgreSQL target, and says so rather than matching nothing.
/// </summary>
public static class PgQueryTagRules
{
    /// <summary>Whether <paramref name="field"/> has a PostgreSQL meaning over the stored session samples.</summary>
    public static bool AppliesToPostgres(QueryTagRuleField field) =>
        field is QueryTagRuleField.Application or QueryTagRuleField.Login or QueryTagRuleField.Host or QueryTagRuleField.Database or QueryTagRuleField.Comment;

    /// <summary>The <c>pg_session_states</c> column a rule field reads, or null when the field has no PostgreSQL meaning or reads the parsed comment tags (<c>comment_tags</c>).</summary>
    public static string? SessionColumn(QueryTagRuleField field) => field switch
    {
        QueryTagRuleField.Application => "application_name",
        QueryTagRuleField.Login => "username",
        QueryTagRuleField.Host => "client_addr",
        QueryTagRuleField.Database => "database_name",
        _ => null,
    };

    /// <summary>Why <paramref name="field"/> does not apply to a PostgreSQL target, or null when it does.</summary>
    public static string? NotApplicableReason(QueryTagRuleField field) => field switch
    {
        QueryTagRuleField.Object => "The object field names a SQL Server object (database.schema.name), which a PostgreSQL target does not have, so this rule does not apply to PostgreSQL targets.",
        QueryTagRuleField.Text => "The text field matches statement text, and the PostgreSQL session samples hold no statement text, so this rule does not apply to PostgreSQL targets.",
        QueryTagRuleField.TextTag => "The text_tag field reads a tag comment in statement text, and the PostgreSQL session samples hold no statement text, so this rule does not apply to PostgreSQL targets.",
        _ => null,
    };

    /// <summary>
    /// The tag of one session identity: the first applicable rule by (priority, id) that matches, whole-value and ignoring case, among
    /// the enabled valid rules for <paramref name="serverId"/> (its own and the every-server ones). Null when no rule matches.
    /// </summary>
    public static long? Resolve(int serverId, PgSessionIdentity identity, IReadOnlyList<QueryTagRule> rules) =>
        Winner(serverId, identity, rules)?.TagId;

    /// <summary>
    /// The rule that tags one session identity, by the same order as <see cref="Resolve"/>, or null when none matches. The dry run
    /// counts by rule (#12363): two rules that carry the same tag are still two rules, and only the winner takes the identity.
    /// </summary>
    public static QueryTagRule? Winner(int serverId, PgSessionIdentity identity, IReadOnlyList<QueryTagRule> rules)
    {
        ArgumentNullException.ThrowIfNull(identity);
        ArgumentNullException.ThrowIfNull(rules);
        foreach (var rule in rules
                     .Where(r => r.Enabled
                                 && r.TagId is not null
                                 && AppliesToPostgres(r.Field)
                                 && (r.ServerId is null || r.ServerId == serverId)
                                 && QueryTagRuleValidator.Validate(r) == QueryTagRuleError.None)
                     .OrderBy(r => r.Priority)
                     .ThenBy(r => r.Id))
        {
            if (rule.Field == QueryTagRuleField.Comment)
            {
                if (PgQueryComment.Matches(rule.Pattern, identity.CommentTags, out _))
                {
                    return rule;
                }

                continue;
            }

            var value = rule.Field switch
            {
                QueryTagRuleField.Application => identity.ApplicationName,
                QueryTagRuleField.Login => identity.Username,
                QueryTagRuleField.Host => identity.ClientAddr,
                _ => identity.DatabaseName,
            };
            if (QueryTagPattern.MatchesWhole(rule.Pattern, value))
            {
                return rule;
            }
        }

        return null;
    }
}
