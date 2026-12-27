/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Common.QueryTags;
using PerformanceMonitor.Common.Tags;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>The result of one window write. <c>Message</c> is what to show.</summary>
/// <param name="ListChanged">Refused because the row on screen is not the stored one, so the list must be read again.</param>
public sealed record QueryTagOutcome(bool Ok, string Message, bool ListChanged = false);

/// <summary>A node of the query-tag tree with its 0-based depth.</summary>
public sealed record QueryTagTreeItem(QueryTagRow Tag, int Depth, IReadOnlyList<QueryTagTreeItem> Children);

/// <summary>What the rule form holds. <c>TagId</c> is ignored for <c>text_tag</c>; <c>ServerId</c> null is every server.</summary>
public sealed record QueryTagRuleForm(QueryTagRuleField Field, string? Pattern, int? TagId, int Priority, bool Enabled, int? ServerId);

/// <summary>
/// The logic of the Manage Query Tags window (#12805), with no WPF so tests can drive it. The checks and sentences are the ones
/// the web page and the query-tag tools use: the store validates the tree, and the rule, key and server checks sit here.
/// A read-only login writes nothing.
/// </summary>
public sealed class ManageQueryTagsModel
{
    public const string ReadOnlyNote = "This is a read-only login: query tags can be viewed, not changed.";
    public const string CreatedBy = "viewer";
    public const string TextTagNote = "A text_tag rule reads the tag name from a /* tag:NAME */ comment in the query text.";
    public const string CommentNote = "PostgreSQL servers only. The pattern is key=value or key, read from the statement comment.";

    private const string TextTagPattern = "/* tag:NAME */";
    private const int MaxSamples = 25;
    private const int MaxHeldSamples = 5;
    private const int TestSightingRows = 10000;
    private const int WindowHours = 168;

    private readonly QueryTagStore _tags;
    private readonly QueryTagRuleStore _rules;

    public bool ReadOnly { get; }

    public ManageQueryTagsModel(NpgsqlDataSource dataSource, int commandTimeoutSeconds, bool readOnly)
    {
        _tags = new QueryTagStore(dataSource, commandTimeoutSeconds);
        _rules = new QueryTagRuleStore(dataSource, commandTimeoutSeconds);
        ReadOnly = readOnly;
    }

    public Task<QueryTagSnapshot> ReadSnapshotAsync() => _tags.ReadSnapshotAsync();

    public Task<IReadOnlyList<QueryTagRuleRow>> ReadRulesAsync() => _rules.ListRulesAsync();

    public static IReadOnlyList<QueryTagTreeItem> BuildTree(IReadOnlyList<QueryTagRow> tags)
    {
        QueryTagTreeItem Build(QueryTagRow tag, int depth) => new(
            tag, depth,
            tags.Where(c => c.ParentId == tag.Id).OrderBy(c => c.Name, StringComparer.OrdinalIgnoreCase)
                .Select(c => Build(c, depth + 1)).ToList());
        var ids = tags.Select(t => t.Id).ToHashSet();
        return tags.Where(t => t.ParentId is null || !ids.Contains(t.ParentId.Value))
            .OrderBy(t => t.Name, StringComparer.OrdinalIgnoreCase)
            .Select(t => Build(t, 0)).ToList();
    }

    /// <summary>What a tag's name is followed by in the tree, as the web page shows it. <paramref name="rules"/> is null when they could not be read.</summary>
    public static string CountsSuffix(int tagId, IReadOnlyList<QueryTagAssignmentRow> assignments, IReadOnlyList<QueryTagRuleRow>? rules) =>
        $" ({assignments.Count(a => a.TagId == tagId)} hand" + (rules is null ? ")" : $", {CountText.Plural(rules.Count(r => r.TagId == tagId), "rule")})");

    public static string MapLine(QueryTagState state) =>
        state.BuiltVersion >= state.RulesVersion
            ? "Query tags are up to date."
            : "Query tags are catching up with your latest rule changes.";

    /// <summary>The two versions behind <see cref="MapLine"/>, for its tooltip.</summary>
    public static string MapDetail(QueryTagState state) =>
        string.Create(CultureInfo.InvariantCulture, $"Rules version {state.RulesVersion}, built version {state.BuiltVersion}");

    public static string KeyText(QueryTagAssignmentRow a) =>
        a.Kind == "hash" ? a.QueryHash ?? string.Empty : $"{a.DatabaseName}.{a.SchemaName}.{a.ObjectName}";

    private async Task<QueryTagOutcome> RunAsync(Func<Task<QueryTagOutcome>> write)
    {
        if (ReadOnly)
        {
            return new QueryTagOutcome(false, ReadOnlyNote);
        }

        try
        {
            return await write();
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.InsufficientPrivilege)
        {
            return new QueryTagOutcome(false, ReadOnlyNote);
        }
    }

    private static QueryTagOutcome Refused(string message) => new(false, message);

    private static QueryTagOutcome FromWrite(QueryTagWriteResult result, string done) => result switch
    {
        QueryTagWriteResult.Ok => new QueryTagOutcome(true, done),
        QueryTagWriteResult.Refused r => Refused(r.Message),
        QueryTagWriteResult.Conflict c => Refused(c.Message),
        QueryTagWriteResult.NotFound n => Refused(n.Message),
        _ => Refused("The write returned an unexpected result."),
    };

    public Task<QueryTagOutcome> CreateTagAsync(string name, int? parentId) =>
        RunAsync(async () => FromWrite(await _tags.CreateAsync(name, parentId, null), "Tag created."));

    private Task<QueryTagOutcome> EditTagAsync(int tagId, TagTreeEdit edit) =>
        RunAsync(async () => FromWrite(await _tags.UpdateAsync(tagId, edit), "Tag updated."));

    public Task<QueryTagOutcome> RenameTagAsync(int tagId, string name) =>
        EditTagAsync(tagId, new TagTreeEdit(true, name, false, null, false, null));

    public Task<QueryTagOutcome> RecolourTagAsync(int tagId, string? colour) =>
        EditTagAsync(tagId, new TagTreeEdit(false, null, true, colour, false, null));

    public Task<QueryTagOutcome> MoveTagAsync(int tagId, int? newParentId) =>
        EditTagAsync(tagId, new TagTreeEdit(false, null, false, null, true, newParentId));

    /// <summary>Deletes a tag. Without <paramref name="confirm"/>, a tag with children, assignments or rules is kept and the
    /// outcome's <c>Impact</c> counts them.</summary>
    public async Task<(QueryTagOutcome Outcome, QueryTagDeleteImpact? Impact)> DeleteTagAsync(int tagId, bool confirm)
    {
        QueryTagDeleteImpact? impact = null;
        var outcome = await RunAsync(async () =>
        {
            var result = await _tags.DeleteAsync(tagId, confirm);
            if (result is QueryTagWriteResult.ConfirmRequired needed)
            {
                impact = needed.Impact;
                return Refused(DescribeImpact(needed.Impact));
            }

            return result is QueryTagWriteResult.NotFound
                ? new QueryTagOutcome(true, "That tag was already gone.")
                : FromWrite(result, "Tag deleted.");
        });
        return (outcome, impact);
    }

    public static string DescribeImpact(QueryTagDeleteImpact impact) =>
        $"{CountText.Plural(impact.ChildTags, "child tag")}, {CountText.Plural(impact.Assignments, "hand assignment")}, {CountText.Plural(impact.Rules, "rule")} would go with it. Nothing has been deleted yet.";

    public Task<QueryTagOutcome> AssignAsync(
        int tagId, string kind, string? hash, string? database, string? schema, string? name, int? serverId, string? queryId) =>
        RunAsync(async () =>
        {
            long? id = null;
            if (!string.IsNullOrWhiteSpace(queryId))
            {
                if (!long.TryParse(queryId.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsedId))
                {
                    return Refused("Query id must be a whole number.");
                }

                id = parsedId;
            }

            var parts = QueryTagKeyParser.TryParse(kind, hash, database, schema, name, serverId, true, out var problem);
            if (parts is null)
            {
                return Refused(problem!.Message);
            }

            var snapshot = await _tags.ReadSnapshotAsync();
            if (TagTreeRules.CheckDelete(QueryTagStore.Nodes(snapshot.Tags), tagId) is { } gone)
            {
                return Refused(gone.Message);
            }

            if (parts.ServerId is int server && !(await _tags.FindRegisteredServerIdsAsync(new[] { server })).Contains(server))
            {
                return Refused(UnknownServer(server));
            }

            var key = new QueryTagKey(parts.Kind, parts.ServerId, parts.Hash, parts.Database, parts.Schema, parts.Name);
            var result = await _tags.AssignAsync(tagId, key, id, CreatedBy);
            return result.Outcome switch
            {
                QueryTagAssignOutcome.TagGone => Refused($"Tag {tagId} is no longer in the store: it was deleted concurrently."),
                QueryTagAssignOutcome.Added => new QueryTagOutcome(true, "Assignment saved."),
                QueryTagAssignOutcome.Replaced => new QueryTagOutcome(true, "Assignment moved to this tag."),
                _ => new QueryTagOutcome(true, "No change."),
            };
        });

    public Task<QueryTagOutcome> UnassignAsync(QueryTagAssignmentRow row) =>
        RunAsync(async () =>
        {
            var (removed, changed) = await _tags.UnassignShownAsync(row);
            if (changed)
            {
                return new QueryTagOutcome(false, "This assignment changed since the list was read. Nothing was removed.", ListChanged: true);
            }

            return new QueryTagOutcome(true, removed is null ? "That assignment was already gone." : "Assignment removed.");
        });

    private static string UnknownServer(int serverId) =>
        string.Create(CultureInfo.InvariantCulture, $"Server id {serverId} is not a monitored server. Nothing was written.");

    private static string RuleErrorText(QueryTagRuleError error) => error switch
    {
        QueryTagRuleError.EmptyPattern => "The pattern is empty. Give 1-400 characters; * is the only wildcard.",
        QueryTagRuleError.PatternTooLong => string.Create(CultureInfo.InvariantCulture, $"The pattern is longer than {QueryTagLimits.MaxPatternLength} characters."),
        QueryTagRuleError.TextTagNamesTag => "A text_tag rule reads its tag from the query text, so it must not have a tag_id.",
        QueryTagRuleError.TagMissing => "This field needs a tag_id: the tag the rule applies. Only text_tag takes none.",
        QueryTagRuleError.TraceKeyNotKept => "The collector does not keep per-request trace keys (traceparent, tracestate), so a comment rule naming one would never match. Nothing was written.",
        _ => "The rule is not valid.",
    };

    private const string CommentIsPostgresOnly =
        "The comment field matches a tag parsed from a PostgreSQL statement comment, so it applies to PostgreSQL servers only. Nothing was written.";

    private static QueryTagRule Draft(QueryTagRuleForm f, long id) =>
        new(id, f.Field, f.Field == QueryTagRuleField.TextTag ? TextTagPattern : f.Pattern, f.Priority, f.Enabled,
            f.Field == QueryTagRuleField.TextTag ? null : f.TagId, f.ServerId);

    /// <summary>The shared validation, then the references: null when the rule may be saved, else why not.</summary>
    private async Task<string?> CheckRuleAsync(QueryTagRule rule, bool checkTag, bool checkServer)
    {
        var error = QueryTagRuleValidator.Validate(rule);
        if (error != QueryTagRuleError.None)
        {
            return RuleErrorText(error);
        }

        if (checkTag && rule.TagId is long tag && !(await _rules.ReadTagsAsync()).Any(t => t.Id == tag))
        {
            return string.Create(CultureInfo.InvariantCulture, $"Tag {tag} does not exist. Nothing was written.");
        }

        if (rule.ServerId is int server)
        {
            if (checkServer && !(await _rules.FindRegisteredServerIdsAsync(new[] { server })).Contains(server))
            {
                return UnknownServer(server);
            }

            /* A removed server has no engine to read, and a rule already saved for it can still be edited (#12805). */
            if (checkServer && rule.Field == QueryTagRuleField.Comment && !MonitoredEngineKind.IsPostgres(await _rules.ReadEngineKindAsync(server)))
            {
                return CommentIsPostgresOnly;
            }
        }

        return null;
    }

    public Task<QueryTagOutcome> AddRuleAsync(QueryTagRuleForm form) =>
        RunAsync(async () =>
        {
            var rule = Draft(form, 0);
            if (await CheckRuleAsync(rule, true, true) is { } refusal)
            {
                return Refused(refusal);
            }

            await _rules.InsertRuleAsync(rule.Field, rule.Pattern!, rule.Priority, rule.Enabled, (int?)rule.TagId, rule.ServerId, CreatedBy);
            return new QueryTagOutcome(true, "Rule created.");
        });

    /// <summary>Saves only the fields that differ from <paramref name="original"/>; a rule's field cannot change. Refused when the
    /// id now belongs to another rule.</summary>
    public Task<QueryTagOutcome> UpdateRuleAsync(QueryTagRuleRow original, QueryTagRuleForm form) =>
        RunAsync(async () =>
        {
            var textTag = original.Field == QueryTagRuleField.TextTag;
            var edit = new QueryTagRuleEdit(
                !textTag && !string.Equals(form.Pattern ?? string.Empty, original.Pattern, StringComparison.Ordinal), form.Pattern ?? string.Empty,
                form.Priority != original.Priority, form.Priority,
                form.Enabled != original.Enabled, form.Enabled,
                !textTag && form.TagId != original.TagId, form.TagId,
                form.ServerId != original.ServerId, form.ServerId);
            return await ApplyEditAsync(original.Id, edit, "Rule updated.", original);
        });

    public Task<QueryTagOutcome> SetRuleEnabledAsync(long ruleId, bool enabled) =>
        RunAsync(() => ApplyEditAsync(
            ruleId, new QueryTagRuleEdit(false, null, false, 0, true, enabled, false, null, false, null), "Rule updated."));

    private async Task<QueryTagOutcome> ApplyEditAsync(long ruleId, QueryTagRuleEdit edit, string done, QueryTagRuleRow? opened = null)
    {
        // The store runs this check on the row it reads under the rule lock. An untouched tag or server is not re-checked.
        var result = await _rules.UpdateRuleAsync<string>(ruleId, edit, async current =>
        {
            if (opened is not null && (current.CreatedAt != opened.CreatedAt || current.Field != opened.Field))
            {
                return "This rule changed since you opened it.";
            }

            var after = edit.ApplyTo(current);
            return await CheckRuleAsync(
                after.ToRule(),
                edit.HasTagId && after.TagId != current.TagId,
                edit.HasServerId && after.ServerId != current.ServerId);
        });

        return result.Outcome switch
        {
            QueryTagRuleUpdateOutcome.NotFound => Refused("That rule was already gone."),
            QueryTagRuleUpdateOutcome.Refused => Refused(result.Refusal!),
            QueryTagRuleUpdateOutcome.Unchanged => new QueryTagOutcome(true, "No change."),
            _ => new QueryTagOutcome(true, done),
        };
    }

    public Task<QueryTagOutcome> DeleteRuleAsync(long ruleId) =>
        RunAsync(async () => await _rules.DeleteRuleAsync(ruleId)
            ? new QueryTagOutcome(true, "Rule deleted.")
            : new QueryTagOutcome(true, "That rule was already gone."));

    /// <summary>
    /// The Test button: a dry run that writes nothing, by the same matcher and the same counting as <c>test_query_tag_rule</c>.
    /// A PostgreSQL server is tested against its session samples, and a rule for every server against both.
    /// </summary>
    public async Task<string> TestRuleAsync(QueryTagRuleForm form, long? editingRuleId)
    {
        var testRule = Draft(form with { Enabled = true }, editingRuleId ?? long.MaxValue);
        if (await CheckRuleAsync(testRule with { ServerId = null }, true, false) is { } refusal)
        {
            return refusal;
        }

        var saved = await _rules.ListRulesAsync();
        var competing = saved.Where(r => r.Id != testRule.Id).Select(r => r.ToRule()).ToList();
        var withTest = competing.Append(testRule).ToList();
        if (form.ServerId is int sid)
        {
            if (!(await _rules.FindRegisteredServerIdsAsync(new[] { sid })).Contains(sid))
            {
                return UnknownServer(sid);
            }

            if (MonitoredEngineKind.IsPostgres(await _rules.ReadEngineKindAsync(sid)))
            {
                return await TestOnPostgresAsync(testRule, withTest, new[] { sid });
            }

            return testRule.Field == QueryTagRuleField.Comment
                ? CommentIsPostgresOnly
                : await TestOnSqlServerAsync(form, testRule, withTest);
        }

        var (postgres, anySqlServer) = await _rules.ReadServersByEngineAsync();
        if (postgres.Count == 0)
        {
            return testRule.Field == QueryTagRuleField.Comment
                ? CommentIsPostgresOnly
                : await TestOnSqlServerAsync(form, testRule, withTest);
        }

        if (testRule.Field == QueryTagRuleField.Comment || !anySqlServer)
        {
            return await TestOnPostgresAsync(testRule, withTest, postgres);
        }

        var sqlServerPart = await TestOnSqlServerAsync(form, testRule, withTest);
        var postgresPart = await TestOnPostgresAsync(testRule, withTest, postgres);
        return string.Join(Environment.NewLine, "SQL Server:", sqlServerPart, string.Empty, "PostgreSQL:", postgresPart);
    }

    private async Task<string> TestOnSqlServerAsync(QueryTagRuleForm form, QueryTagRule testRule, IReadOnlyList<QueryTagRule> withTest)
    {
        var alone = new[] { testRule };
        var fetched = await _rules.ReadSightingsAsync(form.ServerId, DateTimeOffset.UtcNow.AddHours(-WindowHours), TestSightingRows + 1);
        var truncated = fetched.Count > TestSightingRows;
        IReadOnlyList<QueryTagSightingRow> rows = fetched;
        if (truncated)
        {
            // The key the cut lands in is left out, so no key is resolved from part of its sightings.
            var edge = fetched[TestSightingRows];
            rows = fetched.Take(TestSightingRows)
                .Where(r => !(r.ServerId == edge.ServerId && r.KeyKind == edge.KeyKind && r.Key == edge.Key)).ToList();
        }

        var assignments = await _rules.ReadAssignmentsAsync();
        var names = new Dictionary<string, long>(StringComparer.OrdinalIgnoreCase);
        var tags = await _rules.ReadTagsAsync();
        foreach (var t in tags)
        {
            names.TryAdd(t.Name, t.Id);
        }

        var none = Array.Empty<QueryTagHandAssignment>();
        int keys = 0, matched = 0, wouldTag = 0, heldByAssignment = 0, heldByRule = 0;
        var tagged = new List<string>();
        var held = new List<string>();
        foreach (var group in rows.GroupBy(r => (r.ServerId, r.KeyKind, r.Key)))
        {
            keys++;
            var sightings = group.Select(QueryTagRuleStore.ToSighting).ToList();
            var hit = QueryTagResolver.Resolve(group.Key.ServerId, sightings, none, alone, names);
            if (!hit.HasTag)
            {
                continue;
            }

            matched++;
            var full = QueryTagResolver.Resolve(group.Key.ServerId, sightings, assignments, withTest, names);
            var field = hit.MatchedField is QueryTagRuleField f ? QueryTagRuleStore.FieldName(f) : null;
            var text = $"{group.Key.Key} ({field} = {hit.MatchedValue})";
            if (full.Source == QueryTagSource.Rule && full.RuleId == testRule.Id)
            {
                wouldTag++;
                tagged.Add("would_tag: " + text);
                continue;
            }

            string outcome;
            if (full.Source == QueryTagSource.Rule)
            {
                heldByRule++;
                outcome = "held_by_rule";
            }
            else
            {
                heldByAssignment++;
                outcome = full.Source == QueryTagSource.HandHash ? "held_by_hand_hash" : "held_by_hand_object";
            }

            var holder = tags.FirstOrDefault(t => t.Id == full.TagId)?.Name;
            held.Add($"{outcome}: {text}" + (holder is null ? string.Empty : " held by " + holder));
        }

        if (keys == 0 && !truncated)
        {
            return "No query sightings in the window, so no query was tested. Sightings are recorded by the collectors as they see queries.";
        }

        // Up to MaxHeldSamples slots go to held keys: they answer why the rule will not take effect.
        var taggedShown = Math.Min(tagged.Count, MaxSamples - Math.Min(held.Count, MaxHeldSamples));
        var lines = new List<string>
        {
            "Nothing was written. Saving the rule changes the tag map on the next collector pass."
                + (truncated ? string.Create(CultureInfo.InvariantCulture, $" The newest {TestSightingRows:N0} sighting rows were read; the counts are of those.") : string.Empty),
            $"{CountText.Plural(keys, "key")} examined, {matched} matched: {wouldTag} would be tagged, {heldByAssignment} held by a hand assignment, {heldByRule} held by a higher rule.",
        };
        lines.AddRange(tagged.Take(taggedShown));
        lines.AddRange(held.Take(MaxSamples - taggedShown));
        return string.Join(Environment.NewLine, lines);
    }

    private async Task<string> TestOnPostgresAsync(QueryTagRule testRule, IReadOnlyList<QueryTagRule> withTest, IReadOnlyCollection<int> serverIds)
    {
        if (PgQueryTagRules.NotApplicableReason(testRule.Field) is { } reason)
        {
            return reason + " Nothing was tested.";
        }

        var until = DateTime.UtcNow;
        IReadOnlyList<(int ServerId, PgSessionIdentity Identity, long Samples)> identities;
        try
        {
            identities = await _rules.ReadPgSessionIdentitiesAsync(serverIds, until.AddHours(-WindowHours), until);
        }
        catch (NpgsqlException ex) when (ex.InnerException is TimeoutException)
        {
            return $"Not tested: reading {CountText.Plural(serverIds.Count, "PostgreSQL server")} took too long."
                + (serverIds.Count > 1 ? " Pick one server to test it." : string.Empty);
        }

        if (identities.Count == 0)
        {
            return "No active session samples in the window, so no session was tested.";
        }

        long matched = 0, samples = 0, wouldTag = 0;
        var shown = new List<string>();
        foreach (var (serverId, identity, count) in identities)
        {
            if (PgQueryTagRules.Winner(serverId, identity, new[] { testRule }) is null)
            {
                continue;
            }

            matched++;
            samples += count;
            var wins = PgQueryTagRules.Winner(serverId, identity, withTest)?.Id == testRule.Id;
            if (wins)
            {
                wouldTag++;
            }

            if (shown.Count < MaxSamples)
            {
                shown.Add(string.Create(
                    CultureInfo.InvariantCulture,
                    $"{(wins ? "would_tag" : "held_by_higher_rule")}: {identity.ApplicationName} / {identity.Username} / {identity.ClientAddr} / {identity.DatabaseName} ({count} samples)"));
            }
        }

        var lines = new List<string>
        {
            "Nothing was written. Saving the rule changes how the next get_resource_use_by_tag counts the PostgreSQL sessions.",
            string.Create(CultureInfo.InvariantCulture, $"{identities.Count} session identities examined, {matched} matched ({samples} samples): {wouldTag} would be tagged, {matched - wouldTag} held by a higher rule."),
        };
        lines.AddRange(shown);
        return string.Join(Environment.NewLine, lines);
    }
}
