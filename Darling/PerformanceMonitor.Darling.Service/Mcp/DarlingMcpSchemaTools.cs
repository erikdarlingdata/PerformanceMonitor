/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #7643: the three reads over the schema history the <c>schema_objects</c> collector keeps (<c>get_object_definition</c>,
/// <c>get_schema_changes</c>, <c>find_schema_objects</c>), served from the store. Available to every role: expression text is under keys
/// <see cref="McpDataDetailKeys"/> masks. An availability group's history is the group's whichever replica is named
/// (<see cref="SchemaHistoryKeyResolver"/>, <c>resolved_from_ag</c>). Lists are fetched at one past their limit, an out-of-range value is
/// refused and never clamped, and page counts are named <c>*_returned</c>.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpSchemaTools
{
    public const int DefaultColumnLimit = 200;
    public const int MaxColumnLimit = 1000;
    public const int DefaultChangesLimit = 50;
    public const int MaxChangesLimit = 100;
    public const int DefaultFindLimit = 50;
    public const int MaxFindLimit = 100;
    public const int MinTextLength = 3;

    /// <summary>
    /// The most of a view's text get_object_definition returns, measured as the JSON it serializes to: a quarter of the response
    /// budget. The default encoder writes every non-ASCII character as a six-byte <c>\uXXXX</c>, so a character count would not bound it.
    /// </summary>
    public const int MaxViewDefinitionJsonBytes = McpResponseBudget.DefaultBytes / 4;

    /// <summary>
    /// How much of <paramref name="text"/> fits <see cref="MaxViewDefinitionJsonBytes"/> once serialized, cut back to a text-element boundary so a
    /// surrogate pair or combining sequence is never split (REVIEW-TRAPS #3625). Every character costs at least one byte, so the search stops at the limit.
    /// </summary>
    internal static int ViewTextCutLength(string text)
    {
        static int JsonBytes(string value) => Encoding.UTF8.GetByteCount(JsonSerializer.Serialize(value, McpHelpers.JsonOptions));

        if (text.Length <= MaxViewDefinitionJsonBytes && JsonBytes(text) <= MaxViewDefinitionJsonBytes)
        {
            return text.Length;
        }

        var low = 0;
        var high = Math.Min(text.Length, MaxViewDefinitionJsonBytes);
        while (low < high)
        {
            var middle = (low + high + 1) / 2;
            if (JsonBytes(text[..middle]) <= MaxViewDefinitionJsonBytes)
            {
                low = middle;
            }
            else
            {
                high = middle - 1;
            }
        }

        return McpHelpers.TextElementCutLength(text, low);
    }

    /// <summary>The time a definition text search may run: 4 s, as <c>find_queries_by_text</c> gives each source.</summary>
    public const int BudgetMilliseconds = DarlingMcpFindQueriesByTextTools.BudgetMilliseconds;

    private const string NotCollectedMessage =
        "Schema history has not been collected for this server: the schema_objects collector has never run for it. It is off by default; " +
        "turn it on with enable_collector (collector schema_objects) and read again after its first pass.";

    /// <summary>
    /// The answer to a read that found nothing (#7643): <c>not_collected</c> for a PostgreSQL target, the plain "never ran" answer when no state row
    /// exists, <c>not_collected</c> for a named database no pass ever read, then for a change list with no running session, <c>not_collected</c> when
    /// the collector is switched off in the schedule, else <c>precondition</c>. Null when none applies.
    /// </summary>
    private static async Task<string?> MissStatusAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, SchemaHistoryResolution resolution, bool changeList, CancellationToken cancellationToken)
    {
        if (await DarlingEngineCapability.NotCollectedStatusAsync(postgres, serverId, serverName, SchemaObjectsCollector.Instance.Name, cancellationToken) is { } engine)
        {
            return engine;
        }

        if (!resolution.Collected)
        {
            return McpHelpers.Status("not_collected", NotCollectedMessage);
        }

        if (resolution.DatabaseUntracked)
        {
            return McpHelpers.Status(
                "not_collected",
                $"No schema pass has read {resolution.Database} on {serverName}: only writable databases in the schema_objects collector's database scope are "
                + "tracked, so a secondary, read-only, restoring, standby or snapshot database, an excluded one, one outside the scope, or one not reached yet has no history.");
        }

        if (changeList && resolution.SessionNotRunning)
        {
            /* The disabled-collector drop clears the session record, which reads the same as a session that could not start. A collector
               the schedule has switched off is not a missing grant: it is off. */
            var schedule = await DarlingDataReader.ReadScheduleOverridesAsync(postgres, serverId, cancellationToken);
            if (!StoreConfigProvider.ResolveSchedule(SchemaObjectsCollector.Instance.Name, serverId, schedule).Enabled)
            {
                return McpHelpers.Status(
                    "not_collected",
                    $"The schema_objects collector is switched off in {serverName}'s collector schedule (get_collector_schedules shows it), so schema history "
                    + "is no longer recorded and an empty list says nothing about recent changes. Turn it on with enable_collector (collector schema_objects).");
            }

            return McpHelpers.Status(
                "precondition",
                $"The schema-changes session was not running when the last schema pass ran on {serverName}, so changes are seen only by a full read "
                + "(run_collectors_now) and this list can be empty though objects changed. The collector's note in get_collection_health says why, "
                + "for example a missing ALTER ANY EVENT SESSION grant.");
        }

        return null;
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_object_definition"), Description(
        "Gets the stored definition of one table or view of a database, from the schema history: its columns, indexes, constraints and triggers, the times of the version shown, versions_kept and history_starts_at. object_name is 'schema.name', or a bare name when only one object has it. Without as_of it is the current version (a dropped object answers with its last definition and dropped_at); with as_of it is the version that held at that instant, and an as_of before the history starts answers with the oldest version and a note (status empty when the oldest kept version is its creation). Columns are paged (column_offset, column_limit) and cut to the response budget; columns_returned and next_column_offset say what is left. indexes_left_out, constraints_left_out and triggers_left_out count what the budget cut, and column_offset at column_count lists them all. A view's text past 8 KB of JSON is cut on a character boundary, with view_definition_truncated and view_definition_length. A database of an availability group answers from the group's history whichever replica server_name names (resolved_from_ag). Expression text (check_definition, computed_definition, default_definition, filter_definition, view_definition) is masked by mcp.dataDetail; names, types and structure are not. status not_collected: the schema_objects collector has never run for the server, cannot run on its engine, or never read the named database. Each column carries selectivity and the table carries column_combinations (leading column combinations of a statistic): distinct_estimate, rows_per_value and selectivity from the statistics density vectors the opt-in column_stats collector reads, numbers only, with unique only from a unique index or constraint covering exactly those columns; selectivity_status says whether they are current, unfinished (the last refresh did not finish; selectivity_checked_at is the last full read), not_collected, not_read_yet, not_read (no SELECT grant for a database outside the collector's own list), a precondition with the grant, current_only (an as_of before the stored read shows no numbers), or unavailable (the store read failed; the definition is still returned). Where column_stats is off for the server, only selectivity_status (not_collected) is added: no per-column selectivity and no column_combinations. stats_updated_at is UTC: exact on SQL Server 2022 and later and on Azure, which report their time zone; on earlier versions it is moved by the server's current UTC offset, so it can be an hour off for a statistic updated on the other side of a daylight saving change.")]
    public static Task<string> GetObjectDefinition(
        NpgsqlDataSource postgres,
        [Description("Database name.")] string database_name,
        [Description("The table or view: 'schema.name', or a bare name when one object has it.")] string object_name,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Optional ISO-8601 UTC instant (2026-08-18T14:30:00Z; 2026-08-18 = 00:00 UTC): the version that held then. Default now (the current version).")] string? as_of = null,
        [Description("Columns to skip, for a wide table. Default 0.")] int column_offset = 0,
        [Description("Columns per page, 1 to 1000. Default 200.")] int column_limit = DefaultColumnLimit,
        CancellationToken cancellationToken = default)
        => ReadObjectDefinition(postgres, server_name, database_name, object_name, as_of, column_offset, column_limit, cancellationToken);

    internal static async Task<string> ReadObjectDefinition(
        NpgsqlDataSource postgres, string? server_name, string? database_name, string? object_name, string? as_of, int column_offset, int column_limit,
        CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(database_name))
        {
            return McpHelpers.Refusal("database_name", "database_name is required: the schema history is kept per database.");
        }

        if (!TryParseName(object_name, out var schema, out var name))
        {
            return McpHelpers.Refusal("object_name", "object_name is required: 'schema.name', or a bare name.");
        }

        if (column_offset < 0)
        {
            return McpHelpers.Refusal("column_offset", $"Invalid column_offset value '{column_offset}'. Must be zero or a positive integer.");
        }

        var limitError = McpHelpers.ValidateTop(column_limit, MaxColumnLimit, "column_limit");
        if (limitError != null) return limitError;

        var asOfError = McpHelpers.ResolveAsOf(as_of, out var windowEnd);
        if (asOfError != null) return asOfError;
        DateTime? at = string.IsNullOrWhiteSpace(as_of) ? null : windowEnd;

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
            var resolution = await SchemaHistoryKeyResolver.ResolveAsync(connection, resolved.ServerId, database_name.Trim(), windowEnd, cancellationToken);
            if (!resolution.Collected)
            {
                await connection.CloseAsync(); // #13139: the next reads take their own connection
                return (await MissStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, resolution, false, cancellationToken))!;
            }

            var key = resolution.Keys[0];
            var database = resolution.Database!;
            var candidates = at is null
                ? await SchemaHistoryReader.FindByNameAsync(connection, key, database, schema, name, null, false, cancellationToken)
                : await SchemaHistoryReader.FindByNameAsync(connection, key, database, schema, name, at, false, cancellationToken);
            if (candidates.Count == 0)
            {
                candidates = await SchemaHistoryReader.FindByNameAsync(connection, key, database, schema, name, null, true, cancellationToken);
            }

            /* Matched ignoring case, as the history is searched; grouped by the exact names, because a case-sensitive database can hold
               dbo.Orders and dbo.orders apart. More than one: the one spelled exactly as asked, else the ask is ambiguous. */
            var lines = candidates.GroupBy(c => (c.Schema, c.Name)).ToList();
            if (lines.Count > 1)
            {
                var exact = lines
                    .Where(g => string.Equals(g.Key.Name, name, StringComparison.Ordinal) && (schema is null || string.Equals(g.Key.Schema, schema, StringComparison.Ordinal)))
                    .ToList();
                if (exact.Count == 1)
                {
                    lines = exact;
                }
            }

            if (lines.Count == 0)
            {
                await connection.CloseAsync(); // #13139: the next reads take their own connection
                return await MissStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, resolution, false, cancellationToken)
                    ?? McpHelpers.Status("empty", $"The schema history of {database} holds no table or view named {object_name!.Trim()}. Only user tables and views of a tracked database are kept, and a version older than the retention is gone.");
            }

            if (lines.Count > 1)
            {
                var names = string.Join(", ", lines.Select(g => g.First().Schema + "." + g.First().Name).OrderBy(n => n, StringComparer.Ordinal));
                return McpHelpers.Refusal("object_name", $"object_name '{object_name!.Trim()}' matches more than one object ({names}). Give 'schema.name'.");
            }

            var chosen = lines[0].OrderByDescending(c => c.VersionId).First();
            var history = await SchemaHistoryReader.ReadHistoryAsync(connection, key, database, chosen.ObjectId, chosen.Schema, chosen.Name, cancellationToken);
            var pick = PickVersion(history, at, out var droppedAt, out var note);
            if (pick is null)
            {
                return McpHelpers.Status("empty", note ?? "No version of the object held at as_of.");
            }

            var loaded = await SchemaHistoryReader.LoadVersionsAsync(connection, [pick.VersionId], cancellationToken);
            var version = loaded[pick.VersionId];
            var definition = version.Definition;
            var columns = definition.Columns.OrderBy(c => c.Ordinal).Skip(column_offset).Take(column_limit + 1).ToList();
            var (page, hasMoreByLimit) = McpHelpers.BoundPage(columns, column_limit);
            var totalColumns = definition.Columns.Count;
            var agName = version.AgName ?? key.AgName;
            await connection.CloseAsync(); // #13139: the next reads take their own connection
            var selectivity = await ColumnSelectivity.ReadOrUnavailableAsync(
                postgres, resolved.ServerId, database_name.Trim(), database, resolution.Keys, definition, at, cancellationToken);
            var combinations = selectivity.View?.Combinations ?? [];

            /* A view's text is not paged like its columns: past a quarter of the response budget, as JSON, it is cut on a text element, and
               the answer says so with its length. */
            var viewText = definition.View?.ViewDefinition;
            var viewTextKeep = viewText is null ? 0 : ViewTextCutLength(viewText);
            var viewTextCut = viewText is not null && viewTextKeep < viewText.Length;

            /* Indexes, constraints and triggers are one sequence, cut from its end when they leave no room for the columns (#13456). */
            var childCount = definition.Indexes.Count + definition.Constraints.Count + definition.Triggers.Count;

            /* n columns, shownCombinations column combinations and shownChildren indexes, constraints and triggers. */
            string Build(int n, int shownCombinations, int shownChildren)
            {
                var shown = page.Take(n).ToList();
                var shownIndexes = Math.Min(shownChildren, definition.Indexes.Count);
                var shownConstraints = Math.Min(shownChildren - shownIndexes, definition.Constraints.Count);
                var shownTriggers = shownChildren - shownIndexes - shownConstraints;
                var childrenCut = shownChildren < childCount;
                var cut = n < page.Count;
                var combinationsCut = selectivity.View is not null && shownCombinations < combinations.Count;
                var more = hasMoreByLimit || cut;
                var answer = JsonSerializer.Serialize(new
                {
                    server = resolved.DisplayName,
                    database_name = version.DatabaseName,
                    ag_name = agName,
                    resolved_from_ag = resolution.ResolvedFromAg,
                    as_of = at is { } t ? Utc(t) : null,
                    state = droppedAt is not null ? "dropped" : at is not null ? "as_of" : "current",
                    dropped_at = droppedAt is { } d ? Utc(d) : null,
                    note,
                    @object = new
                    {
                        schema = definition.Schema,
                        name = definition.Name,
                        type = definition.Type == 'V' ? "view" : "table",
                        object_id = definition.ObjectId,
                    },
                    version = new
                    {
                        change_kind = version.ChangeKind,
                        detected_by = version.DetectedBy,
                        valid_from = Utc(version.ValidFrom),
                        valid_to = version.ValidTo is { } vt ? Utc(vt) : null,
                        login = version.ChangeLogin,
                        application = version.ChangeApp,
                        host_name = version.ChangeHost,
                    },
                    versions_kept = history.Count(h => h.ChangeKind != "dropped"),
                    history_starts_at = Utc(history.Min(h => h.ValidFrom)),
                    properties = definition.Table is { } tp
                        ? (object)new
                        {
                            temporal_type = tp.TemporalType,
                            history_table = tp.HistoryTable,
                            is_memory_optimized = tp.IsMemoryOptimized,
                            durability = tp.Durability,
                            partition_scheme = tp.PartitionScheme,
                            partition_column = tp.PartitionColumn,
                            lock_escalation = tp.LockEscalation,
                        }
                        : definition.View is { } vp
                            ? new
                            {
                                is_schema_bound = vp.IsSchemaBound,
                                is_indexed = vp.IsIndexed,
                                view_definition = viewTextCut ? viewText![..viewTextKeep] : viewText,
                                view_definition_truncated = viewTextCut,
                                view_definition_length = viewText?.Length,
                            }
                            : null,
                    column_count = totalColumns,
                    column_offset,
                    columns_returned = shown.Count,
                    columns_has_more = more,
                    next_column_offset = more ? column_offset + shown.Count : (int?)null,
                    truncated = cut || combinationsCut || childrenCut,
                    budget_note = cut || childrenCut
                        ? string.Join(' ', new[]
                        {
                            cut
                                ? McpResponseBudget.PageCutNote(page.Count, shown.Count, "columns in ordinal order", "columns",
                                    $"Pass column_offset {column_offset + shown.Count} to read the next ones.")
                                : null,
                            childrenCut
                                ? McpResponseBudget.PageCutNote(childCount, shownChildren, "indexes, then constraints, then triggers", "indexes, constraints and triggers",
                                    $"Pass column_offset {totalColumns} for an answer without columns, which lists all of them.")
                                : null,
                        }.Where(part => part is not null))
                        : combinationsCut ? McpResponseBudget.PageCutNote(combinations.Count, shownCombinations, "ordered by column list", "column combinations",
                            page.Count > 0
                                ? $"Pass column_offset {totalColumns} for an answer without columns, which has the most room for them."
                                : "This answer has no columns, so no call shows more of them.") : null,
                    selectivity_status = selectivity.Status.Status,
                    selectivity_checked_at = selectivity.Status.CheckedAt is { } checkedAt ? Utc(checkedAt) : null,
                    selectivity_note = selectivity.Status.Note,
                    columns = shown.Select(c => new
                    {
                        ordinal = c.Ordinal,
                        name = c.Name,
                        type_name = c.TypeName,
                        max_length = c.MaxLength,
                        precision = c.Precision,
                        scale = c.Scale,
                        is_nullable = c.IsNullable,
                        identity_seed = c.IdentitySeed?.ToString(CultureInfo.InvariantCulture),
                        identity_increment = c.IdentityIncrement?.ToString(CultureInfo.InvariantCulture),
                        computed_definition = c.ComputedDefinition,
                        is_persisted = c.IsPersisted,
                        default_name = c.DefaultName,
                        default_definition = c.DefaultDefinition,
                        collation_name = c.CollationName,
                        is_sparse = c.IsSparse,
                        is_rowguidcol = c.IsRowGuidCol,
                        selectivity = selectivity.View is { } view && view.Columns.TryGetValue(c.Name, out var item) ? item : null,
                        selectivity_note = selectivity.View is { } noted && !noted.Columns.ContainsKey(c.Name) ? ColumnSelectivity.NoLeadingStatisticNote : null,
                    }),
                    column_combinations_returned = selectivity.View is null ? (int?)null : shownCombinations,
                    column_combinations_has_more = selectivity.View is null ? (bool?)null : combinationsCut,
                    column_combinations = selectivity.View is null ? null : combinations.Take(shownCombinations).ToList(),
                    index_count = definition.Indexes.Count,
                    indexes_left_out = definition.Indexes.Count - shownIndexes,
                    indexes = definition.Indexes.Take(shownIndexes).Select(i => new
                    {
                        name = i.Name,
                        type_desc = i.TypeDesc,
                        is_unique = i.IsUnique,
                        is_primary_key = i.IsPrimaryKey,
                        is_unique_constraint = i.IsUniqueConstraint,
                        key_columns = i.KeyColumns,
                        included_columns = i.IncludedColumns,
                        filter_definition = i.FilterDefinition,
                        data_compression = i.DataCompression,
                        is_disabled = i.IsDisabled,
                    }),
                    constraint_count = definition.Constraints.Count,
                    constraints_left_out = definition.Constraints.Count - shownConstraints,
                    constraints = definition.Constraints.Take(shownConstraints).Select(k => new
                    {
                        kind = KindName(k.Kind),
                        name = k.Name,
                        check_definition = k.Definition,
                        fk_columns = k.FkColumns,
                        referenced_schema = k.ReferencedSchema,
                        referenced_table = k.ReferencedTable,
                        referenced_columns = k.ReferencedColumns,
                        delete_action = k.DeleteAction,
                        update_action = k.UpdateAction,
                        is_disabled = k.IsDisabled,
                        is_not_trusted = k.IsNotTrusted,
                        is_system_named = k.IsSystemNamed,
                    }),
                    trigger_count = definition.Triggers.Count,
                    triggers_left_out = definition.Triggers.Count - shownTriggers,
                    triggers = definition.Triggers.Take(shownTriggers).Select(g => new { name = g.Name, is_instead_of = g.IsInsteadOf, events = g.Events }),
                }, McpHelpers.JsonOptions);
                answer = childrenCut ? answer : WithoutLeftOutFields(answer);
                return selectivity.OptedIn ? answer : WithoutSelectivityFields(answer);
            }

            /* The combinations are cut before any column: the columns are the definition, the combinations an addition to it. */
            var combinationFit = McpResponseBudget.FitPrefix(combinations.Count, c => Build(page.Count, c, childCount), McpResponseBudget.DefaultBytes, 0);
            if (Encoding.UTF8.GetByteCount(combinationFit.Json) <= McpResponseBudget.DefaultBytes)
            {
                return combinationFit.Json;
            }

            /* #13456: a page keeps room for its first columns, so next_column_offset always moves on. */
            var reserved = Math.Min(page.Count, ReservedColumns);
            /* An answer without columns lists every index, constraint and trigger, over the budget when they are, so none is out of reach. */
            var children = page.Count == 0
                ? childCount
                : McpResponseBudget.FitPrefix(childCount, k => Build(reserved, 0, k), McpResponseBudget.DefaultBytes, 0).Count;
            return McpResponseBudget.FitPrefix(page.Count, n => Build(n, 0, children), McpResponseBudget.DefaultBytes).Json;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_object_definition", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_schema_changes"), Description(
        "Lists the schema changes recorded in a window, newest first: change_kind, the object and when the change was detected (not when it was made). SQL Server: table and view history from schema_objects. PostgreSQL: the pg_schema_changes log of tables, views, indexes, constraints, triggers, functions, roles and databases. The window is hours_back (1 to 168) ending at as_of or now. Optionally one database and one object ('schema.name' or bare). Paged with limit (1 to 100) and offset. <<GUIDE>> " +
        "SQL Server rows: change_kind is created, altered, renamed or dropped (baseline only with include_baseline), detected_by (xe_event, reconcile, run_now), valid_from (when the change was detected), the login, application and host the change session recorded when it named one, and the diff against the previous version (columns, indexes, constraints and triggers added, removed or changed, a rename, view text changed). " +
        "A reconcile finds a change up to its interval after it happened. has_more and next_offset say whether there is more. " +
        "status not_collected: the schema_objects collector has never run for the server, is switched off, cannot run on its engine, or never read the named database. status precondition: the collector is on but the change-tracking session was not running, so the list can miss changes. " +
        "PostgreSQL rows: change_kind (created, altered, renamed, dropped, partitions_changed, size_jump, truncated_list), object_kind, database_name (empty for a role or a database), schema_name, object_name, parent_name (the table of an index, constraint, trigger or partition), previous_name, detected_at, and detail (columns, properties, partition counts, sizes; recreated when an object was dropped and created again). include_baseline has no effect there. " +
        "An object_name also matches the name before a rename and the parent table. PostgreSQL status empty: read, and nothing changed. status unavailable: no pass has read the server or the database yet, none ran in the window, or nothing was found and a part was not read completely up to its end. not_read_completely names those parts, beside the rows or in hints.")]
    public static Task<string> GetSchemaChanges(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Limit to one database. Omit for every database of the server (and of its availability groups).")] string? database_name = null,
        [Description("Limit to one object: 'schema.name', or a bare name. SQL Server: a table or view. PostgreSQL: any listed object; a table also finds its indexes, constraints and triggers, a function needs no arguments.")] string? object_name = null,
        [Description("Hours of history, 1 to 168. Default 24.")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("List the baseline versions too (the first read of each object). Default false.")] bool include_baseline = false,
        [Description("Maximum changes per page, 1 to 100. Default 50.")] int limit = DefaultChangesLimit,
        [Description("Changes to skip. Default 0.")] int offset = 0,
        CancellationToken cancellationToken = default)
        => ReadSchemaChanges(postgres, server_name, database_name, object_name, hours_back, as_of, include_baseline, limit, offset, cancellationToken);

    internal static async Task<string> ReadSchemaChanges(
        NpgsqlDataSource postgres, string? server_name, string? database_name, string? object_name, int hours_back, string? as_of, bool include_baseline,
        int limit, int offset, CancellationToken cancellationToken)
    {
        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;

        var limitError = McpHelpers.ValidateTop(limit, MaxChangesLimit);
        if (limitError != null) return limitError;
        if (offset < 0)
        {
            return McpHelpers.Refusal("offset", $"Invalid offset value '{offset}'. Must be zero or a positive integer.");
        }

        string? schema = null;
        string? name = null;
        if (!string.IsNullOrWhiteSpace(object_name) && !TryParseName(object_name, out schema, out name))
        {
            return McpHelpers.Refusal("object_name", "object_name must be 'schema.name', or a bare name.");
        }

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            var windowStart = windowEnd.AddHours(-hours_back);
            if (await IsPostgresTargetAsync(postgres, resolved.ServerId, cancellationToken))
            {
                return await ReadPgSchemaChanges(
                    postgres, resolved.ServerId, resolved.ServerName, resolved.DisplayName,
                    string.IsNullOrWhiteSpace(database_name) ? null : database_name.Trim(), object_name, schema, name,
                    hours_back, windowStart, windowEnd, include_baseline, limit, offset, cancellationToken);
            }

            await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
            var database = string.IsNullOrWhiteSpace(database_name) ? null : database_name.Trim();
            var resolution = await SchemaHistoryKeyResolver.ResolveAsync(connection, resolved.ServerId, database, windowEnd, cancellationToken);
            if (!resolution.Collected)
            {
                await connection.CloseAsync(); // #13139: the next reads take their own connection
                return (await MissStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, resolution, true, cancellationToken))!;
            }

            var fetched = await SchemaHistoryReader.ReadChangesAsync(
                connection, resolution.Keys, resolution.Database, schema, name, windowStart, windowEnd, include_baseline, limit + 1, offset, cancellationToken);

            /* #6984: where the store's coverage of the window starts, on the schema passes' own log (collect.schema_capture_passes), so a
               window that reaches back before the first pass says so (window_truncated) instead of reading as a quiet one. */
            await connection.CloseAsync(); // #13139: the next reads take their own connection
            var notice = await DarlingMcpWindowNotice.ReadForCollectorTableAsync(
                postgres, SchemaObjectsCollector.Instance.TargetTable, resolved.ServerName, windowStart, windowEnd, emptyAnswer: fetched.Count == 0, logger: null, cancellationToken);
            if (fetched.Count == 0)
            {
                return await MissStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, resolution, true, cancellationToken)
                    ?? McpHelpers.WatchedStatus(DarlingMcpWindowNotice.FinishEmpty(
                        McpHelpers.Status(
                            "empty",
                            /* #12948: a range that was not watched to its end says so in the message, not only in hints. */
                            notice.QuietUnlessCut(
                                factual: $"No schema change was recorded in the {CountText.Plural(hours_back, "hour")} ending {Utc(windowEnd)}"
                                    + (database is null ? string.Empty : " for " + database)
                                    + (include_baseline ? string.Empty : ", apart from baseline versions (include_baseline lists them)"),
                                coveredClaim: "."),
                            notice.AsHints()),
                        notice));
            }

            var (rows, hasMore) = McpHelpers.BoundPage(fetched, limit);
            var ids = rows.Select(r => r.VersionId).Concat(rows.Where(r => r.PreviousVersionId.HasValue).Select(r => r.PreviousVersionId!.Value)).ToList();
            await connection.OpenAsync(cancellationToken);
            var versions = await SchemaHistoryReader.LoadVersionsAsync(connection, ids, cancellationToken);
            var shapedRows = rows.Select(r => ShapeChange(r, versions)).ToList();

            string Build(int n)
            {
                var shown = shapedRows.Take(n).ToList();
                var cut = n < shapedRows.Count;
                var more = hasMore || cut;
                return JsonSerializer.Serialize(new
                {
                    server = resolved.DisplayName,
                    database_name = database,
                    object_name = string.IsNullOrWhiteSpace(object_name) ? null : object_name.Trim(),
                    resolved_from_ag = resolution.ResolvedFromAg,
                    hours_back,
                    window_start = Utc(windowStart),
                    window_end = Utc(windowEnd),
                    include_baseline,
                    offset,
                    limit,
                    changes_returned = shown.Count,
                    has_more = more,
                    next_offset = more ? offset + shown.Count : (int?)null,
                    truncated = more,
                    budget_note = cut ? McpResponseBudget.PageCutNote(shapedRows.Count, shown.Count, "newest first", "changes", $"Pass offset {offset + shown.Count} with as_of at window_end to read the next ones.") : null,
                    effective_start = notice.EffectiveStart,
                    window_truncated = notice.WindowTruncated,
                    truncation_note = notice.TruncationNote,
                    changes = shown,
                }, McpHelpers.JsonOptions);
            }

            return DarlingMcpWindowNotice.Finish(McpResponseBudget.FitPrefix(shapedRows.Count, Build).Json, notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_schema_changes", ex);
        }
    }

    /* #12809: a failed registry read answers false, so the SQL Server path runs and reports its own fault. */
    private static async Task<bool> IsPostgresTargetAsync(NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        try
        {
            var (_, engineKind, _, _) = await DarlingEngineCapability.ReadServerEngineAsync(postgres, serverId, cancellationToken);
            return MonitoredEngineKind.IsPostgres(engineKind);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return false;
        }
    }

    /// <summary>#12809: <c>get_schema_changes</c> on a PostgreSQL target, over the stored <c>pg_schema_changes</c> rows.</summary>
    private static async Task<string> ReadPgSchemaChanges(
        NpgsqlDataSource postgres, int serverId, string serverName, string displayName, string? database, string? objectName, string? schema,
        string? name, int hoursBack, DateTime windowStart, DateTime windowEnd, bool includeBaseline, int limit, int offset,
        CancellationToken cancellationToken)
    {
        const string collector = PgSchemaChangesTable.TableName;
        var fetched = await DarlingPgSchemaChangesReader.GetChangesAsync(
            postgres, serverId, windowStart, windowEnd, database, schema, name, limit + 1, offset, cancellationToken);
        var (captured, since, unread) = await DarlingPgSchemaChangesReader.GetCoverageAsync(postgres, serverId, windowStart, windowEnd, database, cancellationToken);
        ReadScope.NoteSource(ReadScope.SourceRaw);

        /* The log has a row only when something changed, so its coverage starts at the first baseline, not at its first row. */
        var notice = await DarlingMcpWindowNotice.ReadAsync(
            () => Task.FromResult(since), windowStart, windowEnd, collector, emptyAnswer: fetched.Count == 0,
            watched: DarlingMcpWindowNotice.WatchedBy(postgres, serverName, windowStart, windowEnd, logger: null, cancellationToken, collector),
            cancellationToken: cancellationToken);

        if (fetched.Count == 0)
        {
            var unmet = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, serverId, displayName, collector, cancellationToken)
                ?? await DarlingRuntimePrecondition.StatusAsync(postgres, serverId, displayName, collector, (windowStart, windowEnd), cancellationToken);
            if (unmet is not null) return unmet;

            var inDatabase = database is null ? string.Empty : " for database " + database;
            if (!captured)
            {
                return McpHelpers.Status(
                    "unavailable",
                    $"The schema of {displayName}{inDatabase} has not been collected yet.");
            }

            var ofObject = name is null ? string.Empty : $" of an object that matches object_name '{objectName!.Trim()}'";
            var factual = $"No schema change{ofObject} was recorded in the {CountText.Plural(hoursBack, "hour")} ending {Utc(windowEnd)}{inDatabase}";
            if (unread.Count > 0)
            {
                var hints = new Dictionary<string, object?> { ["not_read_completely"] = unread };
                notice.AddTo(hints);
                return McpHelpers.Status(
                    "unavailable", notice.AfterText(DarlingPgSchemaChangesReader.UnreadNote(unread) + " " + factual + "."), hints);
            }

            return McpHelpers.WatchedStatus(DarlingMcpWindowNotice.FinishEmpty(
                McpHelpers.Status(
                    "empty",
                    notice.QuietUnlessCut(
                        factual: factual,
                        coveredClaim: "."),
                    notice.AsHints()),
                notice));
        }

        var (rows, hasMore) = McpHelpers.BoundPage(fetched, limit);
        var shaped = rows.Select(r => new
        {
            change_kind = r.ChangeKind,
            object_kind = r.ObjectKind,
            database_name = r.DatabaseName,
            schema_name = r.SchemaName,
            object_name = r.ObjectName,
            parent_name = r.ParentName,
            previous_name = r.PreviousName,
            detected_at = Utc(r.DetectedAt),
            detail = r.Detail is null ? null : JsonNode.Parse(r.Detail),
        }).ToList();

        string Build(int n)
        {
            var shown = shaped.Take(n).ToList();
            var cut = n < shaped.Count;
            var more = hasMore || cut;
            return JsonSerializer.Serialize(new
            {
                server = displayName,
                database_name = database,
                object_name = string.IsNullOrWhiteSpace(objectName) ? null : objectName.Trim(),
                resolved_from_ag = false,
                hours_back = hoursBack,
                window_start = Utc(windowStart),
                window_end = Utc(windowEnd),
                include_baseline = includeBaseline,
                offset,
                limit,
                changes_returned = shown.Count,
                has_more = more,
                next_offset = more ? offset + shown.Count : (int?)null,
                truncated = more,
                budget_note = cut ? McpResponseBudget.PageCutNote(shaped.Count, shown.Count, "newest first", "changes", $"Pass offset {offset + shown.Count} with as_of at window_end to read the next ones.") : null,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                not_read_completely = unread,
                not_read_note = unread.Count > 0 ? DarlingPgSchemaChangesReader.UnreadNote(unread) : null,
                changes = shown,
            }, McpHelpers.JsonOptions);
        }

        return DarlingMcpWindowNotice.Finish(McpResponseBudget.FitPrefix(shaped.Count, Build).Json, notice);
    }

    /* #8798: the fields column selectivity adds to get_object_definition, apart from selectivity_status. */
    private static readonly string[] s_selectivityAnswerFields =
        ["selectivity_checked_at", "selectivity_note", "column_combinations_returned", "column_combinations_has_more", "column_combinations"];

    /// <summary>#13456: the columns a definition page makes room for before it lists every index, constraint and trigger.</summary>
    private const int ReservedColumns = 20;

    /// <summary>#13456: the counts of the indexes, constraints and triggers left out are in an answer only when some were.</summary>
    private static string WithoutLeftOutFields(string json)
    {
        var root = JsonNode.Parse(json)!.AsObject();
        root.Remove("indexes_left_out");
        root.Remove("constraints_left_out");
        root.Remove("triggers_left_out");
        return root.ToJsonString(McpHelpers.JsonOptions);
    }

    private static readonly string[] s_selectivityColumnFields = ["selectivity", "selectivity_note"];

    /// <summary>
    /// #8798: the answer of a server where column_stats is off, without the selectivity fields (top level and per column) except
    /// <c>selectivity_status</c>, so a server that never opted in gets the answer it got before the collector existed plus that one field.
    /// </summary>
    internal static string WithoutSelectivityFields(string json)
    {
        var root = JsonNode.Parse(json)!.AsObject();
        foreach (var field in s_selectivityAnswerFields)
        {
            root.Remove(field);
        }

        if (root["columns"] is JsonArray columns)
        {
            foreach (var column in columns.OfType<JsonObject>())
            {
                foreach (var field in s_selectivityColumnFields)
                {
                    column.Remove(field);
                }
            }
        }

        return root.ToJsonString(McpHelpers.JsonOptions);
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "find_schema_objects"), Description(
        "Finds the current tables and views of a server's schema history by name, column, foreign key or definition text. name_prefix and name_contains match the object name; column_name matches a column exactly; references_table finds the objects with a foreign key to a table ('schema.table' or bare); definition_contains searches the text of view definitions, computed columns, column defaults, check constraints and index filters, needs database_name, runs under a 4 second budget (a run that exceeds it is status stopped), and is refused when mcp.dataDetail masks or hides statement text because a search on hidden text would reveal it. All texts are matched ignoring case, a literal substring for the contains filters; give at least one filter. Current objects only: use get_schema_changes for what an object was. Rows carry database, schema, name, type, object_id and since when the current version holds. status not_collected: the schema_objects collector has never run for the server, cannot run on its engine, or never read the named database.")]
    public static Task<string> FindSchemaObjects(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Limit to one database. Required with definition_contains.")] string? database_name = null,
        [Description("Object names that start with this text.")] string? name_prefix = null,
        [Description("Object names that contain this text.")] string? name_contains = null,
        [Description("Objects with a column of exactly this name.")] string? column_name = null,
        [Description("Objects with a foreign key to this table: 'schema.table', or a bare table name.")] string? references_table = null,
        [Description("Objects whose view, computed column, default, check constraint or index filter text contains this text (at least 3 characters). Needs database_name.")] string? definition_contains = null,
        [Description("Maximum objects, 1 to 100. Default 50.")] int limit = DefaultFindLimit,
        McpDataDetailSetting? maskSetting = null,
        CancellationToken cancellationToken = default)
        => FindSchemaObjects(
            postgres, server_name, database_name, name_prefix, name_contains, column_name, references_table, definition_contains, limit,
            maskSetting?.Mode ?? McpDataDetail.Full, BudgetMilliseconds, DateTime.UtcNow, cancellationToken);

    internal static async Task<string> FindSchemaObjects(
        NpgsqlDataSource postgres, string? server_name, string? database_name, string? name_prefix, string? name_contains, string? column_name,
        string? references_table, string? definition_contains, int limit, McpDataDetail detail, int budgetMilliseconds, DateTime nowUtc,
        CancellationToken cancellationToken)
    {
        var text = Blank(definition_contains);
        if (text is not null)
        {
            if (detail != McpDataDetail.Full)
            {
                /* maskLiterals hides the literals in an expression; a search on them would tell the caller what they are. metadataOnly hides the text. */
                return McpHelpers.Refusal(
                    "definition_contains",
                    $"definition_contains is not served at mcp.dataDetail '{McpDataDetailModes.Word(detail)}': it searches expression text, and a search on text this level hides would tell the caller what the text holds. Search by name_prefix, name_contains, column_name or references_table, or ask the operator for the 'full' level.");
            }

            if (Blank(database_name) is null)
            {
                return McpHelpers.Refusal("database_name", "definition_contains needs database_name: the text has no index, so the search is bounded to one database.");
            }

            if (text.Length < MinTextLength)
            {
                return McpHelpers.Refusal("definition_contains", $"definition_contains must be at least {MinTextLength} characters: a shorter one matches most definitions.");
            }
        }

        var limitError = McpHelpers.ValidateTop(limit, MaxFindLimit);
        if (limitError != null) return limitError;

        string? referencesSchema = null;
        string? referencesName = null;
        if (Blank(references_table) is { } reference && !TryParseName(reference, out referencesSchema, out referencesName))
        {
            return McpHelpers.Refusal("references_table", "references_table must be 'schema.table', or a bare table name.");
        }

        if (Blank(name_prefix) is null && Blank(name_contains) is null && Blank(column_name) is null && referencesName is null && text is null)
        {
            return McpHelpers.Refusal("name_prefix", "Give at least one filter: name_prefix, name_contains, column_name, references_table or definition_contains.");
        }

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
            var resolution = await SchemaHistoryKeyResolver.ResolveAsync(connection, resolved.ServerId, Blank(database_name), nowUtc, cancellationToken);
            if (!resolution.Collected)
            {
                await connection.CloseAsync(); // #13139: the next reads take their own connection
                return (await MissStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, resolution, false, cancellationToken))!;
            }

            var search = new SchemaObjectSearch(
                resolution.Database, Blank(name_prefix), Blank(name_contains), Blank(column_name), referencesSchema, referencesName, text);
            IReadOnlyList<SchemaFoundObject> fetched = [];
            var stopped = false;
            await using (var transaction = await connection.BeginTransactionAsync(cancellationToken))
            {
                try
                {
                    if (text is not null)
                    {
                        var setSql = $"SET LOCAL statement_timeout = {budgetMilliseconds.ToString(CultureInfo.InvariantCulture)}";
                        await using var set = new NpgsqlCommand(setSql, connection, transaction) { CommandTimeout = McpCommandDeadlines.ReadSeconds };
                        await set.ExecuteNonQueryAsync(cancellationToken);
                    }

                    fetched = await SchemaHistoryReader.FindCurrentAsync(connection, transaction, resolution.Keys, search, limit + 1, cancellationToken);
                }
                catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.QueryCanceled)
                {
                    stopped = true;
                }
            }

            if (stopped)
            {
                return McpHelpers.Status(
                    "stopped",
                    $"Stopped: the {budgetMilliseconds / 1000.0:0.#} s budget for a definition text search ran out before it finished, so no rows are returned. Use a longer, more specific definition_contains, or add another filter.");
            }

            var (rows, hasMore) = McpHelpers.BoundPage(fetched, limit);
            if (rows.Count == 0)
            {
                await connection.CloseAsync(); // #13139: the next reads take their own connection
                return await MissStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, resolution, false, cancellationToken)
                    ?? McpHelpers.Status("empty", "No current table or view matches. Only the objects of tracked databases that exist now are searched.");
            }

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                database_name = resolution.Database,
                resolved_from_ag = resolution.ResolvedFromAg,
                limit,
                objects_returned = rows.Count,
                has_more = hasMore,
                truncated = hasMore,
                objects = rows.Select(r => new
                {
                    database_name = r.DatabaseName,
                    ag_name = r.AgName,
                    schema = r.Schema,
                    name = r.Name,
                    type = r.Type == 'V' ? "view" : "table",
                    object_id = r.ObjectId,
                    current_since = Utc(r.ValidFrom),
                    matched_in = text is null ? null : MatchedIn(r),
                }),
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("find_schema_objects", ex);
        }
    }

    /// <summary>Which version a read of <paramref name="history"/> shows: the newest (a dropped one gives way to its last live version, with its drop time), or the one that held at <paramref name="at"/> (the oldest when <paramref name="at"/> is before the history).</summary>
    private static SchemaVersionStamp? PickVersion(IReadOnlyList<SchemaVersionStamp> history, DateTime? at, out DateTime? droppedAt, out string? note)
    {
        droppedAt = null;
        note = null;
        var live = history.Where(h => h.ChangeKind != "dropped").ToList();
        if (live.Count == 0)
        {
            note = "The object has only a drop recorded: no definition of it was kept.";
            return null;
        }

        if (at is null)
        {
            var newest = history[^1];
            if (newest.ChangeKind == "dropped")
            {
                droppedAt = newest.ValidFrom;
                note = "The object was dropped at " + Utc(newest.ValidFrom) + "; this is its last definition.";
                return live[^1];
            }

            return newest;
        }

        var covering = live.LastOrDefault(h => h.ValidFrom <= at && (h.ValidTo is null || h.ValidTo > at));
        if (covering is not null)
        {
            return covering;
        }

        if (at < live[0].ValidFrom && live[0].ChangeKind == "created")
        {
            note = "No kept version holds at as_of: the oldest kept version of the object is its creation at " + Utc(live[0].ValidFrom)
                + ". An older line of the same name may have aged out of the history.";
            return null;
        }

        if (at < live[0].ValidFrom)
        {
            note = "as_of is before the history of this object starts (" + Utc(live[0].ValidFrom) + "); this is its oldest recorded version. The history is kept for a limited time, and an object that existed before tracking began starts at its first read.";
            return live[0];
        }

        note = "No version of the object held at as_of: it was dropped before then.";
        return null;
    }

    private static object ShapeChange(SchemaChangeRow row, IReadOnlyDictionary<long, SchemaStoredVersion> versions)
    {
        var after = versions.TryGetValue(row.VersionId, out var a)
            ? a.Definition
            : new SchemaObjectDefinition(row.ObjectId, row.Schema, row.Name, row.Type, null, null, null, [], [], [], []);
        var before = row.PreviousVersionId is { } p && versions.TryGetValue(p, out var b) ? b.Definition : null;
        /* A dropped version keeps no children, so everything the object had reads as removed; a baseline version is every object's first read and carries no diff. */
        object? diff = row.ChangeKind == "baseline" ? null : ShapeDiff(SchemaObjectDiff.Compare(before, after));
        return new
        {
            version_id = row.VersionId.ToString(CultureInfo.InvariantCulture),
            database_name = row.DatabaseName,
            ag_name = row.AgName,
            schema = row.Schema,
            name = row.Name,
            type = row.Type == 'V' ? "view" : "table",
            object_id = row.ObjectId,
            change_kind = row.ChangeKind,
            detected_by = row.DetectedBy,
            valid_from = Utc(row.ValidFrom),
            login = row.Login,
            application = row.App,
            host_name = row.Host,
            diff,
        };
    }

    /// <summary>The diff with only the parts that changed, so a one-column change is one short entry.</summary>
    private static Dictionary<string, object?> ShapeDiff(SchemaObjectDiff d)
    {
        var shaped = new Dictionary<string, object?>(StringComparer.Ordinal);
        void Names(string key, IReadOnlyList<string> names)
        {
            if (names.Count > 0)
            {
                shaped[key] = names;
            }
        }

        void Items(string key, IReadOnlyList<SchemaChangedItem> items)
        {
            if (items.Count > 0)
            {
                shaped[key] = items.Select(i => new { name = i.Name, fields = i.Fields });
            }
        }

        if (d.Renamed is { } rename)
        {
            shaped["renamed"] = new { from = rename.From, to = rename.To };
        }

        Names("columns_added", d.ColumnsAdded);
        Names("columns_removed", d.ColumnsRemoved);
        Items("columns_changed", d.ColumnsChanged);
        Names("indexes_added", d.IndexesAdded);
        Names("indexes_removed", d.IndexesRemoved);
        Items("indexes_changed", d.IndexesChanged);
        Names("constraints_added", d.ConstraintsAdded);
        Names("constraints_removed", d.ConstraintsRemoved);
        Items("constraints_changed", d.ConstraintsChanged);
        Names("triggers_added", d.TriggersAdded);
        Names("triggers_removed", d.TriggersRemoved);
        Names("properties_changed", d.PropertiesChanged);
        if (d.ViewTextChanged)
        {
            shaped["view_text_changed"] = true;
        }

        return shaped;
    }

    private static List<string> MatchedIn(SchemaFoundObject r)
    {
        var matched = new List<string>();
        if (r.InViewText) matched.Add("view_definition");
        if (r.InComputedColumn) matched.Add("computed_definition");
        if (r.InDefault) matched.Add("default_definition");
        if (r.InCheck) matched.Add("check_definition");
        if (r.InFilter) matched.Add("filter_definition");
        return matched;
    }

    private static string KindName(char kind) => kind switch
    {
        'P' => "primary_key",
        'U' => "unique",
        'F' => "foreign_key",
        'C' => "check",
        'D' => "default",
        _ => kind.ToString(),
    };

    /// <summary>Splits 'schema.name' at its first dot (brackets around a part are dropped); a bare name has no schema.</summary>
    private static bool TryParseName(string? value, out string? schema, out string name)
    {
        schema = null;
        name = string.Empty;
        var text = value?.Trim();
        if (string.IsNullOrEmpty(text))
        {
            return false;
        }

        /* A dot in a PostgreSQL function's argument list, 'name(a other.kind)', belongs to an argument type. */
        var dot = text.Split('(')[0].IndexOf('.', StringComparison.Ordinal);
        if (dot >= 0)
        {
            schema = Unbracket(text[..dot]);
            name = Unbracket(text[(dot + 1)..]);
            return schema.Length > 0 && name.Length > 0;
        }

        name = Unbracket(text);
        return name.Length > 0;
    }

    private static string Unbracket(string part)
    {
        var p = part.Trim();
        return p.Length >= 2 && p[0] == '[' && p[^1] == ']' ? p[1..^1] : p;
    }

    private static string? Blank(string? value) => string.IsNullOrWhiteSpace(value) ? null : value.Trim();

    private static string Utc(DateTime value) =>
        DateTime.SpecifyKind(value, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture);
}
