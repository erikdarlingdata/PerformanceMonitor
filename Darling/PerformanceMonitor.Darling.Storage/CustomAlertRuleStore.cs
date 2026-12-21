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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Typed CRUD over <c>config.custom_alert_rules</c> (#3285), the same store discipline as <see cref="CustomViewStore"/>: public-const
/// SQL, bound <c>$N</c> parameters, <c>definition</c> bound as <c>jsonb</c>, bare table name (the pool's <c>search_path</c> resolves it).
/// The CRUD callers (web editor, MCP tools) connect on the viewer/mcp pool, which carries the narrow
/// <c>INSERT/UPDATE/DELETE ON config.custom_alert_rules</c> grant (<c>DarlingManagedRoles</c>). <c>CustomAlertEvaluator</c> instead
/// uses the worker's owner pool to <see cref="ListEnabledAsync"/> each sweep.
/// <para>One column beyond the <c>custom_views</c> shape: <c>enabled</c>, so a rule can be paused without losing its
/// <c>custom_alert_state</c>. Optimistic concurrency and the NotFound-vs-Conflict disambiguation match <see cref="CustomViewStore"/>.
/// The route/tool layer owns definition structure validation. This store adds only light argument guards.</para>
/// </summary>
public sealed class CustomAlertRuleStore
{
    private readonly NpgsqlDataSource? _dataSource;
    private readonly NpgsqlConnection? _connection;
    private readonly NpgsqlTransaction? _transaction;
    private readonly int _commandTimeoutSeconds;

    /// <summary>
    /// <paramref name="commandTimeoutSeconds"/> is the deadline of every statement this store runs. The service passes its own MCP/web read
    /// deadline; there is no default, so every caller names one.
    /// </summary>
    public CustomAlertRuleStore(NpgsqlDataSource dataSource, int commandTimeoutSeconds)
    {
        _dataSource = dataSource ?? throw new ArgumentNullException(nameof(dataSource));
        _commandTimeoutSeconds = commandTimeoutSeconds;
    }

    /// <summary>
    /// A store that runs every statement on the given connection and transaction and commits nothing (#5915): a Level 2 agent change
    /// writes inside the gate's transaction, so the re-check, the change and the <c>action_done</c> journal row are one commit. A refused
    /// result is the caller's to roll back by abandoning the transaction.
    /// </summary>
    internal CustomAlertRuleStore(NpgsqlConnection connection, NpgsqlTransaction transaction, int commandTimeoutSeconds)
    {
        _commandTimeoutSeconds = commandTimeoutSeconds;
        _connection = connection ?? throw new ArgumentNullException(nameof(connection));
        _transaction = transaction ?? throw new ArgumentNullException(nameof(transaction));
    }

    /// <summary>A command on the ambient connection and transaction, or on a pooled connection of the data source.</summary>
    private NpgsqlCommand NewCommand(string sql)
    {
        var command = _connection is null
            ? _dataSource!.CreateCommand(sql)
            : new NpgsqlCommand(sql, _connection, _transaction);
        command.CommandTimeout = _commandTimeoutSeconds;
        return command;
    }

    private Task<PgStoreScope> OpenScopeAsync(CancellationToken cancellationToken) =>
        PgStoreScope.OpenAsync(_dataSource, _connection, _transaction, transactional: true, applicationName: StoreSessionNames.CustomAlertRules, cancellationToken: cancellationToken);

    /// <summary>
    /// The lightweight list read: the (potentially large) <c>definition</c> body is never selected. LEFT JOINs each rule to when it last
    /// fired (#3360): <c>MAX(alert_time)</c> over the <c>config_alert_log</c> rows keyed on the rule's immutable fire key
    /// <c>'Custom:' || id</c> (<c>CustomAlertEvaluator.MetricNameFor</c>).
    /// <para>Only that exact key correlates. Resolve and teardown rows use a different <c>metric_name</c>
    /// (<c>'&lt;display name&gt; Resolved'</c>), so a resolve is never counted as a fire. <c>LIKE 'Custom:%'</c> is only a pre-filter:
    /// a row like <c>'Custom:5 Resolved'</c> passes it but does not join to rule 5.</para>
    /// <para>Every fire delivery writes a <c>Custom:&lt;id&gt;</c> row even when muted or channel-less, so the read is deliberately not
    /// filtered on <c>alert_sent</c> or <c>notification_type</c>. It is one round-trip. <c>idx_config_alert_log_time</c> leads with
    /// <c>server_id</c>, so this cross-server aggregate scans rather than seeks, which is fine for a cold operator-triggered list over
    /// retention-bounded history. A rule that never fired gets a NULL <c>last_fired</c>.</para>
    /// </summary>
    public const string ListSql = @"
SELECT
    r.id,
    r.name,
    r.description,
    r.enabled,
    r.version,
    r.updated_at,
    r.updated_by,
    f.last_fired,
    r.expires_at_utc
FROM custom_alert_rules AS r
LEFT JOIN
(
    SELECT
        metric_name,
        MAX(alert_time) AS last_fired
    FROM config_alert_log
    WHERE metric_name LIKE 'Custom:%'
    GROUP BY metric_name
) AS f
    ON f.metric_name = 'Custom:' || r.id
ORDER BY r.name";

    /// <summary>The full single-rule read (includes <c>definition</c>). $1 id.</summary>
    public const string GetSql = @"
SELECT id, name, definition, description, enabled, version, created_at, updated_at, updated_by, expires_at_utc
FROM custom_alert_rules
WHERE id = $1";

    /// <summary>Every ENABLED rule in full, the evaluator's per-sweep read. Ordered by id so evaluation order is stable, and bounded by
    /// <c>LIMIT $1</c>. $1 is <see cref="EnabledRuleCap"/> + 1, one beyond the cap, so the caller can detect and warn about an over-cap
    /// table while still reading a bounded number of rows.</summary>
    public const string ListEnabledSql = @"
SELECT id, name, definition, description, enabled, version, created_at, updated_at, updated_by, expires_at_utc
FROM custom_alert_rules
WHERE enabled
  AND (expires_at_utc IS NULL OR expires_at_utc > (now() AT TIME ZONE 'UTC'))
ORDER BY id
LIMIT $1";

    /// <summary>Resolves each requested fleet-tag id to the server ids under its whole subtree (#3367): the tag plus every descendant
    /// tag's directly-assigned servers, in one round-trip via <c>= ANY($1)</c>. A recursive CTE walks <c>server_tags</c> down through
    /// <c>parent_id</c>, carrying the requested root id so the rows are <c>(requested_root_tag_id, server_id)</c>. $1 the tag ids.
    /// <para>A leaf tag resolves to exactly its direct members. A tag absent from <c>server_tags</c> produces no anchor row and is absent
    /// from the result, which the caller treats as "no server", so a tag-scoped rule on it never fires (#3350, surfaced by #3304). The final
    /// <c>DISTINCT</c> collapses a server under several descendant tags of one root.</para>
    /// <para>Cycle- and dangling-parent-safe, like the frontend fleet-forest projection (<c>wwwroot/js/pages/fleet.js</c>). The terminator
    /// for a malformed tree (A to B to A, or a self-parent) is <c>depth &lt; 64</c>, far above the 4-level nesting <c>ServerTagRules</c>
    /// enforces, so a legitimate subtree is never truncated. A <c>parent_id</c> at a missing row ends that branch. <c>UNION</c>, not
    /// <c>UNION ALL</c>, collapses duplicate walk rows.</para></summary>
    public const string ListTagMembersSql = @"
WITH RECURSIVE tag_subtree (root_id, tag_id, depth) AS
(
    SELECT t.id, t.id, 1
    FROM server_tags AS t
    WHERE t.id = ANY($1)

    UNION

    SELECT s.root_id, c.id, s.depth + 1
    FROM tag_subtree AS s
    JOIN server_tags AS c
      ON c.parent_id = s.tag_id
    WHERE s.depth < 64
)
SELECT DISTINCT
    s.root_id AS tag_id,
    m.server_id
FROM tag_subtree AS s
JOIN server_tag_map AS m
  ON m.tag_id = s.tag_id";

    /// <summary>Inserts a new rule at version 1. $1 name, $2 definition (jsonb), $3 description, $4 enabled, $5 updated_by,
    /// $6 expires_at_utc (naive UTC, NULL = never expires, #6235).</summary>
    public const string InsertSql = @"
INSERT INTO custom_alert_rules (name, definition, description, enabled, version, created_at, updated_at, updated_by, expires_at_utc)
VALUES ($1, $2, $3, $4, 1, (now() AT TIME ZONE 'UTC'), (now() AT TIME ZONE 'UTC'), $5, $6)
RETURNING id, name, definition, description, enabled, version, created_at, updated_at, updated_by, expires_at_utc";

    /// <summary>Optimistic-concurrency update. $1 id, $2 name, $3 definition (jsonb), $4 description,
    /// $5 enabled, $6 updated_by, $7 expected_version, $8 expires_at_utc (the WHOLE value: NULL clears it, #6235). Returns the
    /// row only when the expected version matched.</summary>
    public const string UpdateSql = @"
UPDATE custom_alert_rules
SET name = $2,
    definition = $3,
    description = $4,
    enabled = $5,
    version = version + 1,
    updated_at = (now() AT TIME ZONE 'UTC'),
    updated_by = $6,
    expires_at_utc = $8
WHERE id = $1 AND version = $7
RETURNING id, name, definition, description, enabled, version, created_at, updated_at, updated_by, expires_at_utc";

    /// <summary>Disambiguates a 0-rowcount update: the current version, or no row when the id is gone. $1 id.</summary>
    public const string VersionProbeSql = "SELECT version FROM custom_alert_rules WHERE id = $1";

    /// <summary>Deletes a rule by id (its <c>custom_alert_state</c> rows cascade). $1 id.</summary>
    public const string DeleteSql = "DELETE FROM custom_alert_rules WHERE id = $1";

    /// <summary>Postgres <c>unique_violation</c> — a duplicate <c>name</c> insert/rename.</summary>
    private const string UniqueViolation = "23505";

    /// <summary>An abuse bound on the rule name (the column itself is unbounded text).</summary>
    public const int MaxNameLength = 200;

    /// <summary>
    /// The hard cap on ENABLED alert rules across the store (#3285). Each sweep the evaluator runs one compose scalar query per (enabled
    /// rule, in-scope server) pair, so the load scales as enabled rules x in-scope servers x sweep frequency. Disabled rules are never
    /// loaded and do not count. 100 sits far above a realistic rule set and bounds the runaway case. A <c>const</c>, not a config knob:
    /// raising it is a design change with a load conversation.
    /// </summary>
    public const int EnabledRuleCap = 100;

    /// <summary>The caller-facing refusal when a create would push the enabled count over <see cref="EnabledRuleCap"/>.</summary>
    internal static readonly string EnabledCapCreateMessage =
        $"Enabled custom alert rule limit ({EnabledRuleCap}) reached. Disable or delete an existing rule, or create this rule disabled.";

    /// <summary>The caller-facing refusal when enabling an existing rule would push the enabled count over <see cref="EnabledRuleCap"/>.</summary>
    internal static readonly string EnabledCapEnableMessage =
        $"Enabled custom alert rule limit ({EnabledRuleCap}) reached. Disable or delete another rule before enabling this one.";

    /// <summary>
    /// A fixed advisory-lock key that serializes the enabled-rule cap's count-then-write section via <c>pg_advisory_xact_lock</c>, so two
    /// concurrent enabled creates or enables cannot both read a stale under-cap count (READ COMMITTED does not prevent that phantom).
    /// Distinct from <c>PgMigrations.MigrationLockKey</c> (0x4441524C494E47) so the two never collide.
    /// </summary>
    private const long EnabledCapAdvisoryLockKey = 0x4441524C_43415021; // "DARLCAP!"

    /// <summary>Takes the transaction-scoped cap lock (released automatically on commit/rollback). $1 lock key.</summary>
    private const string AcquireEnabledCapLockSql = "SELECT pg_advisory_xact_lock($1)";

    /// <summary>Inserts a new ENABLED rule at version 1 only while the enabled count is under the cap, else zero rows. $1 name,
    /// $2 definition (jsonb), $3 description, $4 updated_by, $5 cap, $6 expires_at_utc (#6235). The count is of active rules (enabled and
    /// not expired), since an expired rule costs the evaluator nothing. Run inside the advisory-locked transaction.</summary>
    public const string InsertEnabledIfUnderCapSql = @"
INSERT INTO custom_alert_rules (name, definition, description, enabled, version, created_at, updated_at, updated_by, expires_at_utc)
SELECT $1, $2, $3, true, 1, (now() AT TIME ZONE 'UTC'), (now() AT TIME ZONE 'UTC'), $4, $6
WHERE (SELECT count(*) FROM custom_alert_rules WHERE " + ActiveRuleSql + @") < $5
RETURNING id, name, definition, description, enabled, version, created_at, updated_at, updated_by, expires_at_utc";

    /// <summary>Enables (or re-saves an already-enabled) rule under optimistic concurrency, refusing a disabled-&gt;enabled transition
    /// that would exceed the cap. $1 id, $2 name, $3 definition (jsonb), $4 description, $5 updated_by, $6 expected_version, $7 cap,
    /// $8 expires_at_utc (the whole value, #6235). Zero rows means the id is gone, the version is stale, or the row was disabled and the
    /// cap is reached, disambiguated by <see cref="EnabledStateProbeSql"/>. The <c>enabled = true OR ...</c> guard lets an
    /// already-enabled rule be re-saved without taking a cap slot. Run inside the advisory-locked transaction.</summary>
    public const string UpdateEnableIfUnderCapSql = @"
UPDATE custom_alert_rules
SET name = $2,
    definition = $3,
    description = $4,
    enabled = true,
    version = version + 1,
    updated_at = (now() AT TIME ZONE 'UTC'),
    updated_by = $5,
    expires_at_utc = $8
WHERE id = $1 AND version = $6
  AND (" + ActiveRuleSql + @" OR (SELECT count(*) FROM custom_alert_rules WHERE " + ActiveRuleSql + @") < $7)
RETURNING id, name, definition, description, enabled, version, created_at, updated_at, updated_by, expires_at_utc";

    /// <summary>Disambiguates a 0-row enable: the current version and enabled state, or no row when the id is
    /// gone. $1 id.</summary>
    public const string EnabledStateProbeSql = "SELECT version, " + ActiveRuleSql + " FROM custom_alert_rules WHERE id = $1";

    /// <summary>
    /// A rule that is ACTIVE now (#6235): enabled and not past its expiry. "Expired" is computed, never stored
    /// (<c>expires_at_utc &lt;= now</c>), the mute rules' meaning. The cap counts active rules, so an expired short-term watch does not
    /// hold one of the <see cref="EnabledRuleCap"/> slots.
    /// </summary>
    public const string ActiveRuleSql = "(enabled AND (expires_at_utc IS NULL OR expires_at_utc > (now() AT TIME ZONE 'UTC')))";

    /// <summary>
    /// The Level 2 recheck (#5915): locks the stored rule <c>FOR UPDATE</c> on this store's transaction and returns its
    /// definition as stored now, or <c>null</c> when the id is gone.
    /// </summary>
    internal async Task<string?> LockDefinitionAsync(long id, CancellationToken cancellationToken = default)
    {
        await using var command = NewCommand("SELECT definition::text FROM custom_alert_rules WHERE id = $1 FOR UPDATE");
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint, Value = id });
        return await command.ExecuteScalarAsync(cancellationToken) as string;
    }

    /// <summary>The storage name of a registered server (the name a rule's scope lists), or <c>null</c> when there is none (#5915).</summary>
    internal async Task<string?> StorageServerNameAsync(int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = NewCommand("SELECT server_name FROM servers WHERE server_id = $1");
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = serverId });
        return await command.ExecuteScalarAsync(cancellationToken) as string;
    }

    /// <summary>Lists every rule as a lightweight summary (no <c>definition</c>), ordered by name.</summary>
    public async Task<IReadOnlyList<CustomAlertRuleSummary>> ListAsync(CancellationToken cancellationToken = default)
    {
        var results = new List<CustomAlertRuleSummary>();
        await using var command = NewCommand(ListSql);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            results.Add(new CustomAlertRuleSummary(
                reader.GetInt64(0),
                reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.GetBoolean(3),
                reader.GetInt32(4),
                reader.GetDateTime(5),
                reader.IsDBNull(6) ? null : reader.GetString(6),
                // last_fired: naive-UTC like updated_at (timestamp column -> Kind=Unspecified), NULL when never fired.
                reader.IsDBNull(7) ? (DateTime?)null : reader.GetDateTime(7),
                reader.IsDBNull(8) ? (DateTime?)null : reader.GetDateTime(8)));
        }

        return results;
    }

    /// <summary>Reads every ENABLED rule in full — the evaluator's per-sweep read.</summary>
    public async Task<IReadOnlyList<CustomAlertRule>> ListEnabledAsync(CancellationToken cancellationToken = default)
    {
        var results = new List<CustomAlertRule>();
        await using var command = NewCommand(ListEnabledSql);
        // Read one beyond the cap: the evaluator's ceiling trims to the cap and warns if this extra row is present.
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = EnabledRuleCap + 1 });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            results.Add(ReadFullRule(reader));
        }

        return results;
    }

    /// <summary>
    /// Resolves each fleet-tag id to the server ids under its whole subtree, the tag plus every descendant tag's directly-assigned servers
    /// (#3367), in one round-trip via <see cref="ListTagMembersSql"/>. The one shared tag-membership read: the evaluator calls it on the
    /// owner pool and the evaluate-now test tool on the mcp/viewer pool, both of which hold <c>SELECT</c> on <c>config.server_tags</c> and
    /// <c>config.server_tag_map</c>. A tag that resolves to no servers is absent from the map (the rule matches no server). Returns an
    /// empty map for an empty input without touching the store.
    /// </summary>
    public async Task<IReadOnlyDictionary<int, IReadOnlySet<int>>> ListTagMembersAsync(
        IReadOnlyCollection<int> tagIds, CancellationToken cancellationToken = default)
    {
        if (tagIds.Count == 0)
        {
            return new Dictionary<int, IReadOnlySet<int>>();
        }

        var byTag = new Dictionary<int, HashSet<int>>();
        await using var command = NewCommand(ListTagMembersSql);
        command.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = System.Linq.Enumerable.ToArray(tagIds) });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var tagId = reader.GetInt32(0);
            var serverId = reader.GetInt32(1);
            if (!byTag.TryGetValue(tagId, out var set))
            {
                set = new HashSet<int>();
                byTag[tagId] = set;
            }

            set.Add(serverId);
        }

        var result = new Dictionary<int, IReadOnlySet<int>>(byTag.Count);
        foreach (var pair in byTag)
        {
            result[pair.Key] = pair.Value;
        }

        return result;
    }

    /// <summary>Reads one rule in full (with <c>definition</c>), or <see cref="CustomAlertRuleResult.NotFound"/>.</summary>
    public async Task<CustomAlertRuleResult> GetAsync(long id, CancellationToken cancellationToken = default)
    {
        await using var command = NewCommand(GetSql);
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = id });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return new CustomAlertRuleResult.NotFound();
        }

        return new CustomAlertRuleResult.Ok(ReadFullRule(reader));
    }

    /// <summary>A create with no expiry (the rule never expires). See the overload that takes <c>expiresAtUtc</c> (#6235).</summary>
    public Task<CustomAlertRuleResult> CreateAsync(
        string name, string? description, string definitionJson, bool enabled, string? updatedBy,
        CancellationToken cancellationToken = default) =>
        CreateAsync(name, description, definitionJson, enabled, updatedBy, null, cancellationToken);

    /// <summary>
    /// Inserts a new rule. Returns <see cref="CustomAlertRuleResult.Ok"/> with the stored row (version 1),
    /// <see cref="CustomAlertRuleResult.Conflict"/> on a duplicate name (23505), or <see cref="CustomAlertRuleResult.Invalid"/> on a
    /// failed argument guard or when an ENABLED create would push the enabled count over <see cref="EnabledRuleCap"/>. A DISABLED create
    /// is always allowed. The caller validates <paramref name="definitionJson"/>'s structure first.
    /// </summary>
    public async Task<CustomAlertRuleResult> CreateAsync(
        string name, string? description, string definitionJson, bool enabled, string? updatedBy,
        DateTime? expiresAtUtc, CancellationToken cancellationToken = default)
    {
        var invalid = ValidateArgs(name, definitionJson);
        if (invalid is not null)
        {
            return invalid;
        }

        // A disabled rule never evaluates, so it does not count against the cap and takes the plain insert.
        if (!enabled)
        {
            return await InsertDisabledAsync(name, description, definitionJson, updatedBy, expiresAtUtc, cancellationToken);
        }

        // An ENABLED create must not push the enabled count over the cap. Serialize the count-then-insert with a
        // transaction-scoped advisory lock so two concurrent enabled creates cannot both pass a stale under-cap
        // count (the conditional insert alone, under READ COMMITTED, would let that phantom race through).
        await using var scope = await OpenScopeAsync(cancellationToken);
        var connection = scope.Connection;
        var transaction = scope.Transaction!;
        await AcquireCapLockAsync(connection, transaction, cancellationToken);

        await using var command = new NpgsqlCommand(InsertEnabledIfUnderCapSql, connection, transaction)
        {
            CommandTimeout = _commandTimeoutSeconds,
        };
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = name });                                 // $1
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Jsonb, Value = definitionJson }); // $2
        AddNullableText(command, description);                                                                      // $3
        AddNullableText(command, updatedBy);                                                                        // $4
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = EnabledRuleCap });                          // $5
        AddNullableTimestamp(command, expiresAtUtc);                                                                // $6

        try
        {
            CustomAlertRule? row = null;
            await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
            {
                if (await reader.ReadAsync(cancellationToken))
                {
                    row = ReadFullRule(reader);
                }
            }

            if (row is null)
            {
                // 0 rows: the cap guard failed (enabled count already at the cap). Nothing was inserted.
                await scope.RollbackAsync(cancellationToken);
                return new CustomAlertRuleResult.Invalid(EnabledCapCreateMessage);
            }

            await scope.CommitAsync(cancellationToken);
            return new CustomAlertRuleResult.Ok(row);
        }
        catch (PostgresException ex) when (ex.SqlState == UniqueViolation)
        {
            await scope.RollbackAsync(cancellationToken);
            return new CustomAlertRuleResult.Conflict($"An alert rule named '{name}' already exists.");
        }
    }

    /// <summary>The plain insert for a DISABLED rule (no cap check needed). Shares the create result contract.</summary>
    private async Task<CustomAlertRuleResult> InsertDisabledAsync(
        string name, string? description, string definitionJson, string? updatedBy, DateTime? expiresAtUtc, CancellationToken cancellationToken)
    {
        await using var command = NewCommand(InsertSql);
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = name });                                 // $1
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Jsonb, Value = definitionJson }); // $2
        AddNullableText(command, description);                                                                      // $3
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = false });                                  // $4 (disabled)
        AddNullableText(command, updatedBy);                                                                        // $5
        AddNullableTimestamp(command, expiresAtUtc);                                                                // $6

        try
        {
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            await reader.ReadAsync(cancellationToken);
            return new CustomAlertRuleResult.Ok(ReadFullRule(reader));
        }
        catch (PostgresException ex) when (ex.SqlState == UniqueViolation)
        {
            return new CustomAlertRuleResult.Conflict($"An alert rule named '{name}' already exists.");
        }
    }

    /// <summary>
    /// Updates a rule under optimistic concurrency. Returns <see cref="CustomAlertRuleResult.Ok"/> with the new row (version bumped),
    /// <see cref="CustomAlertRuleResult.Conflict"/> on a stale <paramref name="expectedVersion"/> or a duplicate name,
    /// <see cref="CustomAlertRuleResult.NotFound"/> when the id is gone, or <see cref="CustomAlertRuleResult.Invalid"/> on a failed
    /// argument guard or a disabled-&gt;enabled transition past <see cref="EnabledRuleCap"/> (else creating disabled then enabling would
    /// bypass the cap). Disabling, or re-saving an enabled rule, is never capped.
    /// </summary>
    public async Task<CustomAlertRuleResult> UpdateAsync(
        long id, string name, string? description, string definitionJson, bool enabled, int expectedVersion,
        string? updatedBy, DateTime? expiresAtUtc, CancellationToken cancellationToken = default)
    {
        var invalid = ValidateArgs(name, definitionJson);
        if (invalid is not null)
        {
            return invalid;
        }

        // Disabling, or staying disabled, can never increase the enabled count, so it takes the plain versioned
        // update. Only a transition to enabled has to be checked against (and serialized around) the cap.
        // A rule that is disabled, or already past its expiry (#6235), is not active after this write either, so it takes the plain
        // update and neither needs nor consumes a cap slot.
        if (!enabled || (expiresAtUtc is { } expiry && expiry <= DateTime.UtcNow))
        {
            return await UpdateInactiveAsync(id, name, description, definitionJson, enabled, expectedVersion, updatedBy, expiresAtUtc, cancellationToken);
        }

        await using var scope = await OpenScopeAsync(cancellationToken);
        var connection = scope.Connection;
        var transaction = scope.Transaction!;
        await AcquireCapLockAsync(connection, transaction, cancellationToken);

        await using var command = new NpgsqlCommand(UpdateEnableIfUnderCapSql, connection, transaction)
        {
            CommandTimeout = _commandTimeoutSeconds,
        };
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = id });                                     // $1
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = name });                                 // $2
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Jsonb, Value = definitionJson }); // $3
        AddNullableText(command, description);                                                                      // $4
        AddNullableText(command, updatedBy);                                                                        // $5
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = expectedVersion });                         // $6
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = EnabledRuleCap });                          // $7
        AddNullableTimestamp(command, expiresAtUtc);                                                                // $8

        try
        {
            CustomAlertRule? row = null;
            await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
            {
                if (await reader.ReadAsync(cancellationToken))
                {
                    row = ReadFullRule(reader);
                }
            }

            if (row is not null)
            {
                await scope.CommitAsync(cancellationToken);
                return new CustomAlertRuleResult.Ok(row);
            }

            // 0 rows: id gone, stale version, OR (the row was disabled AND the cap is reached). Probe under the
            // same lock to tell the cap refusal apart from a NotFound / stale-version Conflict.
            var classified = await ClassifyMissedEnableAsync(connection, transaction, id, expectedVersion, cancellationToken);
            await scope.RollbackAsync(cancellationToken);
            return classified;
        }
        catch (PostgresException ex) when (ex.SqlState == UniqueViolation)
        {
            await scope.RollbackAsync(cancellationToken);
            return new CustomAlertRuleResult.Conflict($"An alert rule named '{name}' already exists.");
        }
    }

    /// <summary>The plain versioned update for a rule that is not active after the write: disabled, or already past its expiry (no cap check needed).</summary>
    private async Task<CustomAlertRuleResult> UpdateInactiveAsync(
        long id, string name, string? description, string definitionJson, bool enabled, int expectedVersion, string? updatedBy,
        DateTime? expiresAtUtc, CancellationToken cancellationToken)
    {
        await using var command = NewCommand(UpdateSql);
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = id });                                     // $1
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = name });                                 // $2
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Jsonb, Value = definitionJson }); // $3
        AddNullableText(command, description);                                                                      // $4
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = enabled });                                // $5
        AddNullableText(command, updatedBy);                                                                        // $6
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = expectedVersion });                         // $7
        AddNullableTimestamp(command, expiresAtUtc);                                                                // $8

        try
        {
            await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
            {
                if (await reader.ReadAsync(cancellationToken))
                {
                    return new CustomAlertRuleResult.Ok(ReadFullRule(reader));
                }
            }
        }
        catch (PostgresException ex) when (ex.SqlState == UniqueViolation)
        {
            return new CustomAlertRuleResult.Conflict($"An alert rule named '{name}' already exists.");
        }

        /* 0 rows updated: the id is gone (NotFound) or the version moved under us (stale Conflict). */
        return await ClassifyMissedUpdateAsync(id, cancellationToken);
    }

    /// <summary>Takes the transaction-scoped advisory lock that serializes the enabled-rule cap's
    /// count-then-write critical section. Released automatically when the transaction commits or rolls back.</summary>
    private async Task AcquireCapLockAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(AcquireEnabledCapLockSql, connection, transaction)
        {
            CommandTimeout = _commandTimeoutSeconds,
        };
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = EnabledCapAdvisoryLockKey });
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>Disambiguates a 0-row enable (see <see cref="UpdateEnableIfUnderCapSql"/>): NotFound when the id
    /// is gone, Conflict on a stale version, else Invalid (the cap) — because a matching version on a row that
    /// was NOT already enabled means the cap guard is the only clause that could have failed. Runs on the same
    /// connection/transaction (still holding the cap lock) so it sees a consistent snapshot.</summary>
    private async Task<CustomAlertRuleResult> ClassifyMissedEnableAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, long id, int expectedVersion,
        CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(EnabledStateProbeSql, connection, transaction)
        {
            CommandTimeout = _commandTimeoutSeconds,
        };
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = id });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return new CustomAlertRuleResult.NotFound();
        }

        var currentVersion = reader.GetInt32(0);
        var currentEnabled = reader.GetBoolean(1);
        if (currentVersion != expectedVersion)
        {
            return new CustomAlertRuleResult.Conflict(
                $"This rule was changed by someone else (current version {currentVersion}). Reload it and re-apply your edit.");
        }

        // Version matched and the row was NOT already enabled, so the ONLY clause that could have blocked the
        // guarded update is the cap: enabling this rule would exceed the limit.
        if (!currentEnabled)
        {
            return new CustomAlertRuleResult.Invalid(EnabledCapEnableMessage);
        }

        // Version matched AND already enabled: the guard's `enabled = true` branch was satisfied, so the update
        // should have fired. Reaching here means the row changed between the update and this probe — report a
        // concurrency conflict rather than inventing a cap error.
        return new CustomAlertRuleResult.Conflict(
            $"This rule was changed by someone else (current version {currentVersion}). Reload it and re-apply your edit.");
    }

    /// <summary>Deletes a rule (its <c>custom_alert_state</c> rows cascade). Returns
    /// <see cref="CustomAlertRuleResult.Ok"/> (no body) when a row was deleted, else
    /// <see cref="CustomAlertRuleResult.NotFound"/>. The caller force-resolves any open incident BEFORE
    /// calling this — the cascade drops the state rows, so the resolve delivery must happen first.</summary>
    public async Task<CustomAlertRuleResult> DeleteAsync(long id, CancellationToken cancellationToken = default)
    {
        await using var command = NewCommand(DeleteSql);
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = id });
        var affected = await command.ExecuteNonQueryAsync(cancellationToken);
        return affected > 0 ? new CustomAlertRuleResult.Ok(null) : new CustomAlertRuleResult.NotFound();
    }

    private async Task<CustomAlertRuleResult> ClassifyMissedUpdateAsync(long id, CancellationToken cancellationToken)
    {
        await using var command = NewCommand(VersionProbeSql);
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = id });
        var current = await command.ExecuteScalarAsync(cancellationToken);
        if (current is null or DBNull)
        {
            return new CustomAlertRuleResult.NotFound();
        }

        var currentVersion = Convert.ToInt32(current, CultureInfo.InvariantCulture);
        return new CustomAlertRuleResult.Conflict(
            $"This rule was changed by someone else (current version {currentVersion}). Reload it and re-apply your edit.");
    }

    /// <summary>
    /// The argument guard applied before any write. It guards only presence and length, so the store is safe to call on its own.
    /// Returns <see cref="CustomAlertRuleResult.Invalid"/> on a bad argument, else null.
    /// </summary>
    internal static CustomAlertRuleResult? ValidateArgs(string? name, string? definitionJson)
    {
        if (string.IsNullOrWhiteSpace(name))
        {
            return new CustomAlertRuleResult.Invalid("'name' is required.");
        }

        if (name.Length > MaxNameLength)
        {
            return new CustomAlertRuleResult.Invalid($"'name' exceeds the maximum length of {MaxNameLength} characters.");
        }

        if (string.IsNullOrWhiteSpace(definitionJson))
        {
            return new CustomAlertRuleResult.Invalid("'definition' is required.");
        }

        return null;
    }

    /// <summary>Reads a full-rule row (column order: id, name, definition, description, enabled, version,
    /// created_at, updated_at, updated_by, expires_at_utc — shared by the SELECT/RETURNING lists). <c>definition</c> is jsonb,
    /// read as its text representation.</summary>
    private static CustomAlertRule ReadFullRule(NpgsqlDataReader reader) => new(
        reader.GetInt64(0),
        reader.GetString(1),
        reader.GetFieldValue<string>(2),
        reader.IsDBNull(3) ? null : reader.GetString(3),
        reader.GetBoolean(4),
        reader.GetInt32(5),
        reader.GetDateTime(6),
        reader.GetDateTime(7),
        reader.IsDBNull(8) ? null : reader.GetString(8),
        reader.IsDBNull(9) ? null : reader.GetDateTime(9));

    /// <summary>A naive-UTC <c>timestamp</c> parameter: the column rejects a Kind=Utc value, so the kind is stripped, never converted (#6235).</summary>
    private static void AddNullableTimestamp(NpgsqlCommand command, DateTime? value) =>
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Timestamp,
            Value = value is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Unspecified) : DBNull.Value,
        });

    private static void AddNullableText(NpgsqlCommand command, string? value) =>
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)value ?? DBNull.Value });
}

/// <summary>A saved custom alert rule in full — the <c>definition</c> is the raw rule JSON text (jsonb).</summary>
public sealed record CustomAlertRule(
    long Id,
    string Name,
    string DefinitionJson,
    string? Description,
    bool Enabled,
    int Version,
    DateTime CreatedAt,
    DateTime UpdatedAt,
    string? UpdatedBy,
    DateTime? ExpiresAtUtc = null)
{
    /// <summary>True when the rule has an expiry that is at or before <paramref name="nowUtc"/> (#6235): the mute rules' meaning, <c>expires_at_utc &lt;= now</c>.</summary>
    public bool IsExpiredAt(DateTime nowUtc) => ExpiresAtUtc is { } e && e <= nowUtc;
}

/// <summary>The lightweight list projection — every field except the <c>definition</c> body. <see cref="LastFired"/>
/// (#3360) is the UTC instant this rule most recently FIRED, or null when it never has — see
/// <see cref="CustomAlertRuleStore.ListSql"/> for how it is correlated on the immutable <c>Custom:&lt;id&gt;</c>
/// fire key (resolve rows excluded).</summary>
public sealed record CustomAlertRuleSummary(
    long Id,
    string Name,
    string? Description,
    bool Enabled,
    int Version,
    DateTime UpdatedAt,
    string? UpdatedBy,
    DateTime? LastFired,
    DateTime? ExpiresAtUtc = null)
{
    /// <summary>True when the rule has an expiry at or before <paramref name="nowUtc"/> (#6235).</summary>
    public bool IsExpiredAt(DateTime nowUtc) => ExpiresAtUtc is { } e && e <= nowUtc;
}

/// <summary>
/// The outcome of a store operation. Closed (the private base constructor blocks external subclassing): <see cref="Ok"/> (the row for
/// read/create/update, null body for delete), <see cref="NotFound"/>, <see cref="Conflict"/> (duplicate name or stale version),
/// <see cref="Invalid"/> (a failed argument guard). The route layer maps these to 200/201/204, 404, 409, 400.
/// </summary>
public abstract record CustomAlertRuleResult
{
    private CustomAlertRuleResult()
    {
    }

    public sealed record Ok(CustomAlertRule? Rule) : CustomAlertRuleResult;

    public sealed record NotFound : CustomAlertRuleResult;

    public sealed record Conflict(string Message) : CustomAlertRuleResult;

    public sealed record Invalid(string Message) : CustomAlertRuleResult;
}
