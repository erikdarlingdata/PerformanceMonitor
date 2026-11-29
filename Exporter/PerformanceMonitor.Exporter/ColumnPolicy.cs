using System.Text.RegularExpressions;

namespace PerformanceMonitor.Exporter;

/// <summary>
/// What a store-side projection does with one column, before it is ever sent.
/// </summary>
public enum ColumnAction
{
    Drop,
    KeepWhen,
}

/// <summary>
/// One column's action in a <see cref="TablePolicy"/>. <see cref="PredicateSql"/> and
/// <see cref="TruncateChars"/> only apply to <see cref="ColumnAction.KeepWhen"/>.
/// </summary>
public sealed record ColumnRule(string Column, ColumnAction Action, string? PredicateSql = null, int? TruncateChars = null);

/// <summary>
/// The full column policy for one table. <see cref="KeepOnly"/>, when set, is a keep-list: the projection is the
/// discovered columns intersected with the list, so a new store column is dropped by default. <see cref="Version"/> is
/// the policy_version stamped into the manifest; it must be bumped whenever a rule changes.
/// </summary>
public sealed record TablePolicy(IReadOnlyList<ColumnRule> Rules, IReadOnlyList<string>? KeepOnly = null, int Version = 1);

/// <summary>
/// The hard deny-list and per-table column policies for the optional-table export path.
/// </summary>
public static class ColumnPolicies
{
    /// <summary>
    /// Tables that can never be exported, whatever the registry, --also, --tables or
    /// optional-tables.txt say.
    /// </summary>
    public static readonly IReadOnlySet<string> DenyTables = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
    {
        "config.config_monitored_servers",
        "config.config_notification",
        "config.config_notification_routes",
    };

    // (?i)(password|_url$|routing_key|^smtp_|^username$|^host$|proxy) — the column-name tripwire. This catches a
    // future config table that holds secrets. NOTE: this regex matches endpoint_url too (it ends in "_url"). Scoping
    // the tripwire to the config schema only (so collect.ag_replica_states.endpoint_url is unaffected) is a later
    // later change.s job — this type has no per-table scoping yet.
    private static readonly Regex SecretLikeColumnRegex = new(
        "(?i)(password|_url$|routing_key|^smtp_|^username$|^host$|proxy)",
        RegexOptions.Compiled);

    /// <summary>
    /// Normalizes quoting, case and whitespace. A bare name (no schema qualifier) matches any
    /// schema in <see cref="DenyTables"/>.
    /// </summary>
    public static bool IsDenied(string requested)
    {
        if (string.IsNullOrWhiteSpace(requested))
        {
            return false;
        }

        var normalized = requested.Trim().Replace("\"", string.Empty);

        foreach (var denied in DenyTables)
        {
            if (string.Equals(normalized, denied, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }

            var dot = denied.IndexOf('.');
            var deniedBareName = dot >= 0 ? denied[(dot + 1)..] : denied;

            if (string.Equals(normalized, deniedBareName, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>The column-name tripwire.</summary>
    public static bool IsSecretLikeColumn(string column)
    {
        return !string.IsNullOrEmpty(column) && SecretLikeColumnRegex.IsMatch(column);
    }

    /// <summary>The columns a table's policy drops, by name. Empty when the table has no policy or the policy drops nothing.</summary>
    public static IReadOnlySet<string> DroppedColumns(string table)
    {
        return For(table)?.Rules
            .Where(r => r.Action == ColumnAction.Drop)
            .Select(r => r.Column)
            .ToHashSet(StringComparer.Ordinal)
            ?? new HashSet<string>(StringComparer.Ordinal);
    }

    /// <summary>Returns the column policy for a table, by bare name, or null if none applies.</summary>
    public static TablePolicy? For(string table)
    {
        return table switch
        {
            "config_alert_log" => new TablePolicy(
                Rules: new[] { new ColumnRule("send_error", ColumnAction.Drop) },
                Version: 1),

            // job_history_id is the store's own surrogate key: it means nothing outside this store, and the same
            // reasoning drops analysis_findings.finding_id below. Version 2 added the drop.
            "job_history" => new TablePolicy(
                Rules: new[]
                {
                    new ColumnRule("job_history_id", ColumnAction.Drop),
                    new ColumnRule("message", ColumnAction.KeepWhen, PredicateSql: "\"run_status\" <> 1", TruncateChars: 2000),
                },
                Version: 2),

            // The plan XML reaches the export through plan_shape and the plan_* feature tables, which QuerySnapshotsExporter
            // builds from query_plan. It is never exported inline, so both plan columns are out of the fact row.
            // QuerySnapshotsExporter reads this list for its fact columns; query_plan is read separately, last, to
            // build those plan tables.
            // login_name and host_name name people and client machines (owner decision 2026-11-29): the table is kept,
            // those two columns are not exported. Version 2 added the two drops.
            "query_snapshots" => new TablePolicy(
                Rules: new[]
                {
                    new ColumnRule("query_plan", ColumnAction.Drop),
                    new ColumnRule("live_query_plan", ColumnAction.Drop),
                    new ColumnRule("login_name", ColumnAction.Drop),
                    new ColumnRule("host_name", ColumnAction.Drop),
                },
                Version: 2),

            // text_sample is up to 4,000 characters of query text kept per sighting; the sighting's key, caller fields
            // and counts are what the export needs.
            "query_tag_sightings" => new TablePolicy(
                Rules: new[] { new ColumnRule("text_sample", ColumnAction.Drop) },
                Version: 1),

            "analysis_findings" => new TablePolicy(
                Rules: new[] { new ColumnRule("finding_id", ColumnAction.Drop) },
                Version: 1),

            // Login and client-machine names are people columns (owner decision 2026-11-29), and the *_id is the store's own
            // surrogate key, dropped for the same reason as finding_id. text_data stays, in clear (see the registry entry).
            "default_trace_events" => new TablePolicy(
                Rules: new[]
                {
                    new ColumnRule("default_trace_event_id", ColumnAction.Drop),
                    new ColumnRule("login_name", ColumnAction.Drop),
                    new ColumnRule("session_login_name", ColumnAction.Drop),
                    new ColumnRule("host_name", ColumnAction.Drop),
                },
                Version: 1),

            // nt_username and server_principal_name are login names (owner decision 2026-11-29); the table has no host column.
            // long_query_completion_id is the store's own surrogate key, dropped for the same reason as finding_id. statement_text,
            // client_app_name and result stay.
            "long_query_completions" => new TablePolicy(
                Rules: new[]
                {
                    new ColumnRule("long_query_completion_id", ColumnAction.Drop),
                    new ColumnRule("nt_username", ColumnAction.Drop),
                    new ColumnRule("server_principal_name", ColumnAction.Drop),
                },
                Version: 1),

            // change_login and change_host name the person and the machine that changed the object (owner decision 2026-11-29);
            // change_app stays. The table is Blocked in the registry today; the policy is in place for when it is offered.
            "schema_objects" => new TablePolicy(
                Rules: new[]
                {
                    new ColumnRule("change_login", ColumnAction.Drop),
                    new ColumnRule("change_host", ColumnAction.Drop),
                },
                Version: 1),

            // attention_event_id is the store's own surrogate key, dropped for the same reason as finding_id.
            "attention_events" => new TablePolicy(
                Rules: new[] { new ColumnRule("attention_event_id", ColumnAction.Drop) },
                Version: 1),

            // role_name is a database role name (a person or service account), owner decision 2026-11-29. The rows stay:
            // the setting, its database scope and its value are what the export needs.
            "pg_server_config" => new TablePolicy(
                Rules: new[] { new ColumnRule("role_name", ColumnAction.Drop) },
                Version: 1),

            "pg_log_events" => new TablePolicy(
                Rules: Array.Empty<ColumnRule>(),
                KeepOnly: new[]
                {
                    "collection_time",
                    "occurred_at",
                    "family",
                    "severity",
                    "sqlstate",
                    "database_name",
                    "relation_name",
                    "statement_fingerprint",
                    "bytes",
                    "duration_ms",
                    "pages_removed",
                    "pages_remaining",
                    "tuples_removed",
                    "tuples_remaining",
                    "buffer_hits",
                    "buffer_misses",
                    "buffer_dirtied",
                    "wal_records",
                    "wal_bytes",
                    "is_analyze",
                    "server_name",
                    "pid",
                },
                Version: 1),

            _ => null,
        };
    }
}
