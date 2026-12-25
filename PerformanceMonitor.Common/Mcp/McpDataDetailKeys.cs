/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Collections.Frozen;
using System.Text;

namespace PerformanceMonitor.Common;

/// <summary>What a field holds, as far as <c>mcp.dataDetail</c> is concerned (#5632). Each class is one row of the
/// field table in <see cref="McpDataDetailKeys"/>.</summary>
public enum McpDataDetailClass
{
    /// <summary>Object and database names, counts, durations, waits, times, program names, and every field the table
    /// does not list: kept at every level.</summary>
    Kept = 0,

    /// <summary>Statement text, mute-rule patterns, error text, and the statement text inside deadlock and
    /// blocked-process input buffers: literals replaced under <c>maskLiterals</c>, withheld under
    /// <c>metadataOnly</c>.</summary>
    Statement = 1,

    /// <summary>Parameter values: replaced under <c>maskLiterals</c>, withheld under <c>metadataOnly</c>.</summary>
    ParameterValue = 2,

    /// <summary>Logins: kept under <c>maskLiterals</c>, masked under <c>metadataOnly</c>.</summary>
    Login = 3,

    /// <summary>Client host names and addresses: kept under <c>maskLiterals</c>, masked under
    /// <c>metadataOnly</c>.</summary>
    Host = 4,
}

/// <summary>
/// The field table of <c>mcp.dataDetail</c> (#5632): JSON keys, alert context labels and plan XML names whose values are
/// not kept at every level.
/// <list type="table">
/// <listheader><term>Class</term><description>maskLiterals / metadataOnly</description></listheader>
/// <item><term>statement text, mute-rule patterns, error text</term><description>literals replaced / withheld</description></item>
/// <item><term>plan XML values (<c>SensitiveStatements.IsPlanValueAttribute</c>, any showplan-shaped value)</term>
/// <description>values replaced / withheld</description></item>
/// <item><term>deadlock and blocked-process <c>inputbuf</c> and <c>frame</c></term><description>literals replaced /
/// withheld</description></item>
/// <item><term>parameter values</term><description>replaced / withheld</description></item>
/// <item><term>logins, host names</term><description>kept / masked</description></item>
/// <item><term>object and database names, counts, durations, waits, times, program names</term><description>kept /
/// kept (not listed here)</description></item>
/// </list>
/// A name that is harmless in another tool is in <see cref="McpDataDetailToolFields"/> instead (#13141).
/// A name is matched after <see cref="Normalize"/> (lower case, no <c>_ - .</c> or blanks).
/// </summary>
public static class McpDataDetailKeys
{
    private static readonly (McpDataDetailClass Class, string[] Names)[] s_table =
    {
        (McpDataDetailClass.Statement, new[]
        {
            // Statement text, under the names the readers and their row types use.
            "query_text", "sql_text", "statement_text", "statement", "query", "text", "batch_text", "command_text",
            "full_query_text", "sample_query_text", "sample_text", "sql_normalized", "normalized_text",
            "parameterized_text", "query_sql_text", "stmt_text", "statement_sql_text", "module_definition",
            "victim_statement", "victim_sql_text", "victim_query",
            "blocked_sql_text", "blocking_sql_text", "blocked_query", "blocking_query", "bad_actor_query",
            "input_buffer", "inputbuf", "frame", "most_recent_sql_text", "last_sql_text", "current_query",
            // A plan guide's definition (drop_plan_guide's before.guide and its journal row): the guide's batch text (or an
            // OBJECT guide's module name) and its hint string, whose OPTIMIZE FOR (@p = ...) holds literals. Every other
            // "hints" key in an answer holds an object, whose own keys are judged; only a string "hints" value is masked.
            "module_or_batch", "hints",
            // get_query_repro_script: the statement plus one DECLARE per sniffed parameter value, so the values go with
            // the statement (replaced under maskLiterals, withheld under metadataOnly).
            "script", "repro_script",
            // get_default_trace_events: the trace's TextData, statement text and "Login failed for user '...'
            // [CLIENT: ...]" lines, so its login and client address go with the withheld text under metadataOnly.
            "text_data",
            // get_query_heatmap: each cell's top statement.
            "top_query_text",
            // get_finops_optimization (query rows): a 200-character statement preview.
            "query_preview",
            // get_pg_blocking: the chain root's and the worst victim's statements.
            "root_query", "worst_victim_query",
            // The alert context labels that hold a statement (AlertContextBuilders) and the flattened detail text
            // that repeats them. "Process A" to "Process D" are the deadlock party facts
            // (DeadlockGraphSummary.PartyLabel, MaxParties = 4), each with that party's statement.
            "Victim SQL", "Blocking Query", "Blocked Query", "detail_text", "body",
            "Process A", "Process B", "Process C", "Process D",
            // Mute-rule patterns.
            "query_text_pattern", "query_pattern", "text_pattern", "pattern", "sql_text_pattern",
            // get_mute_rules (Darling and Lite): the rule's one-line match summary, which quotes its query pattern.
            "match_summary",
            // Error text.
            "error_message", "message_text", "last_error", "last_error_truncated", "last_message", "error",
            "errors",
            // get_alert_history (Darling and Lite): why a notification was not delivered, which can quote a channel's URL
            // or the login a mail server refused.
            "send_error",
            // list_servers and get_collection_health (#7590): why the service could not connect to a server, which is the
            // connect exception's message, so it can quote the host, the port or the login the server refused.
            "last_connect_error",
            // get_service_starts (#9415): why a migration rung failed, the database error's message, which can quote a connection detail or
            // a value from the statement that failed.
            "error_text",
            // get_pg_log_summary: one log line of each error group.
            "example_message",
            // get_pg_patroni: why the promotion history could not be read, which can hold the REST address or its answer.
            "history_error",
            // Free text that can quote collected text: the generic "message" key (a tool's status sentence, which can
            // quote what the monitored server said) and the job-failure alert context label "Message" (the step's
            // output, normalized to the same entry).
            "message",
            // Definitions: a custom alert rule's definition and an index's (a partial index's predicate holds its
            // literals), from get_custom_alert_rule, get_pg_index_usage and the FinOps index analysis.
            "definition", "index_definition", "original_index_definition",
            // Schema history (#7643): a check constraint's text, a computed column's and a default's expression, an index filter and a view's text.
            "check_definition", "computed_definition", "default_definition", "filter_definition", "view_definition",
            // get_query_store_regressions (#10842): why a row's compiled_parameters is null. A failed live fetch puts the monitored
            // server's error text in it ("Login failed for user '...'"), so it is judged as error text is.
            "compiled_parameters_note",
            // get_query_store_hints (#13141): a hint's text, whose OPTIMIZE FOR (@p = ...) holds literals.
            "query_hint_text",
        }),
        (McpDataDetailClass.ParameterValue, new[]
        {
            "parameter_values", "parameter_value", "param_value", "param_values", "parameters", "compiled_value",
            "runtime_value", "parameter_compiled_value", "parameter_runtime_value", "sniffed_value",
            "ParameterCompiledValue", "ParameterRuntimeValue", "ConstValue", "ScalarString",
            // get_query_store_regressions (#10842): each row's compiled_parameters, an object of parameter name to compiled value.
            // The walker judges every string inside it by this key (IsValueMap), so the names stay and the values are masked.
            "compiled_parameters",
        }),
        (McpDataDetailClass.Login, new[]
        {
            "login_name", "login", "loginname", "original_login_name", "nt_user_name", "nt_username", "user_name",
            "username", "usename", "blocked_login_name", "blocking_login_name", "victim_login_name", "ownerloginname",
            "owner_login_name", "session_login_name", "remediation_username",
            // The tempdb log holder's login (#10369): get_tempdb_trend's log_holder_login_name and the TempDB Log Space alert
            // context's "Holder Login" label.
            "log_holder_login_name", "holder_login", "holder_login_name",
            // The command queue and the agent-change log: who asked for a command, who undid a change, who acted.
            "requested_by", "undone_by", "actor", "paused_by",
            // Who declared a change window (#9485), the same identity as the journal's actor.
            "declared_by",
            // Who made a change: a threshold override's and a server action's set_by, and the investigation writes'
            // closed_by, decided_by, opened_by, saved_by and modified_by echoes, plus a note's author (the brief
            // composer already masks author and decided_by as logins by field name).
            "set_by", "closed_by", "decided_by", "opened_by", "saved_by", "modified_by", "author",
            // Who wrote a record (a known-pattern entry's author and last editor, #6334).
            "created_by", "updated_by",
            // #13141: who marked, dismissed or removed a PerfCast record, who recorded a change, and who revoked a personal token.
            "marked_by", "dismissed_again_by", "removed_by", "recorded_by", "revoked_by",
            // get_pg_cron_jobs (#13141): the role a job runs as.
            "run_as",
            // get_long_running_queries (the trace-based reader): the login that ran the statement.
            "server_principal_name",
            // get_pg_blocking: the chain root's role.
            "root_username",
            // get_pg_server_state database_overrides: the role an ALTER ROLE ... SET names.
            "role_name",
            // The long-running-query exclusions: get_alert_settings' excluded_logins array and the alert context
            // label "Excluded Logins" (one comma-joined string, masked name by name: IsCommaList).
            "excluded_logins",
        }),
        (McpDataDetailClass.Host, new[]
        {
            "host_name", "hostname", "client_hostname", "client_host_name", "client_host", "client_addr",
            "client_address", "client_net_address", "client_ip", "ip_address", "workstation", "workstation_id",
            "blocked_host_name", "blocking_host_name", "victim_host_name",
        }),
    };

    private static readonly FrozenDictionary<string, McpDataDetailClass> s_byName = Build();

    /// <summary>Every listed name, normalized, with its class: the table a census reads.</summary>
    public static IReadOnlyDictionary<string, McpDataDetailClass> Table => s_byName;

    /// <summary>The class of the field named <paramref name="name"/> (a JSON key, a context label, an XML attribute
    /// or element name); <see cref="McpDataDetailClass.Kept"/> for a name the table does not list.</summary>
    public static McpDataDetailClass Classify(string? name) =>
        name is { Length: > 0 } && s_byName.TryGetValue(Normalize(name), out var cls) ? cls : McpDataDetailClass.Kept;

    /// <summary>The login and host names whose value is a comma-joined list of names (the alert context label
    /// <c>Excluded Logins</c>), which the masker numbers name by name; normalized.</summary>
    private static readonly FrozenSet<string> s_commaLists =
        new[] { Normalize("Excluded Logins") }.ToFrozenSet(StringComparer.Ordinal);

    /// <summary>The fields whose value is an object of names to values (#10842: <c>compiled_parameters</c>, parameter name to compiled
    /// value), so the walker judges each string inside the object by the object's own key, not by the inner name; normalized.</summary>
    private static readonly FrozenSet<string> s_valueMaps =
        new[] { Normalize("compiled_parameters") }.ToFrozenSet(StringComparer.Ordinal);

    /// <summary>True when the field named <paramref name="name"/> is an object whose string values take the object's own class.</summary>
    public static bool IsValueMap(string? name) => !string.IsNullOrEmpty(name) && s_valueMaps.Contains(Normalize(name));

    /// <summary>True when the field named <paramref name="name"/> holds a comma-joined list of logins or hosts.</summary>
    public static bool IsCommaList(string? name) => !string.IsNullOrEmpty(name) && s_commaLists.Contains(Normalize(name));

    /// <summary>Lower case with <c>_</c>, <c>-</c>, <c>.</c> and white space removed.</summary>
    public static string Normalize(string name)
    {
        var sb = new StringBuilder(name.Length);
        foreach (char c in name)
        {
            if (c == '_' || c == '-' || c == '.' || char.IsWhiteSpace(c)) continue;
            sb.Append(char.ToLowerInvariant(c));
        }

        return sb.ToString();
    }

    private static FrozenDictionary<string, McpDataDetailClass> Build()
    {
        var map = new Dictionary<string, McpDataDetailClass>(StringComparer.Ordinal);
        foreach (var (cls, names) in s_table)
        {
            foreach (string name in names)
            {
                string key = Normalize(name);
                if (map.TryGetValue(key, out var existing) && existing != cls)
                {
                    throw new InvalidOperationException($"mcp.dataDetail field table lists '{name}' under two classes.");
                }

                map[key] = cls;
            }
        }

        return map.ToFrozenDictionary(StringComparer.Ordinal);
    }
}
