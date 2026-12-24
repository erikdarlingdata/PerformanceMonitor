/* #10204: the shared oracle for the MCP status word. Lite.Tests and Darling.Tests both compile this one file (a Compile Include with a Link),
   so the stored-state catalog, the tool list, the call arguments, the expected word per tool and state, and the list of intentional
   differences are written once. Each suite seeds its own store the way its other MCP tests do, calls each tool, and hands the answers back
   to Check. A gap on either side fails that side's suite, which is the differential check.

   This file names no product type, so both test projects can compile it. It branches on the `status` field of the answer and never on the
   message text. */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using Xunit;

namespace PerformanceMonitor.TestShared;

/// <summary>What the store holds for a server when a read finds no rows.</summary>
internal enum ParityState
{
    /// <summary>No rows, and the collector never ran: the server has no collection_log row at all.</summary>
    NeverRan,

    /// <summary>No rows, and the collector's newest run is SUCCESS with no note: a true negative.</summary>
    LastRunSucceeded,

    /// <summary>No rows, and the collector's newest run is PERMISSIONS with a note naming the precondition.</summary>
    LastRunNamedSkip,

    /// <summary>The server is an Azure SQL Database (engine edition 5) and has no collection_log row: the collector may not apply there.</summary>
    EngineGap,
}

internal enum ParitySku
{
    Lite,
    Darling,
}

/// <summary>One collection_log row a suite seeds for a state.</summary>
internal sealed record ParityLogRow(string Collector, string Status, string? Note)
{
    /// <summary>How long before now the run was.</summary>
    public TimeSpan Age { get; init; } = TimeSpan.FromMinutes(1);
}

/// <summary>A shared tool, the collector that serves its miss path, and the arguments the call carries beyond the server name.</summary>
internal sealed record ParityTool(string Name, string Collector, IReadOnlyDictionary<string, string> Args);

/// <summary>A (tool, state) where the two products answer different words on purpose.</summary>
internal sealed record ParityDifference(string Tool, ParityState State, ParitySku Sku, string Word, string Reason);

internal static class StatusWordParity
{
    /// <summary>The engine edition a stored Azure SQL Database row carries.</summary>
    public const int AzureSqlDatabaseEdition = 5;

    /// <summary>The engine edition a stored on-premises Enterprise row carries.</summary>
    public const int OnPremisesEdition = 3;

    /// <summary>What a tool answered when it returned data, which has no top-level status.</summary>
    public const string DataWord = "data";

    private static readonly IReadOnlyDictionary<string, string> NoArgs = new Dictionary<string, string>();
    private static readonly IReadOnlyDictionary<string, string> DatabaseArgs = new Dictionary<string, string> { ["database_name"] = "ParityDb" };
    private static readonly IReadOnlyDictionary<string, string> CounterArgs = new Dictionary<string, string> { ["counter_name"] = "Batch Requests/sec" };
    private static readonly IReadOnlyDictionary<string, string> WaitTypeArgs = new Dictionary<string, string> { ["wait_type"] = "CXPACKET" };

    /// <summary>
    /// The tools this suite covers: every read both products wire to the runtime precondition question, plus the three index and object
    /// reads #10202 was about (get_object_usage is wired to the precondition question since #10203), plus a second batch of 15 reads whose
    /// empty answer reads collector state.
    /// </summary>
    public static readonly IReadOnlyList<ParityTool> Tools =
    [
        /* #10204 fourth batch, part D: audit_config, whose no-data answer used the word no_config_data on both products until it joined the vocabulary. Its
           healthy-store state holds no config rows either, so a clean last run is still `unavailable`, as it is for get_server_config. */
        new("audit_config", "server_config", NoArgs),

        /* #10204 fourth batch, part B. Left out: get_alert_history (reads the alert log, which no collector writes), get_daily_summary, get_daily_summary_range and
           get_server_summary (each rolls up the newest rows of every collector and the collection log, not one collector's state). */
        new("get_pvs_stats", "pvs_stats", NoArgs),
        new("get_query_pileups", "query_snapshots", NoArgs),
        new("get_load_by_caller", "query_snapshots", NoArgs),
        new("get_trace_flags", "trace_flags", NoArgs),
        new("get_active_queries", "query_snapshots", NoArgs),

        /* #10204 third batch, part B: 11 more shared reads whose empty answer reads collector state. */
        new("get_file_io_stats", "file_io_stats", NoArgs),
        new("get_memory_clerks", "memory_clerks", NoArgs),
        new("get_memory_grants", "memory_grant_stats", NoArgs),
        new("get_memory_pressure_events", "memory_pressure_events", NoArgs),
        new("get_memory_stats", "memory_stats", NoArgs),
        new("get_perfmon_stats", "perfmon_stats", NoArgs),
        new("get_plan_corrections", "plan_correction", NoArgs),
        new("get_query_store_health", "query_store_health", NoArgs),
        new("get_resource_semaphore", "memory_grant_stats", NoArgs),
        new("get_server_config", "server_config", NoArgs),
        new("get_session_stats", "session_stats", NoArgs),

        new("get_deadlocks", "deadlocks", NoArgs),
        new("get_blocked_process_xml", "blocked_process_report", NoArgs),
        new("get_client_timeouts", "attention", NoArgs),
        new("get_default_trace_events", "default_trace_events", NoArgs),
        new("get_long_query_completions", "long_query_completions", NoArgs),
        new("get_query_store_top", "query_store", NoArgs),
        new("get_running_jobs", "running_jobs", NoArgs),
        new("get_tempdb_trend", "tempdb_stats", NoArgs),
        new("get_object_usage", "index_object_stats", DatabaseArgs),
        new("get_index_usage", "index_object_stats", DatabaseArgs),
        new("get_table_index_sizes", "index_object_stats", DatabaseArgs),

        /* #10204 second batch: the next 15 shared reads whose empty answer depends on collector state. */
        new("get_current_waits_trend", "waiting_tasks", NoArgs),
        new("get_waiting_tasks", "waiting_tasks", NoArgs),
        new("get_query_heatmap", "query_stats", NoArgs),
        new("get_object_locking", "index_object_stats", DatabaseArgs),
        new("get_query_store_duration_trend", "query_store", NoArgs),
        new("get_query_duration_trend", "query_stats", NoArgs),
        new("get_procedure_duration_trend", "procedure_stats", NoArgs),
        new("get_query_store_regressions", "query_store", NoArgs),
        new("get_blocking_stats", "blocked_process_report", NoArgs),
        new("get_cpu_scheduler_pressure", "cpu_scheduler_stats", NoArgs),
        new("get_cpu_utilization", "cpu_utilization", NoArgs),
        new("get_file_io_trend", "file_io_stats", NoArgs),
        new("get_health_parser_significant_waits", "system_health_events", NoArgs),
        new("get_latch_stats", "latch_stats", NoArgs),
        new("get_lock_wait_trend", "wait_stats", NoArgs),
        new("get_memory_trend", "memory_stats", NoArgs),

        /* #10204 third batch, part A. Left out: analyze_query_store_plan (needs a plan id and fetches the plan live), get_resource_use_by_tag (answers empty whenever the store defines no query tag, in every state). */
        new("get_perfmon_trend", "perfmon_stats", CounterArgs),
        new("get_plan_cache_bloat", "plan_cache_stats", NoArgs),
        new("get_spinlock_stats", "spinlock_stats", NoArgs),
        new("get_top_procedures_by_cpu", "procedure_stats", NoArgs),
        new("get_top_queries_by_cpu", "query_stats", NoArgs),
        new("get_wait_stats", "wait_stats", NoArgs),
        new("get_wait_types", "wait_stats", NoArgs),
        new("get_blocking_trend", "blocked_process_report", NoArgs),
        new("get_cpu_by_database", "query_stats", NoArgs),
        new("get_database_config", "database_config", NoArgs),
        new("get_database_config_changes", "database_config", NoArgs),
        new("get_server_config_changes", "server_config", NoArgs),
        new("get_trace_flag_changes", "trace_flags", NoArgs),
        new("get_database_scoped_config", "database_scoped_config", NoArgs),
        new("get_database_sizes", "database_size_stats", NoArgs),
        new("get_deadlock_detail", "deadlocks", NoArgs),

        /* #10204 fourth batch, part A. */
        new("get_deadlock_trend", "deadlocks", NoArgs),
        new("get_wait_trend", "wait_stats", WaitTypeArgs),

        /* #10204 fourth batch, part C: the eight system_health parser reads part A left out. Their healthy state is the one a healthy pass leaves (see StoredRows). */
        new("get_health_parser_cpu_tasks", SystemHealthCollector, NoArgs),
        new("get_health_parser_io_issues", SystemHealthCollector, NoArgs),
        new("get_health_parser_memory_broker", SystemHealthCollector, NoArgs),
        new("get_health_parser_memory_conditions", SystemHealthCollector, NoArgs),
        new("get_health_parser_memory_node_oom", SystemHealthCollector, NoArgs),
        new("get_health_parser_scheduler_issues", SystemHealthCollector, NoArgs),
        new("get_health_parser_severe_errors", SystemHealthCollector, NoArgs),
        new("get_health_parser_system_health", SystemHealthCollector, NoArgs),
    ];

    /// <summary>The collector the system_health parser reads serve their miss path from.</summary>
    private const string SystemHealthCollector = "system_health_events";

    /// <summary>
    /// The note a healthy system_health_events pass leaves (#6453): <c>event_file_events=N</c> when the pass read the live session through its
    /// event_file target to the end, N the rows it stored, 0 included. A SUCCESS run with no note is one the per-pass cap stopped, which the
    /// readers do not take for a true negative, so the healthy state carries this note for that one collector and no other.
    /// </summary>
    private const string HealthySystemHealthNote = "event_file_events=0";

    /// <summary>The server name each state is seeded under, so one store holds every state side by side.</summary>
    public static string ServerName(ParityState state) => "parity-" + state.ToString().ToLowerInvariant();

    /// <summary>
    /// The collection_log rows a state holds, for every tool at once: one row per distinct collector, the newest run. Empty for
    /// <see cref="ParityState.NeverRan"/> and <see cref="ParityState.EngineGap"/>.
    /// </summary>
    public static IReadOnlyList<ParityLogRow> StoredRows(ParityState state)
    {
        if (state is ParityState.NeverRan or ParityState.EngineGap)
        {
            return [];
        }

        return Tools.Select(t => t.Collector).Distinct(StringComparer.Ordinal)
            .Select(collector => state == ParityState.LastRunSucceeded
                ? new ParityLogRow(collector, "SUCCESS", collector == SystemHealthCollector ? HealthySystemHealthNote : null)
                : new ParityLogRow(collector, "PERMISSIONS", $"The server principal is not able to access the database \"msdb\" under the current security context ({collector})."))
            .ToArray();
    }

    /// <summary>The server <see cref="CheckStoppedAsync"/> reads: every collector's last good run is older than any default window.</summary>
    public const string StoppedServerName = "parity-stopped";

    /// <summary>
    /// The runs of <see cref="StoppedServerName"/> (#12948): one good run per collector, 40 days old, and a fresh one of a collector no shared
    /// tool reads, so the server itself is online.
    /// </summary>
    public static IReadOnlyList<ParityLogRow> StoppedRows() =>
        StoredRows(ParityState.LastRunSucceeded).Select(row => row with { Age = TimeSpan.FromDays(40) })
            .Append(new ParityLogRow("server_properties", "SUCCESS", null))
            .ToArray();

    /// <summary>Tools that answer <c>empty</c> for <see cref="StoppedServerName"/> because they read the newest capture and not a time range.</summary>
    private static readonly string[] ReadsNoRange =
    [
        "get_pvs_stats",
        "get_trace_flags",
        "get_index_usage",
        "get_table_index_sizes",
        "get_object_locking",
        /* It lists the last 90 days, which reach back past the 40 days the collector has been stopped. */
        "get_object_usage",
    ];

    /// <summary>
    /// #12948: no tool may answer <c>empty</c>, the word for a true negative, over a range in which its collector did not run. Fails once,
    /// naming every tool that does.
    /// </summary>
    public static async Task CheckStoppedAsync(ParitySku sku, Func<ParityTool, string, Task<string>> call)
    {
        var allClear = new List<string>();
        foreach (var tool in Tools)
        {
            var answer = await call(tool, StoppedServerName);
            if (StatusOf(answer) == "empty" && !ReadsNoRange.Contains(tool.Name, StringComparer.Ordinal))
            {
                allClear.Add($"{tool.Name}: {answer}");
            }
        }

        Assert.True(allClear.Count == 0, $"{allClear.Count} {sku} tools call a range quiet that nothing watched:\n" + string.Join("\n", allClear));
    }

    /// <summary>The engine edition a state stores for its server.</summary>
    public static int EngineEdition(ParityState state) =>
        state == ParityState.EngineGap ? AzureSqlDatabaseEdition : OnPremisesEdition;

    /// <summary>Reads whose empty path never asks the collector's newest run for a named skip, so a denied run reads as `unavailable` on both products (#10204).</summary>
    private static readonly string[] OpenGapNamedSkip =
    [
    ];

    /// <summary>
    /// The ONE list of intentional differences. Anything not listed here must answer the same word on both products.
    /// </summary>
    public static readonly IReadOnlyList<ParityDifference> IntentionalDifferences =
    [
        /* Open gap, see the #10204 second batch PR body: these reads answer `unavailable` on both products when the collector's newest run
           recorded a named skip, where the first batch's reads answer `precondition`. The words above are what both products SHOULD answer;
           these rows pin what both answer today, so the pair still agrees and a fix on one side only fails that side. Delete a tool from
           OpenGapNamedSkip when both products answer `precondition` for it. */
        .. OpenGapNamedSkip.SelectMany(tool => new[] { ParitySku.Lite, ParitySku.Darling }.Select(sku =>
            new ParityDifference(tool, ParityState.LastRunNamedSkip, sku, "unavailable", "open gap, see PR body"))),

        /* No other difference: Lite and Darling answered the same word for every pair on the first run of each batch. Not seeded: Darling's get_object_usage
           also reads the object_inventory collector, which Lite does not have, so a denied object_inventory run with a healthy index_object_stats
           run is a state only Darling can be in. The seeded states leave object_inventory unrun on both. */
    ];

    /// <summary>
    /// The word every product answers for a (tool, state) unless <see cref="IntentionalDifferences"/> lists it. One row per tool, one word
    /// per state in <see cref="ParityState"/> order: never ran, last run succeeded, last run named skip, engine gap.
    ///
    /// <para>The words are what both products answered on the first run of this suite. The suite pins agreement, so a change to a word is
    /// made here once and both suites follow it, and a change on one side only fails that side.</para>
    /// </summary>
    private static readonly IReadOnlyDictionary<string, string[]> CommonWords = new Dictionary<string, string[]>(StringComparer.Ordinal)
    {
        ["audit_config"] = ["unavailable", "unavailable", "precondition", "not_collected"],
        ["get_pvs_stats"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_query_pileups"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_load_by_caller"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_trace_flags"] = ["unavailable", "empty", "precondition", "not_collected"],
        ["get_active_queries"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_file_io_stats"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_memory_clerks"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_memory_grants"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_memory_pressure_events"] = ["unavailable", "empty", "precondition", "not_collected"],
        ["get_memory_stats"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_perfmon_stats"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_plan_corrections"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_query_store_health"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_resource_semaphore"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_server_config"] = ["unavailable", "unavailable", "precondition", "not_collected"],
        ["get_session_stats"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_deadlocks"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_blocked_process_xml"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_client_timeouts"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_default_trace_events"] = ["unavailable", "empty", "precondition", "not_collected"],
        ["get_long_query_completions"] = ["not_collected", "empty", "precondition", "not_collected"],
        ["get_query_store_top"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_running_jobs"] = ["unavailable", "empty", "precondition", "not_collected"],
        ["get_tempdb_trend"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_object_usage"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_index_usage"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_table_index_sizes"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_current_waits_trend"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_waiting_tasks"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_query_heatmap"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_object_locking"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_query_store_duration_trend"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_query_duration_trend"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_procedure_duration_trend"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_query_store_regressions"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_blocking_stats"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_cpu_scheduler_pressure"] = ["unavailable", "unavailable", "precondition", "not_collected"],
        ["get_cpu_utilization"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_file_io_trend"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_health_parser_significant_waits"] = ["unavailable", "empty", "precondition", "not_collected"],
        ["get_latch_stats"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_lock_wait_trend"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_memory_trend"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_perfmon_trend"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_plan_cache_bloat"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_spinlock_stats"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_top_procedures_by_cpu"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_top_queries_by_cpu"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_wait_stats"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_wait_types"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_blocking_trend"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_cpu_by_database"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_database_config"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_database_config_changes"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_server_config_changes"] = ["unavailable", "empty", "precondition", "not_collected"],
        ["get_trace_flag_changes"] = ["unavailable", "empty", "precondition", "not_collected"],
        ["get_database_scoped_config"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_database_sizes"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_deadlock_detail"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_deadlock_trend"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_wait_trend"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_health_parser_cpu_tasks"] = ["unavailable", "empty", "precondition", "not_collected"],
        ["get_health_parser_io_issues"] = ["unavailable", "empty", "precondition", "not_collected"],
        ["get_health_parser_memory_broker"] = ["unavailable", "empty", "precondition", "not_collected"],
        ["get_health_parser_memory_conditions"] = ["unavailable", "empty", "precondition", "not_collected"],
        ["get_health_parser_memory_node_oom"] = ["unavailable", "empty", "precondition", "not_collected"],
        ["get_health_parser_scheduler_issues"] = ["unavailable", "empty", "precondition", "not_collected"],
        ["get_health_parser_severe_errors"] = ["unavailable", "empty", "precondition", "not_collected"],
        ["get_health_parser_system_health"] = ["unavailable", "empty", "precondition", "not_collected"],
    };

    /// <summary>The status word a product must answer for a tool on a state.</summary>
    public static string ExpectedWord(ParityTool tool, ParityState state, ParitySku sku)
    {
        var difference = IntentionalDifferences.FirstOrDefault(d => d.Tool == tool.Name && d.State == state && d.Sku == sku);
        return difference?.Word ?? CommonWords[tool.Name][(int)state];
    }

    /// <summary>The top-level <c>status</c> of an answer, or <see cref="DataWord"/> when the answer is data and carries none.</summary>
    public static string StatusOf(string json)
    {
        using var document = JsonDocument.Parse(json);
        return document.RootElement.ValueKind == JsonValueKind.Object
            && document.RootElement.TryGetProperty("status", out var status)
            && status.ValueKind == JsonValueKind.String
                ? status.GetString()!
                : DataWord;
    }

    /// <summary>
    /// Calls every (tool, state) through <paramref name="call"/> and fails once, naming every pair that answered a word other than the
    /// oracle's. A tool that throws is reported as <c>threw</c> with the exception type, so one broken read does not hide the others.
    /// </summary>
    public static async Task CheckAsync(ParitySku sku, Func<ParityTool, ParityState, Task<string>> call)
    {
        var mismatches = new List<string>();
        var checkedPairs = 0;

        foreach (var state in Enum.GetValues<ParityState>())
        {
            foreach (var tool in Tools)
            {
                checkedPairs++;
                var expected = ExpectedWord(tool, state, sku);
                string actual;
                try
                {
                    actual = StatusOf(await call(tool, state));
                }
                catch (Exception ex)
                {
                    actual = "threw " + ex.GetType().Name + ": " + ex.Message;
                }

                if (!string.Equals(expected, actual, StringComparison.Ordinal))
                {
                    mismatches.Add($"{sku} {tool.Name} on {state}: expected '{expected}', answered '{actual}'");
                }
            }
        }

        Assert.True(checkedPairs >= Tools.Count * 3, $"only {checkedPairs} tool and state pairs were checked: the oracle is broken");
        Assert.True(
            mismatches.Count == 0,
            $"{mismatches.Count} of {checkedPairs} {sku} status words differ from the shared oracle:\n" + string.Join("\n", mismatches));
    }
}
