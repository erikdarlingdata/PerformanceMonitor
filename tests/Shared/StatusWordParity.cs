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
internal sealed record ParityLogRow(string Collector, string Status, string? Note);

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

    /// <summary>
    /// The tools this suite covers: every read both products wire to the runtime precondition question, plus the three index and object
    /// reads #10202 was about.
    /// </summary>
    public static readonly IReadOnlyList<ParityTool> Tools =
    [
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
    ];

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
                ? new ParityLogRow(collector, "SUCCESS", null)
                : new ParityLogRow(collector, "PERMISSIONS", $"The server principal is not able to access the database \"msdb\" under the current security context ({collector})."))
            .ToArray();
    }

    /// <summary>The engine edition a state stores for its server.</summary>
    public static int EngineEdition(ParityState state) =>
        state == ParityState.EngineGap ? AzureSqlDatabaseEdition : OnPremisesEdition;

    /// <summary>
    /// The states a tool is not asserted for yet, each with the reason. An entry is a gap in coverage and not a ruling: it goes when the
    /// reason stops being true.
    /// </summary>
    public static readonly IReadOnlyList<(string Tool, ParityState State, string Reason)> NotCovered =
    [
        ("get_object_usage", ParityState.LastRunNamedSkip, "#10203 wires the precondition arm for index_object_stats on both products. Add the state when it merges."),
        ("get_index_usage", ParityState.LastRunNamedSkip, "#10203 wires the precondition arm for index_object_stats on both products. Add the state when it merges."),
        ("get_table_index_sizes", ParityState.LastRunNamedSkip, "#10203 wires the precondition arm for index_object_stats on both products. Add the state when it merges."),
    ];

    /// <summary>
    /// The ONE list of intentional differences. Anything not listed here must answer the same word on both products.
    /// </summary>
    public static readonly IReadOnlyList<ParityDifference> IntentionalDifferences =
    [
        /* None for the tools and states covered so far: Lite and Darling answered the same word for every pair on the first run. */
    ];

    /// <summary>
    /// The word every product answers for a (tool, state) unless <see cref="IntentionalDifferences"/> lists it. One row per tool, one word
    /// per state in <see cref="ParityState"/> order: never ran, last run succeeded, last run named skip, engine gap. "n/a" is a cell listed in
    /// <see cref="NotCovered"/>.
    ///
    /// <para>The words are what both products answered on the first run of this suite. The suite pins agreement, so a change to a word is
    /// made here once and both suites follow it, and a change on one side only fails that side.</para>
    /// </summary>
    private static readonly IReadOnlyDictionary<string, string[]> CommonWords = new Dictionary<string, string[]>(StringComparer.Ordinal)
    {
        ["get_deadlocks"] = ["empty", "empty", "precondition", "empty"],
        ["get_blocked_process_xml"] = ["empty", "empty", "precondition", "empty"],
        ["get_client_timeouts"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_default_trace_events"] = ["empty", "empty", "precondition", "not_collected"],
        ["get_long_query_completions"] = ["not_collected", "empty", "precondition", "not_collected"],
        ["get_query_store_top"] = ["unavailable", "empty", "precondition", "unavailable"],
        ["get_running_jobs"] = ["unavailable", "empty", "precondition", "not_collected"],
        ["get_tempdb_trend"] = ["unavailable", "unavailable", "precondition", "unavailable"],
        ["get_object_usage"] = ["empty", "empty", "n/a", "empty"],
        ["get_index_usage"] = ["unavailable", "empty", "n/a", "unavailable"],
        ["get_table_index_sizes"] = ["unavailable", "empty", "n/a", "unavailable"],
    };

    /// <summary>The status word a product must answer for a tool on a state.</summary>
    public static string ExpectedWord(ParityTool tool, ParityState state, ParitySku sku)
    {
        var difference = IntentionalDifferences.FirstOrDefault(d => d.Tool == tool.Name && d.State == state && d.Sku == sku);
        return difference?.Word ?? CommonWords[tool.Name][(int)state];
    }

    public static bool IsCovered(ParityTool tool, ParityState state) =>
        !NotCovered.Any(n => n.Tool == tool.Name && n.State == state);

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
    /// Calls every covered (tool, state) through <paramref name="call"/> and fails once, naming every pair that answered a word other than the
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
                if (!IsCovered(tool, state))
                {
                    continue;
                }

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
